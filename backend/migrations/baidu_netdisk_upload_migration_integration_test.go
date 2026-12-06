//go:build integration

package migrations_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/Wei-Shaw/sub2api/internal/service"
	dbmigrations "github.com/Wei-Shaw/sub2api/migrations"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
)

func TestBaiduNetdiskConfigAndUploadRoundsMigration_Postgres(t *testing.T) {
	if err := exec.Command("docker", "info").Run(); err != nil {
		t.Skip("docker is required for migration integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	container, err := tcpostgres.Run(
		ctx,
		"postgres:18.1-alpine3.23",
		tcpostgres.WithDatabase("sub2api_test"),
		tcpostgres.WithUsername("postgres"),
		tcpostgres.WithPassword("postgres"),
		tcpostgres.BasicWaitStrategies(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, container.Terminate(context.Background())) })

	dsn, err := container.ConnectionString(ctx, "sslmode=disable", "TimeZone=UTC")
	require.NoError(t, err)
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.NoError(t, db.PingContext(ctx))

	_, err = db.ExecContext(ctx, `
		CREATE TABLE users (id BIGSERIAL PRIMARY KEY);
		CREATE TABLE settings (
			id BIGSERIAL PRIMARY KEY,
			key VARCHAR(100) NOT NULL UNIQUE,
			value TEXT NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)
	`)
	require.NoError(t, err)
	execTransactionalMigration(t, ctx, db, "222_request_audit_files.sql")
	execTransactionalMigration(t, ctx, db, "224_baidu_netdisk_upload.sql")

	var accountID int64
	err = db.QueryRowContext(ctx, `
		INSERT INTO baidu_netdisk_accounts (
			name, baidu_uid, enabled, auth_status, access_token_ciphertext,
			refresh_token_ciphertext, quota_total, quota_used, remote_root
		) VALUES ('existing', 'uid-existing', TRUE, 'authorized', 'access-cipher',
			'refresh-cipher', 1000, 250, '/apps/existing')
		RETURNING id
	`).Scan(&accountID)
	require.NoError(t, err)

	execTransactionalMigration(t, ctx, db, "237_baidu_netdisk_account_config.sql")
	execTransactionalMigration(t, ctx, db, "238_request_audit_upload_rounds.sql")

	cipher, err := repository.NewBaiduNetdiskCipherFromKey(strings.Repeat("ab", 32))
	require.NoError(t, err)
	cfg := &config.Config{BaiduNetdisk: config.BaiduNetdiskConfig{
		Enabled: true, ClientID: "legacy-app", ClientSecret: "legacy-secret",
		RedirectURI: "https://example.test/oauth", AccountConcurrency: 6,
		CompressionConcurrency: 3, UploadBufferBudgetBytes: 256 << 20,
		LocalArchiveMaxBytes: 8 << 30, PartSizeBytes: 8 << 20,
	}}
	migrator := service.NewBaiduNetdiskConfigMigrator(
		repository.ProvideBaiduNetdiskConfigMigrationRepository(repository.NewBaiduNetdiskRepository(db)),
		cipher,
		cfg,
	)
	require.NoError(t, migrator.MigrateOnce(ctx))

	var appKey, secretCiphertext, redirectURI, authStatus, accessToken, refreshToken, remoteRoot string
	var enabled bool
	var quotaTotal, quotaUsed, partSize int64
	var uploadConcurrency int
	err = db.QueryRowContext(ctx, `
		SELECT app_key, secret_key_ciphertext, redirect_uri, upload_concurrency,
		       part_size_bytes, enabled, auth_status, access_token_ciphertext,
		       refresh_token_ciphertext, quota_total, quota_used, remote_root
		FROM baidu_netdisk_accounts WHERE id=$1
	`, accountID).Scan(
		&appKey, &secretCiphertext, &redirectURI, &uploadConcurrency,
		&partSize, &enabled, &authStatus, &accessToken,
		&refreshToken, &quotaTotal, &quotaUsed, &remoteRoot,
	)
	require.NoError(t, err)
	require.Equal(t, "legacy-app", appKey)
	require.NotEqual(t, "legacy-secret", secretCiphertext)
	decryptedSecret, err := cipher.Decrypt(secretCiphertext)
	require.NoError(t, err)
	require.Equal(t, "legacy-secret", decryptedSecret)
	require.Equal(t, "https://example.test/oauth", redirectURI)
	require.Equal(t, 6, uploadConcurrency)
	require.EqualValues(t, 8<<20, partSize)
	require.True(t, enabled)
	require.Equal(t, "authorized", authStatus)
	require.Equal(t, "access-cipher", accessToken)
	require.Equal(t, "refresh-cipher", refreshToken)
	require.EqualValues(t, 1000, quotaTotal)
	require.EqualValues(t, 250, quotaUsed)
	require.Equal(t, "/apps/existing", remoteRoot)

	settings := make(map[string]string)
	rows, err := db.QueryContext(ctx, `
		SELECT key, value FROM settings
		WHERE key IN ($1,$2,$3)
	`, service.BaiduNetdiskLegacyConfigMigrationMarker, service.SettingKeyBaiduNetdiskAutoUploadEnabled, service.SettingKeyBaiduNetdiskCheckIntervalSeconds)
	require.NoError(t, err)
	for rows.Next() {
		var key, value string
		require.NoError(t, rows.Scan(&key, &value))
		settings[key] = value
	}
	require.NoError(t, rows.Close())
	require.Equal(t, "true", settings[service.BaiduNetdiskLegacyConfigMigrationMarker])
	require.Equal(t, "false", settings[service.SettingKeyBaiduNetdiskAutoUploadEnabled])
	require.Equal(t, "1800", settings[service.SettingKeyBaiduNetdiskCheckIntervalSeconds])

	var roundID int64
	err = db.QueryRowContext(ctx, `
		INSERT INTO request_audit_upload_rounds (trigger, max_audit_file_id, status)
		VALUES ('manual', 0, 'running') RETURNING id
	`).Scan(&roundID)
	require.NoError(t, err)
	var jobID int64
	err = db.QueryRowContext(ctx, `
		INSERT INTO request_audit_upload_jobs (target_account_id, status, round_id)
		VALUES ($1, 'pending', $2) RETURNING id
	`, accountID, roundID).Scan(&jobID)
	require.NoError(t, err)
	var storedRoundID int64
	require.NoError(t, db.QueryRowContext(ctx, "SELECT round_id FROM request_audit_upload_jobs WHERE id=$1", jobID).Scan(&storedRoundID))
	require.Equal(t, roundID, storedRoundID)

	cfg.BaiduNetdisk.ClientID = "must-not-overwrite"
	require.NoError(t, migrator.MigrateOnce(ctx))
	require.NoError(t, db.QueryRowContext(ctx, "SELECT app_key FROM baidu_netdisk_accounts WHERE id=$1", accountID).Scan(&appKey))
	require.Equal(t, "legacy-app", appKey)
	execTransactionalMigration(t, ctx, db, "237_baidu_netdisk_account_config.sql")
	execTransactionalMigration(t, ctx, db, "238_request_audit_upload_rounds.sql")
}

func TestRequestAuditUploadCleanupMigration_Postgres(t *testing.T) {
	if err := exec.Command("docker", "info").Run(); err != nil {
		t.Skip("docker is required for migration integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	container, err := tcpostgres.Run(
		ctx,
		"postgres:18.1-alpine3.23",
		tcpostgres.WithDatabase("sub2api_test"),
		tcpostgres.WithUsername("postgres"),
		tcpostgres.WithPassword("postgres"),
		tcpostgres.BasicWaitStrategies(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, container.Terminate(context.Background())) })

	dsn, err := container.ConnectionString(ctx, "sslmode=disable", "TimeZone=UTC")
	require.NoError(t, err)
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.NoError(t, db.PingContext(ctx))

	_, err = db.ExecContext(ctx, "CREATE TABLE users (id BIGSERIAL PRIMARY KEY)")
	require.NoError(t, err)
	execTransactionalMigration(t, ctx, db, "222_request_audit_files.sql")
	execTransactionalMigration(t, ctx, db, "224_baidu_netdisk_upload.sql")

	uploadedSourceID := insertAuditSource(t, ctx, db, "req-uploaded", "/audit/uploaded.json", 128, strings.Repeat("a", 64))
	waitingSourceID := insertAuditSource(t, ctx, db, "req-waiting", "/audit/waiting.json", 256, strings.Repeat("b", 64))
	uploadedItemID := insertUploadItem(t, ctx, db, uploadedSourceID, "uploaded")
	waitingItemID := insertUploadItem(t, ctx, db, waitingSourceID, "failed")

	execTransactionalMigration(t, ctx, db, "225_request_audit_upload_cleanup.sql")

	assertUploadSnapshot(t, ctx, db, uploadedItemID, uploadedSourceID, "req-uploaded", "/audit/uploaded.json", 128, strings.Repeat("a", 64), "pending")
	assertUploadSnapshot(t, ctx, db, waitingItemID, waitingSourceID, "req-waiting", "/audit/waiting.json", 256, strings.Repeat("b", 64), "waiting")

	var auditFileNullable string
	err = db.QueryRowContext(ctx, `
		SELECT is_nullable
		FROM information_schema.columns
		WHERE table_schema = 'public'
		  AND table_name = 'request_audit_upload_items'
		  AND column_name = 'audit_file_id'
	`).Scan(&auditFileNullable)
	require.NoError(t, err)
	require.Equal(t, "YES", auditFileNullable)

	_, err = db.ExecContext(ctx, `
		UPDATE request_audit_upload_items
		SET cleanup_status = 'completed', cleanup_attempt_count = 2
		WHERE id = $1
	`, waitingItemID)
	require.NoError(t, err)
	execTransactionalMigration(t, ctx, db, "225_request_audit_upload_cleanup.sql")

	var cleanupStatus string
	var cleanupAttempts int
	err = db.QueryRowContext(ctx, `
		SELECT cleanup_status, cleanup_attempt_count
		FROM request_audit_upload_items
		WHERE id = $1
	`, waitingItemID).Scan(&cleanupStatus, &cleanupAttempts)
	require.NoError(t, err)
	require.Equal(t, "completed", cleanupStatus)
	require.Equal(t, 2, cleanupAttempts)

	_, err = db.ExecContext(ctx, "DELETE FROM request_audit_files WHERE id = $1", uploadedSourceID)
	require.NoError(t, err)

	var liveAuditFileID sql.NullInt64
	var sourceAuditFileID int64
	var sourceRequestID, sourcePath, sourceSHA, retainedCleanupStatus string
	var sourceSize int64
	err = db.QueryRowContext(ctx, `
		SELECT audit_file_id, source_audit_file_id, source_request_id,
		       source_file_path, source_file_size, source_file_sha256, cleanup_status
		FROM request_audit_upload_items
		WHERE id = $1
	`, uploadedItemID).Scan(
		&liveAuditFileID,
		&sourceAuditFileID,
		&sourceRequestID,
		&sourcePath,
		&sourceSize,
		&sourceSHA,
		&retainedCleanupStatus,
	)
	require.NoError(t, err)
	require.False(t, liveAuditFileID.Valid)
	require.Equal(t, uploadedSourceID, sourceAuditFileID)
	require.Equal(t, "req-uploaded", sourceRequestID)
	require.Equal(t, "/audit/uploaded.json", sourcePath)
	require.EqualValues(t, 128, sourceSize)
	require.Equal(t, strings.Repeat("a", 64), sourceSHA)
	require.Equal(t, "pending", retainedCleanupStatus)

	_, err = db.ExecContext(ctx, "UPDATE request_audit_upload_items SET cleanup_status = 'cleaning' WHERE id = $1", uploadedItemID)
	require.Error(t, err)
	_, err = db.ExecContext(ctx, "UPDATE request_audit_upload_items SET cleanup_attempt_count = -1 WHERE id = $1", uploadedItemID)
	require.Error(t, err)
	_, err = db.ExecContext(ctx, "UPDATE request_audit_upload_items SET source_file_size = -1 WHERE id = $1", uploadedItemID)
	require.Error(t, err)

	_, err = db.ExecContext(ctx, `
		CREATE INDEX idx_request_audit_upload_items_cleanup_scan
		ON request_audit_upload_items (
			cleanup_status,
			cleanup_next_retry_at,
			cleanup_lease_expires_at,
			id
		)
		WHERE cleanup_status = 'pending'
	`)
	require.NoError(t, err)

	execNonTransactionalMigration(t, ctx, db, "226_request_audit_upload_cleanup_index_notx.sql")
	execNonTransactionalMigration(t, ctx, db, "226_request_audit_upload_cleanup_index_notx.sql")

	var indexDefinition, indexPredicate string
	var indexValid bool
	err = db.QueryRowContext(ctx, `
		SELECT pg_get_indexdef(index.indexrelid),
		       pg_get_expr(index.indpred, index.indrelid),
		       index.indisvalid
		FROM pg_index AS index
		JOIN pg_class AS class ON class.oid = index.indexrelid
		WHERE class.relname = 'idx_request_audit_upload_items_cleanup_scan'
	`).Scan(&indexDefinition, &indexPredicate, &indexValid)
	require.NoError(t, err)
	require.True(t, indexValid)
	require.Contains(t, indexDefinition, "(id, cleanup_next_retry_at, cleanup_lease_expires_at)")
	require.Contains(t, indexPredicate, "cleanup_status")
	require.Contains(t, indexPredicate, "pending")
}

func TestRequestAuditUploadRoutingMigration_Postgres(t *testing.T) {
	if err := exec.Command("docker", "info").Run(); err != nil {
		t.Skip("docker is required for migration integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	container, err := tcpostgres.Run(
		ctx,
		"postgres:18.1-alpine3.23",
		tcpostgres.WithDatabase("sub2api_test"),
		tcpostgres.WithUsername("postgres"),
		tcpostgres.WithPassword("postgres"),
		tcpostgres.BasicWaitStrategies(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, container.Terminate(context.Background())) })

	dsn, err := container.ConnectionString(ctx, "sslmode=disable", "TimeZone=UTC")
	require.NoError(t, err)
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.NoError(t, db.PingContext(ctx))

	_, err = db.ExecContext(ctx, "CREATE TABLE users (id BIGSERIAL PRIMARY KEY)")
	require.NoError(t, err)
	execTransactionalMigration(t, ctx, db, "222_request_audit_files.sql")
	execTransactionalMigration(t, ctx, db, "224_baidu_netdisk_upload.sql")
	execTransactionalMigration(t, ctx, db, "225_request_audit_upload_cleanup.sql")

	legacySourceID := insertAuditSource(t, ctx, db, "req-unmatched", "/audit/unmatched.json", 64, strings.Repeat("c", 64))
	legacyItemID := insertUploadItem(t, ctx, db, legacySourceID, "skipped_unmatched")
	routedSourceID := insertAuditSource(t, ctx, db, "req-routed", "/audit/routed.json", 96, strings.Repeat("e", 64))
	routedItemID := insertUploadItem(t, ctx, db, routedSourceID, "uploaded")
	retainedSourceID := insertAuditSource(t, ctx, db, "req-retained", "/audit/retained.json", 32, strings.Repeat("f", 64))
	var retainedSourceCreatedAt time.Time
	err = db.QueryRowContext(ctx, "SELECT created_at FROM request_audit_files WHERE id = $1", retainedSourceID).Scan(&retainedSourceCreatedAt)
	require.NoError(t, err)
	retainedItemID := insertUploadItem(t, ctx, db, retainedSourceID, "pending")
	_, err = db.ExecContext(ctx, `
		UPDATE request_audit_upload_items
		SET source_audit_file_id = $2,
		    source_request_id = 'req-retained',
		    source_file_path = '/audit/retained.json',
		    source_file_size = 32,
		    source_file_sha256 = $3
		WHERE id = $1
	`, retainedItemID, retainedSourceID, strings.Repeat("f", 64))
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "DELETE FROM request_audit_files WHERE id = $1", retainedSourceID)
	require.NoError(t, err)
	execTransactionalMigration(t, ctx, db, "228_request_audit_upload_routing.sql")

	var status, routingStatus string
	var routingAttempts int
	var sourceCreatedAt sql.NullTime
	err = db.QueryRowContext(ctx, `
		SELECT status, routing_status, routing_attempt_count, source_created_at
		FROM request_audit_upload_items
		WHERE id = $1
	`, legacyItemID).Scan(&status, &routingStatus, &routingAttempts, &sourceCreatedAt)
	require.NoError(t, err)
	require.Equal(t, "pending", status)
	require.Equal(t, "unmatched", routingStatus)
	require.Zero(t, routingAttempts)
	require.True(t, sourceCreatedAt.Valid)

	err = db.QueryRowContext(ctx, `
		SELECT status, routing_status
		FROM request_audit_upload_items
		WHERE id = $1
	`, routedItemID).Scan(&status, &routingStatus)
	require.NoError(t, err)
	require.Equal(t, "uploaded", status)
	require.Equal(t, "routed", routingStatus)

	var retainedCreatedAt sql.NullTime
	err = db.QueryRowContext(ctx, "SELECT source_created_at FROM request_audit_upload_items WHERE id = $1", retainedItemID).Scan(&retainedCreatedAt)
	require.NoError(t, err)
	require.False(t, retainedCreatedAt.Valid)
	uploads := repository.ProvideBaiduNetdiskUploadRepository(repository.NewRequestAuditUploadRepository(db), nil)
	_, err = uploads.ListItems(ctx, 0, nil, 20)
	require.NoError(t, err, "nullable source_created_at must remain scannable after retention")
	repo := repository.NewRequestAuditUploadRepository(db)
	retainedItem, err := repo.AllocateAndAdvance(ctx, 0, requestaudit.FileIndex{
		ID:             retainedSourceID,
		RequestID:      "req-retained",
		RequestedModel: "legacy-routed-model",
		FilePath:       "/audit/retained.json",
		FileSize:       32,
		SHA256:         strings.Repeat("f", 64),
		CreatedAt:      retainedSourceCreatedAt,
	}, service.BaiduNetdiskUploadRoute{RoutingStatus: service.BaiduRoutingUnmatched, Status: service.BaiduUploadItemPending})
	require.NoError(t, err)
	require.Zero(t, retainedItem.AuditFileID)
	require.Equal(t, retainedSourceCreatedAt, retainedItem.SourceCreatedAt)
	require.Equal(t, service.BaiduRoutingRouted, retainedItem.RoutingStatus, "idempotent source replay must preserve the original route")
	_, err = db.ExecContext(ctx, "UPDATE request_audit_upload_scan_state SET cursor = 0 WHERE id = 1")
	require.NoError(t, err)

	_, err = db.ExecContext(ctx, `
		UPDATE request_audit_upload_items
		SET routing_attempt_count = 2, routing_last_error = 'still unmatched'
		WHERE id = $1
	`, legacyItemID)
	require.NoError(t, err)
	execTransactionalMigration(t, ctx, db, "228_request_audit_upload_routing.sql")
	err = db.QueryRowContext(ctx, `
		SELECT routing_attempt_count, routing_last_error
		FROM request_audit_upload_items
		WHERE id = $1
	`, legacyItemID).Scan(&routingAttempts, &routingStatus)
	require.NoError(t, err)
	require.Equal(t, 2, routingAttempts)
	require.Equal(t, "still unmatched", routingStatus)

	_, err = db.ExecContext(ctx, "UPDATE request_audit_upload_items SET status = 'skipped_unmatched' WHERE id = $1", legacyItemID)
	require.Error(t, err)

	_, err = db.ExecContext(ctx, "UPDATE request_audit_upload_items SET routing_status = 'invalid' WHERE id = $1", legacyItemID)
	require.Error(t, err)
	_, err = db.ExecContext(ctx, "UPDATE request_audit_upload_items SET routing_attempt_count = -1 WHERE id = $1", legacyItemID)
	require.Error(t, err)

	var indexPredicate string
	var indexUnique bool
	err = db.QueryRowContext(ctx, `
		SELECT pg_get_expr(index.indpred, index.indrelid), index.indisunique
		FROM pg_index AS index
		JOIN pg_class AS class ON class.oid = index.indexrelid
		WHERE class.relname = 'idx_request_audit_upload_items_source_audit_file_unique'
	`).Scan(&indexPredicate, &indexUnique)
	require.NoError(t, err)
	require.True(t, indexUnique)
	require.Equal(t, "(source_audit_file_id IS NOT NULL)", indexPredicate)

	var sourceForeignKeys int
	err = db.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM pg_constraint
		WHERE conrelid = 'request_audit_upload_items'::regclass
		  AND contype = 'f'
		  AND pg_get_constraintdef(oid) LIKE '%source_audit_file_id%'
	`).Scan(&sourceForeignKeys)
	require.NoError(t, err)
	require.Zero(t, sourceForeignKeys)

	file := requestaudit.FileIndex{
		ID:             insertAuditSource(t, ctx, db, "req-concurrent", "/audit/concurrent.json", 128, strings.Repeat("d", 64)),
		RequestID:      "req-concurrent",
		RequestedModel: "future-model",
		FilePath:       "/audit/concurrent.json",
		FileSize:       128,
		SHA256:         strings.Repeat("d", 64),
		CreatedAt:      time.Now().UTC().Truncate(time.Microsecond),
	}
	route := service.BaiduNetdiskUploadRoute{
		RoutingStatus: service.BaiduRoutingUnmatched,
		Status:        service.BaiduUploadItemPending,
	}
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, allocateErr := repo.AllocateAndAdvance(ctx, 0, file, route)
			results <- allocateErr
		}()
	}
	wg.Wait()
	close(results)

	var successes, conflicts int
	for allocateErr := range results {
		switch {
		case allocateErr == nil:
			successes++
		case errors.Is(allocateErr, service.ErrRequestAuditUploadAllocationCursorConflict):
			conflicts++
		default:
			require.NoError(t, allocateErr)
		}
	}
	require.Equal(t, 1, successes)
	require.Equal(t, 1, conflicts)

	var cursor, itemCount int64
	err = db.QueryRowContext(ctx, "SELECT cursor FROM request_audit_upload_scan_state WHERE id = 1").Scan(&cursor)
	require.NoError(t, err)
	require.Equal(t, file.ID, cursor)
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM request_audit_upload_items WHERE source_audit_file_id = $1", file.ID).Scan(&itemCount)
	require.NoError(t, err)
	require.EqualValues(t, 1, itemCount)

	_, err = db.ExecContext(ctx, "DELETE FROM request_audit_files WHERE id = $1", file.ID)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "UPDATE request_audit_upload_scan_state SET cursor = 0 WHERE id = 1")
	require.NoError(t, err)
	retainedConcurrentItem, err := repo.AllocateAndAdvance(ctx, 0, file, route)
	require.NoError(t, err)
	require.Zero(t, retainedConcurrentItem.AuditFileID, "idempotent allocation must reflect the nullable live source reference")

	var liveAuditFileID sql.NullInt64
	err = db.QueryRowContext(ctx, `
		SELECT COUNT(*), MIN(audit_file_id)
		FROM request_audit_upload_items
		WHERE source_audit_file_id = $1
	`, file.ID).Scan(&itemCount, &liveAuditFileID)
	require.NoError(t, err)
	require.EqualValues(t, 1, itemCount)
	require.False(t, liveAuditFileID.Valid)
}

func TestRequestAuditUploadBatchJobsMigration_Postgres(t *testing.T) {
	if err := exec.Command("docker", "info").Run(); err != nil {
		t.Skip("docker is required for migration integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	container, err := tcpostgres.Run(
		ctx,
		"postgres:18.1-alpine3.23",
		tcpostgres.WithDatabase("sub2api_test"),
		tcpostgres.WithUsername("postgres"),
		tcpostgres.WithPassword("postgres"),
		tcpostgres.BasicWaitStrategies(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, container.Terminate(context.Background())) })

	dsn, err := container.ConnectionString(ctx, "sslmode=disable", "TimeZone=Asia/Shanghai")
	require.NoError(t, err)
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.NoError(t, db.PingContext(ctx))

	_, err = db.ExecContext(ctx, "CREATE TABLE users (id BIGSERIAL PRIMARY KEY)")
	require.NoError(t, err)
	execTransactionalMigration(t, ctx, db, "222_request_audit_files.sql")
	execTransactionalMigration(t, ctx, db, "224_baidu_netdisk_upload.sql")

	accountID := insertBaiduRoutingAccount(t, ctx, db, "batch-legacy")
	groupID := insertBaiduRoutingGroup(t, ctx, db, "batch-legacy", accountID, "legacy/model")
	legacySourceID := insertAuditSource(t, ctx, db, "req-batch-legacy", "/audit/batch-legacy.json", 321, strings.Repeat("a", 64))
	secondSourceID := insertAuditSource(t, ctx, db, "req-batch-second", "/audit/batch-second.json", 654, strings.Repeat("b", 64))
	_, err = db.ExecContext(ctx, `
		UPDATE request_audit_files
		SET created_at = '2026-08-17 00:30:00+08'::TIMESTAMPTZ
		WHERE id = $1
	`, legacySourceID)
	require.NoError(t, err)

	var legacyItemID, secondItemID int64
	err = db.QueryRowContext(ctx, `
		INSERT INTO request_audit_upload_items (
			audit_file_id,model_name,model_group_id,target_account_id,remote_dir,status
		)
		VALUES ($1,'legacy-model',$2,$3,'legacy/model','packaged')
		RETURNING id
	`, legacySourceID, groupID, accountID).Scan(&legacyItemID)
	require.NoError(t, err)
	err = db.QueryRowContext(ctx, `
		INSERT INTO request_audit_upload_items (
			audit_file_id,model_name,model_group_id,target_account_id,remote_dir,status
		)
		VALUES ($1,'legacy-model',$2,$3,'legacy/model','pending')
		RETURNING id
	`, secondSourceID, groupID, accountID).Scan(&secondItemID)
	require.NoError(t, err)

	const (
		legacyLocalPath  = "/var/lib/sub2api/upload/legacy.tar.gz"
		legacyRemotePath = "/apps/sub2api/legacy/2026/08/16/legacy.tar.gz"
		legacyUploadID   = "legacy-upload-id"
	)
	var legacyJobID int64
	err = db.QueryRowContext(ctx, `
		INSERT INTO request_audit_upload_jobs (
			target_account_id,model_group_id,local_path,file_size,sha256,remote_path,
			baidu_upload_id,status,lease_owner,lease_expires_at,attempt_count,last_error,
			started_at,created_at,updated_at
		)
		VALUES (
			$1,$2,$3,777,$4,$5,$6,'uploading','legacy-worker',NOW()+INTERVAL '5 minutes',
			4,'legacy retry',NOW()-INTERVAL '2 minutes',NOW()-INTERVAL '10 minutes',NOW()
		)
		RETURNING id
	`, accountID, groupID, legacyLocalPath, strings.Repeat("c", 64), legacyRemotePath, legacyUploadID).Scan(&legacyJobID)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `UPDATE request_audit_upload_items SET job_id=$1 WHERE id=$2`, legacyJobID, legacyItemID)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
		INSERT INTO request_audit_upload_job_parts (
			job_id,part_no,part_sha256,part_size,status,remote_block_id,attempt_count
		)
		VALUES ($1,0,$2,777,'uploaded','legacy-block-0',3)
	`, legacyJobID, strings.Repeat("d", 64))
	require.NoError(t, err)

	var orphanJobID int64
	err = db.QueryRowContext(ctx, `
		INSERT INTO request_audit_upload_jobs (
			target_account_id,model_group_id,local_path,file_size,sha256,remote_path,status,
			attempt_count,created_at,updated_at
		)
		VALUES ($1,$2,'',0,'','','failed',2,'2026-08-15 22:10:00+08'::TIMESTAMPTZ,NOW())
		RETURNING id
	`, accountID, groupID).Scan(&orphanJobID)
	require.NoError(t, err)

	execTransactionalMigration(t, ctx, db, "225_request_audit_upload_cleanup.sql")
	execTransactionalMigration(t, ctx, db, "228_request_audit_upload_routing.sql")

	_, err = db.ExecContext(ctx, `UPDATE request_audit_upload_items SET job_id=$1 WHERE id=$2`, legacyJobID, secondItemID)
	requirePostgresConstraintError(t, err, "23505", "idx_request_audit_upload_items_job_unique")

	execTransactionalMigration(t, ctx, db, "230_request_audit_upload_batch_jobs.sql")
	execNonTransactionalMigration(t, ctx, db, "230a_request_audit_upload_batch_jobs_indexes_notx.sql")

	var (
		status, localPath, remotePath, uploadID, sourceDate, remoteDirSnapshot string
		planKey, failurePhase, archiveSHA                                      string
		attempts, fileCount, archiveVersion                                    int
		fileSize, sourceBytes                                                  int64
	)
	err = db.QueryRowContext(ctx, `
		SELECT status,local_path,remote_path,baidu_upload_id,attempt_count,file_size,sha256,
		       file_count,source_bytes,source_date::TEXT,remote_dir_snapshot,
		       archive_version,plan_key,failure_phase
		FROM request_audit_upload_jobs
		WHERE id=$1
	`, legacyJobID).Scan(
		&status, &localPath, &remotePath, &uploadID, &attempts, &fileSize, &archiveSHA,
		&fileCount, &sourceBytes, &sourceDate, &remoteDirSnapshot,
		&archiveVersion, &planKey, &failurePhase,
	)
	require.NoError(t, err)
	require.Equal(t, "uploading", status)
	require.Equal(t, legacyLocalPath, localPath)
	require.Equal(t, legacyRemotePath, remotePath)
	require.Equal(t, legacyUploadID, uploadID)
	require.Equal(t, 4, attempts)
	require.EqualValues(t, 777, fileSize)
	require.Equal(t, strings.Repeat("c", 64), archiveSHA)
	require.Equal(t, 1, fileCount)
	require.EqualValues(t, 321, sourceBytes)
	require.Equal(t, "2026-08-16", sourceDate, "source_date must use the UTC date, not the database session timezone")
	require.Equal(t, "legacy/model", remoteDirSnapshot)
	require.Equal(t, 1, archiveVersion)
	require.Equal(t, "legacy:v1:job:"+strconv.FormatInt(legacyJobID, 10), planKey)
	require.Empty(t, failurePhase)

	var boundJobID sql.NullInt64
	err = db.QueryRowContext(ctx, `SELECT job_id FROM request_audit_upload_items WHERE id=$1`, legacyItemID).Scan(&boundJobID)
	require.NoError(t, err)
	require.Equal(t, legacyJobID, boundJobID.Int64)

	var partSHA, partStatus, remoteBlockID string
	var partSize int64
	var partAttempts int
	err = db.QueryRowContext(ctx, `
		SELECT part_sha256,part_size,status,remote_block_id,attempt_count
		FROM request_audit_upload_job_parts
		WHERE job_id=$1 AND part_no=0
	`, legacyJobID).Scan(&partSHA, &partSize, &partStatus, &remoteBlockID, &partAttempts)
	require.NoError(t, err)
	require.Equal(t, strings.Repeat("d", 64), partSHA)
	require.EqualValues(t, 777, partSize)
	require.Equal(t, "uploaded", partStatus)
	require.Equal(t, "legacy-block-0", remoteBlockID)
	require.Equal(t, 3, partAttempts)

	var orphanFileCount int
	err = db.QueryRowContext(ctx, `SELECT file_count FROM request_audit_upload_jobs WHERE id=$1`, orphanJobID).Scan(&orphanFileCount)
	require.NoError(t, err)
	require.Zero(t, orphanFileCount)

	var regularIndexUnique, regularIndexValid, regularIndexReady bool
	err = db.QueryRowContext(ctx, `
		SELECT index.indisunique,index.indisvalid,index.indisready
		FROM pg_index AS index
		JOIN pg_class AS class ON class.oid=index.indexrelid
		JOIN pg_namespace AS namespace ON namespace.oid=class.relnamespace
		WHERE namespace.nspname='public'
		  AND class.relname='idx_request_audit_upload_items_job'
		  AND index.indrelid='request_audit_upload_items'::regclass
	`).Scan(&regularIndexUnique, &regularIndexValid, &regularIndexReady)
	require.NoError(t, err)
	require.False(t, regularIndexUnique)
	require.True(t, regularIndexValid)
	require.True(t, regularIndexReady)
	var planIndexUnique, planIndexValid, planIndexReady bool
	err = db.QueryRowContext(ctx, `
		SELECT index.indisunique,index.indisvalid,index.indisready
		FROM pg_index AS index
		JOIN pg_class AS class ON class.oid=index.indexrelid
		JOIN pg_namespace AS namespace ON namespace.oid=class.relnamespace
		WHERE namespace.nspname='public'
		  AND class.relname='idx_request_audit_upload_jobs_plan_key_unique'
		  AND index.indrelid='request_audit_upload_jobs'::regclass
	`).Scan(&planIndexUnique, &planIndexValid, &planIndexReady)
	require.NoError(t, err)
	require.True(t, planIndexUnique)
	require.True(t, planIndexValid)
	require.True(t, planIndexReady)
	var legacyUniqueIndexCount int
	err = db.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM pg_class AS class
		JOIN pg_namespace AS namespace ON namespace.oid=class.relnamespace
		WHERE namespace.nspname='public'
		  AND class.relname='idx_request_audit_upload_items_job_unique'
	`).Scan(&legacyUniqueIndexCount)
	require.NoError(t, err)
	require.Zero(t, legacyUniqueIndexCount)

	_, err = db.ExecContext(ctx, `UPDATE request_audit_upload_jobs SET plan_key=$1 WHERE id=$2`, planKey, orphanJobID)
	requirePostgresConstraintError(t, err, "23505", "idx_request_audit_upload_jobs_plan_key_unique")
	for _, testCase := range []struct {
		statement  string
		constraint string
	}{
		{`UPDATE request_audit_upload_jobs SET file_count=-1 WHERE id=$1`, "request_audit_upload_jobs_file_count_check"},
		{`UPDATE request_audit_upload_jobs SET source_bytes=-1 WHERE id=$1`, "request_audit_upload_jobs_source_bytes_check"},
		{`UPDATE request_audit_upload_jobs SET archive_version=0 WHERE id=$1`, "request_audit_upload_jobs_archive_version_check"},
	} {
		_, err = db.ExecContext(ctx, testCase.statement, legacyJobID)
		requirePostgresConstraintError(t, err, "23514", testCase.constraint)
	}

	_, err = db.ExecContext(ctx, `UPDATE request_audit_upload_items SET job_id=$1 WHERE id=$2`, legacyJobID, secondItemID)
	require.NoError(t, err, "the batch migration must permit multiple items per job")
	var boundItemCount int
	err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM request_audit_upload_items WHERE job_id=$1`, legacyJobID).Scan(&boundItemCount)
	require.NoError(t, err)
	require.Equal(t, 2, boundItemCount)

	const preservedPlanKey = "preserved:v2:batch-plan"
	_, err = db.ExecContext(ctx, `
		UPDATE request_audit_upload_jobs
		SET file_count=9,source_bytes=999,source_date='2026-01-02',
		    remote_dir_snapshot='preserved/dir',archive_version=2,
		    plan_key=$2,failure_phase='uploading'
		WHERE id=$1
	`, legacyJobID, preservedPlanKey)
	require.NoError(t, err)
	execTransactionalMigration(t, ctx, db, "230_request_audit_upload_batch_jobs.sql")
	execNonTransactionalMigration(t, ctx, db, "230a_request_audit_upload_batch_jobs_indexes_notx.sql")

	err = db.QueryRowContext(ctx, `
		SELECT status,local_path,remote_path,baidu_upload_id,attempt_count,
		       file_count,source_bytes,source_date::TEXT,remote_dir_snapshot,
		       archive_version,plan_key,failure_phase
		FROM request_audit_upload_jobs
		WHERE id=$1
	`, legacyJobID).Scan(
		&status, &localPath, &remotePath, &uploadID, &attempts,
		&fileCount, &sourceBytes, &sourceDate, &remoteDirSnapshot,
		&archiveVersion, &planKey, &failurePhase,
	)
	require.NoError(t, err)
	require.Equal(t, "uploading", status)
	require.Equal(t, legacyLocalPath, localPath)
	require.Equal(t, legacyRemotePath, remotePath)
	require.Equal(t, legacyUploadID, uploadID)
	require.Equal(t, 4, attempts)
	require.Equal(t, 9, fileCount)
	require.EqualValues(t, 999, sourceBytes)
	require.Equal(t, "2026-01-02", sourceDate)
	require.Equal(t, "preserved/dir", remoteDirSnapshot)
	require.Equal(t, 2, archiveVersion)
	require.Equal(t, preservedPlanKey, planKey)
	require.Equal(t, "uploading", failurePhase)

	err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM request_audit_upload_job_parts WHERE job_id=$1`, legacyJobID).Scan(&boundItemCount)
	require.NoError(t, err)
	require.Equal(t, 1, boundItemCount)
	err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM request_audit_upload_items WHERE job_id=$1`, legacyJobID).Scan(&boundItemCount)
	require.NoError(t, err)
	require.Equal(t, 2, boundItemCount)
}

func TestRequestAuditUploadBatchRuntimeMigration_Postgres(t *testing.T) {
	if err := exec.Command("docker", "info").Run(); err != nil {
		t.Skip("docker is required for migration integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	container, err := tcpostgres.Run(
		ctx,
		"postgres:18.1-alpine3.23",
		tcpostgres.WithDatabase("sub2api_test"),
		tcpostgres.WithUsername("postgres"),
		tcpostgres.WithPassword("postgres"),
		tcpostgres.BasicWaitStrategies(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, container.Terminate(context.Background())) })

	dsn, err := container.ConnectionString(ctx, "sslmode=disable", "TimeZone=UTC")
	require.NoError(t, err)
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.NoError(t, db.PingContext(ctx))

	_, err = db.ExecContext(ctx, "CREATE TABLE users (id BIGSERIAL PRIMARY KEY)")
	require.NoError(t, err)
	for _, migration := range []string{
		"222_request_audit_files.sql",
		"224_baidu_netdisk_upload.sql",
		"225_request_audit_upload_cleanup.sql",
		"228_request_audit_upload_routing.sql",
		"230_request_audit_upload_batch_jobs.sql",
	} {
		execTransactionalMigration(t, ctx, db, migration)
	}
	execNonTransactionalMigration(t, ctx, db, "230a_request_audit_upload_batch_jobs_indexes_notx.sql")

	accountID := insertBaiduRoutingAccount(t, ctx, db, "batch-runtime")
	groupID := insertBaiduRoutingGroup(t, ctx, db, "batch-runtime", accountID, "audit/gpt-5")
	legacyJobID := insertBatchRuntimeJob(t, ctx, db, accountID, groupID, 1, 0, "", "legacy:v1:job:fixture", "")
	upgradePlanKey := "v2:" + strings.Repeat("a", 64)
	upgradeJobID := insertBatchRuntimeJob(t, ctx, db, accountID, groupID, 2, 2, "audit/gpt-5", upgradePlanKey, "packaging")

	execTransactionalMigration(t, ctx, db, "231_request_audit_upload_batch_runtime.sql")
	assertBatchRuntimeConstraintsValidated(t, ctx, db, false)
	execNonTransactionalMigration(t, ctx, db, "231a_request_audit_upload_batch_runtime_indexes_notx.sql")
	execTransactionalMigration(t, ctx, db, "231b_request_audit_upload_batch_runtime_validate.sql")
	execNonTransactionalMigration(t, ctx, db, "235a_request_audit_upload_packaging_claim_indexes_notx.sql")
	assertBatchRuntimeConstraintsValidated(t, ctx, db, true)

	var archiveVersion, fileCount int
	var remoteDir, planKey, failurePhase string
	err = db.QueryRowContext(ctx, `
		SELECT archive_version,file_count,remote_dir_snapshot,plan_key,failure_phase
		FROM request_audit_upload_jobs WHERE id=$1
	`, legacyJobID).Scan(&archiveVersion, &fileCount, &remoteDir, &planKey, &failurePhase)
	require.NoError(t, err)
	require.Equal(t, 1, archiveVersion)
	require.Zero(t, fileCount)
	require.Empty(t, remoteDir)
	require.Equal(t, "legacy:v1:job:fixture", planKey)
	require.Empty(t, failurePhase)

	err = db.QueryRowContext(ctx, `
		SELECT archive_version,file_count,remote_dir_snapshot,plan_key,failure_phase
		FROM request_audit_upload_jobs WHERE id=$1
	`, upgradeJobID).Scan(&archiveVersion, &fileCount, &remoteDir, &planKey, &failurePhase)
	require.NoError(t, err)
	require.Equal(t, 2, archiveVersion)
	require.Equal(t, 2, fileCount)
	require.Equal(t, "audit/gpt-5", remoteDir)
	require.Equal(t, upgradePlanKey, planKey)
	require.Equal(t, "packaging", failurePhase)

	validPlanKey := "v2:" + strings.Repeat("b", 64)
	validJobID := insertBatchRuntimeJob(t, ctx, db, accountID, groupID, 2, 1, "audit/gpt-5", validPlanKey, "uploading")
	require.Positive(t, validJobID)

	for _, testCase := range []struct {
		name         string
		version      int
		fileCount    int
		remoteDir    string
		planKey      string
		failurePhase string
		constraint   string
	}{
		{
			name: "invalid failure phase", version: 1, fileCount: 0,
			remoteDir: "", planKey: "legacy:v1:invalid-phase", failurePhase: "cleanup",
			constraint: "request_audit_upload_jobs_failure_phase_check",
		},
		{
			name: "v2 zero files", version: 2, fileCount: 0,
			remoteDir: "audit/gpt-5", planKey: "v2:" + strings.Repeat("c", 64),
			constraint: "request_audit_upload_jobs_archive_v2_metadata_check",
		},
		{
			name: "v2 empty remote directory", version: 2, fileCount: 1,
			remoteDir: "", planKey: "v2:" + strings.Repeat("d", 64),
			constraint: "request_audit_upload_jobs_archive_v2_metadata_check",
		},
		{
			name: "v2 untrimmed remote directory", version: 2, fileCount: 1,
			remoteDir: " audit/gpt-5 ", planKey: "v2:" + strings.Repeat("e", 64),
			constraint: "request_audit_upload_jobs_archive_v2_metadata_check",
		},
		{
			name: "v2 invalid plan key", version: 2, fileCount: 1,
			remoteDir: "audit/gpt-5", planKey: strings.Repeat("f", 64),
			constraint: "request_audit_upload_jobs_archive_v2_metadata_check",
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			_, insertErr := db.ExecContext(ctx, `
				INSERT INTO request_audit_upload_jobs (
					target_account_id,model_group_id,status,file_count,source_bytes,source_date,
					remote_dir_snapshot,archive_version,plan_key,failure_phase
				)
				VALUES ($1,$2,'packaging',$3,0,'2026-08-17',$4,$5,$6,$7)
			`, accountID, groupID, testCase.fileCount, testCase.remoteDir, testCase.version, testCase.planKey, testCase.failurePhase)
			requirePostgresConstraintError(t, insertErr, "23514", testCase.constraint)
		})
	}

	for _, index := range []struct {
		name  string
		table string
	}{
		{name: "idx_request_audit_upload_items_batch_seed", table: "request_audit_upload_items"},
		{name: "idx_request_audit_upload_items_batch_group", table: "request_audit_upload_items"},
		{name: "idx_request_audit_upload_jobs_packaging_claim_v2", table: "request_audit_upload_jobs"},
		{name: "idx_request_audit_upload_jobs_upload_claim", table: "request_audit_upload_jobs"},
	} {
		var schemaName, tableName string
		var valid, ready bool
		err = db.QueryRowContext(ctx, `
			SELECT namespace.nspname,table_class.relname,index.indisvalid,index.indisready
			FROM pg_index AS index
			JOIN pg_class AS index_class ON index_class.oid=index.indexrelid
			JOIN pg_namespace AS namespace ON namespace.oid=index_class.relnamespace
			JOIN pg_class AS table_class ON table_class.oid=index.indrelid
			WHERE index_class.relname=$1
		`, index.name).Scan(&schemaName, &tableName, &valid, &ready)
		require.NoError(t, err)
		require.Equal(t, "public", schemaName)
		require.Equal(t, index.table, tableName)
		require.True(t, valid)
		require.True(t, ready)
	}
	execNonTransactionalMigration(t, ctx, db, "234a_request_audit_upload_claim_indexes_notx.sql")
	var uploadClaimIndexValid, uploadClaimIndexReady bool
	err = db.QueryRowContext(ctx, `
		SELECT index.indisvalid,index.indisready
		FROM pg_index AS index
		JOIN pg_class AS class ON class.oid=index.indexrelid
		WHERE class.relname='idx_request_audit_upload_jobs_upload_claim_v2'
	`).Scan(&uploadClaimIndexValid, &uploadClaimIndexReady)
	require.NoError(t, err)
	require.True(t, uploadClaimIndexValid)
	require.True(t, uploadClaimIndexReady)

	performanceAccountID := insertBaiduRoutingAccount(t, ctx, db, "batch-runtime-performance")
	performanceGroupID := insertBaiduRoutingGroup(t, ctx, db, "batch-runtime-performance", performanceAccountID, "audit/performance")
	insertBatchRuntimeClaimFixtures(t, ctx, db, accountID, groupID, performanceAccountID, performanceGroupID)

	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close()) }()
	_, err = conn.ExecContext(ctx, "SET enable_seqscan = off")
	require.NoError(t, err)
	assertExplainUsesIndex(t, ctx, conn, "idx_request_audit_upload_items_batch_seed", `
		SELECT id FROM request_audit_upload_items
		WHERE target_account_id=$1 AND routing_status='routed' AND status='pending' AND job_id IS NULL
		ORDER BY source_created_at,source_audit_file_id,id LIMIT 1
	`, accountID)
	assertExplainUsesIndex(t, ctx, conn, "idx_request_audit_upload_items_batch_group", `
		SELECT id FROM request_audit_upload_items
		WHERE target_account_id=$1 AND model_group_id=$2
		  AND MD5(remote_dir)=MD5($3) AND remote_dir=$3
		  AND routing_status='routed' AND status='pending' AND job_id IS NULL
		ORDER BY source_created_at,source_audit_file_id,id LIMIT 100
	`, accountID, groupID, "audit/gpt-5")
	_, err = conn.ExecContext(ctx, "RESET enable_seqscan")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "ANALYZE request_audit_upload_jobs")
	require.NoError(t, err)
	assertClaimExplainUsesOrderedIndex(t, ctx, conn, "idx_request_audit_upload_jobs_packaging_claim_v2", repository.BaiduNetdiskPackagingClaimQuery, accountID, 5)
	assertClaimExplainUsesOrderedIndex(t, ctx, conn, "idx_request_audit_upload_jobs_upload_claim_v2", repository.BaiduNetdiskUploadClaimQuery, accountID, 5)

	execTransactionalMigration(t, ctx, db, "231_request_audit_upload_batch_runtime.sql")
	execNonTransactionalMigration(t, ctx, db, "231a_request_audit_upload_batch_runtime_indexes_notx.sql")
	execTransactionalMigration(t, ctx, db, "231b_request_audit_upload_batch_runtime_validate.sql")
	execNonTransactionalMigration(t, ctx, db, "234a_request_audit_upload_claim_indexes_notx.sql")
	execNonTransactionalMigration(t, ctx, db, "235a_request_audit_upload_packaging_claim_indexes_notx.sql")
	assertBatchRuntimeConstraintsValidated(t, ctx, db, true)

	var jobCount int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM request_audit_upload_jobs WHERE id IN ($1,$2,$3)", legacyJobID, upgradeJobID, validJobID).Scan(&jobCount)
	require.NoError(t, err)
	require.Equal(t, 3, jobCount)

	sourceID := insertAuditSource(t, ctx, db, "legacy-recovery", "/audit/legacy-recovery.json", 7, strings.Repeat("9", 64))
	var legacyPendingJobID int64
	err = db.QueryRowContext(ctx, `
		INSERT INTO request_audit_upload_jobs (
			target_account_id,model_group_id,status,attempt_count,last_error,
			file_count,source_bytes,source_date,remote_dir_snapshot,archive_version,plan_key,failure_phase
		) VALUES ($1,$2,'pending',3,'legacy failure',1,7,'2026-08-17','audit/gpt-5',1,'legacy:v1:pending:recovery','')
		RETURNING id
	`, accountID, groupID).Scan(&legacyPendingJobID)
	require.NoError(t, err)
	var legacyPendingItemID int64
	err = db.QueryRowContext(ctx, `
		INSERT INTO request_audit_upload_items (
			audit_file_id,source_audit_file_id,source_request_id,source_file_path,source_file_size,
			source_file_sha256,source_created_at,model_name,model_group_id,target_account_id,
			remote_dir,status,routing_status,attempt_count,last_error,cleanup_status,job_id
		) VALUES ($1,$1,'legacy-recovery','/audit/legacy-recovery.json',7,$2,'2026-08-17',
			'gpt-5',$3,$4,'audit/gpt-5','packaged','routed',3,'legacy failure','waiting',$5)
		RETURNING id
	`, sourceID, strings.Repeat("9", 64), groupID, accountID, legacyPendingJobID).Scan(&legacyPendingItemID)
	require.NoError(t, err)
	activeLegacyJobID := insertBatchRuntimeJob(t, ctx, db, accountID, groupID, 1, 0, "", "legacy:v1:job:active", "")
	_, err = db.ExecContext(ctx, `UPDATE request_audit_upload_jobs SET lease_owner='legacy-worker',lease_expires_at=CLOCK_TIMESTAMP()+INTERVAL '5 minutes' WHERE id=$1`, activeLegacyJobID)
	require.NoError(t, err)

	execTransactionalMigration(t, ctx, db, "233_request_audit_upload_legacy_recovery.sql")
	execTransactionalMigration(t, ctx, db, "233_request_audit_upload_legacy_recovery.sql")

	var recoveredStatus, recoveredLastError string
	var recoveredJobID sql.NullInt64
	var recoveredAttempts int
	err = db.QueryRowContext(ctx, `SELECT status,job_id,attempt_count,last_error FROM request_audit_upload_items WHERE id=$1`, legacyPendingItemID).
		Scan(&recoveredStatus, &recoveredJobID, &recoveredAttempts, &recoveredLastError)
	require.NoError(t, err)
	require.Equal(t, "pending", recoveredStatus)
	require.False(t, recoveredJobID.Valid)
	require.Zero(t, recoveredAttempts)
	require.Empty(t, recoveredLastError)
	err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM request_audit_upload_jobs WHERE id IN ($1,$2)`, legacyJobID, legacyPendingJobID).Scan(&jobCount)
	require.NoError(t, err)
	require.Zero(t, jobCount)
	err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM request_audit_upload_jobs WHERE id=$1`, activeLegacyJobID).Scan(&jobCount)
	require.NoError(t, err)
	require.Equal(t, 1, jobCount)
}

func TestRequestAuditUploadArchiveUsageIndexMigration_Postgres(t *testing.T) {
	if err := exec.Command("docker", "info").Run(); err != nil {
		t.Skip("docker is required for migration integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	container, err := tcpostgres.Run(
		ctx,
		"postgres:18.1-alpine3.23",
		tcpostgres.WithDatabase("sub2api_test"),
		tcpostgres.WithUsername("postgres"),
		tcpostgres.WithPassword("postgres"),
		tcpostgres.BasicWaitStrategies(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, container.Terminate(context.Background())) })

	dsn, err := container.ConnectionString(ctx, "sslmode=disable", "TimeZone=UTC")
	require.NoError(t, err)
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.NoError(t, db.PingContext(ctx))

	_, err = db.ExecContext(ctx, "CREATE TABLE users (id BIGSERIAL PRIMARY KEY)")
	require.NoError(t, err)
	execTransactionalMigration(t, ctx, db, "222_request_audit_files.sql")
	execTransactionalMigration(t, ctx, db, "224_baidu_netdisk_upload.sql")

	targetAccountID := insertBaiduRoutingAccount(t, ctx, db, "archive-usage-target")
	otherAccountID := insertBaiduRoutingAccount(t, ctx, db, "archive-usage-other")
	_, err = db.ExecContext(ctx, `
		INSERT INTO request_audit_upload_jobs (target_account_id,local_path,file_size,status)
		SELECT $1::bigint,'/tmp/archive-' || n || '.tar.gz',10,'completed'
		FROM generate_series(1,1000) AS n
		UNION ALL
		SELECT $1::bigint,'',999,'completed'
		FROM generate_series(1,100) AS n
		UNION ALL
		SELECT $1::bigint,'/tmp/zero-' || n || '.tar.gz',0,'completed'
		FROM generate_series(1,100) AS n
		UNION ALL
		SELECT $2::bigint,'/tmp/other-' || n || '.tar.gz',20,'completed'
		FROM generate_series(1,5000) AS n
	`, targetAccountID, otherAccountID)
	require.NoError(t, err)

	execNonTransactionalMigration(t, ctx, db, "232a_request_audit_upload_archive_usage_index_notx.sql")

	var indexDefinition, indexPredicate string
	var indexValid, indexReady bool
	err = db.QueryRowContext(ctx, `
		SELECT pg_get_indexdef(index.indexrelid),
		       pg_get_expr(index.indpred,index.indrelid),
		       index.indisvalid,
		       index.indisready
		FROM pg_index AS index
		JOIN pg_class AS class ON class.oid=index.indexrelid
		WHERE class.relname='idx_request_audit_upload_jobs_local_archive_usage'
	`).Scan(&indexDefinition, &indexPredicate, &indexValid, &indexReady)
	require.NoError(t, err)
	require.True(t, indexValid)
	require.True(t, indexReady)
	require.Contains(t, indexDefinition, "target_account_id")
	require.Contains(t, indexDefinition, "INCLUDE (file_size)")
	require.Contains(t, indexPredicate, "local_path")
	require.Contains(t, indexPredicate, "file_size > 0")

	var accountUsage, globalUsage int64
	err = db.QueryRowContext(ctx, `SELECT COALESCE(SUM(file_size),0) FROM request_audit_upload_jobs WHERE local_path<>'' AND file_size>0 AND target_account_id=$1`, targetAccountID).Scan(&accountUsage)
	require.NoError(t, err)
	require.Equal(t, int64(10000), accountUsage)
	err = db.QueryRowContext(ctx, `SELECT COALESCE(SUM(file_size),0) FROM request_audit_upload_jobs WHERE local_path<>'' AND file_size>0`).Scan(&globalUsage)
	require.NoError(t, err)
	require.Equal(t, int64(110000), globalUsage)

	_, err = db.ExecContext(ctx, "ANALYZE request_audit_upload_jobs")
	require.NoError(t, err)
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close()) }()
	_, err = conn.ExecContext(ctx, "SET enable_seqscan = off")
	require.NoError(t, err)
	assertExplainUsesIndex(t, ctx, conn, "idx_request_audit_upload_jobs_local_archive_usage", `
		SELECT COALESCE(SUM(file_size),0)
		FROM request_audit_upload_jobs
		WHERE local_path<>'' AND file_size>0 AND target_account_id=$1
	`, targetAccountID)
	assertExplainUsesIndex(t, ctx, conn, "idx_request_audit_upload_jobs_local_archive_usage", `
		SELECT COALESCE(SUM(file_size),0)
		FROM request_audit_upload_jobs
		WHERE local_path<>'' AND file_size>0
	`)
}

func TestBaiduNetdiskBatchRepository_Postgres(t *testing.T) {
	if err := exec.Command("docker", "info").Run(); err != nil {
		t.Skip("docker is required for migration integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	container, err := tcpostgres.Run(
		ctx,
		"postgres:18.1-alpine3.23",
		tcpostgres.WithDatabase("sub2api_test"),
		tcpostgres.WithUsername("postgres"),
		tcpostgres.WithPassword("postgres"),
		tcpostgres.BasicWaitStrategies(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, container.Terminate(context.Background())) })

	dsn, err := container.ConnectionString(ctx, "sslmode=disable", "TimeZone=Asia/Shanghai")
	require.NoError(t, err)
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.NoError(t, db.PingContext(ctx))

	_, err = db.ExecContext(ctx, "CREATE TABLE users (id BIGSERIAL PRIMARY KEY)")
	require.NoError(t, err)
	for _, migration := range []string{
		"222_request_audit_files.sql",
		"224_baidu_netdisk_upload.sql",
		"225_request_audit_upload_cleanup.sql",
		"228_request_audit_upload_routing.sql",
		"230_request_audit_upload_batch_jobs.sql",
		"231_request_audit_upload_batch_runtime.sql",
	} {
		execTransactionalMigration(t, ctx, db, migration)
	}
	execNonTransactionalMigration(t, ctx, db, "230a_request_audit_upload_batch_jobs_indexes_notx.sql")
	execNonTransactionalMigration(t, ctx, db, "231a_request_audit_upload_batch_runtime_indexes_notx.sql")
	execTransactionalMigration(t, ctx, db, "231b_request_audit_upload_batch_runtime_validate.sql")
	execNonTransactionalMigration(t, ctx, db, "235a_request_audit_upload_packaging_claim_indexes_notx.sql")

	uploads := repository.ProvideBaiduNetdiskUploadRepository(repository.NewRequestAuditUploadRepository(db), nil)
	planner, ok := uploads.(service.BaiduNetdiskUploadBatchPlanningRepository)
	require.True(t, ok)
	packaging, ok := uploads.(service.BaiduNetdiskPackagingLeaseRepository)
	require.True(t, ok)
	queue, ok := uploads.(service.BaiduNetdiskUploadQueueRepository)
	require.True(t, ok)
	renewer, ok := uploads.(service.BaiduNetdiskUploadJobLeaseRenewer)
	require.True(t, ok)

	now := time.Now().UTC().Truncate(time.Microsecond)
	const owner = "batch-integration-owner"
	accountID := insertBaiduRoutingAccount(t, ctx, db, "batch-repository")
	_, err = db.ExecContext(ctx, `UPDATE baidu_netdisk_accounts SET remote_root='/apps/sub2api',lease_owner=$2,lease_expires_at=$3 WHERE id=$1`, accountID, owner, now.Add(time.Hour))
	require.NoError(t, err)
	groupID := insertBaiduRoutingGroup(t, ctx, db, "batch-repository", accountID, "audit/gpt-5")

	firstDay := time.Date(2026, 8, 17, 0, 1, 0, 0, time.UTC)
	disabledGroupID := insertBaiduRoutingGroup(t, ctx, db, "batch-repository-disabled", accountID, "audit/disabled")
	_, err = db.ExecContext(ctx, `UPDATE request_audit_upload_model_groups SET enabled=FALSE WHERE id=$1`, disabledGroupID)
	require.NoError(t, err)
	otherAccountID := insertBaiduRoutingAccount(t, ctx, db, "batch-repository-other")
	mismatchedGroupID := insertBaiduRoutingGroup(t, ctx, db, "batch-repository-mismatched", otherAccountID, "audit/mismatched")
	disabledSeedID := insertBaiduBatchRoutedItem(t, ctx, db, accountID, disabledGroupID, "disabled-model", "audit/disabled", firstDay.Add(-time.Minute), 8, strings.Repeat("7", 64))
	mismatchedSeedID := insertBaiduBatchRoutedItem(t, ctx, db, accountID, mismatchedGroupID, "mismatched-model", "audit/mismatched", firstDay.Add(-30*time.Second), 9, strings.Repeat("8", 64))
	firstID := insertBaiduBatchRoutedItem(t, ctx, db, accountID, groupID, "gpt-5", "audit/gpt-5", firstDay, 10, strings.Repeat("a", 64))
	secondID := insertBaiduBatchRoutedItem(t, ctx, db, accountID, groupID, "gpt-5", "audit/gpt-5", firstDay.Add(23*time.Hour), 20, strings.Repeat("b", 64))
	differentDirID := insertBaiduBatchRoutedItem(t, ctx, db, accountID, groupID, "gpt-5", "audit/gpt-5-snapshot", firstDay.Add(time.Hour), 30, strings.Repeat("c", 64))
	nextDayID := insertBaiduBatchRoutedItem(t, ctx, db, accountID, groupID, "gpt-5", "audit/gpt-5", firstDay.AddDate(0, 0, 1), 40, strings.Repeat("d", 64))

	batch, planned, err := planner.PlanNextBatch(ctx, accountID, owner, now, service.BaiduNetdiskUploadBatchLimits{})
	require.NoError(t, err)
	require.True(t, planned)
	require.Equal(t, []int64{firstID, secondID}, []int64{batch.Items[0].ID, batch.Items[1].ID})
	require.Equal(t, int64(30), batch.Job.SourceBytes)
	require.Equal(t, "2026-08-17", batch.Job.SourceDate, "batch dates must use UTC even when the database session uses Asia/Shanghai")
	require.Equal(t, "audit/gpt-5", batch.Job.RemoteDirSnapshot)
	require.Contains(t, batch.Job.RemotePath, "/2026/08/17/audit-2026-08-17-")
	var blockedSeedCount int
	err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM request_audit_upload_items WHERE id=ANY($1::bigint[]) AND status='pending' AND job_id IS NULL`, pq.Array([]int64{disabledSeedID, mismatchedSeedID})).Scan(&blockedSeedCount)
	require.NoError(t, err)
	require.Equal(t, 2, blockedSeedCount, "ineligible oldest seeds must be skipped without blocking valid groups or mutating routed snapshots")

	differentDirBatch, planned, err := planner.PlanNextBatch(ctx, accountID, owner, now, service.BaiduNetdiskUploadBatchLimits{})
	require.NoError(t, err)
	require.True(t, planned)
	require.Equal(t, []int64{differentDirID}, []int64{differentDirBatch.Items[0].ID})
	require.Equal(t, "audit/gpt-5-snapshot", differentDirBatch.Job.RemoteDirSnapshot, "MD5 lookup must retain an exact remote_dir comparison")

	nextDayBatch, planned, err := planner.PlanNextBatch(ctx, accountID, owner, now, service.BaiduNetdiskUploadBatchLimits{})
	require.NoError(t, err)
	require.True(t, planned)
	require.Equal(t, []int64{nextDayID}, []int64{nextDayBatch.Items[0].ID})
	require.Equal(t, "2026-08-18", nextDayBatch.Job.SourceDate)
	_, err = db.ExecContext(ctx, `UPDATE request_audit_upload_jobs SET status='ready' WHERE id=ANY($1::bigint[])`, pq.Array([]int64{batch.Job.ID, differentDirBatch.Job.ID, nextDayBatch.Job.ID}))
	require.NoError(t, err)

	concurrentIDs := []int64{
		insertBaiduBatchRoutedItem(t, ctx, db, accountID, groupID, "gpt-5", "audit/concurrent", firstDay, 50, strings.Repeat("e", 64)),
		insertBaiduBatchRoutedItem(t, ctx, db, accountID, groupID, "gpt-5", "audit/concurrent", firstDay.Add(time.Minute), 60, strings.Repeat("f", 64)),
	}

	itemLockTx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	var lockedOldestItemID int64
	err = itemLockTx.QueryRowContext(ctx, `
		SELECT item.id
		FROM request_audit_upload_items AS item
		JOIN request_audit_upload_model_groups AS seed_group ON seed_group.id=item.model_group_id
		WHERE item.target_account_id=$1
		  AND seed_group.enabled=TRUE
		  AND seed_group.target_account_id=$1
		  AND item.routing_status='routed'
		  AND item.status='pending'
		  AND item.job_id IS NULL
		  AND item.source_audit_file_id IS NOT NULL
		  AND item.source_created_at IS NOT NULL
		ORDER BY item.source_created_at,item.source_audit_file_id,item.id
		LIMIT 1 FOR UPDATE OF item
	`, accountID).Scan(&lockedOldestItemID)
	require.NoError(t, err)
	require.Equal(t, concurrentIDs[0], lockedOldestItemID)

	planCtx, planCancel := context.WithTimeout(ctx, 2*time.Second)
	skippedItemBatch, planned, err := planner.PlanNextBatch(planCtx, accountID, owner, now, service.BaiduNetdiskUploadBatchLimits{MaxFiles: 1})
	planCancel()
	require.NoError(t, err)
	require.True(t, planned)
	require.Equal(t, []int64{concurrentIDs[1]}, []int64{skippedItemBatch.Items[0].ID}, "planning must skip the independently locked oldest eligible item")
	require.NoError(t, itemLockTx.Rollback())

	releasedItemBatch, planned, err := planner.PlanNextBatch(ctx, accountID, owner, now, service.BaiduNetdiskUploadBatchLimits{MaxFiles: 1})
	require.NoError(t, err)
	require.True(t, planned)
	require.Equal(t, []int64{concurrentIDs[0]}, []int64{releasedItemBatch.Items[0].ID}, "the previously locked item must remain plannable after the lock is released")

	jobLockTx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	var lockedOldestJobID int64
	err = jobLockTx.QueryRowContext(ctx, `
		SELECT id
		FROM request_audit_upload_jobs
		WHERE target_account_id=$1
		  AND archive_version=2
		  AND status='packaging'
		  AND lease_expires_at IS NULL
		  AND attempt_count<5
		ORDER BY source_date,id
		LIMIT 1 FOR UPDATE
	`, accountID).Scan(&lockedOldestJobID)
	require.NoError(t, err)
	require.Equal(t, skippedItemBatch.Job.ID, lockedOldestJobID)

	claimCtx, claimCancel := context.WithTimeout(ctx, 2*time.Second)
	skippedJobBatch, claimed, err := packaging.ClaimNextPackagingJob(claimCtx, accountID, owner, now, now.Add(5*time.Minute), 5)
	claimCancel()
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, releasedItemBatch.Job.ID, skippedJobBatch.Job.ID, "claiming must skip the independently locked oldest packaging job")
	require.NoError(t, jobLockTx.Rollback())

	releasedJobBatch, claimed, err := packaging.ClaimNextPackagingJob(ctx, accountID, owner, now, now.Add(5*time.Minute), 5)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, lockedOldestJobID, releasedJobBatch.Job.ID, "the previously locked packaging job must remain claimable after the lock is released")
	claimedJobs := []service.BaiduNetdiskUploadBatch{skippedJobBatch, releasedJobBatch}

	renewed, err := renewer.RenewJobLease(ctx, claimedJobs[0].Job.ID, "wrong-owner", now.Add(10*time.Minute))
	require.NoError(t, err)
	require.False(t, renewed)
	renewed, err = renewer.RenewJobLease(ctx, claimedJobs[0].Job.ID, owner, now.Add(10*time.Minute))
	require.NoError(t, err)
	require.True(t, renewed)

	artifact := service.BaiduNetdiskUploadArtifact{
		LocalPath:  "/var/lib/sub2api/batch-integration.zip",
		RemotePath: claimedJobs[0].Job.RemotePath,
		SHA256:     strings.Repeat("1", 64),
		Size:       4096,
	}
	completed, applied, err := packaging.CompletePackaging(ctx, claimedJobs[0].Job.ID, owner, artifact)
	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, service.BaiduUploadJobReady, completed.Status)
	var completedItemStatus string
	err = db.QueryRowContext(ctx, `SELECT status FROM request_audit_upload_items WHERE job_id=$1`, completed.ID).Scan(&completedItemStatus)
	require.NoError(t, err)
	require.Equal(t, "packaged", completedItemStatus)

	failedCount, applied, err := packaging.FailPackaging(ctx, claimedJobs[1].Job.ID, owner, "Bearer secret /private/archive.zip")
	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, 1, failedCount)
	var failedStatus, failedPhase, failedError, failedItemStatus string
	var failedAttempts, failedItemAttempts int
	err = db.QueryRowContext(ctx, `
		SELECT job.status,job.failure_phase,job.last_error,job.attempt_count,item.status,item.attempt_count
		FROM request_audit_upload_jobs AS job
		JOIN request_audit_upload_items AS item ON item.job_id=job.id
		WHERE job.id=$1
	`, claimedJobs[1].Job.ID).Scan(&failedStatus, &failedPhase, &failedError, &failedAttempts, &failedItemStatus, &failedItemAttempts)
	require.NoError(t, err)
	require.Equal(t, "failed", failedStatus)
	require.Equal(t, "packaging", failedPhase)
	require.NotContains(t, failedError, "secret")
	require.NotContains(t, failedError, "/private/archive.zip")
	require.Equal(t, "failed", failedItemStatus)
	require.Equal(t, failedAttempts, failedItemAttempts)

	beforePackagingRetry := time.Now().UTC()
	_, claimed, err = packaging.ClaimNextPackagingJob(ctx, accountID, owner, beforePackagingRetry, time.Now().UTC().Add(5*time.Minute), 5)
	require.NoError(t, err)
	require.False(t, claimed, "failed packaging must not be reclaimed before its exponential backoff is due")
	_, err = db.ExecContext(ctx, `UPDATE request_audit_upload_jobs SET updated_at=CLOCK_TIMESTAMP()-INTERVAL '31 seconds' WHERE id=$1`, claimedJobs[1].Job.ID)
	require.NoError(t, err)
	afterPackagingRetry := time.Now().UTC()
	reclaimed, claimed, err := packaging.ClaimNextPackagingJob(ctx, accountID, owner, afterPackagingRetry, time.Now().UTC().Add(5*time.Minute), 5)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, claimedJobs[1].Job.ID, reclaimed.Job.ID)
	require.Equal(t, failedAttempts+1, reclaimed.Job.Attempts)
	require.Equal(t, service.BaiduUploadItemPackaged, reclaimed.Items[0].Status)

	boundaryAccountID := insertBaiduRoutingAccount(t, ctx, db, "batch-repository-attempt-boundary")
	_, err = db.ExecContext(ctx, `UPDATE baidu_netdisk_accounts SET lease_owner=$2,lease_expires_at=$3 WHERE id=$1`, boundaryAccountID, owner, now.Add(time.Hour))
	require.NoError(t, err)
	boundaryGroupID := insertBaiduRoutingGroup(t, ctx, db, "batch-repository-attempt-boundary", boundaryAccountID, "audit/boundary")
	firstAtMaxMinusOneJob := insertBaiduBatchPackagingFixture(t, ctx, db, boundaryAccountID, boundaryGroupID, firstDay, 4, nil, "first-at-max-minus-one")
	expiredAtMaxJob := insertBaiduBatchPackagingFixture(t, ctx, db, boundaryAccountID, boundaryGroupID, firstDay.Add(time.Minute), 5, now.Add(-time.Minute), "expired-at-max")
	_ = insertBaiduBatchPackagingFixture(t, ctx, db, boundaryAccountID, boundaryGroupID, firstDay.Add(2*time.Minute), 6, now.Add(-time.Minute), "expired-above-max")

	boundaryBatch, claimed, err := packaging.ClaimNextPackagingJob(ctx, boundaryAccountID, owner, now, now.Add(time.Minute), 5)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, firstAtMaxMinusOneJob, boundaryBatch.Job.ID)
	require.Equal(t, 5, boundaryBatch.Job.Attempts, "a first claim at max-1 must increment to max")
	boundaryBatch, claimed, err = packaging.ClaimNextPackagingJob(ctx, boundaryAccountID, owner, now, now.Add(time.Minute), 5)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, expiredAtMaxJob, boundaryBatch.Job.ID)
	require.Equal(t, 5, boundaryBatch.Job.Attempts, "expired active attempt==max must be reclaimable without incrementing")
	require.False(t, boundaryBatch.Job.AttemptCharged)
	applied, err = packaging.RequeuePackaging(ctx, boundaryBatch.Job.ID, owner, "resource pressure", boundaryBatch.Job.AttemptCharged)
	require.NoError(t, err)
	require.True(t, applied)
	var requeuedPackagingStatus, requeuedPackagingOwner string
	var requeuedPackagingAttempts int
	var requeuedPackagingLeaseExpired bool
	err = db.QueryRowContext(ctx, `
		SELECT status,attempt_count,lease_owner,lease_expires_at IS NOT NULL AND lease_expires_at<CLOCK_TIMESTAMP()
		FROM request_audit_upload_jobs WHERE id=$1
	`, boundaryBatch.Job.ID).Scan(&requeuedPackagingStatus, &requeuedPackagingAttempts, &requeuedPackagingOwner, &requeuedPackagingLeaseExpired)
	require.NoError(t, err)
	require.Equal(t, "packaging", requeuedPackagingStatus)
	require.Equal(t, 5, requeuedPackagingAttempts)
	require.Empty(t, requeuedPackagingOwner)
	require.True(t, requeuedPackagingLeaseExpired)
	boundaryBatch, claimed, err = packaging.ClaimNextPackagingJob(ctx, boundaryAccountID, owner, time.Now().UTC(), time.Now().UTC().Add(time.Minute), 5)
	require.NoError(t, err)
	require.True(t, claimed, "a no-refund requeue at max must remain reclaimable")
	require.Equal(t, expiredAtMaxJob, boundaryBatch.Job.ID)
	require.Equal(t, 5, boundaryBatch.Job.Attempts)
	require.False(t, boundaryBatch.Job.AttemptCharged)
	_, claimed, err = packaging.ClaimNextPackagingJob(ctx, boundaryAccountID, owner, now, now.Add(time.Minute), 5)
	require.NoError(t, err)
	require.False(t, claimed, "expired active attempt>max must not be reclaimed")
	expiredBelowMaxJob := insertBaiduBatchPackagingFixture(t, ctx, db, boundaryAccountID, boundaryGroupID, firstDay.Add(3*time.Minute), 3, time.Now().UTC().Add(-time.Minute), "expired-below-max")
	belowMaxBatch, claimed, err := packaging.ClaimNextPackagingJob(ctx, boundaryAccountID, owner, time.Now().UTC(), time.Now().UTC().Add(time.Minute), 5)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, expiredBelowMaxJob, belowMaxBatch.Job.ID)
	require.Equal(t, 3, belowMaxBatch.Job.Attempts)
	require.False(t, belowMaxBatch.Job.AttemptCharged)
	applied, err = packaging.RequeuePackaging(ctx, belowMaxBatch.Job.ID, owner, "resource pressure", belowMaxBatch.Job.AttemptCharged)
	require.NoError(t, err)
	require.True(t, applied)
	belowMaxBatch, claimed, err = packaging.ClaimNextPackagingJob(ctx, boundaryAccountID, owner, time.Now().UTC(), time.Now().UTC().Add(time.Minute), 5)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, expiredBelowMaxJob, belowMaxBatch.Job.ID)
	require.Equal(t, 3, belowMaxBatch.Job.Attempts, "a no-refund requeue below max must not consume the next attempt")
	require.False(t, belowMaxBatch.Job.AttemptCharged)

	uploadBoundaryAccountID := insertBaiduRoutingAccount(t, ctx, db, "batch-repository-upload-attempt-boundary")
	_, err = db.ExecContext(ctx, `UPDATE baidu_netdisk_accounts SET lease_owner=$2,lease_expires_at=CLOCK_TIMESTAMP()+INTERVAL '1 hour' WHERE id=$1`, uploadBoundaryAccountID, owner)
	require.NoError(t, err)
	uploadBoundaryGroupID := insertBaiduRoutingGroup(t, ctx, db, "batch-repository-upload-attempt-boundary", uploadBoundaryAccountID, "audit/upload-boundary")
	uploadBoundaryJobID := insertBaiduBatchPackagingFixture(t, ctx, db, uploadBoundaryAccountID, uploadBoundaryGroupID, firstDay, 5, time.Now().UTC().Add(-time.Minute), "upload-expired-at-max")
	_, err = db.ExecContext(ctx, `
		UPDATE request_audit_upload_jobs
		SET status='uploading',local_path='/var/lib/sub2api/upload-boundary.zip',file_size=4096,sha256=$2
		WHERE id=$1
	`, uploadBoundaryJobID, strings.Repeat("9", 64))
	require.NoError(t, err)
	uploadClaim, claimed, err := queue.ClaimNextUploadJob(ctx, uploadBoundaryAccountID, owner, time.Now().UTC(), time.Now().UTC().Add(time.Minute), 5)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, 5, uploadClaim.Attempts)
	require.False(t, uploadClaim.AttemptCharged)
	_, applied, err = queue.RequeueLeasedUpload(ctx, uploadClaim.ID, owner, "quota unavailable", uploadClaim.AttemptCharged)
	require.NoError(t, err)
	require.True(t, applied)
	var requeuedUploadStatus, requeuedUploadOwner string
	var requeuedUploadAttempts int
	var requeuedUploadLeaseExpired bool
	err = db.QueryRowContext(ctx, `
		SELECT status,attempt_count,lease_owner,lease_expires_at IS NOT NULL AND lease_expires_at<CLOCK_TIMESTAMP()
		FROM request_audit_upload_jobs WHERE id=$1
	`, uploadClaim.ID).Scan(&requeuedUploadStatus, &requeuedUploadAttempts, &requeuedUploadOwner, &requeuedUploadLeaseExpired)
	require.NoError(t, err)
	require.Equal(t, "uploading", requeuedUploadStatus)
	require.Equal(t, 5, requeuedUploadAttempts)
	require.Empty(t, requeuedUploadOwner)
	require.True(t, requeuedUploadLeaseExpired)
	uploadClaim, claimed, err = queue.ClaimNextUploadJob(ctx, uploadBoundaryAccountID, owner, time.Now().UTC(), time.Now().UTC().Add(time.Minute), 5)
	require.NoError(t, err)
	require.True(t, claimed, "a no-refund upload requeue at max must remain reclaimable")
	require.Equal(t, 5, uploadClaim.Attempts)
	require.False(t, uploadClaim.AttemptCharged)
	_, applied, err = queue.RequeueLeasedUploadForPackaging(ctx, uploadClaim.ID, owner, "invalid archive", uploadClaim.AttemptCharged)
	require.NoError(t, err)
	require.True(t, applied)
	var repackagingStatus string
	var repackagingAttempts int
	var repackagingLeaseExpired bool
	err = db.QueryRowContext(ctx, `
		SELECT status,attempt_count,lease_expires_at IS NOT NULL AND lease_expires_at<CLOCK_TIMESTAMP()
		FROM request_audit_upload_jobs WHERE id=$1
	`, uploadClaim.ID).Scan(&repackagingStatus, &repackagingAttempts, &repackagingLeaseExpired)
	require.NoError(t, err)
	require.Equal(t, "packaging", repackagingStatus)
	require.Equal(t, 5, repackagingAttempts)
	require.True(t, repackagingLeaseExpired)
	repackagingClaim, claimed, err := packaging.ClaimNextPackagingJob(ctx, uploadBoundaryAccountID, owner, time.Now().UTC(), time.Now().UTC().Add(time.Minute), 5)
	require.NoError(t, err)
	require.True(t, claimed, "a no-refund repackaging requeue at max must remain reclaimable")
	require.Equal(t, 5, repackagingClaim.Job.Attempts)
	require.False(t, repackagingClaim.Job.AttemptCharged)
	uploadBelowMaxJobID := insertBaiduBatchPackagingFixture(t, ctx, db, uploadBoundaryAccountID, uploadBoundaryGroupID, firstDay.Add(time.Minute), 3, time.Now().UTC().Add(-time.Minute), "upload-expired-below-max")
	_, err = db.ExecContext(ctx, `
		UPDATE request_audit_upload_jobs
		SET status='uploading',local_path='/var/lib/sub2api/upload-boundary-below-max.zip',file_size=2048,sha256=$2
		WHERE id=$1
	`, uploadBelowMaxJobID, strings.Repeat("8", 64))
	require.NoError(t, err)
	uploadBelowMax, claimed, err := queue.ClaimNextUploadJob(ctx, uploadBoundaryAccountID, owner, time.Now().UTC(), time.Now().UTC().Add(time.Minute), 5)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, uploadBelowMaxJobID, uploadBelowMax.ID)
	require.Equal(t, 3, uploadBelowMax.Attempts)
	require.False(t, uploadBelowMax.AttemptCharged)
	_, applied, err = queue.RequeueLeasedUpload(ctx, uploadBelowMax.ID, owner, "quota unavailable", uploadBelowMax.AttemptCharged)
	require.NoError(t, err)
	require.True(t, applied)
	uploadBelowMax, claimed, err = queue.ClaimNextUploadJob(ctx, uploadBoundaryAccountID, owner, time.Now().UTC(), time.Now().UTC().Add(time.Minute), 5)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, uploadBelowMaxJobID, uploadBelowMax.ID)
	require.Equal(t, 3, uploadBelowMax.Attempts, "a no-refund upload requeue below max must not consume the next attempt")
	require.False(t, uploadBelowMax.AttemptCharged)

	for _, attempts := range []int{5, 3} {
		t.Run("packaging_handoff_attempt_"+strconv.Itoa(attempts), func(t *testing.T) {
			suffix := "packaging-handoff-" + strconv.Itoa(attempts)
			handoffAccountID := insertBaiduRoutingAccount(t, ctx, db, suffix)
			_, err := db.ExecContext(ctx, `UPDATE baidu_netdisk_accounts SET lease_owner=$2,lease_expires_at=CLOCK_TIMESTAMP()+INTERVAL '1 hour' WHERE id=$1`, handoffAccountID, owner)
			require.NoError(t, err)
			handoffGroupID := insertBaiduRoutingGroup(t, ctx, db, suffix, handoffAccountID, "audit/handoff")
			handoffJobID := insertBaiduBatchPackagingFixture(t, ctx, db, handoffAccountID, handoffGroupID, firstDay.Add(time.Duration(attempts)*time.Hour), attempts-1, nil, suffix)

			packagingClaim, claimed, err := packaging.ClaimNextPackagingJob(ctx, handoffAccountID, owner, time.Now().UTC(), time.Now().UTC().Add(time.Minute), 5)
			require.NoError(t, err)
			require.True(t, claimed)
			require.Equal(t, handoffJobID, packagingClaim.Job.ID)
			require.Equal(t, attempts, packagingClaim.Job.Attempts)
			require.True(t, packagingClaim.Job.AttemptCharged)

			artifact := service.BaiduNetdiskUploadArtifact{
				LocalPath:  "/var/lib/sub2api/" + suffix + ".zip",
				RemotePath: packagingClaim.Job.RemotePath,
				SHA256:     strings.Repeat(strconv.Itoa(attempts), 64),
				Size:       int64(1024 * attempts),
			}
			completed, applied, err := packaging.CompletePackaging(ctx, handoffJobID, owner, artifact)
			require.NoError(t, err)
			require.True(t, applied)
			require.Equal(t, service.BaiduUploadJobReady, completed.Status)
			require.Equal(t, attempts, completed.Attempts)
			require.NotNil(t, completed.LeaseUntil)
			require.Equal(t, time.Unix(0, 0).UTC(), *completed.LeaseUntil)

			uploadClaim, claimed, err := queue.ClaimNextUploadJob(ctx, handoffAccountID, owner, time.Now().UTC(), time.Now().UTC().Add(time.Minute), 5)
			require.NoError(t, err)
			require.True(t, claimed)
			require.Equal(t, handoffJobID, uploadClaim.ID)
			require.Equal(t, attempts, uploadClaim.Attempts, "packaging handoff must not charge a second attempt")
			require.False(t, uploadClaim.AttemptCharged)
		})
	}

	for _, attempts := range []int{5, 3} {
		t.Run("repackage_handoff_attempt_"+strconv.Itoa(attempts), func(t *testing.T) {
			suffix := "repackage-handoff-" + strconv.Itoa(attempts)
			handoffAccountID := insertBaiduRoutingAccount(t, ctx, db, suffix)
			_, err := db.ExecContext(ctx, `UPDATE baidu_netdisk_accounts SET lease_owner=$2,lease_expires_at=CLOCK_TIMESTAMP()+INTERVAL '1 hour' WHERE id=$1`, handoffAccountID, owner)
			require.NoError(t, err)
			handoffGroupID := insertBaiduRoutingGroup(t, ctx, db, suffix, handoffAccountID, "audit/handoff")
			handoffJobID := insertBaiduBatchPackagingFixture(t, ctx, db, handoffAccountID, handoffGroupID, firstDay.Add(time.Duration(attempts)*time.Hour), attempts, time.Now().UTC().Add(-time.Minute), suffix)
			_, err = db.ExecContext(ctx, `
				UPDATE request_audit_upload_jobs
				SET status='uploading',local_path=$2,file_size=$3,sha256=$4
				WHERE id=$1
			`, handoffJobID, "/var/lib/sub2api/"+suffix+"-stale.zip", int64(512*attempts), strings.Repeat(strconv.Itoa(attempts), 64))
			require.NoError(t, err)

			uploadClaim, claimed, err := queue.ClaimNextUploadJob(ctx, handoffAccountID, owner, time.Now().UTC(), time.Now().UTC().Add(time.Minute), 5)
			require.NoError(t, err)
			require.True(t, claimed)
			require.Equal(t, handoffJobID, uploadClaim.ID)
			require.Equal(t, attempts, uploadClaim.Attempts)
			require.False(t, uploadClaim.AttemptCharged)

			_, applied, err := queue.RequeueLeasedUploadForPackaging(ctx, handoffJobID, owner, "invalid archive", uploadClaim.AttemptCharged)
			require.NoError(t, err)
			require.True(t, applied)
			packagingClaim, claimed, err := packaging.ClaimNextPackagingJob(ctx, handoffAccountID, owner, time.Now().UTC(), time.Now().UTC().Add(time.Minute), 5)
			require.NoError(t, err)
			require.True(t, claimed)
			require.Equal(t, handoffJobID, packagingClaim.Job.ID)
			require.Equal(t, attempts, packagingClaim.Job.Attempts)
			require.False(t, packagingClaim.Job.AttemptCharged)

			artifact := service.BaiduNetdiskUploadArtifact{
				LocalPath:  "/var/lib/sub2api/" + suffix + ".zip",
				RemotePath: packagingClaim.Job.RemotePath,
				SHA256:     strings.Repeat(strconv.Itoa(attempts), 64),
				Size:       int64(1024 * attempts),
			}
			completed, applied, err := packaging.CompletePackaging(ctx, handoffJobID, owner, artifact)
			require.NoError(t, err)
			require.True(t, applied)
			require.Equal(t, service.BaiduUploadJobReady, completed.Status)
			require.Equal(t, attempts, completed.Attempts)
			require.NotNil(t, completed.LeaseUntil)
			require.Equal(t, time.Unix(0, 0).UTC(), *completed.LeaseUntil)

			uploadClaim, claimed, err = queue.ClaimNextUploadJob(ctx, handoffAccountID, owner, time.Now().UTC(), time.Now().UTC().Add(time.Minute), 5)
			require.NoError(t, err)
			require.True(t, claimed)
			require.Equal(t, handoffJobID, uploadClaim.ID)
			require.Equal(t, attempts, uploadClaim.Attempts, "repackage handoff must not charge another attempt")
			require.False(t, uploadClaim.AttemptCharged)
		})
	}

	databaseClockAccountID := insertBaiduRoutingAccount(t, ctx, db, "batch-repository-database-clock")
	_, err = db.ExecContext(ctx, `UPDATE baidu_netdisk_accounts SET lease_owner=$2,lease_expires_at=CLOCK_TIMESTAMP()+INTERVAL '1 hour' WHERE id=$1`, databaseClockAccountID, owner)
	require.NoError(t, err)
	databaseClockGroupID := insertBaiduRoutingGroup(t, ctx, db, "batch-repository-database-clock", databaseClockAccountID, "audit/database-clock")
	databaseClockJobItemID := insertBaiduBatchRoutedItem(t, ctx, db, databaseClockAccountID, databaseClockGroupID, "gpt-5", "audit/database-clock", firstDay, 11, strings.Repeat("2", 64))
	staleNow := now.Add(-24 * time.Hour)
	databaseClockBatch, planned, err := planner.PlanNextBatch(ctx, databaseClockAccountID, owner, staleNow, service.BaiduNetdiskUploadBatchLimits{MaxFiles: 1})
	require.NoError(t, err)
	require.True(t, planned)
	require.Equal(t, []int64{databaseClockJobItemID}, []int64{databaseClockBatch.Items[0].ID})
	databaseClockPendingItemID := insertBaiduBatchRoutedItem(t, ctx, db, databaseClockAccountID, databaseClockGroupID, "gpt-5", "audit/database-clock", firstDay.Add(time.Minute), 12, strings.Repeat("3", 64))
	_, err = db.ExecContext(ctx, `UPDATE baidu_netdisk_accounts SET lease_expires_at=CLOCK_TIMESTAMP()-INTERVAL '1 minute' WHERE id=$1`, databaseClockAccountID)
	require.NoError(t, err)

	expiredAccountCtx, expiredAccountCancel := context.WithTimeout(ctx, 2*time.Second)
	_, planned, err = planner.PlanNextBatch(expiredAccountCtx, databaseClockAccountID, owner, staleNow, service.BaiduNetdiskUploadBatchLimits{MaxFiles: 1})
	expiredAccountCancel()
	require.NoError(t, err)
	require.False(t, planned, "a stale caller clock must not revive an account lease already expired at the database")
	expiredAccountCtx, expiredAccountCancel = context.WithTimeout(ctx, 2*time.Second)
	_, claimed, err = packaging.ClaimNextPackagingJob(expiredAccountCtx, databaseClockAccountID, owner, staleNow, time.Now().UTC().Add(5*time.Minute), 5)
	expiredAccountCancel()
	require.NoError(t, err)
	require.False(t, claimed, "claiming must use the database clock for the account lease gate")
	var pendingStatus string
	var pendingJobID sql.NullInt64
	err = db.QueryRowContext(ctx, `SELECT status,job_id FROM request_audit_upload_items WHERE id=$1`, databaseClockPendingItemID).Scan(&pendingStatus, &pendingJobID)
	require.NoError(t, err)
	require.Equal(t, "pending", pendingStatus)
	require.False(t, pendingJobID.Valid)
	var databaseClockJobStatus, databaseClockJobOwner string
	var databaseClockJobAttempts int
	var databaseClockJobLease sql.NullTime
	err = db.QueryRowContext(ctx, `SELECT status,attempt_count,lease_owner,lease_expires_at FROM request_audit_upload_jobs WHERE id=$1`, databaseClockBatch.Job.ID).
		Scan(&databaseClockJobStatus, &databaseClockJobAttempts, &databaseClockJobOwner, &databaseClockJobLease)
	require.NoError(t, err)
	require.Equal(t, "packaging", databaseClockJobStatus)
	require.Zero(t, databaseClockJobAttempts)
	require.Empty(t, databaseClockJobOwner)
	require.False(t, databaseClockJobLease.Valid)

	expiredUntilAccountID := insertBaiduRoutingAccount(t, ctx, db, "batch-repository-expired-until")
	_, err = db.ExecContext(ctx, `UPDATE baidu_netdisk_accounts SET lease_owner=$2,lease_expires_at=CLOCK_TIMESTAMP()+INTERVAL '1 hour' WHERE id=$1`, expiredUntilAccountID, owner)
	require.NoError(t, err)
	expiredUntilGroupID := insertBaiduRoutingGroup(t, ctx, db, "batch-repository-expired-until", expiredUntilAccountID, "audit/expired-until")
	expiredUntilItemID := insertBaiduBatchRoutedItem(t, ctx, db, expiredUntilAccountID, expiredUntilGroupID, "gpt-5", "audit/expired-until", firstDay, 13, strings.Repeat("4", 64))
	expiredUntilBatch, planned, err := planner.PlanNextBatch(ctx, expiredUntilAccountID, owner, staleNow, service.BaiduNetdiskUploadBatchLimits{MaxFiles: 1})
	require.NoError(t, err)
	require.True(t, planned)
	_, err = db.ExecContext(ctx, `UPDATE request_audit_upload_items SET status='failed',last_error='preserve rollback state' WHERE id=$1`, expiredUntilItemID)
	require.NoError(t, err)
	expiredUntil := now.Add(-time.Hour)
	claimBeforeExpiredUntil := expiredUntil.Add(-time.Hour)
	expiredUntilCtx, expiredUntilCancel := context.WithTimeout(ctx, 2*time.Second)
	_, claimed, err = packaging.ClaimNextPackagingJob(expiredUntilCtx, expiredUntilAccountID, owner, claimBeforeExpiredUntil, expiredUntil, 5)
	expiredUntilCancel()
	require.NoError(t, err)
	require.False(t, claimed, "until may be after caller now but must still be rejected when it is not future at the database")
	var expiredUntilJobStatus, expiredUntilJobOwner, expiredUntilItemStatus, expiredUntilItemError string
	var expiredUntilJobAttempts int
	var expiredUntilJobLease sql.NullTime
	err = db.QueryRowContext(ctx, `
		SELECT job.status,job.attempt_count,job.lease_owner,job.lease_expires_at,item.status,item.last_error
		FROM request_audit_upload_jobs AS job
		JOIN request_audit_upload_items AS item ON item.job_id=job.id
		WHERE job.id=$1
	`, expiredUntilBatch.Job.ID).Scan(
		&expiredUntilJobStatus, &expiredUntilJobAttempts, &expiredUntilJobOwner,
		&expiredUntilJobLease, &expiredUntilItemStatus, &expiredUntilItemError,
	)
	require.NoError(t, err)
	require.Equal(t, "packaging", expiredUntilJobStatus)
	require.Zero(t, expiredUntilJobAttempts)
	require.Empty(t, expiredUntilJobOwner)
	require.False(t, expiredUntilJobLease.Valid)
	require.Equal(t, "failed", expiredUntilItemStatus)
	require.Equal(t, "preserve rollback state", expiredUntilItemError, "item recovery must roll back when the database rejects until")

	conflictAccountID := insertBaiduRoutingAccount(t, ctx, db, "batch-repository-plan-conflict")
	_, err = db.ExecContext(ctx, `UPDATE baidu_netdisk_accounts SET lease_owner=$2,lease_expires_at=$3 WHERE id=$1`, conflictAccountID, owner, now.Add(time.Hour))
	require.NoError(t, err)
	conflictGroupID := insertBaiduRoutingGroup(t, ctx, db, "batch-repository-plan-conflict", conflictAccountID, "audit/conflict")
	conflictItemID := insertBaiduBatchRoutedItem(t, ctx, db, conflictAccountID, conflictGroupID, "gpt-5", "audit/conflict", firstDay, 70, strings.Repeat("9", 64))
	var conflictSourceID int64
	err = db.QueryRowContext(ctx, `SELECT source_audit_file_id FROM request_audit_upload_items WHERE id=$1`, conflictItemID).Scan(&conflictSourceID)
	require.NoError(t, err)
	conflictPlanKey, err := service.BuildBaiduNetdiskUploadPlanKey(service.BaiduNetdiskUploadPlan{
		ArchiveVersion: 2,
		AccountID:      conflictAccountID,
		ModelGroupID:   conflictGroupID,
		RemoteDir:      "audit/conflict",
		SourceDate:     firstDay,
		Sources: []service.BaiduNetdiskUploadPlanSource{
			{SourceAuditFileID: conflictSourceID, SHA256: strings.Repeat("9", 64)},
		},
	})
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
		INSERT INTO request_audit_upload_jobs (
			target_account_id,model_group_id,remote_path,status,file_count,source_bytes,source_date,
			remote_dir_snapshot,archive_version,plan_key,failure_phase
		) VALUES ($1,$2,'/apps/sub2api/conflict.zip','packaging',1,70,$3,'audit/conflict',2,$4,'')
	`, conflictAccountID, conflictGroupID, firstDay.Format("2006-01-02"), conflictPlanKey)
	require.NoError(t, err)
	_, planned, err = planner.PlanNextBatch(ctx, conflictAccountID, owner, now, service.BaiduNetdiskUploadBatchLimits{})
	require.Error(t, err)
	require.False(t, planned)
	var conflictItemStatus string
	var conflictJobID sql.NullInt64
	err = db.QueryRowContext(ctx, `SELECT status,job_id FROM request_audit_upload_items WHERE id=$1`, conflictItemID).Scan(&conflictItemStatus, &conflictJobID)
	require.NoError(t, err)
	require.Equal(t, "pending", conflictItemStatus)
	require.False(t, conflictJobID.Valid, "plan-key conflict must roll back both the job insert and item binding")
}

func TestRequestAuditUploadUnmatchedRouting_Postgres(t *testing.T) {
	if err := exec.Command("docker", "info").Run(); err != nil {
		t.Skip("docker is required for migration integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	container, err := tcpostgres.Run(
		ctx,
		"postgres:18.1-alpine3.23",
		tcpostgres.WithDatabase("sub2api_test"),
		tcpostgres.WithUsername("postgres"),
		tcpostgres.WithPassword("postgres"),
		tcpostgres.BasicWaitStrategies(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, container.Terminate(context.Background())) })

	dsn, err := container.ConnectionString(ctx, "sslmode=disable", "TimeZone=UTC")
	require.NoError(t, err)
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.NoError(t, db.PingContext(ctx))

	_, err = db.ExecContext(ctx, "CREATE TABLE users (id BIGSERIAL PRIMARY KEY)")
	require.NoError(t, err)
	execTransactionalMigration(t, ctx, db, "222_request_audit_files.sql")
	execTransactionalMigration(t, ctx, db, "224_baidu_netdisk_upload.sql")
	execTransactionalMigration(t, ctx, db, "225_request_audit_upload_cleanup.sql")
	execTransactionalMigration(t, ctx, db, "228_request_audit_upload_routing.sql")
	execNonTransactionalMigration(t, ctx, db, "229_request_audit_upload_unmatched_routing_notx.sql")
	execNonTransactionalMigration(t, ctx, db, "229_request_audit_upload_unmatched_routing_notx.sql")

	var indexDefinition, indexPredicate string
	err = db.QueryRowContext(ctx, `
		SELECT pg_get_indexdef(index.indexrelid), pg_get_expr(index.indpred, index.indrelid)
		FROM pg_index AS index
		JOIN pg_class AS class ON class.oid = index.indexrelid
		WHERE class.relname = 'idx_request_audit_upload_items_unmatched_model'
	`).Scan(&indexDefinition, &indexPredicate)
	require.NoError(t, err)
	require.Contains(t, indexDefinition, "(model_name, id)")
	require.Contains(t, indexPredicate, "routing_status")
	require.Contains(t, indexPredicate, "unmatched")

	activeAccountID := insertBaiduRoutingAccount(t, ctx, db, "routing-active")
	pausedAccountID := insertBaiduRoutingAccount(t, ctx, db, "routing-paused")
	originalAccountID := insertBaiduRoutingAccount(t, ctx, db, "routing-original")
	activeGroupID := insertBaiduRoutingGroup(t, ctx, db, "routing-active", activeAccountID, "active-dir")
	pausedGroupID := insertBaiduRoutingGroup(t, ctx, db, "routing-paused", pausedAccountID, "paused-dir")
	originalGroupID := insertBaiduRoutingGroup(t, ctx, db, "routing-original", originalAccountID, "original-dir")
	repo := repository.NewRequestAuditUploadRepository(db)

	retryAt := time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond)
	concurrentIDs := make([]int64, 0, 3)
	for range 3 {
		concurrentIDs = append(concurrentIDs, insertBaiduRoutingItem(
			t, ctx, db, "concurrent-model", nil, nil, "", "pending", "unmatched", 2, "waiting for route", retryAt,
		))
	}
	routes := map[string]service.BaiduNetdiskUploadRoute{
		"concurrent-model": {
			RoutingStatus: service.BaiduRoutingRouted,
			ModelGroupID:  activeGroupID,
			AccountID:     activeAccountID,
			RemoteDir:     "active-dir",
			Status:        service.BaiduUploadItemPending,
		},
	}
	lockTx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	var lockedID int64
	err = lockTx.QueryRowContext(ctx, `
		SELECT id FROM request_audit_upload_items
		WHERE routing_status='unmatched' AND model_name='concurrent-model'
		ORDER BY id LIMIT 1 FOR UPDATE
	`).Scan(&lockedID)
	require.NoError(t, err)
	require.Equal(t, concurrentIDs[0], lockedID)

	routeCtx, routeCancel := context.WithTimeout(ctx, 2*time.Second)
	concurrentResult, err := repo.RouteUnmatched(routeCtx, routes, 2)
	routeCancel()
	require.NoError(t, err)
	require.Equal(t, service.BaiduNetdiskUploadRoutingResult{Routed: 2}, concurrentResult, "the competing transaction must skip the locked smallest item")
	var lockedRoutingStatus string
	err = db.QueryRowContext(ctx, "SELECT routing_status FROM request_audit_upload_items WHERE id=$1", lockedID).Scan(&lockedRoutingStatus)
	require.NoError(t, err)
	require.Equal(t, "unmatched", lockedRoutingStatus)
	require.NoError(t, lockTx.Rollback())

	remainingResult, err := repo.RouteUnmatched(ctx, routes, 2)
	require.NoError(t, err)
	require.Equal(t, service.BaiduNetdiskUploadRoutingResult{Routed: 1}, remainingResult)
	for _, itemID := range concurrentIDs {
		var modelGroupID, accountID sql.NullInt64
		var remoteDir, status, routingStatus, lastError string
		var attempts int
		var nextRetry sql.NullTime
		err = db.QueryRowContext(ctx, `
			SELECT model_group_id,target_account_id,remote_dir,status,routing_status,
			       routing_attempt_count,routing_last_error,routing_next_retry_at
			FROM request_audit_upload_items WHERE id=$1
		`, itemID).Scan(&modelGroupID, &accountID, &remoteDir, &status, &routingStatus, &attempts, &lastError, &nextRetry)
		require.NoError(t, err)
		require.Equal(t, activeGroupID, modelGroupID.Int64)
		require.Equal(t, activeAccountID, accountID.Int64)
		require.Equal(t, "active-dir", remoteDir)
		require.Equal(t, "pending", status)
		require.Equal(t, "routed", routingStatus)
		require.Equal(t, 3, attempts, "locked and skipped items must each be routed exactly once")
		require.Empty(t, lastError)
		require.False(t, nextRetry.Valid)
	}

	pausedItemID := insertBaiduRoutingItem(t, ctx, db, "paused-model", nil, nil, "", "pending", "unmatched", 0, "not ready", retryAt)
	stableRetryAt := retryAt.Add(time.Hour)
	routedItemID := insertBaiduRoutingItem(t, ctx, db, "stable-model", originalGroupID, originalAccountID, "original-dir", "uploaded", "routed", 7, "keep me", stableRetryAt)
	unrelatedItemID := insertBaiduRoutingItem(t, ctx, db, "unrelated-model", nil, nil, "", "pending", "unmatched", 0, "", nil)
	result, err := repo.RouteUnmatched(ctx, map[string]service.BaiduNetdiskUploadRoute{
		"paused-model": {
			RoutingStatus: service.BaiduRoutingRouted,
			ModelGroupID:  pausedGroupID,
			AccountID:     pausedAccountID,
			RemoteDir:     "paused-dir",
			Status:        service.BaiduUploadItemPaused,
		},
		"stable-model": {
			RoutingStatus: service.BaiduRoutingRouted,
			ModelGroupID:  activeGroupID,
			AccountID:     activeAccountID,
			RemoteDir:     "replacement-dir",
			Status:        service.BaiduUploadItemPending,
		},
	}, 10)
	require.NoError(t, err)
	require.Equal(t, service.BaiduNetdiskUploadRoutingResult{Paused: 1}, result)

	var modelGroupID, accountID sql.NullInt64
	var remoteDir, status, routingStatus, lastError string
	var attempts int
	var nextRetry sql.NullTime
	err = db.QueryRowContext(ctx, `
		SELECT model_group_id,target_account_id,remote_dir,status,routing_status,
		       routing_attempt_count,routing_last_error,routing_next_retry_at
		FROM request_audit_upload_items WHERE id=$1
	`, pausedItemID).Scan(&modelGroupID, &accountID, &remoteDir, &status, &routingStatus, &attempts, &lastError, &nextRetry)
	require.NoError(t, err)
	require.Equal(t, pausedGroupID, modelGroupID.Int64)
	require.Equal(t, pausedAccountID, accountID.Int64)
	require.Equal(t, "paused-dir", remoteDir)
	require.Equal(t, "paused", status)
	require.Equal(t, "routed", routingStatus)
	require.Equal(t, 1, attempts)
	require.Empty(t, lastError)
	require.False(t, nextRetry.Valid)

	err = db.QueryRowContext(ctx, `
		SELECT model_group_id,target_account_id,remote_dir,status,routing_status,
		       routing_attempt_count,routing_last_error,routing_next_retry_at
		FROM request_audit_upload_items WHERE id=$1
	`, routedItemID).Scan(&modelGroupID, &accountID, &remoteDir, &status, &routingStatus, &attempts, &lastError, &nextRetry)
	require.NoError(t, err)
	require.Equal(t, originalGroupID, modelGroupID.Int64)
	require.Equal(t, originalAccountID, accountID.Int64)
	require.Equal(t, "original-dir", remoteDir)
	require.Equal(t, "uploaded", status)
	require.Equal(t, "routed", routingStatus)
	require.Equal(t, 7, attempts)
	require.Equal(t, "keep me", lastError)
	require.True(t, nextRetry.Valid)
	require.WithinDuration(t, stableRetryAt, nextRetry.Time, time.Microsecond)
	err = db.QueryRowContext(ctx, "SELECT routing_status FROM request_audit_upload_items WHERE id=$1", unrelatedItemID).Scan(&routingStatus)
	require.NoError(t, err)
	require.Equal(t, "unmatched", routingStatus)

	rollbackRetryAt := retryAt.Add(2 * time.Hour)
	rollbackFirstID := insertBaiduRoutingItem(t, ctx, db, "rollback-first", nil, nil, "", "pending", "unmatched", 3, "retry me", rollbackRetryAt)
	rollbackSecondID := insertBaiduRoutingItem(t, ctx, db, "rollback-second", nil, nil, "", "pending", "unmatched", 3, "retry me", rollbackRetryAt)
	rollbackResult, err := repo.RouteUnmatched(ctx, map[string]service.BaiduNetdiskUploadRoute{
		"rollback-first": {
			RoutingStatus: service.BaiduRoutingRouted,
			ModelGroupID:  activeGroupID,
			AccountID:     activeAccountID,
			RemoteDir:     "active-dir",
			Status:        service.BaiduUploadItemPending,
		},
		"rollback-second": {
			RoutingStatus: service.BaiduRoutingRouted,
			ModelGroupID:  999999,
			AccountID:     999999,
			RemoteDir:     "invalid-dir",
			Status:        service.BaiduUploadItemPending,
		},
	}, 2)
	require.Error(t, err)
	require.Equal(t, service.BaiduNetdiskUploadRoutingResult{}, rollbackResult)
	for _, itemID := range []int64{rollbackFirstID, rollbackSecondID} {
		err = db.QueryRowContext(ctx, `
			SELECT model_group_id,target_account_id,remote_dir,status,routing_status,
			       routing_attempt_count,routing_last_error,routing_next_retry_at
			FROM request_audit_upload_items WHERE id=$1
		`, itemID).Scan(&modelGroupID, &accountID, &remoteDir, &status, &routingStatus, &attempts, &lastError, &nextRetry)
		require.NoError(t, err)
		require.False(t, modelGroupID.Valid)
		require.False(t, accountID.Valid)
		require.Empty(t, remoteDir)
		require.Equal(t, "pending", status)
		require.Equal(t, "unmatched", routingStatus)
		require.Equal(t, 3, attempts)
		require.Equal(t, "retry me", lastError)
		require.True(t, nextRetry.Valid)
		require.WithinDuration(t, rollbackRetryAt, nextRetry.Time, time.Microsecond)
	}
}

func execTransactionalMigration(t *testing.T, ctx context.Context, db *sql.DB, name string) {
	t.Helper()
	raw, err := dbmigrations.FS.ReadFile(name)
	require.NoError(t, err)

	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, string(raw))
	if err != nil {
		_ = tx.Rollback()
		require.NoError(t, err)
	}
	require.NoError(t, tx.Commit())
}

func requirePostgresConstraintError(t *testing.T, err error, code, constraint string) {
	t.Helper()
	require.Error(t, err)
	var pqErr *pq.Error
	require.ErrorAs(t, err, &pqErr)
	require.Equal(t, pq.ErrorCode(code), pqErr.Code)
	require.Equal(t, constraint, pqErr.Constraint)
}

func insertBatchRuntimeJob(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
	accountID, groupID int64,
	archiveVersion, fileCount int,
	remoteDir, planKey, failurePhase string,
) int64 {
	t.Helper()
	var id int64
	err := db.QueryRowContext(ctx, `
		INSERT INTO request_audit_upload_jobs (
			target_account_id,model_group_id,status,file_count,source_bytes,source_date,
			remote_dir_snapshot,archive_version,plan_key,failure_phase
		)
		VALUES ($1,$2,'packaging',$3,0,'2026-08-17',$4,$5,$6,$7)
		RETURNING id
	`, accountID, groupID, fileCount, remoteDir, archiveVersion, planKey, failurePhase).Scan(&id)
	require.NoError(t, err)
	return id
}

func assertBatchRuntimeConstraintsValidated(t *testing.T, ctx context.Context, db *sql.DB, expected bool) {
	t.Helper()
	rows, err := db.QueryContext(ctx, `
		SELECT conname,convalidated
		FROM pg_constraint
		WHERE conrelid='request_audit_upload_jobs'::regclass
		  AND conname IN (
			'request_audit_upload_jobs_failure_phase_check',
			'request_audit_upload_jobs_archive_v2_metadata_check'
		  )
		ORDER BY conname
	`)
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()

	count := 0
	for rows.Next() {
		var name string
		var validated bool
		require.NoError(t, rows.Scan(&name, &validated))
		require.Equal(t, expected, validated, name)
		count++
	}
	require.NoError(t, rows.Err())
	require.Equal(t, 2, count)
}

func insertBatchRuntimeClaimFixtures(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
	targetAccountID, targetGroupID, otherAccountID, otherGroupID int64,
) {
	t.Helper()
	_, err := db.ExecContext(ctx, `
		INSERT INTO request_audit_upload_jobs (
			target_account_id,model_group_id,status,attempt_count,lease_expires_at,
			file_count,source_bytes,source_date,remote_dir_snapshot,archive_version,plan_key,failure_phase
		)
		SELECT $1,$2,
		       CASE WHEN fixture_id <= 15000 THEN 'packaging' ELSE 'ready' END,
		       0,NULL,1,1,
		       DATE '2025-01-01' + ((fixture_id % 365)::INTEGER),
		       'audit/performance',2,
		       'v2:' || MD5('batch-runtime-a-' || fixture_id::TEXT) || MD5('batch-runtime-b-' || fixture_id::TEXT),
		       ''
		FROM generate_series(1,30000) AS fixture(fixture_id)
	`, otherAccountID, otherGroupID)
	require.NoError(t, err)

	now := time.Now().UTC()
	fixtures := []struct {
		status       string
		failurePhase string
		attempts     int
		leaseUntil   any
		sourceDate   string
		planDigit    string
	}{
		{status: "packaging", attempts: 4, sourceDate: "2024-01-01", planDigit: "0"},
		{status: "packaging", attempts: 5, leaseUntil: now.Add(-time.Minute), sourceDate: "2024-01-02", planDigit: "1"},
		{status: "failed", failurePhase: "packaging", attempts: 4, sourceDate: "2024-01-03", planDigit: "2"},
		{status: "ready", attempts: 4, sourceDate: "2024-01-04", planDigit: "3"},
		{status: "uploading", attempts: 5, leaseUntil: now.Add(-time.Minute), sourceDate: "2024-01-05", planDigit: "4"},
		{status: "failed", failurePhase: "uploading", attempts: 4, sourceDate: "2024-01-06", planDigit: "5"},
	}
	for _, fixture := range fixtures {
		_, err = db.ExecContext(ctx, `
			INSERT INTO request_audit_upload_jobs (
				target_account_id,model_group_id,status,attempt_count,lease_expires_at,
				file_count,source_bytes,source_date,remote_dir_snapshot,archive_version,plan_key,failure_phase
			)
			VALUES ($1,$2,$3,$4,$5,1,1,$6,'audit/gpt-5',2,$7,$8)
		`, targetAccountID, targetGroupID, fixture.status, fixture.attempts, fixture.leaseUntil,
			fixture.sourceDate, "v2:"+strings.Repeat(fixture.planDigit, 64), fixture.failurePhase)
		require.NoError(t, err)
	}
}

type postgresExplainDocument struct {
	Plan          postgresExplainPlan `json:"Plan"`
	PlanningTime  float64             `json:"Planning Time"`
	ExecutionTime float64             `json:"Execution Time"`
}

type postgresExplainPlan struct {
	NodeType            string                `json:"Node Type"`
	IndexName           string                `json:"Index Name"`
	ActualRows          float64               `json:"Actual Rows"`
	ActualLoops         float64               `json:"Actual Loops"`
	RowsRemovedByFilter float64               `json:"Rows Removed by Filter"`
	Plans               []postgresExplainPlan `json:"Plans"`
}

func assertClaimExplainUsesOrderedIndex(t *testing.T, ctx context.Context, conn *sql.Conn, indexName, query string, args ...any) {
	t.Helper()
	var raw []byte
	err := conn.QueryRowContext(ctx, "EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) "+query, args...).Scan(&raw)
	require.NoError(t, err)

	var documents []postgresExplainDocument
	require.NoError(t, json.Unmarshal(raw, &documents))
	require.Len(t, documents, 1)

	var foundIndexScan bool
	var targetIndexPlan postgresExplainPlan
	var sortNodes []string
	var walk func(postgresExplainPlan)
	walk = func(plan postgresExplainPlan) {
		if plan.NodeType == "Index Scan" && plan.IndexName == indexName {
			foundIndexScan = true
			targetIndexPlan = plan
		}
		if strings.Contains(plan.NodeType, "Sort") {
			sortNodes = append(sortNodes, plan.NodeType)
		}
		for _, child := range plan.Plans {
			walk(child)
		}
	}
	walk(documents[0].Plan)

	require.True(t, foundIndexScan, "expected ordered Index Scan on %s: %s", indexName, string(raw))
	require.Empty(t, sortNodes, "claim plan must not sort before LIMIT 1: %s", string(raw))
	require.EqualValues(t, 1, targetIndexPlan.ActualLoops, "claim index should be scanned once: %s", string(raw))
	require.EqualValues(t, 1, targetIndexPlan.ActualRows, "claim fixture must return one row through LIMIT 1: %s", string(raw))
	require.LessOrEqual(t, targetIndexPlan.RowsRemovedByFilter, float64(8), "selective claim fixture must not scan a large candidate prefix: %s", string(raw))
	t.Logf(
		"%s: Index Scan rows=%.0f removed=%.0f loops=%.0f, planning %.3f ms, execution %.3f ms",
		indexName,
		targetIndexPlan.ActualRows,
		targetIndexPlan.RowsRemovedByFilter,
		targetIndexPlan.ActualLoops,
		documents[0].PlanningTime,
		documents[0].ExecutionTime,
	)
}

func assertExplainUsesIndex(t *testing.T, ctx context.Context, conn *sql.Conn, indexName, query string, args ...any) {
	t.Helper()
	rows, err := conn.QueryContext(ctx, "EXPLAIN (COSTS OFF) "+query, args...)
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()

	var plan strings.Builder
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		plan.WriteString(line)
		plan.WriteByte('\n')
	}
	require.NoError(t, rows.Err())
	require.Contains(t, plan.String(), indexName)
}

func execNonTransactionalMigration(t *testing.T, ctx context.Context, db *sql.DB, name string) {
	t.Helper()
	raw, err := dbmigrations.FS.ReadFile(name)
	require.NoError(t, err)
	for _, statement := range strings.Split(string(raw), ";") {
		if strings.TrimSpace(statement) == "" {
			continue
		}
		_, err = db.ExecContext(ctx, statement)
		require.NoError(t, err)
	}
}

func insertAuditSource(t *testing.T, ctx context.Context, db *sql.DB, requestID, path string, size int64, sha string) int64 {
	t.Helper()
	var id int64
	err := db.QueryRowContext(ctx, `
		INSERT INTO request_audit_files (
			request_id, user_id, api_key_id, protocol, endpoint,
			schema_version, file_path, file_size, sha256, created_at
		)
		VALUES ($1, 1, 1, 'openai', '/v1/chat/completions', 1, $2, $3, $4, NOW())
		RETURNING id
	`, requestID, path, size, sha).Scan(&id)
	require.NoError(t, err)
	return id
}

func insertUploadItem(t *testing.T, ctx context.Context, db *sql.DB, auditFileID int64, status string) int64 {
	t.Helper()
	var id int64
	err := db.QueryRowContext(ctx, `
		INSERT INTO request_audit_upload_items (audit_file_id, model_name, status)
		VALUES ($1, 'test-model', $2)
		RETURNING id
	`, auditFileID, status).Scan(&id)
	require.NoError(t, err)
	return id
}

func insertBaiduRoutingAccount(t *testing.T, ctx context.Context, db *sql.DB, suffix string) int64 {
	t.Helper()
	var id int64
	err := db.QueryRowContext(ctx, `
		INSERT INTO baidu_netdisk_accounts (name,baidu_uid,enabled,auth_status)
		VALUES ($1,$2,TRUE,'authorized')
		RETURNING id
	`, suffix, "uid-"+suffix).Scan(&id)
	require.NoError(t, err)
	return id
}

func insertBaiduRoutingGroup(t *testing.T, ctx context.Context, db *sql.DB, name string, accountID int64, remoteDir string) int64 {
	t.Helper()
	var id int64
	err := db.QueryRowContext(ctx, `
		INSERT INTO request_audit_upload_model_groups (name,target_account_id,remote_dir,enabled)
		VALUES ($1,$2,$3,TRUE)
		RETURNING id
	`, name, accountID, remoteDir).Scan(&id)
	require.NoError(t, err)
	return id
}

func insertBaiduRoutingItem(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
	model string,
	modelGroupID, accountID any,
	remoteDir, status, routingStatus string,
	routingAttempts int,
	routingLastError string,
	routingNextRetryAt any,
) int64 {
	t.Helper()
	var id int64
	err := db.QueryRowContext(ctx, `
		INSERT INTO request_audit_upload_items (
			model_name,model_group_id,target_account_id,remote_dir,status,routing_status,
			routing_attempt_count,routing_last_error,routing_next_retry_at
		)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
		RETURNING id
	`, model, modelGroupID, accountID, remoteDir, status, routingStatus, routingAttempts, routingLastError, routingNextRetryAt).Scan(&id)
	require.NoError(t, err)
	return id
}

func insertBaiduBatchRoutedItem(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
	accountID, groupID int64,
	model, remoteDir string,
	createdAt time.Time,
	size int64,
	sha string,
) int64 {
	t.Helper()
	requestID := "batch-" + strconv.FormatInt(createdAt.UnixNano(), 10) + "-" + strconv.FormatInt(size, 10) + "-" + sha[:8]
	sourcePath := "/audit/" + requestID + ".json"
	sourceID := insertAuditSource(t, ctx, db, requestID, sourcePath, size, sha)
	_, err := db.ExecContext(ctx, `UPDATE request_audit_files SET created_at=$2 WHERE id=$1`, sourceID, createdAt)
	require.NoError(t, err)
	var itemID int64
	err = db.QueryRowContext(ctx, `
		INSERT INTO request_audit_upload_items (
			audit_file_id,source_audit_file_id,source_request_id,source_file_path,source_file_size,
			source_file_sha256,source_created_at,model_name,model_group_id,target_account_id,
			remote_dir,status,routing_status,cleanup_status
		) VALUES ($1,$1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'pending','routed','waiting')
		RETURNING id
	`, sourceID, requestID, sourcePath, size, sha, createdAt, model, groupID, accountID, remoteDir).Scan(&itemID)
	require.NoError(t, err)
	return itemID
}

func insertBaiduBatchPackagingFixture(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
	accountID, groupID int64,
	createdAt time.Time,
	attempts int,
	leaseUntil any,
	suffix string,
) int64 {
	t.Helper()
	sha := strings.Repeat(strconv.Itoa((attempts%9)+1), 64)
	requestID := "batch-fixture-" + suffix
	sourcePath := "/audit/" + requestID + ".json"
	sourceID := insertAuditSource(t, ctx, db, requestID, sourcePath, int64(attempts+1), sha)
	_, err := db.ExecContext(ctx, `UPDATE request_audit_files SET created_at=$2 WHERE id=$1`, sourceID, createdAt)
	require.NoError(t, err)
	planKey, err := service.BuildBaiduNetdiskUploadPlanKey(service.BaiduNetdiskUploadPlan{
		ArchiveVersion: 2,
		AccountID:      accountID,
		ModelGroupID:   groupID,
		RemoteDir:      "audit/boundary",
		SourceDate:     createdAt,
		Sources: []service.BaiduNetdiskUploadPlanSource{
			{SourceAuditFileID: sourceID, SHA256: sha},
		},
	})
	require.NoError(t, err)
	var jobID int64
	err = db.QueryRowContext(ctx, `
		INSERT INTO request_audit_upload_jobs (
			target_account_id,model_group_id,remote_path,status,lease_owner,lease_expires_at,attempt_count,
			file_count,source_bytes,source_date,remote_dir_snapshot,archive_version,plan_key,failure_phase
		) VALUES ($1,$2,$3,'packaging','stale-worker',$4,$5,1,$6,$7,'audit/boundary',2,$8,'')
		RETURNING id
	`, accountID, groupID, "/apps/sub2api/audit/boundary/"+suffix+".zip", leaseUntil, attempts, int64(attempts+1), createdAt.Format("2006-01-02"), planKey).Scan(&jobID)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
		INSERT INTO request_audit_upload_items (
			audit_file_id,source_audit_file_id,source_request_id,source_file_path,source_file_size,
			source_file_sha256,source_created_at,model_name,model_group_id,target_account_id,
			remote_dir,status,routing_status,cleanup_status,job_id
		) VALUES ($1,$1,$2,$3,$4,$5,$6,'gpt-5',$7,$8,'audit/boundary','packaged','routed','waiting',$9)
	`, sourceID, requestID, sourcePath, int64(attempts+1), sha, createdAt, groupID, accountID, jobID)
	require.NoError(t, err)
	return jobID
}

func assertUploadSnapshot(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
	itemID, expectedSourceID int64,
	expectedRequestID, expectedPath string,
	expectedSize int64,
	expectedSHA, expectedCleanupStatus string,
) {
	t.Helper()
	var sourceID, size int64
	var requestID, path, sha, cleanupStatus string
	err := db.QueryRowContext(ctx, `
		SELECT source_audit_file_id, source_request_id, source_file_path,
		       source_file_size, source_file_sha256, cleanup_status
		FROM request_audit_upload_items
		WHERE id = $1
	`, itemID).Scan(&sourceID, &requestID, &path, &size, &sha, &cleanupStatus)
	require.NoError(t, err)
	require.Equal(t, expectedSourceID, sourceID)
	require.Equal(t, expectedRequestID, requestID)
	require.Equal(t, expectedPath, path)
	require.Equal(t, expectedSize, size)
	require.Equal(t, expectedSHA, sha)
	require.Equal(t, expectedCleanupStatus, cleanupStatus)
}
