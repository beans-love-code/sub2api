package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestServiceAccountIncludesRemainingQuota(t *testing.T) {
	item := BaiduNetdiskAccountListItem{ID: 7, QuotaTotal: 1024, QuotaUsed: 128}

	account := serviceAccount(item)

	require.Equal(t, int64(896), account.QuotaRemaining)
	payload, err := json.Marshal(account)
	require.NoError(t, err)
	require.Contains(t, string(payload), `"quota_remaining":896`)
}

func TestBaiduNetdiskRepositoryDoesNotReturnTokenPlaintext(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewBaiduNetdiskRepository(db)
	mock.ExpectQuery(regexp.QuoteMeta(baiduNetdiskAccountListSQL)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "name", "baidu_uid", "display_name", "enabled", "auth_status", "token_expires_at", "token_version", "scope", "remote_root", "app_key", "secret_key_ciphertext", "redirect_uri", "account_type_mode", "configured_account_type", "detected_account_type", "upload_concurrency", "part_size_bytes", "quota_total", "quota_used", "last_verified_at", "last_error", "version", "created_at", "updated_at"}).
			AddRow(7, "primary", "uid-7", "Netdisk", true, "authorized", time.Now(), int64(3), "basic,netdisk", "/apps/sub2api", "app-key", "secret-cipher", "oob", "auto", "", "personal", 8, int64(8<<20), int64(100), int64(20), time.Now(), "", int64(1), time.Now(), time.Now()))

	accounts, err := repo.ListAccounts(context.Background())
	require.NoError(t, err)
	require.Len(t, accounts, 1)
	require.Equal(t, "app-key", accounts[0].AppKey)
	require.True(t, accounts[0].SecretKeyConfigured)
	require.Equal(t, 8, accounts[0].UploadConcurrency)
	require.Equal(t, int64(8<<20), accounts[0].PartSizeBytes)
	payload, err := json.Marshal(accounts[0])
	require.NoError(t, err)
	require.NotContains(t, string(payload), "access_token")
	require.NotContains(t, string(payload), "refresh_token")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskRepositoryDefaultsRemoteRootOnCreate(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewBaiduNetdiskRepository(db)
	mock.ExpectQuery(regexp.QuoteMeta("INSERT INTO baidu_netdisk_accounts (name, baidu_uid, display_name, remote_root) VALUES ($1,$2,$3,$4) RETURNING id")).
		WithArgs("primary", "uid-7", "Netdisk", "/apps/sub2api").
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(7))

	id, err := repo.CreateAccount(context.Background(), BaiduNetdiskAccountInput{Name: "primary", BaiduUID: "uid-7", DisplayName: "Netdisk"})
	require.NoError(t, err)
	require.Equal(t, int64(7), id)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskRepositoryUpdatesRemoteRoot(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewBaiduNetdiskRepository(db)
	mock.ExpectExec(regexp.QuoteMeta("UPDATE baidu_netdisk_accounts SET remote_root=$2,version=version+1,updated_at=NOW() WHERE id=$1")).WithArgs(int64(7), "/apps/sub2api/new").WillReturnResult(sqlmock.NewResult(0, 1))

	err = repo.UpdateRemoteRoot(context.Background(), 7, `\apps\sub2api\new`)
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskRepositoryRejectsInvalidRemoteRootBeforeSQL(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewBaiduNetdiskRepository(db)

	err = repo.UpdateRemoteRoot(context.Background(), 7, "/apps/../outside")
	require.Error(t, err)
	require.Contains(t, err.Error(), "under /apps/")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskRepositoryReadsOAuthConfigWithoutReturningTokens(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewBaiduNetdiskRepository(db)
	mock.ExpectQuery(regexp.QuoteMeta("SELECT id, app_key, secret_key_ciphertext, redirect_uri, account_type_mode, configured_account_type, detected_account_type, upload_concurrency, part_size_bytes, access_token_ciphertext, refresh_token_ciphertext, token_expires_at, token_version FROM baidu_netdisk_accounts WHERE id = $1")).
		WithArgs(int64(7)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "app_key", "secret_key_ciphertext", "redirect_uri", "account_type_mode", "configured_account_type", "detected_account_type", "upload_concurrency", "part_size_bytes", "access_token_ciphertext", "refresh_token_ciphertext", "token_expires_at", "token_version"}).
			AddRow(7, "app-key", "secret-cipher", "oob", "auto", "", "personal", 8, int64(8<<20), "access-cipher", "refresh-cipher", time.Now(), int64(3)))

	credentials, err := repo.GetAccountCredentials(context.Background(), 7)
	require.NoError(t, err)
	require.Equal(t, "app-key", credentials.AppKey)
	require.Equal(t, "secret-cipher", credentials.SecretKeyCiphertext)
	require.Equal(t, "oob", credentials.RedirectURI)
	require.Equal(t, int64(8<<20), credentials.PartSizeBytes)
	require.Equal(t, "access-cipher", credentials.AccessTokenCiphertext)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskRepositoryUpdatesConfigAndMarksAuthorizedAccountForReauth(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewBaiduNetdiskRepository(db)
	secret := "new-secret-cipher"
	mock.ExpectExec("UPDATE baidu_netdisk_accounts").
		WithArgs(int64(7), "primary", "new-app", "https://example.test/callback", service.BaiduNetdiskAccountTypeModeAuto, "", "/apps/sub2api", 8, int64(8<<20), secret, int64(2)).
		WillReturnResult(sqlmock.NewResult(0, 1))

	updated, err := repo.UpdateAccountConfig(context.Background(), 7, service.BaiduNetdiskAccountConfigUpdate{
		Name:              "primary",
		AppKey:            "new-app",
		RedirectURI:       "https://example.test/callback",
		AccountTypeMode:   service.BaiduNetdiskAccountTypeModeAuto,
		RemoteRoot:        "/apps/sub2api",
		UploadConcurrency: 8,
		PartSizeBytes:     8 << 20,
		Version:           2,
	}, &secret)
	require.NoError(t, err)
	require.True(t, updated)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskRepositoryMigratesLegacyConfigInOneTransaction(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
	require.NoError(t, err)
	defer db.Close()
	repo := NewBaiduNetdiskRepository(db)
	mock.MatchExpectationsInOrder(false)
	mock.ExpectBegin()
	mock.ExpectExec("SELECT pg_advisory_xact_lock").WithArgs(service.BaiduNetdiskLegacyConfigMigrationMarker).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT value FROM settings WHERE key=\\$1").WithArgs(service.BaiduNetdiskLegacyConfigMigrationMarker).WillReturnError(sql.ErrNoRows)
	mock.ExpectQuery("SELECT id, app_key, secret_key_ciphertext, redirect_uri, upload_concurrency, part_size_bytes FROM baidu_netdisk_accounts ORDER BY id").
		WillReturnRows(sqlmock.NewRows([]string{"id", "app_key", "secret_key_ciphertext", "redirect_uri", "upload_concurrency", "part_size_bytes"}))
	mock.ExpectExec("INSERT INTO baidu_netdisk_accounts").WithArgs("默认百度网盘账号", sqlmock.AnyArg(), "legacy-app", "legacy-secret-cipher", "oob", 4, int64(4<<20)).WillReturnResult(sqlmock.NewResult(1, 1))
	for range 5 {
		mock.ExpectExec("INSERT INTO settings").WithArgs(sqlmock.AnyArg(), sqlmock.AnyArg()).WillReturnResult(sqlmock.NewResult(1, 1))
	}
	mock.ExpectExec("INSERT INTO settings \\(key,value,updated_at\\) VALUES \\(\\$1,'true'").WithArgs(service.BaiduNetdiskLegacyConfigMigrationMarker).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	err = repo.MigrateLegacyConfig(context.Background(), service.BaiduNetdiskLegacyConfigMigrationInput{
		AppKey:                  "legacy-app",
		SecretKeyCiphertext:     "legacy-secret-cipher",
		RedirectURI:             "oob",
		UploadConcurrency:       4,
		PartSizeBytes:           4 << 20,
		CompressionConcurrency:  2,
		UploadBufferBudgetBytes: 128 << 20,
		LocalArchiveMaxBytes:    4 << 30,
	})
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskRepositoryReturnsNotFoundWhenRemoteRootAccountMissing(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewBaiduNetdiskRepository(db)
	mock.ExpectExec(regexp.QuoteMeta("UPDATE baidu_netdisk_accounts SET remote_root=$2,version=version+1,updated_at=NOW() WHERE id=$1")).WithArgs(int64(7), "/apps/sub2api/new").WillReturnResult(sqlmock.NewResult(0, 0))

	err = repo.UpdateRemoteRoot(context.Background(), 7, "/apps/sub2api/new")
	require.ErrorIs(t, err, sql.ErrNoRows)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskRepositoryAtomicallyConsumesAuthState(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewBaiduNetdiskRepository(db)
	now := time.Now()
	consumeSQL := regexp.QuoteMeta("UPDATE baidu_netdisk_auth_sessions SET consumed_at = $2, updated_at = $2 WHERE state_hash = $1 AND consumed_at IS NULL AND expires_at > $2 RETURNING id, state_hash, admin_user_id, account_id, expires_at, consumed_at")
	mock.ExpectQuery(consumeSQL).WithArgs("state-hash", now).WillReturnRows(sqlmock.NewRows([]string{"id", "state_hash", "admin_user_id", "account_id", "expires_at", "consumed_at"}).AddRow(11, "state-hash", 42, 7, now.Add(time.Minute), now))
	mock.ExpectQuery(consumeSQL).WithArgs("state-hash", now).WillReturnError(sql.ErrNoRows)

	session, err := repo.ConsumeAuthState(context.Background(), "state-hash", now)
	require.NoError(t, err)
	require.Equal(t, int64(11), session.ID)
	_, err = repo.ConsumeAuthState(context.Background(), "state-hash", now)
	require.ErrorIs(t, err, sql.ErrNoRows)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskRepositoryDoesNotConsumeAuthStateForAnotherAdmin(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewBaiduNetdiskRepository(db)
	now := time.Now()
	consumeSQL := regexp.QuoteMeta("UPDATE baidu_netdisk_auth_sessions SET consumed_at = $3, updated_at = $3 WHERE state_hash = $1 AND admin_user_id = $2 AND consumed_at IS NULL AND expires_at > $3 RETURNING id, state_hash, admin_user_id, account_id, expires_at, consumed_at")
	mock.ExpectQuery(consumeSQL).
		WithArgs("state-hash", int64(99), now).
		WillReturnError(sql.ErrNoRows)

	_, err = repo.ConsumeAuthStateForAdmin(context.Background(), "state-hash", 99, now)
	require.ErrorIs(t, err, sql.ErrNoRows)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskRepositoryUpdatesTokenWithVersionFence(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewBaiduNetdiskRepository(db)
	expires := time.Now().Add(time.Hour)
	mock.ExpectExec(regexp.QuoteMeta("UPDATE baidu_netdisk_accounts SET access_token_ciphertext = $2, refresh_token_ciphertext = $3, token_expires_at = $4, token_version = token_version + 1, version = version + 1, lease_owner = '', lease_expires_at = NULL, updated_at = NOW() WHERE id = $1 AND token_version = $5")).
		WithArgs(int64(7), "access-cipher", "refresh-cipher", expires, int64(3)).
		WillReturnResult(sqlmock.NewResult(0, 0))

	updated, err := repo.UpdateTokenWithVersion(context.Background(), 7, 3, "access-cipher", "refresh-cipher", expires)
	require.NoError(t, err)
	require.False(t, updated)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskRepositoryUpdatesTokenWithoutDroppingOwnedWorkerLease(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewBaiduNetdiskRepository(db)
	expires := time.Now().Add(time.Hour)
	mock.ExpectExec(regexp.QuoteMeta("UPDATE baidu_netdisk_accounts SET access_token_ciphertext = $2, refresh_token_ciphertext = $3, token_expires_at = $4, token_version = token_version + 1, version = version + 1, updated_at = NOW() WHERE id = $1 AND token_version = $5 AND lease_owner = $6 AND lease_expires_at IS NOT NULL AND lease_expires_at > NOW()")).
		WithArgs(int64(7), "access-cipher", "refresh-cipher", expires, int64(3), "worker-owner").
		WillReturnResult(sqlmock.NewResult(0, 1))

	updated, err := repo.UpdateTokenWithVersionForOwner(context.Background(), 7, 3, "access-cipher", "refresh-cipher", expires, "worker-owner")
	require.NoError(t, err)
	require.True(t, updated)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskRepositoryRenewsOwnedAccountLease(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewBaiduNetdiskRepository(db)
	until := time.Now().UTC().Add(2 * time.Minute)
	mock.ExpectExec(regexp.QuoteMeta("UPDATE baidu_netdisk_accounts SET lease_owner = $2, lease_expires_at = $3, version = version + 1, updated_at = NOW() WHERE id = $1 AND enabled = TRUE AND auth_status = 'authorized' AND (lease_expires_at IS NULL OR lease_expires_at < NOW() OR lease_owner = $2)")).
		WithArgs(int64(7), "worker-owner", until).
		WillReturnResult(sqlmock.NewResult(0, 1))

	claimed, err := repo.ClaimAccountLease(context.Background(), 7, "worker-owner", until)
	require.NoError(t, err)
	require.True(t, claimed)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskRepositoryUpdatesQuotaForOwnedLeaseAndTokenVersion(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	adapter := &baiduAccountServiceAdapter{repo: NewBaiduNetdiskRepository(db)}
	var _ service.BaiduNetdiskQuotaRepository = adapter
	verifiedAt := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	mock.ExpectExec(regexp.QuoteMeta("UPDATE baidu_netdisk_accounts SET quota_total=$4,quota_used=$5,last_verified_at=$6,last_error='',version=version+1,updated_at=NOW() WHERE id=$1 AND lease_owner=$2 AND lease_expires_at IS NOT NULL AND lease_expires_at>CLOCK_TIMESTAMP() AND token_version=$3 AND enabled=TRUE AND auth_status='authorized'")).
		WithArgs(int64(7), "worker-owner", int64(3), int64(2000), int64(900), verifiedAt).
		WillReturnResult(sqlmock.NewResult(0, 1))

	updated, err := adapter.UpdateQuotaForOwner(context.Background(), 7, "worker-owner", 3, 2000, 900, verifiedAt)

	require.NoError(t, err)
	require.True(t, updated)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskRepositoryRejectsQuotaUpdateAfterFenceLoss(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	adapter := &baiduAccountServiceAdapter{repo: NewBaiduNetdiskRepository(db)}
	verifiedAt := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	mock.ExpectExec(regexp.QuoteMeta("UPDATE baidu_netdisk_accounts SET quota_total=$4,quota_used=$5,last_verified_at=$6,last_error='',version=version+1,updated_at=NOW() WHERE id=$1 AND lease_owner=$2 AND lease_expires_at IS NOT NULL AND lease_expires_at>CLOCK_TIMESTAMP() AND token_version=$3 AND enabled=TRUE AND auth_status='authorized'")).
		WithArgs(int64(7), "worker-owner", int64(3), int64(2000), int64(900), verifiedAt).
		WillReturnResult(sqlmock.NewResult(0, 0))

	updated, err := adapter.UpdateQuotaForOwner(context.Background(), 7, "worker-owner", 3, 2000, 900, verifiedAt)

	require.NoError(t, err)
	require.False(t, updated)
	require.NoError(t, mock.ExpectationsWereMet())
}
