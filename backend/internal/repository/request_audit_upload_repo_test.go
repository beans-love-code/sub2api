package repository

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

var _ service.BaiduNetdiskUploadAllocationRepository = (*baiduUploadServiceAdapter)(nil)
var _ service.BaiduNetdiskUploadRoundRepository = (*baiduUploadServiceAdapter)(nil)
var _ service.BaiduNetdiskUploadRoundAllocationRepository = (*baiduUploadServiceAdapter)(nil)
var _ service.BaiduNetdiskUploadUnmatchedRoutingRepository = (*baiduUploadServiceAdapter)(nil)
var _ service.BaiduNetdiskUploadJobItemsRepository = (*baiduUploadServiceAdapter)(nil)
var _ service.BaiduNetdiskUploadArchiveUsageRepository = (*baiduUploadServiceAdapter)(nil)

func baiduUploadItemTestColumns() []string {
	return []string{
		"id", "audit_file_id", "source_audit_file_id", "source_request_id", "model_group_id", "target_account_id",
		"model_name", "remote_dir", "source_file_path", "source_storage_node_id", "source_storage_volume_id", "source_file_size", "source_file_sha256", "source_created_at",
		"routing_status", "routing_attempt_count", "routing_last_error", "routing_next_retry_at", "status",
		"attempt_count", "last_error", "cleanup_status", "cleanup_attempt_count", "cleanup_last_error",
		"cleanup_next_retry_at", "cleanup_lease_owner", "cleanup_lease_expires_at", "cleaned_at", "created_at", "updated_at",
	}
}

func baiduUploadJobTestColumns() []string {
	return []string{
		"id", "target_account_id", "model_group_id", "remote_path", "local_path", "baidu_upload_id", "file_size", "sha256",
		"status", "attempt_count", "lease_owner", "lease_expires_at", "last_error", "created_at", "updated_at",
		"file_count", "source_bytes", "source_date", "remote_dir_snapshot", "archive_version", "plan_key", "failure_phase",
		"item_id", "model_name", "cleanup_status", "cleanup_attempt_count", "cleanup_last_error", "cleaned_at",
		"cleanup_waiting_count", "cleanup_pending_count", "cleanup_completed_count",
	}
}

const expectedBaiduUploadJobItemsAggregateJoin = ` LEFT JOIN LATERAL (SELECT CASE WHEN COUNT(*)=1 THEN MIN(upload_item.id) END AS item_id,CASE WHEN COUNT(DISTINCT upload_item.model_name)=1 THEN MIN(upload_item.model_name) END AS model_name,MIN(upload_item.model_group_id) AS model_group_id,CASE WHEN COUNT(*)>0 AND COUNT(*) FILTER (WHERE upload_item.cleanup_status='completed')=COUNT(*) THEN 'completed' WHEN COUNT(*) FILTER (WHERE upload_item.cleanup_status='pending')>0 THEN 'pending' ELSE 'waiting' END AS cleanup_status,COALESCE(SUM(upload_item.cleanup_attempt_count),0) AS cleanup_attempt_count,COALESCE(MAX(NULLIF(upload_item.cleanup_last_error,'')),'') AS cleanup_last_error,MAX(upload_item.cleaned_at) AS cleaned_at,COUNT(*) FILTER (WHERE upload_item.cleanup_status='waiting') AS cleanup_waiting_count,COUNT(*) FILTER (WHERE upload_item.cleanup_status='pending') AS cleanup_pending_count,COUNT(*) FILTER (WHERE upload_item.cleanup_status='completed') AS cleanup_completed_count FROM request_audit_upload_items upload_item WHERE upload_item.job_id=j.id) item_summary ON TRUE`

func TestUploadItemInsertIsUniqueByAuditFileID(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewRequestAuditUploadRepository(db)
	insertSQL := regexp.QuoteMeta("INSERT INTO request_audit_upload_items (audit_file_id, model_name, model_group_id, target_account_id, status, created_at, updated_at) VALUES ($1,$2,$3,$4,$5,NOW(),NOW()) ON CONFLICT (audit_file_id) DO NOTHING RETURNING id")
	mock.ExpectQuery(insertSQL).WithArgs(int64(101), "gpt-4o", int64(8), int64(7), "pending").WillReturnError(sql.ErrNoRows)

	id, inserted, err := repo.InsertUploadItem(context.Background(), UploadItemInput{AuditFileID: 101, ModelName: "gpt-4o", ModelGroupID: 8, TargetAccountID: 7, Status: "pending"})
	require.NoError(t, err)
	require.Zero(t, id)
	require.False(t, inserted)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditUploadRepositoryCreatesBoundedRound(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	repo := NewRequestAuditUploadRepository(db)
	now := time.Date(2026, 8, 19, 12, 0, 0, 0, time.UTC)
	adminID := int64(42)

	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT id,trigger,admin_user_id,max_audit_file_id.*FROM request_audit_upload_rounds.*FOR UPDATE`).
		WillReturnError(sql.ErrNoRows)
	mock.ExpectQuery(`(?s)SELECT.*MAX\(id\).*request_audit_upload_scan_state.*MAX\(max_audit_file_id\).*status='completed'`).
		WillReturnRows(sqlmock.NewRows([]string{"max", "next"}).AddRow(int64(88), int64(40)))
	mock.ExpectQuery(`(?s)INSERT INTO request_audit_upload_rounds .*RETURNING id,trigger,admin_user_id,max_audit_file_id`).
		WithArgs(service.BaiduUploadRoundManual, adminID, int64(88), int64(40)).
		WillReturnRows(uploadRoundRows().AddRow(int64(7), "manual", adminID, int64(88), int64(40), "pending", int64(0), int64(0), int64(0), int64(0), "", nil, nil, now, now))
	mock.ExpectCommit()

	round, created, err := repo.CreateOrGetActiveRound(context.Background(), service.BaiduUploadRoundManual, &adminID)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, int64(7), round.ID)
	require.Equal(t, int64(88), round.MaxAuditFileID)
	require.Equal(t, int64(40), round.NextAuditFileID)
	require.Equal(t, &adminID, round.AdminUserID)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditUploadRepositoryReusesActiveRound(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	repo := NewRequestAuditUploadRepository(db)
	now := time.Date(2026, 8, 19, 12, 0, 0, 0, time.UTC)

	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT id,trigger,admin_user_id,max_audit_file_id.*FROM request_audit_upload_rounds.*FOR UPDATE`).
		WillReturnRows(uploadRoundRows().AddRow(int64(9), "automatic", nil, int64(99), int64(44), "scanning", int64(44), int64(20), int64(10), int64(5), "", now, nil, now, now))
	mock.ExpectCommit()

	round, created, err := repo.CreateOrGetActiveRound(context.Background(), service.BaiduUploadRoundAutomatic, nil)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, int64(9), round.ID)
	require.Equal(t, int64(44), round.NextAuditFileID)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditUploadRepositoryAllocatesAndAdvancesRoundAtomically(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	repo := NewRequestAuditUploadRepository(db)
	now := time.Date(2026, 8, 19, 12, 0, 0, 0, time.UTC)
	file := requestaudit.FileIndex{ID: 12, RequestID: "req-12", RequestedModel: "gpt-5", FilePath: "a.json", StorageNodeID: "node-a", StorageVolumeID: "volume-a", FileSize: 10, SHA256: strings.Repeat("a", 64), CreatedAt: now}
	route := service.BaiduNetdiskUploadRoute{RoutingStatus: service.BaiduRoutingRouted, ModelGroupID: 8, AccountID: 7, RemoteDir: "audit/gpt-5", Status: service.BaiduUploadItemPending}

	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT next_audit_file_id,max_audit_file_id,status FROM request_audit_upload_rounds WHERE id=\$1 FOR UPDATE`).
		WithArgs(int64(5)).
		WillReturnRows(sqlmock.NewRows([]string{"next_audit_file_id", "max_audit_file_id", "status"}).AddRow(int64(11), int64(20), "scanning"))
	mock.ExpectQuery(`(?s)INSERT INTO request_audit_upload_items .*round_id.*ON CONFLICT .*RETURNING`).
		WithArgs(int64(12), "req-12", "a.json", "node-a", "volume-a", int64(10), strings.Repeat("a", 64), now, "gpt-5", int64(8), int64(7), "audit/gpt-5", service.BaiduUploadItemPending, service.BaiduRoutingRouted, service.BaiduCleanupWaiting, int64(5)).
		WillReturnRows(sqlmock.NewRows(baiduUploadItemTestColumns()).AddRow(int64(21), int64(12), int64(12), "req-12", int64(8), int64(7), "gpt-5", "audit/gpt-5", "a.json", "node-a", "volume-a", int64(10), strings.Repeat("a", 64), now, "routed", 0, "", nil, "pending", 0, "", "waiting", 0, "", nil, "", nil, nil, now, now))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_rounds SET next_audit_file_id=\$2.*queued_files=queued_files\+CASE WHEN \$4='routed'`).
		WithArgs(int64(5), int64(12), int64(11), service.BaiduRoutingRouted).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE request_audit_upload_scan_state SET cursor=GREATEST\(cursor,\$1\),updated_at=NOW\(\) WHERE id=1`).
		WithArgs(int64(12)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	item, err := repo.AllocateAndAdvanceRound(context.Background(), 5, 11, 20, file, route)
	require.NoError(t, err)
	require.Equal(t, int64(5), item.RoundID)
	require.Equal(t, int64(12), item.SourceAuditFileID)
	require.NoError(t, mock.ExpectationsWereMet())
}

func uploadRoundRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{
		"id", "trigger", "admin_user_id", "max_audit_file_id", "next_audit_file_id", "status",
		"scanned_files", "queued_files", "uploaded_files", "cleaned_files", "error_message",
		"started_at", "finished_at", "created_at", "updated_at",
	})
}

func TestUploadJobLeaseCanBeClaimedOnce(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewRequestAuditUploadRepository(db)
	now := time.Now()
	claimSQL := regexp.QuoteMeta("UPDATE request_audit_upload_jobs SET lease_owner = $2, lease_expires_at = $3, status = 'uploading', attempt_count = attempt_count + 1, updated_at = NOW() WHERE id = $1 AND status IN ('ready','pending') AND (lease_expires_at IS NULL OR lease_expires_at < NOW()) RETURNING id, target_account_id, model_group_id, status, lease_owner, lease_expires_at, attempt_count")
	mock.ExpectQuery(claimSQL).WithArgs(int64(55), "worker-a", sqlmock.AnyArg()).WillReturnRows(sqlmock.NewRows([]string{"id", "target_account_id", "model_group_id", "status", "lease_owner", "lease_expires_at", "attempt_count"}).AddRow(55, 7, 8, "uploading", "worker-a", now.Add(time.Minute), 1))
	mock.ExpectQuery(claimSQL).WithArgs(int64(55), "worker-b", sqlmock.AnyArg()).WillReturnError(sql.ErrNoRows)

	job, claimed, err := repo.ClaimUploadJob(context.Background(), 55, "worker-a", now.Add(time.Minute))
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, int64(55), job.ID)
	require.Equal(t, int64(8), *job.ModelGroupID)
	_, claimed, err = repo.ClaimUploadJob(context.Background(), 55, "worker-b", now.Add(time.Minute))
	require.NoError(t, err)
	require.False(t, claimed)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestUploadJobPartsAreIdempotentByPartNumber(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewRequestAuditUploadRepository(db)
	partSQL := regexp.QuoteMeta("INSERT INTO request_audit_upload_job_parts (job_id, part_no, part_sha256, part_size, status, remote_block_id, created_at, updated_at) VALUES ($1,$2,$3,$4,$5,$6,NOW(),NOW()) ON CONFLICT (job_id, part_no) DO UPDATE SET part_sha256 = EXCLUDED.part_sha256, part_size = EXCLUDED.part_size, status = EXCLUDED.status, remote_block_id = EXCLUDED.remote_block_id, updated_at = NOW() WHERE request_audit_upload_job_parts.status <> 'uploaded'")
	mock.ExpectExec(partSQL).WithArgs(int64(55), 0, "digest", int64(100), "uploaded", "block-0").WillReturnResult(sqlmock.NewResult(0, 1))

	err = repo.UpsertJobPart(context.Background(), UploadJobPartInput{JobID: 55, PartNo: 0, PartSHA256: "digest", PartSize: 100, Status: "uploaded", RemoteBlockID: "block-0"})
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterListsItemsWithoutEmptyStatusClause(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	adapter := &baiduUploadServiceAdapter{db: db}
	query := regexp.QuoteMeta("SELECT " + baiduUploadItemColumns + " FROM request_audit_upload_items WHERE routing_status='routed' AND target_account_id=$1 ORDER BY id LIMIT $2")
	mock.ExpectQuery(query).WithArgs(int64(7), 20).WillReturnRows(sqlmock.NewRows(baiduUploadItemTestColumns()))

	items, err := adapter.ListItems(context.Background(), 7, nil, 20)
	require.NoError(t, err)
	require.Empty(t, items)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterListsItemsAfterIDOnlyWhenRouted(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	adapter := &baiduUploadServiceAdapter{db: db}
	query := regexp.QuoteMeta("SELECT " + baiduUploadItemColumns + " FROM request_audit_upload_items WHERE routing_status='routed' AND id>$1 AND target_account_id=$2 ORDER BY id LIMIT $3")
	mock.ExpectQuery(query).WithArgs(int64(10), int64(7), 20).WillReturnRows(sqlmock.NewRows(baiduUploadItemTestColumns()))

	items, err := adapter.ListItemsAfterID(context.Background(), 7, 10, nil, 20)
	require.NoError(t, err)
	require.Empty(t, items)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterCountsPersistentUnmatchedModels(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	adapter := &baiduUploadServiceAdapter{db: db}
	query := regexp.QuoteMeta("SELECT model_name,COUNT(*) FROM request_audit_upload_items WHERE routing_status='unmatched' GROUP BY model_name ORDER BY model_name")
	mock.ExpectQuery(query).WillReturnRows(sqlmock.NewRows([]string{"model_name", "count"}).AddRow("future-model", int64(3)))

	counts, err := adapter.CountUnmatchedByModel(context.Background())
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"future-model": 3}, counts)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRoutesUnmatchedThroughRepositoryTransaction(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	adapter := &baiduUploadServiceAdapter{db: db}
	routes := map[string]service.BaiduNetdiskUploadRoute{
		"active-model": {
			RoutingStatus: service.BaiduRoutingRouted,
			ModelGroupID:  8,
			AccountID:     7,
			RemoteDir:     "active",
			Status:        service.BaiduUploadItemPending,
		},
		"paused-model": {
			RoutingStatus: service.BaiduRoutingRouted,
			ModelGroupID:  9,
			AccountID:     6,
			RemoteDir:     "paused",
			Status:        service.BaiduUploadItemPaused,
		},
	}

	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT id,model_name FROM request_audit_upload_items.*routing_status='unmatched'.*model_name = ANY\(\$1::text\[\]\).*ORDER BY id LIMIT \$2 FOR UPDATE SKIP LOCKED`).
		WithArgs(sqlmock.AnyArg(), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "model_name"}).
			AddRow(int64(11), "active-model").
			AddRow(int64(12), "paused-model"))
	update := `(?s)UPDATE request_audit_upload_items SET model_group_id=\$2,target_account_id=\$3,remote_dir=\$4,status=\$5,routing_status='routed',routing_attempt_count=routing_attempt_count\+1,routing_last_error='',routing_next_retry_at=NULL,updated_at=NOW\(\) WHERE id=\$1 AND routing_status='unmatched'`
	mock.ExpectExec(update).
		WithArgs(int64(11), int64(8), int64(7), "active", service.BaiduUploadItemPending).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(update).
		WithArgs(int64(12), int64(9), int64(6), "paused", service.BaiduUploadItemPaused).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	result, err := adapter.RouteUnmatched(context.Background(), routes, 2)
	require.NoError(t, err)
	require.Equal(t, service.BaiduNetdiskUploadRoutingResult{Routed: 1, Paused: 1}, result)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditUploadRepositoryRollsBackUnmatchedRoutingBatch(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewRequestAuditUploadRepository(db)
	routes := map[string]service.BaiduNetdiskUploadRoute{
		"first-model":  {RoutingStatus: service.BaiduRoutingRouted, ModelGroupID: 8, AccountID: 7, RemoteDir: "first", Status: service.BaiduUploadItemPending},
		"second-model": {RoutingStatus: service.BaiduRoutingRouted, ModelGroupID: 9, AccountID: 6, RemoteDir: "second", Status: service.BaiduUploadItemPending},
	}

	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT id,model_name FROM request_audit_upload_items.*FOR UPDATE SKIP LOCKED`).
		WithArgs(sqlmock.AnyArg(), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "model_name"}).
			AddRow(int64(21), "first-model").
			AddRow(int64(22), "second-model"))
	update := `(?s)UPDATE request_audit_upload_items SET model_group_id=\$2.*WHERE id=\$1 AND routing_status='unmatched'`
	mock.ExpectExec(update).
		WithArgs(int64(21), int64(8), int64(7), "first", service.BaiduUploadItemPending).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(update).
		WithArgs(int64(22), int64(9), int64(6), "second", service.BaiduUploadItemPending).
		WillReturnError(errors.New("second update failed"))
	mock.ExpectRollback()

	result, err := repo.RouteUnmatched(context.Background(), routes, 2)
	require.EqualError(t, err, "second update failed")
	require.Equal(t, service.BaiduNetdiskUploadRoutingResult{}, result)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterListsJobsWithoutEmptyStatusClause(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	adapter := &baiduUploadServiceAdapter{db: db}
	query := regexp.QuoteMeta("SELECT " + baiduUploadJobColumns + " FROM request_audit_upload_jobs j" + baiduUploadJobItemsAggregateJoin + " WHERE j.target_account_id=$1 ORDER BY j.id LIMIT $2")
	mock.ExpectQuery(query).WithArgs(int64(7), 20).WillReturnRows(sqlmock.NewRows(baiduUploadJobTestColumns()))

	jobs, err := adapter.ListJobs(context.Background(), 7, nil, 20)
	require.NoError(t, err)
	require.Empty(t, jobs)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterListsJobsAcrossAccountsWhenUnfiltered(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	adapter := &baiduUploadServiceAdapter{db: db}
	query := regexp.QuoteMeta("SELECT " + baiduUploadJobColumns + " FROM request_audit_upload_jobs j" + baiduUploadJobItemsAggregateJoin + " ORDER BY j.id LIMIT $1")
	mock.ExpectQuery(query).WithArgs(20).WillReturnRows(sqlmock.NewRows(baiduUploadJobTestColumns()))

	jobs, err := adapter.ListJobs(context.Background(), 0, nil, 20)
	require.NoError(t, err)
	require.Empty(t, jobs)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterGetsArchiveUsageAcrossAccounts(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	query := regexp.QuoteMeta("SELECT COALESCE(SUM(file_size),0) FROM request_audit_upload_jobs WHERE local_path<>'' AND file_size>0")
	mock.ExpectQuery(query).WillReturnRows(sqlmock.NewRows([]string{"archive_bytes"}).AddRow(int64(700)))

	used, err := adapter.GetLocalArchiveUsage(context.Background(), 0)

	require.NoError(t, err)
	require.Equal(t, int64(700), used)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterGetsArchiveUsageForAccount(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	query := regexp.QuoteMeta("SELECT COALESCE(SUM(file_size),0) FROM request_audit_upload_jobs WHERE local_path<>'' AND file_size>0 AND target_account_id=$1")
	mock.ExpectQuery(query).WithArgs(int64(7)).WillReturnRows(sqlmock.NewRows([]string{"archive_bytes"}).AddRow(int64(300)))

	used, err := adapter.GetLocalArchiveUsage(context.Background(), 7)

	require.NoError(t, err)
	require.Equal(t, int64(300), used)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRejectsNegativeArchiveUsage(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	query := regexp.QuoteMeta("SELECT COALESCE(SUM(file_size),0) FROM request_audit_upload_jobs WHERE local_path<>'' AND file_size>0")
	mock.ExpectQuery(query).WillReturnRows(sqlmock.NewRows([]string{"archive_bytes"}).AddRow(int64(-1)))

	_, err = adapter.GetLocalArchiveUsage(context.Background(), 0)

	require.Error(t, err)
	require.Contains(t, strings.ToLower(err.Error()), "negative")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterReturnsArchiveUsageSumError(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	query := regexp.QuoteMeta("SELECT COALESCE(SUM(file_size),0) FROM request_audit_upload_jobs WHERE local_path<>'' AND file_size>0")
	sumErr := errors.New("sum failed")
	mock.ExpectQuery(query).WillReturnError(sumErr)

	_, err = adapter.GetLocalArchiveUsage(context.Background(), 0)

	require.ErrorIs(t, err, sumErr)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRejectsArchiveUsageOverflow(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	query := regexp.QuoteMeta("SELECT COALESCE(SUM(file_size),0) FROM request_audit_upload_jobs WHERE local_path<>'' AND file_size>0")
	mock.ExpectQuery(query).WillReturnRows(sqlmock.NewRows([]string{"archive_bytes"}).AddRow("9223372036854775808"))

	_, err = adapter.GetLocalArchiveUsage(context.Background(), 0)

	require.Error(t, err)
	require.Contains(t, strings.ToLower(err.Error()), "archive usage")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadJobProjectionUsesSingleRowItemAggregate(t *testing.T) {
	require.Equal(t, expectedBaiduUploadJobItemsAggregateJoin, baiduUploadJobItemsAggregateJoin)
	require.NotContains(t, baiduUploadJobColumns, "i.id")
	require.NotContains(t, baiduUploadJobColumns, "i.model_name")
	require.Contains(t, baiduUploadJobColumns, "j.file_count")
	require.Contains(t, baiduUploadJobColumns, "j.source_bytes")
	require.Contains(t, baiduUploadJobColumns, "TO_CHAR(j.source_date,'YYYY-MM-DD')")
	require.NotContains(t, baiduUploadJobColumns, "j.source_date::text")
	require.Contains(t, baiduUploadJobColumns, "j.remote_dir_snapshot")
	require.Contains(t, baiduUploadJobColumns, "j.archive_version")
	require.Contains(t, baiduUploadJobColumns, "j.plan_key")
	require.Contains(t, baiduUploadJobColumns, "j.failure_phase")
	require.NotContains(t, baiduUploadJobItemsAggregateJoin, "AS file_count")
	require.NotContains(t, baiduUploadJobItemsAggregateJoin, "AS source_bytes")
}

func TestBaiduUploadAdapterListsOneAggregatedRowForMultiItemJob(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()
	query := regexp.QuoteMeta("SELECT " + baiduUploadJobColumns + " FROM request_audit_upload_jobs j" + baiduUploadJobItemsAggregateJoin + " WHERE j.target_account_id=$1 ORDER BY j.id LIMIT $2")
	mock.ExpectQuery(query).WithArgs(int64(7), 20).WillReturnRows(sqlmock.NewRows(baiduUploadJobTestColumns()).AddRow(
		55, 7, 8, "/apps/sub2api/a.tar.gz", "/tmp/a.tar.gz", "upload-1", 300, "archive-sha",
		"completed", 2, "", nil, "", now.Add(-time.Hour), now,
		2, 300, "2026-08-17", "audit/gpt-5", 2, "v2:batch-plan", "", nil, nil,
		"pending", 3, "cleanup failed", now, 0, 1, 1,
	))

	jobs, err := adapter.ListJobs(context.Background(), 7, nil, 20)

	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.Zero(t, jobs[0].ItemID)
	require.Empty(t, jobs[0].ModelName)
	require.Equal(t, 2, jobs[0].FileCount)
	require.Equal(t, int64(300), jobs[0].SourceBytes)
	require.Equal(t, service.BaiduCleanupPending, jobs[0].CleanupStatus)
	require.Equal(t, 3, jobs[0].CleanupAttempts)
	require.Equal(t, 0, jobs[0].CleanupWaitingCount)
	require.Equal(t, 1, jobs[0].CleanupPendingCount)
	require.Equal(t, 1, jobs[0].CleanupCompletedCount)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterListsLegacySingleItemAggregate(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()
	query := regexp.QuoteMeta("SELECT " + baiduUploadJobColumns + " FROM request_audit_upload_jobs j" + baiduUploadJobItemsAggregateJoin + " ORDER BY j.id LIMIT $1")
	mock.ExpectQuery(query).WithArgs(20).WillReturnRows(sqlmock.NewRows(baiduUploadJobTestColumns()).AddRow(
		55, 7, 8, "/apps/sub2api/a.tar.gz", "/tmp/a.tar.gz", "upload-1", 100, "archive-sha",
		"ready", 1, "", nil, "", now.Add(-time.Hour), now,
		1, 100, "2026-08-17", "audit/gpt-5", 1, "legacy:v1:job:55", "", 33, "gpt-5",
		"waiting", 0, "", nil, 1, 0, 0,
	))

	jobs, err := adapter.ListJobs(context.Background(), 0, nil, 20)

	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.Equal(t, int64(33), jobs[0].ItemID)
	require.Equal(t, "gpt-5", jobs[0].ModelName)
	require.Equal(t, 1, jobs[0].FileCount)
	require.Equal(t, int64(100), jobs[0].SourceBytes)
	require.Equal(t, service.BaiduCleanupWaiting, jobs[0].CleanupStatus)
	require.Equal(t, 1, jobs[0].CleanupWaitingCount)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditUploadRepositoryAllocatesUnmatchedAndAdvancesCursorAtomically(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewRequestAuditUploadRepository(db)
	createdAt := time.Date(2026, 8, 17, 9, 30, 0, 0, time.UTC)
	file := requestaudit.FileIndex{
		ID:              42,
		RequestID:       "req-42",
		RequestedModel:  "future-model",
		FilePath:        "openai/future-model/req-42.json",
		StorageNodeID:   "node-a",
		StorageVolumeID: "volume-a",
		FileSize:        4096,
		SHA256:          "source-sha-42",
		CreatedAt:       createdAt,
	}
	route := service.BaiduNetdiskUploadRoute{RoutingStatus: service.BaiduRoutingUnmatched, Status: service.BaiduUploadItemPending}

	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT cursor FROM request_audit_upload_scan_state WHERE id=1 FOR UPDATE")).
		WillReturnRows(sqlmock.NewRows([]string{"cursor"}).AddRow(int64(41)))
	insert := regexp.QuoteMeta("INSERT INTO request_audit_upload_items (audit_file_id,source_audit_file_id,source_request_id,source_file_path,source_storage_node_id,source_storage_volume_id,source_file_size,source_file_sha256,source_created_at,model_name,model_group_id,target_account_id,remote_dir,status,routing_status,cleanup_status) VALUES ((SELECT id FROM request_audit_files WHERE id=$1),$1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15) ON CONFLICT (source_audit_file_id) WHERE source_audit_file_id IS NOT NULL DO UPDATE SET source_request_id=CASE WHEN request_audit_upload_items.source_request_id='' THEN EXCLUDED.source_request_id ELSE request_audit_upload_items.source_request_id END,source_file_path=CASE WHEN request_audit_upload_items.source_file_path='' THEN EXCLUDED.source_file_path ELSE request_audit_upload_items.source_file_path END,source_storage_node_id=CASE WHEN request_audit_upload_items.source_storage_node_id='' THEN EXCLUDED.source_storage_node_id ELSE request_audit_upload_items.source_storage_node_id END,source_storage_volume_id=CASE WHEN request_audit_upload_items.source_storage_volume_id='' THEN EXCLUDED.source_storage_volume_id ELSE request_audit_upload_items.source_storage_volume_id END,source_file_size=CASE WHEN request_audit_upload_items.source_file_size=0 THEN EXCLUDED.source_file_size ELSE request_audit_upload_items.source_file_size END,source_file_sha256=CASE WHEN request_audit_upload_items.source_file_sha256='' THEN EXCLUDED.source_file_sha256 ELSE request_audit_upload_items.source_file_sha256 END,source_created_at=COALESCE(request_audit_upload_items.source_created_at,EXCLUDED.source_created_at) RETURNING " + baiduUploadItemColumns)
	mock.ExpectQuery(insert).
		WithArgs(int64(42), "req-42", "openai/future-model/req-42.json", "node-a", "volume-a", int64(4096), "source-sha-42", createdAt, "future-model", nil, nil, "", service.BaiduUploadItemPending, service.BaiduRoutingUnmatched, service.BaiduCleanupWaiting).
		WillReturnRows(sqlmock.NewRows(baiduUploadItemTestColumns()).AddRow(
			int64(7), int64(42), int64(42), "req-42", nil, nil,
			"future-model", "", "openai/future-model/req-42.json", "node-a", "volume-a", int64(4096), "source-sha-42", createdAt,
			service.BaiduRoutingUnmatched, 0, "", nil, service.BaiduUploadItemPending,
			0, "", service.BaiduCleanupWaiting, 0, "", nil, "", nil, nil, createdAt, createdAt,
		))
	mock.ExpectExec(regexp.QuoteMeta("UPDATE request_audit_upload_scan_state SET cursor=$2,updated_at=NOW() WHERE id=1 AND cursor=$1 AND $2>cursor")).
		WithArgs(int64(41), int64(42)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	item, err := repo.AllocateAndAdvance(context.Background(), 41, file, route)
	require.NoError(t, err)
	require.Equal(t, int64(7), item.ID)
	require.Equal(t, service.BaiduRoutingUnmatched, item.RoutingStatus)
	require.Zero(t, item.ModelGroupID)
	require.Zero(t, item.AccountID)
	require.Equal(t, createdAt, item.SourceCreatedAt)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditUploadRepositoryDoesNotAdvanceCursorWhenInsertFails(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewRequestAuditUploadRepository(db)
	file := requestaudit.FileIndex{ID: 42, RequestedModel: "future-model", CreatedAt: time.Now().UTC()}
	route := service.BaiduNetdiskUploadRoute{RoutingStatus: service.BaiduRoutingUnmatched, Status: service.BaiduUploadItemPending}

	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT cursor FROM request_audit_upload_scan_state WHERE id=1 FOR UPDATE")).
		WillReturnRows(sqlmock.NewRows([]string{"cursor"}).AddRow(int64(41)))
	mock.ExpectQuery("INSERT INTO request_audit_upload_items").WillReturnError(errors.New("insert failed"))
	mock.ExpectRollback()

	_, err = repo.AllocateAndAdvance(context.Background(), 41, file, route)
	require.EqualError(t, err, "insert failed")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditUploadRepositoryReturnsRecognizableCursorConflict(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewRequestAuditUploadRepository(db)

	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT cursor FROM request_audit_upload_scan_state WHERE id=1 FOR UPDATE")).
		WillReturnRows(sqlmock.NewRows([]string{"cursor"}).AddRow(int64(42)))
	mock.ExpectRollback()

	_, err = repo.AllocateAndAdvance(
		context.Background(),
		41,
		requestaudit.FileIndex{ID: 42, RequestedModel: "future-model"},
		service.BaiduNetdiskUploadRoute{RoutingStatus: service.BaiduRoutingUnmatched, Status: service.BaiduUploadItemPending},
	)
	require.ErrorIs(t, err, service.ErrRequestAuditUploadAllocationCursorConflict)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterEnsureItemPreservesOriginalRouteSnapshot(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	adapter := &baiduUploadServiceAdapter{db: db}
	insert := regexp.QuoteMeta("INSERT INTO request_audit_upload_items (audit_file_id,source_audit_file_id,source_request_id,source_file_path,source_storage_node_id,source_storage_volume_id,source_file_size,source_file_sha256,model_name,model_group_id,target_account_id,remote_dir,status,cleanup_status) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) ON CONFLICT (audit_file_id) DO UPDATE SET source_audit_file_id=COALESCE(request_audit_upload_items.source_audit_file_id,EXCLUDED.source_audit_file_id),source_request_id=CASE WHEN request_audit_upload_items.source_request_id='' THEN EXCLUDED.source_request_id ELSE request_audit_upload_items.source_request_id END,source_file_path=CASE WHEN request_audit_upload_items.source_file_path='' THEN EXCLUDED.source_file_path ELSE request_audit_upload_items.source_file_path END,source_storage_node_id=CASE WHEN request_audit_upload_items.source_storage_node_id='' THEN EXCLUDED.source_storage_node_id ELSE request_audit_upload_items.source_storage_node_id END,source_storage_volume_id=CASE WHEN request_audit_upload_items.source_storage_volume_id='' THEN EXCLUDED.source_storage_volume_id ELSE request_audit_upload_items.source_storage_volume_id END,source_file_size=CASE WHEN request_audit_upload_items.source_file_size=0 THEN EXCLUDED.source_file_size ELSE request_audit_upload_items.source_file_size END,source_file_sha256=CASE WHEN request_audit_upload_items.source_file_sha256='' THEN EXCLUDED.source_file_sha256 ELSE request_audit_upload_items.source_file_sha256 END RETURNING id")
	mock.ExpectQuery(insert).
		WithArgs(int64(101), int64(101), "", "", "", "", int64(0), "", "gpt-5", int64(2), int64(9), "new/path", service.BaiduUploadItemPending, service.BaiduCleanupWaiting).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(33))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT " + baiduUploadItemColumns + " FROM request_audit_upload_items WHERE id=$1")).
		WithArgs(int64(33)).
		WillReturnRows(sqlmock.NewRows(baiduUploadItemTestColumns()).
			AddRow(33, 101, 101, "", 8, 7, "gpt-5", "original/path", "", "node-a", "volume-a", 0, "", nil, service.BaiduRoutingRouted, 0, "", nil, "pending", 0, "", "waiting", 0, "", nil, "", nil, nil, time.Now(), time.Now()))

	item, err := adapter.EnsureItem(context.Background(), service.BaiduNetdiskUploadItem{AuditFileID: 101, ModelName: "gpt-5", ModelGroupID: 2, AccountID: 9, RemoteDir: "new/path", Status: service.BaiduUploadItemPending})
	require.NoError(t, err)
	require.Equal(t, int64(8), item.ModelGroupID)
	require.Equal(t, int64(7), item.AccountID)
	require.Equal(t, "original/path", item.RemoteDir)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRefreshesRetryableJobArchive(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	adapter := &baiduUploadServiceAdapter{db: db}

	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT job_id FROM request_audit_upload_items WHERE id=$1 AND routing_status='routed' FOR UPDATE")).
		WithArgs(int64(3)).
		WillReturnRows(sqlmock.NewRows([]string{"job_id"}).AddRow(99))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT " + baiduUploadJobColumns + " FROM request_audit_upload_jobs j" + baiduUploadJobItemsAggregateJoin + " WHERE j.id=$1")).
		WithArgs(int64(99)).
		WillReturnRows(sqlmock.NewRows(baiduUploadJobTestColumns()).
			AddRow(99, 7, 8, "/apps/sub2api/old.tar.gz", "/tmp/missing.tar.gz", "upload-1", 100, "old-sha", "failed", 5, "", nil, "old failure", time.Now(), time.Now(), 1, 100, "2026-08-17", "audit/gpt-5", 1, "legacy:v1:job:99", "uploading", 3, "gpt-5", "waiting", 0, "", nil, 1, 0, 0))
	jobUpdate := mock.ExpectExec(regexp.QuoteMeta("UPDATE request_audit_upload_jobs SET target_account_id=$1,model_group_id=$2,local_path=$3,file_size=$4,sha256=$5,remote_path=$6,baidu_upload_id=$7,status=$8,attempt_count=GREATEST(attempt_count,$9),lease_owner='',lease_expires_at=NULL,last_error=$10,completed_at=NULL,updated_at=NOW() WHERE id=$11 AND status <> 'completed' AND (status <> 'uploading' OR lease_expires_at IS NULL OR lease_expires_at<NOW())"))
	jobUpdate.WithArgs(int64(7), int64(8), "/tmp/new.tar.gz", int64(120), "new-sha", "/apps/sub2api/new.tar.gz", "", service.BaiduUploadJobReady, 0, "", int64(99)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta("DELETE FROM request_audit_upload_job_parts WHERE job_id=$1")).
		WithArgs(int64(99)).
		WillReturnResult(sqlmock.NewResult(0, 3))
	itemUpdate := mock.ExpectExec(regexp.QuoteMeta("UPDATE request_audit_upload_items SET status='packaged',updated_at=NOW() WHERE id=$1 AND status IN ('pending','failed','packaged')"))
	itemUpdate.WithArgs(int64(3)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	job, err := adapter.CreateJob(context.Background(), service.BaiduNetdiskUploadJob{ItemID: 3, ModelGroupID: 8, ModelName: "gpt-5", AccountID: 7, RemotePath: "/apps/sub2api/new.tar.gz", LocalPath: "/tmp/new.tar.gz", Size: 120, SHA256: "new-sha", Status: service.BaiduUploadJobReady})
	require.NoError(t, err)
	require.Equal(t, "/tmp/new.tar.gz", job.LocalPath)
	require.Equal(t, int64(8), job.ModelGroupID)
	require.Equal(t, "gpt-5", job.ModelName)
	require.Empty(t, job.UploadID)
	require.Equal(t, 5, job.Attempts, "repacking must not lower an existing retry count")
	require.Equal(t, 1, job.FileCount)
	require.Equal(t, int64(100), job.SourceBytes)
	require.Equal(t, "2026-08-17", job.SourceDate)
	require.Equal(t, "audit/gpt-5", job.RemoteDirSnapshot)
	require.Equal(t, 1, job.ArchiveVersion)
	require.Equal(t, "legacy:v1:job:99", job.PlanKey)
	require.Equal(t, service.BaiduUploadFailureUploading, job.FailurePhase)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterKeepsPartsWhenRetryableJobRefreshMissesCAS(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	adapter := &baiduUploadServiceAdapter{db: db}

	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT job_id FROM request_audit_upload_items WHERE id=$1 AND routing_status='routed' FOR UPDATE")).
		WithArgs(int64(3)).
		WillReturnRows(sqlmock.NewRows([]string{"job_id"}).AddRow(99))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT " + baiduUploadJobColumns + " FROM request_audit_upload_jobs j" + baiduUploadJobItemsAggregateJoin + " WHERE j.id=$1")).
		WithArgs(int64(99)).
		WillReturnRows(sqlmock.NewRows(baiduUploadJobTestColumns()).
			AddRow(99, 7, 8, "/apps/sub2api/old.tar.gz", "/tmp/old.tar.gz", "upload-1", 100, "old-sha", "uploading", 5, "worker-a", time.Now().Add(time.Minute), "", time.Now(), time.Now(), 1, 100, "2026-08-17", "audit/gpt-5", 1, "legacy:v1:job:99", "", 3, "gpt-5", "waiting", 0, "", nil, 1, 0, 0))
	jobUpdate := mock.ExpectExec(regexp.QuoteMeta("UPDATE request_audit_upload_jobs SET target_account_id=$1,model_group_id=$2,local_path=$3,file_size=$4,sha256=$5,remote_path=$6,baidu_upload_id=$7,status=$8,attempt_count=GREATEST(attempt_count,$9),lease_owner='',lease_expires_at=NULL,last_error=$10,completed_at=NULL,updated_at=NOW() WHERE id=$11 AND status <> 'completed' AND (status <> 'uploading' OR lease_expires_at IS NULL OR lease_expires_at<NOW())"))
	jobUpdate.WithArgs(int64(7), int64(8), "/tmp/new.tar.gz", int64(120), "new-sha", "/apps/sub2api/new.tar.gz", "", service.BaiduUploadJobReady, 0, "", int64(99)).WillReturnResult(sqlmock.NewResult(0, 0))
	itemUpdate := mock.ExpectExec(regexp.QuoteMeta("UPDATE request_audit_upload_items SET status='packaged',updated_at=NOW() WHERE id=$1 AND status IN ('pending','failed','packaged')"))
	itemUpdate.WithArgs(int64(3)).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectCommit()

	job, err := adapter.CreateJob(context.Background(), service.BaiduNetdiskUploadJob{ItemID: 3, ModelGroupID: 8, ModelName: "gpt-5", AccountID: 7, RemotePath: "/apps/sub2api/new.tar.gz", LocalPath: "/tmp/new.tar.gz", Size: 120, SHA256: "new-sha", Status: service.BaiduUploadJobReady})
	require.NoError(t, err)
	require.Equal(t, "/tmp/old.tar.gz", job.LocalPath)
	require.Equal(t, "upload-1", job.UploadID)
	require.Equal(t, service.BaiduUploadJobUploading, job.Status)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterCreatesJobWithBoundItemAggregate(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Date(2026, time.August, 17, 9, 30, 0, 0, time.UTC)
	sourceSHA := strings.Repeat("a", 64)
	planKey, err := service.BuildBaiduNetdiskUploadPlanKey(service.BaiduNetdiskUploadPlan{
		ArchiveVersion: 1,
		AccountID:      7,
		ModelGroupID:   8,
		RemoteDir:      `audit\gpt-5/./`,
		SourceDate:     now,
		Sources: []service.BaiduNetdiskUploadPlanSource{
			{SourceAuditFileID: 101, SHA256: sourceSHA},
		},
	})
	require.NoError(t, err)

	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT job_id FROM request_audit_upload_items WHERE id=$1 AND routing_status='routed' FOR UPDATE")).
		WithArgs(int64(3)).
		WillReturnRows(sqlmock.NewRows([]string{"job_id"}).AddRow(nil))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT source_audit_file_id,source_file_sha256,source_file_size,COALESCE(source_created_at,created_at),remote_dir FROM request_audit_upload_items WHERE id=$1")).
		WithArgs(int64(3)).
		WillReturnRows(sqlmock.NewRows([]string{"source_audit_file_id", "source_file_sha256", "source_file_size", "source_created_at", "remote_dir"}).
			AddRow(int64(101), sourceSHA, int64(4096), now, `audit\gpt-5/./`))
	mock.ExpectQuery(regexp.QuoteMeta("INSERT INTO request_audit_upload_jobs (target_account_id,model_group_id,local_path,file_size,sha256,remote_path,baidu_upload_id,status,file_count,source_bytes,source_date,remote_dir_snapshot,archive_version,plan_key,failure_phase,round_id) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,(SELECT round_id FROM request_audit_upload_items WHERE id=$16)) RETURNING id,created_at,updated_at")).
		WithArgs(int64(7), int64(8), "/tmp/new.tar.gz", int64(120), "new-sha", "/apps/sub2api/new.tar.gz", "", service.BaiduUploadJobReady, 1, int64(4096), "2026-08-17", "audit/gpt-5", 1, planKey, service.BaiduUploadFailureNone, int64(3)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "created_at", "updated_at"}).AddRow(int64(99), now, now))
	mock.ExpectExec(regexp.QuoteMeta("UPDATE request_audit_upload_items SET job_id=$1,status='packaged',updated_at=NOW() WHERE id=$2")).
		WithArgs(int64(99), int64(3)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT " + baiduUploadJobColumns + " FROM request_audit_upload_jobs j" + baiduUploadJobItemsAggregateJoin + " WHERE j.id=$1")).
		WithArgs(int64(99)).
		WillReturnRows(sqlmock.NewRows(baiduUploadJobTestColumns()).AddRow(
			99, 7, 8, "/apps/sub2api/new.tar.gz", "/tmp/new.tar.gz", "", 120, "new-sha", "ready", 0, "", nil, "", now, now,
			1, 4096, "2026-08-17", "audit/gpt-5", 1, planKey, "", 3, "gpt-5", "waiting", 0, "", nil, 1, 0, 0,
		))
	mock.ExpectCommit()

	job, err := adapter.CreateJob(context.Background(), service.BaiduNetdiskUploadJob{ItemID: 3, ModelGroupID: 8, ModelName: "gpt-5", AccountID: 7, RemotePath: "/apps/sub2api/new.tar.gz", LocalPath: "/tmp/new.tar.gz", Size: 120, SHA256: "new-sha", Status: service.BaiduUploadJobReady})

	require.NoError(t, err)
	require.Equal(t, int64(99), job.ID)
	require.Equal(t, int64(3), job.ItemID)
	require.Equal(t, "gpt-5", job.ModelName)
	require.Equal(t, 1, job.FileCount)
	require.Equal(t, int64(4096), job.SourceBytes)
	require.Equal(t, "2026-08-17", job.SourceDate)
	require.Equal(t, "audit/gpt-5", job.RemoteDirSnapshot)
	require.Equal(t, 1, job.ArchiveVersion)
	require.Equal(t, planKey, job.PlanKey)
	require.Equal(t, service.BaiduCleanupWaiting, job.CleanupStatus)
	require.Equal(t, 1, job.CleanupWaitingCount)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduAccountAdapterReleasesWorkerLease(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	adapter := &baiduAccountServiceAdapter{repo: NewBaiduNetdiskRepository(db)}
	query := regexp.QuoteMeta("UPDATE baidu_netdisk_accounts SET lease_owner = '', lease_expires_at = NULL, version = version + 1, updated_at = NOW() WHERE id = $1 AND lease_owner = $2")
	mock.ExpectExec(query).WithArgs(int64(7), "worker-a").WillReturnResult(sqlmock.NewResult(0, 1))

	require.NoError(t, adapter.ReleaseAccountLease(context.Background(), 7, "worker-a"))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduAccountAdapterRenewsOwnedWorkerLease(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	adapter := &baiduAccountServiceAdapter{repo: NewBaiduNetdiskRepository(db)}
	until := time.Now().UTC().Add(15 * time.Minute)
	query := regexp.QuoteMeta("UPDATE baidu_netdisk_accounts SET lease_owner=$2,lease_expires_at=$3,version=version+1,updated_at=NOW() WHERE id=$1 AND enabled=TRUE AND auth_status='authorized' AND (lease_expires_at IS NULL OR lease_expires_at<NOW() OR lease_owner=$2)")
	mock.ExpectExec(query).WithArgs(int64(7), "worker-a", until).WillReturnResult(sqlmock.NewResult(0, 1))

	claimed, err := adapter.ClaimAccountLease(context.Background(), 7, "worker-a", until)
	require.NoError(t, err)
	require.True(t, claimed)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterClaimsExpiredJobLease(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()
	until := now.Add(15 * time.Minute)
	query := `(?s)WITH candidate AS \(.*NOT \(.*status='uploading'.*TIMESTAMPTZ 'epoch'.*\) AS attempt_charged.*FOR UPDATE.*\), claimed AS \(.*UPDATE request_audit_upload_jobs AS job.*RETURNING job\.\*,candidate\.attempt_charged.*\).*SELECT .*j\.attempt_charged FROM claimed j`
	rows := sqlmock.NewRows(append(baiduUploadJobTestColumns(), "attempt_charged")).
		AddRow(55, 7, 8, "/apps/sub2api/a.tar.gz", "/tmp/a.tar.gz", "upload-1", 300, "sha", "uploading", 2, "worker-a", until, "", now.Add(-time.Hour), now, 2, 300, "2026-08-17", "audit/gpt-5", 2, "v2:batch-plan", "uploading", nil, nil, "pending", 3, "cleanup failed", now, 0, 1, 1, false)
	mock.ExpectQuery(query).WithArgs(int64(55), "worker-a", until, 5).WillReturnRows(rows)

	job, claimed, err := adapter.ClaimJobLease(context.Background(), 55, "worker-a", until, 5)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, service.BaiduUploadJobUploading, job.Status)
	require.Equal(t, "worker-a", job.LeaseOwner)
	require.Equal(t, 2, job.Attempts)
	require.False(t, job.AttemptCharged)
	require.Equal(t, 2, job.FileCount)
	require.Equal(t, int64(300), job.SourceBytes)
	require.Equal(t, service.BaiduCleanupPending, job.CleanupStatus)
	require.Equal(t, 1, job.CleanupPendingCount)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterClaimsEpochHandoffWithoutChargingAtAttemptLimit(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Date(2026, 8, 17, 12, 0, 0, 0, time.UTC)
	until := now.Add(15 * time.Minute)
	query := `(?s)WITH candidate AS \(.*NOT \(.*status='uploading'.*status='ready' AND archive_version=2 AND lease_expires_at=TIMESTAMPTZ 'epoch'.*\) AS attempt_charged.*status='ready' AND archive_version=2 AND lease_expires_at=TIMESTAMPTZ 'epoch' AND attempt_count<=\$4.*FOR UPDATE.*\)`
	rows := sqlmock.NewRows(append(baiduUploadJobTestColumns(), "attempt_charged")).
		AddRow(55, 7, 8, "/apps/sub2api/a.tar.gz", "/tmp/a.tar.gz", "", 300, "sha", "uploading", 5, "worker-a", until, "", now.Add(-time.Hour), now, 1, 300, "2026-08-17", "audit/gpt-5", 2, "v2:batch-plan", "", nil, nil, "waiting", 0, "", nil, 1, 0, 0, false)
	mock.ExpectQuery(query).WithArgs(int64(55), "worker-a", until, 5).WillReturnRows(rows)

	job, claimed, err := adapter.ClaimJobLease(context.Background(), 55, "worker-a", until, 5)

	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, 5, job.Attempts)
	require.False(t, job.AttemptCharged)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterListsJobsForItemsWithoutDuplicateJobs(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()
	query := regexp.QuoteMeta("SELECT " + baiduUploadJobColumns + " FROM request_audit_upload_jobs j" + baiduUploadJobItemsAggregateJoin + " WHERE EXISTS (SELECT 1 FROM request_audit_upload_items matched_item WHERE matched_item.job_id=j.id AND matched_item.id IN ($1,$2)) ORDER BY j.id")
	mock.ExpectQuery(query).WithArgs(int64(11), int64(12)).WillReturnRows(sqlmock.NewRows(baiduUploadJobTestColumns()).AddRow(
		55, 7, 8, "/apps/sub2api/a.tar.gz", "/tmp/a.tar.gz", "", 300, "sha", "ready", 0, "", nil, "", now, now,
		2, 300, "2026-08-17", "audit/gpt-5", 2, "v2:batch-plan", "", nil, nil, "waiting", 0, "", nil, 2, 0, 0,
	))

	jobs, err := adapter.ListJobsForItems(context.Background(), []int64{11, 12})

	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.Equal(t, int64(55), jobs[0].ID)
	require.Equal(t, 2, jobs[0].FileCount)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterListsAllJobItemsInStableOrder(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()
	query := regexp.QuoteMeta("SELECT " + baiduUploadItemColumns + " FROM request_audit_upload_items WHERE job_id=$1 ORDER BY id")
	rows := sqlmock.NewRows(baiduUploadItemTestColumns()).
		AddRow(11, 101, 101, "req-101", 8, 7, "gpt-5", "gpt", "a.json", "node-a", "volume-a", 100, "sha-a", now, service.BaiduRoutingRouted, 0, "", nil, service.BaiduUploadItemPackaged, 0, "", service.BaiduCleanupWaiting, 0, "", nil, "", nil, nil, now, now).
		AddRow(12, 102, 102, "req-102", 8, 7, "gpt-5", "gpt", "b.json", "node-b", "volume-b", 200, "sha-b", now, service.BaiduRoutingRouted, 0, "", nil, service.BaiduUploadItemPackaged, 0, "", service.BaiduCleanupWaiting, 0, "", nil, "", nil, nil, now, now)
	mock.ExpectQuery(query).WithArgs(int64(55)).WillReturnRows(rows)

	items, err := adapter.ListJobItems(context.Background(), 55)

	require.NoError(t, err)
	require.Len(t, items, 2)
	require.Equal(t, []int64{11, 12}, []int64{items[0].ID, items[1].ID})
	require.Equal(t, []int64{100, 200}, []int64{items[0].SourceSize, items[1].SourceSize})
	require.Equal(t, []string{"node-a", "node-b"}, []string{items[0].SourceStorageNodeID, items[1].SourceStorageNodeID})
	require.Equal(t, []string{"volume-a", "volume-b"}, []string{items[0].SourceStorageVolumeID, items[1].SourceStorageVolumeID})
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterFencesLeasedJobUpdateByOwner(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	adapter := &baiduUploadServiceAdapter{db: db}
	job := service.BaiduNetdiskUploadJob{ID: 55, AccountID: 7, RemotePath: "/apps/sub2api/a.tar.gz", LocalPath: "/tmp/a.tar.gz", UploadID: "upload-1", Size: 100, SHA256: "sha", Status: service.BaiduUploadJobCompleted, Attempts: 2}
	query := regexp.QuoteMeta("UPDATE request_audit_upload_jobs SET remote_path=$1,local_path=$2,baidu_upload_id=$3,file_size=$4,sha256=$5,status=$6,attempt_count=$7,lease_owner=$8,lease_expires_at=$9,last_error=$10,updated_at=NOW(),completed_at=CASE WHEN $6='completed' THEN NOW() ELSE completed_at END WHERE id=$11 AND status=$12 AND lease_owner=$13")
	mock.ExpectExec(query).
		WithArgs(job.RemotePath, job.LocalPath, job.UploadID, job.Size, job.SHA256, job.Status, job.Attempts, "", nil, "", job.ID, service.BaiduUploadJobUploading, "worker-a").
		WillReturnResult(sqlmock.NewResult(0, 0))

	updated, err := adapter.UpdateLeasedJob(context.Background(), job, service.BaiduUploadJobUploading, "worker-a")
	require.NoError(t, err)
	require.False(t, updated, "a stale owner must not commit another worker's job")
	require.NoError(t, mock.ExpectationsWereMet())
}
