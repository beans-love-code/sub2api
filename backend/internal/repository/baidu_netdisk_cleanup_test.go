package repository

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func baiduCleanupItemRows(now time.Time, auditFileID any, status service.BaiduNetdiskUploadItemStatus, cleanup service.BaiduNetdiskCleanupStatus) *sqlmock.Rows {
	return sqlmock.NewRows([]string{
		"id", "audit_file_id", "source_audit_file_id", "source_request_id", "model_group_id", "target_account_id",
		"model_name", "remote_dir", "source_file_path", "source_storage_node_id", "source_storage_volume_id", "source_file_size", "source_file_sha256", "source_created_at",
		"routing_status", "routing_attempt_count", "routing_last_error", "routing_next_retry_at", "status",
		"attempt_count", "last_error", "cleanup_status", "cleanup_attempt_count", "cleanup_last_error",
		"cleanup_next_retry_at", "cleanup_lease_owner", "cleanup_lease_expires_at", "cleaned_at", "created_at", "updated_at",
	}).AddRow(
		int64(33), auditFileID, int64(101), "req-101", int64(8), int64(7),
		"gpt-5", "gpt-5", "openai/gpt-5/2026-08-16/req-101.json", "node-a", "volume-a", int64(4096), "source-sha", nil,
		service.BaiduRoutingRouted, 0, "", nil, status,
		2, "", cleanup, 1, "", nil, "worker-a", now.Add(time.Minute), nil, now.Add(-time.Hour), now,
	)
}

func TestBaiduNetdiskUploadCompletionEnsureItemPersistsSourceSnapshot(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()
	insert := regexp.QuoteMeta("INSERT INTO request_audit_upload_items (audit_file_id,source_audit_file_id,source_request_id,source_file_path,source_storage_node_id,source_storage_volume_id,source_file_size,source_file_sha256,model_name,model_group_id,target_account_id,remote_dir,status,cleanup_status) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) ON CONFLICT (audit_file_id) DO UPDATE SET source_audit_file_id=COALESCE(request_audit_upload_items.source_audit_file_id,EXCLUDED.source_audit_file_id),source_request_id=CASE WHEN request_audit_upload_items.source_request_id='' THEN EXCLUDED.source_request_id ELSE request_audit_upload_items.source_request_id END,source_file_path=CASE WHEN request_audit_upload_items.source_file_path='' THEN EXCLUDED.source_file_path ELSE request_audit_upload_items.source_file_path END,source_storage_node_id=CASE WHEN request_audit_upload_items.source_storage_node_id='' THEN EXCLUDED.source_storage_node_id ELSE request_audit_upload_items.source_storage_node_id END,source_storage_volume_id=CASE WHEN request_audit_upload_items.source_storage_volume_id='' THEN EXCLUDED.source_storage_volume_id ELSE request_audit_upload_items.source_storage_volume_id END,source_file_size=CASE WHEN request_audit_upload_items.source_file_size=0 THEN EXCLUDED.source_file_size ELSE request_audit_upload_items.source_file_size END,source_file_sha256=CASE WHEN request_audit_upload_items.source_file_sha256='' THEN EXCLUDED.source_file_sha256 ELSE request_audit_upload_items.source_file_sha256 END RETURNING id")
	mock.ExpectQuery(insert).
		WithArgs(int64(101), int64(101), "req-101", "openai/gpt-5/2026-08-16/req-101.json", "node-a", "volume-a", int64(4096), "source-sha", "gpt-5", int64(8), int64(7), "gpt-5", service.BaiduUploadItemPending, service.BaiduCleanupWaiting).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)))
	mock.ExpectQuery("SELECT .*source_audit_file_id.* FROM request_audit_upload_items WHERE id=\\$1").
		WithArgs(int64(33)).
		WillReturnRows(baiduCleanupItemRows(now, nil, service.BaiduUploadItemPending, service.BaiduCleanupWaiting))

	item, err := adapter.EnsureItem(context.Background(), service.BaiduNetdiskUploadItem{
		AuditFileID: 101, SourceAuditFileID: 101, SourceRequestID: "req-101",
		SourcePath: "openai/gpt-5/2026-08-16/req-101.json", SourceStorageNodeID: "node-a", SourceStorageVolumeID: "volume-a", SourceSize: 4096, SourceSHA256: "source-sha",
		ModelName: "gpt-5", ModelGroupID: 8, AccountID: 7, RemoteDir: "gpt-5",
		Status: service.BaiduUploadItemPending, CleanupStatus: service.BaiduCleanupWaiting,
	})

	require.NoError(t, err)
	require.Zero(t, item.AuditFileID, "nullable live index must scan as zero")
	require.Equal(t, int64(101), item.SourceAuditFileID)
	require.Equal(t, "req-101", item.SourceRequestID)
	require.Equal(t, "node-a", item.SourceStorageNodeID)
	require.Equal(t, "volume-a", item.SourceStorageVolumeID)
	require.Equal(t, int64(4096), item.SourceSize)
	require.Equal(t, service.BaiduCleanupWaiting, item.CleanupStatus)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskUploadCompletionEnsureItemBackfillsOnlyEmptySourceSnapshot(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()
	insert := regexp.QuoteMeta("INSERT INTO request_audit_upload_items (audit_file_id,source_audit_file_id,source_request_id,source_file_path,source_storage_node_id,source_storage_volume_id,source_file_size,source_file_sha256,model_name,model_group_id,target_account_id,remote_dir,status,cleanup_status) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) ON CONFLICT (audit_file_id) DO UPDATE SET source_audit_file_id=COALESCE(request_audit_upload_items.source_audit_file_id,EXCLUDED.source_audit_file_id),source_request_id=CASE WHEN request_audit_upload_items.source_request_id='' THEN EXCLUDED.source_request_id ELSE request_audit_upload_items.source_request_id END,source_file_path=CASE WHEN request_audit_upload_items.source_file_path='' THEN EXCLUDED.source_file_path ELSE request_audit_upload_items.source_file_path END,source_storage_node_id=CASE WHEN request_audit_upload_items.source_storage_node_id='' THEN EXCLUDED.source_storage_node_id ELSE request_audit_upload_items.source_storage_node_id END,source_storage_volume_id=CASE WHEN request_audit_upload_items.source_storage_volume_id='' THEN EXCLUDED.source_storage_volume_id ELSE request_audit_upload_items.source_storage_volume_id END,source_file_size=CASE WHEN request_audit_upload_items.source_file_size=0 THEN EXCLUDED.source_file_size ELSE request_audit_upload_items.source_file_size END,source_file_sha256=CASE WHEN request_audit_upload_items.source_file_sha256='' THEN EXCLUDED.source_file_sha256 ELSE request_audit_upload_items.source_file_sha256 END RETURNING id")
	mock.ExpectQuery(insert).
		WithArgs(int64(101), int64(101), "req-101", "openai/gpt-5/2026-08-16/req-101.json", "", "", int64(4096), "source-sha", "gpt-5", int64(8), int64(7), "new-route", service.BaiduUploadItemPending, service.BaiduCleanupWaiting).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)))
	mock.ExpectQuery("SELECT .*source_audit_file_id.* FROM request_audit_upload_items WHERE id=\\$1").
		WithArgs(int64(33)).
		WillReturnRows(baiduCleanupItemRows(now, int64(101), service.BaiduUploadItemUploaded, service.BaiduCleanupPending))

	item, err := adapter.EnsureItem(context.Background(), service.BaiduNetdiskUploadItem{
		AuditFileID: 101, SourceAuditFileID: 101, SourceRequestID: "req-101",
		SourcePath: "openai/gpt-5/2026-08-16/req-101.json", SourceSize: 4096, SourceSHA256: "source-sha",
		ModelName: "gpt-5", ModelGroupID: 8, AccountID: 7, RemoteDir: "new-route",
		Status: service.BaiduUploadItemPending, CleanupStatus: service.BaiduCleanupWaiting,
	})

	require.NoError(t, err)
	require.Equal(t, service.BaiduUploadItemUploaded, item.Status, "conflict must preserve route progress")
	require.Equal(t, service.BaiduCleanupPending, item.CleanupStatus, "conflict must preserve cleanup progress")
	require.NoError(t, mock.ExpectationsWereMet())
}

type baiduBatchUploadCompletionRepository interface {
	CompleteLeasedUpload(context.Context, service.BaiduNetdiskUploadJob, string) (int, bool, error)
	RecoverCompletedUpload(context.Context, int64) (int, bool, error)
}

func requireBaiduBatchUploadCompletionRepository(t *testing.T, adapter *baiduUploadServiceAdapter) baiduBatchUploadCompletionRepository {
	t.Helper()
	completion, ok := any(adapter).(baiduBatchUploadCompletionRepository)
	require.True(t, ok, "upload completion repository must expose job-scoped batch completion and recovery")
	return completion
}

func TestBaiduNetdiskUploadCompletionCommitsJobAndAllItemsWithoutDowngradingCompletedCleanup(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	completion := requireBaiduBatchUploadCompletionRepository(t, adapter)
	job := service.BaiduNetdiskUploadJob{ID: 55, RemotePath: "/apps/sub2api/a.tar.gz", LocalPath: "/tmp/a.tar.gz", UploadID: "upload-1", Size: 4096, SHA256: "archive-sha", Attempts: 2}

	mock.ExpectBegin()
	mock.ExpectQuery("SELECT status,lease_owner,file_count FROM request_audit_upload_jobs WHERE id=\\$1 FOR UPDATE").
		WithArgs(job.ID).
		WillReturnRows(sqlmock.NewRows([]string{"status", "lease_owner", "file_count"}).AddRow(service.BaiduUploadJobUploading, "worker-a", 2))
	mock.ExpectQuery("SELECT id FROM request_audit_upload_items WHERE job_id=\\$1 ORDER BY id FOR UPDATE").
		WithArgs(job.ID).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)).AddRow(int64(34)))
	mock.ExpectExec("UPDATE request_audit_upload_jobs SET .*status='completed'.*WHERE id=\\$7 AND status='uploading' AND lease_owner=\\$8 AND lease_expires_at IS NOT NULL AND lease_expires_at>NOW\\(\\) AND lease_expires_at>CLOCK_TIMESTAMP\\(\\)").
		WithArgs(job.RemotePath, job.LocalPath, job.UploadID, job.Size, job.SHA256, job.Attempts, job.ID, "worker-a").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("UPDATE request_audit_upload_items SET status='uploaded'.*last_error=''.*cleanup_status=CASE WHEN cleanup_status='completed' THEN cleanup_status ELSE 'pending' END.*cleanup_attempt_count=CASE WHEN cleanup_status='completed' THEN cleanup_attempt_count ELSE 0 END.*cleanup_next_retry_at=CASE WHEN cleanup_status='completed' THEN cleanup_next_retry_at ELSE NULL END.*cleanup_lease_owner=CASE WHEN cleanup_status='completed' THEN cleanup_lease_owner ELSE '' END.*cleanup_lease_expires_at=CASE WHEN cleanup_status='completed' THEN cleanup_lease_expires_at ELSE NULL END.*cleanup_last_error=CASE WHEN cleanup_status='completed' THEN cleanup_last_error ELSE '' END.*cleaned_at=CASE WHEN cleanup_status='completed' THEN cleaned_at ELSE NULL END.*WHERE job_id=\\$1").
		WithArgs(job.ID).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectCommit()

	updatedCount, completed, err := completion.CompleteLeasedUpload(context.Background(), job, "worker-a")

	require.NoError(t, err)
	require.True(t, completed)
	require.Equal(t, 2, updatedCount)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskUploadCompletionRejectsStaleOwner(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	completion := requireBaiduBatchUploadCompletionRepository(t, adapter)

	mock.ExpectBegin()
	mock.ExpectQuery("SELECT status,lease_owner,file_count FROM request_audit_upload_jobs WHERE id=\\$1 FOR UPDATE").
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"status", "lease_owner", "file_count"}).AddRow(service.BaiduUploadJobUploading, "worker-b", 2))
	mock.ExpectRollback()

	updatedCount, completed, err := completion.CompleteLeasedUpload(context.Background(), service.BaiduNetdiskUploadJob{ID: 55}, "worker-a")

	require.NoError(t, err)
	require.False(t, completed)
	require.Zero(t, updatedCount)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskUploadCompletionRejectsJobWithoutItems(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	completion := requireBaiduBatchUploadCompletionRepository(t, adapter)

	mock.ExpectBegin()
	mock.ExpectQuery("SELECT status,lease_owner,file_count FROM request_audit_upload_jobs WHERE id=\\$1 FOR UPDATE").
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"status", "lease_owner", "file_count"}).AddRow(service.BaiduUploadJobUploading, "worker-a", 1))
	mock.ExpectQuery("SELECT id FROM request_audit_upload_items WHERE job_id=\\$1 ORDER BY id FOR UPDATE").
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectRollback()

	updatedCount, completed, err := completion.CompleteLeasedUpload(context.Background(), service.BaiduNetdiskUploadJob{ID: 55}, "worker-a")

	require.NoError(t, err)
	require.False(t, completed)
	require.Zero(t, updatedCount)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskUploadCompletionRejectsFileCountMismatchBeforeCompletingJob(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	completion := requireBaiduBatchUploadCompletionRepository(t, adapter)

	mock.ExpectBegin()
	mock.ExpectQuery("SELECT status,lease_owner,file_count FROM request_audit_upload_jobs WHERE id=\\$1 FOR UPDATE").
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"status", "lease_owner", "file_count"}).AddRow(service.BaiduUploadJobUploading, "worker-a", 3))
	mock.ExpectQuery("SELECT id FROM request_audit_upload_items WHERE job_id=\\$1 ORDER BY id FOR UPDATE").
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)).AddRow(int64(34)))
	mock.ExpectRollback()

	updatedCount, completed, err := completion.CompleteLeasedUpload(context.Background(), service.BaiduNetdiskUploadJob{ID: 55}, "worker-a")

	require.EqualError(t, err, "completed upload item count mismatch: job=3 actual=2")
	require.False(t, completed)
	require.Zero(t, updatedCount)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskUploadCompletionRollsBackJobWhenItemBatchUpdateFails(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	completion := requireBaiduBatchUploadCompletionRepository(t, adapter)
	job := service.BaiduNetdiskUploadJob{ID: 55, RemotePath: "/apps/sub2api/a.tar.gz", LocalPath: "/tmp/a.tar.gz", UploadID: "upload-1", Size: 4096, SHA256: "archive-sha", Attempts: 2}

	mock.ExpectBegin()
	mock.ExpectQuery("SELECT status,lease_owner,file_count FROM request_audit_upload_jobs WHERE id=\\$1 FOR UPDATE").
		WithArgs(job.ID).
		WillReturnRows(sqlmock.NewRows([]string{"status", "lease_owner", "file_count"}).AddRow(service.BaiduUploadJobUploading, "worker-a", 2))
	mock.ExpectQuery("SELECT id FROM request_audit_upload_items WHERE job_id=\\$1 ORDER BY id FOR UPDATE").
		WithArgs(job.ID).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)).AddRow(int64(34)))
	mock.ExpectExec("UPDATE request_audit_upload_jobs SET .*status='completed'.*WHERE id=\\$7 AND status='uploading' AND lease_owner=\\$8 AND lease_expires_at IS NOT NULL AND lease_expires_at>NOW\\(\\) AND lease_expires_at>CLOCK_TIMESTAMP\\(\\)").
		WithArgs(job.RemotePath, job.LocalPath, job.UploadID, job.Size, job.SHA256, job.Attempts, job.ID, "worker-a").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("UPDATE request_audit_upload_items SET status='uploaded'.*WHERE job_id=\\$1").
		WithArgs(job.ID).
		WillReturnError(errors.New("item batch update failed"))
	mock.ExpectRollback()

	updatedCount, completed, err := completion.CompleteLeasedUpload(context.Background(), job, "worker-a")

	require.EqualError(t, err, "item batch update failed")
	require.False(t, completed)
	require.Zero(t, updatedCount)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskUploadCompletionRollsBackWhenLockedAndUpdatedItemCountsDiffer(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	completion := requireBaiduBatchUploadCompletionRepository(t, adapter)
	job := service.BaiduNetdiskUploadJob{ID: 55, RemotePath: "/apps/sub2api/a.tar.gz", LocalPath: "/tmp/a.tar.gz", UploadID: "upload-1", Size: 4096, SHA256: "archive-sha", Attempts: 2}

	mock.ExpectBegin()
	mock.ExpectQuery("SELECT status,lease_owner,file_count FROM request_audit_upload_jobs WHERE id=\\$1 FOR UPDATE").
		WithArgs(job.ID).
		WillReturnRows(sqlmock.NewRows([]string{"status", "lease_owner", "file_count"}).AddRow(service.BaiduUploadJobUploading, "worker-a", 2))
	mock.ExpectQuery("SELECT id FROM request_audit_upload_items WHERE job_id=\\$1 ORDER BY id FOR UPDATE").
		WithArgs(job.ID).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)).AddRow(int64(34)))
	mock.ExpectExec("UPDATE request_audit_upload_jobs SET .*status='completed'.*WHERE id=\\$7 AND status='uploading' AND lease_owner=\\$8 AND lease_expires_at IS NOT NULL AND lease_expires_at>NOW\\(\\) AND lease_expires_at>CLOCK_TIMESTAMP\\(\\)").
		WithArgs(job.RemotePath, job.LocalPath, job.UploadID, job.Size, job.SHA256, job.Attempts, job.ID, "worker-a").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("UPDATE request_audit_upload_items SET status='uploaded'.*WHERE job_id=\\$1").
		WithArgs(job.ID).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectRollback()

	updatedCount, completed, err := completion.CompleteLeasedUpload(context.Background(), job, "worker-a")

	require.EqualError(t, err, "completed upload item count changed: locked 2, updated 1")
	require.False(t, completed)
	require.Zero(t, updatedCount)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskUploadCompletionReturnsUnappliedWhenCommitFails(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	completion := requireBaiduBatchUploadCompletionRepository(t, adapter)
	job := service.BaiduNetdiskUploadJob{ID: 55, RemotePath: "/apps/sub2api/a.tar.gz", LocalPath: "/tmp/a.tar.gz", UploadID: "upload-1", Size: 4096, SHA256: "archive-sha", Attempts: 2}

	mock.ExpectBegin()
	mock.ExpectQuery("SELECT status,lease_owner,file_count FROM request_audit_upload_jobs WHERE id=\\$1 FOR UPDATE").
		WithArgs(job.ID).
		WillReturnRows(sqlmock.NewRows([]string{"status", "lease_owner", "file_count"}).AddRow(service.BaiduUploadJobUploading, "worker-a", 2))
	mock.ExpectQuery("SELECT id FROM request_audit_upload_items WHERE job_id=\\$1 ORDER BY id FOR UPDATE").
		WithArgs(job.ID).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)).AddRow(int64(34)))
	mock.ExpectExec("UPDATE request_audit_upload_jobs SET .*status='completed'.*WHERE id=\\$7 AND status='uploading' AND lease_owner=\\$8 AND lease_expires_at IS NOT NULL AND lease_expires_at>NOW\\(\\) AND lease_expires_at>CLOCK_TIMESTAMP\\(\\)").
		WithArgs(job.RemotePath, job.LocalPath, job.UploadID, job.Size, job.SHA256, job.Attempts, job.ID, "worker-a").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("UPDATE request_audit_upload_items SET status='uploaded'.*WHERE job_id=\\$1").
		WithArgs(job.ID).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectCommit().WillReturnError(errors.New("commit failed"))

	updatedCount, completed, err := completion.CompleteLeasedUpload(context.Background(), job, "worker-a")

	require.EqualError(t, err, "commit failed")
	require.False(t, completed)
	require.Zero(t, updatedCount)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskUploadCompletionRecoversAllLegacyItemsWithoutDowngradingCleanup(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	completion := requireBaiduBatchUploadCompletionRepository(t, adapter)

	mock.ExpectBegin()
	mock.ExpectQuery("SELECT status FROM request_audit_upload_jobs WHERE id=\\$1 FOR UPDATE").
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"status"}).AddRow(service.BaiduUploadJobCompleted))
	mock.ExpectQuery("SELECT id FROM request_audit_upload_items WHERE job_id=\\$1 ORDER BY id FOR UPDATE").
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)).AddRow(int64(34)).AddRow(int64(35)))
	mock.ExpectExec("UPDATE request_audit_upload_items SET status='uploaded'.*cleanup_status=CASE WHEN cleanup_status='waiting' THEN 'pending' ELSE cleanup_status END.*WHERE job_id=\\$1 AND \\(status<>'uploaded' OR cleanup_status='waiting'\\)").
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectCommit()

	updatedCount, recovered, err := completion.RecoverCompletedUpload(context.Background(), 55)

	require.NoError(t, err)
	require.True(t, recovered)
	require.Equal(t, 2, updatedCount)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskUploadCompletionRecoveryRejectsIneligibleJobOrMissingItems(t *testing.T) {
	tests := []struct {
		name           string
		status         service.BaiduNetdiskUploadJobStatus
		expectItemLock bool
	}{
		{name: "job is not completed", status: service.BaiduUploadJobUploading},
		{name: "completed job has no items", status: service.BaiduUploadJobCompleted, expectItemLock: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			adapter := &baiduUploadServiceAdapter{db: db}
			completion := requireBaiduBatchUploadCompletionRepository(t, adapter)

			mock.ExpectBegin()
			mock.ExpectQuery("SELECT status FROM request_audit_upload_jobs WHERE id=\\$1 FOR UPDATE").
				WithArgs(int64(55)).
				WillReturnRows(sqlmock.NewRows([]string{"status"}).AddRow(tt.status))
			if tt.expectItemLock {
				mock.ExpectQuery("SELECT id FROM request_audit_upload_items WHERE job_id=\\$1 ORDER BY id FOR UPDATE").
					WithArgs(int64(55)).
					WillReturnRows(sqlmock.NewRows([]string{"id"}))
			}
			mock.ExpectRollback()

			updatedCount, recovered, err := completion.RecoverCompletedUpload(context.Background(), 55)

			require.NoError(t, err)
			require.False(t, recovered)
			require.Zero(t, updatedCount)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBaiduNetdiskUploadCompletionRecoveryRollsBackBatchFailures(t *testing.T) {
	tests := []struct {
		name       string
		updateErr  error
		commitErr  error
		updateRows int64
	}{
		{name: "item batch update fails", updateErr: errors.New("recovery update failed")},
		{name: "commit fails", updateRows: 2, commitErr: errors.New("recovery commit failed")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			adapter := &baiduUploadServiceAdapter{db: db}
			completion := requireBaiduBatchUploadCompletionRepository(t, adapter)

			mock.ExpectBegin()
			mock.ExpectQuery("SELECT status FROM request_audit_upload_jobs WHERE id=\\$1 FOR UPDATE").
				WithArgs(int64(55)).
				WillReturnRows(sqlmock.NewRows([]string{"status"}).AddRow(service.BaiduUploadJobCompleted))
			mock.ExpectQuery("SELECT id FROM request_audit_upload_items WHERE job_id=\\$1 ORDER BY id FOR UPDATE").
				WithArgs(int64(55)).
				WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)).AddRow(int64(34)))
			update := mock.ExpectExec("UPDATE request_audit_upload_items SET status='uploaded'.*WHERE job_id=\\$1 AND \\(status<>'uploaded' OR cleanup_status='waiting'\\)").WithArgs(int64(55))
			if tt.updateErr != nil {
				update.WillReturnError(tt.updateErr)
				mock.ExpectRollback()
			} else {
				update.WillReturnResult(sqlmock.NewResult(0, tt.updateRows))
				mock.ExpectCommit().WillReturnError(tt.commitErr)
			}

			updatedCount, recovered, err := completion.RecoverCompletedUpload(context.Background(), 55)

			require.ErrorIs(t, err, firstNonNilError(tt.updateErr, tt.commitErr))
			require.False(t, recovered)
			require.Zero(t, updatedCount)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBaiduNetdiskUploadCompletionRecoveryAppliesWithoutChangingConsistentItems(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	completion := requireBaiduBatchUploadCompletionRepository(t, adapter)

	mock.ExpectBegin()
	mock.ExpectQuery("SELECT status FROM request_audit_upload_jobs WHERE id=\\$1 FOR UPDATE").
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"status"}).AddRow(service.BaiduUploadJobCompleted))
	mock.ExpectQuery("SELECT id FROM request_audit_upload_items WHERE job_id=\\$1 ORDER BY id FOR UPDATE").
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)).AddRow(int64(34)))
	mock.ExpectExec("UPDATE request_audit_upload_items SET status='uploaded'.*WHERE job_id=\\$1 AND \\(status<>'uploaded' OR cleanup_status='waiting'\\)").
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectCommit()

	updatedCount, recovered, err := completion.RecoverCompletedUpload(context.Background(), 55)

	require.NoError(t, err)
	require.True(t, recovered)
	require.Zero(t, updatedCount)
	require.NoError(t, mock.ExpectationsWereMet())
}

func firstNonNilError(errors ...error) error {
	for _, err := range errors {
		if err != nil {
			return err
		}
	}
	return nil
}

func TestBaiduNetdiskCleanupClaimsOnlyDueExpiredLeases(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()
	until := now.Add(2 * time.Minute)

	mock.ExpectBegin()
	mock.ExpectQuery("(?s)WITH candidates AS .*cleanup_status='pending'.*cleanup_next_retry_at IS NULL OR cleanup_next_retry_at<=\\$1.*cleanup_lease_expires_at IS NULL OR cleanup_lease_expires_at<\\$1.*FOR UPDATE SKIP LOCKED.*UPDATE request_audit_upload_items.*cleanup_lease_owner=\\$3.*RETURNING").
		WithArgs(now, 10, "worker-a", until).
		WillReturnRows(baiduCleanupItemRows(now, int64(101), service.BaiduUploadItemUploaded, service.BaiduCleanupPending))
	mock.ExpectCommit()

	items, err := adapter.ClaimPendingCleanup(context.Background(), "worker-a", now, until, 10)

	require.NoError(t, err)
	require.Len(t, items, 1)
	require.Equal(t, "worker-a", items[0].CleanupLeaseOwner)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskCleanupCompletionAndFailureAreOwnerFenced(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()
	nextRetry := now.Add(time.Minute)

	mock.ExpectExec("UPDATE request_audit_upload_items SET cleanup_status='completed'.*WHERE id=\\$1 AND cleanup_status='pending' AND cleanup_lease_owner=\\$2").
		WithArgs(int64(33), "worker-a", now).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("UPDATE request_audit_upload_items SET cleanup_attempt_count=cleanup_attempt_count\\+1.*WHERE id=\\$1 AND cleanup_status='pending' AND cleanup_lease_owner=\\$2").
		WithArgs(int64(33), "worker-a", "access_token=***", nextRetry).
		WillReturnResult(sqlmock.NewResult(0, 1))

	completed, err := adapter.CompleteCleanup(context.Background(), 33, "worker-a", now)
	require.NoError(t, err)
	require.False(t, completed)
	failed, err := adapter.FailCleanup(context.Background(), 33, "worker-a", " access_token=secret ", nextRetry)
	require.NoError(t, err)
	require.True(t, failed)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskCleanupRejectsEmptyOwnerWithoutUpdating(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()

	completed, err := adapter.CompleteCleanup(context.Background(), 33, "   ", now)
	require.False(t, completed)
	require.EqualError(t, err, "cleanup lease owner is required")
	failed, err := adapter.FailCleanup(context.Background(), 33, "", "failure", now.Add(time.Minute))
	require.False(t, failed)
	require.EqualError(t, err, "cleanup lease owner is required")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSanitizeBaiduErrorRedactsCredentialsBearerAndAbsolutePaths(t *testing.T) {
	message := `remove /srv/sub2api/request-audit/private/request.json: access_token=token-value refresh_token=refresh-value client_secret=client-value authorization_code=code-value Authorization: Bearer bearer-value`

	got := sanitizeBaiduError(message)

	for _, secret := range []string{"token-value", "refresh-value", "client-value", "code-value", "bearer-value", "/srv/sub2api", "private/request.json"} {
		if strings.Contains(got, secret) {
			t.Fatalf("sanitized error leaked %q: %s", secret, got)
		}
	}
	for _, redacted := range []string{"access_token=***", "refresh_token=***", "client_secret=***", "authorization_code=***", "Bearer ***", "<path>"} {
		if !strings.Contains(got, redacted) {
			t.Fatalf("sanitized error missing %q: %s", redacted, got)
		}
	}
}

func TestSanitizeBaiduErrorTruncatesAtUTF8Boundary(t *testing.T) {
	got := sanitizeBaiduError(strings.Repeat("a", 999) + "密")

	if len(got) > 1000 {
		t.Fatalf("sanitized error length = %d, want <= 1000", len(got))
	}
	if !utf8.ValidString(got) {
		t.Fatalf("sanitized error is not valid UTF-8: %q", got)
	}
	if got != strings.Repeat("a", 999) {
		t.Fatalf("sanitized error split or retained a partial multibyte rune, length=%d", len(got))
	}
}

func TestBaiduNetdiskCleanupListsAndClearsCompletedArchivesWithCAS(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()
	jobRows := baiduCleanupJobRowsWithStatus(now, service.BaiduCleanupCompleted)
	mock.ExpectQuery(regexp.QuoteMeta("SELECT " + baiduUploadJobColumns + " FROM request_audit_upload_jobs j" + baiduUploadJobItemsAggregateJoin + " WHERE j.status='completed' AND j.local_path<>'' AND j.file_count>0 AND (SELECT COUNT(*) FROM request_audit_upload_items expected_item WHERE expected_item.job_id=j.id)=j.file_count AND NOT EXISTS (SELECT 1 FROM request_audit_upload_items incomplete_item WHERE incomplete_item.job_id=j.id AND incomplete_item.cleanup_status<>'completed') ORDER BY j.id LIMIT $1")).
		WithArgs(10).
		WillReturnRows(jobRows)
	mock.ExpectExec("UPDATE request_audit_upload_jobs AS job SET local_path='',updated_at=NOW\\(\\) WHERE job.id=\\$1 AND job.status='completed' AND job.local_path=\\$2 AND job.file_count>0 AND \\(SELECT COUNT\\(\\*\\) FROM request_audit_upload_items expected_item WHERE expected_item.job_id=job.id\\)=job.file_count AND NOT EXISTS").
		WithArgs(int64(55), "/tmp/a.tar.gz").
		WillReturnResult(sqlmock.NewResult(0, 1))

	jobs, err := adapter.ListCompletedArchives(context.Background(), 10)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.Equal(t, service.BaiduCleanupCompleted, jobs[0].CleanupStatus)
	require.Equal(t, 2, jobs[0].CleanupAttempts)
	require.Equal(t, "cleanup failed", jobs[0].CleanupLastError)
	cleared, err := adapter.ClearCompletedArchive(context.Background(), 55, "/tmp/a.tar.gz")
	require.NoError(t, err)
	require.True(t, cleared)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskCleanupClearCompletedArchiveRequiresAllItemsCompletedAtUpdateTime(t *testing.T) {
	tests := []struct {
		name      string
		localPath string
		rows      int64
		want      bool
	}{
		{name: "mixed cleanup states", localPath: "/tmp/mixed.tar.gz"},
		{name: "incomplete cleanup", localPath: "/tmp/incomplete.tar.gz"},
		{name: "zero items", localPath: "/tmp/orphan.tar.gz"},
		{name: "expected local path mismatch", localPath: "/tmp/stale.tar.gz"},
		{name: "all completed", localPath: "/tmp/completed.tar.gz", rows: 1, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			adapter := &baiduUploadServiceAdapter{db: db}
			mock.ExpectExec("UPDATE request_audit_upload_jobs AS job SET local_path='',updated_at=NOW\\(\\) WHERE job.id=\\$1 AND job.status='completed' AND job.local_path=\\$2 AND job.file_count>0 AND \\(SELECT COUNT\\(\\*\\) FROM request_audit_upload_items expected_item WHERE expected_item.job_id=job.id\\)=job.file_count AND NOT EXISTS \\(SELECT 1 FROM request_audit_upload_items incomplete_item WHERE incomplete_item.job_id=job.id AND incomplete_item.cleanup_status<>'completed'\\)").
				WithArgs(int64(55), tt.localPath).
				WillReturnResult(sqlmock.NewResult(0, tt.rows))

			cleared, err := adapter.ClearCompletedArchive(context.Background(), 55, tt.localPath)

			require.NoError(t, err)
			require.Equal(t, tt.want, cleared)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBaiduNetdiskCleanupClearCompletedArchiveRejectsInvalidCASInput(t *testing.T) {
	tests := []struct {
		name      string
		jobID     int64
		localPath string
	}{
		{name: "invalid job id", localPath: "/tmp/a.tar.gz"},
		{name: "empty expected path", jobID: 55},
		{name: "blank expected path", jobID: 55, localPath: "  \t "},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			adapter := &baiduUploadServiceAdapter{db: db}

			cleared, err := adapter.ClearCompletedArchive(context.Background(), tt.jobID, tt.localPath)

			require.NoError(t, err)
			require.False(t, cleared)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBaiduNetdiskCleanupExcludesArchiveWithMixedItemCleanupStates(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	query := regexp.QuoteMeta("SELECT " + baiduUploadJobColumns + " FROM request_audit_upload_jobs j" + baiduUploadJobItemsAggregateJoin + " WHERE j.status='completed' AND j.local_path<>'' AND j.file_count>0 AND (SELECT COUNT(*) FROM request_audit_upload_items expected_item WHERE expected_item.job_id=j.id)=j.file_count AND NOT EXISTS (SELECT 1 FROM request_audit_upload_items incomplete_item WHERE incomplete_item.job_id=j.id AND incomplete_item.cleanup_status<>'completed') ORDER BY j.id LIMIT $1")
	mock.ExpectQuery(query).WithArgs(10).WillReturnRows(sqlmock.NewRows(baiduUploadJobTestColumns()))

	jobs, err := adapter.ListCompletedArchives(context.Background(), 10)

	require.NoError(t, err)
	require.Empty(t, jobs)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskCleanupListsCompletedUploadsThatNeedRecovery(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT " + baiduUploadJobColumns + " FROM request_audit_upload_jobs j" + baiduUploadJobItemsAggregateJoin + " WHERE j.status='completed' AND EXISTS (SELECT 1 FROM request_audit_upload_items recovery_item WHERE recovery_item.job_id=j.id AND (recovery_item.status<>'uploaded' OR recovery_item.cleanup_status='waiting')) ORDER BY j.id LIMIT $1")).
		WithArgs(10).
		WillReturnRows(baiduCleanupAggregatedJobRowsForRecovery(now))

	jobs, err := adapter.ListCompletedUploadsForRecovery(context.Background(), 10)

	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.Equal(t, service.BaiduUploadJobCompleted, jobs[0].Status)
	require.Equal(t, service.BaiduCleanupWaiting, jobs[0].CleanupStatus)
	require.Equal(t, 2, jobs[0].FileCount)
	require.Zero(t, jobs[0].ItemID)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskCleanupSummaryUsesUnboundedAggregate(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	mock.ExpectQuery("SELECT \\(SELECT COUNT\\(\\*\\) FROM request_audit_upload_jobs WHERE status IN \\('pending','packaging','ready','uploading'\\)\\) AS active_upload_jobs,COUNT\\(\\*\\) FILTER \\(WHERE status='uploaded' AND cleanup_status='pending'\\) AS cleanup_pending,COUNT\\(\\*\\) FILTER \\(WHERE cleanup_status='completed'\\) AS cleanup_completed FROM request_audit_upload_items").
		WillReturnRows(sqlmock.NewRows([]string{"active_upload_jobs", "cleanup_pending", "cleanup_completed"}).AddRow(12, 7, 91))

	summary, err := adapter.GetUploadSummary(context.Background())

	require.NoError(t, err)
	require.Equal(t, int64(12), summary.ActiveUploadJobs)
	require.Equal(t, int64(7), summary.CleanupPending)
	require.Equal(t, int64(91), summary.CleanupCompleted)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskCleanupListJobsIncludesCleanupLedger(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT "+baiduUploadJobColumns+" FROM request_audit_upload_jobs j"+baiduUploadJobItemsAggregateJoin+" WHERE j.target_account_id=$1 ORDER BY j.id LIMIT $2")).
		WithArgs(int64(7), 20).
		WillReturnRows(baiduCleanupJobRows(now))

	jobs, err := adapter.ListJobs(context.Background(), 7, nil, 20)

	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.Equal(t, service.BaiduCleanupPending, jobs[0].CleanupStatus)
	require.Equal(t, 2, jobs[0].CleanupAttempts)
	require.Equal(t, "cleanup failed", jobs[0].CleanupLastError)
	require.NotNil(t, jobs[0].CleanedAt)
	require.NoError(t, mock.ExpectationsWereMet())
}

func baiduCleanupJobRows(now time.Time) *sqlmock.Rows {
	return baiduCleanupJobRowsWithStatus(now, service.BaiduCleanupPending)
}

func baiduCleanupJobRowsWithStatus(now time.Time, cleanupStatus service.BaiduNetdiskCleanupStatus) *sqlmock.Rows {
	waitingCount, pendingCount, completedCount := 0, 0, 0
	switch cleanupStatus {
	case service.BaiduCleanupWaiting:
		waitingCount = 1
	case service.BaiduCleanupPending:
		pendingCount = 1
	case service.BaiduCleanupCompleted:
		completedCount = 1
	}
	return sqlmock.NewRows([]string{
		"id", "target_account_id", "model_group_id", "remote_path", "local_path", "baidu_upload_id", "file_size", "sha256",
		"status", "attempt_count", "lease_owner", "lease_expires_at", "last_error", "created_at", "updated_at",
		"file_count", "source_bytes", "source_date", "remote_dir_snapshot", "archive_version", "plan_key", "failure_phase",
		"item_id", "model_name", "cleanup_status", "cleanup_attempt_count", "cleanup_last_error", "cleaned_at",
		"cleanup_waiting_count", "cleanup_pending_count", "cleanup_completed_count",
	}).AddRow(
		55, 7, 8, "/apps/sub2api/a.tar.gz", "/tmp/a.tar.gz", "upload-1", 4096, "archive-sha",
		"completed", 2, "", nil, "", now.Add(-time.Hour), now,
		1, 4096, "2026-08-16", "gpt-5", 1, "plan-key", "", 33, "gpt-5",
		cleanupStatus, 2, "cleanup failed", now, waitingCount, pendingCount, completedCount,
	)
}

func baiduCleanupAggregatedJobRowsForRecovery(now time.Time) *sqlmock.Rows {
	return sqlmock.NewRows([]string{
		"id", "target_account_id", "model_group_id", "remote_path", "local_path", "baidu_upload_id", "file_size", "sha256",
		"status", "attempt_count", "lease_owner", "lease_expires_at", "last_error", "created_at", "updated_at",
		"file_count", "source_bytes", "source_date", "remote_dir_snapshot", "archive_version", "plan_key", "failure_phase",
		"item_id", "model_name", "cleanup_status", "cleanup_attempt_count", "cleanup_last_error", "cleaned_at",
		"cleanup_waiting_count", "cleanup_pending_count", "cleanup_completed_count",
	}).AddRow(
		55, 7, 8, "/apps/sub2api/a.tar.gz", "/tmp/a.tar.gz", "upload-1", 8192, "archive-sha",
		"completed", 2, "", nil, "", now.Add(-time.Hour), now,
		2, 8192, "2026-08-16", "gpt-5", 1, "plan-key", "", nil, nil,
		service.BaiduCleanupWaiting, 2, "cleanup failed", now, 1, 0, 1,
	)
}
