package repository

import (
	"context"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/stretchr/testify/require"
)

func TestRequestAuditExportRepositorySnapshotsMaximumID(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	mock.ExpectQuery(regexp.QuoteMeta("SELECT COALESCE(MAX(id),0) FROM request_audit_files")).
		WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(int64(91)))

	repo := NewRequestAuditFileRepository(db)
	source, ok := repo.(interface {
		MaxID(context.Context) (int64, error)
	})
	require.True(t, ok)
	maxID, err := source.MaxID(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(91), maxID)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditExportRepositorySnapshotsFilteredCountAndMaximumID(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	mock.ExpectQuery("SELECT COUNT\\(\\*\\), COALESCE\\(MAX\\(id\\),0\\) FROM request_audit_files WHERE requested_model = \\$1").
		WithArgs("gpt-4o").WillReturnRows(sqlmock.NewRows([]string{"count", "max"}).AddRow(int64(3), int64(55)))

	repo := NewRequestAuditFileRepository(db)
	source := repo.(interface {
		Snapshot(context.Context, requestaudit.FileFilter) (int64, int64, error)
	})
	total, maxID, err := source.Snapshot(context.Background(), requestaudit.FileFilter{RequestedModel: "gpt-4o"})
	require.NoError(t, err)
	require.Equal(t, int64(3), total)
	require.Equal(t, int64(55), maxID)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditExportRepositoryCreatesParameterizedTask(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	now := time.Now().UTC()
	mock.ExpectQuery("INSERT INTO request_audit_exports").
		WithArgs("node-1", requestaudit.ExportStatusQueued, int64(0), `{"requested_model":"gpt-4o"}`, int64(44), int64(0), int64(1024), int64(0), int64(0), int64(0), int64(0), 0, "", now, now, nil, nil).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(7)))

	repo := NewRequestAuditFileRepository(db)
	store, ok := repo.(requestaudit.ExportStore)
	require.True(t, ok)
	task, err := store.CreateExport(context.Background(), requestaudit.ExportTask{
		OwnerID: "node-1", Status: requestaudit.ExportStatusQueued, FilterSnapshot: []byte(`{"requested_model":"gpt-4o"}`),
		MaxFileID: 44, TargetBytes: 1024, CreatedAt: now,
	})
	require.NoError(t, err)
	require.Equal(t, int64(7), task.ID)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditExportRepositoryRestoresFilterSnapshot(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	now := time.Now().UTC()
	rows := sqlmock.NewRows([]string{
		"id", "owner_id", "status", "attempt", "filter_json", "max_file_id", "next_file_id", "target_bytes", "total_files",
		"processed_files", "total_bytes", "processed_bytes", "chunk_count", "error_message", "created_at",
		"updated_at", "started_at", "finished_at",
	}).AddRow(int64(7), "node-1", "running", int64(0), []byte(`{"requested_model":"gpt-4o","user_id":9}`), int64(44), int64(2), int64(1024), int64(5), int64(2), int64(900), int64(300), 1, "", now, now, now, nil)
	mock.ExpectQuery("SELECT id,owner_id,status,attempt,filter_json").WithArgs(int64(7)).WillReturnRows(rows)

	repo := NewRequestAuditFileRepository(db)
	store := repo.(requestaudit.ExportStore)
	task, err := store.GetExport(context.Background(), 7)
	require.NoError(t, err)
	require.Equal(t, "gpt-4o", task.Filter.RequestedModel)
	require.Equal(t, int64(9), task.Filter.UserID)
	require.Equal(t, requestaudit.ExportStatusRunning, task.Status)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditExportRepositoryPersistsChunksAndInterruptsRunningTasks(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	now := time.Now().UTC()
	mock.ExpectExec("INSERT INTO request_audit_export_chunks").
		WithArgs(int64(7), 1, "ready", "exports/7/part-000001.tar.gz", int64(99), int64(2), "abc", now).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("UPDATE request_audit_exports SET status='interrupted'").
		WillReturnResult(sqlmock.NewResult(0, 1))

	repo := NewRequestAuditFileRepository(db)
	store := repo.(requestaudit.ExportStore)
	require.NoError(t, store.CreateExportChunk(context.Background(), requestaudit.ExportChunk{
		ExportID: 7, ChunkNo: 1, Status: "ready", FilePath: "exports/7/part-000001.tar.gz",
		FileSize: 99, FileCount: 2, SHA256: "abc", CreatedAt: now,
	}))
	require.NoError(t, store.MarkRunningExportsInterrupted(context.Background()))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditExportRepositoryCASFencesStatusAndAttempt(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	now := time.Now().UTC()
	mock.ExpectExec("UPDATE request_audit_exports SET status=\\$2, attempt=\\$3.*WHERE id=\\$1 AND status=\\$14 AND attempt=\\$15").
		WithArgs(int64(7), requestaudit.ExportStatusRunning, int64(1), int64(2), int64(3), int64(4), int64(5), int64(6), 1, "", now, nil, nil, requestaudit.ExportStatusQueued, int64(0)).
		WillReturnResult(sqlmock.NewResult(0, 1))

	repo := NewRequestAuditFileRepository(db)
	store := repo.(interface {
		UpdateExportIfState(context.Context, requestaudit.ExportTask, requestaudit.ExportStatus, int64) (bool, error)
	})
	updated, err := store.UpdateExportIfState(context.Background(), requestaudit.ExportTask{
		ID: 7, Status: requestaudit.ExportStatusRunning, Attempt: 1, NextFileID: 2,
		ProcessedFiles: 3, TotalFiles: 4, ProcessedBytes: 5, TotalBytes: 6,
		ChunkCount: 1, UpdatedAt: now,
	}, requestaudit.ExportStatusQueued, 0)
	require.NoError(t, err)
	require.True(t, updated)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditExportRepositoryOwnerRecoveryQueriesAreScoped(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	mock.ExpectExec("UPDATE request_audit_exports SET status='interrupted'.*WHERE status='running' AND owner_id=\\$1").
		WithArgs("node-a").WillReturnResult(sqlmock.NewResult(0, 1))
	now := time.Now().UTC()
	rows := sqlmock.NewRows([]string{
		"id", "owner_id", "status", "attempt", "filter_json", "max_file_id", "next_file_id", "target_bytes", "total_files",
		"processed_files", "total_bytes", "processed_bytes", "chunk_count", "error_message", "created_at", "updated_at", "started_at", "finished_at",
	}).AddRow(int64(8), "node-a", "queued", int64(2), []byte(`{"requested_model":"gpt-4o"}`), int64(9), int64(0), int64(1024), int64(1), int64(0), int64(0), int64(0), 0, "", now, now, nil, nil)
	mock.ExpectQuery("SELECT id,owner_id,status,attempt,filter_json.*WHERE owner_id=\\$1 AND status='queued'").
		WithArgs("node-a").WillReturnRows(rows)

	repo := NewRequestAuditFileRepository(db)
	ownerStore := repo.(interface {
		MarkRunningExportsInterruptedForOwner(context.Context, string) error
		ListQueuedExports(context.Context, string) ([]requestaudit.ExportTask, error)
	})
	require.NoError(t, ownerStore.MarkRunningExportsInterruptedForOwner(context.Background(), "node-a"))
	jobs, err := ownerStore.ListQueuedExports(context.Background(), "node-a")
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.Equal(t, int64(2), jobs[0].Attempt)
	require.NoError(t, mock.ExpectationsWereMet())
}
