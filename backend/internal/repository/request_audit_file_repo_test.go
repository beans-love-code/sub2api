package repository

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/stretchr/testify/require"
)

func TestRequestAuditFileRepositoryUpsertsByRelativePath(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	createdAt := time.Date(2026, 8, 16, 12, 0, 0, 0, time.UTC)
	mock.ExpectQuery(`(?s)INSERT INTO request_audit_files .*ON CONFLICT \(file_path\) DO UPDATE SET`).
		WithArgs(
			"req", "session-1", "header:x-session-id",
			sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(),
			sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(),
			sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(),
			"openai/gpt/2026-08-14/req.json", "storage-node-a", sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), createdAt,
			sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(),
		).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(9)))

	repo := NewRequestAuditFileRepository(db)
	id, err := repo.Upsert(context.Background(), requestaudit.FileIndex{
		RequestID: "req", SessionID: "session-1", SessionSource: "header:x-session-id",
		FilePath: "openai/gpt/2026-08-14/req.json", StorageNodeID: "storage-node-a", CreatedAt: createdAt,
	})
	require.NoError(t, err)
	require.Equal(t, int64(9), id)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditFileRepositoryUpsertsBatchWithOneStatement(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	mock.ExpectExec(`(?s)INSERT INTO request_audit_files .*VALUES \(\$1,.*\$25\),\(\$26,.*\$50\).*ON CONFLICT \(file_path\) DO UPDATE SET`).
		WillReturnResult(sqlmock.NewResult(0, 2))
	repo := NewRequestAuditFileRepository(db)
	batcher, ok := repo.(interface {
		UpsertBatch(context.Context, []requestaudit.FileIndex) error
	})
	require.True(t, ok)

	err = batcher.UpsertBatch(context.Background(), []requestaudit.FileIndex{
		{RequestID: "batch-one", FilePath: "openai/gpt/2026-08-14/batch-one.json"},
		{RequestID: "batch-two", FilePath: "openai/gpt/2026-08-14/batch-two.json"},
	})

	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditFileRepositoryUpsertBatchAcceptsEmptyBatch(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	repo := NewRequestAuditFileRepository(db)
	batcher, ok := repo.(interface {
		UpsertBatch(context.Context, []requestaudit.FileIndex) error
	})
	require.True(t, ok)

	require.NoError(t, batcher.UpsertBatch(context.Background(), nil))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditFileRepositoryUpsertBatchRejectsAnyUnsafePath(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	repo := NewRequestAuditFileRepository(db)
	batcher, ok := repo.(interface {
		UpsertBatch(context.Context, []requestaudit.FileIndex) error
	})
	require.True(t, ok)

	err = batcher.UpsertBatch(context.Background(), []requestaudit.FileIndex{
		{FilePath: "openai/gpt/safe.json"},
		{FilePath: "../unsafe.json"},
	})

	require.ErrorIs(t, err, requestaudit.ErrUnsafeFilePath)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDeduplicateRequestAuditFilesKeepsLastPathValue(t *testing.T) {
	items := deduplicateRequestAuditFiles([]requestaudit.FileIndex{
		{RequestID: "first", StorageNodeID: "node-a", FilePath: "openai/gpt/duplicate.json"},
		{RequestID: "other", StorageNodeID: "node-a", FilePath: "openai/gpt/other.json"},
		{RequestID: "same-path-other-node", StorageNodeID: "node-b", FilePath: "openai/gpt/duplicate.json"},
		{RequestID: "last", StorageNodeID: "node-a", FilePath: "openai/gpt/duplicate.json"},
	})

	require.Equal(t, []requestaudit.FileIndex{
		{RequestID: "other", StorageNodeID: "node-a", FilePath: "openai/gpt/other.json"},
		{RequestID: "last", StorageNodeID: "node-a", FilePath: "openai/gpt/duplicate.json"},
	}, items)
}

func TestRequestAuditFileRepositoryReadsLegacyStorageFromNodeID(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	rows := sqlmock.NewRows(requestAuditFileColumns).
		AddRow(int64(3), "req", "session", "header:x-session-id", int64(1), int64(2), nil, nil,
			"openai", "/v1/responses", "gpt", "gpt", true, 200, true, "success", 2,
			"openai/gpt/2026-08-14/req.json", "", "", int64(100), "abc", time.Now(), "legacy-node", "name", "127.0.0.1")
	mock.ExpectQuery(regexp.QuoteMeta("SELECT " + requestAuditFileColumnList + " FROM request_audit_files WHERE id = $1")).
		WithArgs(int64(3)).WillReturnRows(rows)

	repo := NewRequestAuditFileRepository(db)
	item, err := repo.GetByID(context.Background(), 3)

	require.NoError(t, err)
	require.Equal(t, "legacy-node", item.StorageNodeID)
	require.Equal(t, "default", item.StorageVolumeID)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditFileRepositoryGetsByStorageNodeAndPath(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	createdAt := time.Date(2026, 8, 16, 12, 0, 0, 0, time.UTC)
	rows := sqlmock.NewRows(requestAuditFileColumns).
		AddRow(int64(3), "req", "session", "header:x-session-id", int64(1), int64(2), nil, nil,
			"openai", "/v1/responses", "gpt", "gpt", true, 200, true, "success", 2,
			"openai/gpt/2026-08-14/req.json", "storage-node-a", "default", int64(100), "abc", createdAt, "node", "name", "127.0.0.1")
	mock.ExpectQuery(regexp.QuoteMeta("SELECT "+requestAuditFileColumnList+" FROM request_audit_files WHERE storage_node_id = $1 AND file_path = $2")).
		WithArgs("storage-node-a", "openai/gpt/2026-08-14/req.json").WillReturnRows(rows)

	repo := NewRequestAuditFileRepository(db)
	lookup, ok := repo.(interface {
		GetByStorageNodeAndPath(context.Context, string, string) (requestaudit.FileIndex, error)
	})
	require.True(t, ok)
	item, err := lookup.GetByStorageNodeAndPath(context.Background(), "storage-node-a", "openai/gpt/2026-08-14/req.json")

	require.NoError(t, err)
	require.Equal(t, "storage-node-a", item.StorageNodeID)
	require.Equal(t, "default", item.StorageVolumeID)
	require.Equal(t, "openai/gpt/2026-08-14/req.json", item.FilePath)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditFileRepositoryGetsByStorageNodeVolumeAndPath(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	createdAt := time.Date(2026, 8, 16, 12, 0, 0, 0, time.UTC)
	rows := sqlmock.NewRows(requestAuditFileColumns).
		AddRow(int64(3), "req", "session", "header:x-session-id", int64(1), int64(2), nil, nil,
			"openai", "/v1/responses", "gpt", "gpt", true, 200, true, "success", 2,
			"openai/gpt/2026-08-14/req.json", "storage-node-a", "disk-two", int64(100), "abc", createdAt, "node", "name", "127.0.0.1")
	query := regexp.QuoteMeta("SELECT " + requestAuditFileColumnList + " FROM request_audit_files WHERE storage_node_id = $1 AND storage_volume_id = $2 AND file_path = $3")
	mock.ExpectQuery(query).WithArgs("storage-node-a", "disk-two", "openai/gpt/2026-08-14/req.json").WillReturnRows(rows)

	repo := NewRequestAuditFileRepository(db)
	lookup, ok := repo.(interface {
		GetByStorageNodeVolumeAndPath(context.Context, string, string, string) (requestaudit.FileIndex, error)
	})
	require.True(t, ok)
	item, err := lookup.GetByStorageNodeVolumeAndPath(context.Background(), "storage-node-a", "disk-two", "openai/gpt/2026-08-14/req.json")

	require.NoError(t, err)
	require.Equal(t, "storage-node-a", item.StorageNodeID)
	require.Equal(t, "disk-two", item.StorageVolumeID)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditFileRepositoryRollsBackChunkedBatchFailure(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	mock.ExpectBegin()
	mock.ExpectExec("INSERT INTO request_audit_files").WillReturnResult(sqlmock.NewResult(0, 2849))
	databaseErr := errors.New("second request audit batch chunk failed")
	mock.ExpectExec("INSERT INTO request_audit_files").WillReturnError(databaseErr)
	mock.ExpectRollback()
	items := make([]requestaudit.FileIndex, 2850)
	for index := range items {
		items[index].FilePath = fmt.Sprintf("openai/gpt/chunk-%04d.json", index)
	}
	repo := NewRequestAuditFileRepository(db)
	batcher := repo.(interface {
		UpsertBatch(context.Context, []requestaudit.FileIndex) error
	})

	err = batcher.UpsertBatch(context.Background(), items)

	require.ErrorIs(t, err, databaseErr)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditFileRepositoryListsWithoutJoiningRootPath(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	rows := sqlmock.NewRows(requestAuditFileColumns).
		AddRow(int64(3), "req", "session", "header:x-session-id", int64(1), int64(2), nil, nil, "openai", "/v1/responses", "gpt", "gpt", true, 200, true, "success", 2, "openai/gpt/2026-08-14/req.json", "storage-node-a", "default", int64(100), "abc", time.Now(), "node", "name", "127.0.0.1")
	mock.ExpectQuery(regexp.QuoteMeta("SELECT " + requestAuditFileColumnList + " FROM request_audit_files")).
		WillReturnRows(rows)
	mock.ExpectQuery("SELECT COUNT\\(\\*\\) FROM request_audit_files").
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(int64(1)))

	repo := NewRequestAuditFileRepository(db)
	page, err := repo.List(context.Background(), requestaudit.FileFilter{Limit: 20})
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	require.Equal(t, "openai/gpt/2026-08-14/req.json", page.Items[0].FilePath)
	require.Equal(t, "header:x-session-id", page.Items[0].SessionSource)
	require.False(t, filepathIsAbs(page.Items[0].FilePath))
	require.Equal(t, int64(1), page.Total)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditFileRepositoryGetsByID(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	rows := sqlmock.NewRows(requestAuditFileColumns).
		AddRow(int64(3), "req", "session", "body:session_id", int64(1), int64(2), nil, nil, "openai", "/v1/responses", "gpt", "gpt", true, 200, true, "success", 2, "openai/gpt/2026-08-14/req.json", "storage-node-a", "default", int64(100), "abc", time.Now(), "node", "name", "127.0.0.1")
	mock.ExpectQuery("FROM request_audit_files WHERE id = \\$1").WithArgs(int64(3)).WillReturnRows(rows)

	repo := NewRequestAuditFileRepository(db)
	item, err := repo.GetByID(context.Background(), 3)

	require.NoError(t, err)
	require.Equal(t, int64(3), item.ID)
	require.Equal(t, "body:session_id", item.SessionSource)
	require.Equal(t, "openai/gpt/2026-08-14/req.json", item.FilePath)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditFileRepositoryListsDistinctRequestedModels(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	query := regexp.QuoteMeta("SELECT DISTINCT requested_model FROM request_audit_files WHERE requested_model <> '' ORDER BY requested_model")
	mock.ExpectQuery(query).WillReturnRows(sqlmock.NewRows([]string{"requested_model"}).
		AddRow("claude-sonnet-4-6").
		AddRow("gpt-5.6-sol"))

	repo := NewRequestAuditModelCatalogRepository(db)
	models, err := repo.ListDistinctRequestedModels(context.Background())

	require.NoError(t, err)
	require.Equal(t, []string{"claude-sonnet-4-6", "gpt-5.6-sol"}, models)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditFileRepositoryPropagatesDistinctRowsError(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	query := regexp.QuoteMeta("SELECT DISTINCT requested_model FROM request_audit_files WHERE requested_model <> '' ORDER BY requested_model")
	rowsErr := errors.New("distinct rows failed")
	mock.ExpectQuery(query).WillReturnRows(sqlmock.NewRows([]string{"requested_model"}).
		AddRow("gpt-5.6-sol").
		AddRow("claude-sonnet-4-6").
		RowError(1, rowsErr))

	repo := NewRequestAuditModelCatalogRepository(db)
	models, err := repo.ListDistinctRequestedModels(context.Background())

	require.ErrorIs(t, err, rowsErr)
	require.Nil(t, models)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditFileRepositoryDeletesByIDs(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	mock.ExpectExec("DELETE FROM request_audit_files WHERE id IN \\(\\$1,\\$2\\)").
		WithArgs(int64(3), int64(5)).WillReturnResult(sqlmock.NewResult(0, 2))

	repo := NewRequestAuditFileRepository(db)
	err = repo.DeleteByIDs(context.Background(), []int64{3, 5})

	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditFileRepositoryFindsActiveUploadLedger(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	query := regexp.QuoteMeta("SELECT audit_file_id FROM request_audit_upload_items WHERE audit_file_id IS NOT NULL AND audit_file_id IN ($1,$2) AND (status <> 'uploaded' OR cleanup_status <> 'completed')")
	mock.ExpectQuery(query).WithArgs(int64(3), int64(5)).WillReturnRows(sqlmock.NewRows([]string{"audit_file_id"}).AddRow(int64(5)))

	repo := NewRequestAuditFileRepository(db)
	guard := repo.(interface {
		ActiveUploadFileIDs(context.Context, []int64) (map[int64]bool, error)
	})
	protected, err := guard.ActiveUploadFileIDs(context.Background(), []int64{3, 5})

	require.NoError(t, err)
	require.Equal(t, map[int64]bool{5: true}, protected)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditFileRepositoryCursorBounds(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	mock.ExpectQuery("id > .*id <=").WillReturnRows(sqlmock.NewRows(requestAuditFileColumns))
	repo := NewRequestAuditFileRepository(db)
	items, err := repo.ListAfterID(context.Background(), requestaudit.FileFilter{}, 10, 99, 50)
	require.NoError(t, err)
	require.Empty(t, items)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditFileRepositoryRejectsUnsafePaths(t *testing.T) {
	db, _, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	repo := NewRequestAuditFileRepository(db)
	for _, path := range []string{"/tmp/request.json", "../request.json", `C:\\request.json`} {
		_, err := repo.Upsert(context.Background(), requestaudit.FileIndex{FilePath: path})
		require.ErrorIs(t, err, requestaudit.ErrUnsafeFilePath)
	}
}

func filepathIsAbs(path string) bool { return len(path) > 0 && path[0] == '/' }
