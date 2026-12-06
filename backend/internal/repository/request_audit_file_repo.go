package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
)

var requestAuditFileColumns = []string{
	"id", "request_id", "session_id", "session_source", "user_id", "api_key_id", "group_id", "account_id",
	"protocol", "endpoint", "requested_model", "upstream_model", "is_stream", "status_code",
	"complete", "completion_reason", "schema_version", "file_path", "storage_node_id", "storage_volume_id", "file_size", "sha256",
	"created_at", "node_id", "node_name", "node_ip",
}

var requestAuditFileColumnList = strings.Join(requestAuditFileColumns, ", ")

const requestAuditFileUpsertSQL = `INSERT INTO request_audit_files (
	request_id, session_id, session_source, user_id, api_key_id, group_id, account_id, protocol, endpoint,
	requested_model, upstream_model, is_stream, status_code, complete, completion_reason,
	schema_version, file_path, storage_node_id, storage_volume_id, file_size, sha256, created_at, node_id, node_name, node_ip)
	VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25)
	ON CONFLICT (storage_node_id, storage_volume_id, file_path) DO UPDATE SET
	request_id=EXCLUDED.request_id, session_id=EXCLUDED.session_id, session_source=EXCLUDED.session_source, user_id=EXCLUDED.user_id,
	api_key_id=EXCLUDED.api_key_id, group_id=EXCLUDED.group_id, account_id=EXCLUDED.account_id,
	protocol=EXCLUDED.protocol, endpoint=EXCLUDED.endpoint, requested_model=EXCLUDED.requested_model,
	upstream_model=EXCLUDED.upstream_model, is_stream=EXCLUDED.is_stream, status_code=EXCLUDED.status_code,
	complete=EXCLUDED.complete, completion_reason=EXCLUDED.completion_reason,
	schema_version=EXCLUDED.schema_version, file_size=EXCLUDED.file_size, sha256=EXCLUDED.sha256,
	created_at=EXCLUDED.created_at, node_id=EXCLUDED.node_id, node_name=EXCLUDED.node_name,
	node_ip=EXCLUDED.node_ip RETURNING id`

const (
	requestAuditFileValueCount = 25
	postgresParameterLimit     = 65535
)

const requestAuditFileBatchInsertPrefix = `INSERT INTO request_audit_files (
	request_id, session_id, session_source, user_id, api_key_id, group_id, account_id, protocol, endpoint,
	requested_model, upstream_model, is_stream, status_code, complete, completion_reason,
	schema_version, file_path, storage_node_id, storage_volume_id, file_size, sha256, created_at, node_id, node_name, node_ip) VALUES `

const requestAuditFileConflictUpdateSQL = ` ON CONFLICT (storage_node_id, storage_volume_id, file_path) DO UPDATE SET
	request_id=EXCLUDED.request_id, session_id=EXCLUDED.session_id, session_source=EXCLUDED.session_source, user_id=EXCLUDED.user_id,
	api_key_id=EXCLUDED.api_key_id, group_id=EXCLUDED.group_id, account_id=EXCLUDED.account_id,
	protocol=EXCLUDED.protocol, endpoint=EXCLUDED.endpoint, requested_model=EXCLUDED.requested_model,
	upstream_model=EXCLUDED.upstream_model, is_stream=EXCLUDED.is_stream, status_code=EXCLUDED.status_code,
	complete=EXCLUDED.complete, completion_reason=EXCLUDED.completion_reason,
	schema_version=EXCLUDED.schema_version, file_size=EXCLUDED.file_size, sha256=EXCLUDED.sha256,
	created_at=EXCLUDED.created_at, node_id=EXCLUDED.node_id, node_name=EXCLUDED.node_name,
	node_ip=EXCLUDED.node_ip`

type requestAuditFileRepository struct{ db *sql.DB }

func NewRequestAuditFileRepository(db *sql.DB) requestaudit.Repository {
	return &requestAuditFileRepository{db: db}
}

func NewRequestAuditModelCatalogRepository(db *sql.DB) requestaudit.ModelCatalogRepository {
	return &requestAuditFileRepository{db: db}
}

func (r *requestAuditFileRepository) Upsert(ctx context.Context, item requestaudit.FileIndex) (int64, error) {
	if r == nil || r.db == nil {
		return 0, errors.New("request audit file repository is unavailable")
	}
	if err := requestaudit.ValidateRelativeFilePath(item.FilePath); err != nil {
		return 0, err
	}
	var id int64
	err := r.db.QueryRowContext(ctx, requestAuditFileUpsertSQL,
		item.RequestID, item.SessionID, item.SessionSource, item.UserID, item.APIKeyID, item.GroupID, item.AccountID,
		item.Protocol, item.Endpoint, item.RequestedModel, item.UpstreamModel, item.IsStream,
		item.StatusCode, item.Complete, item.CompletionReason, item.SchemaVersion, item.FilePath,
		item.StorageNodeID, item.StorageVolumeID, item.FileSize, item.SHA256, item.CreatedAt, item.NodeID, item.NodeName, item.NodeIP,
	).Scan(&id)
	return id, err
}

func (r *requestAuditFileRepository) UpsertBatch(ctx context.Context, items []requestaudit.FileIndex) error {
	if r == nil || r.db == nil {
		return errors.New("request audit file repository is unavailable")
	}
	if len(items) == 0 {
		return nil
	}
	for _, item := range items {
		if err := requestaudit.ValidateRelativeFilePath(item.FilePath); err != nil {
			return err
		}
	}
	items = deduplicateRequestAuditFiles(items)
	maxBatchSize := postgresParameterLimit / requestAuditFileValueCount
	if len(items) <= maxBatchSize {
		query, args := requestAuditFileBatchUpsert(items)
		_, err := r.db.ExecContext(ctx, query, args...)
		return err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	for start := 0; start < len(items); start += maxBatchSize {
		end := min(start+maxBatchSize, len(items))
		query, args := requestAuditFileBatchUpsert(items[start:end])
		if _, err := tx.ExecContext(ctx, query, args...); err != nil {
			return errors.Join(err, tx.Rollback())
		}
	}
	return tx.Commit()
}

func deduplicateRequestAuditFiles(items []requestaudit.FileIndex) []requestaudit.FileIndex {
	type storagePath struct {
		storageNodeID string
		storageVolumeID string
		filePath      string
	}
	seen := make(map[storagePath]struct{}, len(items))
	result := make([]requestaudit.FileIndex, 0, len(items))
	for index := len(items) - 1; index >= 0; index-- {
		key := storagePath{storageNodeID: items[index].StorageNodeID, storageVolumeID: items[index].StorageVolumeID, filePath: items[index].FilePath}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		result = append(result, items[index])
	}
	for left, right := 0, len(result)-1; left < right; left, right = left+1, right-1 {
		result[left], result[right] = result[right], result[left]
	}
	return result
}

func requestAuditFileBatchUpsert(items []requestaudit.FileIndex) (string, []any) {
	values := make([]string, len(items))
	args := make([]any, 0, len(items)*requestAuditFileValueCount)
	for index, item := range items {
		placeholders := make([]string, requestAuditFileValueCount)
		for valueIndex := range placeholders {
			placeholders[valueIndex] = fmt.Sprintf("$%d", len(args)+valueIndex+1)
		}
		values[index] = "(" + strings.Join(placeholders, ",") + ")"
		args = append(args,
			item.RequestID, item.SessionID, item.SessionSource, item.UserID, item.APIKeyID, item.GroupID, item.AccountID,
			item.Protocol, item.Endpoint, item.RequestedModel, item.UpstreamModel, item.IsStream,
			item.StatusCode, item.Complete, item.CompletionReason, item.SchemaVersion, item.FilePath,
			item.StorageNodeID, item.StorageVolumeID, item.FileSize, item.SHA256, item.CreatedAt, item.NodeID, item.NodeName, item.NodeIP,
		)
	}
	return requestAuditFileBatchInsertPrefix + strings.Join(values, ",") + requestAuditFileConflictUpdateSQL, args
}

func (r *requestAuditFileRepository) List(ctx context.Context, filter requestaudit.FileFilter) (requestaudit.FilePage, error) {
	if err := r.available(); err != nil {
		return requestaudit.FilePage{}, err
	}
	where, args := requestAuditWhere(filter, 1)
	limit := filter.Limit
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	queryArgs := append(append([]any(nil), args...), limit, max(filter.Offset, 0))
	query := "SELECT " + requestAuditFileColumnList + " FROM request_audit_files" + where +
		fmt.Sprintf(" ORDER BY created_at DESC, id DESC LIMIT $%d OFFSET $%d", len(args)+1, len(args)+2)
	rows, err := r.db.QueryContext(ctx, query, queryArgs...)
	if err != nil {
		return requestaudit.FilePage{}, err
	}
	items, err := scanRequestAuditFiles(rows)
	if err != nil {
		return requestaudit.FilePage{}, err
	}
	var total int64
	if err := r.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM request_audit_files"+where, args...).Scan(&total); err != nil {
		return requestaudit.FilePage{}, err
	}
	return requestaudit.FilePage{Items: items, Total: total}, nil
}

func (r *requestAuditFileRepository) GetByID(ctx context.Context, id int64) (requestaudit.FileIndex, error) {
	if err := r.available(); err != nil {
		return requestaudit.FileIndex{}, err
	}
	if id <= 0 {
		return requestaudit.FileIndex{}, sql.ErrNoRows
	}
	rows, err := r.db.QueryContext(ctx, "SELECT "+requestAuditFileColumnList+" FROM request_audit_files WHERE id = $1", id)
	if err != nil {
		return requestaudit.FileIndex{}, err
	}
	items, err := scanRequestAuditFiles(rows)
	if err != nil {
		return requestaudit.FileIndex{}, err
	}
	if len(items) == 0 {
		return requestaudit.FileIndex{}, sql.ErrNoRows
	}
	return items[0], nil
}

func (r *requestAuditFileRepository) ListDistinctRequestedModels(ctx context.Context) ([]string, error) {
	if err := r.available(); err != nil {
		return nil, err
	}
	rows, err := r.db.QueryContext(ctx, "SELECT DISTINCT requested_model FROM request_audit_files WHERE requested_model <> '' ORDER BY requested_model")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	models := make([]string, 0)
	for rows.Next() {
		var model string
		if err := rows.Scan(&model); err != nil {
			return nil, err
		}
		models = append(models, model)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return models, nil
}

func (r *requestAuditFileRepository) GetByPath(ctx context.Context, path string) (requestaudit.FileIndex, error) {
	if err := r.available(); err != nil {
		return requestaudit.FileIndex{}, err
	}
	if err := requestaudit.ValidateRelativeFilePath(path); err != nil {
		return requestaudit.FileIndex{}, err
	}
	rows, err := r.db.QueryContext(ctx, "SELECT "+requestAuditFileColumnList+" FROM request_audit_files WHERE file_path = $1 ORDER BY id DESC LIMIT 1", path)
	if err != nil {
		return requestaudit.FileIndex{}, err
	}
	items, err := scanRequestAuditFiles(rows)
	if err != nil {
		return requestaudit.FileIndex{}, err
	}
	if len(items) == 0 {
		return requestaudit.FileIndex{}, sql.ErrNoRows
	}
	return items[0], nil
}

func (r *requestAuditFileRepository) GetByStorageNodeAndPath(ctx context.Context, storageNodeID, path string) (requestaudit.FileIndex, error) {
	if err := r.available(); err != nil {
		return requestaudit.FileIndex{}, err
	}
	if err := requestaudit.ValidateRelativeFilePath(path); err != nil {
		return requestaudit.FileIndex{}, err
	}
	rows, err := r.db.QueryContext(ctx, "SELECT "+requestAuditFileColumnList+" FROM request_audit_files WHERE storage_node_id = $1 AND file_path = $2", storageNodeID, path)
	if err != nil {
		return requestaudit.FileIndex{}, err
	}
	items, err := scanRequestAuditFiles(rows)
	if err != nil {
		return requestaudit.FileIndex{}, err
	}
	if len(items) == 0 {
		return requestaudit.FileIndex{}, sql.ErrNoRows
	}
	return items[0], nil
}

func (r *requestAuditFileRepository) GetByStorageNodeVolumeAndPath(ctx context.Context, storageNodeID, storageVolumeID, path string) (requestaudit.FileIndex, error) {
	if err := r.available(); err != nil {
		return requestaudit.FileIndex{}, err
	}
	if err := requestaudit.ValidateRelativeFilePath(path); err != nil {
		return requestaudit.FileIndex{}, err
	}
	rows, err := r.db.QueryContext(ctx, "SELECT "+requestAuditFileColumnList+" FROM request_audit_files WHERE storage_node_id = $1 AND storage_volume_id = $2 AND file_path = $3", storageNodeID, storageVolumeID, path)
	if err != nil {
		return requestaudit.FileIndex{}, err
	}
	items, err := scanRequestAuditFiles(rows)
	if err != nil {
		return requestaudit.FileIndex{}, err
	}
	if len(items) == 0 {
		return requestaudit.FileIndex{}, sql.ErrNoRows
	}
	return items[0], nil
}

func (r *requestAuditFileRepository) Summary(ctx context.Context, filter requestaudit.FileFilter) (requestaudit.FileSummary, error) {
	if err := r.available(); err != nil {
		return requestaudit.FileSummary{}, err
	}
	where, args := requestAuditWhere(filter, 1)
	var summary requestaudit.FileSummary
	err := r.db.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(SUM(file_size),0) FROM request_audit_files"+where, args...).Scan(&summary.Count, &summary.Bytes)
	return summary, err
}

func (r *requestAuditFileRepository) Tree(ctx context.Context, filter requestaudit.FileFilter) ([]requestaudit.TreeEntry, error) {
	if err := r.available(); err != nil {
		return nil, err
	}
	where, args := requestAuditWhere(filter, 1)
	rows, err := r.db.QueryContext(ctx, "SELECT protocol, requested_model, TO_CHAR(created_at AT TIME ZONE 'UTC','YYYY-MM-DD'), COUNT(*), COALESCE(SUM(file_size),0) FROM request_audit_files"+where+" GROUP BY 1,2,3 ORDER BY 1,2,3 DESC", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]requestaudit.TreeEntry, 0)
	for rows.Next() {
		var item requestaudit.TreeEntry
		if err := rows.Scan(&item.Protocol, &item.Model, &item.Date, &item.Count, &item.Bytes); err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

func (r *requestAuditFileRepository) Nodes(ctx context.Context, filter requestaudit.FileFilter) ([]requestaudit.NodeSummary, error) {
	if err := r.available(); err != nil {
		return nil, err
	}
	where, args := requestAuditWhere(filter, 1)
	rows, err := r.db.QueryContext(ctx, "SELECT node_id, node_name, node_ip, COUNT(*), COALESCE(SUM(file_size),0) FROM request_audit_files"+where+" GROUP BY node_id,node_name,node_ip ORDER BY node_id", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]requestaudit.NodeSummary, 0)
	for rows.Next() {
		var item requestaudit.NodeSummary
		if err := rows.Scan(&item.NodeID, &item.NodeName, &item.NodeIP, &item.Count, &item.Bytes); err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

func (r *requestAuditFileRepository) ListAfterID(ctx context.Context, filter requestaudit.FileFilter, afterID, maxID int64, limit int) ([]requestaudit.FileIndex, error) {
	if err := r.available(); err != nil {
		return nil, err
	}
	where, args := requestAuditWhere(filter, 1)
	prefix := " WHERE "
	if where != "" {
		prefix = where + " AND "
	}
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	args = append(args, afterID, maxID, limit)
	query := "SELECT " + requestAuditFileColumnList + " FROM request_audit_files" + prefix +
		fmt.Sprintf("id > $%d AND id <= $%d ORDER BY id ASC LIMIT $%d", len(args)-2, len(args)-1, len(args))
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return scanRequestAuditFiles(rows)
}

func (r *requestAuditFileRepository) DeleteByIDs(ctx context.Context, ids []int64) error {
	if err := r.available(); err != nil {
		return err
	}
	if len(ids) == 0 {
		return nil
	}
	placeholders := make([]string, len(ids))
	args := make([]any, len(ids))
	for i, id := range ids {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
		args[i] = id
	}
	_, err := r.db.ExecContext(ctx, "DELETE FROM request_audit_files WHERE id IN ("+strings.Join(placeholders, ",")+")", args...)
	return err
}

func (r *requestAuditFileRepository) ActiveUploadFileIDs(ctx context.Context, ids []int64) (map[int64]bool, error) {
	if err := r.available(); err != nil {
		return nil, err
	}
	result := make(map[int64]bool)
	if len(ids) == 0 {
		return result, nil
	}
	placeholders := make([]string, len(ids))
	args := make([]any, len(ids))
	for i, id := range ids {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
		args[i] = id
	}
	query := "SELECT audit_file_id FROM request_audit_upload_items WHERE audit_file_id IS NOT NULL AND audit_file_id IN (" + strings.Join(placeholders, ",") + ") AND (status <> 'uploaded' OR cleanup_status <> 'completed')"
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		result[id] = true
	}
	return result, rows.Err()
}

func (r *requestAuditFileRepository) MaxID(ctx context.Context) (int64, error) {
	if err := r.available(); err != nil {
		return 0, err
	}
	var maxID int64
	err := r.db.QueryRowContext(ctx, "SELECT COALESCE(MAX(id),0) FROM request_audit_files").Scan(&maxID)
	return maxID, err
}

func (r *requestAuditFileRepository) Snapshot(ctx context.Context, filter requestaudit.FileFilter) (int64, int64, error) {
	if err := r.available(); err != nil {
		return 0, 0, err
	}
	where, args := requestAuditWhere(filter, 1)
	var total, maxID int64
	err := r.db.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(MAX(id),0) FROM request_audit_files"+where, args...).Scan(&total, &maxID)
	return total, maxID, err
}

func (r *requestAuditFileRepository) CreateExport(ctx context.Context, task requestaudit.ExportTask) (requestaudit.ExportTask, error) {
	if err := r.available(); err != nil {
		return requestaudit.ExportTask{}, err
	}
	return requestaudit.NewSQLExportStore(r.db).CreateExport(ctx, task)
}

func (r *requestAuditFileRepository) GetExport(ctx context.Context, id int64) (requestaudit.ExportTask, error) {
	if err := r.available(); err != nil {
		return requestaudit.ExportTask{}, err
	}
	return requestaudit.NewSQLExportStore(r.db).GetExport(ctx, id)
}

func (r *requestAuditFileRepository) UpdateExport(ctx context.Context, task requestaudit.ExportTask) error {
	if err := r.available(); err != nil {
		return err
	}
	return requestaudit.NewSQLExportStore(r.db).UpdateExport(ctx, task)
}

func (r *requestAuditFileRepository) UpdateExportIfStatus(ctx context.Context, task requestaudit.ExportTask, expected requestaudit.ExportStatus) (bool, error) {
	return r.UpdateExportIfState(ctx, task, expected, task.Attempt)
}

func (r *requestAuditFileRepository) UpdateExportIfState(ctx context.Context, task requestaudit.ExportTask, expected requestaudit.ExportStatus, expectedAttempt int64) (bool, error) {
	if err := r.available(); err != nil {
		return false, err
	}
	store := requestaudit.NewSQLExportStore(r.db)
	cas, ok := store.(interface {
		UpdateExportIfState(context.Context, requestaudit.ExportTask, requestaudit.ExportStatus, int64) (bool, error)
	})
	if !ok {
		return false, errors.New("request audit export store does not support state transitions")
	}
	return cas.UpdateExportIfState(ctx, task, expected, expectedAttempt)
}

func (r *requestAuditFileRepository) CreateExportChunk(ctx context.Context, chunk requestaudit.ExportChunk) error {
	if err := r.available(); err != nil {
		return err
	}
	return requestaudit.NewSQLExportStore(r.db).CreateExportChunk(ctx, chunk)
}

func (r *requestAuditFileRepository) ListExportChunks(ctx context.Context, id int64) ([]requestaudit.ExportChunk, error) {
	if err := r.available(); err != nil {
		return nil, err
	}
	return requestaudit.NewSQLExportStore(r.db).ListExportChunks(ctx, id)
}

func (r *requestAuditFileRepository) GetExportChunk(ctx context.Context, id int64, chunkNo int) (requestaudit.ExportChunk, error) {
	if err := r.available(); err != nil {
		return requestaudit.ExportChunk{}, err
	}
	return requestaudit.NewSQLExportStore(r.db).GetExportChunk(ctx, id, chunkNo)
}

func (r *requestAuditFileRepository) DeleteExportChunks(ctx context.Context, id int64) error {
	if err := r.available(); err != nil {
		return err
	}
	return requestaudit.NewSQLExportStore(r.db).DeleteExportChunks(ctx, id)
}

func (r *requestAuditFileRepository) MarkRunningExportsInterrupted(ctx context.Context) error {
	if err := r.available(); err != nil {
		return err
	}
	return requestaudit.NewSQLExportStore(r.db).MarkRunningExportsInterrupted(ctx)
}

func (r *requestAuditFileRepository) MarkRunningExportsInterruptedForOwner(ctx context.Context, owner string) error {
	if err := r.available(); err != nil {
		return err
	}
	store := requestaudit.NewSQLExportStore(r.db)
	return store.(interface {
		MarkRunningExportsInterruptedForOwner(context.Context, string) error
	}).MarkRunningExportsInterruptedForOwner(ctx, owner)
}

func (r *requestAuditFileRepository) ListQueuedExports(ctx context.Context, owner string) ([]requestaudit.ExportTask, error) {
	if err := r.available(); err != nil {
		return nil, err
	}
	store := requestaudit.NewSQLExportStore(r.db)
	return store.(interface {
		ListQueuedExports(context.Context, string) ([]requestaudit.ExportTask, error)
	}).ListQueuedExports(ctx, owner)
}

func (r *requestAuditFileRepository) available() error {
	if r == nil || r.db == nil {
		return errors.New("request audit file repository is unavailable")
	}
	return nil
}

func requestAuditWhere(filter requestaudit.FileFilter, first int) (string, []any) {
	clauses := make([]string, 0, 10)
	args := make([]any, 0, 10)
	add := func(column string, value any) {
		args = append(args, value)
		clauses = append(clauses, fmt.Sprintf("%s = $%d", column, first+len(args)-1))
	}
	if filter.Protocol != "" {
		add("protocol", filter.Protocol)
	}
	if filter.RequestedModel != "" {
		add("requested_model", filter.RequestedModel)
	}
	if filter.UserID != 0 {
		add("user_id", filter.UserID)
	}
	if filter.APIKeyID != 0 {
		add("api_key_id", filter.APIKeyID)
	}
	if filter.GroupID != 0 {
		add("group_id", filter.GroupID)
	}
	if filter.RequestID != "" {
		add("request_id", filter.RequestID)
	}
	if filter.SessionID != "" {
		add("session_id", filter.SessionID)
	}
	if filter.NodeID != "" {
		add("node_id", filter.NodeID)
	}
	if filter.CreatedFrom != nil {
		args = append(args, *filter.CreatedFrom)
		clauses = append(clauses, fmt.Sprintf("created_at >= $%d", first+len(args)-1))
	}
	if filter.CreatedTo != nil {
		args = append(args, *filter.CreatedTo)
		clauses = append(clauses, fmt.Sprintf("created_at <= $%d", first+len(args)-1))
	}
	if len(clauses) == 0 {
		return "", args
	}
	return " WHERE " + strings.Join(clauses, " AND "), args
}

func scanRequestAuditFiles(rows *sql.Rows) ([]requestaudit.FileIndex, error) {
	defer rows.Close()
	items := make([]requestaudit.FileIndex, 0)
	for rows.Next() {
		var item requestaudit.FileIndex
		var groupID, accountID sql.NullInt64
		if err := rows.Scan(&item.ID, &item.RequestID, &item.SessionID, &item.SessionSource, &item.UserID, &item.APIKeyID,
			&groupID, &accountID, &item.Protocol, &item.Endpoint, &item.RequestedModel, &item.UpstreamModel,
			&item.IsStream, &item.StatusCode, &item.Complete, &item.CompletionReason, &item.SchemaVersion,
			&item.FilePath, &item.StorageNodeID, &item.StorageVolumeID, &item.FileSize, &item.SHA256, &item.CreatedAt, &item.NodeID, &item.NodeName, &item.NodeIP); err != nil {
			return nil, err
		}
		if groupID.Valid {
			value := groupID.Int64
			item.GroupID = &value
		}
		if accountID.Valid {
			value := accountID.Int64
			item.AccountID = &value
		}
		if err := requestaudit.ValidateRelativeFilePath(item.FilePath); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}
