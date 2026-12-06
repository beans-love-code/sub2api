package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

type UploadItemInput struct {
	AuditFileID     int64
	ModelName       string
	ModelGroupID    int64
	TargetAccountID int64
	Status          string
}

type UploadItem struct {
	ID              int64
	AuditFileID     int64
	ModelName       string
	ModelGroupID    *int64
	TargetAccountID *int64
	Status          string
	JobID           *int64
	AttemptCount    int
	LastError       string
	CreatedAt       time.Time
	UpdatedAt       time.Time
	UploadedAt      *time.Time
}

type UploadJob struct {
	ID              int64
	TargetAccountID int64
	ModelGroupID    *int64
	Status          string
	LeaseOwner      string
	LeaseExpiresAt  *time.Time
	AttemptCount    int
}

type UploadJobPartInput struct {
	JobID         int64
	PartNo        int
	PartSHA256    string
	PartSize      int64
	Status        string
	RemoteBlockID string
}

type RequestAuditUploadRepository struct{ db *sql.DB }

func NewRequestAuditUploadRepository(db *sql.DB) *RequestAuditUploadRepository {
	return &RequestAuditUploadRepository{db: db}
}

func (r *RequestAuditUploadRepository) available() error {
	if r == nil || r.db == nil {
		return errors.New("request audit upload repository is unavailable")
	}
	return nil
}

func (r *RequestAuditUploadRepository) InsertUploadItem(ctx context.Context, input UploadItemInput) (int64, bool, error) {
	if err := r.available(); err != nil {
		return 0, false, err
	}
	var id int64
	err := r.db.QueryRowContext(ctx, "INSERT INTO request_audit_upload_items (audit_file_id, model_name, model_group_id, target_account_id, status, created_at, updated_at) VALUES ($1,$2,$3,$4,$5,NOW(),NOW()) ON CONFLICT (audit_file_id) DO NOTHING RETURNING id", input.AuditFileID, input.ModelName, input.ModelGroupID, input.TargetAccountID, input.Status).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	return id, err == nil, err
}

func (r *RequestAuditUploadRepository) AllocateAndAdvance(ctx context.Context, expectedCursor int64, file requestaudit.FileIndex, route service.BaiduNetdiskUploadRoute) (service.BaiduNetdiskUploadItem, error) {
	if err := r.available(); err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}
	if expectedCursor < 0 || file.ID <= expectedCursor {
		return service.BaiduNetdiskUploadItem{}, fmt.Errorf("%w: expected=%d next=%d", service.ErrRequestAuditUploadAllocationCursorConflict, expectedCursor, file.ID)
	}

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}
	defer tx.Rollback()

	var cursor int64
	if err := tx.QueryRowContext(ctx, `SELECT cursor FROM request_audit_upload_scan_state WHERE id=1 FOR UPDATE`).Scan(&cursor); err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}
	if cursor != expectedCursor {
		return service.BaiduNetdiskUploadItem{}, fmt.Errorf("%w: expected=%d actual=%d", service.ErrRequestAuditUploadAllocationCursorConflict, expectedCursor, cursor)
	}

	routingStatus := route.RoutingStatus
	status := route.Status
	var modelGroupID, accountID any
	remoteDir := route.RemoteDir
	switch routingStatus {
	case service.BaiduRoutingRouted:
		if route.ModelGroupID <= 0 || route.AccountID <= 0 {
			return service.BaiduNetdiskUploadItem{}, errors.New("routed upload allocation requires model group and account")
		}
		modelGroupID = route.ModelGroupID
		accountID = route.AccountID
	case service.BaiduRoutingUnmatched:
		modelGroupID = nil
		accountID = nil
		remoteDir = ""
		status = service.BaiduUploadItemPending
	default:
		return service.BaiduNetdiskUploadItem{}, errors.New("upload allocation routing status is invalid")
	}
	if status == "" {
		status = service.BaiduUploadItemPending
	}

	item, err := scanBaiduUploadItem(tx.QueryRowContext(ctx, `INSERT INTO request_audit_upload_items (audit_file_id,source_audit_file_id,source_request_id,source_file_path,source_storage_node_id,source_storage_volume_id,source_file_size,source_file_sha256,source_created_at,model_name,model_group_id,target_account_id,remote_dir,status,routing_status,cleanup_status) VALUES ((SELECT id FROM request_audit_files WHERE id=$1),$1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15) ON CONFLICT (source_audit_file_id) WHERE source_audit_file_id IS NOT NULL DO UPDATE SET source_request_id=CASE WHEN request_audit_upload_items.source_request_id='' THEN EXCLUDED.source_request_id ELSE request_audit_upload_items.source_request_id END,source_file_path=CASE WHEN request_audit_upload_items.source_file_path='' THEN EXCLUDED.source_file_path ELSE request_audit_upload_items.source_file_path END,source_storage_node_id=CASE WHEN request_audit_upload_items.source_storage_node_id='' THEN EXCLUDED.source_storage_node_id ELSE request_audit_upload_items.source_storage_node_id END,source_storage_volume_id=CASE WHEN request_audit_upload_items.source_storage_volume_id='' THEN EXCLUDED.source_storage_volume_id ELSE request_audit_upload_items.source_storage_volume_id END,source_file_size=CASE WHEN request_audit_upload_items.source_file_size=0 THEN EXCLUDED.source_file_size ELSE request_audit_upload_items.source_file_size END,source_file_sha256=CASE WHEN request_audit_upload_items.source_file_sha256='' THEN EXCLUDED.source_file_sha256 ELSE request_audit_upload_items.source_file_sha256 END,source_created_at=COALESCE(request_audit_upload_items.source_created_at,EXCLUDED.source_created_at) RETURNING `+baiduUploadItemColumns,
		file.ID, file.RequestID, file.FilePath, file.StorageNodeID, file.StorageVolumeID, file.FileSize, file.SHA256, file.CreatedAt, file.RequestedModel,
		modelGroupID, accountID, remoteDir, status, routingStatus, service.BaiduCleanupWaiting,
	))
	if err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}

	result, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_scan_state SET cursor=$2,updated_at=NOW() WHERE id=1 AND cursor=$1 AND $2>cursor`, expectedCursor, file.ID)
	if err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}
	if affected != 1 {
		return service.BaiduNetdiskUploadItem{}, fmt.Errorf("%w: expected=%d next=%d", service.ErrRequestAuditUploadAllocationCursorConflict, expectedCursor, file.ID)
	}
	if err := tx.Commit(); err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}

	return item, nil
}

// CreateOrGetActiveRound snapshots the current audit-file high-water mark and
// relies on the partial unique index from migration 238 to serialize racing
// manual/automatic triggers.
func (r *RequestAuditUploadRepository) CreateOrGetActiveRound(ctx context.Context, trigger service.BaiduNetdiskUploadRoundTrigger, adminUserID *int64) (service.BaiduNetdiskUploadRound, bool, error) {
	if err := r.available(); err != nil {
		return service.BaiduNetdiskUploadRound{}, false, err
	}
	if trigger != service.BaiduUploadRoundManual && trigger != service.BaiduUploadRoundAutomatic {
		return service.BaiduNetdiskUploadRound{}, false, errors.New("upload round trigger is invalid")
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return service.BaiduNetdiskUploadRound{}, false, err
	}
	defer tx.Rollback()

	active, err := scanUploadRound(tx.QueryRowContext(ctx, `SELECT id,trigger,admin_user_id,max_audit_file_id,next_audit_file_id,status,scanned_files,queued_files,uploaded_files,cleaned_files,error_message,started_at,finished_at,created_at,updated_at FROM request_audit_upload_rounds WHERE status IN ('pending','scanning','running','paused') ORDER BY id DESC LIMIT 1 FOR UPDATE`))
	if err == nil {
		return active, false, tx.Commit()
	} else if !errors.Is(err, sql.ErrNoRows) {
		return service.BaiduNetdiskUploadRound{}, false, err
	}

	var maxAuditFileID, nextAuditFileID int64
	if err := tx.QueryRowContext(ctx, `SELECT
		COALESCE((SELECT MAX(id) FROM request_audit_files),0),
		LEAST(
			COALESCE((SELECT MAX(id) FROM request_audit_files),0),
			GREATEST(
				COALESCE((SELECT cursor FROM request_audit_upload_scan_state WHERE id=1),0),
				COALESCE((SELECT MAX(max_audit_file_id) FROM request_audit_upload_rounds WHERE status='completed'),0)
			)
		)`).Scan(&maxAuditFileID, &nextAuditFileID); err != nil {
		return service.BaiduNetdiskUploadRound{}, false, err
	}
	var adminValue any
	if adminUserID != nil {
		adminValue = *adminUserID
	}
	created, err := scanUploadRound(tx.QueryRowContext(ctx, `INSERT INTO request_audit_upload_rounds (trigger,admin_user_id,max_audit_file_id,next_audit_file_id,status) VALUES ($1,$2,$3,$4,'pending') ON CONFLICT DO NOTHING RETURNING id,trigger,admin_user_id,max_audit_file_id,next_audit_file_id,status,scanned_files,queued_files,uploaded_files,cleaned_files,error_message,started_at,finished_at,created_at,updated_at`, trigger, adminValue, maxAuditFileID, nextAuditFileID))
	if errors.Is(err, sql.ErrNoRows) {
		created, err = scanUploadRound(tx.QueryRowContext(ctx, `SELECT id,trigger,admin_user_id,max_audit_file_id,next_audit_file_id,status,scanned_files,queued_files,uploaded_files,cleaned_files,error_message,started_at,finished_at,created_at,updated_at FROM request_audit_upload_rounds WHERE status IN ('pending','scanning','running','paused') ORDER BY id DESC LIMIT 1 FOR UPDATE`))
		if err != nil {
			return service.BaiduNetdiskUploadRound{}, false, err
		}
		return created, false, tx.Commit()
	}
	if err != nil {
		return service.BaiduNetdiskUploadRound{}, false, err
	}
	return created, true, tx.Commit()
}

func (r *RequestAuditUploadRepository) GetUploadRound(ctx context.Context, id int64) (service.BaiduNetdiskUploadRound, error) {
	if err := r.available(); err != nil {
		return service.BaiduNetdiskUploadRound{}, err
	}
	if id <= 0 {
		return service.BaiduNetdiskUploadRound{}, errors.New("upload round id is invalid")
	}
	return scanUploadRound(r.db.QueryRowContext(ctx, `SELECT id,trigger,admin_user_id,max_audit_file_id,next_audit_file_id,status,scanned_files,queued_files,uploaded_files,cleaned_files,error_message,started_at,finished_at,created_at,updated_at FROM request_audit_upload_rounds WHERE id=$1`, id))
}

func (r *RequestAuditUploadRepository) GetActiveUploadRound(ctx context.Context) (service.BaiduNetdiskUploadRound, bool, error) {
	if err := r.available(); err != nil {
		return service.BaiduNetdiskUploadRound{}, false, err
	}
	round, err := scanUploadRound(r.db.QueryRowContext(ctx, `SELECT id,trigger,admin_user_id,max_audit_file_id,next_audit_file_id,status,scanned_files,queued_files,uploaded_files,cleaned_files,error_message,started_at,finished_at,created_at,updated_at FROM request_audit_upload_rounds WHERE status IN ('pending','scanning','running','paused') ORDER BY id DESC LIMIT 1`))
	if errors.Is(err, sql.ErrNoRows) {
		return service.BaiduNetdiskUploadRound{}, false, nil
	}
	if err != nil {
		return service.BaiduNetdiskUploadRound{}, false, err
	}
	return round, true, nil
}

func (r *RequestAuditUploadRepository) GetLatestFailedAutomaticUploadRound(ctx context.Context) (service.BaiduNetdiskUploadRound, bool, error) {
	if err := r.available(); err != nil {
		return service.BaiduNetdiskUploadRound{}, false, err
	}
	round, err := scanUploadRound(r.db.QueryRowContext(ctx, `SELECT id,trigger,admin_user_id,max_audit_file_id,next_audit_file_id,status,scanned_files,queued_files,uploaded_files,cleaned_files,error_message,started_at,finished_at,created_at,updated_at FROM request_audit_upload_rounds WHERE trigger='automatic' AND status='failed' ORDER BY id DESC LIMIT 1`))
	if errors.Is(err, sql.ErrNoRows) {
		return service.BaiduNetdiskUploadRound{}, false, nil
	}
	if err != nil {
		return service.BaiduNetdiskUploadRound{}, false, err
	}
	return round, true, nil
}

func (r *RequestAuditUploadRepository) UpdateUploadRound(ctx context.Context, id int64, update service.BaiduNetdiskUploadRoundUpdate) (service.BaiduNetdiskUploadRound, error) {
	if err := r.available(); err != nil {
		return service.BaiduNetdiskUploadRound{}, err
	}
	if id <= 0 {
		return service.BaiduNetdiskUploadRound{}, errors.New("upload round id is invalid")
	}
	if update.NextAuditFileID < 0 || update.ScannedFiles < 0 || update.QueuedFiles < 0 || update.UploadedFiles < 0 || update.CleanedFiles < 0 {
		return service.BaiduNetdiskUploadRound{}, errors.New("upload round progress is invalid")
	}
	return scanUploadRound(r.db.QueryRowContext(ctx, `UPDATE request_audit_upload_rounds SET status=$2,next_audit_file_id=$3,scanned_files=$4,queued_files=$5,uploaded_files=$6,cleaned_files=$7,error_message=$8,started_at=$9,finished_at=$10,updated_at=NOW() WHERE id=$1 RETURNING id,trigger,admin_user_id,max_audit_file_id,next_audit_file_id,status,scanned_files,queued_files,uploaded_files,cleaned_files,error_message,started_at,finished_at,created_at,updated_at`, id, update.Status, update.NextAuditFileID, update.ScannedFiles, update.QueuedFiles, update.UploadedFiles, update.CleanedFiles, update.ErrorMessage, update.StartedAt, update.FinishedAt))
}

func (r *RequestAuditUploadRepository) RefreshUploadRoundProgress(ctx context.Context, id int64) (service.BaiduNetdiskUploadRound, error) {
	if err := r.available(); err != nil {
		return service.BaiduNetdiskUploadRound{}, err
	}
	if id <= 0 {
		return service.BaiduNetdiskUploadRound{}, errors.New("upload round id is invalid")
	}
	return scanUploadRound(r.db.QueryRowContext(ctx, `WITH progress AS (
		SELECT COUNT(*) FILTER (WHERE routing_status='routed')::BIGINT AS queued_files,
		       COUNT(*) FILTER (WHERE routing_status='routed' AND status='uploaded')::BIGINT AS uploaded_files,
		       COUNT(*) FILTER (WHERE routing_status='routed' AND cleanup_status='completed')::BIGINT AS cleaned_files
		FROM request_audit_upload_items WHERE round_id=$1
	) UPDATE request_audit_upload_rounds AS round SET
		queued_files=progress.queued_files,
		uploaded_files=progress.uploaded_files,
		cleaned_files=progress.cleaned_files,
		status=CASE
			WHEN round.status IN ('paused','failed','completed') THEN round.status
			WHEN round.next_audit_file_id<round.max_audit_file_id THEN 'scanning'
			WHEN progress.queued_files=0 OR progress.cleaned_files=progress.queued_files THEN 'completed'
			ELSE 'running'
		END,
		finished_at=CASE
			WHEN round.status NOT IN ('paused','failed','completed') AND round.next_audit_file_id>=round.max_audit_file_id
			 AND (progress.queued_files=0 OR progress.cleaned_files=progress.queued_files)
			THEN COALESCE(round.finished_at,NOW()) ELSE round.finished_at
		END,
		updated_at=NOW()
	FROM progress WHERE round.id=$1
	RETURNING round.id,round.trigger,round.admin_user_id,round.max_audit_file_id,round.next_audit_file_id,round.status,round.scanned_files,round.queued_files,round.uploaded_files,round.cleaned_files,round.error_message,round.started_at,round.finished_at,round.created_at,round.updated_at`, id))
}

func (r *RequestAuditUploadRepository) AllocateAndAdvanceRound(ctx context.Context, roundID, expectedCursor, maxAuditFileID int64, file requestaudit.FileIndex, route service.BaiduNetdiskUploadRoute) (service.BaiduNetdiskUploadItem, error) {
	if err := r.available(); err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}
	if roundID <= 0 || expectedCursor < 0 || maxAuditFileID < 0 || file.ID <= expectedCursor || file.ID > maxAuditFileID {
		return service.BaiduNetdiskUploadItem{}, fmt.Errorf("%w: round=%d expected=%d file=%d max=%d", service.ErrRequestAuditUploadAllocationCursorConflict, roundID, expectedCursor, file.ID, maxAuditFileID)
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}
	defer tx.Rollback()
	var roundCursor, roundMax int64
	var roundStatus string
	if err := tx.QueryRowContext(ctx, `SELECT next_audit_file_id,max_audit_file_id,status FROM request_audit_upload_rounds WHERE id=$1 FOR UPDATE`, roundID).Scan(&roundCursor, &roundMax, &roundStatus); err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}
	if roundCursor != expectedCursor || roundMax != maxAuditFileID || (roundStatus != string(service.BaiduUploadRoundPending) && roundStatus != string(service.BaiduUploadRoundScanning) && roundStatus != string(service.BaiduUploadRoundRunning)) {
		return service.BaiduNetdiskUploadItem{}, fmt.Errorf("%w: round=%d expected=%d actual=%d max=%d/%d status=%s", service.ErrRequestAuditUploadAllocationCursorConflict, roundID, expectedCursor, roundCursor, maxAuditFileID, roundMax, roundStatus)
	}
	modelGroupID, accountID, remoteDir, status, routingStatus, err := normalizeUploadRoute(route)
	if err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}
	item, err := scanBaiduUploadItem(tx.QueryRowContext(ctx, `INSERT INTO request_audit_upload_items (audit_file_id,source_audit_file_id,source_request_id,source_file_path,source_storage_node_id,source_storage_volume_id,source_file_size,source_file_sha256,source_created_at,model_name,model_group_id,target_account_id,remote_dir,status,routing_status,cleanup_status,round_id) VALUES ((SELECT id FROM request_audit_files WHERE id=$1),$1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16) ON CONFLICT (source_audit_file_id) WHERE source_audit_file_id IS NOT NULL DO UPDATE SET source_request_id=CASE WHEN request_audit_upload_items.source_request_id='' THEN EXCLUDED.source_request_id ELSE request_audit_upload_items.source_request_id END,source_file_path=CASE WHEN request_audit_upload_items.source_file_path='' THEN EXCLUDED.source_file_path ELSE request_audit_upload_items.source_file_path END,source_storage_node_id=CASE WHEN request_audit_upload_items.source_storage_node_id='' THEN EXCLUDED.source_storage_node_id ELSE request_audit_upload_items.source_storage_node_id END,source_storage_volume_id=CASE WHEN request_audit_upload_items.source_storage_volume_id='' THEN EXCLUDED.source_storage_volume_id ELSE request_audit_upload_items.source_storage_volume_id END,source_file_size=CASE WHEN request_audit_upload_items.source_file_size=0 THEN EXCLUDED.source_file_size ELSE request_audit_upload_items.source_file_size END,source_file_sha256=CASE WHEN request_audit_upload_items.source_file_sha256='' THEN EXCLUDED.source_file_sha256 ELSE request_audit_upload_items.source_file_sha256 END,source_created_at=COALESCE(request_audit_upload_items.source_created_at,EXCLUDED.source_created_at),round_id=COALESCE(request_audit_upload_items.round_id,EXCLUDED.round_id) RETURNING `+baiduUploadItemColumns,
		file.ID, file.RequestID, file.FilePath, file.StorageNodeID, file.StorageVolumeID, file.FileSize, file.SHA256, file.CreatedAt, file.RequestedModel,
		modelGroupID, accountID, remoteDir, status, routingStatus, service.BaiduCleanupWaiting, roundID,
	))
	if err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}
	result, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_rounds SET next_audit_file_id=$2,scanned_files=scanned_files+1,queued_files=queued_files+CASE WHEN $4='routed' THEN 1 ELSE 0 END,status=CASE WHEN status='pending' THEN 'scanning' ELSE status END,started_at=COALESCE(started_at,NOW()),updated_at=NOW() WHERE id=$1 AND next_audit_file_id=$3 AND $2<=max_audit_file_id`, roundID, file.ID, expectedCursor, routingStatus)
	if err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}
	if affected != 1 {
		return service.BaiduNetdiskUploadItem{}, fmt.Errorf("%w: round=%d expected=%d next=%d", service.ErrRequestAuditUploadAllocationCursorConflict, roundID, expectedCursor, file.ID)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_scan_state SET cursor=GREATEST(cursor,$1),updated_at=NOW() WHERE id=1`, file.ID); err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}
	if err := tx.Commit(); err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}
	item.RoundID = roundID
	return item, nil
}

func normalizeUploadRoute(route service.BaiduNetdiskUploadRoute) (modelGroupID, accountID any, remoteDir string, status service.BaiduNetdiskUploadItemStatus, routingStatus service.BaiduNetdiskUploadRoutingStatus, err error) {
	routingStatus = route.RoutingStatus
	status = route.Status
	remoteDir = route.RemoteDir
	switch routingStatus {
	case service.BaiduRoutingRouted:
		if route.ModelGroupID <= 0 || route.AccountID <= 0 {
			return nil, nil, "", "", "", errors.New("routed upload allocation requires model group and account")
		}
		modelGroupID = route.ModelGroupID
		accountID = route.AccountID
	case service.BaiduRoutingUnmatched:
		remoteDir = ""
		status = service.BaiduUploadItemPending
	default:
		return nil, nil, "", "", "", errors.New("upload allocation routing status is invalid")
	}
	if status == "" {
		status = service.BaiduUploadItemPending
	}
	return modelGroupID, accountID, remoteDir, status, routingStatus, nil
}

func scanUploadRound(scanner interface{ Scan(...any) error }) (service.BaiduNetdiskUploadRound, error) {
	var round service.BaiduNetdiskUploadRound
	var adminUserID sql.NullInt64
	var startedAt, finishedAt sql.NullTime
	err := scanner.Scan(
		&round.ID, &round.Trigger, &adminUserID, &round.MaxAuditFileID, &round.NextAuditFileID,
		&round.Status, &round.ScannedFiles, &round.QueuedFiles, &round.UploadedFiles, &round.CleanedFiles,
		&round.ErrorMessage, &startedAt, &finishedAt, &round.CreatedAt, &round.UpdatedAt,
	)
	if err != nil {
		return service.BaiduNetdiskUploadRound{}, err
	}
	if adminUserID.Valid {
		value := adminUserID.Int64
		round.AdminUserID = &value
	}
	if startedAt.Valid {
		value := startedAt.Time
		round.StartedAt = &value
	}
	if finishedAt.Valid {
		value := finishedAt.Time
		round.FinishedAt = &value
	}
	return round, nil
}

func (r *RequestAuditUploadRepository) RouteUnmatched(ctx context.Context, routes map[string]service.BaiduNetdiskUploadRoute, limit int) (service.BaiduNetdiskUploadRoutingResult, error) {
	if err := r.available(); err != nil {
		return service.BaiduNetdiskUploadRoutingResult{}, err
	}
	if len(routes) == 0 {
		return service.BaiduNetdiskUploadRoutingResult{}, nil
	}
	if limit <= 0 || limit > 1000 {
		limit = 100
	}

	models := make([]string, 0, len(routes))
	for model, route := range routes {
		if route.RoutingStatus != service.BaiduRoutingRouted || route.ModelGroupID <= 0 || route.AccountID <= 0 {
			return service.BaiduNetdiskUploadRoutingResult{}, fmt.Errorf("unmatched upload route for %q is invalid", model)
		}
		if route.Status != service.BaiduUploadItemPending && route.Status != service.BaiduUploadItemPaused {
			return service.BaiduNetdiskUploadRoutingResult{}, fmt.Errorf("unmatched upload route status for %q is invalid", model)
		}
		models = append(models, model)
	}
	sort.Strings(models)

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return service.BaiduNetdiskUploadRoutingResult{}, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `SELECT id,model_name FROM request_audit_upload_items WHERE routing_status='unmatched' AND model_name = ANY($1::text[]) ORDER BY id LIMIT $2 FOR UPDATE SKIP LOCKED`, pq.Array(models), limit)
	if err != nil {
		return service.BaiduNetdiskUploadRoutingResult{}, err
	}
	type candidate struct {
		id    int64
		model string
	}
	candidates := make([]candidate, 0, limit)
	for rows.Next() {
		var item candidate
		if err := rows.Scan(&item.id, &item.model); err != nil {
			_ = rows.Close()
			return service.BaiduNetdiskUploadRoutingResult{}, err
		}
		candidates = append(candidates, item)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return service.BaiduNetdiskUploadRoutingResult{}, err
	}
	if err := rows.Close(); err != nil {
		return service.BaiduNetdiskUploadRoutingResult{}, err
	}

	var result service.BaiduNetdiskUploadRoutingResult
	for _, item := range candidates {
		route, ok := routes[item.model]
		if !ok {
			return service.BaiduNetdiskUploadRoutingResult{}, fmt.Errorf("unmatched upload route for %q is unavailable", item.model)
		}
		update, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_items SET model_group_id=$2,target_account_id=$3,remote_dir=$4,status=$5,routing_status='routed',routing_attempt_count=routing_attempt_count+1,routing_last_error='',routing_next_retry_at=NULL,updated_at=NOW() WHERE id=$1 AND routing_status='unmatched'`, item.id, route.ModelGroupID, route.AccountID, route.RemoteDir, route.Status)
		if err != nil {
			return service.BaiduNetdiskUploadRoutingResult{}, err
		}
		affected, err := update.RowsAffected()
		if err != nil {
			return service.BaiduNetdiskUploadRoutingResult{}, err
		}
		if affected != 1 {
			return service.BaiduNetdiskUploadRoutingResult{}, fmt.Errorf("unmatched upload item %d was not routed", item.id)
		}
		if route.Status == service.BaiduUploadItemPaused {
			result.Paused++
		} else {
			result.Routed++
		}
	}
	if err := tx.Commit(); err != nil {
		return service.BaiduNetdiskUploadRoutingResult{}, err
	}
	return result, nil
}

func (r *RequestAuditUploadRepository) UpdateUploadItemStatus(ctx context.Context, id int64, from, to, lastError string) (bool, error) {
	if err := r.available(); err != nil {
		return false, err
	}
	result, err := r.db.ExecContext(ctx, "UPDATE request_audit_upload_items SET status = $2, last_error = $3, updated_at = NOW(), uploaded_at = CASE WHEN $2 = 'uploaded' THEN NOW() ELSE uploaded_at END WHERE id = $1 AND status = $4", id, to, lastError, from)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	return affected == 1, err
}

func (r *RequestAuditUploadRepository) ClaimUploadJob(ctx context.Context, id int64, owner string, leaseExpiresAt time.Time) (UploadJob, bool, error) {
	if err := r.available(); err != nil {
		return UploadJob{}, false, err
	}
	var job UploadJob
	var groupID sql.NullInt64
	var lease sql.NullTime
	err := r.db.QueryRowContext(ctx, "UPDATE request_audit_upload_jobs SET lease_owner = $2, lease_expires_at = $3, status = 'uploading', attempt_count = attempt_count + 1, updated_at = NOW() WHERE id = $1 AND status IN ('ready','pending') AND (lease_expires_at IS NULL OR lease_expires_at < NOW()) RETURNING id, target_account_id, model_group_id, status, lease_owner, lease_expires_at, attempt_count", id, owner, leaseExpiresAt).
		Scan(&job.ID, &job.TargetAccountID, &groupID, &job.Status, &job.LeaseOwner, &lease, &job.AttemptCount)
	if errors.Is(err, sql.ErrNoRows) {
		return UploadJob{}, false, nil
	}
	if err != nil {
		return UploadJob{}, false, err
	}
	if groupID.Valid {
		job.ModelGroupID = &groupID.Int64
	}
	if lease.Valid {
		job.LeaseExpiresAt = &lease.Time
	}
	return job, true, nil
}

func (r *RequestAuditUploadRepository) ReleaseUploadJobLease(ctx context.Context, id int64, owner string) (bool, error) {
	if err := r.available(); err != nil {
		return false, err
	}
	result, err := r.db.ExecContext(ctx, "UPDATE request_audit_upload_jobs SET lease_owner = '', lease_expires_at = NULL, updated_at = NOW() WHERE id = $1 AND lease_owner = $2", id, owner)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	return affected == 1, err
}

func (r *RequestAuditUploadRepository) ReclaimExpiredUploadJobs(ctx context.Context) (int64, error) {
	if err := r.available(); err != nil {
		return 0, err
	}
	result, err := r.db.ExecContext(ctx, "UPDATE request_audit_upload_jobs SET status = 'ready', lease_owner = '', lease_expires_at = NULL, updated_at = NOW() WHERE status = 'uploading' AND lease_expires_at IS NOT NULL AND lease_expires_at < NOW()")
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func (r *RequestAuditUploadRepository) UpsertJobPart(ctx context.Context, input UploadJobPartInput) error {
	if err := r.available(); err != nil {
		return err
	}
	_, err := r.db.ExecContext(ctx, "INSERT INTO request_audit_upload_job_parts (job_id, part_no, part_sha256, part_size, status, remote_block_id, created_at, updated_at) VALUES ($1,$2,$3,$4,$5,$6,NOW(),NOW()) ON CONFLICT (job_id, part_no) DO UPDATE SET part_sha256 = EXCLUDED.part_sha256, part_size = EXCLUDED.part_size, status = EXCLUDED.status, remote_block_id = EXCLUDED.remote_block_id, updated_at = NOW() WHERE request_audit_upload_job_parts.status <> 'uploaded'", input.JobID, input.PartNo, input.PartSHA256, input.PartSize, input.Status, input.RemoteBlockID)
	return err
}

func (r *RequestAuditUploadRepository) UpdateUploadJobStatus(ctx context.Context, id int64, owner, from, to, lastError string) (bool, error) {
	if err := r.available(); err != nil {
		return false, err
	}
	result, err := r.db.ExecContext(ctx, "UPDATE request_audit_upload_jobs SET status = $2, last_error = $3, updated_at = NOW(), completed_at = CASE WHEN $2 = 'completed' THEN NOW() ELSE completed_at END WHERE id = $1 AND status = $4 AND lease_owner = $5", id, to, lastError, from, owner)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	return affected == 1, err
}
