package repository

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

const (
	baiduBatchPlanConflictRetries = 3
)

var errBaiduBatchPlanKeyConflict = errors.New("baidu netdisk batch plan key conflict")

const baiduBatchJobColumns = "j.id,j.target_account_id,j.model_group_id,j.remote_path,j.local_path,j.baidu_upload_id,j.file_size,j.sha256,j.status,j.attempt_count,j.lease_owner,j.lease_expires_at,j.last_error,j.created_at,j.updated_at,j.file_count,j.source_bytes,TO_CHAR(j.source_date,'YYYY-MM-DD'),j.remote_dir_snapshot,j.archive_version,j.plan_key,j.failure_phase"

const BaiduNetdiskPackagingClaimQuery = `SELECT ` + baiduBatchJobColumns + `
		FROM request_audit_upload_jobs AS j
		WHERE j.target_account_id=$1
		  AND j.archive_version IN (1,2)
		  AND (
			(j.status='packaging' AND j.lease_expires_at IS NULL AND j.attempt_count<$2)
			OR (j.status='packaging' AND j.lease_expires_at<CLOCK_TIMESTAMP() AND j.attempt_count<=$2)
			OR (j.status='pending' AND (j.lease_expires_at IS NULL OR j.lease_expires_at<CLOCK_TIMESTAMP()) AND j.attempt_count<$2)
			OR (
				j.status='failed'
				AND j.failure_phase='packaging'
				AND j.attempt_count<$2
				AND j.updated_at + CASE
					WHEN j.attempt_count<=0 THEN INTERVAL '0 seconds'
					WHEN j.attempt_count=1 THEN INTERVAL '30 seconds'
					WHEN j.attempt_count=2 THEN INTERVAL '1 minute'
					WHEN j.attempt_count=3 THEN INTERVAL '2 minutes'
					WHEN j.attempt_count=4 THEN INTERVAL '4 minutes'
					WHEN j.attempt_count=5 THEN INTERVAL '8 minutes'
					WHEN j.attempt_count=6 THEN INTERVAL '16 minutes'
					ELSE INTERVAL '30 minutes'
				END <= CLOCK_TIMESTAMP()
			)
		  )
		ORDER BY j.source_date,j.id
		FOR UPDATE OF j SKIP LOCKED LIMIT 1`

type baiduBatchAccount struct {
	remoteRoot string
}

func (r *baiduUploadServiceAdapter) PlanNextBatch(
	ctx context.Context,
	accountID int64,
	owner string,
	now time.Time,
	limits service.BaiduNetdiskUploadBatchLimits,
) (service.BaiduNetdiskUploadBatch, bool, error) {
	owner = strings.TrimSpace(owner)
	if accountID <= 0 || owner == "" || now.IsZero() {
		return service.BaiduNetdiskUploadBatch{}, false, nil
	}
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadBatch{}, false, errors.New("upload repository is unavailable")
	}
	limits = service.NormalizeBaiduNetdiskBatchLimits(limits)
	for attempt := 0; attempt < baiduBatchPlanConflictRetries; attempt++ {
		batch, planned, err := r.planNextBatchOnce(ctx, accountID, owner, limits)
		if !errors.Is(err, errBaiduBatchPlanKeyConflict) {
			return batch, planned, err
		}
	}
	return service.BaiduNetdiskUploadBatch{}, false, fmt.Errorf("%w after %d retries", errBaiduBatchPlanKeyConflict, baiduBatchPlanConflictRetries)
}

func (r *baiduUploadServiceAdapter) planNextBatchOnce(
	ctx context.Context,
	accountID int64,
	owner string,
	limits service.BaiduNetdiskUploadBatchLimits,
) (service.BaiduNetdiskUploadBatch, bool, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	defer tx.Rollback()

	account, eligible, err := lockBaiduBatchAccount(ctx, tx, accountID, owner)
	if err != nil || !eligible {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}

	seedQuery := `SELECT ` + qualifyBaiduUploadItemColumns("item") + `
		FROM request_audit_upload_items AS item
		JOIN request_audit_upload_model_groups AS seed_group ON seed_group.id=item.model_group_id
		WHERE item.target_account_id=$1
		  AND seed_group.enabled=TRUE
		  AND seed_group.target_account_id=$1
		  AND item.routing_status='routed'
		  AND item.status='pending'
		  AND item.job_id IS NULL
		  AND item.model_group_id IS NOT NULL
		  AND item.source_audit_file_id IS NOT NULL
		  AND item.source_audit_file_id>0
		  AND item.source_created_at IS NOT NULL
		  AND item.source_file_path<>''
		  AND item.source_file_sha256~'^[0-9A-Fa-f]{64}$'
		  AND item.model_name<>''
		  AND item.remote_dir<>''
		  AND item.remote_dir=BTRIM(item.remote_dir)
		ORDER BY item.source_created_at,item.source_audit_file_id,item.id
		FOR UPDATE OF item SKIP LOCKED LIMIT 1`
	seed, err := scanBaiduUploadItem(tx.QueryRowContext(ctx, seedQuery, accountID))
	if errors.Is(err, sql.ErrNoRows) {
		return service.BaiduNetdiskUploadBatch{}, false, nil
	}
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}

	var groupEnabled bool
	var groupAccountID int64
	err = tx.QueryRowContext(ctx, `SELECT enabled,target_account_id FROM request_audit_upload_model_groups WHERE id=$1 FOR UPDATE`, seed.ModelGroupID).
		Scan(&groupEnabled, &groupAccountID)
	if errors.Is(err, sql.ErrNoRows) {
		return service.BaiduNetdiskUploadBatch{}, false, nil
	}
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	if !groupEnabled || groupAccountID != accountID || seed.AccountID != accountID {
		return service.BaiduNetdiskUploadBatch{}, false, nil
	}

	dayStart := time.Date(seed.SourceCreatedAt.UTC().Year(), seed.SourceCreatedAt.UTC().Month(), seed.SourceCreatedAt.UTC().Day(), 0, 0, 0, 0, time.UTC)
	dayEnd := dayStart.AddDate(0, 0, 1)
	candidateQuery := `SELECT ` + qualifyBaiduUploadItemColumns("item") + `
		FROM request_audit_upload_items AS item
		WHERE item.target_account_id=$1
		  AND item.model_group_id=$2
		  AND item.model_name=$3
		  AND MD5(item.remote_dir)=MD5($4)
		  AND item.remote_dir=$4
		  AND item.source_created_at>=$5
		  AND item.source_created_at<$6
		  AND item.routing_status='routed'
		  AND item.status='pending'
		  AND item.job_id IS NULL
		  AND item.source_audit_file_id IS NOT NULL
		  AND item.source_audit_file_id>0
		  AND item.source_file_path<>''
		  AND item.source_file_sha256~'^[0-9A-Fa-f]{64}$'
		  AND item.round_id IS NOT DISTINCT FROM (SELECT round_id FROM request_audit_upload_items WHERE id=$7)
		ORDER BY item.source_created_at,item.source_audit_file_id,item.id
		FOR UPDATE OF item SKIP LOCKED LIMIT $8`
	rows, err := tx.QueryContext(ctx, candidateQuery, accountID, seed.ModelGroupID, seed.ModelName, seed.RemoteDir, dayStart, dayEnd, seed.ID, limits.MaxFiles)
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	candidates, err := scanBaiduUploadItems(rows)
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	items, sourceBytes := selectBaiduBatchPrefix(candidates, limits)
	if len(items) == 0 {
		return service.BaiduNetdiskUploadBatch{}, false, nil
	}

	sources := make([]service.BaiduNetdiskUploadPlanSource, len(items))
	itemIDs := make([]int64, len(items))
	for index := range items {
		sources[index] = service.BaiduNetdiskUploadPlanSource{
			SourceAuditFileID: items[index].SourceAuditFileID,
			SHA256:            items[index].SourceSHA256,
		}
		itemIDs[index] = items[index].ID
	}
	planKey, err := service.BuildBaiduNetdiskUploadPlanKey(service.BaiduNetdiskUploadPlan{
		ArchiveVersion: limits.ArchiveVersion,
		AccountID:      accountID,
		ModelGroupID:   seed.ModelGroupID,
		RemoteDir:      seed.RemoteDir,
		SourceDate:     dayStart,
		Sources:        sources,
	})
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	partNo, err := reserveBaiduArchivePartNo(ctx, tx, accountID, seed.ModelName, dayStart)
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	remotePath, err := buildBaiduBatchRemotePath(account.remoteRoot, seed.ModelName, dayStart, partNo)
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}

	job := service.BaiduNetdiskUploadJob{
		AccountID:         accountID,
		ModelGroupID:      seed.ModelGroupID,
		ModelName:         seed.ModelName,
		RemotePath:        remotePath,
		Status:            service.BaiduUploadJobPackaging,
		FileCount:         len(items),
		SourceBytes:       sourceBytes,
		SourceDate:        dayStart.Format("2006-01-02"),
		RemoteDirSnapshot: seed.RemoteDir,
		ArchiveVersion:    limits.ArchiveVersion,
		PlanKey:           planKey,
		FailurePhase:      service.BaiduUploadFailureNone,
	}
	if len(items) == 1 {
		job.ItemID = items[0].ID
	}
	err = tx.QueryRowContext(ctx, `INSERT INTO request_audit_upload_jobs (
		target_account_id,model_group_id,remote_path,status,file_count,source_bytes,
		source_date,remote_dir_snapshot,archive_version,plan_key,failure_phase,archive_model_name,archive_part_no,round_id
	) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,(SELECT round_id FROM request_audit_upload_items WHERE id=$14))
	RETURNING id,created_at,updated_at`,
		job.AccountID, job.ModelGroupID, job.RemotePath, job.Status, job.FileCount, job.SourceBytes,
		job.SourceDate, job.RemoteDirSnapshot, job.ArchiveVersion, job.PlanKey, job.FailurePhase, seed.ModelName, partNo, seed.ID,
	).Scan(&job.ID, &job.CreatedAt, &job.UpdatedAt)
	if err != nil {
		if isBaiduBatchPlanKeyConflict(err) {
			return service.BaiduNetdiskUploadBatch{}, false, errBaiduBatchPlanKeyConflict
		}
		return service.BaiduNetdiskUploadBatch{}, false, err
	}

	result, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_items
		SET job_id=$1,status='packaged',last_error='',updated_at=NOW()
		WHERE id=ANY($2::bigint[])
		  AND MD5(remote_dir)=MD5($3)
		  AND remote_dir=$3
		  AND target_account_id=$4
		  AND model_group_id=$5
		  AND source_created_at>=$6
		  AND source_created_at<$7
		  AND routing_status='routed'
		  AND status='pending'
		  AND job_id IS NULL`,
		job.ID, pq.Array(itemIDs), seed.RemoteDir, accountID, seed.ModelGroupID, dayStart, dayEnd,
	)
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	if updated != int64(len(items)) {
		return service.BaiduNetdiskUploadBatch{}, false, fmt.Errorf("planned item update count mismatch: planned=%d updated=%d", len(items), updated)
	}
	if err := tx.Commit(); err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	for index := range items {
		items[index].Status = service.BaiduUploadItemPackaged
		items[index].LastError = ""
	}
	return service.BaiduNetdiskUploadBatch{Job: job, Items: items}, true, nil
}

func reserveBaiduArchivePartNo(ctx context.Context, tx *sql.Tx, accountID int64, modelName string, sourceDate time.Time) (int, error) {
	modelName = strings.TrimSpace(modelName)
	if accountID <= 0 || modelName == "" || sourceDate.IsZero() {
		return 0, errors.New("archive sequence parameters are invalid")
	}
	day := sourceDate.UTC().Format("2006-01-02")
	if _, err := tx.ExecContext(ctx, `INSERT INTO request_audit_upload_archive_sequences (target_account_id,model_name,source_date,last_part_no,updated_at)
		VALUES ($1,$2,$3,0,NOW()) ON CONFLICT (target_account_id,model_name,source_date) DO NOTHING`, accountID, modelName, day); err != nil {
		return 0, err
	}
	var next int
	if err := tx.QueryRowContext(ctx, `UPDATE request_audit_upload_archive_sequences
		SET last_part_no=last_part_no+1,updated_at=NOW()
		WHERE target_account_id=$1 AND model_name=$2 AND source_date=$3 AND last_part_no<99999
		RETURNING last_part_no`, accountID, modelName, day).Scan(&next); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, errors.New("archive part number exhausted")
		}
		return 0, err
	}
	return next, nil
}

func (r *baiduUploadServiceAdapter) ClaimNextPackagingJob(
	ctx context.Context,
	accountID int64,
	owner string,
	now, until time.Time,
	maxAttempts int,
) (service.BaiduNetdiskUploadBatch, bool, error) {
	owner = strings.TrimSpace(owner)
	if accountID <= 0 || owner == "" || now.IsZero() || !until.After(now) {
		return service.BaiduNetdiskUploadBatch{}, false, nil
	}
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadBatch{}, false, errors.New("upload repository is unavailable")
	}
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	defer tx.Rollback()
	account, eligible, err := lockBaiduBatchAccount(ctx, tx, accountID, owner)
	if err != nil || !eligible {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}

	job, err := scanBaiduBatchJob(tx.QueryRowContext(ctx, BaiduNetdiskPackagingClaimQuery, accountID, maxAttempts))
	if errors.Is(err, sql.ErrNoRows) {
		return service.BaiduNetdiskUploadBatch{}, false, nil
	}
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	items, err := lockAndLoadBaiduUploadJobItems(ctx, tx, job.ID)
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	if len(items) == 0 {
		return service.BaiduNetdiskUploadBatch{}, false, fmt.Errorf("packaging job %d has no items", job.ID)
	}
	if job.ArchiveVersion != 2 {
		if err := upgradeLegacyBaiduBatchJob(ctx, tx, &job, items, account); err != nil {
			return service.BaiduNetdiskUploadBatch{}, false, err
		}
	}
	result, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_items SET status='packaged',last_error='',updated_at=NOW() WHERE job_id=$1`, job.ID)
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	updatedItems, err := result.RowsAffected()
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	if updatedItems != int64(len(items)) {
		return service.BaiduNetdiskUploadBatch{}, false, fmt.Errorf("packaging claim item update count mismatch: locked=%d updated=%d", len(items), updatedItems)
	}

	expiredActive := job.Status == service.BaiduUploadJobPackaging && job.LeaseUntil != nil
	attempts := job.Attempts
	if !expiredActive {
		attempts++
	}
	result, err = tx.ExecContext(ctx, `UPDATE request_audit_upload_jobs
		SET status='packaging',lease_owner=$2,lease_expires_at=$3,attempt_count=$4,
			failure_phase='',last_error='',updated_at=NOW()
		WHERE id=$1
		  AND $3>CLOCK_TIMESTAMP()`, job.ID, owner, until, attempts)
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	updatedJob, err := result.RowsAffected()
	if err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	if updatedJob == 0 {
		return service.BaiduNetdiskUploadBatch{}, false, nil
	}
	if updatedJob != 1 {
		return service.BaiduNetdiskUploadBatch{}, false, fmt.Errorf("packaging claim job update count mismatch: %d", updatedJob)
	}
	if err := tx.Commit(); err != nil {
		return service.BaiduNetdiskUploadBatch{}, false, err
	}
	job.Status = service.BaiduUploadJobPackaging
	job.Attempts = attempts
	job.AttemptCharged = !expiredActive
	job.LeaseOwner = owner
	job.LeaseUntil = timePointer(until)
	job.FailurePhase = service.BaiduUploadFailureNone
	job.LastError = ""
	for index := range items {
		items[index].Status = service.BaiduUploadItemPackaged
		items[index].LastError = ""
	}
	return service.BaiduNetdiskUploadBatch{Job: job, Items: items}, true, nil
}

// upgradeLegacyBaiduBatchJob converts the pre-batch V1 job metadata while the
// packaging claim transaction still owns both the job and its items.  This is
// deliberately done before returning the batch so the V2-only packager never
// observes a legacy job and cannot fall back to the single-file path.
func upgradeLegacyBaiduBatchJob(
	ctx context.Context,
	tx *sql.Tx,
	job *service.BaiduNetdiskUploadJob,
	items []service.BaiduNetdiskUploadItem,
	account baiduBatchAccount,
) error {
	if job == nil || len(items) == 0 {
		return errors.New("legacy packaging metadata is incomplete")
	}

	accountID := job.AccountID
	if accountID <= 0 {
		accountID = items[0].AccountID
	}
	modelGroupID := job.ModelGroupID
	if modelGroupID <= 0 {
		modelGroupID = items[0].ModelGroupID
	}
	if accountID <= 0 || modelGroupID <= 0 {
		return errors.New("legacy packaging account and model group are required")
	}

	remoteDir := strings.TrimSpace(strings.ReplaceAll(items[0].RemoteDir, `\`, "/"))
	if remoteDir == "" {
		return errors.New("legacy packaging remote directory is required")
	}
	remoteDir = path.Clean(remoteDir)
	if remoteDir == "." || remoteDir == ".." || strings.HasPrefix(remoteDir, "/") || strings.HasPrefix(remoteDir, "../") {
		return errors.New("legacy packaging remote directory is invalid")
	}

	var sourceDate time.Time
	if value := strings.TrimSpace(job.SourceDate); value != "" {
		parsed, err := time.Parse("2006-01-02", value)
		if err == nil {
			sourceDate = parsed.UTC()
		}
	}
	if sourceDate.IsZero() {
		sourceDate = items[0].SourceCreatedAt
		if sourceDate.IsZero() {
			sourceDate = items[0].CreatedAt
		}
		if sourceDate.IsZero() {
			return errors.New("legacy packaging source date is required")
		}
		sourceDate = sourceDate.UTC()
	}
	dayStart := time.Date(sourceDate.Year(), sourceDate.Month(), sourceDate.Day(), 0, 0, 0, 0, time.UTC)

	sources := make([]service.BaiduNetdiskUploadPlanSource, len(items))
	for index := range items {
		item := &items[index]
		sourceID := item.SourceAuditFileID
		if sourceID <= 0 {
			sourceID = item.AuditFileID
			item.SourceAuditFileID = sourceID
		}
		if sourceID <= 0 {
			return fmt.Errorf("legacy packaging source %d is missing audit file id", item.ID)
		}
		itemRemoteDir := strings.TrimSpace(strings.ReplaceAll(item.RemoteDir, `\`, "/"))
		if itemRemoteDir == "" || path.Clean(itemRemoteDir) != remoteDir {
			return fmt.Errorf("legacy packaging item %d remote directory mismatch", item.ID)
		}
		if item.AccountID > 0 && item.AccountID != accountID {
			return fmt.Errorf("legacy packaging item %d account mismatch", item.ID)
		}
		if item.ModelGroupID > 0 && item.ModelGroupID != modelGroupID {
			return fmt.Errorf("legacy packaging item %d model group mismatch", item.ID)
		}
		sources[index] = service.BaiduNetdiskUploadPlanSource{SourceAuditFileID: sourceID, SHA256: item.SourceSHA256}
	}

	planKey, err := service.BuildBaiduNetdiskUploadPlanKey(service.BaiduNetdiskUploadPlan{
		ArchiveVersion: 2,
		AccountID:      accountID,
		ModelGroupID:   modelGroupID,
		RemoteDir:      remoteDir,
		SourceDate:     dayStart,
		Sources:        sources,
	})
	if err != nil {
		return fmt.Errorf("upgrade legacy packaging plan: %w", err)
	}
	remotePath := strings.TrimSpace(job.RemotePath)
	if remotePath == "" {
		return errors.New("legacy packaging remote path is required")
	}
	sourceBytes, ok := sumBaiduSourceBytes(items)
	if !ok || sourceBytes < 0 {
		return errors.New("legacy packaging source bytes are invalid")
	}
	result, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_jobs
		SET archive_version=2,target_account_id=$2,model_group_id=$3,file_count=$5,source_bytes=$6,
			source_date=$7,remote_dir_snapshot=$8,plan_key=$9,remote_path=$4,
			status='packaging',failure_phase='',last_error='',updated_at=NOW()
		WHERE id=$1`, job.ID, accountID, modelGroupID, remotePath, len(items), sourceBytes, dayStart.Format("2006-01-02"), remoteDir, planKey)
	if err != nil {
		return err
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if updated != 1 {
		return fmt.Errorf("legacy packaging metadata update count mismatch: %d", updated)
	}

	job.AccountID = accountID
	job.ModelGroupID = modelGroupID
	job.RemotePath = remotePath
	// Keep the legacy path in memory so the worker can remove it immediately
	// before replacement packaging while the database still retains the path
	// if cleanup or packaging has to be retried.
	job.Size = 0
	job.SHA256 = ""
	job.UploadID = ""
	job.FileCount = len(items)
	job.SourceBytes = sourceBytes
	job.SourceDate = dayStart.Format("2006-01-02")
	job.RemoteDirSnapshot = remoteDir
	job.ArchiveVersion = 2
	job.PlanKey = planKey
	job.Status = service.BaiduUploadJobPackaging
	job.FailurePhase = service.BaiduUploadFailureNone
	job.LastError = ""
	return nil
}

func (r *baiduUploadServiceAdapter) CompletePackaging(
	ctx context.Context,
	jobID int64,
	owner string,
	artifact service.BaiduNetdiskUploadArtifact,
) (service.BaiduNetdiskUploadJob, bool, error) {
	owner = strings.TrimSpace(owner)
	if jobID <= 0 || owner == "" {
		return service.BaiduNetdiskUploadJob{}, false, nil
	}
	artifact, err := normalizeBaiduBatchArtifact(artifact)
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadJob{}, false, errors.New("upload repository is unavailable")
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	defer tx.Rollback()
	job, err := lockBaiduBatchJob(ctx, tx, jobID)
	if errors.Is(err, sql.ErrNoRows) {
		return service.BaiduNetdiskUploadJob{}, false, nil
	}
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	if !hasBaiduPackagingLeaseOwnership(job, owner) {
		return service.BaiduNetdiskUploadJob{}, false, nil
	}
	if artifact.RemotePath != job.RemotePath {
		return service.BaiduNetdiskUploadJob{}, false, errors.New("packaging artifact remote path does not match the planned path")
	}
	items, err := lockAndLoadBaiduUploadJobItems(ctx, tx, job.ID)
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	if len(items) != job.FileCount {
		return service.BaiduNetdiskUploadJob{}, false, fmt.Errorf("packaging item count mismatch: job=%d actual=%d", job.FileCount, len(items))
	}
	sourceBytes, ok := sumBaiduSourceBytes(items)
	if !ok || sourceBytes != job.SourceBytes {
		return service.BaiduNetdiskUploadJob{}, false, fmt.Errorf("packaging source bytes mismatch: job=%d actual=%d", job.SourceBytes, sourceBytes)
	}
	result, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_jobs
		SET local_path=$1,remote_path=$2,file_size=$3,sha256=$4,baidu_upload_id='',archive_version=2,status='ready',
			failure_phase='',last_error='',lease_owner='',lease_expires_at=TIMESTAMPTZ 'epoch',updated_at=NOW()
		WHERE id=$5
		  AND status='packaging'
		  AND lease_owner=$6
		  AND lease_expires_at IS NOT NULL
		  AND lease_expires_at>NOW()
		  AND lease_expires_at>CLOCK_TIMESTAMP()`, artifact.LocalPath, artifact.RemotePath, artifact.Size, artifact.SHA256, job.ID, owner)
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	if updated != 1 {
		return service.BaiduNetdiskUploadJob{}, false, nil
	}
	if err := tx.Commit(); err != nil {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	job.LocalPath = artifact.LocalPath
	job.RemotePath = artifact.RemotePath
	job.Size = artifact.Size
	job.SHA256 = artifact.SHA256
	job.UploadID = ""
	job.ArchiveVersion = 2
	job.Status = service.BaiduUploadJobReady
	job.FailurePhase = service.BaiduUploadFailureNone
	job.LastError = ""
	job.LeaseOwner = ""
	expiredHandoff := time.Unix(0, 0).UTC()
	job.LeaseUntil = &expiredHandoff
	return job, true, nil
}

func (r *baiduUploadServiceAdapter) FailPackaging(ctx context.Context, jobID int64, owner, lastError string) (int, bool, error) {
	owner = strings.TrimSpace(owner)
	if jobID <= 0 || owner == "" {
		return 0, false, nil
	}
	if r == nil || r.db == nil {
		return 0, false, errors.New("upload repository is unavailable")
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback()
	job, err := lockBaiduBatchJob(ctx, tx, jobID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if !hasBaiduPackagingLeaseOwnership(job, owner) {
		return 0, false, nil
	}
	items, err := lockAndLoadBaiduUploadJobItems(ctx, tx, job.ID)
	if err != nil {
		return 0, false, err
	}
	if len(items) == 0 {
		return 0, false, fmt.Errorf("packaging job %d has no items", job.ID)
	}
	lastError = sanitizeBaiduError(lastError)
	result, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_jobs
		SET status='failed',failure_phase='packaging',last_error=$2,lease_owner='',lease_expires_at=NULL,updated_at=NOW()
		WHERE id=$1
		  AND status='packaging'
		  AND lease_owner=$3
		  AND lease_expires_at IS NOT NULL
		  AND lease_expires_at>NOW()
		  AND lease_expires_at>CLOCK_TIMESTAMP()`, job.ID, lastError, owner)
	if err != nil {
		return 0, false, err
	}
	updatedJob, err := result.RowsAffected()
	if err != nil {
		return 0, false, err
	}
	if updatedJob != 1 {
		return 0, false, nil
	}
	result, err = tx.ExecContext(ctx, `UPDATE request_audit_upload_items SET status='failed',attempt_count=$2,last_error=$3,updated_at=NOW() WHERE job_id=$1`, job.ID, job.Attempts, lastError)
	if err != nil {
		return 0, false, err
	}
	updatedItems, err := result.RowsAffected()
	if err != nil {
		return 0, false, err
	}
	if updatedItems != int64(len(items)) {
		return 0, false, fmt.Errorf("packaging failure item update count mismatch: locked=%d updated=%d", len(items), updatedItems)
	}
	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	return len(items), true, nil
}

func (r *baiduUploadServiceAdapter) RequeuePackaging(ctx context.Context, jobID int64, owner, lastError string, refundAttempt bool) (bool, error) {
	owner = strings.TrimSpace(owner)
	if jobID <= 0 || owner == "" {
		return false, nil
	}
	if r == nil || r.db == nil {
		return false, errors.New("upload repository is unavailable")
	}
	result, err := r.db.ExecContext(ctx, `UPDATE request_audit_upload_jobs
		SET status='packaging',failure_phase='',last_error=$2,attempt_count=CASE WHEN $4 THEN GREATEST(attempt_count-1,0) ELSE attempt_count END,lease_owner='',lease_expires_at=CASE WHEN $4 THEN NULL ELSE CLOCK_TIMESTAMP()-INTERVAL '1 second' END,updated_at=NOW()
		WHERE id=$1
		  AND lease_owner=$3
		  AND lease_expires_at IS NOT NULL
		  AND lease_expires_at>NOW()
		  AND lease_expires_at>CLOCK_TIMESTAMP()
		  AND (status='packaging' OR (status='failed' AND failure_phase='packaging'))`, jobID, sanitizeBaiduError(lastError), owner, refundAttempt)
	if err != nil {
		return false, err
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return updated == 1, nil
}

func (r *baiduUploadServiceAdapter) RenewJobLease(ctx context.Context, jobID int64, owner string, until time.Time) (bool, error) {
	owner = strings.TrimSpace(owner)
	if jobID <= 0 || owner == "" || until.IsZero() {
		return false, nil
	}
	if r == nil || r.db == nil {
		return false, errors.New("upload repository is unavailable")
	}
	result, err := r.db.ExecContext(ctx, `UPDATE request_audit_upload_jobs
		SET lease_expires_at=$3,updated_at=NOW()
		WHERE id=$1
		  AND status IN ('packaging','uploading')
		  AND lease_owner=$2
		  AND lease_expires_at IS NOT NULL
		  AND lease_expires_at>NOW()
		  AND lease_expires_at>CLOCK_TIMESTAMP()
		  AND $3>lease_expires_at
		  AND $3>CLOCK_TIMESTAMP()`, jobID, owner, until)
	if err != nil {
		return false, err
	}
	updated, err := result.RowsAffected()
	return updated == 1, err
}

func lockBaiduBatchAccount(ctx context.Context, tx *sql.Tx, accountID int64, owner string) (baiduBatchAccount, bool, error) {
	var account baiduBatchAccount
	var enabled bool
	var authStatus, leaseOwner string
	var leaseValid bool
	err := tx.QueryRowContext(ctx, `SELECT remote_root,enabled,auth_status,lease_owner,COALESCE(lease_expires_at>CLOCK_TIMESTAMP(),FALSE) FROM baidu_netdisk_accounts WHERE id=$1 FOR UPDATE`, accountID).
		Scan(&account.remoteRoot, &enabled, &authStatus, &leaseOwner, &leaseValid)
	if errors.Is(err, sql.ErrNoRows) {
		return baiduBatchAccount{}, false, nil
	}
	if err != nil {
		return baiduBatchAccount{}, false, err
	}
	eligible := enabled && authStatus == string(service.BaiduNetdiskStatusAuthorized) && leaseOwner == owner && leaseValid
	return account, eligible, nil
}

func selectBaiduBatchPrefix(items []service.BaiduNetdiskUploadItem, limits service.BaiduNetdiskUploadBatchLimits) ([]service.BaiduNetdiskUploadItem, int64) {
	limits = service.NormalizeBaiduNetdiskBatchLimits(limits)
	selected := make([]service.BaiduNetdiskUploadItem, 0, min(len(items), limits.MaxFiles))
	var total int64
	for index := range items {
		if len(selected) >= limits.MaxFiles || items[index].SourceSize < 0 {
			break
		}
		size := items[index].SourceSize
		if len(selected) == 0 && size > limits.MaxSourceBytes {
			selected = append(selected, items[index])
			total = size
			break
		}
		if size > math.MaxInt64-total || total > limits.MaxSourceBytes-size {
			break
		}
		selected = append(selected, items[index])
		total += size
	}
	return selected, total
}

func buildBaiduBatchRemotePath(remoteRoot, modelName string, sourceDate time.Time, partNo int) (string, error) {
	return service.BuildBaiduNetdiskUploadRemotePath(remoteRoot, sourceDate, modelName, partNo)
}

func isBaiduBatchPlanKeyConflict(err error) bool {
	var pqErr *pq.Error
	return errors.As(err, &pqErr) && pqErr != nil && pqErr.Code == "23505" && pqErr.Constraint == "idx_request_audit_upload_jobs_plan_key_unique"
}

func scanBaiduBatchJob(scanner baiduUploadItemScanner) (service.BaiduNetdiskUploadJob, error) {
	var job service.BaiduNetdiskUploadJob
	var modelGroupID sql.NullInt64
	var leaseUntil sql.NullTime
	err := scanner.Scan(
		&job.ID, &job.AccountID, &modelGroupID, &job.RemotePath, &job.LocalPath, &job.UploadID,
		&job.Size, &job.SHA256, &job.Status, &job.Attempts, &job.LeaseOwner, &leaseUntil,
		&job.LastError, &job.CreatedAt, &job.UpdatedAt, &job.FileCount, &job.SourceBytes,
		&job.SourceDate, &job.RemoteDirSnapshot, &job.ArchiveVersion, &job.PlanKey, &job.FailurePhase,
	)
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, err
	}
	if modelGroupID.Valid {
		job.ModelGroupID = modelGroupID.Int64
	}
	if leaseUntil.Valid {
		job.LeaseUntil = timePointer(leaseUntil.Time)
	}
	return job, nil
}

func lockBaiduBatchJob(ctx context.Context, tx *sql.Tx, jobID int64) (service.BaiduNetdiskUploadJob, error) {
	return scanBaiduBatchJob(tx.QueryRowContext(ctx, `SELECT `+baiduBatchJobColumns+` FROM request_audit_upload_jobs AS j WHERE j.id=$1 FOR UPDATE OF j`, jobID))
}

func lockAndLoadBaiduUploadJobItems(ctx context.Context, tx *sql.Tx, jobID int64) ([]service.BaiduNetdiskUploadItem, error) {
	rows, err := tx.QueryContext(ctx, `SELECT `+baiduUploadItemColumns+` FROM request_audit_upload_items WHERE job_id=$1 ORDER BY id FOR UPDATE`, jobID)
	if err != nil {
		return nil, err
	}
	return scanBaiduUploadItems(rows)
}

func hasBaiduPackagingLeaseOwnership(job service.BaiduNetdiskUploadJob, owner string) bool {
	return job.Status == service.BaiduUploadJobPackaging && job.LeaseOwner == owner && job.LeaseUntil != nil
}

func normalizeBaiduBatchArtifact(artifact service.BaiduNetdiskUploadArtifact) (service.BaiduNetdiskUploadArtifact, error) {
	artifact.LocalPath = strings.TrimSpace(artifact.LocalPath)
	artifact.RemotePath = strings.TrimSpace(strings.ReplaceAll(artifact.RemotePath, `\`, "/"))
	artifact.SHA256 = strings.ToLower(strings.TrimSpace(artifact.SHA256))
	if artifact.LocalPath == "" || !filepath.IsAbs(artifact.LocalPath) {
		return service.BaiduNetdiskUploadArtifact{}, errors.New("packaging artifact local path must be absolute")
	}
	if artifact.RemotePath == "" || path.Clean(artifact.RemotePath) != artifact.RemotePath || !strings.HasPrefix(artifact.RemotePath, "/apps/") {
		return service.BaiduNetdiskUploadArtifact{}, errors.New("packaging artifact remote path is invalid")
	}
	digest, err := hex.DecodeString(artifact.SHA256)
	if err != nil || len(digest) != 32 {
		return service.BaiduNetdiskUploadArtifact{}, errors.New("packaging artifact sha256 is invalid")
	}
	if artifact.Size <= 0 {
		return service.BaiduNetdiskUploadArtifact{}, errors.New("packaging artifact size must be positive")
	}
	return artifact, nil
}

func sumBaiduSourceBytes(items []service.BaiduNetdiskUploadItem) (int64, bool) {
	var total int64
	for index := range items {
		if items[index].SourceSize < 0 || items[index].SourceSize > math.MaxInt64-total {
			return 0, false
		}
		total += items[index].SourceSize
	}
	return total, true
}

func timePointer(value time.Time) *time.Time {
	return &value
}
