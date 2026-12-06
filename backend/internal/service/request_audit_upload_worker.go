package service

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
)

type requestAuditSourceCleaner interface {
	DeleteFiles(context.Context, []requestaudit.FileIndex) (requestaudit.DeleteResult, error)
}

var (
	errBaiduBatchQuotaInsufficient = errors.New("baidu netdisk quota is insufficient")
	errBaiduBatchAccountStopped    = errors.New("baidu netdisk account is disabled or unauthorized")
	errBaiduBatchNeedsPackaging    = errors.New("baidu netdisk v2 upload artifact needs packaging")
	errBaiduBatchResourcePressure  = errors.New("baidu netdisk local archive resources are under pressure")
	errBaiduBatchJobLeaseLost      = errors.New("baidu netdisk upload job lease was lost")
)

type baiduBatchAccountState struct {
	mu       sync.Mutex
	token    string
	cancel   context.CancelFunc
	stopOnce sync.Once
}

type RequestAuditUploadWorker struct {
	accounts               BaiduNetdiskAccountRepository
	uploads                BaiduNetdiskUploadRepository
	packager               *RequestAuditUploadPackager
	client                 BaiduNetdiskUploadClient
	service                *BaiduNetdiskService
	cleaner                requestAuditSourceCleaner
	interval               time.Duration
	partSize               int64
	maxRetry               int
	retryBase              time.Duration
	retryMax               time.Duration
	leaseDuration          time.Duration
	releaseTimeout         time.Duration
	resources              *RequestAuditUploadResourceGuard
	uploadConcurrency      int
	compressionConcurrency int
	batchLimits            BaiduNetdiskUploadBatchLimits
	uploadSlots            chan struct{}
	compressionSlots       chan struct{}
	resourceMu             sync.Mutex
	reservedArchiveBytes   int64
	owner                  string
	now                    func() time.Time
	cancel                 context.CancelFunc
	done                   chan struct{}
	startOnce              sync.Once
	stopOnce               sync.Once
	ownerOnce              sync.Once
	leaseSequence          atomic.Uint64
	uploadRoot             string
	rootOnce               sync.Once
	rootErr                error
	runtimeSettings        *BaiduNetdiskRuntimeSettingsService
	runMu                  sync.Mutex
	uploadBufferBudget     int64
}

func NewRequestAuditUploadWorker(accounts BaiduNetdiskAccountRepository, uploads BaiduNetdiskUploadRepository, packager *RequestAuditUploadPackager, client BaiduNetdiskUploadClient, accountService *BaiduNetdiskService, cleaner requestAuditSourceCleaner, cfg *config.Config, runtimeSettings ...*BaiduNetdiskRuntimeSettingsService) *RequestAuditUploadWorker {
	interval, partSize, maxRetry := 5*time.Second, int64(4<<20), 5
	if cfg != nil {
		if cfg.BaiduNetdisk.ScanIntervalSeconds > 0 {
			interval = time.Duration(cfg.BaiduNetdisk.ScanIntervalSeconds) * time.Second
		}
		partSize, maxRetry = cfg.BaiduNetdisk.PartSizeBytes, cfg.BaiduNetdisk.MaxRetries
	}
	uploadRoot := "data/request-audit-upload"
	if cfg != nil && strings.TrimSpace(cfg.BaiduNetdisk.LocalRootDir) != "" {
		uploadRoot = cfg.BaiduNetdisk.LocalRootDir
	} else if packager != nil && strings.TrimSpace(packager.uploadRoot) != "" {
		uploadRoot = packager.uploadRoot
	}
	if absoluteRoot, err := filepath.Abs(filepath.Clean(uploadRoot)); err == nil {
		uploadRoot = absoluteRoot
	}
	if packager != nil {
		packager.uploadRoot = uploadRoot
	}
	worker := &RequestAuditUploadWorker{
		accounts:       accounts,
		uploads:        uploads,
		packager:       packager,
		client:         client,
		service:        accountService,
		cleaner:        cleaner,
		interval:       interval,
		partSize:       partSize,
		maxRetry:       maxRetry,
		retryBase:      30 * time.Second,
		retryMax:       30 * time.Minute,
		leaseDuration:  15 * time.Minute,
		releaseTimeout: 5 * time.Second,
		now:            time.Now,
		done:           make(chan struct{}),
		batchLimits:    NormalizeBaiduNetdiskBatchLimits(BaiduNetdiskUploadBatchLimits{}),
		uploadRoot:     uploadRoot,
	}
	if len(runtimeSettings) > 0 {
		worker.runtimeSettings = runtimeSettings[0]
	}
	if cfg != nil && cfg.BaiduNetdisk.LocalArchiveMaxBytes > 0 {
		worker.resources = NewRequestAuditUploadResourceGuard(uploadRoot, cfg.BaiduNetdisk.LocalArchiveMaxBytes)
		worker.uploadConcurrency = cfg.BaiduNetdisk.AccountConcurrency
		if worker.uploadConcurrency < 1 {
			worker.uploadConcurrency = 1
		}
		worker.compressionConcurrency = cfg.BaiduNetdisk.CompressionConcurrency
		worker.batchLimits = NormalizeBaiduNetdiskBatchLimits(BaiduNetdiskUploadBatchLimits{MaxFiles: cfg.BaiduNetdisk.BatchMaxFiles, MaxSourceBytes: cfg.BaiduNetdisk.BatchMaxSourceBytes, ArchiveVersion: 2})
		worker.uploadSlots = make(chan struct{}, effectiveUploadBufferSlots(cfg.BaiduNetdisk.UploadBufferBudgetBytes, worker.partSize))
		worker.uploadBufferBudget = cfg.BaiduNetdisk.UploadBufferBudgetBytes
		if cfg.BaiduNetdisk.CompressionConcurrency > 0 {
			worker.compressionSlots = make(chan struct{}, cfg.BaiduNetdisk.CompressionConcurrency)
		}
	}
	return worker
}

func (w *RequestAuditUploadWorker) Start() {
	if w == nil {
		return
	}
	w.startOnce.Do(func() {
		if err := w.prepareUploadRoot(); err != nil {
			slog.Error("baidu netdisk upload worker root preparation failed", "error", err)
			close(w.done)
			return
		}
		ctx, cancel := context.WithCancel(context.Background())
		w.cancel = cancel
		go func() {
			defer close(w.done)
			ticker := time.NewTicker(w.interval)
			defer ticker.Stop()
			for {
				if err := w.RunOnce(ctx); err != nil {
					slog.Warn("baidu netdisk upload worker iteration failed", "error", err)
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	})
}

func (w *RequestAuditUploadWorker) Stop(ctx context.Context) error {
	if w == nil {
		return nil
	}
	w.stopOnce.Do(func() {
		if w.cancel != nil {
			w.cancel()
		} else {
			select {
			case <-w.done:
			default:
				close(w.done)
			}
		}
	})
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *RequestAuditUploadWorker) RunOnce(ctx context.Context) error {
	if w == nil || w.accounts == nil || w.uploads == nil || w.packager == nil || w.client == nil || w.service == nil || w.cleaner == nil {
		return errors.New("baidu netdisk upload worker is unavailable")
	}
	w.runMu.Lock()
	defer w.runMu.Unlock()
	if err := w.prepareUploadRoot(); err != nil {
		return err
	}
	if err := w.runCleanupMaintenance(ctx); err != nil {
		return err
	}
	accounts, err := w.accounts.List(ctx)
	if err != nil {
		return err
	}
	if err := w.applyRuntimeSettings(ctx, accounts); err != nil {
		return err
	}
	var wg sync.WaitGroup
	var firstErr error
	var errMu sync.Mutex
	for _, account := range accounts {
		if !account.Enabled || account.Status != BaiduNetdiskStatusAuthorized {
			continue
		}
		account := account
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.processAccount(ctx, account); err != nil {
				slog.Warn("baidu netdisk account upload failed", "account_id", account.ID, "error", err)
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
			}
		}()
	}
	wg.Wait()
	return errors.Join(firstErr, w.runCleanupMaintenance(ctx))
}

func (w *RequestAuditUploadWorker) applyRuntimeSettings(ctx context.Context, accounts []BaiduNetdiskAccount) error {
	if w.runtimeSettings == nil {
		return nil
	}
	settings, err := w.runtimeSettings.Snapshot(ctx)
	if err != nil {
		return err
	}
	w.resources = NewRequestAuditUploadResourceGuard(w.uploadRoot, settings.LocalArchiveMaxBytes)
	w.compressionConcurrency = settings.CompressionConcurrency
	w.compressionSlots = make(chan struct{}, settings.CompressionConcurrency)
	w.uploadBufferBudget = settings.UploadBufferBudgetBytes
	maxPartSize := BaiduNetdiskDefaultPartSizeBytes
	for _, account := range accounts {
		if account.PartSizeBytes > maxPartSize {
			maxPartSize = account.PartSizeBytes
		}
	}
	w.uploadSlots = make(chan struct{}, effectiveUploadBufferSlots(settings.UploadBufferBudgetBytes, maxPartSize))
	return nil
}

func (w *RequestAuditUploadWorker) accountUploadConcurrency(account BaiduNetdiskAccount) int {
	if account.UploadConcurrency >= 1 && account.UploadConcurrency <= 30 {
		return account.UploadConcurrency
	}
	if w.uploadConcurrency > 0 {
		return w.uploadConcurrency
	}
	return BaiduNetdiskDefaultUploadConcurrency
}

func (w *RequestAuditUploadWorker) accountPartSize(account BaiduNetdiskAccount) int64 {
	switch account.PartSizeBytes {
	case 4 << 20, 8 << 20, 16 << 20:
		return account.PartSizeBytes
	}
	if w.partSize > 0 {
		return w.partSize
	}
	return BaiduNetdiskDefaultPartSizeBytes
}

func (w *RequestAuditUploadWorker) partSizeForAccount(ctx context.Context, accountID int64) int64 {
	if w.accounts != nil && accountID > 0 {
		if account, err := w.accounts.Get(ctx, accountID); err == nil {
			return w.accountPartSize(account)
		}
	}
	return w.accountPartSize(BaiduNetdiskAccount{})
}

func (w *RequestAuditUploadWorker) runCleanupMaintenance(ctx context.Context) error {
	completions, ok := w.uploads.(BaiduNetdiskUploadCompletionRepository)
	if !ok {
		return errors.New("baidu netdisk upload completion repository is unavailable")
	}
	cleanups, ok := w.uploads.(BaiduNetdiskCleanupRepository)
	if !ok {
		return errors.New("baidu netdisk cleanup repository is unavailable")
	}
	if err := w.recoverCompletedUploads(ctx, completions); err != nil {
		return err
	}
	if err := w.processPendingCleanup(ctx, cleanups); err != nil {
		return err
	}
	return w.reconcileCompletedArchives(ctx, cleanups)
}

func (w *RequestAuditUploadWorker) recoverCompletedUploads(ctx context.Context, completions BaiduNetdiskUploadCompletionRepository) error {
	jobs, err := completions.ListCompletedUploadsForRecovery(ctx, 200)
	if err != nil {
		return err
	}
	for _, job := range jobs {
		if _, _, err := completions.RecoverCompletedUpload(ctx, job.ID); err != nil {
			return err
		}
	}
	return nil
}

func (w *RequestAuditUploadWorker) processPendingCleanup(ctx context.Context, cleanups BaiduNetdiskCleanupRepository) error {
	owner := w.leaseOwner()
	now := w.currentTime()
	items, err := cleanups.ClaimPendingCleanup(ctx, owner, now, now.Add(w.accountLeaseDuration()), 200)
	if err != nil {
		return err
	}
	for _, item := range items {
		var index requestaudit.FileIndex
		var deleteErr error
		if w.packager == nil || w.packager.audits == nil || item.SourceAuditFileID <= 0 {
			deleteErr = errors.New("source audit index is unavailable for cleanup")
		} else {
			index, deleteErr = w.packager.audits.GetByID(ctx, item.SourceAuditFileID)
			if errors.Is(deleteErr, sql.ErrNoRows) {
				if _, err := cleanups.CompleteCleanup(ctx, item.ID, owner, w.currentTime()); err != nil {
					return err
				}
				continue
			}
			if deleteErr == nil {
				if strings.TrimSpace(index.StorageNodeID) == "" {
					index.StorageNodeID = strings.TrimSpace(index.NodeID)
				}
				if strings.TrimSpace(index.StorageVolumeID) == "" {
					index.StorageVolumeID = "default"
				}
			}
		}
		if deleteErr == nil {
			_, deleteErr = w.cleaner.DeleteFiles(ctx, []requestaudit.FileIndex{index})
		}
		if deleteErr != nil {
			nextRetry := w.currentTime().Add(w.retryDelay(item.CleanupAttempts + 1))
			updated, failErr := cleanups.FailCleanup(ctx, item.ID, owner, deleteErr.Error(), nextRetry)
			if failErr != nil {
				return failErr
			}
			if updated {
				slog.Warn("baidu netdisk audit source cleanup failed", "item_id", item.ID, "error", deleteErr)
			}
			continue
		}
		if _, err := cleanups.CompleteCleanup(ctx, item.ID, owner, w.currentTime()); err != nil {
			return err
		}
	}
	return nil
}

func (w *RequestAuditUploadWorker) reconcileCompletedArchives(ctx context.Context, cleanups BaiduNetdiskCleanupRepository) error {
	jobs, err := cleanups.ListCompletedArchives(ctx, 200)
	if err != nil {
		return err
	}
	var reconcileErr error
	for _, job := range jobs {
		if job.CleanupStatus != BaiduCleanupCompleted {
			continue
		}
		localPath := strings.TrimSpace(job.LocalPath)
		if localPath == "" {
			continue
		}
		if err := w.removeUploadArchive(localPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			slog.Warn("baidu netdisk completed archive cleanup failed", "job_id", job.ID, "error", err)
			reconcileErr = errors.Join(reconcileErr, err)
			continue
		}
		if _, err := cleanups.ClearCompletedArchive(ctx, job.ID, job.LocalPath); err != nil {
			reconcileErr = errors.Join(reconcileErr, err)
		}
	}
	return reconcileErr
}

func (w *RequestAuditUploadWorker) processAccount(ctx context.Context, account BaiduNetdiskAccount) (retErr error) {
	if w.batchPipelineEnabled() {
		return w.processAccountBatches(ctx, account)
	}
	return w.processAccountLegacy(ctx, account)
}

func (w *RequestAuditUploadWorker) processAccountLegacy(ctx context.Context, account BaiduNetdiskAccount) (retErr error) {
	current, err := w.accounts.Get(ctx, account.ID)
	if err != nil {
		return err
	}
	if !current.Enabled || current.Status != BaiduNetdiskStatusAuthorized {
		return nil
	}
	account = current
	partSize := w.accountPartSize(account)
	accountLeases, ok := w.accounts.(BaiduNetdiskAccountLeaseRepository)
	if !ok {
		return errors.New("baidu netdisk account lease repository is unavailable")
	}
	jobLeases, ok := w.uploads.(BaiduNetdiskUploadLeaseRepository)
	if !ok {
		return errors.New("baidu netdisk upload lease repository is unavailable")
	}
	completions, ok := w.uploads.(BaiduNetdiskUploadCompletionRepository)
	if !ok {
		return errors.New("baidu netdisk upload completion repository is unavailable")
	}
	// Refresh before taking the worker lease because token refresh uses the same
	// account-level lease column with its own short-lived owner.
	if err := w.service.RefreshIfNeeded(ctx, account.ID); err != nil {
		return err
	}
	owner := w.leaseOwner()
	now := w.currentTime()
	claimed, err := accountLeases.ClaimAccountLease(ctx, account.ID, owner, now.Add(w.accountLeaseDuration()))
	if err != nil {
		return err
	}
	if !claimed {
		return nil
	}
	workCtx, cancelWork := context.WithCancel(ctx)
	renewErr := make(chan error, 1)
	renewDone := make(chan struct{})
	go w.renewAccountLease(workCtx, cancelWork, accountLeases, account.ID, owner, renewErr, renewDone)
	defer func() {
		cancelWork()
		<-renewDone
		select {
		case err := <-renewErr:
			if retErr == nil || errors.Is(retErr, context.Canceled) {
				retErr = err
			}
		default:
		}
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.accountLeaseReleaseTimeout())
		defer cancel()
		if err := accountLeases.ReleaseAccountLease(releaseCtx, account.ID, owner); err != nil && retErr == nil {
			retErr = err
		}
	}()

	current, err = w.accounts.Get(workCtx, account.ID)
	if err != nil {
		return err
	}
	if !current.Enabled || current.Status != BaiduNetdiskStatusAuthorized {
		return nil
	}
	token, err := w.service.GetAccessTokenForOwner(workCtx, account.ID, owner)
	if err != nil {
		return err
	}
	itemStatuses := []BaiduNetdiskUploadItemStatus{BaiduUploadItemPending, BaiduUploadItemPackaged, BaiduUploadItemFailed, BaiduUploadItemPaused}
	items := make([]BaiduNetdiskUploadItem, 0, 50)
	if pager, ok := w.uploads.(BaiduNetdiskUploadItemPageRepository); ok {
		afterID := int64(0)
		for {
			page, pageErr := pager.ListItemsAfterID(workCtx, account.ID, afterID, itemStatuses, 50)
			if pageErr != nil {
				return pageErr
			}
			if len(page) == 0 {
				break
			}
			items = append(items, page...)
			lastID := page[len(page)-1].ID
			if lastID <= afterID {
				return errors.New("baidu upload item pagination did not advance")
			}
			afterID = lastID
			if len(page) < 50 {
				break
			}
		}
	} else {
		var listErr error
		items, listErr = w.uploads.ListItems(workCtx, account.ID, itemStatuses, 50)
		if listErr != nil {
			return listErr
		}
	}
	resourceSnapshot := RequestAuditUploadResourceSnapshot{}
	resourceSnapshotErr := error(nil)
	if w.resources != nil {
		resourceSnapshot, resourceSnapshotErr = w.resources.Snapshot(workCtx, w.uploads, account.ID)
		if resourceSnapshotErr != nil {
			slog.Warn("baidu netdisk upload resource snapshot unavailable; deferring new packaging", "account_id", account.ID, "error", resourceSnapshotErr)
		}
	}
	groupEnabled := map[int64]bool(nil)
	if w.packager.groups != nil {
		groups, groupErr := w.packager.groups.List(workCtx)
		if groupErr != nil {
			return groupErr
		}
		groupEnabled = make(map[int64]bool, len(groups))
		for _, group := range groups {
			groupEnabled[group.ID] = group.Enabled
		}
	}
	for _, item := range items {
		if groupEnabled != nil && !groupEnabled[item.ModelGroupID] {
			continue
		}
		now = w.currentTime()
		if w.retryLimitReached(item.Attempts) || !w.retryDue(item.UpdatedAt, item.Attempts, now) {
			continue
		}
		// Re-read the gate before every network operation. Disabling an account
		// therefore pauses new work without deleting its queue or token.
		current, err := w.accounts.Get(workCtx, account.ID)
		if err != nil {
			return err
		}
		if !current.Enabled || current.Status != BaiduNetdiskStatusAuthorized {
			return nil
		}
		job, processJob, needsPackaging, err := w.selectUploadJob(workCtx, item)
		if err != nil {
			return err
		}
		itemExpectedStatus := item.Status
		if needsPackaging {
			if w.resources != nil {
				if resourceSnapshotErr != nil {
					continue
				}
				expectedArchiveBytes := estimatedLocalArchiveBytes(item.SourceSize)
				if reason := w.resources.Reason(resourceSnapshot.UsedArchiveBytes, expectedArchiveBytes, resourceSnapshot.FreeBytes); reason != pressureNone {
					slog.Warn("baidu netdisk upload packaging paused by resource pressure", "account_id", account.ID, "reason", reason, "used_archive_bytes", resourceSnapshot.UsedArchiveBytes, "expected_archive_bytes", expectedArchiveBytes, "free_bytes", resourceSnapshot.FreeBytes)
					continue
				}
			}
			packagingJob := job
			job, err = w.packager.PackItem(workCtx, item)
			if err != nil {
				if packagingJob.ID > 0 && packagingJob.Status == BaiduUploadJobPackaging {
					failedJob := packagingJob
					failedJob.Status = BaiduUploadJobFailed
					failedJob.LeaseOwner = ""
					failedJob.LeaseUntil = nil
					failedJob.LastError = err.Error()
					if _, updateErr := w.uploads.UpdateJob(workCtx, failedJob, packagingJob.Status); updateErr != nil {
						return updateErr
					}
				}
				expectedItemStatus := item.Status
				item.Attempts++
				item.LastError = err.Error()
				item.Status = BaiduUploadItemFailed
				item.UpdatedAt = now
				if _, updateErr := w.uploads.UpdateItem(workCtx, item, expectedItemStatus); updateErr != nil {
					return updateErr
				}
				continue
			}
			if w.resources != nil && job.Size > 0 && job.Size <= math.MaxInt64-resourceSnapshot.UsedArchiveBytes {
				resourceSnapshot.UsedArchiveBytes += job.Size
				if resourceSnapshot.FreeBytes <= job.Size {
					resourceSnapshot.FreeBytes = 0
				} else {
					resourceSnapshot.FreeBytes -= job.Size
				}
			}
			itemExpectedStatus = BaiduUploadItemPackaged
			processJob = true
		}
		if !processJob {
			continue
		}
		current, err = w.accounts.Get(workCtx, account.ID)
		if err != nil {
			return err
		}
		if !current.Enabled || current.Status != BaiduNetdiskStatusAuthorized {
			return nil
		}
		if job.Status == BaiduUploadJobCompleted {
			if _, _, recoverErr := completions.RecoverCompletedUpload(workCtx, job.ID); recoverErr != nil {
				return recoverErr
			}
			continue
		}
		if (job.Status != BaiduUploadJobUploading && w.retryLimitReached(job.Attempts)) || (job.Status == BaiduUploadJobFailed && !w.retryDue(job.UpdatedAt, job.Attempts, now)) {
			continue
		}
		claimedJob, claimed, claimErr := jobLeases.ClaimJobLease(workCtx, job.ID, owner, now.Add(w.accountLeaseDuration()), w.attemptLimit())
		if claimErr != nil {
			return claimErr
		}
		if !claimed {
			continue
		}
		job = claimedJob
		authFailure := false
		uploadResult, uploadErr := w.client.Upload(workCtx, token, job, partSize)
		if isBaiduUnauthorizedError(uploadErr) {
			authFailure = true
			if refreshErr := w.service.ForceRefresh(workCtx, account.ID, owner); refreshErr != nil {
				uploadErr = refreshErr
			} else {
				reclaimed, reclaimErr := accountLeases.ClaimAccountLease(workCtx, account.ID, owner, w.currentTime().Add(w.accountLeaseDuration()))
				if reclaimErr != nil {
					uploadErr = reclaimErr
				} else if !reclaimed {
					uploadErr = errors.New("account lease was lost after token refresh")
				} else if refreshedToken, tokenErr := w.service.GetAccessToken(workCtx, account.ID); tokenErr != nil {
					uploadErr = tokenErr
				} else if current, gateErr := w.accounts.Get(workCtx, account.ID); gateErr != nil {
					uploadErr = gateErr
				} else if !current.Enabled || current.Status != BaiduNetdiskStatusAuthorized {
					uploadErr = errors.New("account became unavailable after token refresh")
				} else {
					token = refreshedToken
					uploadResult, uploadErr = w.client.Upload(workCtx, token, job, partSize)
					if isBaiduUnauthorizedError(uploadErr) {
						authFailure = true
					}
				}
			}
		}
		if uploadResult.UploadID != "" {
			job.UploadID = uploadResult.UploadID
		}
		if uploadErr != nil {
			finishCtx, finishCancel := w.finalizationContext(ctx)
			if authFailure || isBaiduUnauthorizedError(uploadErr) {
				_ = w.accounts.SetStatus(finishCtx, account.ID, BaiduNetdiskStatusReauth, "baidu rejected refreshed access token")
			}
			accountPaused := isBaiduAccountPauseError(uploadErr)
			if accountPaused {
				_ = w.accounts.SetEnabled(finishCtx, account.ID, false)
				_ = w.accounts.SetStatus(finishCtx, account.ID, BaiduNetdiskStatusAuthorized, uploadErr.Error())
			}
			if errors.Is(uploadErr, ErrBaiduNetdiskAccountUnavailable) || authFailure || accountPaused || (errors.Is(uploadErr, context.Canceled) && workCtx.Err() != nil) {
				pauseErr := w.requeueLeasedJob(finishCtx, job, item, itemExpectedStatus, owner, uploadErr.Error())
				finishCancel()
				if pauseErr != nil {
					return pauseErr
				}
				continue
			}
			job.LastError = uploadErr.Error()
			job.Status = BaiduUploadJobFailed
			if !isRetryableBaiduUploadError(uploadErr) {
				job.Attempts = w.attemptLimit()
			}
			job.LeaseOwner = ""
			job.LeaseUntil = nil
			updated, updateErr := jobLeases.UpdateLeasedJob(finishCtx, job, BaiduUploadJobUploading, owner)
			if updateErr != nil {
				finishCancel()
				return updateErr
			}
			if !updated {
				finishCancel()
				continue
			}
			item.Attempts = job.Attempts
			item.LastError = uploadErr.Error()
			item.Status = BaiduUploadItemFailed
			item.UpdatedAt = now
			_, updateErr = w.uploads.UpdateItem(finishCtx, item, itemExpectedStatus)
			finishCancel()
			if updateErr != nil {
				return updateErr
			}
			continue
		}
		job.Status = BaiduUploadJobCompleted
		job.LastError = ""
		job.LeaseOwner = ""
		job.LeaseUntil = nil
		finishCtx, finishCancel := w.finalizationContext(ctx)
		_, completed, err := completions.CompleteLeasedUpload(finishCtx, job, owner)
		finishCancel()
		if err != nil {
			return err
		}
		if !completed {
			continue
		}
	}
	return nil
}

func (w *RequestAuditUploadWorker) batchPipelineEnabled() bool {
	if w == nil || w.packager == nil || w.service == nil {
		return false
	}
	_, planning := w.uploads.(BaiduNetdiskUploadBatchPlanningRepository)
	_, packaging := w.uploads.(BaiduNetdiskPackagingLeaseRepository)
	_, queue := w.uploads.(BaiduNetdiskUploadQueueRepository)
	_, completion := w.uploads.(BaiduNetdiskUploadCompletionRepository)
	_, renewer := w.uploads.(BaiduNetdiskUploadJobLeaseRenewer)
	return planning && packaging && queue && completion && renewer
}

func (w *RequestAuditUploadWorker) processAccountBatches(ctx context.Context, account BaiduNetdiskAccount) (retErr error) {
	planning := w.uploads.(BaiduNetdiskUploadBatchPlanningRepository)
	packaging := w.uploads.(BaiduNetdiskPackagingLeaseRepository)
	queue := w.uploads.(BaiduNetdiskUploadQueueRepository)
	completions := w.uploads.(BaiduNetdiskUploadCompletionRepository)
	accountLeases, ok := w.accounts.(BaiduNetdiskAccountLeaseRepository)
	if !ok {
		return errors.New("baidu netdisk account lease repository is unavailable")
	}
	current, err := w.accounts.Get(ctx, account.ID)
	if err != nil {
		return err
	}
	if !current.Enabled || current.Status != BaiduNetdiskStatusAuthorized {
		return nil
	}
	owner := w.leaseOwner()
	claimed, err := accountLeases.ClaimAccountLease(ctx, account.ID, owner, w.currentTime().Add(w.accountLeaseDuration()))
	if err != nil || !claimed {
		return err
	}
	workCtx, cancelWork := context.WithCancel(ctx)
	renewErr := make(chan error, 1)
	renewDone := make(chan struct{})
	go w.renewAccountLease(workCtx, cancelWork, accountLeases, account.ID, owner, renewErr, renewDone)
	defer func() {
		cancelWork()
		<-renewDone
		select {
		case err := <-renewErr:
			if retErr == nil || errors.Is(retErr, context.Canceled) {
				retErr = err
			}
		default:
		}
		releaseCtx, releaseCancel := context.WithTimeout(context.WithoutCancel(ctx), w.accountLeaseReleaseTimeout())
		defer releaseCancel()
		if err := accountLeases.ReleaseAccountLease(releaseCtx, account.ID, owner); err != nil && retErr == nil {
			retErr = err
		}
	}()

	token, err := w.service.GetAccessTokenForOwner(workCtx, account.ID, owner)
	if err != nil {
		return err
	}
	account, err = w.accounts.Get(workCtx, account.ID)
	if err != nil {
		return err
	}
	profile, profileErr := w.service.RefreshProfileForOwner(workCtx, account.ID, owner)
	if profileErr != nil {
		if isBaiduUnauthorizedError(profileErr) {
			return profileErr
		}
		slog.Warn("baidu netdisk quota refresh failed; using last snapshot", "account_id", account.ID, "error", profileErr)
		profile.UID = account.UID
		profile.QuotaTotal = account.QuotaTotal
		profile.QuotaUsed = account.QuotaUsed
	}
	quota := NewBaiduNetdiskQuotaReservation(profile.QuotaTotal, profile.QuotaUsed, 16<<20)
	accountState := &baiduBatchAccountState{token: token, cancel: cancelWork}
	limits := NormalizeBaiduNetdiskBatchLimits(w.batchLimits)
	if limits.ArchiveVersion != 2 {
		limits.ArchiveVersion = 2
	}
	uploadConcurrency := w.accountUploadConcurrency(account)
	partSize := w.accountPartSize(account)
	for round := 0; round < 200 && workCtx.Err() == nil; round++ {
		available, gateErr := w.batchAccountAvailable(workCtx, account.ID)
		if gateErr != nil {
			return gateErr
		}
		if !available {
			return nil
		}

		jobs := make([]BaiduNetdiskUploadJob, 0, uploadConcurrency)
		quotaBlocked := false
		for len(jobs) < uploadConcurrency {
			job, claimedJob, claimErr := queue.ClaimNextUploadJob(workCtx, account.ID, owner, w.currentTime(), w.currentTime().Add(w.accountLeaseDuration()), w.attemptLimit())
			if claimErr != nil {
				return claimErr
			}
			if !claimedJob {
				break
			}
			if !quota.Reserve(job.Size) {
				if probe, ok := w.client.(BaiduNetdiskExistingUploadProbe); ok {
					result, exists, probeErr := probe.ProbeExisting(workCtx, accountState.currentToken(), job, partSize)
					if probeErr != nil {
						finishCtx, finishCancel := w.finalizationContext(workCtx)
						_, _, requeueErr := queue.RequeueLeasedUpload(finishCtx, job.ID, owner, probeErr.Error(), job.AttemptCharged)
						finishCancel()
						return errors.Join(probeErr, requeueErr)
					}
					if exists && result.AlreadyExists {
						job.Status = BaiduUploadJobCompleted
						job.LastError = ""
						finishCtx, finishCancel := w.finalizationContext(workCtx)
						_, applied, completeErr := completions.CompleteLeasedUpload(finishCtx, job, owner)
						finishCancel()
						if completeErr != nil {
							return completeErr
						}
						if !applied {
							return errors.New("baidu netdisk existing remote completion lost its job lease")
						}
						continue
					}
				}
				finishCtx, finishCancel := w.finalizationContext(workCtx)
				_, applied, requeueErr := queue.RequeueLeasedUpload(finishCtx, job.ID, owner, errBaiduBatchQuotaInsufficient.Error(), job.AttemptCharged)
				finishCancel()
				if requeueErr != nil {
					return requeueErr
				}
				if !applied {
					return errors.New("baidu netdisk quota requeue lost its job lease")
				}
				quotaBlocked = true
				break
			}
			jobs = append(jobs, job)
		}
		if len(jobs) > 0 {
			var group sync.WaitGroup
			uploadErrs := make(chan error, len(jobs))
			for _, job := range jobs {
				job := job
				group.Add(1)
				go func() {
					defer group.Done()
					if err := w.uploadBatchJob(workCtx, job, owner, accountState, quota, queue, completions); err != nil {
						uploadErrs <- err
					}
				}()
			}
			group.Wait()
			close(uploadErrs)
			for uploadErr := range uploadErrs {
				if errors.Is(uploadErr, errBaiduBatchAccountStopped) || errors.Is(uploadErr, errBaiduBatchNeedsPackaging) || isBaiduUnauthorizedError(uploadErr) || isBaiduReauthorizationError(uploadErr) {
					continue
				}
				if retErr == nil {
					retErr = uploadErr
				}
			}
			if retErr != nil {
				return retErr
			}
			if !quotaBlocked {
				continue
			}
		}
		if quotaBlocked {
			break
		}

		packaged, packageErr := w.packageNextBatch(workCtx, account.ID, owner, packaging)
		if packageErr != nil {
			if errors.Is(packageErr, errBaiduBatchAccountStopped) {
				return nil
			}
			if errors.Is(packageErr, errBaiduBatchResourcePressure) {
				break
			}
			return packageErr
		}
		if packaged {
			continue
		}

		planningLimits, canPlan, resourceErr := w.availableBatchLimits(workCtx, limits)
		if resourceErr != nil {
			return resourceErr
		}
		if !canPlan {
			break
		}
		_, planned, planErr := planning.PlanNextBatch(workCtx, account.ID, owner, w.currentTime(), planningLimits)
		if planErr != nil {
			return planErr
		}
		if !planned {
			break
		}
		if _, packageErr := w.packageNextBatch(workCtx, account.ID, owner, packaging); packageErr != nil {
			if errors.Is(packageErr, errBaiduBatchAccountStopped) {
				return nil
			}
			if errors.Is(packageErr, errBaiduBatchResourcePressure) {
				break
			}
			return packageErr
		}
	}
	return retErr
}

func (w *RequestAuditUploadWorker) availableBatchLimits(ctx context.Context, configured BaiduNetdiskUploadBatchLimits) (BaiduNetdiskUploadBatchLimits, bool, error) {
	limits := NormalizeBaiduNetdiskBatchLimits(configured)
	if w.resources == nil {
		return limits, true, nil
	}
	snapshot, err := w.resources.Snapshot(ctx, w.uploads, 0)
	if err != nil {
		return limits, false, err
	}
	available := w.resources.localArchiveMaxBytes - snapshot.UsedArchiveBytes
	filesystemAvailable := snapshot.FreeBytes - w.resources.minimumFreeBytes
	if filesystemAvailable < available {
		available = filesystemAvailable
	}
	const archiveOverhead = int64(64 << 10)
	if available <= archiveOverhead {
		return limits, false, nil
	}
	maxSourceBytes := available - archiveOverhead
	if maxSourceBytes < limits.MaxSourceBytes {
		limits.MaxSourceBytes = maxSourceBytes
	}
	return limits, limits.MaxSourceBytes > 0, nil
}

func (w *RequestAuditUploadWorker) packageNextBatch(ctx context.Context, accountID int64, owner string, packaging BaiduNetdiskPackagingLeaseRepository) (processed bool, retErr error) {
	batch, claimed, err := packaging.ClaimNextPackagingJob(ctx, accountID, owner, w.currentTime(), w.currentTime().Add(w.accountLeaseDuration()), w.attemptLimit())
	if err != nil || !claimed {
		return claimed, err
	}
	jobCtx, cancelJob := context.WithCancel(ctx)
	leaseCtx, cancelLease := context.WithCancel(context.WithoutCancel(ctx))
	renewErr := make(chan error, 1)
	renewDone := make(chan struct{})
	renewer, ok := w.uploads.(BaiduNetdiskUploadJobLeaseRenewer)
	if !ok {
		cancelLease()
		cancelJob()
		return true, errors.New("baidu netdisk upload job lease renewer is unavailable")
	}
	go w.renewJobLease(leaseCtx, cancelJob, renewer, batch.Job.ID, owner, renewErr, renewDone)
	packagingCompleted := false
	defer func() {
		cancelLease()
		cancelJob()
		<-renewDone
		select {
		case leaseErr := <-renewErr:
			if packagingCompleted && errors.Is(leaseErr, errBaiduBatchJobLeaseLost) {
				return
			}
			retErr = errors.Join(retErr, leaseErr)
		default:
		}
	}()
	releaseResources, pressureReason, resourceErr := w.reserveBatchPackagingResources(jobCtx, batch.Job.SourceBytes)
	if resourceErr != nil {
		return true, w.requeueBatchPackaging(ctx, packaging, batch.Job.ID, owner, resourceErr, batch.Job.AttemptCharged)
	}
	if pressureReason != pressureNone {
		pressureErr := fmt.Errorf("%w: %s", errBaiduBatchResourcePressure, pressureReason)
		return true, w.requeueBatchPackaging(ctx, packaging, batch.Job.ID, owner, pressureErr, batch.Job.AttemptCharged)
	}
	defer releaseResources()
	if w.compressionSlots != nil {
		select {
		case w.compressionSlots <- struct{}{}:
			defer func() { <-w.compressionSlots }()
		case <-jobCtx.Done():
			return true, w.requeueBatchPackaging(ctx, packaging, batch.Job.ID, owner, jobCtx.Err(), batch.Job.AttemptCharged)
		}
	}
	available, gateErr := w.batchAccountAvailable(jobCtx, accountID)
	if gateErr != nil {
		return true, w.requeueBatchPackaging(ctx, packaging, batch.Job.ID, owner, gateErr, batch.Job.AttemptCharged)
	}
	if !available {
		return true, w.requeueBatchPackaging(ctx, packaging, batch.Job.ID, owner, errBaiduBatchAccountStopped, batch.Job.AttemptCharged)
	}
	legacyPath := strings.TrimSpace(batch.Job.LocalPath)
	if legacyPath != "" {
		expectedPath, pathErr := baiduBatchArchivePath(w.packager.uploadRoot, batch.Job)
		if pathErr == nil && filepath.Clean(legacyPath) != filepath.Clean(expectedPath) {
			removeErr := w.removeUploadArchive(legacyPath)
			if errors.Is(removeErr, os.ErrNotExist) {
				removeErr = nil
			}
			if removeErr != nil {
				cause := fmt.Errorf("remove superseded legacy archive: %w", removeErr)
				return true, errors.Join(cause, w.requeueBatchPackaging(ctx, packaging, batch.Job.ID, owner, cause, batch.Job.AttemptCharged))
			}
		}
	}
	artifact, _, packErr := w.packager.PackBatchGuarded(jobCtx, batch, func(guardCtx context.Context) error {
		available, err := w.batchAccountAvailable(guardCtx, accountID)
		if err != nil {
			return err
		}
		if !available {
			return errBaiduBatchAccountStopped
		}
		return nil
	})
	if packErr != nil {
		if errors.Is(packErr, errBaiduBatchAccountStopped) || errors.Is(packErr, context.Canceled) {
			return true, w.requeueBatchPackaging(ctx, packaging, batch.Job.ID, owner, packErr, batch.Job.AttemptCharged)
		}
		return true, w.failBatchPackaging(ctx, packaging, batch.Job.ID, owner, packErr)
	}
	if jobCtx.Err() != nil {
		return true, w.requeueBatchPackaging(ctx, packaging, batch.Job.ID, owner, jobCtx.Err(), batch.Job.AttemptCharged)
	}
	available, gateErr = w.batchAccountAvailable(jobCtx, accountID)
	if gateErr != nil {
		return true, w.requeueBatchPackaging(ctx, packaging, batch.Job.ID, owner, gateErr, batch.Job.AttemptCharged)
	}
	if !available {
		return true, w.requeueBatchPackaging(ctx, packaging, batch.Job.ID, owner, errBaiduBatchAccountStopped, batch.Job.AttemptCharged)
	}
	finishCtx, finishCancel := w.finalizationContext(ctx)
	_, applied, completeErr := packaging.CompletePackaging(finishCtx, batch.Job.ID, owner, artifact)
	finishCancel()
	if completeErr != nil {
		return true, completeErr
	}
	if !applied {
		return true, errors.New("baidu netdisk packaging completion lost its job lease")
	}
	packagingCompleted = true
	return true, nil
}

func (w *RequestAuditUploadWorker) reserveBatchPackagingResources(ctx context.Context, sourceBytes int64) (func(), requestAuditUploadPressureReason, error) {
	if w.resources == nil {
		return func() {}, pressureNone, nil
	}
	expected := estimatedLocalArchiveBytes(sourceBytes)
	w.resourceMu.Lock()
	snapshot, err := w.resources.Snapshot(ctx, w.uploads, 0)
	if err != nil {
		w.resourceMu.Unlock()
		return func() {}, pressureNone, err
	}
	used := snapshot.UsedArchiveBytes
	if w.reservedArchiveBytes > math.MaxInt64-used {
		used = math.MaxInt64
	} else {
		used += w.reservedArchiveBytes
	}
	effectiveFree := snapshot.FreeBytes
	if w.reservedArchiveBytes >= effectiveFree {
		effectiveFree = 0
	} else {
		effectiveFree -= w.reservedArchiveBytes
	}
	reason := w.resources.Reason(used, expected, effectiveFree)
	if reason != pressureNone {
		w.resourceMu.Unlock()
		return func() {}, reason, nil
	}
	if expected > math.MaxInt64-w.reservedArchiveBytes {
		w.resourceMu.Unlock()
		return func() {}, pressureLocalArchiveLimit, nil
	}
	w.reservedArchiveBytes += expected
	w.resourceMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			w.resourceMu.Lock()
			if expected >= w.reservedArchiveBytes {
				w.reservedArchiveBytes = 0
			} else {
				w.reservedArchiveBytes -= expected
			}
			w.resourceMu.Unlock()
		})
	}, pressureNone, nil
}

func (w *RequestAuditUploadWorker) requeueBatchPackaging(ctx context.Context, packaging BaiduNetdiskPackagingLeaseRepository, jobID int64, owner string, cause error, refundAttempt bool) error {
	if cause == nil {
		cause = errors.New("baidu netdisk packaging was deferred")
	}
	finishCtx, finishCancel := w.finalizationContext(ctx)
	applied, requeueErr := packaging.RequeuePackaging(finishCtx, jobID, owner, cause.Error(), refundAttempt)
	finishCancel()
	if requeueErr == nil && !applied {
		requeueErr = errors.New("baidu netdisk packaging requeue lost its job lease")
	}
	return errors.Join(cause, requeueErr)
}

func (w *RequestAuditUploadWorker) uploadBatchJob(ctx context.Context, job BaiduNetdiskUploadJob, owner string, accountState *baiduBatchAccountState, quota *BaiduNetdiskQuotaReservation, queue BaiduNetdiskUploadQueueRepository, completions BaiduNetdiskUploadCompletionRepository) error {
	partSize := w.partSizeForAccount(ctx, job.AccountID)
	jobCtx, cancelJob := context.WithCancel(ctx)
	leaseCtx, cancelLease := context.WithCancel(context.WithoutCancel(ctx))
	renewErr := make(chan error, 1)
	renewDone := make(chan struct{})
	renewer, ok := w.uploads.(BaiduNetdiskUploadJobLeaseRenewer)
	if !ok {
		cancelLease()
		cancelJob()
		quota.Release(job.Size)
		return errors.New("baidu netdisk upload job lease renewer is unavailable")
	}
	go w.renewJobLease(leaseCtx, cancelJob, renewer, job.ID, owner, renewErr, renewDone)
	leaseStopped := false
	stopLease := func() {
		if leaseStopped {
			return
		}
		cancelLease()
		cancelJob()
		<-renewDone
		leaseStopped = true
	}
	defer stopLease()
	if job.ArchiveVersion >= 2 {
		valid, validationErr := w.validBaiduUploadArtifact(job)
		if validationErr != nil || !valid {
			quota.Release(job.Size)
			removeErr := w.removeUploadArchive(job.LocalPath)
			if errors.Is(removeErr, os.ErrNotExist) {
				removeErr = nil
			}
			if removeErr != nil {
				cause := errors.Join(errBaiduBatchNeedsPackaging, removeErr)
				finishCtx, finishCancel := w.finalizationContext(ctx)
				_, applied, failErr := queue.FailLeasedUpload(finishCtx, job.ID, owner, cause.Error(), true)
				finishCancel()
				if failErr == nil && !applied {
					failErr = errors.New("baidu netdisk artifact cleanup failure lost its job lease")
				}
				return errors.Join(cause, failErr)
			}
			finishCtx, finishCancel := w.finalizationContext(ctx)
			_, applied, requeueErr := queue.RequeueLeasedUploadForPackaging(finishCtx, job.ID, owner, errBaiduBatchNeedsPackaging.Error(), job.AttemptCharged)
			finishCancel()
			if requeueErr == nil && !applied {
				requeueErr = errors.New("baidu netdisk artifact rebuild lost its job lease")
			}
			return errors.Join(errBaiduBatchNeedsPackaging, removeErr, requeueErr)
		}
	}
	if w.uploadSlots != nil {
		select {
		case w.uploadSlots <- struct{}{}:
			defer func() { <-w.uploadSlots }()
		case <-jobCtx.Done():
			quota.Release(job.Size)
			finishCtx, finishCancel := w.finalizationContext(ctx)
			_, applied, requeueErr := queue.RequeueLeasedUpload(finishCtx, job.ID, owner, jobCtx.Err().Error(), job.AttemptCharged)
			finishCancel()
			if requeueErr != nil {
				return errors.Join(jobCtx.Err(), requeueErr)
			}
			if !applied {
				return errors.Join(jobCtx.Err(), errors.New("baidu netdisk upload-slot requeue lost its job lease"))
			}
			return jobCtx.Err()
		}
	}
	token := accountState.currentToken()
	available, uploadErr := w.batchAccountAvailable(jobCtx, job.AccountID)
	if uploadErr == nil && !available {
		uploadErr = errBaiduBatchAccountStopped
	}
	result := BaiduNetdiskUploadResult{}
	if uploadErr == nil {
		result, uploadErr = w.client.Upload(jobCtx, token, job, partSize)
	}
	checkpointedUploadID := ""
	if isBaiduUnauthorizedError(uploadErr) {
		if result.UploadID != "" {
			job.UploadID = result.UploadID
			if checkpointErr := w.checkpointBatchUploadID(ctx, job.ID, owner, result.UploadID); checkpointErr != nil {
				return errors.Join(uploadErr, checkpointErr)
			}
			checkpointedUploadID = result.UploadID
		}
		refreshedToken, refreshErr := w.refreshBatchToken(jobCtx, job.AccountID, owner, accountState, token)
		if refreshErr != nil {
			uploadErr = refreshErr
		} else if available, gateErr := w.batchAccountAvailable(jobCtx, job.AccountID); gateErr != nil {
			uploadErr = gateErr
		} else if !available {
			uploadErr = errBaiduBatchAccountStopped
		} else {
			retryResult, retryErr := w.client.Upload(jobCtx, refreshedToken, job, partSize)
			if retryResult.UploadID == "" {
				retryResult.UploadID = job.UploadID
			}
			result, uploadErr = retryResult, retryErr
		}
	}
	if result.UploadID != "" && result.UploadID != checkpointedUploadID {
		if checkpointErr := w.checkpointBatchUploadID(ctx, job.ID, owner, result.UploadID); checkpointErr != nil {
			return errors.Join(uploadErr, checkpointErr)
		}
	}
	select {
	case leaseErr := <-renewErr:
		return errors.Join(uploadErr, leaseErr)
	default:
	}
	if uploadErr != nil {
		quota.Release(job.Size)
		finishCtx, finishCancel := w.finalizationContext(ctx)
		defer finishCancel()
		if isBaiduAccountPauseError(uploadErr) {
			disableErr := w.accounts.SetEnabled(finishCtx, job.AccountID, false)
			statusErr := w.accounts.SetStatus(finishCtx, job.AccountID, BaiduNetdiskStatusAuthorized, uploadErr.Error())
			accountState.stop()
			_, applied, requeueErr := queue.RequeueLeasedUpload(finishCtx, job.ID, owner, uploadErr.Error(), job.AttemptCharged)
			if requeueErr == nil && !applied {
				requeueErr = errors.New("baidu netdisk account-pause requeue lost its job lease")
			}
			return errors.Join(errBaiduBatchAccountStopped, disableErr, statusErr, requeueErr)
		}
		if isBaiduUnauthorizedError(uploadErr) || isBaiduReauthorizationError(uploadErr) {
			_ = w.accounts.SetStatus(finishCtx, job.AccountID, BaiduNetdiskStatusReauth, uploadErr.Error())
			_, applied, requeueErr := queue.RequeueLeasedUpload(finishCtx, job.ID, owner, uploadErr.Error(), job.AttemptCharged)
			if requeueErr != nil {
				return errors.Join(uploadErr, requeueErr)
			}
			if !applied {
				return errors.Join(uploadErr, errors.New("baidu netdisk unauthorized requeue lost its job lease"))
			}
			return uploadErr
		}
		if errors.Is(uploadErr, errBaiduBatchAccountStopped) || errors.Is(uploadErr, ErrBaiduNetdiskAccountUnavailable) || (errors.Is(uploadErr, context.Canceled) && ctx.Err() != nil) {
			_, applied, requeueErr := queue.RequeueLeasedUpload(finishCtx, job.ID, owner, uploadErr.Error(), job.AttemptCharged)
			if requeueErr != nil {
				return errors.Join(errBaiduBatchAccountStopped, requeueErr)
			}
			if !applied {
				return errors.Join(errBaiduBatchAccountStopped, errors.New("baidu netdisk account-stop requeue lost its job lease"))
			}
			return errBaiduBatchAccountStopped
		}
		terminal := !isRetryableBaiduUploadError(uploadErr)
		_, applied, failErr := queue.FailLeasedUpload(finishCtx, job.ID, owner, uploadErr.Error(), terminal)
		if failErr == nil && !applied {
			failErr = errors.New("baidu netdisk upload failure lost its job lease")
		}
		return errors.Join(uploadErr, failErr)
	}
	if result.UploadID != "" {
		job.UploadID = result.UploadID
	}
	job.Status = BaiduUploadJobCompleted
	job.LastError = ""
	finishCtx, finishCancel := w.finalizationContext(ctx)
	_, applied, completeErr := completions.CompleteLeasedUpload(finishCtx, job, owner)
	finishCancel()
	stopLease()
	var leaseErr error
	select {
	case leaseErr = <-renewErr:
	default:
	}
	if completeErr != nil {
		return errors.Join(completeErr, leaseErr)
	}
	if !applied {
		return errors.Join(errors.New("baidu netdisk upload completion lost its job lease"), leaseErr)
	}
	return nil
}

func (w *RequestAuditUploadWorker) checkpointBatchUploadID(ctx context.Context, jobID int64, owner, uploadID string) error {
	checkpoint, ok := w.uploads.(BaiduNetdiskUploadCheckpointRepository)
	if !ok {
		return nil
	}
	finishCtx, finishCancel := w.finalizationContext(ctx)
	applied, err := checkpoint.UpdateLeasedUploadCheckpoint(finishCtx, jobID, owner, uploadID)
	finishCancel()
	if err != nil {
		return err
	}
	if !applied {
		return errors.New("baidu netdisk upload checkpoint lost its job lease")
	}
	return nil
}

func (w *RequestAuditUploadWorker) failBatchPackaging(ctx context.Context, packaging BaiduNetdiskPackagingLeaseRepository, jobID int64, owner string, cause error) error {
	if cause == nil {
		cause = errors.New("baidu netdisk packaging failed")
	}
	finishCtx, finishCancel := w.finalizationContext(ctx)
	_, applied, failErr := packaging.FailPackaging(finishCtx, jobID, owner, cause.Error())
	finishCancel()
	if failErr == nil && !applied {
		failErr = errors.New("baidu netdisk packaging failure lost its job lease")
	}
	return errors.Join(cause, failErr)
}

func (w *RequestAuditUploadWorker) batchAccountAvailable(ctx context.Context, accountID int64) (bool, error) {
	if w.accounts == nil {
		return true, nil
	}
	account, err := w.accounts.Get(ctx, accountID)
	if err != nil {
		return false, err
	}
	return account.Enabled && account.Status == BaiduNetdiskStatusAuthorized, nil
}

func (s *baiduBatchAccountState) currentToken() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.token
}

func (s *baiduBatchAccountState) stop() {
	if s == nil {
		return
	}
	s.stopOnce.Do(func() {
		if s.cancel != nil {
			s.cancel()
		}
	})
}

func (w *RequestAuditUploadWorker) refreshBatchToken(ctx context.Context, accountID int64, owner string, state *baiduBatchAccountState, rejectedToken string) (string, error) {
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.token != rejectedToken {
		return state.token, nil
	}
	if err := w.service.ForceRefresh(ctx, accountID, owner); err != nil {
		return "", err
	}
	token, err := w.service.GetAccessTokenForOwner(ctx, accountID, owner)
	if err != nil {
		return "", err
	}
	state.token = token
	return token, nil
}

func isBaiduReauthorizationError(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "reauthorization") || strings.Contains(message, "reauth_required")
}

func (w *RequestAuditUploadWorker) renewJobLease(ctx context.Context, cancel context.CancelFunc, renewer BaiduNetdiskUploadJobLeaseRenewer, jobID int64, owner string, errCh chan<- error, done chan<- struct{}) {
	defer close(done)
	interval := w.accountLeaseDuration() / 3
	if interval < 10*time.Millisecond {
		interval = 10 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			until := w.currentTime().Add(w.accountLeaseDuration())
			renewed, err := renewer.RenewJobLease(ctx, jobID, owner, until)
			if ctx.Err() != nil {
				return
			}
			if err == nil && renewed {
				continue
			}
			if err == nil {
				err = errBaiduBatchJobLeaseLost
			}
			select {
			case errCh <- err:
			default:
			}
			cancel()
			return
		}
	}
}

func (w *RequestAuditUploadWorker) selectUploadJob(ctx context.Context, item BaiduNetdiskUploadItem) (BaiduNetdiskUploadJob, bool, bool, error) {
	jobs, err := w.uploads.ListJobsForItems(ctx, []int64{item.ID})
	if err != nil {
		return BaiduNetdiskUploadJob{}, false, false, err
	}
	if len(jobs) == 0 {
		return BaiduNetdiskUploadJob{}, false, true, nil
	}
	job := jobs[0]
	if job.Status == BaiduUploadJobCompleted {
		return job, true, false, nil
	}
	valid, err := w.validBaiduUploadArtifact(job)
	if err != nil {
		return BaiduNetdiskUploadJob{}, false, false, err
	}
	if valid {
		return job, true, false, nil
	}
	if job.FileCount <= 1 && job.Status == BaiduUploadJobPackaging {
		return job, false, true, nil
	}
	lastError := "single-item upload archive is unavailable; retry job before repackaging"
	if job.FileCount > 1 {
		lastError = "multi-item upload archive is unavailable; batch repackaging is unavailable"
	}
	if job.Status != BaiduUploadJobFailed {
		failed := job
		failed.Status = BaiduUploadJobFailed
		failed.LeaseOwner = ""
		failed.LeaseUntil = nil
		failed.LastError = lastError
		updated, err := w.uploads.UpdateJob(ctx, failed, job.Status)
		if err != nil {
			return BaiduNetdiskUploadJob{}, false, false, err
		}
		if updated {
			job = failed
		}
	}
	slog.Warn("baidu netdisk upload archive is unavailable; waiting for retry", "job_id", job.ID, "file_count", job.FileCount)
	return job, false, false, nil
}

func (w *RequestAuditUploadWorker) validBaiduUploadArtifact(job BaiduNetdiskUploadJob) (bool, error) {
	if strings.TrimSpace(job.LocalPath) == "" || strings.TrimSpace(job.SHA256) == "" {
		return false, nil
	}
	file, err := w.openUploadArchive(job.LocalPath)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() || info.Size() != job.Size {
		return false, nil
	}
	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		return false, err
	}
	return strings.EqualFold(hex.EncodeToString(digest.Sum(nil)), strings.TrimSpace(job.SHA256)), nil
}

func (w *RequestAuditUploadWorker) prepareUploadRoot() error {
	if w == nil {
		return errors.New("baidu netdisk upload worker is unavailable")
	}
	w.rootOnce.Do(func() {
		root := strings.TrimSpace(w.uploadRoot)
		if root == "" && w.packager != nil {
			root = strings.TrimSpace(w.packager.uploadRoot)
		}
		if root == "" {
			w.rootErr = errors.New("trusted upload root is unavailable")
			return
		}
		absoluteRoot, err := filepath.Abs(filepath.Clean(root))
		if err != nil {
			w.rootErr = fmt.Errorf("resolve trusted upload root: %w", err)
			return
		}
		if err := os.MkdirAll(absoluteRoot, 0o700); err != nil {
			w.rootErr = fmt.Errorf("create trusted upload root: %w", err)
			return
		}
		if err := os.Chmod(absoluteRoot, 0o700); err != nil {
			w.rootErr = fmt.Errorf("secure trusted upload root: %w", err)
			return
		}
		info, err := os.Lstat(absoluteRoot)
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			w.rootErr = errors.New("trusted upload root is not a real directory")
			return
		}
		w.uploadRoot = absoluteRoot
		if w.packager != nil {
			w.packager.uploadRoot = absoluteRoot
		}
		if w.resources != nil {
			w.resources.uploadRoot = absoluteRoot
		}
	})
	return w.rootErr
}

func (w *RequestAuditUploadWorker) openUploadArchive(localPath string) (*os.File, error) {
	if archives, ok := w.uploads.(BaiduNetdiskUploadArchiveStore); ok {
		return archives.OpenUploadArchive(localPath)
	}
	root := w.uploadRoot
	if strings.TrimSpace(root) == "" && w.packager != nil {
		root = w.packager.uploadRoot
	}
	if strings.TrimSpace(root) == "" {
		return os.Open(localPath)
	}
	return openUploadArchiveWithinRoot(root, localPath)
}

func (w *RequestAuditUploadWorker) removeUploadArchive(localPath string) error {
	if archives, ok := w.uploads.(BaiduNetdiskUploadArchiveStore); ok {
		return archives.RemoveUploadArchive(localPath)
	}
	root := w.uploadRoot
	if strings.TrimSpace(root) == "" && w.packager != nil {
		root = w.packager.uploadRoot
	}
	if strings.TrimSpace(root) == "" {
		return os.Remove(localPath)
	}
	file, err := openUploadArchiveWithinRoot(root, localPath)
	if err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Remove(localPath)
}

func openUploadArchiveWithinRoot(root, localPath string) (*os.File, error) {
	root = strings.TrimSpace(root)
	localPath = strings.TrimSpace(localPath)
	if root == "" {
		return nil, errors.New("trusted upload root is unavailable")
	}
	rootAbs, err := filepath.Abs(filepath.Clean(root))
	if err != nil {
		return nil, fmt.Errorf("resolve trusted upload root: %w", err)
	}
	candidateAbs, err := filepath.Abs(filepath.Clean(localPath))
	if err != nil || localPath == "" || candidateAbs == rootAbs || !isWithinPath(rootAbs, candidateAbs) {
		return nil, errors.New("upload archive is outside trusted upload root")
	}
	pathInfo, err := os.Lstat(candidateAbs)
	if err != nil {
		return nil, err
	}
	if pathInfo.Mode()&os.ModeSymlink != 0 || !pathInfo.Mode().IsRegular() {
		return nil, errors.New("upload archive under trusted upload root is not a regular file")
	}
	realRoot, err := filepath.EvalSymlinks(rootAbs)
	if err != nil {
		return nil, fmt.Errorf("resolve trusted upload root: %w", err)
	}
	realPath, err := filepath.EvalSymlinks(candidateAbs)
	relativePath, relErr := filepath.Rel(rootAbs, candidateAbs)
	if err != nil || relErr != nil || !isWithinPath(realRoot, realPath) || filepath.Clean(realPath) != filepath.Clean(filepath.Join(realRoot, relativePath)) {
		return nil, errors.New("upload archive resolves outside trusted upload root")
	}
	file, err := os.Open(candidateAbs)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || !os.SameFile(pathInfo, info) {
		_ = file.Close()
		return nil, errors.New("upload archive changed while opening under trusted upload root")
	}
	return file, nil
}

func (w *RequestAuditUploadWorker) finalizationContext(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(parent), w.accountLeaseReleaseTimeout())
}

func (w *RequestAuditUploadWorker) requeueLeasedJob(ctx context.Context, job BaiduNetdiskUploadJob, item BaiduNetdiskUploadItem, expectedItemStatus BaiduNetdiskUploadItemStatus, owner, lastError string) error {
	if job.AttemptCharged {
		job.Status = BaiduUploadJobReady
		if job.Attempts > 0 {
			job.Attempts--
		}
		job.LeaseUntil = nil
	} else {
		job.Status = BaiduUploadJobUploading
		expiredLease := time.Unix(0, 0).UTC()
		job.LeaseUntil = &expiredLease
	}
	job.LastError = lastError
	job.LeaseOwner = ""
	leases, ok := w.uploads.(BaiduNetdiskUploadLeaseRepository)
	if !ok {
		return errors.New("baidu netdisk upload lease repository is unavailable")
	}
	updated, err := leases.UpdateLeasedJob(ctx, job, BaiduUploadJobUploading, owner)
	if err != nil {
		return err
	}
	if !updated {
		return nil
	}
	item.Status = BaiduUploadItemPackaged
	item.Attempts = job.Attempts
	item.LastError = lastError
	if _, err := w.uploads.UpdateItem(ctx, item, expectedItemStatus); err != nil {
		return err
	}
	return nil
}

func (w *RequestAuditUploadWorker) renewAccountLease(ctx context.Context, cancel context.CancelFunc, leases BaiduNetdiskAccountLeaseRepository, accountID int64, owner string, errCh chan<- error, done chan<- struct{}) {
	defer close(done)
	interval := w.accountLeaseDuration() / 3
	if interval < 10*time.Millisecond {
		interval = 10 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			renewed, err := leases.ClaimAccountLease(ctx, accountID, owner, w.currentTime().Add(w.accountLeaseDuration()))
			if ctx.Err() != nil {
				return
			}
			if err == nil && renewed {
				continue
			}
			if err == nil {
				err = errors.New("baidu netdisk account lease was lost")
			}
			select {
			case errCh <- err:
			default:
			}
			cancel()
			return
		}
	}
}

func (w *RequestAuditUploadWorker) leaseOwner() string {
	w.ownerOnce.Do(func() {
		if strings.TrimSpace(w.owner) != "" {
			return
		}
		owner, err := randomState()
		if err != nil {
			owner = strconv.FormatInt(time.Now().UnixNano(), 10)
		}
		w.owner = "request-audit-upload-" + owner
	})
	return w.owner + "-" + strconv.FormatUint(w.leaseSequence.Add(1), 10)
}

func (w *RequestAuditUploadWorker) currentTime() time.Time {
	if w.now != nil {
		return w.now()
	}
	return time.Now()
}

func (w *RequestAuditUploadWorker) accountLeaseDuration() time.Duration {
	if w.leaseDuration > 0 {
		return w.leaseDuration
	}
	return 15 * time.Minute
}

func (w *RequestAuditUploadWorker) accountLeaseReleaseTimeout() time.Duration {
	if w.releaseTimeout > 0 {
		return w.releaseTimeout
	}
	return 5 * time.Second
}

func (w *RequestAuditUploadWorker) attemptLimit() int {
	if w.maxRetry < 1 {
		return 1
	}
	return w.maxRetry
}

func (w *RequestAuditUploadWorker) retryLimitReached(attempts int) bool {
	return attempts >= w.attemptLimit()
}

func (w *RequestAuditUploadWorker) retryDue(updatedAt time.Time, attempts int, now time.Time) bool {
	if attempts <= 0 || updatedAt.IsZero() {
		return true
	}
	return !now.Before(updatedAt.Add(w.retryDelay(attempts)))
}

func (w *RequestAuditUploadWorker) retryDelay(attempts int) time.Duration {
	base := w.retryBase
	if base <= 0 {
		base = 30 * time.Second
	}
	maximum := w.retryMax
	if maximum <= 0 {
		maximum = 30 * time.Minute
	}
	delay := base
	for i := 1; i < attempts && delay < maximum; i++ {
		if delay >= maximum/2 {
			return maximum
		}
		delay *= 2
	}
	if delay > maximum {
		return maximum
	}
	return delay
}

func isRetryableBaiduUploadError(err error) bool {
	if err == nil {
		return false
	}
	if isBaiduUnauthorizedError(err) {
		return false
	}
	message := strings.ToLower(err.Error())
	for _, marker := range []string{
		"remote file conflict",
		"local upload size changed",
		"local upload digest changed",
		"local upload part digest changed",
		"invalid block index",
		"duplicate block index",
		"empty uploadid",
	} {
		if strings.Contains(message, marker) {
			return false
		}
	}
	if status, ok := parseBaiduErrorCode(message, "status "); ok {
		return status == 408 || status == 425 || status == 429 || status >= 500
	}
	var apiErr *baiduUploadAPIError
	if errors.As(err, &apiErr) {
		return isRetryableBaiduErrno(apiErr.Errno)
	}
	if errno, ok := parseBaiduErrorCode(message, "error "); ok {
		return isRetryableBaiduErrno(errno)
	}
	return true
}

func isBaiduAccountPauseError(err error) bool {
	if err == nil {
		return false
	}
	var httpErr *baiduUploadHTTPError
	if errors.As(err, &httpErr) {
		return httpErr.StatusCode == 403
	}
	message := strings.ToLower(err.Error())
	for _, marker := range []string{"quota", "scope", "permission denied", "forbidden"} {
		if strings.Contains(message, marker) {
			return true
		}
	}
	return false
}

func isBaiduUnauthorizedError(err error) bool {
	if err == nil {
		return false
	}
	var httpErr *baiduUploadHTTPError
	if errors.As(err, &httpErr) {
		return httpErr.StatusCode == 401
	}
	var apiErr *baiduUploadAPIError
	if errors.As(err, &apiErr) {
		return apiErr.Errno == -6 || apiErr.Errno == 110 || apiErr.Errno == 111
	}
	message := strings.ToLower(err.Error())
	if status, ok := parseBaiduErrorCode(message, "status "); ok && status == 401 {
		return true
	}
	if errno, ok := parseBaiduErrorCode(message, "error "); ok && (errno == -6 || errno == 110 || errno == 111) {
		return true
	}
	return false
}

func isRetryableBaiduErrno(errno int) bool {
	switch errno {
	case 2, 31034, 31299, 31326:
		return true
	case -9, -8, -7, -6, 111, 31066:
		return false
	default:
		return true
	}
}

func parseBaiduErrorCode(message, marker string) (int, bool) {
	index := strings.Index(message, marker)
	if index < 0 {
		return 0, false
	}
	value := strings.Fields(message[index+len(marker):])
	if len(value) == 0 {
		return 0, false
	}
	raw := strings.Trim(value[0], ":,;()[]")
	code, err := strconv.Atoi(raw)
	return code, err == nil
}
