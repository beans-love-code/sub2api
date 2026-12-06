package service

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/stretchr/testify/require"
)

func TestRequestAuditUploadWorkerStartPreparesConfiguredUploadRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "nested", "request-audit-upload")
	packager := NewRequestAuditUploadPackager(nil, nil, nil, nil, t.TempDir(), root)
	worker := NewRequestAuditUploadWorker(nil, nil, packager, nil, nil, nil, &config.Config{
		BaiduNetdisk: config.BaiduNetdiskConfig{
			LocalRootDir:           root,
			ScanIntervalSeconds:    3600,
			LocalArchiveMaxBytes:   1 << 30,
			PartSizeBytes:          4 << 20,
			AccountConcurrency:     1,
			CompressionConcurrency: 1,
		},
	})

	worker.Start()
	t.Cleanup(func() { _ = worker.Stop(context.Background()) })

	info, err := os.Lstat(root)
	require.NoError(t, err)
	require.True(t, info.IsDir())
	require.Zero(t, info.Mode()&os.ModeSymlink)
	require.Equal(t, os.FileMode(0o700), info.Mode().Perm())
	require.Equal(t, filepath.Clean(root), packager.uploadRoot)
	require.Equal(t, filepath.Clean(root), worker.resources.uploadRoot)
}

func TestRequestAuditUploadWorkerSeparatesPerAccountConcurrencyFromGlobalBufferBudget(t *testing.T) {
	worker := NewRequestAuditUploadWorker(nil, nil, nil, nil, nil, nil, &config.Config{
		BaiduNetdisk: config.BaiduNetdiskConfig{
			AccountConcurrency:      4,
			UploadBufferBudgetBytes: 24 << 20,
			LocalArchiveMaxBytes:    1 << 30,
			PartSizeBytes:           4 << 20,
		},
	})

	require.Equal(t, 4, worker.uploadConcurrency)
	require.NotNil(t, worker.uploadSlots)
	require.Equal(t, 3, cap(worker.uploadSlots))
}

func TestRequestAuditUploadWorkerReturnsResourceSnapshotError(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	account, accounts := newSafetyBatchAccountRepository()
	uploads := &batchWorkerUploadRepository{
		statefulWorkerUploadRepository: &statefulWorkerUploadRepository{item: batch.Items[0]},
		batch:                          batch,
	}
	guard := NewRequestAuditUploadResourceGuard(packager.uploadRoot, 1<<30)
	guard.diskUsage = func(string) (*disk.UsageStat, error) {
		return nil, errors.New("disk snapshot failed")
	}
	worker := &RequestAuditUploadWorker{
		accounts: accounts, uploads: uploads, packager: packager,
		client: &workerUploadClient{}, service: NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{}, workerCipher{}),
		resources: guard, uploadConcurrency: 1, partSize: 4 << 20, maxRetry: 5,
		leaseDuration: 15 * time.Minute, releaseTimeout: time.Second, owner: "batch-worker",
		batchLimits: BaiduNetdiskUploadBatchLimits{MaxFiles: 100, MaxSourceBytes: 1 << 30, ArchiveVersion: 2},
	}

	err := worker.processAccount(context.Background(), account)

	require.ErrorContains(t, err, "disk snapshot failed")
}

func TestRequestAuditUploadWorkerPackagesExistingSmallBatchUnderDynamicResourceLimit(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	account, accounts := newSafetyBatchAccountRepository()
	uploads := &batchWorkerUploadRepository{
		statefulWorkerUploadRepository: &statefulWorkerUploadRepository{item: batch.Items[0], job: batch.Job},
		batch:                          batch,
	}
	client := &workerUploadClient{}
	guard := NewRequestAuditUploadResourceGuard(packager.uploadRoot, estimatedLocalArchiveBytes(batch.Job.SourceBytes)+1)
	guard.minimumFreeBytes = 1
	guard.diskUsage = func(string) (*disk.UsageStat, error) { return &disk.UsageStat{Free: 1 << 30}, nil }
	worker := &RequestAuditUploadWorker{
		accounts: accounts, uploads: uploads, packager: packager,
		client: client, service: NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{}, workerCipher{}),
		resources: guard, uploadConcurrency: 1, partSize: 4 << 20, maxRetry: 5,
		leaseDuration: 15 * time.Minute, releaseTimeout: time.Second, owner: "batch-worker",
		batchLimits: BaiduNetdiskUploadBatchLimits{MaxFiles: 100, MaxSourceBytes: 1 << 30, ArchiveVersion: 2},
	}

	err := worker.processAccount(context.Background(), account)

	require.NoError(t, err)
	require.Equal(t, 1, uploads.packagingClaims)
	require.Equal(t, 1, client.callCount())
	require.Equal(t, BaiduUploadJobCompleted, uploads.job.Status)
}

func TestRequestAuditUploadWorkerRemovesSupersededLegacyArchiveBeforePackaging(t *testing.T) {
	packager, batch, _, uploadRoot := newBatchPackagerFixture(t)
	legacyPath := filepath.Join(uploadRoot, "legacy-v1.tar.gz")
	require.NoError(t, os.WriteFile(legacyPath, []byte("legacy archive"), 0o600))
	batch.Job.LocalPath = legacyPath
	batch.Job.Size = 0
	batch.Job.SHA256 = ""
	uploads := &batchWorkerUploadRepository{
		statefulWorkerUploadRepository: &statefulWorkerUploadRepository{item: batch.Items[0], job: batch.Job},
		batch:                          batch,
	}
	worker := &RequestAuditUploadWorker{
		uploads: uploads, packager: packager, leaseDuration: time.Minute, owner: "batch-worker",
	}

	processed, err := worker.packageNextBatch(context.Background(), batch.Job.AccountID, "batch-worker", uploads)

	require.NoError(t, err)
	require.True(t, processed)
	require.NoFileExists(t, legacyPath)
	require.NotEmpty(t, uploads.job.LocalPath)
	require.NotEqual(t, filepath.Clean(legacyPath), filepath.Clean(uploads.job.LocalPath))
	require.FileExists(t, uploads.job.LocalPath)
}

func TestRequestAuditUploadWorkerRequeuesWhenSupersededLegacyArchiveCannotBeRemoved(t *testing.T) {
	packager, batch, _, uploadRoot := newBatchPackagerFixture(t)
	legacyPath := filepath.Join(uploadRoot, "legacy-v1.tar.gz")
	require.NoError(t, os.WriteFile(legacyPath, []byte("legacy archive"), 0o600))
	batch.Job.LocalPath = legacyPath
	batch.Job.Size = 0
	batch.Job.SHA256 = ""
	archiveStore := &baiduUploadArchiveStoreStub{realPath: legacyPath, removeErr: errors.New("legacy archive is busy")}
	base := &batchWorkerUploadRepository{
		statefulWorkerUploadRepository: &statefulWorkerUploadRepository{item: batch.Items[0], job: batch.Job},
		batch:                          batch,
	}
	uploads := &invalidArchiveBatchWorkerUploadRepository{batchWorkerUploadRepository: base, archiveStore: archiveStore}
	worker := &RequestAuditUploadWorker{
		uploads: uploads, packager: packager, leaseDuration: time.Minute, owner: "batch-worker",
	}

	processed, err := worker.packageNextBatch(context.Background(), batch.Job.AccountID, "batch-worker", uploads)

	require.True(t, processed)
	require.ErrorContains(t, err, "legacy archive is busy")
	require.FileExists(t, legacyPath)
	require.Equal(t, 1, uploads.packagingRequeueCalls)
	require.Equal(t, legacyPath, uploads.job.LocalPath)
	require.Equal(t, BaiduUploadJobPackaging, uploads.job.Status)
}

func TestRequestAuditUploadWorkerCompletesMatchingRemoteJobWhenQuotaIsInsufficient(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	account, accounts := newSafetyBatchAccountRepository()
	uploads := &batchWorkerUploadRepository{
		statefulWorkerUploadRepository: &statefulWorkerUploadRepository{item: batch.Items[0], job: batch.Job},
		batch:                          batch,
	}
	client := &quotaProbeUploadClient{result: BaiduNetdiskUploadResult{RemotePath: batch.Job.RemotePath, AlreadyExists: true}}
	worker := &RequestAuditUploadWorker{
		accounts: accounts, uploads: uploads, packager: packager,
		client: client, service: NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{profile: BaiduUserProfile{UID: account.UID, QuotaTotal: 8 << 20, QuotaUsed: 0}}, workerCipher{}),
		uploadConcurrency: 1, partSize: 4 << 20, maxRetry: 5,
		leaseDuration: 15 * time.Minute, releaseTimeout: time.Second, owner: "batch-worker",
		batchLimits: BaiduNetdiskUploadBatchLimits{MaxFiles: 100, MaxSourceBytes: 1 << 30, ArchiveVersion: 2},
	}

	err := worker.processAccount(context.Background(), account)

	require.NoError(t, err)
	require.Equal(t, 1, client.probeCalls)
	require.Zero(t, client.uploadCalls)
	require.Equal(t, BaiduUploadJobCompleted, uploads.job.Status)
	require.Equal(t, BaiduUploadItemUploaded, uploads.item.Status)
}

func TestRequestAuditUploadWorkerRemovesInvalidV2ArchiveBeforeRequeue(t *testing.T) {
	archivePath := filepath.Join(t.TempDir(), "invalid.zip")
	require.NoError(t, os.WriteFile(archivePath, []byte("invalid archive"), 0o600))
	archiveStore := &baiduUploadArchiveStoreStub{realPath: archivePath}
	leaseUntil := time.Now().Add(time.Hour)
	job := BaiduNetdiskUploadJob{
		ID: 11, AccountID: 9, ModelGroupID: 2, FileCount: 1, SourceBytes: 1,
		RemotePath: "/apps/sub2api/gpt-5/invalid.zip", LocalPath: archivePath,
		Size: 15, SHA256: strings.Repeat("0", 64), Status: BaiduUploadJobUploading,
		Attempts: 1, LeaseOwner: "worker", LeaseUntil: &leaseUntil, ArchiveVersion: 2,
	}
	base := &batchWorkerUploadRepository{
		statefulWorkerUploadRepository: &statefulWorkerUploadRepository{
			item: BaiduNetdiskUploadItem{ID: 3, AccountID: 9, ModelGroupID: 2, Status: BaiduUploadItemPackaged},
			job:  job,
		},
	}
	uploads := &invalidArchiveBatchWorkerUploadRepository{batchWorkerUploadRepository: base, archiveStore: archiveStore}
	worker := &RequestAuditUploadWorker{uploads: uploads, client: &workerUploadClient{}, partSize: 4 << 20, leaseDuration: time.Minute, owner: "worker"}
	accountState := &baiduBatchAccountState{token: "token"}
	quota := NewBaiduNetdiskQuotaReservation(1<<30, 0, 0)

	err := worker.uploadBatchJob(context.Background(), job, "worker", accountState, quota, uploads, uploads)

	require.ErrorIs(t, err, errBaiduBatchNeedsPackaging)
	require.NoFileExists(t, archivePath)
	require.Equal(t, int32(1), archiveStore.removes.Load())
	require.Equal(t, 1, uploads.requeueCalls)
}

func TestRequestAuditUploadWorkerKeepsLeaseTerminalWhenInvalidArchiveCannotBeRemoved(t *testing.T) {
	archivePath := filepath.Join(t.TempDir(), "invalid.zip")
	require.NoError(t, os.WriteFile(archivePath, []byte("invalid archive"), 0o600))
	archiveStore := &baiduUploadArchiveStoreStub{realPath: archivePath, removeErr: errors.New("archive is busy")}
	leaseUntil := time.Now().Add(time.Hour)
	job := BaiduNetdiskUploadJob{
		ID: 11, AccountID: 9, ModelGroupID: 2, FileCount: 1, SourceBytes: 1,
		RemotePath: "/apps/sub2api/gpt-5/invalid.zip", LocalPath: archivePath,
		Size: 15, SHA256: strings.Repeat("0", 64), Status: BaiduUploadJobUploading,
		Attempts: 1, LeaseOwner: "worker", LeaseUntil: &leaseUntil, ArchiveVersion: 2,
	}
	base := &batchWorkerUploadRepository{
		statefulWorkerUploadRepository: &statefulWorkerUploadRepository{
			item: BaiduNetdiskUploadItem{ID: 3, AccountID: 9, ModelGroupID: 2, Status: BaiduUploadItemPackaged},
			job:  job,
		},
	}
	uploads := &invalidArchiveBatchWorkerUploadRepository{batchWorkerUploadRepository: base, archiveStore: archiveStore}
	worker := &RequestAuditUploadWorker{uploads: uploads, client: &workerUploadClient{}, partSize: 4 << 20, leaseDuration: time.Minute, owner: "worker"}
	accountState := &baiduBatchAccountState{token: "token"}
	quota := NewBaiduNetdiskQuotaReservation(1<<30, 0, 0)

	err := worker.uploadBatchJob(context.Background(), job, "worker", accountState, quota, uploads, uploads)

	require.ErrorIs(t, err, errBaiduBatchNeedsPackaging)
	require.ErrorContains(t, err, "archive is busy")
	require.True(t, fileExists(archivePath))
	require.Equal(t, int32(1), archiveStore.removes.Load())
	require.Zero(t, uploads.requeueCalls)
	require.Equal(t, 1, uploads.failCalls)
	require.True(t, uploads.failTerminal)
}

func TestRequestAuditUploadWorkerReportsTerminalFailureWhenInvalidArchiveCleanupCannotPersist(t *testing.T) {
	archivePath := filepath.Join(t.TempDir(), "invalid.zip")
	require.NoError(t, os.WriteFile(archivePath, []byte("invalid archive"), 0o600))
	archiveStore := &baiduUploadArchiveStoreStub{realPath: archivePath, removeErr: errors.New("archive is busy")}
	leaseUntil := time.Now().Add(time.Hour)
	job := BaiduNetdiskUploadJob{
		ID: 11, AccountID: 9, ModelGroupID: 2, FileCount: 1, SourceBytes: 1,
		RemotePath: "/apps/sub2api/gpt-5/invalid.zip", LocalPath: archivePath,
		Size: 15, SHA256: strings.Repeat("0", 64), Status: BaiduUploadJobUploading,
		Attempts: 1, LeaseOwner: "worker", LeaseUntil: &leaseUntil, ArchiveVersion: 2,
	}
	base := &batchWorkerUploadRepository{
		statefulWorkerUploadRepository: &statefulWorkerUploadRepository{
			item: BaiduNetdiskUploadItem{ID: 3, AccountID: 9, ModelGroupID: 2, Status: BaiduUploadItemPackaged},
			job:  job,
		},
	}
	uploads := &invalidArchiveBatchWorkerUploadRepository{batchWorkerUploadRepository: base, archiveStore: archiveStore, failErr: errors.New("terminal update failed")}
	worker := &RequestAuditUploadWorker{uploads: uploads, client: &workerUploadClient{}, partSize: 4 << 20, leaseDuration: time.Minute, owner: "worker"}
	accountState := &baiduBatchAccountState{token: "token"}
	quota := NewBaiduNetdiskQuotaReservation(1<<30, 0, 0)

	err := worker.uploadBatchJob(context.Background(), job, "worker", accountState, quota, uploads, uploads)

	require.ErrorIs(t, err, errBaiduBatchNeedsPackaging)
	require.ErrorContains(t, err, "terminal update failed")
	require.Zero(t, uploads.requeueCalls)
	require.Equal(t, 1, uploads.failCalls)
	require.True(t, uploads.failTerminal)
}

func fileExists(name string) bool {
	_, err := os.Stat(name)
	return err == nil
}

func TestRequestAuditUploadWorkerKeepsInvalidV2ArchiveWhenRemovalFails(t *testing.T) {
	archivePath := filepath.Join(t.TempDir(), "invalid.zip")
	require.NoError(t, os.WriteFile(archivePath, []byte("invalid archive"), 0o600))
	archiveStore := &baiduUploadArchiveStoreStub{realPath: archivePath, removeErr: errors.New("archive removal failed")}
	leaseUntil := time.Now().Add(time.Hour)
	job := BaiduNetdiskUploadJob{
		ID: 11, AccountID: 9, ModelGroupID: 2, FileCount: 1, SourceBytes: 1,
		RemotePath: "/apps/sub2api/gpt-5/invalid.zip", LocalPath: archivePath,
		Size: 15, SHA256: strings.Repeat("0", 64), Status: BaiduUploadJobUploading,
		Attempts: 1, LeaseOwner: "worker", LeaseUntil: &leaseUntil, ArchiveVersion: 2,
	}
	base := &batchWorkerUploadRepository{
		statefulWorkerUploadRepository: &statefulWorkerUploadRepository{
			item: BaiduNetdiskUploadItem{ID: 3, AccountID: 9, ModelGroupID: 2, Status: BaiduUploadItemPackaged},
			job:  job,
		},
	}
	uploads := &invalidArchiveBatchWorkerUploadRepository{batchWorkerUploadRepository: base, archiveStore: archiveStore}
	worker := &RequestAuditUploadWorker{uploads: uploads, client: &workerUploadClient{}, partSize: 4 << 20, leaseDuration: time.Minute, owner: "worker"}
	accountState := &baiduBatchAccountState{token: "token"}
	quota := NewBaiduNetdiskQuotaReservation(1<<30, 0, 0)

	err := worker.uploadBatchJob(context.Background(), job, "worker", accountState, quota, uploads, uploads)

	require.ErrorIs(t, err, errBaiduBatchNeedsPackaging)
	require.ErrorContains(t, err, "archive removal failed")
	require.FileExists(t, archivePath)
	require.Equal(t, int32(1), archiveStore.removes.Load())
	require.Zero(t, uploads.requeueCalls)
}

type quotaProbeUploadClient struct {
	result      BaiduNetdiskUploadResult
	probeCalls  int
	uploadCalls int
}

type invalidArchiveBatchWorkerUploadRepository struct {
	*batchWorkerUploadRepository
	archiveStore          *baiduUploadArchiveStoreStub
	requeueCalls          int
	failCalls             int
	failTerminal          bool
	failErr               error
	packagingRequeueCalls int
}

func (r *invalidArchiveBatchWorkerUploadRepository) TrustedUploadRoot() string {
	return r.archiveStore.TrustedUploadRoot()
}

func (r *invalidArchiveBatchWorkerUploadRepository) OpenUploadArchive(localPath string) (*os.File, error) {
	return r.archiveStore.OpenUploadArchive(localPath)
}

func (r *invalidArchiveBatchWorkerUploadRepository) RemoveUploadArchive(localPath string) error {
	return r.archiveStore.RemoveUploadArchive(localPath)
}

func (r *invalidArchiveBatchWorkerUploadRepository) RequeueLeasedUploadForPackaging(ctx context.Context, jobID int64, owner, lastError string, refundAttempt bool) (int, bool, error) {
	r.requeueCalls++
	return r.batchWorkerUploadRepository.RequeueLeasedUploadForPackaging(ctx, jobID, owner, lastError, refundAttempt)
}

func (r *invalidArchiveBatchWorkerUploadRepository) FailLeasedUpload(ctx context.Context, jobID int64, owner, lastError string, terminal bool) (int, bool, error) {
	r.failCalls++
	r.failTerminal = terminal
	if r.failErr != nil {
		return 0, false, r.failErr
	}
	return r.batchWorkerUploadRepository.FailLeasedUpload(ctx, jobID, owner, lastError, terminal)
}

func (r *invalidArchiveBatchWorkerUploadRepository) RequeuePackaging(ctx context.Context, jobID int64, owner, lastError string, refundAttempt bool) (bool, error) {
	r.packagingRequeueCalls++
	return r.batchWorkerUploadRepository.RequeuePackaging(ctx, jobID, owner, lastError, refundAttempt)
}

func (c *quotaProbeUploadClient) ProbeExisting(context.Context, string, BaiduNetdiskUploadJob, int64) (BaiduNetdiskUploadResult, bool, error) {
	c.probeCalls++
	return c.result, c.result.AlreadyExists, nil
}

func (c *quotaProbeUploadClient) Upload(context.Context, string, BaiduNetdiskUploadJob, int64) (BaiduNetdiskUploadResult, error) {
	c.uploadCalls++
	return BaiduNetdiskUploadResult{}, errors.New("quota-blocked job must not enter upload")
}

func TestRequestAuditUploadWorkerRequeuesPackagingWithoutConsumingAttemptUnderResourcePressure(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	account, accounts := newSafetyBatchAccountRepository()
	batch.Job.Attempts = 2
	uploads := &batchWorkerUploadRepository{
		statefulWorkerUploadRepository: &statefulWorkerUploadRepository{item: batch.Items[0], job: batch.Job},
		batch:                          batch,
	}
	guard := NewRequestAuditUploadResourceGuard(packager.uploadRoot, 1)
	guard.minimumFreeBytes = 1
	guard.diskUsage = func(string) (*disk.UsageStat, error) { return &disk.UsageStat{Free: 1 << 30}, nil }
	worker := &RequestAuditUploadWorker{
		accounts: accounts, uploads: uploads, packager: packager,
		client: &workerUploadClient{}, service: NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{}, workerCipher{}),
		resources: guard, uploadConcurrency: 1, partSize: 4 << 20, maxRetry: 5,
		leaseDuration: 15 * time.Minute, releaseTimeout: time.Second, owner: "batch-worker",
		batchLimits: BaiduNetdiskUploadBatchLimits{MaxFiles: 100, MaxSourceBytes: 1 << 30, ArchiveVersion: 2},
	}

	err := worker.processAccount(context.Background(), account)

	require.NoError(t, err)
	require.Equal(t, 1, uploads.packagingClaims)
	require.Equal(t, BaiduUploadJobPackaging, uploads.job.Status)
	require.Equal(t, 2, uploads.job.Attempts)
	require.Empty(t, uploads.job.LeaseOwner)
	require.Nil(t, uploads.job.LeaseUntil)
	require.Equal(t, BaiduUploadItemPackaged, uploads.item.Status)
	require.ErrorContains(t, errors.New(uploads.job.LastError), string(pressureLocalArchiveLimit))
}

func TestRequestAuditUploadWorkerRenewsPackagingLeaseUntilCancellationRequeueCompletes(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	base := &batchWorkerUploadRepository{
		statefulWorkerUploadRepository: &statefulWorkerUploadRepository{item: batch.Items[0], job: batch.Job},
		batch:                          batch,
	}
	uploads := &blockingPackagingRequeueRepository{
		batchWorkerUploadRepository: base,
		entered:                     make(chan struct{}),
		release:                     make(chan struct{}),
	}
	slots := make(chan struct{}, 1)
	slots <- struct{}{}
	worker := &RequestAuditUploadWorker{
		uploads: uploads, packager: packager, compressionSlots: slots,
		leaseDuration: 30 * time.Millisecond, releaseTimeout: time.Second,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := worker.packageNextBatch(ctx, batch.Job.AccountID, "batch-worker", uploads)
		done <- err
	}()

	time.Sleep(30 * time.Millisecond)
	cancel()
	select {
	case <-uploads.entered:
	case <-time.After(time.Second):
		t.Fatal("packaging cancellation did not enter requeue")
	}
	base.mu.Lock()
	renewBefore := base.renewCalls
	base.mu.Unlock()
	time.Sleep(80 * time.Millisecond)
	base.mu.Lock()
	renewAfter := base.renewCalls
	base.mu.Unlock()
	close(uploads.release)

	require.ErrorIs(t, <-done, context.Canceled)
	require.Greater(t, renewAfter, renewBefore)
}

func TestRequestAuditUploadWorkerPausesAccountAndRequeuesBatchOnForbidden(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	account, accounts := newSafetyBatchAccountRepository()
	uploads := &batchWorkerUploadRepository{
		statefulWorkerUploadRepository: &statefulWorkerUploadRepository{item: batch.Items[0]},
		batch:                          batch,
	}
	client := &workerUploadClient{errs: []error{&baiduUploadHTTPError{StatusCode: http.StatusForbidden}}}
	worker := &RequestAuditUploadWorker{
		accounts: accounts, uploads: uploads, packager: packager,
		client: client, service: NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{}, workerCipher{}),
		uploadConcurrency: 1, partSize: 4 << 20, maxRetry: 5,
		leaseDuration: 15 * time.Minute, releaseTimeout: time.Second, owner: "batch-worker",
	}

	err := worker.processAccount(context.Background(), account)

	require.NoError(t, err)
	current, getErr := accounts.Get(context.Background(), account.ID)
	require.NoError(t, getErr)
	require.False(t, current.Enabled)
	require.Equal(t, BaiduNetdiskStatusAuthorized, current.Status)
	require.True(t, strings.Contains(strings.ToLower(current.LastError), "403"))
	require.Equal(t, BaiduUploadJobUploading, uploads.job.Status)
	require.Equal(t, 1, uploads.job.Attempts)
	require.NotNil(t, uploads.job.LeaseUntil)
	require.True(t, uploads.job.LeaseUntil.Before(time.Now().UTC()))
	require.Equal(t, BaiduUploadItemPackaged, uploads.item.Status)
}

type safetyBatchAccountRepository struct {
	*batchWorkerAccountRepository
}

type blockingPackagingRequeueRepository struct {
	*batchWorkerUploadRepository
	entered chan struct{}
	release chan struct{}
}

func (r *blockingPackagingRequeueRepository) RequeuePackaging(ctx context.Context, jobID int64, owner, lastError string, refundAttempt bool) (bool, error) {
	select {
	case <-r.entered:
	default:
		close(r.entered)
	}
	select {
	case <-r.release:
	case <-ctx.Done():
		return false, ctx.Err()
	}
	return r.batchWorkerUploadRepository.RequeuePackaging(ctx, jobID, owner, lastError, refundAttempt)
}

func newSafetyBatchAccountRepository() (BaiduNetdiskAccount, *safetyBatchAccountRepository) {
	expiresAt := time.Now().Add(48 * time.Hour)
	account := BaiduNetdiskAccount{
		ID: 9, UID: "uid-9", RemoteRoot: "/apps/sub2api", Enabled: true,
		Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt,
	}
	base := &workerAccountRepository{
		account: account,
		credential: BaiduNetdiskAccountCredential{
			BaiduNetdiskAccount: account, AccessTokenCiphertext: "access",
			RefreshTokenCiphertext: "refresh", TokenVersion: 3,
		},
		claimAllowed: true,
	}
	return account, &safetyBatchAccountRepository{
		batchWorkerAccountRepository: &batchWorkerAccountRepository{workerAccountRepository: base},
	}
}

func (r *safetyBatchAccountRepository) SetEnabled(_ context.Context, id int64, enabled bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.account.ID == id {
		r.account.Enabled = enabled
		r.credential.Enabled = enabled
	}
	return nil
}

func (r *safetyBatchAccountRepository) SetStatus(_ context.Context, id int64, status BaiduNetdiskAccountStatus, lastError string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.account.ID == id {
		r.account.Status = status
		r.account.LastError = lastError
		r.credential.Status = status
		r.credential.LastError = lastError
	}
	return nil
}
