package service

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shirou/gopsutil/v4/disk"
	"github.com/stretchr/testify/require"
)

type packagingRenewErrorRepository struct {
	*batchWorkerUploadRepository
	renewErr error
}

func (r *packagingRenewErrorRepository) RenewJobLease(context.Context, int64, string, time.Time) (bool, error) {
	return false, r.renewErr
}

type packagingCompletionRenewRepository struct {
	*batchWorkerUploadRepository
	renewErr error
	observed chan struct{}
}

type packagingFailureRenewRepository struct {
	*batchWorkerUploadRepository
	renewErr    error
	failEntered chan struct{}
	observed    chan struct{}
}

func (r *packagingFailureRenewRepository) FailPackaging(ctx context.Context, jobID int64, owner, lastError string) (int, bool, error) {
	close(r.failEntered)
	select {
	case <-r.observed:
		return r.batchWorkerUploadRepository.FailPackaging(ctx, jobID, owner, lastError)
	case <-ctx.Done():
		return 0, false, ctx.Err()
	case <-time.After(time.Second):
		return 0, false, errors.New("renewal did not overlap packaging failure")
	}
}

func (r *packagingFailureRenewRepository) RenewJobLease(ctx context.Context, jobID int64, owner string, until time.Time) (bool, error) {
	select {
	case <-r.failEntered:
		close(r.observed)
		return false, r.renewErr
	default:
		return r.batchWorkerUploadRepository.RenewJobLease(ctx, jobID, owner, until)
	}
}

type packagingCompletionErrorRenewRepository struct {
	*batchWorkerUploadRepository
	renewErr        error
	completionErr   error
	completeEntered chan struct{}
	observed        chan struct{}
}

type packagingCanceledRenewRepository struct {
	*batchWorkerUploadRepository
	renewEntered chan struct{}
}

func (r *packagingCanceledRenewRepository) CompletePackaging(ctx context.Context, jobID int64, owner string, artifact BaiduNetdiskUploadArtifact) (BaiduNetdiskUploadJob, bool, error) {
	select {
	case <-r.renewEntered:
		return r.batchWorkerUploadRepository.CompletePackaging(ctx, jobID, owner, artifact)
	case <-ctx.Done():
		return BaiduNetdiskUploadJob{}, false, ctx.Err()
	case <-time.After(time.Second):
		return BaiduNetdiskUploadJob{}, false, errors.New("renewal did not start before packaging completion")
	}
}

func (r *packagingCanceledRenewRepository) RenewJobLease(ctx context.Context, _ int64, _ string, _ time.Time) (bool, error) {
	select {
	case <-r.renewEntered:
	default:
		close(r.renewEntered)
	}
	<-ctx.Done()
	return false, ctx.Err()
}

func (r *packagingCompletionErrorRenewRepository) CompletePackaging(ctx context.Context, _ int64, _ string, _ BaiduNetdiskUploadArtifact) (BaiduNetdiskUploadJob, bool, error) {
	close(r.completeEntered)
	select {
	case <-r.observed:
		return BaiduNetdiskUploadJob{}, false, r.completionErr
	case <-ctx.Done():
		return BaiduNetdiskUploadJob{}, false, ctx.Err()
	case <-time.After(time.Second):
		return BaiduNetdiskUploadJob{}, false, errors.New("renewal did not overlap packaging completion")
	}
}

func (r *packagingCompletionErrorRenewRepository) RenewJobLease(ctx context.Context, jobID int64, owner string, until time.Time) (bool, error) {
	select {
	case <-r.completeEntered:
		close(r.observed)
		return false, r.renewErr
	default:
		return r.batchWorkerUploadRepository.RenewJobLease(ctx, jobID, owner, until)
	}
}

type forbiddenConcurrentUploadClient struct {
	mu         sync.Mutex
	started    int
	allStarted chan struct{}
	forbidden  int64
}

func (c *forbiddenConcurrentUploadClient) Upload(ctx context.Context, _ string, job BaiduNetdiskUploadJob, _ int64) (BaiduNetdiskUploadResult, error) {
	c.mu.Lock()
	c.started++
	if c.started == 2 {
		close(c.allStarted)
	}
	c.mu.Unlock()
	select {
	case <-c.allStarted:
	case <-ctx.Done():
		return BaiduNetdiskUploadResult{}, ctx.Err()
	case <-time.After(2 * time.Second):
		return BaiduNetdiskUploadResult{}, errors.New("concurrent uploads did not start")
	}
	if job.ID == c.forbidden {
		return BaiduNetdiskUploadResult{}, &baiduUploadHTTPError{StatusCode: http.StatusForbidden}
	}
	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		return BaiduNetdiskUploadResult{}, errors.New("forbidden upload did not stop the account")
	}
	return BaiduNetdiskUploadResult{UploadID: "remote-success-after-cancel"}, nil
}

func (c *forbiddenConcurrentUploadClient) callCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.started
}

func (r *packagingCompletionRenewRepository) CompletePackaging(ctx context.Context, jobID int64, owner string, artifact BaiduNetdiskUploadArtifact) (BaiduNetdiskUploadJob, bool, error) {
	job, applied, err := r.batchWorkerUploadRepository.CompletePackaging(ctx, jobID, owner, artifact)
	if err != nil || !applied {
		return job, applied, err
	}
	select {
	case <-r.observed:
		return job, applied, nil
	case <-ctx.Done():
		return BaiduNetdiskUploadJob{}, false, ctx.Err()
	case <-time.After(time.Second):
		return BaiduNetdiskUploadJob{}, false, errors.New("renewal did not observe completed packaging")
	}
}

func (r *packagingCompletionRenewRepository) RenewJobLease(ctx context.Context, jobID int64, owner string, until time.Time) (bool, error) {
	renewed, err := r.batchWorkerUploadRepository.RenewJobLease(ctx, jobID, owner, until)
	if renewed || err != nil {
		return renewed, err
	}
	select {
	case <-r.observed:
	default:
		close(r.observed)
	}
	return false, r.renewErr
}

func TestRequestAuditUploadWorkerSubtractsActiveReservationsFromFilesystemFreeSpace(t *testing.T) {
	const sourceBytes = int64(1 << 20)
	expected := estimatedLocalArchiveBytes(sourceBytes)
	guard := NewRequestAuditUploadResourceGuard(t.TempDir(), expected*3)
	guard.minimumFreeBytes = 100
	guard.diskUsage = func(string) (*disk.UsageStat, error) {
		return &disk.UsageStat{Free: uint64(guard.minimumFreeBytes + expected*2 - 1)}, nil
	}
	worker := &RequestAuditUploadWorker{
		uploads:   &resourceArchiveUsageUploadRepository{},
		resources: guard,
	}

	releaseFirst, reason, err := worker.reserveBatchPackagingResources(context.Background(), sourceBytes)
	require.NoError(t, err)
	require.Equal(t, pressureNone, reason)

	releaseSecond, reason, err := worker.reserveBatchPackagingResources(context.Background(), sourceBytes)
	require.NoError(t, err)
	require.Equal(t, pressureFilesystemFree, reason)
	releaseSecond()
	require.Equal(t, expected, worker.reservedArchiveBytes)

	releaseFirst()
	require.Zero(t, worker.reservedArchiveBytes)
	releaseThird, reason, err := worker.reserveBatchPackagingResources(context.Background(), sourceBytes)
	require.NoError(t, err)
	require.Equal(t, pressureNone, reason)
	releaseThird()
	require.Zero(t, worker.reservedArchiveBytes)
}

func TestRequestAuditUploadWorkerReturnsPackagingLeaseRenewalErrorAfterRequeue(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	renewFailure := errors.New("packaging lease renewal failed")
	uploads := &packagingRenewErrorRepository{
		batchWorkerUploadRepository: &batchWorkerUploadRepository{
			statefulWorkerUploadRepository: &statefulWorkerUploadRepository{job: batch.Job},
			batch:                          batch,
		},
		renewErr: renewFailure,
	}
	compressionSlots := make(chan struct{}, 1)
	compressionSlots <- struct{}{}
	worker := &RequestAuditUploadWorker{
		uploads:          uploads,
		packager:         packager,
		compressionSlots: compressionSlots,
		leaseDuration:    30 * time.Millisecond,
		releaseTimeout:   time.Second,
	}

	processed, err := worker.packageNextBatch(context.Background(), batch.Job.AccountID, "batch-worker", uploads)

	require.True(t, processed)
	require.ErrorIs(t, err, renewFailure)
	require.Equal(t, BaiduUploadJobPackaging, uploads.job.Status)
	require.Empty(t, uploads.job.LeaseOwner)
}

func TestRequestAuditUploadWorkerClassifiesPackagingRenewalAfterCompletion(t *testing.T) {
	tests := []struct {
		name     string
		renewErr error
	}{
		{name: "state transition lease loss"},
		{name: "database error", renewErr: errors.New("packaging renewal database error")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			packager, batch, _, _ := newBatchPackagerFixture(t)
			uploads := &packagingCompletionRenewRepository{
				batchWorkerUploadRepository: &batchWorkerUploadRepository{
					statefulWorkerUploadRepository: &statefulWorkerUploadRepository{job: batch.Job},
					batch:                          batch,
				},
				renewErr: tt.renewErr,
				observed: make(chan struct{}),
			}
			worker := &RequestAuditUploadWorker{
				uploads:        uploads,
				packager:       packager,
				leaseDuration:  30 * time.Millisecond,
				releaseTimeout: time.Second,
			}

			processed, err := worker.packageNextBatch(context.Background(), batch.Job.AccountID, "batch-worker", uploads)

			require.True(t, processed)
			if tt.renewErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.renewErr)
			}
			require.Equal(t, BaiduUploadJobReady, uploads.job.Status)
		})
	}
}

func TestRequestAuditUploadWorkerCombinesPackagingFailureAndRenewalErrors(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	require.NoError(t, os.Remove(filepath.Join(packager.sourceRoot, filepath.FromSlash(batch.Items[0].SourcePath))))
	renewFailure := errors.New("packaging failure renewal error")
	uploads := &packagingFailureRenewRepository{
		batchWorkerUploadRepository: &batchWorkerUploadRepository{
			statefulWorkerUploadRepository: &statefulWorkerUploadRepository{job: batch.Job},
			batch:                          batch,
		},
		renewErr:    renewFailure,
		failEntered: make(chan struct{}),
		observed:    make(chan struct{}),
	}
	worker := &RequestAuditUploadWorker{
		uploads:        uploads,
		packager:       packager,
		leaseDuration:  30 * time.Millisecond,
		releaseTimeout: time.Second,
	}

	processed, err := worker.packageNextBatch(context.Background(), batch.Job.AccountID, "batch-worker", uploads)

	require.True(t, processed)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.ErrorIs(t, err, renewFailure)
	require.Equal(t, BaiduUploadJobFailed, uploads.job.Status)
}

func TestRequestAuditUploadWorkerCombinesPackagingCompletionAndRenewalErrors(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	completionFailure := errors.New("packaging completion failed")
	renewFailure := errors.New("packaging completion renewal error")
	uploads := &packagingCompletionErrorRenewRepository{
		batchWorkerUploadRepository: &batchWorkerUploadRepository{
			statefulWorkerUploadRepository: &statefulWorkerUploadRepository{job: batch.Job},
			batch:                          batch,
		},
		renewErr:        renewFailure,
		completionErr:   completionFailure,
		completeEntered: make(chan struct{}),
		observed:        make(chan struct{}),
	}
	worker := &RequestAuditUploadWorker{
		uploads:        uploads,
		packager:       packager,
		leaseDuration:  30 * time.Millisecond,
		releaseTimeout: time.Second,
	}

	processed, err := worker.packageNextBatch(context.Background(), batch.Job.AccountID, "batch-worker", uploads)

	require.True(t, processed)
	require.ErrorIs(t, err, completionFailure)
	require.ErrorIs(t, err, renewFailure)
}

func TestRequestAuditUploadWorkerIgnoresRenewalContextCanceledBySuccessfulCompletion(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	uploads := &packagingCanceledRenewRepository{
		batchWorkerUploadRepository: &batchWorkerUploadRepository{
			statefulWorkerUploadRepository: &statefulWorkerUploadRepository{job: batch.Job},
			batch:                          batch,
		},
		renewEntered: make(chan struct{}),
	}
	worker := &RequestAuditUploadWorker{
		uploads:        uploads,
		packager:       packager,
		leaseDuration:  30 * time.Millisecond,
		releaseTimeout: time.Second,
	}

	processed, err := worker.packageNextBatch(context.Background(), batch.Job.AccountID, "batch-worker", uploads)

	require.True(t, processed)
	require.NoError(t, err)
	require.Equal(t, BaiduUploadJobReady, uploads.job.Status)
}

func TestRequestAuditUploadWorkerCompletesConcurrentRemoteSuccessAfterForbiddenPause(t *testing.T) {
	account, accounts := newSafetyBatchAccountRepository()
	baseUploads := &batchWorkerUploadRepository{statefulWorkerUploadRepository: &statefulWorkerUploadRepository{}}
	uploads := &concurrentBatchWorkerUploadRepository{
		batchWorkerUploadRepository: baseUploads,
		jobs: []BaiduNetdiskUploadJob{
			{ID: 91, AccountID: account.ID, Status: BaiduUploadJobReady, Size: 1024, FileCount: 1},
			{ID: 92, AccountID: account.ID, Status: BaiduUploadJobReady, Size: 1024, FileCount: 1},
			{ID: 93, AccountID: account.ID, Status: BaiduUploadJobReady, Size: 1024, FileCount: 1},
		},
	}
	client := &forbiddenConcurrentUploadClient{allStarted: make(chan struct{}), forbidden: 91}
	worker := &RequestAuditUploadWorker{
		accounts:          accounts,
		uploads:           uploads,
		packager:          &RequestAuditUploadPackager{},
		client:            client,
		service:           NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{}, workerCipher{}),
		uploadConcurrency: 2,
		partSize:          4 << 20,
		maxRetry:          5,
		leaseDuration:     15 * time.Minute,
		releaseTimeout:    time.Second,
		owner:             "batch-worker",
	}

	err := worker.processAccount(context.Background(), account)

	require.NoError(t, err)
	require.Equal(t, 2, client.callCount())
	current, getErr := accounts.Get(context.Background(), account.ID)
	require.NoError(t, getErr)
	require.False(t, current.Enabled)
	require.Contains(t, strings.ToLower(current.LastError), "403")
	uploads.mu.Lock()
	jobs := append([]BaiduNetdiskUploadJob(nil), uploads.jobs...)
	uploads.mu.Unlock()
	require.Equal(t, BaiduUploadJobReady, jobs[0].Status)
	require.Zero(t, jobs[0].Attempts)
	require.Contains(t, strings.ToLower(jobs[0].LastError), "403")
	require.Equal(t, BaiduUploadJobCompleted, jobs[1].Status)
	require.Equal(t, 1, jobs[1].Attempts)
	require.Equal(t, "remote-success-after-cancel", jobs[1].UploadID)
	require.Equal(t, BaiduUploadJobReady, jobs[2].Status)
	require.Zero(t, jobs[2].Attempts)
}
