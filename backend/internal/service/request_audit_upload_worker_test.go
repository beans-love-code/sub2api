package service

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/stretchr/testify/require"
)

func TestRequestAuditUploadWorkerCommitsPackagedItemAfterUpload(t *testing.T) {
	root := t.TempDir()
	payload := mustPackagerRecord(t, "request-worker")
	if err := os.MkdirAll(filepath.Join(root, "records"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "records", "1.json"), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(payload)
	audits := &fakePackagerAuditRepository{index: requestaudit.FileIndex{ID: 1, RequestID: "request-worker", RequestedModel: "gpt-5", FilePath: "records/1.json", FileSize: int64(len(payload)), SHA256: hex.EncodeToString(digest[:])}}
	groups := &fakePackagerModelGroupRepository{group: BaiduNetdiskModelGroup{ID: 2, AccountID: 9, RemoteDir: "gpt-5", Enabled: true, Models: []string{"gpt-5"}}}
	uploads := &statefulWorkerUploadRepository{item: BaiduNetdiskUploadItem{ID: 3, AuditFileID: 1, AccountID: 9, ModelGroupID: 2, ModelName: "gpt-5", RemoteDir: "gpt-5", Status: BaiduUploadItemPending}}
	expiresAt := time.Now().Add(48 * time.Hour)
	account := BaiduNetdiskAccount{ID: 9, RemoteRoot: "/apps/sub2api", Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt, PartSizeBytes: 8 << 20, UploadConcurrency: 1}
	accounts := &workerAccountRepository{account: account, credential: BaiduNetdiskAccountCredential{BaiduNetdiskAccount: account, AccessTokenCiphertext: "access", RefreshTokenCiphertext: "refresh"}, claimAllowed: true}
	packager := NewRequestAuditUploadPackager(audits, uploads, groups, accounts, root, filepath.Join(root, "uploads"))
	accountService := NewBaiduNetdiskService(accounts, workerOAuthClient{}, workerCipher{})
	client := &workerUploadClient{}
	worker := &RequestAuditUploadWorker{accounts: accounts, uploads: uploads, packager: packager, client: client, service: accountService, partSize: 4 << 20, maxRetry: 5}

	if err := worker.processAccount(context.Background(), account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}
	if uploads.item.Status != BaiduUploadItemUploaded {
		t.Fatalf("item status = %q, want uploaded", uploads.item.Status)
	}
	if uploads.job.Status != BaiduUploadJobCompleted {
		t.Fatalf("job status = %q, want completed", uploads.job.Status)
	}
	if uploads.job.UploadID != "upload-worker" {
		t.Fatalf("job upload id = %q, want upload-worker", uploads.job.UploadID)
	}
	if uploads.completionCallCount() != 1 {
		t.Fatalf("completion transaction calls = %d, want 1", uploads.completionCallCount())
	}
	if uploads.job.LocalPath == "" {
		t.Fatal("completed job did not retain archive path for cleanup verification")
	}
	if _, err := os.Stat(uploads.job.LocalPath); err != nil {
		t.Fatalf("completed local archive must remain until reconciliation, stat error = %v", err)
	}
	if accounts.claims != 1 || accounts.releases != 1 {
		t.Fatalf("account lease calls = claim %d release %d, want 1/1", accounts.claims, accounts.releases)
	}
	require.Equal(t, int64(8<<20), client.lastPartSize())
}

func TestRequestAuditUploadWorkerRuntimeUsesSharedBudgetAndAccountLimits(t *testing.T) {
	repo := &baiduRuntimeSettingRepo{values: map[string]string{
		SettingKeyBaiduNetdiskCompressionConcurrency: "3",
		SettingKeyBaiduNetdiskUploadBufferBudget:     fmt.Sprint(48 << 20),
		SettingKeyBaiduNetdiskLocalArchiveMax:        fmt.Sprint(8 << 30),
	}}
	worker := &RequestAuditUploadWorker{
		uploadRoot:      t.TempDir(),
		runtimeSettings: NewBaiduNetdiskRuntimeSettingsService(repo),
	}
	accounts := []BaiduNetdiskAccount{
		{ID: 1, UploadConcurrency: 1, PartSizeBytes: 4 << 20},
		{ID: 2, UploadConcurrency: 3, PartSizeBytes: 16 << 20},
	}

	require.NoError(t, worker.applyRuntimeSettings(context.Background(), accounts))
	require.Equal(t, 1, worker.accountUploadConcurrency(accounts[0]))
	require.Equal(t, 3, worker.accountUploadConcurrency(accounts[1]))
	require.Equal(t, int64(16<<20), worker.accountPartSize(accounts[1]))
	require.Equal(t, 2, cap(worker.uploadSlots), "48 MiB budget must use the largest 16 MiB account part plus overhead")
	require.Equal(t, 3, cap(worker.compressionSlots))
	require.Equal(t, int64(8<<30), worker.resources.localArchiveMaxBytes)
}

func TestRequestAuditUploadWorkerResourcePressureDefersPackagingButAllowsReadyUpload(t *testing.T) {
	t.Run("defer new packaging", func(t *testing.T) {
		worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
		guard := NewRequestAuditUploadResourceGuard(worker.packager.uploadRoot, 1)
		guard.diskUsage = func(string) (*disk.UsageStat, error) { return &disk.UsageStat{Free: 1 << 30}, nil }
		worker.resources = guard

		err := worker.processAccount(context.Background(), accounts.account)

		require.NoError(t, err)
		require.Equal(t, 0, uploads.createJobCallCount())
		require.Equal(t, 0, client.callCount())
		require.Equal(t, BaiduUploadItemPending, uploads.item.Status)
	})

	t.Run("continue ready upload", func(t *testing.T) {
		worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPackaged, 0, time.Time{})
		archivePath := workerArchivePath(t, worker, "ready.tar.gz")
		payload := []byte("ready archive")
		require.NoError(t, os.WriteFile(archivePath, payload, 0o600))
		digest, err := hashFileSHA256(archivePath)
		require.NoError(t, err)
		uploads.job = BaiduNetdiskUploadJob{ID: 11, ItemID: uploads.item.ID, AccountID: accounts.account.ID, ModelGroupID: uploads.item.ModelGroupID, RemotePath: "/apps/sub2api/gpt-5/ready.tar.gz", LocalPath: archivePath, Size: int64(len(payload)), SHA256: digest, Status: BaiduUploadJobReady}
		guard := NewRequestAuditUploadResourceGuard(worker.packager.uploadRoot, 1)
		guard.diskUsage = func(string) (*disk.UsageStat, error) { return &disk.UsageStat{Free: 1 << 30}, nil }
		worker.resources = guard

		err = worker.processAccount(context.Background(), accounts.account)

		require.NoError(t, err)
		require.Equal(t, 1, client.callCount())
		require.Equal(t, BaiduUploadJobCompleted, uploads.job.Status)
	})
}

func TestRequestAuditUploadWorkerProcessesV2BatchThroughLeases(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	expiresAt := time.Now().Add(48 * time.Hour)
	account := BaiduNetdiskAccount{ID: 9, UID: "uid-9", RemoteRoot: "/apps/sub2api", Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt}
	baseAccounts := &workerAccountRepository{account: account, credential: BaiduNetdiskAccountCredential{BaiduNetdiskAccount: account, AccessTokenCiphertext: "access", RefreshTokenCiphertext: "refresh", TokenVersion: 3}, claimAllowed: true}
	accounts := &batchWorkerAccountRepository{workerAccountRepository: baseAccounts}
	uploads := &batchWorkerUploadRepository{statefulWorkerUploadRepository: &statefulWorkerUploadRepository{item: batch.Items[0]}}
	uploads.batch = batch
	client := &workerUploadClient{}
	accountService := NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{}, workerCipher{})
	worker := &RequestAuditUploadWorker{accounts: accounts, uploads: uploads, packager: packager, client: client, service: accountService, partSize: 4 << 20, maxRetry: 5, leaseDuration: 15 * time.Minute, owner: "batch-worker"}

	err := worker.processAccount(context.Background(), account)

	require.NoError(t, err)
	require.Equal(t, 1, client.callCount())
	require.Equal(t, BaiduUploadJobCompleted, uploads.job.Status)
	require.Equal(t, BaiduUploadItemUploaded, uploads.item.Status)
	require.Equal(t, 1, uploads.planCalls)
	require.Equal(t, 1, uploads.packagingClaims)
	require.Equal(t, 1, uploads.uploadClaims)
}

func TestRequestAuditUploadWorkerRenewsPackagingLeaseWhileWaitingForCompression(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	uploads := &batchWorkerUploadRepository{statefulWorkerUploadRepository: &statefulWorkerUploadRepository{job: batch.Job}, batch: batch}
	slots := make(chan struct{}, 1)
	slots <- struct{}{}
	worker := &RequestAuditUploadWorker{
		uploads: uploads, packager: packager, compressionSlots: slots,
		leaseDuration: 30 * time.Millisecond, releaseTimeout: time.Second,
	}
	result := make(chan error, 1)
	go func() {
		_, err := worker.packageNextBatch(context.Background(), batch.Job.AccountID, "batch-worker", uploads)
		result <- err
	}()

	time.Sleep(80 * time.Millisecond)
	uploads.mu.Lock()
	renewCalls := uploads.renewCalls
	uploads.mu.Unlock()
	<-slots

	require.NoError(t, <-result)
	require.Greater(t, renewCalls, 0)
}

func TestRequestAuditUploadWorkerBatchQuotaShortageRequeuesOnce(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	expiresAt := time.Now().Add(48 * time.Hour)
	account := BaiduNetdiskAccount{ID: 9, UID: "uid-9", Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt}
	baseAccounts := &workerAccountRepository{account: account, credential: BaiduNetdiskAccountCredential{BaiduNetdiskAccount: account, AccessTokenCiphertext: "access", RefreshTokenCiphertext: "refresh", TokenVersion: 3}, claimAllowed: true}
	accounts := &batchWorkerAccountRepository{workerAccountRepository: baseAccounts}
	uploads := &batchWorkerUploadRepository{statefulWorkerUploadRepository: &statefulWorkerUploadRepository{item: batch.Items[0]}, batch: batch}
	client := &workerUploadClient{}
	accountService := NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{profile: BaiduUserProfile{UID: "uid-9", QuotaTotal: 8 << 20}}, workerCipher{})
	worker := &RequestAuditUploadWorker{accounts: accounts, uploads: uploads, packager: packager, client: client, service: accountService, partSize: 4 << 20, maxRetry: 5, leaseDuration: 15 * time.Minute, releaseTimeout: time.Second, owner: "batch-worker"}

	err := worker.processAccount(context.Background(), account)

	require.NoError(t, err)
	require.Zero(t, client.callCount())
	require.Equal(t, 1, uploads.uploadClaims)
	require.Equal(t, BaiduUploadJobUploading, uploads.job.Status)
	require.Equal(t, 1, uploads.job.Attempts)
	require.NotNil(t, uploads.job.LeaseUntil)
	require.True(t, uploads.job.LeaseUntil.Before(time.Now().UTC()))
}

func TestRequestAuditUploadWorkerBatchRefreshesOnceAfterUnauthorized(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	expiresAt := time.Now().Add(48 * time.Hour)
	account := BaiduNetdiskAccount{ID: 9, UID: "uid-9", Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt}
	baseAccounts := &workerAccountRepository{account: account, credential: BaiduNetdiskAccountCredential{BaiduNetdiskAccount: account, AccessTokenCiphertext: "access", RefreshTokenCiphertext: "refresh", TokenVersion: 3}, claimAllowed: true}
	accounts := &batchWorkerAccountRepository{workerAccountRepository: baseAccounts}
	uploads := &batchWorkerUploadRepository{statefulWorkerUploadRepository: &statefulWorkerUploadRepository{item: batch.Items[0]}, batch: batch}
	client := &workerUploadClient{errs: []error{&baiduUploadHTTPError{StatusCode: http.StatusUnauthorized}, nil}}
	accountService := NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{}, workerCipher{})
	worker := &RequestAuditUploadWorker{accounts: accounts, uploads: uploads, packager: packager, client: client, service: accountService, partSize: 4 << 20, maxRetry: 5, leaseDuration: 15 * time.Minute, releaseTimeout: time.Second, owner: "batch-worker"}

	err := worker.processAccount(context.Background(), account)

	require.NoError(t, err)
	require.Equal(t, 2, client.callCount())
	require.Equal(t, []string{"access", "refreshed-access"}, client.tokens)
	require.Equal(t, BaiduUploadJobCompleted, uploads.job.Status)
	require.Equal(t, BaiduUploadItemUploaded, uploads.item.Status)
}

func TestRequestAuditUploadWorkerCarriesUploadIDAcrossUnauthorizedRetry(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	expiresAt := time.Now().Add(48 * time.Hour)
	account := BaiduNetdiskAccount{ID: 9, UID: "uid-9", Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt}
	baseAccounts := &workerAccountRepository{account: account, credential: BaiduNetdiskAccountCredential{BaiduNetdiskAccount: account, AccessTokenCiphertext: "access", RefreshTokenCiphertext: "refresh", TokenVersion: 3}, claimAllowed: true}
	accounts := &batchWorkerAccountRepository{workerAccountRepository: baseAccounts}
	uploads := &batchWorkerUploadRepository{statefulWorkerUploadRepository: &statefulWorkerUploadRepository{item: batch.Items[0]}, batch: batch}
	client := &workerUploadClient{
		errs: []error{&baiduUploadHTTPError{StatusCode: http.StatusUnauthorized}, nil},
		results: []BaiduNetdiskUploadResult{
			{UploadID: "upload-before-refresh"},
			{},
		},
	}
	accountService := NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{}, workerCipher{})
	worker := &RequestAuditUploadWorker{accounts: accounts, uploads: uploads, packager: packager, client: client, service: accountService, partSize: 4 << 20, maxRetry: 5, leaseDuration: 15 * time.Minute, releaseTimeout: time.Second, owner: "batch-worker"}

	err := worker.processAccount(context.Background(), account)

	require.NoError(t, err)
	require.Len(t, client.jobs, 2)
	require.Equal(t, "upload-before-refresh", client.jobs[1].UploadID)
	require.Equal(t, 1, uploads.checkpointCalls)
	require.Equal(t, "upload-before-refresh", uploads.job.UploadID)
	require.Equal(t, BaiduUploadJobCompleted, uploads.job.Status)
}

func TestRequestAuditUploadWorkerRequeuesBatchWhenForcedRefreshRequiresReauthorization(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	expiresAt := time.Now().Add(48 * time.Hour)
	account := BaiduNetdiskAccount{ID: 9, UID: "uid-9", Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt}
	baseAccounts := &workerAccountRepository{account: account, credential: BaiduNetdiskAccountCredential{BaiduNetdiskAccount: account, AccessTokenCiphertext: "access", RefreshTokenCiphertext: "refresh", TokenVersion: 3}, claimAllowed: true}
	accounts := &batchWorkerAccountRepository{workerAccountRepository: baseAccounts}
	uploads := &batchWorkerUploadRepository{statefulWorkerUploadRepository: &statefulWorkerUploadRepository{item: batch.Items[0]}, batch: batch}
	client := &workerUploadClient{errs: []error{&baiduUploadHTTPError{StatusCode: http.StatusUnauthorized}}}
	accountService := NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{refreshErr: errors.New("invalid refresh token")}, workerCipher{})
	worker := &RequestAuditUploadWorker{accounts: accounts, uploads: uploads, packager: packager, client: client, service: accountService, partSize: 4 << 20, maxRetry: 5, leaseDuration: 15 * time.Minute, releaseTimeout: time.Second, owner: "batch-worker"}

	err := worker.processAccount(context.Background(), account)

	require.NoError(t, err)
	require.Equal(t, 1, client.callCount())
	require.Equal(t, BaiduNetdiskStatusReauth, accounts.account.Status)
	require.Equal(t, BaiduUploadJobUploading, uploads.job.Status)
	require.Equal(t, 1, uploads.job.Attempts)
	require.NotNil(t, uploads.job.LeaseUntil)
	require.True(t, uploads.job.LeaseUntil.Before(time.Now().UTC()))
}

func TestRequestAuditUploadWorkerCheckpointsUploadIDOnFailedBatchUpload(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	expiresAt := time.Now().Add(48 * time.Hour)
	account := BaiduNetdiskAccount{ID: 9, UID: "uid-9", Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt}
	baseAccounts := &workerAccountRepository{account: account, credential: BaiduNetdiskAccountCredential{BaiduNetdiskAccount: account, AccessTokenCiphertext: "access", RefreshTokenCiphertext: "refresh", TokenVersion: 3}, claimAllowed: true}
	accounts := &batchWorkerAccountRepository{workerAccountRepository: baseAccounts}
	uploads := &batchWorkerUploadRepository{statefulWorkerUploadRepository: &statefulWorkerUploadRepository{item: batch.Items[0]}, batch: batch}
	client := &workerUploadClient{errs: []error{errors.New("baidu request status 503")}}
	accountService := NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{}, workerCipher{})
	worker := &RequestAuditUploadWorker{accounts: accounts, uploads: uploads, packager: packager, client: client, service: accountService, partSize: 4 << 20, maxRetry: 5, leaseDuration: 15 * time.Minute, releaseTimeout: time.Second, owner: "batch-worker"}

	err := worker.processAccount(context.Background(), account)

	require.Error(t, err)
	require.Equal(t, 1, uploads.checkpointCalls)
	require.Equal(t, "upload-worker", uploads.job.UploadID)
}

func TestRequestAuditUploadWorkerRenewsUploadLeaseDuringFinalization(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	expiresAt := time.Now().Add(48 * time.Hour)
	account := BaiduNetdiskAccount{ID: 9, UID: "uid-9", Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt}
	baseAccounts := &workerAccountRepository{account: account, credential: BaiduNetdiskAccountCredential{BaiduNetdiskAccount: account, AccessTokenCiphertext: "access", RefreshTokenCiphertext: "refresh", TokenVersion: 3}, claimAllowed: true}
	accounts := &batchWorkerAccountRepository{workerAccountRepository: baseAccounts}
	entered := make(chan struct{})
	release := make(chan struct{})
	uploads := &batchWorkerUploadRepository{
		statefulWorkerUploadRepository:    &statefulWorkerUploadRepository{item: batch.Items[0]},
		batch:                             batch,
		completionEntered:                 entered,
		completionRelease:                 release,
		waitForRenewRejectAfterCompletion: true,
		renewRejected:                     make(chan struct{}),
	}
	client := &workerUploadClient{}
	accountService := NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{}, workerCipher{})
	worker := &RequestAuditUploadWorker{accounts: accounts, uploads: uploads, packager: packager, client: client, service: accountService, partSize: 4 << 20, maxRetry: 5, leaseDuration: 30 * time.Millisecond, releaseTimeout: time.Second, owner: "batch-worker"}
	done := make(chan error, 1)
	go func() { done <- worker.processAccount(context.Background(), account) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("upload completion did not start")
	}
	time.Sleep(80 * time.Millisecond)
	uploads.mu.Lock()
	renewCalls := uploads.renewCalls
	uploads.mu.Unlock()
	close(release)
	require.NoError(t, <-done)
	require.Greater(t, renewCalls, 0)
}

func TestRequestAuditUploadWorkerCombinesCompletionAndLeaseErrors(t *testing.T) {
	tests := []struct {
		name          string
		completionErr error
		applied       bool
		wantError     string
	}{
		{name: "completion error", completionErr: errors.New("completion failed"), applied: false, wantError: "completion failed"},
		{name: "completion not applied", applied: false, wantError: "completion lost its job lease"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			packager, batch, _, _ := newBatchPackagerFixture(t)
			expiresAt := time.Now().Add(48 * time.Hour)
			account := BaiduNetdiskAccount{ID: 9, UID: "uid-9", Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt}
			baseAccounts := &workerAccountRepository{account: account, credential: BaiduNetdiskAccountCredential{BaiduNetdiskAccount: account, AccessTokenCiphertext: "access", RefreshTokenCiphertext: "refresh", TokenVersion: 3}, claimAllowed: true}
			accounts := &batchWorkerAccountRepository{workerAccountRepository: baseAccounts}
			renewFailure := errors.New("forced lease renewal failure")
			uploads := &batchWorkerUploadRepository{
				statefulWorkerUploadRepository:   &statefulWorkerUploadRepository{item: batch.Items[0]},
				batch:                            batch,
				completionErr:                    tt.completionErr,
				completionApplied:                &tt.applied,
				forceRenewFailureAfterCompletion: true,
				renewFailure:                     renewFailure,
				renewRejected:                    make(chan struct{}),
			}
			worker := &RequestAuditUploadWorker{
				accounts: accounts, uploads: uploads, packager: packager, client: &workerUploadClient{},
				service:  NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{}, workerCipher{}),
				partSize: 4 << 20, maxRetry: 5, leaseDuration: 30 * time.Millisecond, releaseTimeout: time.Second, owner: "batch-worker",
			}

			err := worker.processAccount(context.Background(), account)

			require.Error(t, err)
			require.ErrorContains(t, err, tt.wantError)
			require.ErrorIs(t, err, renewFailure)
		})
	}
}

func TestRequestAuditUploadWorkerKeepsLeaseWhileRequeueingInvalidV2Artifact(t *testing.T) {
	uploads := &concurrentBatchWorkerUploadRepository{
		batchWorkerUploadRepository: &batchWorkerUploadRepository{statefulWorkerUploadRepository: &statefulWorkerUploadRepository{}},
		jobs: []BaiduNetdiskUploadJob{{
			ID: 81, AccountID: 9, Status: BaiduUploadJobUploading, LeaseOwner: "batch-worker",
			ArchiveVersion: 2, LocalPath: filepath.Join(t.TempDir(), "missing.zip"), Size: 1024,
			SHA256: strings.Repeat("a", 64), FileCount: 2,
		}},
		repackageEntered: make(chan struct{}),
		repackageRelease: make(chan struct{}),
	}
	worker := &RequestAuditUploadWorker{uploads: uploads, leaseDuration: 30 * time.Millisecond, releaseTimeout: time.Second}
	quota := NewBaiduNetdiskQuotaReservation(1<<30, 0, 0)
	require.True(t, quota.Reserve(uploads.jobs[0].Size))
	done := make(chan error, 1)
	go func() {
		done <- worker.uploadBatchJob(context.Background(), uploads.jobs[0], "batch-worker", &baiduBatchAccountState{token: "access"}, quota, uploads, uploads)
	}()

	select {
	case <-uploads.repackageEntered:
	case <-time.After(time.Second):
		t.Fatal("artifact requeue did not start")
	}
	time.Sleep(80 * time.Millisecond)
	uploads.mu.Lock()
	renewCalls := uploads.renewCalls
	uploads.mu.Unlock()
	close(uploads.repackageRelease)

	require.ErrorIs(t, <-done, errBaiduBatchNeedsPackaging)
	require.Greater(t, renewCalls, 0)
}

func TestRequestAuditUploadWorkerKeepsLeaseWhileRequeueingCanceledUploadSlotWait(t *testing.T) {
	uploads := &concurrentBatchWorkerUploadRepository{
		batchWorkerUploadRepository: &batchWorkerUploadRepository{statefulWorkerUploadRepository: &statefulWorkerUploadRepository{}},
		jobs: []BaiduNetdiskUploadJob{{
			ID: 82, AccountID: 9, Status: BaiduUploadJobUploading, LeaseOwner: "batch-worker", Size: 1024, FileCount: 1,
		}},
		requeueEntered: make(chan struct{}),
		requeueRelease: make(chan struct{}),
	}
	slots := make(chan struct{}, 1)
	slots <- struct{}{}
	worker := &RequestAuditUploadWorker{uploads: uploads, uploadSlots: slots, leaseDuration: 300 * time.Millisecond, releaseTimeout: time.Second}
	quota := NewBaiduNetdiskQuotaReservation(1<<30, 0, 0)
	require.True(t, quota.Reserve(uploads.jobs[0].Size))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- worker.uploadBatchJob(ctx, uploads.jobs[0], "batch-worker", &baiduBatchAccountState{token: "access"}, quota, uploads, uploads)
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()

	select {
	case <-uploads.requeueEntered:
	case <-time.After(time.Second):
		t.Fatal("upload-slot requeue did not start")
	}
	time.Sleep(250 * time.Millisecond)
	uploads.mu.Lock()
	renewCalls := uploads.renewCalls
	uploads.mu.Unlock()
	close(uploads.requeueRelease)

	require.ErrorIs(t, <-done, context.Canceled)
	require.Greater(t, renewCalls, 0)
}

func TestRequestAuditUploadWorkerRunsReadyJobsConcurrentlyWithinAccount(t *testing.T) {
	expiresAt := time.Now().Add(48 * time.Hour)
	account := BaiduNetdiskAccount{ID: 9, UID: "uid-9", Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt}
	baseAccounts := &workerAccountRepository{account: account, credential: BaiduNetdiskAccountCredential{BaiduNetdiskAccount: account, AccessTokenCiphertext: "access", RefreshTokenCiphertext: "refresh", TokenVersion: 3}, claimAllowed: true}
	accounts := &batchWorkerAccountRepository{workerAccountRepository: baseAccounts}
	baseUploads := &batchWorkerUploadRepository{statefulWorkerUploadRepository: &statefulWorkerUploadRepository{}}
	uploads := &concurrentBatchWorkerUploadRepository{batchWorkerUploadRepository: baseUploads, jobs: []BaiduNetdiskUploadJob{
		{ID: 41, AccountID: 9, Status: BaiduUploadJobReady, Size: 1024, FileCount: 1},
		{ID: 42, AccountID: 9, Status: BaiduUploadJobReady, Size: 1024, FileCount: 1},
	}}
	client := &concurrencyWorkerUploadClient{started: make(chan struct{}), release: make(chan struct{}), expected: 2}
	accountService := NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{}, workerCipher{})
	worker := &RequestAuditUploadWorker{accounts: accounts, uploads: uploads, packager: &RequestAuditUploadPackager{}, client: client, service: accountService, uploadConcurrency: 2, partSize: 4 << 20, maxRetry: 5, leaseDuration: 15 * time.Minute, releaseTimeout: time.Second, owner: "batch-worker"}
	done := make(chan error, 1)
	go func() { done <- worker.processAccount(context.Background(), account) }()

	select {
	case <-client.started:
	case <-time.After(2 * time.Second):
		t.Fatal("two uploads did not overlap")
	}
	close(client.release)

	require.NoError(t, <-done)
	require.Equal(t, 2, client.maxConcurrency())
	require.Equal(t, []BaiduNetdiskUploadJobStatus{BaiduUploadJobCompleted, BaiduUploadJobCompleted}, uploads.statuses())
}

func TestRequestAuditUploadWorkerGlobalUploadSlotCapsAcrossJobs(t *testing.T) {
	accounts := &batchWorkerAccountRepository{workerAccountRepository: &workerAccountRepository{
		account:      BaiduNetdiskAccount{ID: 9, UID: "uid-9", Enabled: true, Status: BaiduNetdiskStatusAuthorized},
		credential:   BaiduNetdiskAccountCredential{BaiduNetdiskAccount: BaiduNetdiskAccount{ID: 9, UID: "uid-9", Enabled: true, Status: BaiduNetdiskStatusAuthorized}, AccessTokenCiphertext: "access", RefreshTokenCiphertext: "refresh", TokenVersion: 1},
		claimAllowed: true,
	}}
	baseUploads := &batchWorkerUploadRepository{statefulWorkerUploadRepository: &statefulWorkerUploadRepository{}}
	uploads := &concurrentBatchWorkerUploadRepository{batchWorkerUploadRepository: baseUploads, jobs: []BaiduNetdiskUploadJob{
		{ID: 71, AccountID: 9, Status: BaiduUploadJobUploading, LeaseOwner: "batch-worker", Size: 1024, FileCount: 1},
		{ID: 72, AccountID: 9, Status: BaiduUploadJobUploading, LeaseOwner: "batch-worker", Size: 1024, FileCount: 1},
	}}
	client := &concurrencyWorkerUploadClient{started: make(chan struct{}), release: make(chan struct{}), expected: 1}
	worker := &RequestAuditUploadWorker{accounts: accounts, uploads: uploads, client: client, service: NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{}, workerCipher{}), uploadSlots: make(chan struct{}, 1), leaseDuration: time.Second, releaseTimeout: time.Second, owner: "batch-worker"}
	quota := NewBaiduNetdiskQuotaReservation(1<<30, 0, 0)
	state := &baiduBatchAccountState{token: "access"}

	var group sync.WaitGroup
	for _, job := range uploads.jobs {
		job := job
		quota.Reserve(job.Size)
		group.Add(1)
		go func() {
			defer group.Done()
			_ = worker.uploadBatchJob(context.Background(), job, "batch-worker", state, quota, uploads, uploads)
		}()
	}
	select {
	case <-client.started:
	case <-time.After(2 * time.Second):
		t.Fatal("upload did not start")
	}
	close(client.release)
	group.Wait()
	require.Equal(t, 1, client.maxConcurrency())
}

func TestRequestAuditUploadWorkerRequeuesClaimedBatchWhenAccountIsDisabled(t *testing.T) {
	expiresAt := time.Now().Add(48 * time.Hour)
	account := BaiduNetdiskAccount{ID: 9, UID: "uid-9", Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt}
	baseAccounts := &workerAccountRepository{account: account, credential: BaiduNetdiskAccountCredential{BaiduNetdiskAccount: account, AccessTokenCiphertext: "access", RefreshTokenCiphertext: "refresh", TokenVersion: 3}, claimAllowed: true}
	accounts := &batchWorkerAccountRepository{workerAccountRepository: baseAccounts}
	baseUploads := &batchWorkerUploadRepository{statefulWorkerUploadRepository: &statefulWorkerUploadRepository{}}
	uploads := &concurrentBatchWorkerUploadRepository{
		batchWorkerUploadRepository: baseUploads,
		jobs:                        []BaiduNetdiskUploadJob{{ID: 51, AccountID: 9, Status: BaiduUploadJobReady, Size: 1024, FileCount: 1}},
		onClaim: func() {
			baseAccounts.account.Enabled = false
			baseAccounts.credential.Enabled = false
		},
	}
	client := &workerUploadClient{}
	accountService := NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{}, workerCipher{})
	worker := &RequestAuditUploadWorker{accounts: accounts, uploads: uploads, packager: &RequestAuditUploadPackager{}, client: client, service: accountService, uploadConcurrency: 1, partSize: 4 << 20, maxRetry: 5, leaseDuration: 15 * time.Minute, releaseTimeout: time.Second, owner: "batch-worker"}

	err := worker.processAccount(context.Background(), account)

	require.NoError(t, err)
	require.Zero(t, client.callCount())
	require.Equal(t, []BaiduNetdiskUploadJobStatus{BaiduUploadJobReady}, uploads.statuses())
}

func TestRequestAuditUploadWorkerReturnsMissingV2ArtifactToPackaging(t *testing.T) {
	expiresAt := time.Now().Add(48 * time.Hour)
	account := BaiduNetdiskAccount{ID: 9, UID: "uid-9", Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt}
	baseAccounts := &workerAccountRepository{account: account, credential: BaiduNetdiskAccountCredential{BaiduNetdiskAccount: account, AccessTokenCiphertext: "access", RefreshTokenCiphertext: "refresh", TokenVersion: 3}, claimAllowed: true}
	accounts := &batchWorkerAccountRepository{workerAccountRepository: baseAccounts}
	baseUploads := &batchWorkerUploadRepository{statefulWorkerUploadRepository: &statefulWorkerUploadRepository{}}
	uploads := &concurrentBatchWorkerUploadRepository{batchWorkerUploadRepository: baseUploads, jobs: []BaiduNetdiskUploadJob{{
		ID: 61, AccountID: 9, Status: BaiduUploadJobReady, ArchiveVersion: 2, LocalPath: filepath.Join(t.TempDir(), "missing.zip"), Size: 1024, SHA256: strings.Repeat("a", 64), FileCount: 2,
	}}}
	client := &workerUploadClient{}
	accountService := NewBaiduNetdiskService(accounts, batchWorkerOAuthClient{}, workerCipher{})
	worker := &RequestAuditUploadWorker{accounts: accounts, uploads: uploads, packager: &RequestAuditUploadPackager{}, client: client, service: accountService, uploadConcurrency: 1, partSize: 4 << 20, maxRetry: 5, leaseDuration: 15 * time.Minute, releaseTimeout: time.Second, owner: "batch-worker"}

	err := worker.processAccount(context.Background(), account)

	require.NoError(t, err)
	require.Zero(t, client.callCount())
	require.Equal(t, []BaiduNetdiskUploadJobStatus{BaiduUploadJobPackaging}, uploads.statuses())
}

func TestRequestAuditUploadWorkerDoesNotCleanSourceWhenRemoteUploadFails(t *testing.T) {
	worker, _, uploads, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	client.err = errors.New("baidu request status 503")
	cleaner := &fakeRequestAuditSourceCleaner{}
	prepareWorkerRunOnce(worker, uploads, cleaner)

	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if cleaner.callCount() != 0 {
		t.Fatalf("source cleaner calls = %d, want 0 after remote failure", cleaner.callCount())
	}
	if uploads.completionCallCount() != 0 {
		t.Fatalf("completion transaction calls = %d, want 0 after remote failure", uploads.completionCallCount())
	}
}

func TestRequestAuditUploadWorkerPreservesArchiveAfterTerminalUploadFailure(t *testing.T) {
	tests := []struct {
		name        string
		attempts    int
		uploadError error
	}{
		{name: "non retryable error", uploadError: errors.New("baidu request status 400")},
		{name: "retry limit reached", attempts: 4, uploadError: errors.New("baidu request status 503")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPackaged, tt.attempts, time.Time{})
			archivePath := workerArchivePath(t, worker, "failed-upload.tar.gz")
			archive := []byte("archive")
			if err := os.WriteFile(archivePath, archive, 0o600); err != nil {
				t.Fatal(err)
			}
			archiveSHA, err := hashFileSHA256(archivePath)
			if err != nil {
				t.Fatal(err)
			}
			uploads.job = BaiduNetdiskUploadJob{
				ID: 11, ItemID: uploads.item.ID, ModelGroupID: uploads.item.ModelGroupID, ModelName: uploads.item.ModelName,
				AccountID: accounts.account.ID, RemotePath: "/apps/sub2api/gpt-5/a.tar.gz", LocalPath: archivePath,
				Size: int64(len(archive)), SHA256: archiveSHA, Status: BaiduUploadJobReady, Attempts: tt.attempts,
			}
			client.err = tt.uploadError

			if err := worker.processAccount(context.Background(), accounts.account); err != nil {
				t.Fatalf("processAccount() error = %v", err)
			}

			if uploads.job.Status != BaiduUploadJobFailed || uploads.item.Status != BaiduUploadItemFailed {
				t.Fatalf("terminal states = job %q item %q, want failed/failed", uploads.job.Status, uploads.item.Status)
			}
			if uploads.job.Attempts != worker.attemptLimit() || uploads.item.Attempts != worker.attemptLimit() {
				t.Fatalf("terminal attempts = job %d item %d, want %d", uploads.job.Attempts, uploads.item.Attempts, worker.attemptLimit())
			}
			if uploads.job.LocalPath != archivePath || uploads.job.SHA256 != archiveSHA {
				t.Fatalf("terminal artifact changed = path %q sha %q, want original", uploads.job.LocalPath, uploads.job.SHA256)
			}
			if _, err := os.Stat(archivePath); err != nil {
				t.Fatalf("terminal upload failure removed retry archive: %v", err)
			}
		})
	}
}

func TestRequestAuditUploadWorkerReusesValidMultiItemArchiveWithoutRepackaging(t *testing.T) {
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPackaged, 0, time.Time{})
	archivePath := workerArchivePath(t, worker, "batch.tar.gz")
	archive := []byte("existing batch archive")
	if err := os.WriteFile(archivePath, archive, 0o600); err != nil {
		t.Fatal(err)
	}
	archiveSHA, err := hashFileSHA256(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	uploads.job = BaiduNetdiskUploadJob{
		ID: 11, FileCount: 2, ModelGroupID: uploads.item.ModelGroupID, AccountID: accounts.account.ID,
		RemotePath: "/apps/sub2api/gpt-5/batch.tar.gz", LocalPath: archivePath, Size: int64(len(archive)), SHA256: archiveSHA,
		Status: BaiduUploadJobReady,
	}

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}

	if uploads.createJobCallCount() != 0 {
		t.Fatalf("CreateJob calls = %d, want 0 for a reusable multi-item archive", uploads.createJobCallCount())
	}
	if client.callCount() != 1 {
		t.Fatalf("upload calls = %d, want 1", client.callCount())
	}
	uploaded := client.lastJob()
	if uploaded.LocalPath != archivePath || uploaded.Size != int64(len(archive)) || uploaded.SHA256 != archiveSHA {
		t.Fatalf("uploaded artifact = path %q size %d sha %q, want original aggregate artifact", uploaded.LocalPath, uploaded.Size, uploaded.SHA256)
	}
}

func TestRequestAuditUploadWorkerMarksInvalidMultiItemArchiveFailedWithoutSingleItemRepackaging(t *testing.T) {
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPackaged, 0, time.Time{})
	archivePath := workerArchivePath(t, worker, "batch-invalid.tar.gz")
	archive := []byte("existing batch archive")
	if err := os.WriteFile(archivePath, archive, 0o600); err != nil {
		t.Fatal(err)
	}
	leaseUntil := time.Now().Add(time.Hour)
	uploads.job = BaiduNetdiskUploadJob{
		ID: 11, FileCount: 2, ModelGroupID: uploads.item.ModelGroupID, AccountID: accounts.account.ID,
		RemotePath: "/apps/sub2api/gpt-5/batch.tar.gz", LocalPath: archivePath, Size: int64(len(archive)), SHA256: strings.Repeat("0", 64),
		Status: BaiduUploadJobReady, LeaseOwner: "stale-worker", LeaseUntil: &leaseUntil,
	}

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}

	if uploads.createJobCallCount() != 0 {
		t.Fatalf("CreateJob calls = %d, want 0 for an invalid multi-item archive", uploads.createJobCallCount())
	}
	if client.callCount() != 0 {
		t.Fatalf("upload calls = %d, want 0 for an invalid multi-item archive", client.callCount())
	}
	if uploads.job.Status != BaiduUploadJobFailed || uploads.item.Status != BaiduUploadItemPackaged {
		t.Fatalf("invalid aggregate state changed = job %q item %q", uploads.job.Status, uploads.item.Status)
	}
	if uploads.job.LastError != "multi-item upload archive is unavailable; batch repackaging is unavailable" {
		t.Fatalf("invalid aggregate error = %q", uploads.job.LastError)
	}
	if uploads.job.LeaseOwner != "" || uploads.job.LeaseUntil != nil {
		t.Fatalf("invalid aggregate lease was retained = owner %q until %v", uploads.job.LeaseOwner, uploads.job.LeaseUntil)
	}
	if uploads.job.LocalPath != archivePath || uploads.job.Size != int64(len(archive)) || uploads.job.SHA256 != strings.Repeat("0", 64) {
		t.Fatalf("invalid aggregate metadata changed = path %q size %d sha %q", uploads.job.LocalPath, uploads.job.Size, uploads.job.SHA256)
	}
}

func TestRequestAuditUploadWorkerMarksInvalidReadySingleItemArchiveFailedWithoutRepackaging(t *testing.T) {
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPackaged, 0, time.Time{})
	missingPath := workerArchivePath(t, worker, "missing-ready.tar.gz")
	leaseUntil := time.Now().Add(time.Hour)
	uploads.job = BaiduNetdiskUploadJob{
		ID: 11, ItemID: uploads.item.ID, FileCount: 1, ModelGroupID: uploads.item.ModelGroupID, ModelName: uploads.item.ModelName, AccountID: accounts.account.ID,
		RemotePath: "/apps/sub2api/gpt-5/missing.tar.gz", LocalPath: missingPath, UploadID: "old-upload-id", Size: 123, SHA256: strings.Repeat("0", 64),
		Status: BaiduUploadJobReady, LeaseOwner: "stale-worker", LeaseUntil: &leaseUntil,
	}

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}

	if uploads.createJobCallCount() != 0 {
		t.Fatalf("CreateJob calls = %d, want 0 until RetryJob clears the old upload checkpoint", uploads.createJobCallCount())
	}
	if client.callCount() != 0 {
		t.Fatalf("upload calls = %d, want 0 for an invalid ready single-item archive", client.callCount())
	}
	if uploads.job.Status != BaiduUploadJobFailed || uploads.item.Status != BaiduUploadItemPackaged {
		t.Fatalf("invalid single-item state = job %q item %q, want failed/packaged", uploads.job.Status, uploads.item.Status)
	}
	if uploads.job.LastError != "single-item upload archive is unavailable; retry job before repackaging" {
		t.Fatalf("invalid single-item error = %q", uploads.job.LastError)
	}
	if uploads.job.LeaseOwner != "" || uploads.job.LeaseUntil != nil {
		t.Fatalf("invalid single-item lease was retained = owner %q until %v", uploads.job.LeaseOwner, uploads.job.LeaseUntil)
	}
	if uploads.job.UploadID != "old-upload-id" || uploads.job.LocalPath != missingPath || uploads.job.Size != 123 || uploads.job.SHA256 != strings.Repeat("0", 64) {
		t.Fatalf("invalid single-item checkpoint changed = upload %q path %q size %d sha %q", uploads.job.UploadID, uploads.job.LocalPath, uploads.job.Size, uploads.job.SHA256)
	}
}

func TestRequestAuditUploadWorkerRebuildsInvalidSingleItemArchive(t *testing.T) {
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPackaged, 0, time.Time{})
	missingPath := workerArchivePath(t, worker, "missing-packaging.tar.gz")
	uploads.job = BaiduNetdiskUploadJob{
		ID: 11, ItemID: uploads.item.ID, FileCount: 1, ModelGroupID: uploads.item.ModelGroupID, ModelName: uploads.item.ModelName, AccountID: accounts.account.ID,
		RemotePath: "/apps/sub2api/gpt-5/missing.tar.gz", LocalPath: missingPath, Size: 123, SHA256: strings.Repeat("0", 64),
		Status: BaiduUploadJobPackaging,
	}

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}

	if uploads.createJobCallCount() != 1 {
		t.Fatalf("CreateJob calls = %d, want 1 for legacy single-item rebuild", uploads.createJobCallCount())
	}
	if client.callCount() != 1 {
		t.Fatalf("upload calls = %d, want 1 after single-item rebuild", client.callCount())
	}
	rebuilt := client.lastJob()
	if rebuilt.ID != 11 || rebuilt.LocalPath == missingPath || rebuilt.Size <= 0 || rebuilt.SHA256 == "" {
		t.Fatalf("rebuilt job = id %d path %q size %d sha %q, want original ID with new artifact", rebuilt.ID, rebuilt.LocalPath, rebuilt.Size, rebuilt.SHA256)
	}
	if _, err := os.Stat(rebuilt.LocalPath); err != nil {
		t.Fatalf("rebuilt archive is unavailable: %v", err)
	}
}

func TestRequestAuditUploadWorkerMarksPackagingJobFailedWhenRepackagingFails(t *testing.T) {
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	uploads.job = BaiduNetdiskUploadJob{
		ID: 11, ItemID: uploads.item.ID, FileCount: 1, ModelGroupID: uploads.item.ModelGroupID, ModelName: uploads.item.ModelName, AccountID: accounts.account.ID,
		RemotePath: "/apps/sub2api/gpt-5/rebuilt.tar.gz", Status: BaiduUploadJobPackaging,
	}
	audits := worker.packager.audits.(*fakePackagerAuditRepository)
	sourcePath := filepath.Join(worker.packager.sourceRoot, filepath.FromSlash(audits.index.FilePath))
	if err := os.Remove(sourcePath); err != nil {
		t.Fatalf("remove source audit file: %v", err)
	}

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}

	if uploads.createJobCallCount() != 0 || client.callCount() != 0 {
		t.Fatalf("failed repackaging calls = create job %d upload %d, want 0/0", uploads.createJobCallCount(), client.callCount())
	}
	if uploads.job.Status != BaiduUploadJobFailed || uploads.item.Status != BaiduUploadItemFailed {
		t.Fatalf("failed repackaging state = job %q item %q, want failed/failed", uploads.job.Status, uploads.item.Status)
	}
	if uploads.job.LastError == "" || uploads.job.LastError != uploads.item.LastError {
		t.Fatalf("failed repackaging errors = job %q item %q, want matching non-empty errors", uploads.job.LastError, uploads.item.LastError)
	}
}

func TestRequestAuditUploadWorkerKeepsInitialPackagingFailureJobless(t *testing.T) {
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	audits := worker.packager.audits.(*fakePackagerAuditRepository)
	sourcePath := filepath.Join(worker.packager.sourceRoot, filepath.FromSlash(audits.index.FilePath))
	if err := os.Remove(sourcePath); err != nil {
		t.Fatalf("remove source audit file: %v", err)
	}

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}

	if uploads.job.ID != 0 || uploads.createJobCallCount() != 0 || client.callCount() != 0 {
		t.Fatalf("initial packaging failure = job %d create job %d upload %d, want 0/0/0", uploads.job.ID, uploads.createJobCallCount(), client.callCount())
	}
	if uploads.item.Status != BaiduUploadItemFailed || uploads.item.LastError == "" {
		t.Fatalf("initial packaging item = status %q error %q, want failed with error", uploads.item.Status, uploads.item.LastError)
	}
}

func TestRequestAuditUploadWorkerDoesNotMisclassifyExistingJobLookupFailureAsPackagingFailure(t *testing.T) {
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	lookupErr := errors.New("list existing jobs failed")
	uploads.listJobsErr = lookupErr

	err := worker.processAccount(context.Background(), accounts.account)

	if !errors.Is(err, lookupErr) {
		t.Fatalf("processAccount() error = %v, want %v", err, lookupErr)
	}
	if uploads.item.Status != BaiduUploadItemPending || uploads.item.Attempts != 0 || uploads.item.LastError != "" {
		t.Fatalf("lookup failure changed item = status %q attempts %d error %q", uploads.item.Status, uploads.item.Attempts, uploads.item.LastError)
	}
	if uploads.createJobCallCount() != 0 || client.callCount() != 0 {
		t.Fatalf("lookup failure calls = create job %d upload %d, want 0/0", uploads.createJobCallCount(), client.callCount())
	}
}

func TestRequestAuditUploadWorkerDoesNotCleanSourceBeforeCompletionCommits(t *testing.T) {
	tests := []struct {
		name          string
		completionErr error
		completionOK  *bool
		wantErr       bool
	}{
		{name: "transaction error", completionErr: errors.New("commit failed"), wantErr: true},
		{name: "stale uncommitted result", completionOK: boolPointer(false)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			worker, _, uploads, _ := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
			uploads.completionErr = tt.completionErr
			uploads.completionOK = tt.completionOK
			cleaner := &fakeRequestAuditSourceCleaner{}
			prepareWorkerRunOnce(worker, uploads, cleaner)

			err := worker.RunOnce(context.Background())
			if (err != nil) != tt.wantErr {
				t.Fatalf("RunOnce() error = %v, wantErr %v", err, tt.wantErr)
			}
			if cleaner.callCount() != 0 {
				t.Fatalf("source cleaner calls = %d, want 0 before commit", cleaner.callCount())
			}
			if uploads.item.CleanupStatus == BaiduCleanupCompleted {
				t.Fatal("uncommitted upload was marked cleaned")
			}
			if uploads.job.LocalPath == "" {
				t.Fatal("uncommitted upload lost its local archive path")
			}
			if _, statErr := os.Stat(uploads.job.LocalPath); statErr != nil {
				t.Fatalf("uncommitted upload archive was removed: %v", statErr)
			}
		})
	}
}

func TestRequestAuditUploadWorkerCleansCommittedSourceInSameRun(t *testing.T) {
	now := time.Date(2026, 8, 16, 11, 0, 0, 0, time.UTC)
	worker, _, uploads, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	worker.now = func() time.Time { return now }
	cleaner := &fakeRequestAuditSourceCleaner{}
	prepareWorkerRunOnce(worker, uploads, cleaner)

	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if client.callCount() != 1 || uploads.completionCallCount() != 1 {
		t.Fatalf("upload/completion calls = %d/%d, want 1/1", client.callCount(), uploads.completionCallCount())
	}
	if cleaner.callCount() != 1 {
		t.Fatalf("source cleaner calls = %d, want 1", cleaner.callCount())
	}
	cleaned := cleaner.lastItem()
	if cleaned.ID != uploads.item.SourceAuditFileID || cleaned.RequestID != uploads.item.SourceRequestID || cleaned.FilePath != uploads.item.SourcePath {
		t.Fatalf("cleaner source identity = %+v, want persisted upload snapshot", cleaned)
	}
	if cleaned.FileSize != uploads.item.SourceSize || cleaned.SHA256 != uploads.item.SourceSHA256 || cleaned.RequestedModel != uploads.item.ModelName {
		t.Fatalf("cleaner source integrity = %+v, want persisted upload snapshot", cleaned)
	}
	if uploads.item.CleanupStatus != BaiduCleanupCompleted || uploads.item.CleanedAt == nil || !uploads.item.CleanedAt.Equal(now) {
		t.Fatalf("cleanup result = status %q cleaned_at %v, want completed at %v", uploads.item.CleanupStatus, uploads.item.CleanedAt, now)
	}
}

func TestRequestAuditUploadWorkerRoutesPendingCleanupToPersistedStorageLocation(t *testing.T) {
	worker, _, uploads, _ := newWorkerFixture(t, BaiduUploadItemUploaded, 0, time.Time{})
	uploads.item.CleanupStatus = BaiduCleanupPending
	uploads.item.SourceStorageNodeID = "overflow-store"
	uploads.item.SourceStorageVolumeID = "archive-volume"
	worker.packager.audits.(*fakePackagerAuditRepository).index.StorageNodeID = "overflow-store"
	worker.packager.audits.(*fakePackagerAuditRepository).index.StorageVolumeID = "archive-volume"
	cleaner := &fakeRequestAuditSourceCleaner{}
	worker.cleaner = cleaner

	err := worker.processPendingCleanup(context.Background(), uploads)

	require.NoError(t, err)
	got := cleaner.lastItem()
	require.Equal(t, "overflow-store", got.StorageNodeID)
	require.Equal(t, "archive-volume", got.StorageVolumeID)
}

func TestRequestAuditUploadWorkerResolvesLegacyCleanupLocationFromAuditIndex(t *testing.T) {
	worker, _, uploads, _ := newWorkerFixture(t, BaiduUploadItemUploaded, 0, time.Time{})
	uploads.item.CleanupStatus = BaiduCleanupPending
	uploads.item.SourceStorageNodeID = ""
	uploads.item.SourceStorageVolumeID = ""
	indexed := worker.packager.audits.(*fakePackagerAuditRepository)
	indexed.index.NodeID = "first-node"
	indexed.index.StorageVolumeID = ""
	cleaner := &fakeRequestAuditSourceCleaner{}
	worker.cleaner = cleaner

	err := worker.processPendingCleanup(context.Background(), uploads)

	require.NoError(t, err)
	got := cleaner.lastItem()
	require.Equal(t, "first-node", got.NodeID)
	require.Equal(t, "first-node", got.StorageNodeID)
	require.Equal(t, "default", got.StorageVolumeID)
}

func TestRequestAuditUploadWorkerCleanupFailureRetriesWithoutReupload(t *testing.T) {
	now := time.Date(2026, 8, 16, 11, 0, 0, 0, time.UTC)
	worker, _, uploads, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	worker.now = func() time.Time { return now }
	worker.retryBase = time.Minute
	cleaner := &fakeRequestAuditSourceCleaner{err: errors.New("delete source failed")}
	prepareWorkerRunOnce(worker, uploads, cleaner)

	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("first RunOnce() error = %v", err)
	}
	if uploads.item.Status != BaiduUploadItemUploaded || uploads.item.CleanupStatus != BaiduCleanupPending {
		t.Fatalf("cleanup failure state = item %q cleanup %q, want uploaded/pending", uploads.item.Status, uploads.item.CleanupStatus)
	}
	if uploads.item.CleanupAttempts != 1 || uploads.item.CleanupNextRetryAt == nil || !uploads.item.CleanupNextRetryAt.Equal(now.Add(time.Minute)) {
		t.Fatalf("cleanup retry ledger = attempts %d next %v, want 1 and %v", uploads.item.CleanupAttempts, uploads.item.CleanupNextRetryAt, now.Add(time.Minute))
	}
	if client.callCount() != 1 || cleaner.callCount() != 1 {
		t.Fatalf("first run calls = upload %d cleaner %d, want 1/1", client.callCount(), cleaner.callCount())
	}
	archivePath := uploads.job.LocalPath
	if archivePath == "" {
		t.Fatal("cleanup failure cleared the completed archive path")
	}
	if _, err := os.Stat(archivePath); err != nil {
		t.Fatalf("cleanup failure removed the completed archive: %v", err)
	}
	if uploads.clearArchiveCallCount() != 0 {
		t.Fatalf("archive clear calls after cleanup failure = %d, want 0", uploads.clearArchiveCallCount())
	}

	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("second RunOnce() error = %v", err)
	}
	if client.callCount() != 1 {
		t.Fatalf("completed job reuploaded during cleanup backoff: calls = %d", client.callCount())
	}
	if cleaner.callCount() != 1 {
		t.Fatalf("cleaner calls during backoff = %d, want 1", cleaner.callCount())
	}
	if uploads.job.LocalPath != archivePath {
		t.Fatalf("archive path during cleanup backoff = %q, want %q", uploads.job.LocalPath, archivePath)
	}
}

func TestRequestAuditUploadWorkerRecoversPendingCleanupWhenAccountUnavailable(t *testing.T) {
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemUploaded, 0, time.Time{})
	uploads.item.CleanupStatus = BaiduCleanupPending
	accounts.account.Enabled = false
	accounts.account.Status = BaiduNetdiskStatusReauth
	accounts.credential.BaiduNetdiskAccount = accounts.account
	cleaner := &fakeRequestAuditSourceCleaner{}
	prepareWorkerRunOnce(worker, uploads, cleaner)

	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if cleaner.callCount() != 1 || uploads.item.CleanupStatus != BaiduCleanupCompleted {
		t.Fatalf("restart cleanup = calls %d status %q, want 1/completed", cleaner.callCount(), uploads.item.CleanupStatus)
	}
	if client.callCount() != 0 {
		t.Fatalf("upload calls = %d, want 0 for disabled unauthorized account", client.callCount())
	}
}

func TestRequestAuditUploadWorkerRecoversCompletedUploadWhenAccountUnavailable(t *testing.T) {
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPackaged, 0, time.Time{})
	uploads.item.CleanupStatus = BaiduCleanupWaiting
	uploads.job = BaiduNetdiskUploadJob{
		ID: 11, ItemID: uploads.item.ID, AccountID: accounts.account.ID,
		Status: BaiduUploadJobCompleted, LocalPath: workerArchivePath(t, worker, "completed-recovery.tar.gz"),
	}
	accounts.account.Enabled = false
	accounts.account.Status = BaiduNetdiskStatusReauth
	accounts.credential.BaiduNetdiskAccount = accounts.account
	cleaner := &fakeRequestAuditSourceCleaner{}
	prepareWorkerRunOnce(worker, uploads, cleaner)

	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if uploads.recoveryCallCount() != 1 {
		t.Fatalf("completion recovery calls = %d, want 1", uploads.recoveryCallCount())
	}
	if cleaner.callCount() != 1 || uploads.item.CleanupStatus != BaiduCleanupCompleted {
		t.Fatalf("recovered cleanup = calls %d status %q, want 1/completed", cleaner.callCount(), uploads.item.CleanupStatus)
	}
	if client.callCount() != 0 {
		t.Fatalf("upload calls = %d, want 0 for recovered completed upload", client.callCount())
	}
}

func TestRequestAuditUploadWorkerCompletionRepositoryUsesJobScopedRecovery(t *testing.T) {
	repositoryType := reflect.TypeOf((*BaiduNetdiskUploadCompletionRepository)(nil)).Elem()
	method, ok := repositoryType.MethodByName("RecoverCompletedUpload")
	if !ok {
		t.Fatal("RecoverCompletedUpload method is missing")
	}
	if method.Type.NumIn() != 2 {
		t.Fatalf("RecoverCompletedUpload input count = %d, want context and job ID only", method.Type.NumIn())
	}
	if method.Type.NumOut() != 3 || method.Type.Out(0).Kind() != reflect.Int {
		t.Fatalf("RecoverCompletedUpload outputs = %v, want updated count, applied flag, and error", method.Type)
	}
}

func TestRequestAuditUploadWorkerRecoversAggregatedCompletedJobWithoutItemID(t *testing.T) {
	worker, _, uploads, _ := newWorkerFixture(t, BaiduUploadItemPackaged, 0, time.Time{})
	uploads.item.CleanupStatus = BaiduCleanupWaiting
	uploads.job = BaiduNetdiskUploadJob{ID: 11, ItemID: 0, Status: BaiduUploadJobCompleted, FileCount: 2}

	if err := worker.recoverCompletedUploads(context.Background(), uploads); err != nil {
		t.Fatalf("recoverCompletedUploads() error = %v", err)
	}
	if uploads.recoveryCallCount() != 1 {
		t.Fatalf("completion recovery calls = %d, want 1", uploads.recoveryCallCount())
	}
	if uploads.item.Status != BaiduUploadItemUploaded || uploads.item.CleanupStatus != BaiduCleanupPending {
		t.Fatalf("recovered item state = status %q cleanup %q, want uploaded/pending", uploads.item.Status, uploads.item.CleanupStatus)
	}
}

func TestRequestAuditUploadWorkerTreatsMissingSourceAsCleanupSuccess(t *testing.T) {
	worker, accounts, uploads, _ := newWorkerFixture(t, BaiduUploadItemUploaded, 0, time.Time{})
	uploads.item.CleanupStatus = BaiduCleanupPending
	accounts.account.Enabled = false
	accounts.credential.Enabled = false
	worker.packager.audits.(*fakePackagerAuditRepository).getErr = sql.ErrNoRows
	indexes := &workerRequestAuditIndexWriter{}
	manager := requestaudit.NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: t.TempDir()}}, nil, indexes)
	prepareWorkerRunOnce(worker, uploads, manager)

	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if uploads.item.CleanupStatus != BaiduCleanupCompleted {
		t.Fatalf("cleanup status = %q, want completed for missing source", uploads.item.CleanupStatus)
	}
	if len(indexes.deletedIDs) != 0 {
		t.Fatalf("deleted index ids = %v, want no deletion for an already-missing source", indexes.deletedIDs)
	}
}

func TestRequestAuditUploadWorkerReconcilesCompletedArchives(t *testing.T) {
	tests := []struct {
		name       string
		createFile bool
	}{
		{name: "delete existing archive", createFile: true},
		{name: "missing archive is already clean"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			worker, accounts, uploads, _ := newWorkerFixture(t, BaiduUploadItemUploaded, 0, time.Time{})
			accounts.account.Enabled = false
			accounts.credential.Enabled = false
			archivePath := workerArchivePath(t, worker, "completed.tar.gz")
			if tt.createFile {
				if err := os.WriteFile(archivePath, []byte("archive"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			uploads.item.CleanupStatus = BaiduCleanupCompleted
			uploads.job = BaiduNetdiskUploadJob{ID: 11, ItemID: uploads.item.ID, Status: BaiduUploadJobCompleted, LocalPath: archivePath}
			uploads.job.CleanupStatus = BaiduCleanupCompleted
			prepareWorkerRunOnce(worker, uploads, &fakeRequestAuditSourceCleaner{})

			if err := worker.RunOnce(context.Background()); err != nil {
				t.Fatalf("RunOnce() error = %v", err)
			}
			if uploads.job.LocalPath != "" || uploads.clearArchiveCallCount() != 1 {
				t.Fatalf("archive reconciliation = path %q clear calls %d, want empty/1", uploads.job.LocalPath, uploads.clearArchiveCallCount())
			}
		})
	}
}

func TestRequestAuditUploadWorkerPreservesArchivePathWhenDeleteFails(t *testing.T) {
	worker, accounts, uploads, _ := newWorkerFixture(t, BaiduUploadItemUploaded, 0, time.Time{})
	accounts.account.Enabled = false
	accounts.credential.Enabled = false
	archivePath := workerArchivePath(t, worker, "non-empty-directory")
	if err := os.MkdirAll(archivePath, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(archivePath, "keep"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	uploads.item.CleanupStatus = BaiduCleanupCompleted
	uploads.job = BaiduNetdiskUploadJob{ID: 11, ItemID: uploads.item.ID, Status: BaiduUploadJobCompleted, LocalPath: archivePath, CleanupStatus: BaiduCleanupCompleted}
	prepareWorkerRunOnce(worker, uploads, &fakeRequestAuditSourceCleaner{})

	require.Error(t, worker.RunOnce(context.Background()))
	if uploads.job.LocalPath != archivePath {
		t.Fatalf("archive path = %q, want preserved %q", uploads.job.LocalPath, archivePath)
	}
	if uploads.clearArchiveCallCount() != 0 {
		t.Fatalf("clear archive calls = %d, want 0 after delete failure", uploads.clearArchiveCallCount())
	}
}

func TestRequestAuditUploadWorkerRejectsCompletedArchiveOutsideTrustedRoot(t *testing.T) {
	worker, accounts, uploads, _ := newWorkerFixture(t, BaiduUploadItemUploaded, 0, time.Time{})
	accounts.account.Enabled = false
	accounts.credential.Enabled = false
	outsidePath := filepath.Join(t.TempDir(), "outside.tar.gz")
	require.NoError(t, os.WriteFile(outsidePath, []byte("keep"), 0o600))
	uploads.item.CleanupStatus = BaiduCleanupCompleted
	uploads.job = BaiduNetdiskUploadJob{ID: 11, ItemID: uploads.item.ID, Status: BaiduUploadJobCompleted, LocalPath: outsidePath, CleanupStatus: BaiduCleanupCompleted}
	prepareWorkerRunOnce(worker, uploads, &fakeRequestAuditSourceCleaner{})

	err := worker.RunOnce(context.Background())

	require.ErrorContains(t, err, "trusted upload root")
	require.FileExists(t, outsidePath)
	require.Equal(t, outsidePath, uploads.job.LocalPath)
	require.Zero(t, uploads.clearArchiveCallCount())
}

func TestRequestAuditUploadWorkerRejectsSymlinkedReadyArchive(t *testing.T) {
	worker, _, uploads, _ := newWorkerFixture(t, BaiduUploadItemPackaged, 0, time.Time{})
	outsidePath := filepath.Join(t.TempDir(), "outside.tar.gz")
	payload := []byte("outside")
	digest := sha256.Sum256(payload)
	require.NoError(t, os.WriteFile(outsidePath, payload, 0o600))
	archivePath := filepath.Join(worker.packager.uploadRoot, "linked.tar.gz")
	require.NoError(t, os.MkdirAll(worker.packager.uploadRoot, 0o700))
	require.NoError(t, os.Symlink(outsidePath, archivePath))
	uploads.job = BaiduNetdiskUploadJob{ID: 11, ItemID: uploads.item.ID, Status: BaiduUploadJobReady, LocalPath: archivePath, Size: int64(len(payload)), SHA256: hex.EncodeToString(digest[:])}

	_, process, _, err := worker.selectUploadJob(context.Background(), uploads.item)

	require.ErrorContains(t, err, "trusted upload root")
	require.False(t, process)
}

func TestRequestAuditUploadWorkerSkipsAccountWhenLeaseIsHeld(t *testing.T) {
	worker, accounts, _, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	accounts.claimAllowed = false

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}
	if client.calls != 0 {
		t.Fatalf("upload calls = %d, want 0", client.calls)
	}
	if accounts.claims != 1 || accounts.releases != 0 {
		t.Fatalf("account lease calls = claim %d release %d, want 1/0", accounts.claims, accounts.releases)
	}
}

func TestRequestAuditUploadWorkerDoesNotStartHTTPForDisabledAccount(t *testing.T) {
	worker, accounts, _, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	accounts.account.Enabled = false
	accounts.credential.Enabled = false

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}
	if client.callCount() != 0 {
		t.Fatalf("upload calls = %d, want 0", client.callCount())
	}
	if accounts.claimCount() != 0 {
		t.Fatalf("account lease claims = %d, want 0", accounts.claimCount())
	}
}

func TestRequestAuditUploadWorkerSkipsItemsForDisabledModelGroup(t *testing.T) {
	worker, accounts, _, client := newWorkerFixture(t, BaiduUploadItemPaused, 0, time.Time{})
	groups := worker.packager.groups.(*fakePackagerModelGroupRepository)
	groups.group.Enabled = false

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}
	if client.callCount() != 0 {
		t.Fatalf("upload calls = %d, want 0 while model group is disabled", client.callCount())
	}
}

func TestRequestAuditUploadWorkerDoesNotLetTerminalItemsStarveLaterPendingItems(t *testing.T) {
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	failed := make([]BaiduNetdiskUploadItem, 50)
	for index := range failed {
		failed[index] = BaiduNetdiskUploadItem{ID: int64(index + 1), AccountID: accounts.account.ID, ModelGroupID: 2, ModelName: "gpt-5", Status: BaiduUploadItemFailed, Attempts: worker.attemptLimit()}
	}
	paged := &pagedWorkerUploadRepository{
		statefulWorkerUploadRepository: uploads,
		pages: [][]BaiduNetdiskUploadItem{
			failed,
			{{ID: 51, AuditFileID: uploads.item.AuditFileID, AccountID: uploads.item.AccountID, ModelGroupID: uploads.item.ModelGroupID, ModelName: uploads.item.ModelName, RemoteDir: uploads.item.RemoteDir, Status: BaiduUploadItemPending}},
		},
	}
	paged.item.ID = 51
	worker.uploads = paged
	worker.packager.uploads = paged

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}
	if client.callCount() != 1 {
		t.Fatalf("upload calls = %d, want 1 for the later pending item", client.callCount())
	}
}

func TestRequestAuditUploadWorkerRunsDifferentAccountsInParallel(t *testing.T) {
	expiresAt := time.Now().Add(48 * time.Hour)
	accountRepo := &parallelWorkerAccountRepository{
		workerAccountRepository: workerAccountRepository{claimAllowed: true},
		accounts: map[int64]BaiduNetdiskAccount{
			9:  {ID: 9, Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt},
			10: {ID: 10, Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt},
		},
		leases: make(map[int64]string),
	}
	uploadRepo := &parallelWorkerUploadRepository{starts: make(chan int64, 2), release: make(chan struct{})}
	uploadRoot := t.TempDir()
	accountService := NewBaiduNetdiskService(accountRepo, workerOAuthClient{}, workerCipher{})
	worker := &RequestAuditUploadWorker{
		accounts:      accountRepo,
		uploads:       uploadRepo,
		packager:      &RequestAuditUploadPackager{uploadRoot: uploadRoot},
		client:        &workerUploadClient{},
		service:       accountService,
		cleaner:       &fakeRequestAuditSourceCleaner{},
		partSize:      4 << 20,
		maxRetry:      3,
		leaseDuration: 15 * time.Minute,
		uploadRoot:    uploadRoot,
	}
	done := make(chan error, 1)
	go func() { done <- worker.RunOnce(context.Background()) }()
	defer func() {
		close(uploadRepo.release)
		<-done
	}()

	seen := make(map[int64]bool)
	deadline := time.After(time.Second)
	for len(seen) < 2 {
		select {
		case accountID := <-uploadRepo.starts:
			seen[accountID] = true
		case <-deadline:
			t.Fatalf("accounts started = %v, want both accounts before either finishes", seen)
		}
	}
}

func TestRequestAuditUploadWorkersProcessSameAccountOnce(t *testing.T) {
	workerA, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	client.started = make(chan struct{})
	client.proceed = make(chan struct{})
	workerA.owner = "worker-a"
	workerB := &RequestAuditUploadWorker{
		accounts:      accounts,
		uploads:       uploads,
		packager:      workerA.packager,
		client:        client,
		service:       workerA.service,
		partSize:      workerA.partSize,
		maxRetry:      workerA.maxRetry,
		retryBase:     workerA.retryBase,
		leaseDuration: workerA.leaseDuration,
		owner:         "worker-b",
	}

	done := make(chan error, 1)
	go func() {
		done <- workerA.processAccount(context.Background(), accounts.account)
	}()
	select {
	case <-client.started:
	case <-time.After(5 * time.Second):
		t.Fatal("first worker did not start upload")
	}
	if err := workerB.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("second processAccount() error = %v", err)
	}
	close(client.proceed)
	if err := <-done; err != nil {
		t.Fatalf("first processAccount() error = %v", err)
	}
	if client.callCount() != 1 {
		t.Fatalf("upload calls = %d, want 1", client.callCount())
	}
	if accounts.claims != 2 || accounts.releases != 1 {
		t.Fatalf("account lease calls = claim %d release %d, want 2/1", accounts.claims, accounts.releases)
	}
}

func TestConcurrentRunsOfSameWorkerDoNotReleaseActiveAccountLease(t *testing.T) {
	worker, accounts, _, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	client.started = make(chan struct{})
	client.proceed = make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- worker.processAccount(context.Background(), accounts.account)
	}()
	select {
	case <-client.started:
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not start upload")
	}
	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("second processAccount() error = %v", err)
	}
	if !accounts.hasLease() {
		t.Fatal("second run released the first run's active account lease")
	}
	close(client.proceed)
	if err := <-done; err != nil {
		t.Fatalf("first processAccount() error = %v", err)
	}
}

func TestRequestAuditUploadWorkerRenewsAccountLeaseDuringLongUpload(t *testing.T) {
	worker, accounts, _, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	worker.leaseDuration = 90 * time.Millisecond
	client.started = make(chan struct{})
	client.proceed = make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- worker.processAccount(context.Background(), accounts.account)
	}()
	select {
	case <-client.started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not start upload")
	}
	defer func() {
		select {
		case <-client.proceed:
		default:
			close(client.proceed)
		}
		<-done
	}()

	deadline := time.After(time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for accounts.claimCount() < 2 {
		select {
		case <-deadline:
			t.Fatalf("account lease claims = %d, want at least one renewal", accounts.claimCount())
		case <-ticker.C:
		}
	}
}

func TestRequestAuditUploadWorkerListsPackagedItems(t *testing.T) {
	worker, accounts, uploads, _ := newWorkerFixture(t, BaiduUploadItemPackaged, 0, time.Time{})

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}
	if !containsUploadItemStatus(uploads.requestedStatuses, BaiduUploadItemPackaged) {
		t.Fatalf("ListItems statuses = %v, want packaged", uploads.requestedStatuses)
	}
}

func TestRequestAuditUploadWorkerDefersFailedItemUntilBackoffExpires(t *testing.T) {
	now := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
	worker, accounts, _, client := newWorkerFixture(t, BaiduUploadItemFailed, 1, now)
	worker.now = func() time.Time { return now }
	worker.retryBase = time.Minute

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}
	if client.calls != 0 {
		t.Fatalf("upload calls = %d, want 0 during backoff", client.calls)
	}
}

func TestRequestAuditUploadWorkerDoesNotRetryAtAttemptLimit(t *testing.T) {
	now := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
	worker, accounts, _, client := newWorkerFixture(t, BaiduUploadItemFailed, 2, now.Add(-time.Hour))
	worker.now = func() time.Time { return now }
	worker.maxRetry = 2

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}
	if client.calls != 0 {
		t.Fatalf("upload calls = %d, want 0 after retry limit", client.calls)
	}
}

func TestRequestAuditUploadWorkerRetriesTransientErrorAfterBackoff(t *testing.T) {
	now := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	worker.now = func() time.Time { return now }
	worker.retryBase = time.Minute
	worker.maxRetry = 3
	client.err = errors.New("baidu request status 503")

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("first processAccount() error = %v", err)
	}
	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("immediate processAccount() error = %v", err)
	}
	if client.calls != 1 {
		t.Fatalf("upload calls during backoff = %d, want 1", client.calls)
	}

	now = now.Add(time.Minute)
	uploads.item.UpdatedAt = now.Add(-time.Minute)
	uploads.job.UpdatedAt = now.Add(-time.Minute)
	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("retry processAccount() error = %v", err)
	}
	if client.calls != 2 {
		t.Fatalf("upload calls after backoff = %d, want 2", client.calls)
	}
}

func TestRequestAuditUploadWorkerRefreshesOnceAfterUnauthorized(t *testing.T) {
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	client.errs = []error{&baiduUploadHTTPError{StatusCode: http.StatusUnauthorized}, nil}

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}
	if client.callCount() != 2 {
		t.Fatalf("upload calls = %d, want one retry after 401", client.callCount())
	}
	if uploads.item.Status != BaiduUploadItemUploaded || uploads.job.Status != BaiduUploadJobCompleted {
		t.Fatalf("statuses = item %q job %q, want uploaded/completed", uploads.item.Status, uploads.job.Status)
	}
	if len(client.tokens) != 2 || client.tokens[0] != "access" || client.tokens[1] != "refreshed-access" {
		t.Fatalf("upload tokens = %v, want old then refreshed", client.tokens)
	}
}

func TestRequestAuditUploadWorkerTreatsInvalidTokenErrnoAsUnauthorized(t *testing.T) {
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	client.errs = []error{errors.New("baidu part upload error -6: invalid access token"), nil}

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}
	if client.callCount() != 2 {
		t.Fatalf("upload calls = %d, want one retry after errno -6", client.callCount())
	}
	if uploads.item.Status != BaiduUploadItemUploaded || uploads.job.Status != BaiduUploadJobCompleted {
		t.Fatalf("statuses = item %q job %q, want uploaded/completed", uploads.item.Status, uploads.job.Status)
	}
}

func TestRequestAuditUploadWorkerDoesNotLoopAfterRefreshedTokenIsUnauthorized(t *testing.T) {
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	client.errs = []error{
		&baiduUploadHTTPError{StatusCode: http.StatusUnauthorized},
		&baiduUploadHTTPError{StatusCode: http.StatusUnauthorized},
	}

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}
	if client.callCount() != 2 {
		t.Fatalf("upload calls = %d, want exactly one retry", client.callCount())
	}
	if uploads.item.Status != BaiduUploadItemPackaged || uploads.job.Status != BaiduUploadJobReady {
		t.Fatalf("statuses = item %q job %q, want packaged/ready for reauthorization", uploads.item.Status, uploads.job.Status)
	}
	if accounts.account.Status != BaiduNetdiskStatusReauth {
		t.Fatalf("account status = %q, want reauth_required", accounts.account.Status)
	}
	if uploads.item.Attempts != 0 || uploads.job.Attempts != 0 {
		t.Fatalf("reauthorization attempts = item %d job %d, want 0/0", uploads.item.Attempts, uploads.job.Attempts)
	}
}

func TestRequestAuditUploadWorkerMakesConflictTerminal(t *testing.T) {
	now := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPending, 0, time.Time{})
	worker.now = func() time.Time { return now }
	worker.retryBase = time.Second
	worker.maxRetry = 3
	client.err = errors.New("remote file conflict at /apps/sub2api/audit.tar.gz")

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("first processAccount() error = %v", err)
	}
	now = now.Add(time.Hour)
	uploads.item.UpdatedAt = now.Add(-time.Hour)
	uploads.job.UpdatedAt = now.Add(-time.Hour)
	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("second processAccount() error = %v", err)
	}
	if client.calls != 1 {
		t.Fatalf("upload calls = %d, want terminal conflict to stop at 1", client.calls)
	}
	if uploads.item.Attempts != worker.maxRetry || uploads.job.Attempts != worker.maxRetry {
		t.Fatalf("terminal attempts = item %d job %d, want %d", uploads.item.Attempts, uploads.job.Attempts, worker.maxRetry)
	}
}

func TestRequestAuditUploadWorkerRecoversExpiredUploadingJob(t *testing.T) {
	now := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPackaged, 0, time.Time{})
	worker.now = func() time.Time { return now }
	worker.maxRetry = 1
	expired := now.Add(-time.Minute)
	archivePath := workerArchivePath(t, worker, "stale-upload.tar.gz")
	archive := []byte("stale upload archive")
	if err := os.WriteFile(archivePath, archive, 0o600); err != nil {
		t.Fatal(err)
	}
	archiveSHA, err := hashFileSHA256(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	uploads.job = BaiduNetdiskUploadJob{ID: 11, ItemID: uploads.item.ID, FileCount: 1, AccountID: accounts.account.ID, RemotePath: "/apps/sub2api/audit.tar.gz", LocalPath: archivePath, Size: int64(len(archive)), SHA256: archiveSHA, Status: BaiduUploadJobUploading, Attempts: 1, LeaseOwner: "dead-worker", LeaseUntil: &expired, UpdatedAt: now.Add(-time.Hour)}

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}
	if client.calls != 1 {
		t.Fatalf("upload calls = %d, want 1", client.calls)
	}
	if uploads.job.Status != BaiduUploadJobCompleted {
		t.Fatalf("job status = %q, want completed", uploads.job.Status)
	}
	if uploads.job.Attempts != 1 {
		t.Fatalf("recovered job attempts = %d, want continuation of attempt 1", uploads.job.Attempts)
	}
}

func TestRequestAuditUploadWorkerPreservesAggregatedJobProjectionDuringUpload(t *testing.T) {
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPackaged, 0, time.Time{})
	archivePath := workerArchivePath(t, worker, "batch-projection.tar.gz")
	archive := []byte("aggregate projection archive")
	if err := os.WriteFile(archivePath, archive, 0o600); err != nil {
		t.Fatal(err)
	}
	archiveSHA, err := hashFileSHA256(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	uploads.job = BaiduNetdiskUploadJob{
		ID: 11, ItemID: 0, FileCount: 2, AccountID: accounts.account.ID,
		RemotePath: "/apps/sub2api/audit.tar.gz", LocalPath: archivePath, Size: int64(len(archive)), SHA256: archiveSHA,
		Status: BaiduUploadJobReady,
	}

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}
	uploadedJob := client.lastJob()
	if uploadedJob.FileCount != 2 || uploadedJob.ItemID != 0 {
		t.Fatalf("uploaded job projection = file_count %d item_id %d, want 2/0", uploadedJob.FileCount, uploadedJob.ItemID)
	}
}

func TestRequestAuditUploadWorkerRecoversCompletedJobWithoutReupload(t *testing.T) {
	worker, accounts, uploads, client := newWorkerFixture(t, BaiduUploadItemPackaged, 0, time.Time{})
	uploads.item.CleanupStatus = BaiduCleanupWaiting
	uploads.job = BaiduNetdiskUploadJob{
		ID:         11,
		ItemID:     0,
		AccountID:  accounts.account.ID,
		RemotePath: "/apps/sub2api/audit.tar.gz",
		LocalPath:  workerArchivePath(t, worker, "completed-no-reupload.tar.gz"),
		Status:     BaiduUploadJobCompleted,
	}

	if err := worker.processAccount(context.Background(), accounts.account); err != nil {
		t.Fatalf("processAccount() error = %v", err)
	}
	if client.callCount() != 0 {
		t.Fatalf("upload calls = %d, want 0 for completed job", client.callCount())
	}
	if uploads.recoveryCallCount() != 1 {
		t.Fatalf("completion recovery calls = %d, want 1", uploads.recoveryCallCount())
	}
	if uploads.item.Status != BaiduUploadItemUploaded || uploads.item.CleanupStatus != BaiduCleanupPending {
		t.Fatalf("recovered item state = status %q cleanup %q, want uploaded/pending", uploads.item.Status, uploads.item.CleanupStatus)
	}
}

func TestClassifyBaiduUploadError(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		retryable bool
	}{
		{name: "http rate limit", err: errors.New("baidu request status 429"), retryable: true},
		{name: "http server", err: errors.New("baidu part upload status 503"), retryable: true},
		{name: "errno rate limit", err: errors.New("baidu part upload error 31034: rate limited"), retryable: true},
		{name: "http bad request", err: errors.New("baidu request status 400"), retryable: false},
		{name: "remote conflict", err: errors.New("remote file conflict at /apps/sub2api/a"), retryable: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isRetryableBaiduUploadError(tt.err); got != tt.retryable {
				t.Fatalf("isRetryableBaiduUploadError() = %v, want %v", got, tt.retryable)
			}
		})
	}
}

func newWorkerFixture(t *testing.T, status BaiduNetdiskUploadItemStatus, attempts int, updatedAt time.Time) (*RequestAuditUploadWorker, *workerAccountRepository, *statefulWorkerUploadRepository, *workerUploadClient) {
	t.Helper()
	root := t.TempDir()
	payload := mustPackagerRecord(t, "request-worker-fixture")
	if err := os.MkdirAll(filepath.Join(root, "records"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "records", "1.json"), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(payload)
	audits := &fakePackagerAuditRepository{index: requestaudit.FileIndex{ID: 1, RequestID: "request-worker-fixture", RequestedModel: "gpt-5", FilePath: "records/1.json", FileSize: int64(len(payload)), SHA256: hex.EncodeToString(digest[:])}}
	groups := &fakePackagerModelGroupRepository{group: BaiduNetdiskModelGroup{ID: 2, AccountID: 9, RemoteDir: "gpt-5", Enabled: true, Models: []string{"gpt-5"}}}
	uploads := &statefulWorkerUploadRepository{item: BaiduNetdiskUploadItem{
		ID: 3, AuditFileID: 1, SourceAuditFileID: 1, SourceRequestID: audits.index.RequestID,
		SourcePath: audits.index.FilePath, SourceSize: audits.index.FileSize, SourceSHA256: audits.index.SHA256,
		AccountID: 9, ModelGroupID: 2, ModelName: "gpt-5", RemoteDir: "gpt-5",
		Status: status, Attempts: attempts, UpdatedAt: updatedAt,
	}}
	expiresAt := time.Now().Add(48 * time.Hour)
	account := BaiduNetdiskAccount{ID: 9, RemoteRoot: "/apps/sub2api", Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt}
	accounts := &workerAccountRepository{account: account, credential: BaiduNetdiskAccountCredential{BaiduNetdiskAccount: account, AccessTokenCiphertext: "access", RefreshTokenCiphertext: "refresh"}, claimAllowed: true}
	packager := NewRequestAuditUploadPackager(audits, uploads, groups, accounts, root, filepath.Join(root, "uploads"))
	accountService := NewBaiduNetdiskService(accounts, workerOAuthClient{}, workerCipher{})
	client := &workerUploadClient{}
	worker := &RequestAuditUploadWorker{accounts: accounts, uploads: uploads, packager: packager, client: client, service: accountService, partSize: 4 << 20, maxRetry: 5, retryBase: time.Minute, leaseDuration: 15 * time.Minute, owner: "worker-test"}
	return worker, accounts, uploads, client
}

func prepareWorkerRunOnce(worker *RequestAuditUploadWorker, uploads *statefulWorkerUploadRepository, cleaner requestAuditSourceCleaner) {
	worker.cleaner = cleaner
}

func workerArchivePath(t *testing.T, worker *RequestAuditUploadWorker, name string) string {
	t.Helper()
	require.NotNil(t, worker)
	require.NotNil(t, worker.packager)
	require.NoError(t, os.MkdirAll(worker.packager.uploadRoot, 0o700))
	return filepath.Join(worker.packager.uploadRoot, name)
}

func boolPointer(value bool) *bool {
	return &value
}

func containsUploadItemStatus(statuses []BaiduNetdiskUploadItemStatus, wanted BaiduNetdiskUploadItemStatus) bool {
	for _, status := range statuses {
		if status == wanted {
			return true
		}
	}
	return false
}

type statefulWorkerUploadRepository struct {
	mu                sync.Mutex
	item              BaiduNetdiskUploadItem
	job               BaiduNetdiskUploadJob
	requestedStatuses []BaiduNetdiskUploadItemStatus
	completionCalls   int
	recoveryCalls     int
	completionErr     error
	completionOK      *bool
	cleanupClaimCalls int
	cleanupDoneCalls  int
	cleanupFailCalls  int
	clearArchiveCalls int
	createJobCalls    int
	listJobsErr       error
}

type pagedWorkerUploadRepository struct {
	*statefulWorkerUploadRepository
	pages [][]BaiduNetdiskUploadItem
}

func (r *pagedWorkerUploadRepository) ListItems(_ context.Context, _ int64, _ []BaiduNetdiskUploadItemStatus, _ int) ([]BaiduNetdiskUploadItem, error) {
	if len(r.pages) == 0 {
		return nil, nil
	}
	return r.pages[0], nil
}

func (r *pagedWorkerUploadRepository) ListItemsAfterID(_ context.Context, _ int64, afterID int64, _ []BaiduNetdiskUploadItemStatus, _ int) ([]BaiduNetdiskUploadItem, error) {
	if afterID == 0 {
		return r.pages[0], nil
	}
	if len(r.pages) > 1 {
		return r.pages[1], nil
	}
	return nil, nil
}

func (r *statefulWorkerUploadRepository) EnsureItem(context.Context, BaiduNetdiskUploadItem) (BaiduNetdiskUploadItem, error) {
	return r.item, nil
}

func (r *statefulWorkerUploadRepository) LoadAllocationCursor(context.Context) (int64, error) {
	return 0, nil
}

func (r *statefulWorkerUploadRepository) AllocateAndAdvance(_ context.Context, _ int64, file requestaudit.FileIndex, route BaiduNetdiskUploadRoute) (BaiduNetdiskUploadItem, error) {
	return BaiduNetdiskUploadItem{
		AuditFileID:       file.ID,
		SourceAuditFileID: file.ID,
		ModelName:         file.RequestedModel,
		ModelGroupID:      route.ModelGroupID,
		AccountID:         route.AccountID,
		RoutingStatus:     route.RoutingStatus,
		Status:            route.Status,
	}, nil
}

func (r *statefulWorkerUploadRepository) CountUnmatchedByModel(context.Context) (map[string]int64, error) {
	return map[string]int64{}, nil
}

func (r *statefulWorkerUploadRepository) ListItems(_ context.Context, _ int64, statuses []BaiduNetdiskUploadItemStatus, _ int) ([]BaiduNetdiskUploadItem, error) {
	r.requestedStatuses = append([]BaiduNetdiskUploadItemStatus(nil), statuses...)
	if !containsUploadItemStatus(statuses, r.item.Status) {
		return nil, nil
	}
	return []BaiduNetdiskUploadItem{r.item}, nil
}
func (r *statefulWorkerUploadRepository) UpdateItem(_ context.Context, item BaiduNetdiskUploadItem, expected BaiduNetdiskUploadItemStatus) (bool, error) {
	if r.item.Status != expected {
		return false, nil
	}
	r.item = item
	return true, nil
}
func (r *statefulWorkerUploadRepository) CreateJob(_ context.Context, job BaiduNetdiskUploadJob) (BaiduNetdiskUploadJob, error) {
	r.createJobCalls++
	if r.job.ID == 0 {
		job.ID = 11
		r.job = job
	} else if r.job.Status != BaiduUploadJobCompleted {
		job.ID = r.job.ID
		r.job = job
	}
	r.item.Status = BaiduUploadItemPackaged
	return r.job, nil
}

func (r *statefulWorkerUploadRepository) createJobCallCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.createJobCalls
}
func (r *statefulWorkerUploadRepository) ListJobs(context.Context, int64, []BaiduNetdiskUploadJobStatus, int) ([]BaiduNetdiskUploadJob, error) {
	return []BaiduNetdiskUploadJob{r.job}, nil
}
func (r *statefulWorkerUploadRepository) UpdateJob(_ context.Context, job BaiduNetdiskUploadJob, expected BaiduNetdiskUploadJobStatus) (bool, error) {
	if r.job.Status != expected {
		return false, nil
	}
	r.job = job
	return true, nil
}
func (r *statefulWorkerUploadRepository) ClaimJobLease(_ context.Context, id int64, owner string, until time.Time, maxAttempts int) (BaiduNetdiskUploadJob, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.job.ID != id {
		return BaiduNetdiskUploadJob{}, false, nil
	}
	now := until.Add(-15 * time.Minute)
	claimable := (r.job.Status == BaiduUploadJobReady || r.job.Status == BaiduUploadJobPending || r.job.Status == BaiduUploadJobFailed) && r.job.Attempts < maxAttempts
	if r.job.Status == BaiduUploadJobUploading {
		claimable = r.job.Attempts <= maxAttempts && r.job.LeaseUntil != nil && r.job.LeaseUntil.Before(now)
	}
	if !claimable || (r.job.LeaseUntil != nil && !r.job.LeaseUntil.Before(now)) {
		return BaiduNetdiskUploadJob{}, false, nil
	}
	wasUploading := r.job.Status == BaiduUploadJobUploading
	r.job.Status = BaiduUploadJobUploading
	if !wasUploading {
		r.job.Attempts++
	}
	r.job.AttemptCharged = !wasUploading
	r.job.LeaseOwner = owner
	r.job.LeaseUntil = &until
	return r.job, true, nil
}

func TestRequestAuditUploadWorkerLegacyRequeueRefundsOnlyChargedAttempt(t *testing.T) {
	now := time.Date(2026, 8, 17, 12, 0, 0, 0, time.UTC)
	expired := now.Add(-time.Second)
	for _, testCase := range []struct {
		name              string
		status            BaiduNetdiskUploadJobStatus
		attempts          int
		leaseUntil        *time.Time
		expectedAttempts  int
		expectedCharged   bool
		reclaimedAttempts int
		reclaimedCharged  bool
	}{
		{name: "expired takeover at max remains reclaimable", status: BaiduUploadJobUploading, attempts: 5, leaseUntil: &expired, expectedAttempts: 5, expectedCharged: false, reclaimedAttempts: 5, reclaimedCharged: false},
		{name: "expired takeover below max does not charge early", status: BaiduUploadJobUploading, attempts: 3, leaseUntil: &expired, expectedAttempts: 3, expectedCharged: false, reclaimedAttempts: 3, reclaimedCharged: false},
		{name: "failed claim refunds charged attempt", status: BaiduUploadJobFailed, attempts: 4, expectedAttempts: 4, expectedCharged: true, reclaimedAttempts: 5, reclaimedCharged: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			repository := &statefulWorkerUploadRepository{
				job:  BaiduNetdiskUploadJob{ID: 11, Status: testCase.status, Attempts: testCase.attempts, LeaseUntil: testCase.leaseUntil},
				item: BaiduNetdiskUploadItem{ID: 22, Status: BaiduUploadItemPackaged, Attempts: testCase.attempts},
			}
			worker := &RequestAuditUploadWorker{uploads: repository}
			until := now.Add(15 * time.Minute)

			job, claimed, err := repository.ClaimJobLease(context.Background(), 11, "worker", until, 5)
			require.NoError(t, err)
			require.True(t, claimed)
			require.Equal(t, testCase.expectedCharged, job.AttemptCharged)
			require.NoError(t, worker.requeueLeasedJob(context.Background(), job, repository.item, BaiduUploadItemPackaged, "worker", "paused"))
			require.Equal(t, testCase.expectedAttempts, repository.job.Attempts)
			require.Equal(t, testCase.expectedAttempts, repository.item.Attempts)
			reclaimed, claimed, err := repository.ClaimJobLease(context.Background(), 11, "worker-2", until.Add(15*time.Minute), 5)
			require.NoError(t, err)
			require.True(t, claimed)
			require.Equal(t, testCase.reclaimedAttempts, reclaimed.Attempts)
			require.Equal(t, testCase.reclaimedCharged, reclaimed.AttemptCharged)
		})
	}
}
func (r *statefulWorkerUploadRepository) UpdateLeasedJob(_ context.Context, job BaiduNetdiskUploadJob, expected BaiduNetdiskUploadJobStatus, owner string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.job.Status != expected || r.job.LeaseOwner != owner {
		return false, nil
	}
	r.job = job
	return true, nil
}
func (r *statefulWorkerUploadRepository) CompleteLeasedUpload(_ context.Context, job BaiduNetdiskUploadJob, owner string) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.completionCalls++
	if r.completionErr != nil {
		return 0, false, r.completionErr
	}
	if r.completionOK != nil && !*r.completionOK {
		return 0, false, nil
	}
	if r.job.Status != BaiduUploadJobUploading || r.job.LeaseOwner != owner {
		return 0, false, nil
	}
	job.Status = BaiduUploadJobCompleted
	job.LeaseOwner = ""
	job.LeaseUntil = nil
	r.job = job
	r.item.Status = BaiduUploadItemUploaded
	r.item.LastError = ""
	r.item.CleanupStatus = BaiduCleanupPending
	r.job.CleanupStatus = BaiduCleanupPending
	return 1, true, nil
}
func (r *statefulWorkerUploadRepository) RecoverCompletedUpload(_ context.Context, jobID int64) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.recoveryCalls++
	if r.job.ID != jobID || r.job.Status != BaiduUploadJobCompleted {
		return 0, false, nil
	}
	updated := 0
	if r.item.Status != BaiduUploadItemUploaded || r.item.CleanupStatus == BaiduCleanupWaiting {
		r.item.Status = BaiduUploadItemUploaded
		if r.item.CleanupStatus == BaiduCleanupWaiting {
			r.item.CleanupStatus = BaiduCleanupPending
			r.job.CleanupStatus = BaiduCleanupPending
		}
		updated = 1
	}
	return updated, true, nil
}
func (r *statefulWorkerUploadRepository) ListCompletedUploadsForRecovery(context.Context, int) ([]BaiduNetdiskUploadJob, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.job.Status != BaiduUploadJobCompleted || (r.item.Status == BaiduUploadItemUploaded && r.item.CleanupStatus != BaiduCleanupWaiting) {
		return nil, nil
	}
	job := r.job
	if job.FileCount <= 1 {
		job.ItemID = r.item.ID
	}
	job.CleanupStatus = r.item.CleanupStatus
	return []BaiduNetdiskUploadJob{job}, nil
}
func (r *statefulWorkerUploadRepository) completionCallCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.completionCalls
}
func (r *statefulWorkerUploadRepository) recoveryCallCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.recoveryCalls
}
func (r *statefulWorkerUploadRepository) ClaimPendingCleanup(_ context.Context, owner string, now, until time.Time, _ int) ([]BaiduNetdiskUploadItem, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cleanupClaimCalls++
	if r.item.CleanupStatus != BaiduCleanupPending {
		return nil, nil
	}
	if r.item.CleanupNextRetryAt != nil && r.item.CleanupNextRetryAt.After(now) {
		return nil, nil
	}
	if r.item.CleanupLeaseUntil != nil && !r.item.CleanupLeaseUntil.Before(now) {
		return nil, nil
	}
	r.item.CleanupLeaseOwner = owner
	r.item.CleanupLeaseUntil = &until
	return []BaiduNetdiskUploadItem{r.item}, nil
}
func (r *statefulWorkerUploadRepository) CompleteCleanup(_ context.Context, itemID int64, owner string, cleanedAt time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.item.ID != itemID || r.item.CleanupStatus != BaiduCleanupPending || r.item.CleanupLeaseOwner != owner {
		return false, nil
	}
	r.cleanupDoneCalls++
	r.item.CleanupStatus = BaiduCleanupCompleted
	r.item.CleanupLeaseOwner = ""
	r.item.CleanupLeaseUntil = nil
	r.item.CleanupLastError = ""
	r.item.CleanupNextRetryAt = nil
	r.item.CleanedAt = &cleanedAt
	r.job.CleanupStatus = BaiduCleanupCompleted
	r.job.CleanupAttempts = r.item.CleanupAttempts
	r.job.CleanupLastError = ""
	r.job.CleanedAt = &cleanedAt
	return true, nil
}
func (r *statefulWorkerUploadRepository) FailCleanup(_ context.Context, itemID int64, owner, lastError string, nextRetry time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.item.ID != itemID || r.item.CleanupStatus != BaiduCleanupPending || r.item.CleanupLeaseOwner != owner {
		return false, nil
	}
	r.cleanupFailCalls++
	r.item.CleanupAttempts++
	r.item.CleanupLastError = lastError
	r.item.CleanupNextRetryAt = &nextRetry
	r.item.CleanupLeaseOwner = ""
	r.item.CleanupLeaseUntil = nil
	r.job.CleanupStatus = BaiduCleanupPending
	r.job.CleanupAttempts = r.item.CleanupAttempts
	r.job.CleanupLastError = lastError
	return true, nil
}
func (r *statefulWorkerUploadRepository) ListCompletedArchives(context.Context, int) ([]BaiduNetdiskUploadJob, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.job.Status != BaiduUploadJobCompleted || strings.TrimSpace(r.job.LocalPath) == "" {
		return nil, nil
	}
	return []BaiduNetdiskUploadJob{r.job}, nil
}
func (r *statefulWorkerUploadRepository) ClearCompletedArchive(_ context.Context, jobID int64, localPath string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.job.ID != jobID || r.job.Status != BaiduUploadJobCompleted || r.job.LocalPath != localPath {
		return false, nil
	}
	r.clearArchiveCalls++
	r.job.LocalPath = ""
	return true, nil
}
func (r *statefulWorkerUploadRepository) clearArchiveCallCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.clearArchiveCalls
}
func (r *statefulWorkerUploadRepository) ListJobsForItems(context.Context, []int64) ([]BaiduNetdiskUploadJob, error) {
	if r.listJobsErr != nil {
		return nil, r.listJobsErr
	}
	if r.job.ID == 0 {
		return nil, nil
	}
	return []BaiduNetdiskUploadJob{r.job}, nil
}
func (r *statefulWorkerUploadRepository) ListParts(context.Context, int64) ([]BaiduNetdiskUploadPart, error) {
	return nil, nil
}
func (r *statefulWorkerUploadRepository) UpsertPart(context.Context, BaiduNetdiskUploadPart) error {
	return nil
}

type workerUploadClient struct {
	mu        sync.Mutex
	calls     int
	err       error
	errs      []error
	results   []BaiduNetdiskUploadResult
	tokens    []string
	jobs      []BaiduNetdiskUploadJob
	partSizes []int64
	started   chan struct{}
	proceed   chan struct{}
}

type fakeRequestAuditSourceCleaner struct {
	mu     sync.Mutex
	calls  int
	items  []requestaudit.FileIndex
	result requestaudit.DeleteResult
	err    error
}

type workerRequestAuditIndexWriter struct {
	deletedIDs []int64
}

func (w *workerRequestAuditIndexWriter) Upsert(context.Context, requestaudit.FileIndex) (int64, error) {
	return 0, nil
}

func (w *workerRequestAuditIndexWriter) DeleteByIDs(_ context.Context, ids []int64) error {
	w.deletedIDs = append(w.deletedIDs, ids...)
	return nil
}

func (c *fakeRequestAuditSourceCleaner) DeleteFiles(_ context.Context, items []requestaudit.FileIndex) (requestaudit.DeleteResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	c.items = append(c.items, items...)
	return c.result, c.err
}

func (c *fakeRequestAuditSourceCleaner) callCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

func (c *fakeRequestAuditSourceCleaner) lastItem() requestaudit.FileIndex {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.items) == 0 {
		return requestaudit.FileIndex{}
	}
	return c.items[len(c.items)-1]
}

func (c *workerUploadClient) Upload(_ context.Context, token string, job BaiduNetdiskUploadJob, partSize int64) (BaiduNetdiskUploadResult, error) {
	c.mu.Lock()
	c.calls++
	err := c.err
	result := BaiduNetdiskUploadResult{UploadID: "upload-worker"}
	if len(c.errs) >= c.calls {
		err = c.errs[c.calls-1]
	}
	if len(c.results) >= c.calls {
		result = c.results[c.calls-1]
	}
	c.tokens = append(c.tokens, token)
	c.jobs = append(c.jobs, job)
	c.partSizes = append(c.partSizes, partSize)
	started := c.started
	proceed := c.proceed
	c.mu.Unlock()
	if started != nil {
		select {
		case <-started:
		default:
			close(started)
		}
	}
	if proceed != nil {
		<-proceed
	}
	return result, err
}

func (c *workerUploadClient) lastPartSize() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.partSizes) == 0 {
		return 0
	}
	return c.partSizes[len(c.partSizes)-1]
}

func (c *workerUploadClient) lastJob() BaiduNetdiskUploadJob {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.jobs) == 0 {
		return BaiduNetdiskUploadJob{}
	}
	return c.jobs[len(c.jobs)-1]
}

func (c *workerUploadClient) callCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

type workerCipher struct{}

func (workerCipher) Encrypt(value string) (string, error) { return value, nil }
func (workerCipher) Decrypt(value string) (string, error) { return value, nil }

type workerOAuthClient struct{}

func (workerOAuthClient) AuthorizeURL(string) string { return "" }
func (workerOAuthClient) ExchangeCode(context.Context, string) (BaiduOAuthToken, error) {
	return BaiduOAuthToken{}, nil
}
func (workerOAuthClient) Refresh(context.Context, string) (BaiduOAuthToken, error) {
	return BaiduOAuthToken{AccessToken: "refreshed-access", RefreshToken: "refreshed-refresh", ExpiresIn: 30 * 24 * time.Hour}, nil
}
func (workerOAuthClient) Profile(context.Context, string) (BaiduUserProfile, error) {
	return BaiduUserProfile{}, nil
}

type batchWorkerOAuthClient struct {
	profile    BaiduUserProfile
	refreshErr error
}

func (batchWorkerOAuthClient) AuthorizeURL(string) string { return "" }
func (batchWorkerOAuthClient) ExchangeCode(context.Context, string) (BaiduOAuthToken, error) {
	return BaiduOAuthToken{}, nil
}

func (c batchWorkerOAuthClient) Refresh(context.Context, string) (BaiduOAuthToken, error) {
	if c.refreshErr != nil {
		return BaiduOAuthToken{}, c.refreshErr
	}
	return BaiduOAuthToken{AccessToken: "refreshed-access", RefreshToken: "refreshed-refresh", ExpiresIn: 30 * 24 * time.Hour}, nil
}
func (c batchWorkerOAuthClient) Profile(context.Context, string) (BaiduUserProfile, error) {
	if c.profile.UID != "" {
		return c.profile, nil
	}
	return BaiduUserProfile{UID: "uid-9", QuotaTotal: 1 << 30, QuotaUsed: 0}, nil
}

type batchWorkerAccountRepository struct {
	*workerAccountRepository
}

func (r *batchWorkerAccountRepository) UpdateQuotaForOwner(_ context.Context, id int64, owner string, expectedTokenVersion, total, used int64, verifiedAt time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.account.ID != id || r.leaseOwner != owner || r.credential.TokenVersion != expectedTokenVersion {
		return false, nil
	}
	r.account.QuotaTotal = total
	r.account.QuotaUsed = used
	r.credential.QuotaTotal = total
	r.credential.QuotaUsed = used
	_ = verifiedAt
	return true, nil
}

type batchWorkerUploadRepository struct {
	*statefulWorkerUploadRepository
	batch                             BaiduNetdiskUploadBatch
	planCalls                         int
	packagingClaims                   int
	uploadClaims                      int
	renewCalls                        int
	checkpointCalls                   int
	completionEntered                 chan struct{}
	completionRelease                 chan struct{}
	completionErr                     error
	completionApplied                 *bool
	waitForRenewRejectAfterCompletion bool
	forceRenewFailureAfterCompletion  bool
	renewFailure                      error
	forceRenewFailure                 bool
	renewRejected                     chan struct{}
}

type concurrentBatchWorkerUploadRepository struct {
	*batchWorkerUploadRepository
	jobs             []BaiduNetdiskUploadJob
	onClaim          func()
	renewCalls       int
	requeueEntered   chan struct{}
	requeueRelease   chan struct{}
	repackageEntered chan struct{}
	repackageRelease chan struct{}
}

func TestConcurrentBatchWorkerUploadRepositoryPackagingContract(t *testing.T) {
	now := time.Date(2026, 8, 17, 12, 0, 0, 0, time.UTC)
	newRepository := func(job BaiduNetdiskUploadJob) *concurrentBatchWorkerUploadRepository {
		return &concurrentBatchWorkerUploadRepository{
			batchWorkerUploadRepository: &batchWorkerUploadRepository{
				statefulWorkerUploadRepository: &statefulWorkerUploadRepository{},
				batch: BaiduNetdiskUploadBatch{
					Job: job,
					Items: []BaiduNetdiskUploadItem{{
						ID: 1, AccountID: job.AccountID, Status: BaiduUploadItemPackaged,
					}},
				},
			},
			jobs: []BaiduNetdiskUploadJob{job},
		}
	}

	t.Run("fresh failed and expired claims", func(t *testing.T) {
		for _, testCase := range []struct {
			name            string
			job             BaiduNetdiskUploadJob
			claimAt         time.Time
			wantClaimed     bool
			wantAttempts    int
			wantAttemptPaid bool
		}{
			{
				name: "fresh", job: BaiduNetdiskUploadJob{ID: 11, AccountID: 9, Status: BaiduUploadJobPackaging},
				claimAt: now, wantClaimed: true, wantAttempts: 1, wantAttemptPaid: true,
			},
			{
				name: "failed before backoff", job: BaiduNetdiskUploadJob{
					ID: 11, AccountID: 9, Status: BaiduUploadJobFailed, FailurePhase: BaiduUploadFailurePackaging,
					Attempts: 1, UpdatedAt: now.Add(-29 * time.Second),
				},
				claimAt: now, wantClaimed: false,
			},
			{
				name: "failed when due", job: BaiduNetdiskUploadJob{
					ID: 11, AccountID: 9, Status: BaiduUploadJobFailed, FailurePhase: BaiduUploadFailurePackaging,
					Attempts: 1, UpdatedAt: now.Add(-30 * time.Second),
				},
				claimAt: now, wantClaimed: true, wantAttempts: 2, wantAttemptPaid: true,
			},
			{
				name: "expired takeover", job: BaiduNetdiskUploadJob{
					ID: 11, AccountID: 9, Status: BaiduUploadJobPackaging, Attempts: 5,
					LeaseOwner: "stale", LeaseUntil: timePointer(now.Add(-time.Second)),
				},
				claimAt: now, wantClaimed: true, wantAttempts: 5, wantAttemptPaid: false,
			},
		} {
			t.Run(testCase.name, func(t *testing.T) {
				repository := newRepository(testCase.job)
				batch, claimed, err := repository.ClaimNextPackagingJob(context.Background(), 9, "worker", testCase.claimAt, testCase.claimAt.Add(time.Minute), 5)
				require.NoError(t, err)
				require.Equal(t, testCase.wantClaimed, claimed)
				if claimed {
					require.Equal(t, testCase.wantAttempts, batch.Job.Attempts)
					require.Equal(t, testCase.wantAttemptPaid, batch.Job.AttemptCharged)
					require.Equal(t, BaiduUploadJobPackaging, batch.Job.Status)
				}
			})
		}
	})

	t.Run("complete hands the same attempt to upload", func(t *testing.T) {
		job := BaiduNetdiskUploadJob{
			ID: 11, AccountID: 9, Status: BaiduUploadJobPackaging, Attempts: 5,
			LeaseOwner: "worker", LeaseUntil: timePointer(now.Add(time.Minute)),
		}
		repository := newRepository(job)
		completed, applied, err := repository.CompletePackaging(context.Background(), job.ID, "worker", BaiduNetdiskUploadArtifact{
			LocalPath: "/tmp/archive.zip", RemotePath: "/apps/sub2api/archive.zip", Size: 10, SHA256: strings.Repeat("a", 64),
		})
		require.NoError(t, err)
		require.True(t, applied)
		require.NotNil(t, completed.LeaseUntil)
		require.True(t, completed.LeaseUntil.Before(now))
		claimed, ok, err := repository.ClaimNextUploadJob(context.Background(), 9, "uploader", now, now.Add(time.Minute), 5)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, 5, claimed.Attempts)
		require.False(t, claimed.AttemptCharged)
	})

	t.Run("failure and requeue preserve retry semantics", func(t *testing.T) {
		job := BaiduNetdiskUploadJob{
			ID: 11, AccountID: 9, Status: BaiduUploadJobPackaging, Attempts: 2,
			LeaseOwner: "worker", LeaseUntil: timePointer(now.Add(time.Minute)), UpdatedAt: now.Add(-time.Hour),
		}
		repository := newRepository(job)
		before := time.Now().UTC()
		_, applied, err := repository.FailPackaging(context.Background(), job.ID, "worker", "failed")
		after := time.Now().UTC()
		require.NoError(t, err)
		require.True(t, applied)
		require.Equal(t, BaiduUploadFailurePackaging, repository.jobs[0].FailurePhase)
		require.False(t, repository.jobs[0].UpdatedAt.Before(before))
		require.False(t, repository.jobs[0].UpdatedAt.After(after))

		for _, refundAttempt := range []bool{true, false} {
			job.Status, job.LeaseOwner, job.LeaseUntil = BaiduUploadJobPackaging, "worker", timePointer(now.Add(time.Minute))
			repository = newRepository(job)
			applied, err := repository.RequeuePackaging(context.Background(), job.ID, "worker", "pressure", refundAttempt)
			require.NoError(t, err)
			require.True(t, applied)
			require.Equal(t, 2-boolToInt(refundAttempt), repository.jobs[0].Attempts)
			if refundAttempt {
				require.Nil(t, repository.jobs[0].LeaseUntil)
			} else {
				require.NotNil(t, repository.jobs[0].LeaseUntil)
				require.True(t, repository.jobs[0].LeaseUntil.Before(now))
			}
		}
	})
}

func boolToInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func TestBatchWorkerUploadRepositoryClaimsFailedJobsOnlyAfterBackoff(t *testing.T) {
	now := time.Date(2026, 8, 17, 12, 0, 0, 0, time.UTC)
	for _, testCase := range []struct {
		name         string
		failurePhase BaiduNetdiskUploadFailurePhase
		claim        func(*batchWorkerUploadRepository, time.Time) (BaiduNetdiskUploadJob, bool, error)
	}{
		{
			name:         "packaging",
			failurePhase: BaiduUploadFailurePackaging,
			claim: func(repository *batchWorkerUploadRepository, claimAt time.Time) (BaiduNetdiskUploadJob, bool, error) {
				batch, claimed, err := repository.ClaimNextPackagingJob(context.Background(), 9, "worker", claimAt, claimAt.Add(time.Minute), 5)
				return batch.Job, claimed, err
			},
		},
		{
			name:         "uploading",
			failurePhase: BaiduUploadFailureUploading,
			claim: func(repository *batchWorkerUploadRepository, claimAt time.Time) (BaiduNetdiskUploadJob, bool, error) {
				return repository.ClaimNextUploadJob(context.Background(), 9, "worker", claimAt, claimAt.Add(time.Minute), 5)
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			job := BaiduNetdiskUploadJob{
				ID: 11, AccountID: 9, Status: BaiduUploadJobFailed,
				FailurePhase: testCase.failurePhase, Attempts: 1, UpdatedAt: now.Add(-29 * time.Second),
			}
			repository := &batchWorkerUploadRepository{
				statefulWorkerUploadRepository: &statefulWorkerUploadRepository{job: job},
				batch:                          BaiduNetdiskUploadBatch{Job: job},
			}

			_, claimed, err := testCase.claim(repository, now)
			require.NoError(t, err)
			require.False(t, claimed)

			repository.job.UpdatedAt = now.Add(-30 * time.Second)
			claimedJob, claimed, err := testCase.claim(repository, now)
			require.NoError(t, err)
			require.True(t, claimed)
			require.Equal(t, 2, claimedJob.Attempts)
			require.True(t, claimedJob.AttemptCharged)
			require.Empty(t, claimedJob.FailurePhase)
		})
	}
}

func TestBatchWorkerUploadRepositoryCompletePackagingHandsAttemptToUpload(t *testing.T) {
	now := time.Date(2026, 8, 17, 12, 0, 0, 0, time.UTC)
	for _, attempts := range []int{3, 5} {
		t.Run(fmt.Sprintf("attempts_%d", attempts), func(t *testing.T) {
			leaseUntil := now.Add(time.Minute)
			job := BaiduNetdiskUploadJob{
				ID: 11, AccountID: 9, Status: BaiduUploadJobPackaging, Attempts: attempts,
				LeaseOwner: "packager", LeaseUntil: &leaseUntil,
			}
			repository := &batchWorkerUploadRepository{
				statefulWorkerUploadRepository: &statefulWorkerUploadRepository{job: job},
				batch:                          BaiduNetdiskUploadBatch{Job: job},
			}

			completed, applied, err := repository.CompletePackaging(context.Background(), job.ID, "packager", BaiduNetdiskUploadArtifact{
				LocalPath: "/tmp/archive.zip", RemotePath: "/apps/sub2api/archive.zip", Size: 1024, SHA256: strings.Repeat("a", 64),
			})
			require.NoError(t, err)
			require.True(t, applied)
			require.NotNil(t, completed.LeaseUntil)
			require.True(t, completed.LeaseUntil.Before(now))

			claimed, ok, err := repository.ClaimNextUploadJob(context.Background(), 9, "uploader", now, now.Add(time.Minute), 5)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, attempts, claimed.Attempts)
			require.False(t, claimed.AttemptCharged)
		})
	}
}

func TestBatchWorkerUploadRepositoryFailuresStartBackoffAtFailureTime(t *testing.T) {
	now := time.Now().UTC()
	leaseUntil := now.Add(time.Minute)
	for _, testCase := range []struct {
		name   string
		status BaiduNetdiskUploadJobStatus
		fail   func(*batchWorkerUploadRepository) (int, bool, error)
	}{
		{
			name:   "packaging",
			status: BaiduUploadJobPackaging,
			fail: func(repository *batchWorkerUploadRepository) (int, bool, error) {
				return repository.FailPackaging(context.Background(), 11, "worker", "failed")
			},
		},
		{
			name:   "uploading",
			status: BaiduUploadJobUploading,
			fail: func(repository *batchWorkerUploadRepository) (int, bool, error) {
				return repository.FailLeasedUpload(context.Background(), 11, "worker", "failed", false)
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			repository := &batchWorkerUploadRepository{statefulWorkerUploadRepository: &statefulWorkerUploadRepository{
				job: BaiduNetdiskUploadJob{
					ID: 11, AccountID: 9, Status: testCase.status, Attempts: 1,
					LeaseOwner: "worker", LeaseUntil: &leaseUntil, UpdatedAt: now.Add(-time.Hour),
				},
			}}
			before := time.Now().UTC()
			_, applied, err := testCase.fail(repository)
			after := time.Now().UTC()
			require.NoError(t, err)
			require.True(t, applied)
			require.False(t, repository.job.UpdatedAt.Before(before))
			require.False(t, repository.job.UpdatedAt.After(after))
		})
	}
}

func (r *batchWorkerUploadRepository) GetLocalArchiveUsage(_ context.Context, accountID int64) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if strings.TrimSpace(r.job.LocalPath) == "" || r.job.Size <= 0 {
		return 0, nil
	}
	if accountID > 0 && r.job.AccountID != accountID {
		return 0, nil
	}
	return r.job.Size, nil
}

func (r *concurrentBatchWorkerUploadRepository) PlanNextBatch(context.Context, int64, string, time.Time, BaiduNetdiskUploadBatchLimits) (BaiduNetdiskUploadBatch, bool, error) {
	return BaiduNetdiskUploadBatch{}, false, nil
}

func (r *concurrentBatchWorkerUploadRepository) ClaimNextPackagingJob(_ context.Context, accountID int64, owner string, now, until time.Time, maxAttempts int) (BaiduNetdiskUploadBatch, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.jobs {
		if r.batch.Job.ID != r.jobs[i].ID || len(r.batch.Items) == 0 {
			continue
		}
		claimable, attemptCharged := baiduUploadTestPackagingClaim(r.jobs[i], now, maxAttempts)
		if r.jobs[i].AccountID != accountID || !claimable {
			continue
		}
		r.jobs[i].Status = BaiduUploadJobPackaging
		r.jobs[i].LeaseOwner = owner
		r.jobs[i].LeaseUntil = &until
		r.jobs[i].AttemptCharged = attemptCharged
		if attemptCharged {
			r.jobs[i].Attempts++
		}
		r.jobs[i].FailurePhase = BaiduUploadFailureNone
		r.jobs[i].LastError = ""
		r.jobs[i].UpdatedAt = now
		batch := r.batch
		batch.Job = r.jobs[i]
		return batch, true, nil
	}
	return BaiduNetdiskUploadBatch{}, false, nil
}

func (r *concurrentBatchWorkerUploadRepository) CompletePackaging(_ context.Context, jobID int64, owner string, artifact BaiduNetdiskUploadArtifact) (BaiduNetdiskUploadJob, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.jobs {
		if r.jobs[i].ID != jobID || r.jobs[i].Status != BaiduUploadJobPackaging || r.jobs[i].LeaseOwner != owner {
			continue
		}
		expiredHandoff := time.Unix(0, 0).UTC()
		r.jobs[i].LocalPath = artifact.LocalPath
		r.jobs[i].RemotePath = artifact.RemotePath
		r.jobs[i].SHA256 = artifact.SHA256
		r.jobs[i].Size = artifact.Size
		r.jobs[i].UploadID = ""
		r.jobs[i].Status = BaiduUploadJobReady
		r.jobs[i].FailurePhase = BaiduUploadFailureNone
		r.jobs[i].LastError = ""
		r.jobs[i].LeaseOwner = ""
		r.jobs[i].LeaseUntil = &expiredHandoff
		r.jobs[i].UpdatedAt = time.Now().UTC()
		return r.jobs[i], true, nil
	}
	return BaiduNetdiskUploadJob{}, false, nil
}

func (r *concurrentBatchWorkerUploadRepository) FailPackaging(_ context.Context, jobID int64, owner, lastError string) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.jobs {
		if r.jobs[i].ID != jobID || r.jobs[i].Status != BaiduUploadJobPackaging || r.jobs[i].LeaseOwner != owner {
			continue
		}
		r.jobs[i].Status = BaiduUploadJobFailed
		r.jobs[i].FailurePhase = BaiduUploadFailurePackaging
		r.jobs[i].LastError = lastError
		r.jobs[i].LeaseOwner = ""
		r.jobs[i].LeaseUntil = nil
		r.jobs[i].UpdatedAt = time.Now().UTC()
		return r.jobs[i].FileCount, true, nil
	}
	return 0, false, nil
}

func (r *concurrentBatchWorkerUploadRepository) RequeuePackaging(_ context.Context, jobID int64, owner, lastError string, refundAttempt bool) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.jobs {
		if r.jobs[i].ID != jobID || r.jobs[i].Status != BaiduUploadJobPackaging || r.jobs[i].LeaseOwner != owner {
			continue
		}
		if refundAttempt && r.jobs[i].Attempts > 0 {
			r.jobs[i].Attempts--
		}
		r.jobs[i].FailurePhase = BaiduUploadFailureNone
		r.jobs[i].LastError = lastError
		r.jobs[i].LeaseOwner = ""
		if refundAttempt {
			r.jobs[i].LeaseUntil = nil
		} else {
			expired := time.Unix(0, 0).UTC()
			r.jobs[i].LeaseUntil = &expired
		}
		r.jobs[i].UpdatedAt = time.Now().UTC()
		return true, nil
	}
	return false, nil
}

func (r *concurrentBatchWorkerUploadRepository) ClaimNextUploadJob(_ context.Context, accountID int64, owner string, now time.Time, until time.Time, maxAttempts int) (BaiduNetdiskUploadJob, bool, error) {
	r.mu.Lock()
	for i := range r.jobs {
		claimable, attemptCharged := baiduUploadTestQueueClaim(r.jobs[i], now, maxAttempts)
		if r.jobs[i].AccountID != accountID || !claimable {
			continue
		}
		r.jobs[i].Status = BaiduUploadJobUploading
		r.jobs[i].LeaseOwner = owner
		r.jobs[i].LeaseUntil = &until
		r.jobs[i].AttemptCharged = attemptCharged
		if r.jobs[i].AttemptCharged {
			r.jobs[i].Attempts++
		}
		r.jobs[i].FailurePhase = BaiduUploadFailureNone
		r.jobs[i].LastError = ""
		r.jobs[i].UpdatedAt = now
		job := r.jobs[i]
		onClaim := r.onClaim
		r.onClaim = nil
		r.mu.Unlock()
		if onClaim != nil {
			onClaim()
		}
		return job, true, nil
	}
	r.mu.Unlock()
	return BaiduNetdiskUploadJob{}, false, nil
}

func (r *concurrentBatchWorkerUploadRepository) CompleteLeasedUpload(_ context.Context, job BaiduNetdiskUploadJob, owner string) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.jobs {
		if r.jobs[i].ID != job.ID || r.jobs[i].Status != BaiduUploadJobUploading || r.jobs[i].LeaseOwner != owner {
			continue
		}
		job.Status = BaiduUploadJobCompleted
		job.LeaseOwner = ""
		job.LeaseUntil = nil
		r.jobs[i] = job
		return job.FileCount, true, nil
	}
	return 0, false, nil
}

func (r *concurrentBatchWorkerUploadRepository) RequeueLeasedUpload(_ context.Context, jobID int64, owner, lastError string, refundAttempt bool) (int, bool, error) {
	r.mu.Lock()
	for i := range r.jobs {
		if r.jobs[i].ID != jobID || r.jobs[i].Status != BaiduUploadJobUploading || r.jobs[i].LeaseOwner != owner {
			continue
		}
		entered := r.requeueEntered
		release := r.requeueRelease
		if entered != nil {
			select {
			case <-entered:
			default:
				close(entered)
			}
		}
		r.mu.Unlock()
		if release != nil {
			<-release
		}
		r.mu.Lock()
		if r.jobs[i].Status != BaiduUploadJobUploading || r.jobs[i].LeaseOwner != owner {
			r.mu.Unlock()
			return 0, false, nil
		}
		if refundAttempt {
			r.jobs[i].Status = BaiduUploadJobReady
			if r.jobs[i].Attempts > 0 {
				r.jobs[i].Attempts--
			}
			r.jobs[i].LeaseUntil = nil
		} else {
			r.jobs[i].Status = BaiduUploadJobUploading
			expired := time.Unix(0, 0).UTC()
			r.jobs[i].LeaseUntil = &expired
		}
		r.jobs[i].LeaseOwner = ""
		r.jobs[i].LastError = lastError
		count := r.jobs[i].FileCount
		r.mu.Unlock()
		return count, true, nil
	}
	r.mu.Unlock()
	return 0, false, nil
}

func (r *concurrentBatchWorkerUploadRepository) RequeueLeasedUploadForPackaging(_ context.Context, jobID int64, owner, lastError string, refundAttempt bool) (int, bool, error) {
	r.mu.Lock()
	for i := range r.jobs {
		if r.jobs[i].ID != jobID || r.jobs[i].Status != BaiduUploadJobUploading || r.jobs[i].LeaseOwner != owner {
			continue
		}
		entered := r.repackageEntered
		release := r.repackageRelease
		if entered != nil {
			select {
			case <-entered:
			default:
				close(entered)
			}
		}
		r.mu.Unlock()
		if release != nil {
			<-release
		}
		r.mu.Lock()
		if r.jobs[i].Status != BaiduUploadJobUploading || r.jobs[i].LeaseOwner != owner {
			r.mu.Unlock()
			return 0, false, nil
		}
		r.jobs[i].Status = BaiduUploadJobPackaging
		if refundAttempt && r.jobs[i].Attempts > 0 {
			r.jobs[i].Attempts--
		}
		r.jobs[i].FailurePhase = BaiduUploadFailureNone
		r.jobs[i].LocalPath = ""
		r.jobs[i].UploadID = ""
		r.jobs[i].Size = 0
		r.jobs[i].SHA256 = ""
		r.jobs[i].LastError = lastError
		r.jobs[i].LeaseOwner = ""
		if refundAttempt {
			r.jobs[i].LeaseUntil = nil
		} else {
			expired := time.Unix(0, 0).UTC()
			r.jobs[i].LeaseUntil = &expired
		}
		count := r.jobs[i].FileCount
		r.mu.Unlock()
		return count, true, nil
	}
	r.mu.Unlock()
	return 0, false, nil
}

func (r *concurrentBatchWorkerUploadRepository) UpdateLeasedUploadCheckpoint(_ context.Context, jobID int64, owner, uploadID string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.jobs {
		if r.jobs[i].ID == jobID && r.jobs[i].Status == BaiduUploadJobUploading && r.jobs[i].LeaseOwner == owner && strings.TrimSpace(uploadID) != "" {
			r.jobs[i].UploadID = uploadID
			return true, nil
		}
	}
	return false, nil
}

func (r *concurrentBatchWorkerUploadRepository) FailLeasedUpload(_ context.Context, jobID int64, owner, lastError string, _ bool) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.jobs {
		if r.jobs[i].ID != jobID || r.jobs[i].Status != BaiduUploadJobUploading || r.jobs[i].LeaseOwner != owner {
			continue
		}
		r.jobs[i].Status = BaiduUploadJobFailed
		r.jobs[i].FailurePhase = BaiduUploadFailureUploading
		r.jobs[i].LeaseOwner = ""
		r.jobs[i].LeaseUntil = nil
		r.jobs[i].LastError = lastError
		r.jobs[i].UpdatedAt = time.Now().UTC()
		return r.jobs[i].FileCount, true, nil
	}
	return 0, false, nil
}

func (r *concurrentBatchWorkerUploadRepository) RenewJobLease(_ context.Context, jobID int64, owner string, until time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.jobs {
		if r.jobs[i].ID == jobID && r.jobs[i].Status == BaiduUploadJobUploading && r.jobs[i].LeaseOwner == owner {
			r.renewCalls++
			r.jobs[i].LeaseUntil = &until
			return true, nil
		}
	}
	return false, nil
}

func (r *concurrentBatchWorkerUploadRepository) statuses() []BaiduNetdiskUploadJobStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	statuses := make([]BaiduNetdiskUploadJobStatus, len(r.jobs))
	for i := range r.jobs {
		statuses[i] = r.jobs[i].Status
	}
	return statuses
}

type concurrencyWorkerUploadClient struct {
	mu       sync.Mutex
	active   int
	max      int
	expected int
	started  chan struct{}
	release  chan struct{}
}

func (c *concurrencyWorkerUploadClient) Upload(ctx context.Context, _ string, _ BaiduNetdiskUploadJob, _ int64) (BaiduNetdiskUploadResult, error) {
	c.mu.Lock()
	c.active++
	if c.active > c.max {
		c.max = c.active
	}
	if c.active == c.expected {
		select {
		case <-c.started:
		default:
			close(c.started)
		}
	}
	c.mu.Unlock()
	select {
	case <-c.release:
	case <-ctx.Done():
		return BaiduNetdiskUploadResult{}, ctx.Err()
	}
	c.mu.Lock()
	c.active--
	c.mu.Unlock()
	return BaiduNetdiskUploadResult{UploadID: "parallel"}, nil
}

func (c *concurrencyWorkerUploadClient) maxConcurrency() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.max
}

func (r *batchWorkerUploadRepository) PlanNextBatch(_ context.Context, accountID int64, owner string, _ time.Time, _ BaiduNetdiskUploadBatchLimits) (BaiduNetdiskUploadBatch, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.batch.Job.AccountID != accountID || r.job.ID != 0 {
		return BaiduNetdiskUploadBatch{}, false, nil
	}
	r.planCalls++
	r.job = r.batch.Job
	r.item = r.batch.Items[0]
	r.item.Status = BaiduUploadItemPackaged
	return r.batch, true, nil
}

func (r *batchWorkerUploadRepository) ClaimNextPackagingJob(_ context.Context, accountID int64, owner string, now time.Time, until time.Time, maxAttempts int) (BaiduNetdiskUploadBatch, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	claimable, attemptCharged := baiduUploadTestPackagingClaim(r.job, now, maxAttempts)
	if r.job.AccountID != accountID || !claimable {
		return BaiduNetdiskUploadBatch{}, false, nil
	}
	r.packagingClaims++
	r.job.Status = BaiduUploadJobPackaging
	r.job.AttemptCharged = attemptCharged
	if r.job.AttemptCharged {
		r.job.Attempts++
	}
	r.job.LeaseOwner = owner
	r.job.LeaseUntil = &until
	r.job.FailurePhase = BaiduUploadFailureNone
	r.job.LastError = ""
	r.job.UpdatedAt = now
	r.item.Status = BaiduUploadItemPackaged
	r.item.LastError = ""
	batch := r.batch
	batch.Job = r.job
	return batch, true, nil
}

func (r *batchWorkerUploadRepository) CompletePackaging(_ context.Context, jobID int64, owner string, artifact BaiduNetdiskUploadArtifact) (BaiduNetdiskUploadJob, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.job.ID != jobID || r.job.Status != BaiduUploadJobPackaging || r.job.LeaseOwner != owner {
		return BaiduNetdiskUploadJob{}, false, nil
	}
	r.job.LocalPath = artifact.LocalPath
	r.job.RemotePath = artifact.RemotePath
	r.job.SHA256 = artifact.SHA256
	r.job.Size = artifact.Size
	r.job.Status = BaiduUploadJobReady
	r.job.LeaseOwner = ""
	expiredHandoff := time.Unix(0, 0).UTC()
	r.job.LeaseUntil = &expiredHandoff
	return r.job, true, nil
}

func (r *batchWorkerUploadRepository) FailPackaging(_ context.Context, jobID int64, owner, lastError string) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.job.ID != jobID || r.job.Status != BaiduUploadJobPackaging || r.job.LeaseOwner != owner {
		return 0, false, nil
	}
	r.job.Status = BaiduUploadJobFailed
	r.job.FailurePhase = BaiduUploadFailurePackaging
	r.job.LastError = lastError
	r.job.LeaseOwner = ""
	r.job.LeaseUntil = nil
	r.job.UpdatedAt = time.Now().UTC()
	r.item.Status = BaiduUploadItemFailed
	r.item.LastError = lastError
	return r.job.FileCount, true, nil
}

func (r *batchWorkerUploadRepository) RequeuePackaging(_ context.Context, jobID int64, owner, lastError string, refundAttempt bool) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.job.ID != jobID || r.job.Status != BaiduUploadJobPackaging || r.job.LeaseOwner != owner {
		return false, nil
	}
	if refundAttempt && r.job.Attempts > 0 {
		r.job.Attempts--
	}
	r.job.LastError = lastError
	r.job.LeaseOwner = ""
	if refundAttempt {
		r.job.LeaseUntil = nil
	} else {
		expired := time.Unix(0, 0).UTC()
		r.job.LeaseUntil = &expired
	}
	r.item.Status = BaiduUploadItemPackaged
	r.item.LastError = ""
	return true, nil
}

func (r *batchWorkerUploadRepository) ClaimNextUploadJob(_ context.Context, accountID int64, owner string, now time.Time, until time.Time, maxAttempts int) (BaiduNetdiskUploadJob, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	claimable, attemptCharged := baiduUploadTestQueueClaim(r.job, now, maxAttempts)
	if r.job.AccountID != accountID || !claimable {
		return BaiduNetdiskUploadJob{}, false, nil
	}
	r.uploadClaims++
	r.job.Status = BaiduUploadJobUploading
	r.job.LeaseOwner = owner
	r.job.LeaseUntil = &until
	r.job.AttemptCharged = attemptCharged
	if r.job.AttemptCharged {
		r.job.Attempts++
	}
	r.job.FailurePhase = BaiduUploadFailureNone
	r.job.LastError = ""
	r.job.UpdatedAt = now
	r.item.Status = BaiduUploadItemPackaged
	r.item.LastError = ""
	return r.job, true, nil
}

func (r *batchWorkerUploadRepository) FailLeasedUpload(_ context.Context, jobID int64, owner, lastError string, _ bool) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.job.ID != jobID || r.job.Status != BaiduUploadJobUploading || r.job.LeaseOwner != owner {
		return 0, false, nil
	}
	r.job.Status = BaiduUploadJobFailed
	r.job.FailurePhase = BaiduUploadFailureUploading
	r.job.LastError = lastError
	r.job.LeaseOwner = ""
	r.job.LeaseUntil = nil
	r.job.UpdatedAt = time.Now().UTC()
	r.item.Status = BaiduUploadItemFailed
	r.item.LastError = lastError
	return r.job.FileCount, true, nil
}

func (r *batchWorkerUploadRepository) RequeueLeasedUpload(_ context.Context, jobID int64, owner, lastError string, refundAttempt bool) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.job.ID != jobID || r.job.Status != BaiduUploadJobUploading || r.job.LeaseOwner != owner {
		return 0, false, nil
	}
	if refundAttempt {
		r.job.Status = BaiduUploadJobReady
		if r.job.Attempts > 0 {
			r.job.Attempts--
		}
		r.job.LeaseUntil = nil
	} else {
		r.job.Status = BaiduUploadJobUploading
		expired := time.Unix(0, 0).UTC()
		r.job.LeaseUntil = &expired
	}
	r.job.LastError = lastError
	r.job.LeaseOwner = ""
	return r.job.FileCount, true, nil
}

func (r *batchWorkerUploadRepository) RequeueLeasedUploadForPackaging(_ context.Context, jobID int64, owner, lastError string, refundAttempt bool) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.job.ID != jobID || r.job.Status != BaiduUploadJobUploading || r.job.LeaseOwner != owner {
		return 0, false, nil
	}
	r.job.Status = BaiduUploadJobPackaging
	if refundAttempt && r.job.Attempts > 0 {
		r.job.Attempts--
	}
	r.job.FailurePhase = BaiduUploadFailureNone
	r.job.LocalPath = ""
	r.job.UploadID = ""
	r.job.Size = 0
	r.job.SHA256 = ""
	r.job.LastError = lastError
	r.job.LeaseOwner = ""
	if refundAttempt {
		r.job.LeaseUntil = nil
	} else {
		expired := time.Unix(0, 0).UTC()
		r.job.LeaseUntil = &expired
	}
	return r.job.FileCount, true, nil
}

func (r *batchWorkerUploadRepository) UpdateLeasedUploadCheckpoint(_ context.Context, jobID int64, owner, uploadID string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.job.ID != jobID || r.job.Status != BaiduUploadJobUploading || r.job.LeaseOwner != owner || strings.TrimSpace(uploadID) == "" {
		return false, nil
	}
	r.checkpointCalls++
	r.job.UploadID = uploadID
	return true, nil
}

func (r *batchWorkerUploadRepository) CompleteLeasedUpload(ctx context.Context, job BaiduNetdiskUploadJob, owner string) (int, bool, error) {
	r.mu.Lock()
	if r.completionEntered != nil {
		select {
		case <-r.completionEntered:
		default:
			close(r.completionEntered)
		}
	}
	release := r.completionRelease
	r.mu.Unlock()
	if release != nil {
		<-release
	}
	r.mu.Lock()
	if r.job.Status != BaiduUploadJobUploading || r.job.LeaseOwner != owner || r.job.ID != job.ID {
		r.mu.Unlock()
		return 0, false, nil
	}
	applied := true
	if r.completionApplied != nil {
		applied = *r.completionApplied
	}
	if r.completionErr == nil && applied {
		job.Status = BaiduUploadJobCompleted
		job.LeaseOwner = ""
		job.LeaseUntil = nil
		r.job = job
		r.item.Status = BaiduUploadItemUploaded
		r.item.CleanupStatus = BaiduCleanupPending
	}
	if r.forceRenewFailureAfterCompletion {
		r.forceRenewFailure = true
	}
	count := r.job.FileCount
	waitForRenewReject := r.waitForRenewRejectAfterCompletion || r.forceRenewFailureAfterCompletion
	renewRejected := r.renewRejected
	completionErr := r.completionErr
	r.mu.Unlock()
	if waitForRenewReject && renewRejected != nil {
		select {
		case <-renewRejected:
		case <-ctx.Done():
			return 0, false, ctx.Err()
		case <-time.After(time.Second):
			return 0, false, errors.New("renewal did not observe completed job")
		}
	}
	return count, applied, completionErr
}

func (r *batchWorkerUploadRepository) RenewJobLease(_ context.Context, jobID int64, owner string, until time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.forceRenewFailure && r.job.ID == jobID {
		if r.renewRejected != nil {
			select {
			case <-r.renewRejected:
			default:
				close(r.renewRejected)
			}
		}
		return false, r.renewFailure
	}
	if r.job.ID != jobID || r.job.LeaseOwner != owner || (r.job.Status != BaiduUploadJobPackaging && r.job.Status != BaiduUploadJobUploading) {
		if r.renewRejected != nil && r.job.ID == jobID {
			select {
			case <-r.renewRejected:
			default:
				close(r.renewRejected)
			}
		}
		return false, nil
	}
	r.renewCalls++
	r.job.LeaseUntil = &until
	return true, nil
}

type workerAccountRepository struct {
	account      BaiduNetdiskAccount
	credential   BaiduNetdiskAccountCredential
	mu           sync.Mutex
	claimAllowed bool
	claims       int
	releases     int
	leaseOwner   string
}

type parallelWorkerAccountRepository struct {
	workerAccountRepository
	accounts map[int64]BaiduNetdiskAccount
	leases   map[int64]string
}

func (r *parallelWorkerAccountRepository) List(context.Context) ([]BaiduNetdiskAccount, error) {
	return []BaiduNetdiskAccount{r.accounts[9], r.accounts[10]}, nil
}

func (r *parallelWorkerAccountRepository) Get(_ context.Context, id int64) (BaiduNetdiskAccount, error) {
	return r.accounts[id], nil
}

func (r *parallelWorkerAccountRepository) GetCredential(_ context.Context, id int64) (BaiduNetdiskAccountCredential, error) {
	return BaiduNetdiskAccountCredential{BaiduNetdiskAccount: r.accounts[id], AccessTokenCiphertext: "access", RefreshTokenCiphertext: "refresh"}, nil
}

func (r *parallelWorkerAccountRepository) ClaimAccountLease(_ context.Context, id int64, owner string, _ time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if prior := r.leases[id]; prior != "" && prior != owner {
		return false, nil
	}
	r.leases[id] = owner
	return true, nil
}

func (r *parallelWorkerAccountRepository) ReleaseAccountLease(_ context.Context, id int64, owner string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.leases[id] == owner {
		delete(r.leases, id)
	}
	return nil
}

type parallelWorkerUploadRepository struct {
	statefulWorkerUploadRepository
	starts  chan int64
	release chan struct{}
}

func (r *parallelWorkerUploadRepository) ListItems(_ context.Context, accountID int64, _ []BaiduNetdiskUploadItemStatus, _ int) ([]BaiduNetdiskUploadItem, error) {
	r.starts <- accountID
	<-r.release
	return nil, nil
}

func (r *workerAccountRepository) Create(context.Context, string) (BaiduNetdiskAccount, error) {
	return r.account, nil
}
func (r *workerAccountRepository) List(context.Context) ([]BaiduNetdiskAccount, error) {
	return []BaiduNetdiskAccount{r.account}, nil
}
func (r *workerAccountRepository) Get(context.Context, int64) (BaiduNetdiskAccount, error) {
	return r.account, nil
}
func (r *workerAccountRepository) GetCredential(context.Context, int64) (BaiduNetdiskAccountCredential, error) {
	return r.credential, nil
}
func (r *workerAccountRepository) FindByUID(context.Context, string) (BaiduNetdiskAccount, error) {
	return r.account, nil
}
func (r *workerAccountRepository) SaveAuthorization(context.Context, int64, string, string, string, time.Time, int64, int64) error {
	return nil
}
func (r *workerAccountRepository) SetEnabled(context.Context, int64, bool) error { return nil }

func (r *workerAccountRepository) SetStatus(_ context.Context, _ int64, status BaiduNetdiskAccountStatus, _ string) error {
	r.account.Status = status
	r.credential.Status = status
	return nil
}
func (r *workerAccountRepository) BeginTokenLease(context.Context, int64, string, time.Time) (bool, error) {
	return true, nil
}

func (r *workerAccountRepository) UpdateTokens(_ context.Context, _ int64, expectedVersion int64, access, refresh string, expiresAt time.Time) (bool, error) {
	if r.credential.TokenVersion != expectedVersion {
		return false, nil
	}
	r.credential.AccessTokenCiphertext = access
	r.credential.RefreshTokenCiphertext = refresh
	r.credential.TokenVersion++
	r.credential.TokenExpiresAt = &expiresAt
	r.account.TokenExpiresAt = &expiresAt
	return true, nil
}
func (r *workerAccountRepository) UpdateTokensForOwner(ctx context.Context, id int64, expectedVersion int64, access, refresh string, expiresAt time.Time, _ string) (bool, error) {
	return r.UpdateTokens(ctx, id, expectedVersion, access, refresh, expiresAt)
}
func (r *workerAccountRepository) CreateAuthSession(context.Context, BaiduNetdiskAuthSession) (int64, error) {
	return 1, nil
}
func (r *workerAccountRepository) ConsumeAuthSession(context.Context, string, time.Time) (BaiduNetdiskAuthSession, error) {
	return BaiduNetdiskAuthSession{}, nil
}
func (r *workerAccountRepository) ClaimAccountLease(_ context.Context, _ int64, owner string, _ time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.claims++
	if !r.claimAllowed || (r.leaseOwner != "" && r.leaseOwner != owner) {
		return false, nil
	}
	r.leaseOwner = owner
	return true, nil
}

func (r *workerAccountRepository) claimCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.claims
}

func (r *workerAccountRepository) hasLease() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.leaseOwner != ""
}
func (r *workerAccountRepository) ReleaseAccountLease(_ context.Context, _ int64, owner string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.leaseOwner == owner {
		r.leaseOwner = ""
		r.releases++
	}
	return nil
}
