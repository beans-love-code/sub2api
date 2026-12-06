package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
)

func BenchmarkRequestAuditUploadPackBatch(b *testing.B) {
	fixture := newRequestAuditPackBenchmarkFixture(b, 100)
	fixture.run(b)
}

func BenchmarkRequestAuditUploadScheduler(b *testing.B) {
	for _, concurrency := range []int{1, 4} {
		b.Run(requestAuditSchedulerBenchmarkName(concurrency), func(b *testing.B) {
			runRequestAuditSchedulerBenchmark(b, concurrency)
		})
	}
}

type requestAuditPackBenchmarkFixture struct {
	packager    *RequestAuditUploadPackager
	batch       BaiduNetdiskUploadBatch
	sourceBytes int64
}

func newRequestAuditPackBenchmarkFixture(b *testing.B, count int) requestAuditPackBenchmarkFixture {
	b.Helper()
	sourceRoot := b.TempDir()
	uploadRoot := b.TempDir()
	createdAt := time.Date(2026, 8, 17, 12, 0, 0, 0, time.UTC)
	items := make([]BaiduNetdiskUploadItem, 0, count)
	var sourceBytes int64
	for index := 0; index < count; index++ {
		id := int64(index + 1)
		requestID := fmt.Sprintf("bench-request-%03d", id)
		payload := requestAuditBenchmarkRecordPayload(b, requestID, "gpt-5", createdAt, index)
		relative := filepath.ToSlash(filepath.Join("records", fmt.Sprintf("%03d.json", id)))
		absolute := filepath.Join(sourceRoot, filepath.FromSlash(relative))
		if err := os.MkdirAll(filepath.Dir(absolute), 0o700); err != nil {
			b.Fatal(err)
		}
		if err := os.WriteFile(absolute, payload, 0o600); err != nil {
			b.Fatal(err)
		}
		items = append(items, BaiduNetdiskUploadItem{
			ID: 1000 + id, AuditFileID: id, SourceAuditFileID: id, SourceRequestID: requestID,
			ModelGroupID: 2, AccountID: 9, ModelName: "gpt-5", RemoteDir: "audit/gpt-5",
			SourcePath: relative, SourceSize: int64(len(payload)), SourceSHA256: requestAuditBenchmarkSHA256(payload), SourceCreatedAt: createdAt,
		})
		sourceBytes += int64(len(payload))
	}
	job := BaiduNetdiskUploadJob{
		ID: 7, AccountID: 9, ModelGroupID: 2, FileCount: len(items), SourceBytes: sourceBytes,
		SourceDate: "2026-08-17", RemoteDirSnapshot: "audit/gpt-5", ArchiveVersion: 2,
		Status: BaiduUploadJobPackaging,
	}
	sources := make([]BaiduNetdiskUploadPlanSource, len(items))
	for index := range items {
		sources[index] = BaiduNetdiskUploadPlanSource{SourceAuditFileID: items[index].SourceAuditFileID, SHA256: items[index].SourceSHA256}
	}
	planKey, err := BuildBaiduNetdiskUploadPlanKey(BaiduNetdiskUploadPlan{
		ArchiveVersion: 2, AccountID: job.AccountID, ModelGroupID: job.ModelGroupID,
		RemoteDir: job.RemoteDirSnapshot, SourceDate: createdAt, Sources: sources,
	})
	if err != nil {
		b.Fatal(err)
	}
	job.PlanKey = planKey
	hash := strings.TrimPrefix(planKey, "v2:")
	job.RemotePath = "/apps/sub2api/audit/gpt-5/2026/08/17/audit-2026-08-17-" + hash[:12] + ".zip"
	if err := os.MkdirAll(filepath.Join(uploadRoot, "9"), 0o700); err != nil {
		b.Fatal(err)
	}
	return requestAuditPackBenchmarkFixture{
		packager: &RequestAuditUploadPackager{sourceRoot: sourceRoot, uploadRoot: uploadRoot},
		batch:    BaiduNetdiskUploadBatch{Job: job, Items: items}, sourceBytes: sourceBytes,
	}
}

func (f requestAuditPackBenchmarkFixture) run(b *testing.B) {
	b.Helper()
	b.ReportAllocs()
	b.SetBytes(f.sourceBytes)
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		artifact, reused, err := f.packager.PackBatch(context.Background(), f.batch)
		if err != nil {
			b.Fatal(err)
		}
		if reused {
			b.Fatal("pack benchmark unexpectedly reused an existing archive")
		}
		b.StopTimer()
		if err := os.Remove(artifact.LocalPath); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
	b.StopTimer()
	if elapsed := b.Elapsed(); elapsed > 0 {
		throughput := float64(f.sourceBytes) * float64(b.N) / float64(1<<20) / elapsed.Seconds()
		b.ReportMetric(throughput, "source-MiB/s")
	}
}

func requestAuditBenchmarkRecordPayload(b *testing.B, requestID, model string, createdAt time.Time, sequence int) []byte {
	b.Helper()
	prompt := strings.Repeat(fmt.Sprintf("benchmark prompt %03d with realistic request context. ", sequence), 160)
	response := strings.Repeat(fmt.Sprintf("benchmark response %03d with audited model output. ", sequence), 160)
	requestBody, err := json.Marshal(map[string]any{
		"model":    model,
		"messages": []map[string]string{{"role": "system", "content": "answer precisely"}, {"role": "user", "content": prompt}},
	})
	if err != nil {
		b.Fatal(err)
	}
	responseBody, err := json.Marshal(map[string]any{
		"id": requestID + "-response", "model": model,
		"choices": []map[string]any{{"index": 0, "message": map[string]string{"role": "assistant", "content": response}}},
	})
	if err != nil {
		b.Fatal(err)
	}
	record := requestaudit.NewRecordV2(requestaudit.MetadataV2{RequestID: requestID, SessionID: "bench-session", CreatedAt: createdAt})
	record.Identity = requestaudit.IdentityV2{UserID: 100, APIKeyID: 200, GroupID: 300}
	record.Route = requestaudit.RouteV2{Protocol: requestaudit.ProtocolOpenAI, Endpoint: "/v1/chat/completions", RequestedModel: model, UpstreamModel: model}
	requestPayload := requestaudit.EncodePayload(requestBody, 0)
	responsePayload := requestaudit.EncodePayload(responseBody, 0)
	record.Request.Raw = &requestPayload
	record.Response.Raw = &responsePayload
	record.Response.FinalText = requestaudit.FinalTextV2{Mode: requestaudit.FinalTextFull, Source: requestaudit.FinalTextSourceResponseRaw, Value: response}
	record.Usage = requestaudit.UsageV2{InputTokens: 2048, OutputTokens: 1024, TotalTokens: 3072}
	record.Runtime = requestaudit.RuntimeV2{Complete: true, CompletionReason: "completed", StatusCode: 200}
	payload, err := json.Marshal(record)
	if err != nil {
		b.Fatal(err)
	}
	return payload
}

func requestAuditBenchmarkSHA256(payload []byte) string {
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:])
}

func requestAuditSchedulerBenchmarkName(concurrency int) string {
	return fmt.Sprintf("concurrency=%d", concurrency)
}

func runRequestAuditSchedulerBenchmark(b *testing.B, concurrency int) {
	b.Helper()
	const jobCount = 100
	expiresAt := time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)
	account := BaiduNetdiskAccount{
		ID: 1, Name: "benchmark", UID: "uid-benchmark", RemoteRoot: "/apps/sub2api",
		Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt, QuotaTotal: 1 << 40,
	}
	accounts := newRequestAuditE2EAccountRepository([]requestAuditE2EAccountFixture{{account: account, accessToken: "benchmark-token"}})
	oauth := &requestAuditE2EOAuthClient{profiles: map[string]BaiduUserProfile{
		"benchmark-token": {UID: account.UID, QuotaTotal: account.QuotaTotal},
	}}
	accountService := NewBaiduNetdiskService(accounts, oauth, requestAuditE2ECipher{})
	uploader := newRequestAuditSchedulerBenchmarkUploader(concurrency)
	b.ReportAllocs()
	b.ResetTimer()
	for iteration := 0; iteration < b.N; iteration++ {
		b.StopTimer()
		uploads := newRequestAuditSchedulerBenchmarkRepository(jobCount, account.ID)
		worker := &RequestAuditUploadWorker{
			accounts: accounts, uploads: uploads, packager: &RequestAuditUploadPackager{},
			client: uploader, service: accountService, uploadConcurrency: concurrency,
			partSize: 4 << 20, maxRetry: 5, leaseDuration: 15 * time.Minute,
			releaseTimeout: time.Second, owner: "request-audit-scheduler-benchmark",
		}
		b.StartTimer()
		err := worker.processAccountBatches(context.Background(), account)
		b.StopTimer()
		if err != nil {
			b.Fatal(err)
		}
		if completed := uploads.completedCount(); completed != jobCount {
			b.Fatalf("completed jobs = %d, want %d", completed, jobCount)
		}
	}
}

type requestAuditSchedulerBenchmarkRepository struct {
	mu   sync.Mutex
	jobs []BaiduNetdiskUploadJob
}

func TestRequestAuditSchedulerBenchmarkRepositoryPackagingContract(t *testing.T) {
	now := time.Date(2026, 8, 17, 12, 0, 0, 0, time.UTC)
	newRepository := func(job BaiduNetdiskUploadJob) *requestAuditSchedulerBenchmarkRepository {
		return &requestAuditSchedulerBenchmarkRepository{jobs: []BaiduNetdiskUploadJob{job}}
	}

	for _, testCase := range []struct {
		name            string
		job             BaiduNetdiskUploadJob
		wantClaimed     bool
		wantAttempts    int
		wantAttemptPaid bool
	}{
		{name: "fresh", job: BaiduNetdiskUploadJob{ID: 1, AccountID: 9, Status: BaiduUploadJobPackaging}, wantClaimed: true, wantAttempts: 1, wantAttemptPaid: true},
		{
			name: "failed before backoff", job: BaiduNetdiskUploadJob{
				ID: 1, AccountID: 9, Status: BaiduUploadJobFailed, FailurePhase: BaiduUploadFailurePackaging,
				Attempts: 1, UpdatedAt: now.Add(-29 * time.Second),
			},
		},
		{
			name: "failed when due", job: BaiduNetdiskUploadJob{
				ID: 1, AccountID: 9, Status: BaiduUploadJobFailed, FailurePhase: BaiduUploadFailurePackaging,
				Attempts: 1, UpdatedAt: now.Add(-30 * time.Second),
			},
			wantClaimed: true, wantAttempts: 2, wantAttemptPaid: true,
		},
		{
			name: "expired takeover", job: BaiduNetdiskUploadJob{
				ID: 1, AccountID: 9, Status: BaiduUploadJobPackaging, Attempts: 5,
				LeaseOwner: "stale", LeaseUntil: timePointer(now.Add(-time.Second)),
			},
			wantClaimed: true, wantAttempts: 5, wantAttemptPaid: false,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			repository := newRepository(testCase.job)
			batch, claimed, err := repository.ClaimNextPackagingJob(context.Background(), 9, "worker", now, now.Add(time.Minute), 5)
			if err != nil {
				t.Fatal(err)
			}
			if claimed != testCase.wantClaimed {
				t.Fatalf("claimed = %v, want %v", claimed, testCase.wantClaimed)
			}
			if claimed && (batch.Job.Attempts != testCase.wantAttempts || batch.Job.AttemptCharged != testCase.wantAttemptPaid) {
				t.Fatalf("claim attempts/charged = %d/%v, want %d/%v", batch.Job.Attempts, batch.Job.AttemptCharged, testCase.wantAttempts, testCase.wantAttemptPaid)
			}
		})
	}

	t.Run("complete failure and requeue", func(t *testing.T) {
		job := BaiduNetdiskUploadJob{
			ID: 1, AccountID: 9, Status: BaiduUploadJobPackaging, Attempts: 5, FileCount: 1,
			LeaseOwner: "worker", LeaseUntil: timePointer(now.Add(time.Minute)), UpdatedAt: now.Add(-time.Hour),
		}
		repository := newRepository(job)
		completed, applied, err := repository.CompletePackaging(context.Background(), job.ID, "worker", BaiduNetdiskUploadArtifact{
			LocalPath: "/tmp/archive.zip", RemotePath: "/apps/sub2api/archive.zip", Size: 10, SHA256: strings.Repeat("a", 64),
		})
		if err != nil || !applied || completed.LeaseUntil == nil || !completed.LeaseUntil.Before(now) {
			t.Fatalf("complete packaging = %#v, applied=%v, err=%v", completed, applied, err)
		}
		claimed, ok, err := repository.ClaimNextUploadJob(context.Background(), 9, "uploader", now, now.Add(time.Minute), 5)
		if err != nil || !ok || claimed.Attempts != 5 || claimed.AttemptCharged {
			t.Fatalf("handoff claim = %#v, claimed=%v, err=%v", claimed, ok, err)
		}

		job.Attempts = 2
		job.Status, job.LeaseOwner, job.LeaseUntil = BaiduUploadJobPackaging, "worker", timePointer(now.Add(time.Minute))
		repository = newRepository(job)
		before := time.Now().UTC()
		_, applied, err = repository.FailPackaging(context.Background(), job.ID, "worker", "failed")
		after := time.Now().UTC()
		if err != nil || !applied || repository.jobs[0].FailurePhase != BaiduUploadFailurePackaging || repository.jobs[0].UpdatedAt.Before(before) || repository.jobs[0].UpdatedAt.After(after) {
			t.Fatalf("fail packaging state = %#v, applied=%v, err=%v", repository.jobs[0], applied, err)
		}

		for _, refundAttempt := range []bool{true, false} {
			job.Status, job.LeaseOwner, job.LeaseUntil = BaiduUploadJobPackaging, "worker", timePointer(now.Add(time.Minute))
			repository = newRepository(job)
			applied, err := repository.RequeuePackaging(context.Background(), job.ID, "worker", "pressure", refundAttempt)
			if err != nil || !applied {
				t.Fatalf("requeue refund=%v applied=%v err=%v", refundAttempt, applied, err)
			}
			wantAttempts := 2 - boolToInt(refundAttempt)
			if repository.jobs[0].Attempts != wantAttempts {
				t.Fatalf("requeue refund=%v attempts=%d want=%d", refundAttempt, repository.jobs[0].Attempts, wantAttempts)
			}
			if refundAttempt != (repository.jobs[0].LeaseUntil == nil) {
				t.Fatalf("requeue refund=%v lease=%v", refundAttempt, repository.jobs[0].LeaseUntil)
			}
			if !refundAttempt && !repository.jobs[0].LeaseUntil.Before(now) {
				t.Fatalf("no-refund lease must be expired: %v", repository.jobs[0].LeaseUntil)
			}
		}
	})
}

func newRequestAuditSchedulerBenchmarkRepository(count int, accountID int64) *requestAuditSchedulerBenchmarkRepository {
	jobs := make([]BaiduNetdiskUploadJob, count)
	for index := range jobs {
		jobs[index] = BaiduNetdiskUploadJob{
			ID: int64(index + 1), AccountID: accountID, ModelGroupID: 1,
			RemotePath: fmt.Sprintf("/apps/sub2api/benchmark/%03d.tar.gz", index+1),
			Size:       1, FileCount: 1, ArchiveVersion: 1, Status: BaiduUploadJobReady,
		}
	}
	return &requestAuditSchedulerBenchmarkRepository{jobs: jobs}
}

func (*requestAuditSchedulerBenchmarkRepository) EnsureItem(_ context.Context, item BaiduNetdiskUploadItem) (BaiduNetdiskUploadItem, error) {
	return item, nil
}

func (*requestAuditSchedulerBenchmarkRepository) ListItems(context.Context, int64, []BaiduNetdiskUploadItemStatus, int) ([]BaiduNetdiskUploadItem, error) {
	return nil, nil
}

func (*requestAuditSchedulerBenchmarkRepository) UpdateItem(context.Context, BaiduNetdiskUploadItem, BaiduNetdiskUploadItemStatus) (bool, error) {
	return false, nil
}

func (*requestAuditSchedulerBenchmarkRepository) CreateJob(_ context.Context, job BaiduNetdiskUploadJob) (BaiduNetdiskUploadJob, error) {
	return job, nil
}

func (*requestAuditSchedulerBenchmarkRepository) ListJobs(context.Context, int64, []BaiduNetdiskUploadJobStatus, int) ([]BaiduNetdiskUploadJob, error) {
	return nil, nil
}

func (*requestAuditSchedulerBenchmarkRepository) UpdateJob(context.Context, BaiduNetdiskUploadJob, BaiduNetdiskUploadJobStatus) (bool, error) {
	return false, nil
}

func (*requestAuditSchedulerBenchmarkRepository) ListJobsForItems(context.Context, []int64) ([]BaiduNetdiskUploadJob, error) {
	return nil, nil
}

func (*requestAuditSchedulerBenchmarkRepository) ListParts(context.Context, int64) ([]BaiduNetdiskUploadPart, error) {
	return nil, nil
}

func (*requestAuditSchedulerBenchmarkRepository) UpsertPart(context.Context, BaiduNetdiskUploadPart) error {
	return nil
}

func (*requestAuditSchedulerBenchmarkRepository) PlanNextBatch(context.Context, int64, string, time.Time, BaiduNetdiskUploadBatchLimits) (BaiduNetdiskUploadBatch, bool, error) {
	return BaiduNetdiskUploadBatch{}, false, nil
}

func (r *requestAuditSchedulerBenchmarkRepository) ClaimNextPackagingJob(_ context.Context, accountID int64, owner string, now, until time.Time, maxAttempts int) (BaiduNetdiskUploadBatch, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for index := range r.jobs {
		job := r.jobs[index]
		claimable, attemptCharged := baiduUploadTestPackagingClaim(job, now, maxAttempts)
		if job.AccountID != accountID || !claimable {
			continue
		}
		job.Status, job.LeaseOwner, job.LeaseUntil = BaiduUploadJobPackaging, owner, &until
		job.AttemptCharged = attemptCharged
		if attemptCharged {
			job.Attempts++
		}
		job.FailurePhase, job.LastError, job.UpdatedAt = BaiduUploadFailureNone, "", now
		r.jobs[index] = job
		return BaiduNetdiskUploadBatch{Job: job}, true, nil
	}
	return BaiduNetdiskUploadBatch{}, false, nil
}

func (r *requestAuditSchedulerBenchmarkRepository) CompletePackaging(_ context.Context, jobID int64, owner string, artifact BaiduNetdiskUploadArtifact) (BaiduNetdiskUploadJob, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for index := range r.jobs {
		job := r.jobs[index]
		if job.ID != jobID || job.Status != BaiduUploadJobPackaging || job.LeaseOwner != owner {
			continue
		}
		expiredHandoff := time.Unix(0, 0).UTC()
		job.LocalPath = artifact.LocalPath
		job.RemotePath = artifact.RemotePath
		job.SHA256 = artifact.SHA256
		job.Size = artifact.Size
		job.UploadID = ""
		job.Status = BaiduUploadJobReady
		job.FailurePhase = BaiduUploadFailureNone
		job.LastError = ""
		job.LeaseOwner = ""
		job.LeaseUntil = &expiredHandoff
		job.UpdatedAt = time.Now().UTC()
		r.jobs[index] = job
		return job, true, nil
	}
	return BaiduNetdiskUploadJob{}, false, nil
}

func (r *requestAuditSchedulerBenchmarkRepository) FailPackaging(_ context.Context, jobID int64, owner, lastError string) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for index := range r.jobs {
		job := r.jobs[index]
		if job.ID != jobID || job.Status != BaiduUploadJobPackaging || job.LeaseOwner != owner {
			continue
		}
		job.Status = BaiduUploadJobFailed
		job.FailurePhase = BaiduUploadFailurePackaging
		job.LastError = lastError
		job.LeaseOwner = ""
		job.LeaseUntil = nil
		job.UpdatedAt = time.Now().UTC()
		r.jobs[index] = job
		return job.FileCount, true, nil
	}
	return 0, false, nil
}

func (r *requestAuditSchedulerBenchmarkRepository) RequeuePackaging(_ context.Context, jobID int64, owner, lastError string, refundAttempt bool) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for index := range r.jobs {
		job := r.jobs[index]
		if job.ID != jobID || job.Status != BaiduUploadJobPackaging || job.LeaseOwner != owner {
			continue
		}
		if refundAttempt && job.Attempts > 0 {
			job.Attempts--
		}
		job.FailurePhase = BaiduUploadFailureNone
		job.LastError = lastError
		job.LeaseOwner = ""
		if refundAttempt {
			job.LeaseUntil = nil
		} else {
			expired := time.Unix(0, 0).UTC()
			job.LeaseUntil = &expired
		}
		job.UpdatedAt = time.Now().UTC()
		r.jobs[index] = job
		return true, nil
	}
	return false, nil
}

func (r *requestAuditSchedulerBenchmarkRepository) ClaimNextUploadJob(_ context.Context, accountID int64, owner string, now time.Time, until time.Time, maxAttempts int) (BaiduNetdiskUploadJob, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for index := range r.jobs {
		job := r.jobs[index]
		claimable, attemptCharged := baiduUploadTestQueueClaim(job, now, maxAttempts)
		if job.AccountID != accountID || !claimable {
			continue
		}
		job.Status, job.LeaseOwner, job.LeaseUntil = BaiduUploadJobUploading, owner, &until
		job.AttemptCharged = attemptCharged
		if job.AttemptCharged {
			job.Attempts++
		}
		job.FailurePhase, job.LastError, job.UpdatedAt = BaiduUploadFailureNone, "", now
		r.jobs[index] = job
		return job, true, nil
	}
	return BaiduNetdiskUploadJob{}, false, nil
}

func (r *requestAuditSchedulerBenchmarkRepository) FailLeasedUpload(_ context.Context, jobID int64, owner, lastError string, _ bool) (int, bool, error) {
	return r.finishLeasedJob(jobID, owner, BaiduUploadJobFailed, lastError)
}

func (r *requestAuditSchedulerBenchmarkRepository) RequeueLeasedUpload(_ context.Context, jobID int64, owner, lastError string, refundAttempt bool) (int, bool, error) {
	return r.finishLeasedJob(jobID, owner, BaiduUploadJobReady, lastError, refundAttempt)
}

func (r *requestAuditSchedulerBenchmarkRepository) RequeueLeasedUploadForPackaging(_ context.Context, jobID int64, owner, lastError string, refundAttempt bool) (int, bool, error) {
	return r.finishLeasedJob(jobID, owner, BaiduUploadJobPackaging, lastError, refundAttempt)
}

func (r *requestAuditSchedulerBenchmarkRepository) RenewJobLease(_ context.Context, jobID int64, owner string, until time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for index := range r.jobs {
		if r.jobs[index].ID == jobID && r.jobs[index].Status == BaiduUploadJobUploading && r.jobs[index].LeaseOwner == owner {
			r.jobs[index].LeaseUntil = &until
			return true, nil
		}
	}
	return false, nil
}

func (r *requestAuditSchedulerBenchmarkRepository) CompleteLeasedUpload(_ context.Context, completed BaiduNetdiskUploadJob, owner string) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for index := range r.jobs {
		if r.jobs[index].ID != completed.ID || r.jobs[index].Status != BaiduUploadJobUploading || r.jobs[index].LeaseOwner != owner {
			continue
		}
		completed.Status, completed.LeaseOwner, completed.LeaseUntil = BaiduUploadJobCompleted, "", nil
		r.jobs[index] = completed
		return completed.FileCount, true, nil
	}
	return 0, false, nil
}

func (*requestAuditSchedulerBenchmarkRepository) RecoverCompletedUpload(context.Context, int64) (int, bool, error) {
	return 0, false, nil
}

func (*requestAuditSchedulerBenchmarkRepository) ListCompletedUploadsForRecovery(context.Context, int) ([]BaiduNetdiskUploadJob, error) {
	return nil, nil
}

func (r *requestAuditSchedulerBenchmarkRepository) finishLeasedJob(jobID int64, owner string, status BaiduNetdiskUploadJobStatus, lastError string, refundAttempt ...bool) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for index := range r.jobs {
		if r.jobs[index].ID != jobID || r.jobs[index].Status != BaiduUploadJobUploading || r.jobs[index].LeaseOwner != owner {
			continue
		}
		refund := len(refundAttempt) == 0 || refundAttempt[0]
		if refund && r.jobs[index].Attempts > 0 && status != BaiduUploadJobFailed {
			r.jobs[index].Attempts--
		}
		r.jobs[index].Status, r.jobs[index].LastError = status, lastError
		if status == BaiduUploadJobFailed {
			r.jobs[index].FailurePhase = BaiduUploadFailureUploading
		}
		r.jobs[index].UpdatedAt = time.Now().UTC()
		r.jobs[index].LeaseOwner = ""
		if refund || status == BaiduUploadJobFailed {
			r.jobs[index].LeaseUntil = nil
		} else {
			expired := time.Unix(0, 0).UTC()
			r.jobs[index].LeaseUntil = &expired
			if status == BaiduUploadJobReady {
				r.jobs[index].Status = BaiduUploadJobUploading
			}
		}
		return r.jobs[index].FileCount, true, nil
	}
	return 0, false, nil
}

func (r *requestAuditSchedulerBenchmarkRepository) completedCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	completed := 0
	for _, job := range r.jobs {
		if job.Status == BaiduUploadJobCompleted {
			completed++
		}
	}
	return completed
}

type requestAuditSchedulerBenchmarkUploader struct {
	mu          sync.Mutex
	cond        *sync.Cond
	parallelism int
	waiting     int
	generation  int
}

func newRequestAuditSchedulerBenchmarkUploader(parallelism int) *requestAuditSchedulerBenchmarkUploader {
	uploader := &requestAuditSchedulerBenchmarkUploader{parallelism: parallelism}
	uploader.cond = sync.NewCond(&uploader.mu)
	return uploader
}

func (u *requestAuditSchedulerBenchmarkUploader) Upload(_ context.Context, _ string, job BaiduNetdiskUploadJob, _ int64) (BaiduNetdiskUploadResult, error) {
	u.mu.Lock()
	generation := u.generation
	u.waiting++
	if u.waiting == u.parallelism {
		u.waiting = 0
		u.generation++
		u.cond.Broadcast()
	} else {
		for generation == u.generation {
			u.cond.Wait()
		}
	}
	u.mu.Unlock()
	return BaiduNetdiskUploadResult{RemotePath: job.RemotePath}, nil
}
