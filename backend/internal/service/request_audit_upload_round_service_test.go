package service

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
)

func TestRequestAuditUploadRoundServiceReusesActiveRound(t *testing.T) {
	adminID := int64(42)
	repo := newRoundServiceUploadRepository(BaiduNetdiskUploadRound{
		ID: 9, Trigger: BaiduUploadRoundManual, AdminUserID: &adminID,
		MaxAuditFileID: 100, Status: BaiduUploadRoundScanning,
	})
	service := NewRequestAuditUploadRoundService(repo, nil)

	round, created, err := service.Create(context.Background(), BaiduUploadRoundManual, &adminID)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if created || round.ID != 9 || repo.createCalls != 1 {
		t.Fatalf("Create() = (%+v, %v), calls=%d; want existing round 9", round, created, repo.createCalls)
	}
}

func TestRequestAuditUploadRoundServiceResumesBoundedScanAcrossInstances(t *testing.T) {
	now := time.Date(2026, 8, 19, 12, 0, 0, 0, time.UTC)
	repo := newRoundServiceUploadRepository(BaiduNetdiskUploadRound{
		ID: 5, Trigger: BaiduUploadRoundAutomatic, MaxAuditFileID: 12,
		NextAuditFileID: 10, Status: BaiduUploadRoundPending, CreatedAt: now, UpdatedAt: now,
	})
	audits := &allocatorAuditRepository{files: []requestaudit.FileIndex{
		{ID: 11, RequestedModel: "gpt-5", RequestID: "req-11"},
		{ID: 12, RequestedModel: "gpt-5", RequestID: "req-12"},
		{ID: 13, RequestedModel: "gpt-5", RequestID: "req-13"},
	}}
	groups := &fakePackagerModelGroupRepository{group: BaiduNetdiskModelGroup{ID: 2, AccountID: 9, Enabled: true, RemoteDir: "gpt-5"}}
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9, Enabled: true, Status: BaiduNetdiskStatusAuthorized}}
	allocator := NewRequestAuditUploadAllocator(audits, groups, accounts, repo)
	first := NewRequestAuditUploadRoundService(repo, allocator)
	first.now = func() time.Time { return now }

	round, processed, err := first.RunOnce(context.Background(), 5, 1)
	if err != nil {
		t.Fatalf("first RunOnce() error = %v", err)
	}
	if processed != 1 || round.NextAuditFileID != 11 || round.Status != BaiduUploadRoundScanning {
		t.Fatalf("first RunOnce() round=%+v processed=%d", round, processed)
	}

	second := NewRequestAuditUploadRoundService(repo, allocator)
	second.now = func() time.Time { return now.Add(time.Minute) }
	round, processed, err = second.RunOnce(context.Background(), 5, 100)
	if err != nil {
		t.Fatalf("resumed RunOnce() error = %v", err)
	}
	if processed != 1 || round.NextAuditFileID != 12 || round.Status != BaiduUploadRoundRunning {
		t.Fatalf("resumed RunOnce() round=%+v processed=%d", round, processed)
	}
	if got := repo.allocatedIDs(); !reflect.DeepEqual(got, []int64{11, 12}) {
		t.Fatalf("allocated ids = %#v, want [11 12]", got)
	}
}

type roundServiceUploadRepository struct {
	allocatorNoopUploadRepository
	mu          sync.Mutex
	round       BaiduNetdiskUploadRound
	items       map[int64]BaiduNetdiskUploadItem
	createCalls int
}

func newRoundServiceUploadRepository(round BaiduNetdiskUploadRound) *roundServiceUploadRepository {
	return &roundServiceUploadRepository{round: round, items: make(map[int64]BaiduNetdiskUploadItem)}
}

func (r *roundServiceUploadRepository) CreateOrGetActiveRound(_ context.Context, _ BaiduNetdiskUploadRoundTrigger, _ *int64) (BaiduNetdiskUploadRound, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.createCalls++
	return r.round, false, nil
}

func (r *roundServiceUploadRepository) GetUploadRound(_ context.Context, id int64) (BaiduNetdiskUploadRound, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.round, nil
}

func (r *roundServiceUploadRepository) GetActiveUploadRound(context.Context) (BaiduNetdiskUploadRound, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.round, true, nil
}

func (r *roundServiceUploadRepository) GetLatestFailedAutomaticUploadRound(context.Context) (BaiduNetdiskUploadRound, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.round, r.round.Trigger == BaiduUploadRoundAutomatic && r.round.Status == BaiduUploadRoundFailed, nil
}

func (r *roundServiceUploadRepository) UpdateUploadRound(_ context.Context, _ int64, update BaiduNetdiskUploadRoundUpdate) (BaiduNetdiskUploadRound, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.round.Status = update.Status
	r.round.NextAuditFileID = update.NextAuditFileID
	r.round.ScannedFiles = update.ScannedFiles
	r.round.QueuedFiles = update.QueuedFiles
	r.round.UploadedFiles = update.UploadedFiles
	r.round.CleanedFiles = update.CleanedFiles
	r.round.ErrorMessage = update.ErrorMessage
	r.round.StartedAt = update.StartedAt
	r.round.FinishedAt = update.FinishedAt
	return r.round, nil
}

func (r *roundServiceUploadRepository) RefreshUploadRoundProgress(context.Context, int64) (BaiduNetdiskUploadRound, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.round.NextAuditFileID >= r.round.MaxAuditFileID {
		r.round.Status = BaiduUploadRoundRunning
	}
	return r.round, nil
}

func (r *roundServiceUploadRepository) AllocateAndAdvanceRound(_ context.Context, roundID, expected, maxID int64, file requestaudit.FileIndex, route BaiduNetdiskUploadRoute) (BaiduNetdiskUploadItem, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if roundID != r.round.ID || expected != r.round.NextAuditFileID || file.ID <= expected || file.ID > maxID || maxID != r.round.MaxAuditFileID {
		return BaiduNetdiskUploadItem{}, ErrRequestAuditUploadAllocationCursorConflict
	}
	item, exists := r.items[file.ID]
	if !exists {
		item = BaiduNetdiskUploadItem{ID: int64(len(r.items) + 1), RoundID: roundID, AuditFileID: file.ID, SourceAuditFileID: file.ID, ModelName: file.RequestedModel, RoutingStatus: route.RoutingStatus, Status: route.Status}
		r.items[file.ID] = item
	}
	r.round.NextAuditFileID = file.ID
	r.round.ScannedFiles++
	if route.RoutingStatus == BaiduRoutingRouted {
		r.round.QueuedFiles++
	}
	r.round.Status = BaiduUploadRoundScanning
	return item, nil
}

func (r *roundServiceUploadRepository) allocatedIDs() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	ids := make([]int64, 0, len(r.items))
	for id := int64(1); id <= r.round.MaxAuditFileID; id++ {
		if _, ok := r.items[id]; ok {
			ids = append(ids, id)
		}
	}
	return ids
}
