package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
)

func TestBaiduNetdiskUploadControllerHonorsAdministratorSwitchAndStartsImmediately(t *testing.T) {
	settingsRepo := newControllerSettingRepository()
	runtime := NewBaiduNetdiskRuntimeSettingsService(settingsRepo)
	roundRepo := newControllerRoundRepository()
	rounds := NewRequestAuditUploadRoundService(roundRepo, newEmptyRoundAllocator(roundRepo))
	accounts := &controllerAccountRepository{accounts: []BaiduNetdiskAccount{{ID: 1, Enabled: true, Status: BaiduNetdiskStatusAuthorized}}}
	health := &controllerHealthChecker{}
	controller := NewBaiduNetdiskUploadController(runtime, rounds, accounts, nil, health)

	status, err := controller.CheckNow(context.Background())
	if err != nil {
		t.Fatalf("disabled CheckNow() error = %v", err)
	}
	if status.State != BaiduUploadControllerDisabled || roundRepo.createCallCount() != 0 {
		t.Fatalf("disabled status=%+v create calls=%d", status, roundRepo.createCallCount())
	}

	enabled := true
	if _, err := runtime.Update(context.Background(), BaiduNetdiskRuntimeSettingsUpdate{AutoUploadEnabled: &enabled}); err != nil {
		t.Fatalf("enable runtime setting: %v", err)
	}
	status, err = controller.CheckNow(context.Background())
	if err != nil {
		t.Fatalf("enabled CheckNow() error = %v", err)
	}
	if status.State != BaiduUploadControllerRunning || roundRepo.createCallCount() != 1 || status.ActiveRoundID == 0 {
		t.Fatalf("enabled status=%+v create calls=%d", status, roundRepo.createCallCount())
	}
	if _, err := controller.CheckNow(context.Background()); err != nil {
		t.Fatalf("repeated enabled CheckNow() error = %v", err)
	}
	if roundRepo.createCallCount() != 1 {
		t.Fatalf("active round was duplicated: create calls=%d", roundRepo.createCallCount())
	}
	if controller.interval != 30*time.Minute {
		t.Fatalf("controller interval = %v, want 30m", controller.interval)
	}

	disabled := false
	if _, err := runtime.Update(context.Background(), BaiduNetdiskRuntimeSettingsUpdate{AutoUploadEnabled: &disabled}); err != nil {
		t.Fatalf("disable runtime setting: %v", err)
	}
	status, err = controller.CheckNow(context.Background())
	if err != nil {
		t.Fatalf("disabled-again CheckNow() error = %v", err)
	}
	if status.State != BaiduUploadControllerDisabled || roundRepo.createCallCount() != 1 {
		t.Fatalf("disabled-again status=%+v create calls=%d", status, roundRepo.createCallCount())
	}
}

func TestBaiduNetdiskUploadControllerObserverStartsRoundWhenSwitchTurnsOn(t *testing.T) {
	settingsRepo := newControllerSettingRepository()
	runtime := NewBaiduNetdiskRuntimeSettingsService(settingsRepo)
	roundRepo := newControllerRoundRepository()
	rounds := NewRequestAuditUploadRoundService(roundRepo, newEmptyRoundAllocator(roundRepo))
	accounts := &controllerAccountRepository{accounts: []BaiduNetdiskAccount{{ID: 1, Enabled: true, Status: BaiduNetdiskStatusAuthorized}}}
	controller := NewBaiduNetdiskUploadController(runtime, rounds, accounts, nil, &controllerHealthChecker{})
	controller.Start()
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := controller.Stop(stopCtx); err != nil {
			t.Fatalf("Stop() error = %v", err)
		}
	})

	enabled := true
	if _, err := runtime.Update(context.Background(), BaiduNetdiskRuntimeSettingsUpdate{AutoUploadEnabled: &enabled}); err != nil {
		t.Fatalf("enable runtime setting: %v", err)
	}
	deadline := time.Now().Add(time.Second)
	for roundRepo.createCallCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if roundRepo.createCallCount() != 1 {
		t.Fatalf("observer create calls=%d, want 1", roundRepo.createCallCount())
	}
}

func TestBaiduNetdiskUploadControllerIsolatesSingleAccountFailure(t *testing.T) {
	settingsRepo := newControllerSettingRepository()
	settingsRepo.values[SettingKeyBaiduNetdiskAutoUploadEnabled] = "true"
	runtime := NewBaiduNetdiskRuntimeSettingsService(settingsRepo)
	roundRepo := newControllerRoundRepository()
	rounds := NewRequestAuditUploadRoundService(roundRepo, newEmptyRoundAllocator(roundRepo))
	accounts := &controllerAccountRepository{accounts: []BaiduNetdiskAccount{
		{ID: 1, Name: "broken", Enabled: true, Status: BaiduNetdiskStatusAuthorized},
		{ID: 2, Name: "healthy", Enabled: true, Status: BaiduNetdiskStatusAuthorized},
	}}
	health := &controllerHealthChecker{errors: map[int64]error{1: ErrBaiduNetdiskHealthAccountUnavailable}}
	controller := NewBaiduNetdiskUploadController(runtime, rounds, accounts, nil, health)

	status, err := controller.CheckNow(context.Background())
	if err != nil {
		t.Fatalf("CheckNow() error = %v", err)
	}
	if status.State != BaiduUploadControllerRunning || roundRepo.createCallCount() != 1 {
		t.Fatalf("status=%+v create calls=%d", status, roundRepo.createCallCount())
	}
	if len(status.Accounts) != 2 || status.Accounts[0].Available {
		t.Fatalf("account health = %+v", status.Accounts)
	}
}

func TestBaiduNetdiskUploadControllerPausesOnlyWhenAllAccountsAreUnavailable(t *testing.T) {
	for _, testCase := range []struct {
		name  string
		err   error
		state BaiduNetdiskUploadControllerState
	}{
		{name: "account failures", err: ErrBaiduNetdiskHealthAccountUnavailable, state: BaiduUploadControllerAllAccountsUnavailable},
		{name: "baidu outage", err: ErrBaiduNetdiskHealthServiceUnavailable, state: BaiduUploadControllerBaiduUnavailable},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			settingsRepo := newControllerSettingRepository()
			settingsRepo.values[SettingKeyBaiduNetdiskAutoUploadEnabled] = "true"
			runtime := NewBaiduNetdiskRuntimeSettingsService(settingsRepo)
			roundRepo := newControllerRoundRepository()
			rounds := NewRequestAuditUploadRoundService(roundRepo, newEmptyRoundAllocator(roundRepo))
			accounts := &controllerAccountRepository{accounts: []BaiduNetdiskAccount{
				{ID: 1, Enabled: true, Status: BaiduNetdiskStatusAuthorized},
				{ID: 2, Enabled: true, Status: BaiduNetdiskStatusAuthorized},
			}}
			health := &controllerHealthChecker{errors: map[int64]error{1: testCase.err, 2: testCase.err}}
			controller := NewBaiduNetdiskUploadController(runtime, rounds, accounts, nil, health)

			status, err := controller.CheckNow(context.Background())
			if err != nil {
				t.Fatalf("CheckNow() error = %v", err)
			}
			if status.State != testCase.state || roundRepo.createCallCount() != 0 {
				t.Fatalf("status=%+v create calls=%d", status, roundRepo.createCallCount())
			}
		})
	}
}

func TestBaiduNetdiskUploadControllerRecoversWhenAnyAccountBecomesHealthy(t *testing.T) {
	settingsRepo := newControllerSettingRepository()
	settingsRepo.values[SettingKeyBaiduNetdiskAutoUploadEnabled] = "true"
	runtime := NewBaiduNetdiskRuntimeSettingsService(settingsRepo)
	roundRepo := newControllerRoundRepository()
	rounds := NewRequestAuditUploadRoundService(roundRepo, newEmptyRoundAllocator(roundRepo))
	accounts := &controllerAccountRepository{accounts: []BaiduNetdiskAccount{
		{ID: 1, Enabled: true, Status: BaiduNetdiskStatusAuthorized},
		{ID: 2, Enabled: true, Status: BaiduNetdiskStatusAuthorized},
	}}
	health := &controllerHealthChecker{errors: map[int64]error{1: ErrBaiduNetdiskHealthAccountUnavailable, 2: ErrBaiduNetdiskHealthAccountUnavailable}}
	controller := NewBaiduNetdiskUploadController(runtime, rounds, accounts, nil, health)

	status, err := controller.CheckNow(context.Background())
	if err != nil || status.State != BaiduUploadControllerAllAccountsUnavailable {
		t.Fatalf("unavailable CheckNow() status=%+v error=%v", status, err)
	}
	health.errors = map[int64]error{1: ErrBaiduNetdiskHealthAccountUnavailable}
	status, err = controller.CheckNow(context.Background())
	if err != nil {
		t.Fatalf("recovery CheckNow() error = %v", err)
	}
	if status.State != BaiduUploadControllerRunning || roundRepo.createCallCount() != 1 {
		t.Fatalf("recovery status=%+v create calls=%d", status, roundRepo.createCallCount())
	}
}

func TestBaiduNetdiskUploadControllerRetriesFailedAutomaticRound(t *testing.T) {
	settingsRepo := newControllerSettingRepository()
	settingsRepo.values[SettingKeyBaiduNetdiskAutoUploadEnabled] = "true"
	runtime := NewBaiduNetdiskRuntimeSettingsService(settingsRepo)
	roundRepo := newControllerRoundRepository()
	roundRepo.hasRound = true
	roundRepo.round = BaiduNetdiskUploadRound{ID: 9, Trigger: BaiduUploadRoundAutomatic, Status: BaiduUploadRoundFailed, ErrorMessage: "disk full"}
	rounds := NewRequestAuditUploadRoundService(roundRepo, newEmptyRoundAllocator(roundRepo))
	accounts := &controllerAccountRepository{accounts: []BaiduNetdiskAccount{{ID: 1, Enabled: true, Status: BaiduNetdiskStatusAuthorized}}}
	controller := NewBaiduNetdiskUploadController(runtime, rounds, accounts, nil, &controllerHealthChecker{})

	status, err := controller.CheckNow(context.Background())
	if err != nil {
		t.Fatalf("CheckNow() error = %v", err)
	}
	if status.State != BaiduUploadControllerRunning || status.ActiveRoundID != 9 || roundRepo.createCallCount() != 0 {
		t.Fatalf("retry status=%+v create calls=%d", status, roundRepo.createCallCount())
	}
}

func TestBaiduNetdiskUploadControllerManualRoundDoesNotChangeAutoSwitch(t *testing.T) {
	settingsRepo := newControllerSettingRepository()
	runtime := NewBaiduNetdiskRuntimeSettingsService(settingsRepo)
	roundRepo := newControllerRoundRepository()
	rounds := NewRequestAuditUploadRoundService(roundRepo, newEmptyRoundAllocator(roundRepo))
	accounts := &controllerAccountRepository{accounts: []BaiduNetdiskAccount{{ID: 1, Enabled: true, Status: BaiduNetdiskStatusAuthorized}}}
	controller := NewBaiduNetdiskUploadController(runtime, rounds, accounts, nil, &controllerHealthChecker{})

	round, created, err := controller.StartManualRound(context.Background(), 77)
	if err != nil {
		t.Fatalf("StartManualRound() error = %v", err)
	}
	if !created || round.Trigger != BaiduUploadRoundManual || round.AdminUserID == nil || *round.AdminUserID != 77 {
		t.Fatalf("manual round = %+v created=%v", round, created)
	}
	settings, err := runtime.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot() error = %v", err)
	}
	if settings.AutoUploadEnabled {
		t.Fatal("manual round changed auto upload switch")
	}

	restored := NewBaiduNetdiskUploadController(runtime, rounds, accounts, nil, &controllerHealthChecker{})
	status, err := restored.Status(context.Background())
	if err != nil {
		t.Fatalf("restored Status() error = %v", err)
	}
	if status.ActiveRoundID != round.ID {
		t.Fatalf("restored status = %+v, want active round %d", status, round.ID)
	}
}

type controllerSettingRepository struct {
	mu     sync.Mutex
	values map[string]string
}

func newControllerSettingRepository() *controllerSettingRepository {
	return &controllerSettingRepository{values: make(map[string]string)}
}

func (r *controllerSettingRepository) Get(context.Context, string) (*Setting, error) {
	return nil, ErrSettingNotFound
}
func (r *controllerSettingRepository) GetValue(_ context.Context, key string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	value, ok := r.values[key]
	if !ok {
		return "", ErrSettingNotFound
	}
	return value, nil
}
func (r *controllerSettingRepository) Set(_ context.Context, key, value string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.values[key] = value
	return nil
}
func (r *controllerSettingRepository) GetMultiple(_ context.Context, keys []string) (map[string]string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make(map[string]string)
	for _, key := range keys {
		if value, ok := r.values[key]; ok {
			result[key] = value
		}
	}
	return result, nil
}
func (r *controllerSettingRepository) SetMultiple(_ context.Context, values map[string]string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, value := range values {
		r.values[key] = value
	}
	return nil
}
func (r *controllerSettingRepository) GetAll(context.Context) (map[string]string, error) {
	return nil, errors.New("unused")
}
func (r *controllerSettingRepository) Delete(context.Context, string) error { return nil }

type controllerAccountRepository struct {
	BaiduNetdiskAccountRepository
	accounts []BaiduNetdiskAccount
}

func (r *controllerAccountRepository) List(context.Context) ([]BaiduNetdiskAccount, error) {
	return append([]BaiduNetdiskAccount(nil), r.accounts...), nil
}

type controllerHealthChecker struct {
	errors map[int64]error
}

func (c *controllerHealthChecker) Check(_ context.Context, account BaiduNetdiskAccount) error {
	return c.errors[account.ID]
}

type controllerRoundRepository struct {
	allocatorNoopUploadRepository
	mu          sync.Mutex
	round       BaiduNetdiskUploadRound
	hasRound    bool
	nextID      int64
	createCalls int
}

func newControllerRoundRepository() *controllerRoundRepository {
	return &controllerRoundRepository{nextID: 1}
}

func (r *controllerRoundRepository) CreateOrGetActiveRound(_ context.Context, trigger BaiduNetdiskUploadRoundTrigger, adminUserID *int64) (BaiduNetdiskUploadRound, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.createCalls++
	if r.hasRound && (r.round.Status == BaiduUploadRoundPending || r.round.Status == BaiduUploadRoundScanning || r.round.Status == BaiduUploadRoundRunning || r.round.Status == BaiduUploadRoundPaused) {
		return r.round, false, nil
	}
	now := time.Now()
	r.round = BaiduNetdiskUploadRound{ID: r.nextID, Trigger: trigger, AdminUserID: adminUserID, Status: BaiduUploadRoundPending, CreatedAt: now, UpdatedAt: now}
	r.nextID++
	r.hasRound = true
	return r.round, true, nil
}

func (r *controllerRoundRepository) GetUploadRound(context.Context, int64) (BaiduNetdiskUploadRound, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.round, nil
}

func (r *controllerRoundRepository) GetActiveUploadRound(context.Context) (BaiduNetdiskUploadRound, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	active := r.hasRound && (r.round.Status == BaiduUploadRoundPending || r.round.Status == BaiduUploadRoundScanning || r.round.Status == BaiduUploadRoundRunning || r.round.Status == BaiduUploadRoundPaused)
	return r.round, active, nil
}

func (r *controllerRoundRepository) GetLatestFailedAutomaticUploadRound(context.Context) (BaiduNetdiskUploadRound, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	failed := r.hasRound && r.round.Trigger == BaiduUploadRoundAutomatic && r.round.Status == BaiduUploadRoundFailed
	return r.round, failed, nil
}

func (r *controllerRoundRepository) UpdateUploadRound(_ context.Context, _ int64, update BaiduNetdiskUploadRoundUpdate) (BaiduNetdiskUploadRound, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.round.Status = update.Status
	r.round.NextAuditFileID = update.NextAuditFileID
	r.round.ErrorMessage = update.ErrorMessage
	r.round.StartedAt = update.StartedAt
	r.round.FinishedAt = update.FinishedAt
	return r.round, nil
}

func (r *controllerRoundRepository) RefreshUploadRoundProgress(context.Context, int64) (BaiduNetdiskUploadRound, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.round, nil
}

func (r *controllerRoundRepository) AllocateAndAdvanceRound(context.Context, int64, int64, int64, requestaudit.FileIndex, BaiduNetdiskUploadRoute) (BaiduNetdiskUploadItem, error) {
	return BaiduNetdiskUploadItem{}, nil
}

func (r *controllerRoundRepository) createCallCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.createCalls
}

func newEmptyRoundAllocator(repo *controllerRoundRepository) *RequestAuditUploadAllocator {
	return NewRequestAuditUploadAllocator(&allocatorAuditRepository{}, &fakePackagerModelGroupRepository{}, &fakePackagerAccountRepository{}, repo)
}
