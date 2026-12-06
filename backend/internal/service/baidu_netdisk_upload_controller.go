package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/util/logredact"
)

var (
	ErrBaiduNetdiskHealthAccountUnavailable = errors.New("baidu netdisk account is unavailable")
	ErrBaiduNetdiskHealthServiceUnavailable = errors.New("baidu netdisk service is unavailable")
)

type BaiduNetdiskUploadControllerState string

const (
	BaiduUploadControllerDisabled               BaiduNetdiskUploadControllerState = "administrator_disabled"
	BaiduUploadControllerRunning                BaiduNetdiskUploadControllerState = "running"
	BaiduUploadControllerNoEnabledAccounts      BaiduNetdiskUploadControllerState = "no_enabled_accounts"
	BaiduUploadControllerAllAccountsUnavailable BaiduNetdiskUploadControllerState = "all_accounts_unavailable"
	BaiduUploadControllerBaiduUnavailable       BaiduNetdiskUploadControllerState = "baidu_unavailable"
	BaiduUploadControllerError                  BaiduNetdiskUploadControllerState = "error"
)

type BaiduNetdiskUploadAccountHealth struct {
	AccountID int64  `json:"account_id"`
	Name      string `json:"name"`
	Available bool   `json:"available"`
	Reason    string `json:"reason,omitempty"`
}

type BaiduNetdiskUploadControllerStatus struct {
	State         BaiduNetdiskUploadControllerState `json:"state"`
	PauseReason   string                            `json:"pause_reason,omitempty"`
	Accounts      []BaiduNetdiskUploadAccountHealth `json:"accounts,omitempty"`
	ActiveRoundID int64                             `json:"active_round_id,omitempty"`
	LastCheckedAt *time.Time                        `json:"last_checked_at,omitempty"`
	LastSuccessAt *time.Time                        `json:"last_success_at,omitempty"`
}

type BaiduNetdiskAccountHealthChecker interface {
	Check(ctx context.Context, account BaiduNetdiskAccount) error
}

type BaiduNetdiskUploadController struct {
	settings *BaiduNetdiskRuntimeSettingsService
	rounds   *RequestAuditUploadRoundService
	accounts BaiduNetdiskAccountRepository
	worker   *RequestAuditUploadWorker
	health   BaiduNetdiskAccountHealthChecker
	interval time.Duration
	now      func() time.Time

	checkMu  sync.Mutex
	driveMu  sync.Mutex
	driving  map[int64]struct{}
	driveWG  sync.WaitGroup
	stopping bool
	runCtx   context.Context
	wake     chan struct{}
	cancel   context.CancelFunc
	done     chan struct{}
	start    sync.Once
	stop     sync.Once
}

func NewBaiduNetdiskUploadController(settings *BaiduNetdiskRuntimeSettingsService, rounds *RequestAuditUploadRoundService, accounts BaiduNetdiskAccountRepository, worker *RequestAuditUploadWorker, health BaiduNetdiskAccountHealthChecker) *BaiduNetdiskUploadController {
	return &BaiduNetdiskUploadController{
		settings: settings, rounds: rounds, accounts: accounts, worker: worker, health: health,
		interval: 30 * time.Minute, now: time.Now, driving: make(map[int64]struct{}),
		wake: make(chan struct{}, 1), done: make(chan struct{}),
	}
}

func (c *BaiduNetdiskUploadController) Start() {
	if c == nil {
		return
	}
	c.start.Do(func() {
		ctx, cancel := context.WithCancel(context.Background())
		c.cancel = cancel
		c.runCtx = ctx
		if c.worker != nil {
			c.worker.Start()
		}
		if c.settings != nil {
			c.settings.SetObserver(func(BaiduNetdiskRuntimeSettings) { c.requestCheck() })
		}
		go func() {
			defer close(c.done)
			ticker := time.NewTicker(c.interval)
			defer ticker.Stop()
			for {
				if _, err := c.CheckNow(ctx); err != nil && !errors.Is(err, context.Canceled) {
					slog.Warn("baidu netdisk upload controller check failed", "error", err)
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				case <-c.wake:
				}
			}
		}()
	})
}

func (c *BaiduNetdiskUploadController) Stop(ctx context.Context) error {
	if c == nil {
		return nil
	}
	c.stop.Do(func() {
		c.driveMu.Lock()
		c.stopping = true
		c.driveMu.Unlock()
		if c.cancel != nil {
			c.cancel()
		} else {
			select {
			case <-c.done:
			default:
				close(c.done)
			}
		}
	})
	select {
	case <-c.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	drivesDone := make(chan struct{})
	go func() {
		c.driveWG.Wait()
		close(drivesDone)
	}()
	select {
	case <-drivesDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *BaiduNetdiskUploadController) CheckNow(ctx context.Context) (BaiduNetdiskUploadControllerStatus, error) {
	if c == nil || c.settings == nil || c.rounds == nil || c.accounts == nil {
		return BaiduNetdiskUploadControllerStatus{}, errors.New("baidu netdisk upload controller is unavailable")
	}
	c.checkMu.Lock()
	defer c.checkMu.Unlock()

	runtime, err := c.settings.Snapshot(ctx)
	if err != nil {
		return c.saveErrorStatus(ctx, err)
	}
	active, hasActive, err := c.rounds.Active(ctx)
	if err != nil {
		return c.saveErrorStatus(ctx, err)
	}
	if hasActive {
		active, err = c.rounds.Refresh(ctx, active.ID)
		if err != nil {
			return c.saveErrorStatus(ctx, err)
		}
		hasActive = isActiveUploadRoundStatus(active.Status)
	}
	now := c.currentTime().UTC()
	previous, _ := c.settings.LoadUploadControllerStatus(ctx)
	status := BaiduNetdiskUploadControllerStatus{State: BaiduUploadControllerDisabled, LastCheckedAt: &now, LastSuccessAt: previous.LastSuccessAt}
	if hasActive {
		status.ActiveRoundID = active.ID
	}
	if !runtime.AutoUploadEnabled {
		if hasActive && active.Trigger == BaiduUploadRoundManual {
			status.State = BaiduUploadControllerRunning
			status.PauseReason = "automatic upload is disabled; the manual round is running"
			status.LastSuccessAt = &now
			if active.Status == BaiduUploadRoundPending || active.Status == BaiduUploadRoundScanning {
				c.driveRoundAsync(active.ID)
			}
			return status, c.settings.SaveUploadControllerStatus(ctx, status)
		}
		status.PauseReason = "automatic upload is disabled by the administrator"
		return status, c.settings.SaveUploadControllerStatus(ctx, status)
	}

	health, healthyCount, serviceUnavailableCount, err := c.checkAccounts(ctx)
	status.Accounts = health
	if err != nil {
		status.State = BaiduUploadControllerError
		status.PauseReason = controllerErrorText(err)
		return status, errors.Join(err, c.settings.SaveUploadControllerStatus(ctx, status))
	}
	if len(health) == 0 {
		status.State = BaiduUploadControllerNoEnabledAccounts
		status.PauseReason = "no enabled baidu netdisk accounts"
		return status, c.settings.SaveUploadControllerStatus(ctx, status)
	}
	if healthyCount == 0 {
		status.State = BaiduUploadControllerAllAccountsUnavailable
		status.PauseReason = "all enabled baidu netdisk accounts are unavailable"
		if serviceUnavailableCount == len(health) {
			status.State = BaiduUploadControllerBaiduUnavailable
			status.PauseReason = "baidu netdisk is unavailable"
		}
		if hasActive && active.Trigger == BaiduUploadRoundAutomatic && active.Status != BaiduUploadRoundPaused {
			active, err = c.rounds.SetStatus(ctx, active.ID, BaiduUploadRoundPaused, status.PauseReason)
			if err != nil {
				return c.saveErrorStatus(ctx, err)
			}
			status.ActiveRoundID = active.ID
		}
		return status, c.settings.SaveUploadControllerStatus(ctx, status)
	}

	status.State = BaiduUploadControllerRunning
	status.PauseReason = ""
	status.LastSuccessAt = &now
	if !hasActive {
		failed, recoverable, failedErr := c.rounds.LatestFailedAutomatic(ctx)
		if failedErr != nil {
			return c.saveErrorStatus(ctx, failedErr)
		}
		if recoverable {
			active, err = c.rounds.SetStatus(ctx, failed.ID, BaiduUploadRoundScanning, "")
			if err != nil {
				return c.saveErrorStatus(ctx, err)
			}
			hasActive = true
		}
	}
	if hasActive && active.Trigger == BaiduUploadRoundAutomatic && (active.Status == BaiduUploadRoundPaused || active.Status == BaiduUploadRoundFailed) {
		active, err = c.rounds.SetStatus(ctx, active.ID, BaiduUploadRoundScanning, "")
		if err != nil {
			return c.saveErrorStatus(ctx, err)
		}
	}
	if !hasActive || !isActiveUploadRoundStatus(active.Status) {
		active, _, err = c.rounds.Create(ctx, BaiduUploadRoundAutomatic, nil)
		if err != nil {
			return c.saveErrorStatus(ctx, err)
		}
	}
	status.ActiveRoundID = active.ID
	if err := c.settings.SaveUploadControllerStatus(ctx, status); err != nil {
		return status, err
	}
	c.driveRoundAsync(active.ID)
	return status, nil
}

func (c *BaiduNetdiskUploadController) StartManualRound(ctx context.Context, adminUserID int64) (BaiduNetdiskUploadRound, bool, error) {
	if c == nil || c.settings == nil || c.rounds == nil || c.accounts == nil {
		return BaiduNetdiskUploadRound{}, false, errors.New("baidu netdisk upload controller is unavailable")
	}
	if adminUserID <= 0 {
		return BaiduNetdiskUploadRound{}, false, errors.New("administrator is required")
	}
	c.checkMu.Lock()
	defer c.checkMu.Unlock()
	health, healthyCount, serviceUnavailableCount, err := c.checkAccounts(ctx)
	if err != nil {
		return BaiduNetdiskUploadRound{}, false, err
	}
	now := c.currentTime().UTC()
	status := BaiduNetdiskUploadControllerStatus{Accounts: health, LastCheckedAt: &now}
	if len(health) == 0 || healthyCount == 0 {
		status.State = BaiduUploadControllerAllAccountsUnavailable
		status.PauseReason = "all enabled baidu netdisk accounts are unavailable"
		if len(health) == 0 {
			status.State = BaiduUploadControllerNoEnabledAccounts
			status.PauseReason = "no enabled baidu netdisk accounts"
		} else if serviceUnavailableCount == len(health) {
			status.State = BaiduUploadControllerBaiduUnavailable
			status.PauseReason = "baidu netdisk is unavailable"
		}
		_ = c.settings.SaveUploadControllerStatus(ctx, status)
		return BaiduNetdiskUploadRound{}, false, errors.New(status.PauseReason)
	}
	round, created, err := c.rounds.Create(ctx, BaiduUploadRoundManual, &adminUserID)
	if err != nil {
		return BaiduNetdiskUploadRound{}, false, err
	}
	status.State = BaiduUploadControllerRunning
	status.ActiveRoundID = round.ID
	status.LastSuccessAt = &now
	if err := c.settings.SaveUploadControllerStatus(ctx, status); err != nil {
		return BaiduNetdiskUploadRound{}, false, err
	}
	c.driveRoundAsync(round.ID)
	return round, created, nil
}

func (c *BaiduNetdiskUploadController) Status(ctx context.Context) (BaiduNetdiskUploadControllerStatus, error) {
	if c == nil || c.settings == nil {
		return BaiduNetdiskUploadControllerStatus{}, errors.New("baidu netdisk upload controller is unavailable")
	}
	status, err := c.settings.LoadUploadControllerStatus(ctx)
	if err != nil {
		return BaiduNetdiskUploadControllerStatus{}, err
	}
	if c.rounds != nil {
		if round, active, activeErr := c.rounds.Active(ctx); activeErr == nil && active {
			status.ActiveRoundID = round.ID
		}
	}
	return status, nil
}

func (c *BaiduNetdiskUploadController) checkAccounts(ctx context.Context) ([]BaiduNetdiskUploadAccountHealth, int, int, error) {
	accounts, err := c.accounts.List(ctx)
	if err != nil {
		return nil, 0, 0, err
	}
	result := make([]BaiduNetdiskUploadAccountHealth, 0, len(accounts))
	healthyCount := 0
	serviceUnavailableCount := 0
	for _, account := range accounts {
		if !account.Enabled {
			continue
		}
		item := BaiduNetdiskUploadAccountHealth{AccountID: account.ID, Name: account.Name}
		var checkErr error
		if account.Status == BaiduNetdiskStatusUnauthorized || account.Status == BaiduNetdiskStatusReauth {
			checkErr = fmt.Errorf("%w: account requires authorization", ErrBaiduNetdiskHealthAccountUnavailable)
		} else if c.health != nil {
			checkErr = c.health.Check(ctx, account)
		} else if account.Status != BaiduNetdiskStatusAuthorized {
			checkErr = ErrBaiduNetdiskHealthAccountUnavailable
		}
		if checkErr == nil {
			item.Available = true
			healthyCount++
		} else {
			item.Reason = controllerErrorText(checkErr)
			switch {
			case errors.Is(checkErr, ErrBaiduNetdiskHealthServiceUnavailable):
				serviceUnavailableCount++
			case errors.Is(checkErr, ErrBaiduNetdiskHealthAccountUnavailable):
			default:
				result = append(result, item)
				return result, healthyCount, serviceUnavailableCount, checkErr
			}
		}
		result = append(result, item)
	}
	return result, healthyCount, serviceUnavailableCount, nil
}

func (c *BaiduNetdiskUploadController) driveRoundAsync(roundID int64) {
	if c == nil || c.rounds == nil || roundID <= 0 {
		return
	}
	c.driveMu.Lock()
	if c.stopping {
		c.driveMu.Unlock()
		return
	}
	if _, exists := c.driving[roundID]; exists {
		c.driveMu.Unlock()
		return
	}
	c.driving[roundID] = struct{}{}
	c.driveWG.Add(1)
	runCtx := c.runCtx
	if runCtx == nil {
		runCtx = context.Background()
	}
	c.driveMu.Unlock()
	go func() {
		defer func() {
			c.driveWG.Done()
			c.driveMu.Lock()
			delete(c.driving, roundID)
			c.driveMu.Unlock()
		}()
		for {
			if err := runCtx.Err(); err != nil {
				return
			}
			before, getErr := c.rounds.Get(runCtx, roundID)
			if getErr != nil {
				return
			}
			if before.Trigger == BaiduUploadRoundAutomatic {
				runtime, settingsErr := c.settings.Snapshot(runCtx)
				if settingsErr != nil {
					return
				}
				if !runtime.AutoUploadEnabled {
					_, _ = c.rounds.SetStatus(context.WithoutCancel(runCtx), roundID, BaiduUploadRoundPaused, "automatic upload is disabled by the administrator")
					return
				}
			}
			round, processed, err := c.rounds.RunOnce(runCtx, roundID, 200)
			if err != nil {
				if !errors.Is(err, ErrRequestAuditUploadAllocationCursorConflict) {
					slog.Warn("baidu netdisk upload round scan failed", "round_id", roundID, "error", err)
					return
				}
				continue
			}
			if round.Status != BaiduUploadRoundPending && round.Status != BaiduUploadRoundScanning {
				return
			}
			if processed == 0 {
				return
			}
		}
	}()
}

func (c *BaiduNetdiskUploadController) requestCheck() {
	if c == nil {
		return
	}
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *BaiduNetdiskUploadController) saveErrorStatus(ctx context.Context, err error) (BaiduNetdiskUploadControllerStatus, error) {
	now := c.currentTime().UTC()
	status := BaiduNetdiskUploadControllerStatus{State: BaiduUploadControllerError, PauseReason: controllerErrorText(err), LastCheckedAt: &now}
	if c != nil && c.settings != nil {
		return status, errors.Join(err, c.settings.SaveUploadControllerStatus(ctx, status))
	}
	return status, err
}

func (c *BaiduNetdiskUploadController) currentTime() time.Time {
	if c != nil && c.now != nil {
		return c.now()
	}
	return time.Now()
}

func isActiveUploadRoundStatus(status BaiduNetdiskUploadRoundStatus) bool {
	return status == BaiduUploadRoundPending || status == BaiduUploadRoundScanning || status == BaiduUploadRoundRunning || status == BaiduUploadRoundPaused
}

func controllerErrorText(err error) string {
	if err == nil {
		return ""
	}
	value := logredact.RedactText(strings.ToValidUTF8(strings.TrimSpace(err.Error()), ""), "token", "secret", "credential", "api_key", "apikey", "authorization")
	if len(value) > 1000 {
		value = value[:1000]
	}
	return value
}

type baiduNetdiskAccountHealthChecker struct {
	accounts BaiduNetdiskAccountRepository
	service  *BaiduNetdiskService
	now      func() time.Time
}

func NewBaiduNetdiskAccountHealthChecker(accounts BaiduNetdiskAccountRepository, service *BaiduNetdiskService) BaiduNetdiskAccountHealthChecker {
	return &baiduNetdiskAccountHealthChecker{accounts: accounts, service: service, now: time.Now}
}

func (c *baiduNetdiskAccountHealthChecker) Check(ctx context.Context, account BaiduNetdiskAccount) error {
	if c == nil || c.accounts == nil || c.service == nil {
		return errors.New("baidu netdisk account health checker is unavailable")
	}
	if !account.Enabled || account.ID <= 0 || account.Status == BaiduNetdiskStatusUnauthorized || account.Status == BaiduNetdiskStatusReauth {
		return ErrBaiduNetdiskHealthAccountUnavailable
	}
	wasHealthPaused := account.Status == BaiduNetdiskStatusError
	if wasHealthPaused {
		if err := c.accounts.SetStatus(ctx, account.ID, BaiduNetdiskStatusAuthorized, ""); err != nil {
			return err
		}
	}
	leases, ok := c.accounts.(BaiduNetdiskAccountLeaseRepository)
	if !ok {
		return errors.New("baidu netdisk account health lease is unavailable")
	}
	now := c.now()
	owner := fmt.Sprintf("health-%d-%d", account.ID, now.UnixNano())
	claimed, err := leases.ClaimAccountLease(ctx, account.ID, owner, now.Add(2*time.Minute))
	if err != nil {
		return err
	}
	if !claimed {
		return nil
	}
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = leases.ReleaseAccountLease(releaseCtx, account.ID, owner)
	}()
	profile, err := c.service.RefreshProfileForOwner(ctx, account.ID, owner)
	if err != nil {
		classified := classifyBaiduHealthError(err)
		if errors.Is(classified, ErrBaiduNetdiskHealthAccountUnavailable) {
			_ = c.accounts.SetStatus(context.WithoutCancel(ctx), account.ID, BaiduNetdiskStatusError, controllerErrorText(err))
		} else if wasHealthPaused {
			_ = c.accounts.SetStatus(context.WithoutCancel(ctx), account.ID, BaiduNetdiskStatusError, controllerErrorText(err))
		}
		return classified
	}
	if profile.QuotaTotal > 0 && profile.QuotaTotal-profile.QuotaUsed < 16<<20 {
		err := fmt.Errorf("%w: baidu netdisk quota is insufficient", ErrBaiduNetdiskHealthAccountUnavailable)
		_ = c.accounts.SetStatus(context.WithoutCancel(ctx), account.ID, BaiduNetdiskStatusError, controllerErrorText(err))
		return err
	}
	return c.accounts.SetStatus(ctx, account.ID, BaiduNetdiskStatusAuthorized, "")
}

func classifyBaiduHealthError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrBaiduNetdiskAccountUnavailable) || isBaiduUnauthorizedError(err) || isBaiduAccountPauseError(err) || isBaiduReauthorizationError(err) {
		return fmt.Errorf("%w: %v", ErrBaiduNetdiskHealthAccountUnavailable, err)
	}
	message := strings.ToLower(err.Error())
	for _, marker := range []string{"timeout", "deadline exceeded", "connection refused", "connection reset", "no such host", "temporary failure", "unexpected eof", "status 500", "status 502", "status 503", "status 504"} {
		if strings.Contains(message, marker) {
			return fmt.Errorf("%w: %v", ErrBaiduNetdiskHealthServiceUnavailable, err)
		}
	}
	return err
}
