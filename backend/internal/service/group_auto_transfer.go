package service

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	apptimezone "github.com/Wei-Shaw/sub2api/internal/pkg/timezone"
)

// GroupAutoTransferRole describes how a group participates in inventory transfer.
type GroupAutoTransferRole string

const (
	GroupAutoTransferRoleNone    GroupAutoTransferRole = "none"
	GroupAutoTransferRoleUse     GroupAutoTransferRole = "use"
	GroupAutoTransferRoleStandby GroupAutoTransferRole = "standby"
)

const GroupAutoTransferReasonNoSchedulableAccounts = "no_schedulable_accounts"

const DefaultGroupAutoTransferTieWindowSeconds = 24 * 60 * 60

// GroupAutoTransferEndCondition is a stable machine-readable batch ending rule.
type GroupAutoTransferEndCondition string

const (
	GroupAutoTransferEndConditionAllRateLimited       GroupAutoTransferEndCondition = "all_rate_limited"
	GroupAutoTransferEndConditionAllOverloaded        GroupAutoTransferEndCondition = "all_overloaded"
	GroupAutoTransferEndConditionAllTempCooling       GroupAutoTransferEndCondition = "all_temp_cooling"
	GroupAutoTransferEndConditionAllDisabledOrExpired GroupAutoTransferEndCondition = "all_disabled_or_expired"
	GroupAutoTransferEndConditionAllUnschedulable     GroupAutoTransferEndCondition = "all_unschedulable"
)

const (
	GroupAutoTransferBatchLifecycleActive     = "active"
	GroupAutoTransferBatchLifecycleEnded      = "ended"
	GroupAutoTransferBatchLifecycleSuperseded = "superseded"
	GroupAutoTransferEndReasonReplacement     = "replacement_without_condition"
)

var (
	ErrGroupAutoTransferStandbyAlreadyBound = infraerrors.Conflict(
		"GROUP_AUTO_TRANSFER_STANDBY_ALREADY_BOUND",
		"standby group is already bound to another use group",
	)
	ErrGroupAutoTransferGroupConflict = infraerrors.BadRequest(
		"GROUP_AUTO_TRANSFER_GROUP_CONFLICT",
		"use group and standby group must be different",
	)
	ErrGroupAutoTransferPlatformConflict = infraerrors.BadRequest(
		"GROUP_AUTO_TRANSFER_PLATFORM_CONFLICT",
		"use group and standby groups must use the same platform",
	)
	ErrGroupAutoTransferCompositeNotAllowed = infraerrors.BadRequest(
		"GROUP_AUTO_TRANSFER_COMPOSITE_NOT_ALLOWED",
		"composite groups cannot participate in automatic transfer",
	)
	ErrGroupAutoTransferRoleConflict = infraerrors.Conflict(
		"GROUP_AUTO_TRANSFER_ROLE_CONFLICT",
		"group cannot be both a use group and a standby group",
	)
	ErrGroupAutoTransferAccountMultiGroup = infraerrors.Conflict(
		"GROUP_AUTO_TRANSFER_ACCOUNT_MULTI_GROUP",
		"managed accounts must belong to exactly one current group",
	)
	ErrGroupAutoTransferSourceConflict = infraerrors.Conflict(
		"GROUP_AUTO_TRANSFER_SOURCE_CONFLICT",
		"managed account source group conflicts with the configured group",
	)
	ErrGroupAutoTransferGroupNotFound = infraerrors.NotFound(
		"GROUP_AUTO_TRANSFER_GROUP_NOT_FOUND",
		"automatic transfer group not found",
	)
	ErrGroupAutoTransferGroupReferenced = infraerrors.New(
		http.StatusConflict,
		"GROUP_AUTO_TRANSFER_GROUP_REFERENCED",
		"group is referenced by automatic transfer inventory",
	)
	ErrGroupAutoTransferStandbyRequired = infraerrors.BadRequest(
		"GROUP_AUTO_TRANSFER_STANDBY_REQUIRED",
		"at least one standby group is required when automatic transfer is enabled",
	)
	ErrGroupAutoTransferArchiveRequired = infraerrors.BadRequest(
		"GROUP_AUTO_TRANSFER_ARCHIVE_REQUIRED",
		"an archive group is required when automatic transfer is enabled",
	)
	ErrGroupAutoTransferArchiveConflict = infraerrors.BadRequest(
		"GROUP_AUTO_TRANSFER_ARCHIVE_CONFLICT",
		"archive group must be different from use and standby groups",
	)
	ErrGroupAutoTransferGroupIDInvalid = infraerrors.BadRequest(
		"GROUP_AUTO_TRANSFER_GROUP_ID_INVALID",
		"group IDs must be positive integers",
	)
	ErrGroupAutoTransferEndConditionInvalid = infraerrors.BadRequest(
		"GROUP_AUTO_TRANSFER_END_CONDITION_INVALID",
		"group auto-transfer end condition is invalid",
	)
	ErrGroupAutoTransferTieWindowInvalid = infraerrors.BadRequest(
		"GROUP_AUTO_TRANSFER_TIE_WINDOW_INVALID",
		"group auto-transfer tie window must not be negative",
	)
	ErrGroupAutoTransferOperationDateInvalid = infraerrors.BadRequest(
		"GROUP_AUTO_TRANSFER_OPERATION_DATE_INVALID",
		"group auto-transfer operation date must use YYYY-MM-DD",
	)
	ErrGroupAutoTransferOperationTimezoneInvalid = infraerrors.BadRequest(
		"GROUP_AUTO_TRANSFER_OPERATION_TIMEZONE_INVALID",
		"group auto-transfer operation timezone must be a valid IANA timezone",
	)
	ErrGroupAutoTransferOperationSourceGroupInvalid = infraerrors.BadRequest(
		"GROUP_AUTO_TRANSFER_OPERATION_SOURCE_GROUP_INVALID",
		"group auto-transfer operation source group ID must be a positive integer",
	)
	ErrGroupAutoTransferBatchNotFound = infraerrors.NotFound(
		"GROUP_AUTO_TRANSFER_BATCH_NOT_FOUND",
		"group auto-transfer batch not found",
	)
)

// GroupAutoTransferService validates administrator configuration requests and
// delegates atomic persistence to the repository.
type GroupAutoTransferService struct {
	repo      GroupAutoTransferRepository
	evaluator InventorySchedulabilityEvaluator
	metrics   groupAutoTransferMetrics
}

func NewGroupAutoTransferService(repo GroupAutoTransferRepository) *GroupAutoTransferService {
	return &GroupAutoTransferService{
		repo:      repo,
		evaluator: &DefaultInventorySchedulabilityEvaluator{},
	}
}

func ProvideGroupAutoTransferService(repo GroupAutoTransferRepository, accountRepo AccountRepository, settingService *SettingService) *GroupAutoTransferService {
	return &GroupAutoTransferService{
		repo: repo,
		evaluator: &DefaultInventorySchedulabilityEvaluator{
			accountReader: accountRepo,
			settings:      settingService,
		},
	}
}

func (s *GroupAutoTransferService) GetConfig(ctx context.Context, useGroupID int64) (*GroupAutoTransferConfig, error) {
	if s == nil || s.repo == nil {
		return nil, errors.New("group auto-transfer service repository is not configured")
	}
	config, err := s.repo.GetConfig(ctx, useGroupID)
	if err != nil {
		return nil, err
	}
	return normalizeGroupAutoTransferConfigResponse(config), nil
}

func (s *GroupAutoTransferService) UpdateConfig(ctx context.Context, useGroupID int64, enabled bool, standbyGroupIDs []int64) (*GroupAutoTransferConfig, error) {
	return s.UpdateConfigWithPolicy(ctx, useGroupID, enabled, standbyGroupIDs, GroupAutoTransferPolicyInput{})
}

func (s *GroupAutoTransferService) UpdateConfigWithPolicy(ctx context.Context, useGroupID int64, enabled bool, standbyGroupIDs []int64, policyInput GroupAutoTransferPolicyInput) (*GroupAutoTransferConfig, error) {
	ids, err := normalizeAutoTransferStandbyIDs(standbyGroupIDs)
	if err != nil {
		return nil, err
	}
	if enabled && len(ids) == 0 {
		return nil, ErrGroupAutoTransferStandbyRequired
	}
	if s == nil || s.repo == nil {
		return nil, errors.New("group auto-transfer service repository is not configured")
	}
	var basePolicy *GroupAutoTransferPolicy
	current, err := s.repo.GetConfig(ctx, useGroupID)
	if err != nil {
		return nil, err
	}
	if current != nil {
		basePolicy = &GroupAutoTransferPolicy{
			EndConditions:    current.EndConditions,
			TieWindowSeconds: current.TieWindowSeconds,
			ArchiveGroupID:   current.ArchiveGroupID,
		}
	}
	policy, err := normalizeGroupAutoTransferPolicy(policyInput, basePolicy)
	if err != nil {
		return nil, err
	}
	if enabled && policy.ArchiveGroupID == nil {
		return nil, ErrGroupAutoTransferArchiveRequired
	}
	if err := s.repo.ReplaceConfig(ctx, useGroupID, enabled, ids, policy); err != nil {
		return nil, err
	}
	config, err := s.repo.GetConfig(ctx, useGroupID)
	if err != nil {
		return nil, err
	}
	return normalizeGroupAutoTransferConfigResponse(config), nil
}

func (s *GroupAutoTransferService) ListGroupRoles(ctx context.Context, groupIDs []int64) (map[int64]GroupAutoTransferGroupStatus, error) {
	if s == nil || s.repo == nil {
		return nil, errors.New("group auto-transfer service repository is not configured")
	}
	return s.repo.ListGroupRoles(ctx, groupIDs)
}

func (s *GroupAutoTransferService) ListHistory(ctx context.Context, groupID int64, page, pageSize int) ([]GroupAccountTransferBatch, int64, error) {
	if s == nil || s.repo == nil {
		return nil, 0, errors.New("group auto-transfer service repository is not configured")
	}
	return s.repo.ListHistory(ctx, groupID, page, pageSize)
}

func (s *GroupAutoTransferService) GetOperationsOverview(ctx context.Context, useGroupID int64, query GroupAutoTransferOperationsQuery) (*GroupAutoTransferOperationsOverview, error) {
	if s == nil || s.repo == nil {
		return nil, errors.New("group auto-transfer service repository is not configured")
	}
	if err := validateGroupAutoTransferOperationsQuery(query); err != nil {
		return nil, err
	}
	window, err := resolveGroupAutoTransferOperationWindow(query, time.Now())
	if err != nil {
		return nil, err
	}
	config, err := s.GetConfig(ctx, useGroupID)
	if err != nil {
		return nil, err
	}
	overview, err := s.repo.GetOperationsOverview(ctx, useGroupID, window, query.SourceGroupID)
	if err != nil {
		return nil, err
	}
	if overview == nil {
		overview = &GroupAutoTransferOperationsOverview{}
	}
	if overview.SourceStats == nil {
		overview.SourceStats = []GroupAutoTransferOperationSourceStats{}
	}
	for i := range overview.SourceStats {
		if overview.SourceStats[i].EndReasons == nil {
			overview.SourceStats[i].EndReasons = []GroupAutoTransferOperationEndReasonCount{}
		}
	}
	overview.Window = window
	overview.Config = config
	return overview, nil
}

func normalizeGroupAutoTransferConfigResponse(config *GroupAutoTransferConfig) *GroupAutoTransferConfig {
	if config == nil {
		return nil
	}
	if config.StandbyGroups == nil {
		config.StandbyGroups = []GroupAutoTransferStandby{}
	}
	if config.EndConditions == nil {
		config.EndConditions = []GroupAutoTransferEndCondition{}
	}
	return config
}

func (s *GroupAutoTransferService) ListOperationBatches(ctx context.Context, useGroupID int64, query GroupAutoTransferOperationsQuery, page, pageSize int) ([]GroupAutoTransferOperationBatchSummary, int64, error) {
	if s == nil || s.repo == nil {
		return nil, 0, errors.New("group auto-transfer service repository is not configured")
	}
	if err := validateGroupAutoTransferOperationsQuery(query); err != nil {
		return nil, 0, err
	}
	window, err := resolveGroupAutoTransferOperationWindow(query, time.Now())
	if err != nil {
		return nil, 0, err
	}
	return s.repo.ListOperationBatches(ctx, useGroupID, window, query.SourceGroupID, page, pageSize)
}

func (s *GroupAutoTransferService) GetOperationBatchDetail(ctx context.Context, useGroupID, batchID int64, query GroupAutoTransferOperationsQuery) (*GroupAutoTransferOperationBatchDetail, error) {
	if s == nil || s.repo == nil {
		return nil, errors.New("group auto-transfer service repository is not configured")
	}
	if batchID <= 0 {
		return nil, ErrGroupAutoTransferBatchNotFound
	}
	if err := validateGroupAutoTransferOperationsQuery(query); err != nil {
		return nil, err
	}
	window, err := resolveGroupAutoTransferOperationWindow(query, time.Now())
	if err != nil {
		return nil, err
	}
	return s.repo.GetOperationBatchDetail(ctx, useGroupID, batchID, window)
}

func (s *GroupAutoTransferService) AssertGroupDeletable(ctx context.Context, groupID int64) error {
	if s == nil || s.repo == nil {
		return errors.New("group auto-transfer service repository is not configured")
	}
	return s.repo.AssertGroupDeletable(ctx, groupID)
}

func (s *GroupAutoTransferService) TryTransfer(ctx context.Context, input GroupAutoTransferAttempt) (*GroupAutoTransferOutcome, error) {
	if s == nil || s.repo == nil {
		return nil, errors.New("group auto-transfer service repository is not configured")
	}
	if input.UseGroupID <= 0 {
		s.metrics.skipped.Add(1)
		return &GroupAutoTransferOutcome{TargetGroupID: input.UseGroupID, SkipReason: "invalid_group"}, nil
	}
	if ctxkey.GroupAutoTransferAttempted(ctx) {
		s.metrics.skipped.Add(1)
		return &GroupAutoTransferOutcome{TargetGroupID: input.UseGroupID, SkipReason: "already_attempted"}, nil
	}
	if input.TriggerReason == "" {
		input.TriggerReason = GroupAutoTransferReasonNoSchedulableAccounts
	}
	if input.TriggerRequestID == "" {
		input.TriggerRequestID = groupAutoTransferRequestID(ctx)
	}
	evaluator := s.evaluator
	if evaluator == nil {
		evaluator = &DefaultInventorySchedulabilityEvaluator{}
	}

	startedAt := time.Now()
	slog.InfoContext(ctx, "group_auto_transfer_started",
		"use_group_id", input.UseGroupID,
		"request_id", input.TriggerRequestID,
		"reason", input.TriggerReason,
	)
	outcome, err := s.repo.TryTransfer(ctx, input, evaluator)
	durationMilliseconds := time.Since(startedAt).Milliseconds()
	if durationMilliseconds < 0 {
		durationMilliseconds = 0
	}
	s.metrics.transactionMilliseconds.Add(uint64(durationMilliseconds))
	if err != nil {
		s.metrics.failed.Add(1)
		slog.ErrorContext(ctx, "group_auto_transfer_failed",
			"use_group_id", input.UseGroupID,
			"request_id", input.TriggerRequestID,
			"reason", input.TriggerReason,
			"error", err,
		)
		return nil, err
	}
	if outcome == nil {
		s.metrics.failed.Add(1)
		return nil, errors.New("group auto-transfer repository returned no outcome")
	}
	if !outcome.Transferred {
		s.metrics.skipped.Add(1)
		if outcome.SkipReason == "no_candidate" {
			s.metrics.noCandidate.Add(1)
			slog.InfoContext(ctx, "group_auto_transfer_no_candidate",
				"use_group_id", input.UseGroupID,
				"request_id", input.TriggerRequestID,
			)
		} else {
			slog.InfoContext(ctx, "group_auto_transfer_skipped",
				"use_group_id", input.UseGroupID,
				"request_id", input.TriggerRequestID,
				"skip_reason", outcome.SkipReason,
			)
		}
		return outcome, nil
	}
	s.metrics.succeeded.Add(1)
	s.metrics.transferredAccounts.Add(uint64(max(outcome.AccountCount, 0)))
	slog.InfoContext(ctx, "group_auto_transfer_completed",
		"use_group_id", input.UseGroupID,
		"source_group_id", outcome.SourceGroupID,
		"target_group_id", outcome.TargetGroupID,
		"batch_id", outcome.BatchID,
		"account_count", outcome.AccountCount,
		"request_id", input.TriggerRequestID,
	)
	return outcome, nil
}

func groupAutoTransferRequestID(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	requestID, _ := ctx.Value(ctxkey.RequestID).(string)
	requestID = strings.TrimSpace(requestID)
	runes := []rune(requestID)
	if len(runes) > 64 {
		requestID = string(runes[:64])
	}
	return requestID
}

type inventoryAccountBatchReader interface {
	GetByIDs(ctx context.Context, ids []int64) ([]*Account, error)
}

type inventoryQuotaSettingsProvider interface {
	GetOpenAIQuotaAutoPauseSettings(ctx context.Context) OpsOpenAIAccountQuotaAutoPauseSettings
}

type DefaultInventorySchedulabilityEvaluator struct {
	accountReader inventoryAccountBatchReader
	settings      inventoryQuotaSettingsProvider
}

func (e *DefaultInventorySchedulabilityEvaluator) SchedulableAccountIDs(ctx context.Context, accounts []Account) (map[int64]struct{}, error) {
	result := make(map[int64]struct{}, len(accounts))
	if e != nil && e.settings != nil {
		ctx = withOpenAIQuotaAutoPauseSettings(ctx, e.settings.GetOpenAIQuotaAutoPauseSettings(ctx))
	}

	parentIDs := make([]int64, 0)
	seenParents := make(map[int64]struct{})
	for i := range accounts {
		if accounts[i].ParentAccountID == nil {
			continue
		}
		parentID := *accounts[i].ParentAccountID
		if _, ok := seenParents[parentID]; ok {
			continue
		}
		seenParents[parentID] = struct{}{}
		parentIDs = append(parentIDs, parentID)
	}
	parents := make(map[int64]*Account, len(parentIDs))
	parentLookupAvailable := len(parentIDs) == 0
	if len(parentIDs) > 0 && e != nil && e.accountReader != nil {
		loaded, err := e.accountReader.GetByIDs(ctx, parentIDs)
		if err != nil {
			slog.WarnContext(ctx, "group_auto_transfer_shadow_parent_lookup_failed", "error", err)
		} else {
			parentLookupAvailable = true
			for _, parent := range loaded {
				if parent != nil {
					parents[parent.ID] = parent
				}
			}
		}
	}

	for i := range accounts {
		account := &accounts[i]
		if !account.IsSchedulable() {
			continue
		}
		if account.IsShadow() && parentLookupAvailable && !parentHealthyForShadow(account, func(parentID int64) *Account { return parents[parentID] }) {
			continue
		}
		if paused, _ := shouldAutoPauseOpenAIAccountByQuota(ctx, account); paused {
			continue
		}
		if paused, _ := shouldAutoPauseGrokAccountByQuota(account); paused {
			continue
		}
		result[account.ID] = struct{}{}
	}
	return result, nil
}

type GroupAutoTransferMetricsSnapshot struct {
	Succeeded               uint64 `json:"succeeded"`
	Failed                  uint64 `json:"failed"`
	NoCandidate             uint64 `json:"no_candidate"`
	Skipped                 uint64 `json:"skipped"`
	TransferredAccounts     uint64 `json:"transferred_accounts"`
	LockWaitMilliseconds    uint64 `json:"lock_wait_milliseconds"`
	TransactionMilliseconds uint64 `json:"transaction_milliseconds"`
}

type groupAutoTransferMetrics struct {
	succeeded               atomic.Uint64
	failed                  atomic.Uint64
	noCandidate             atomic.Uint64
	skipped                 atomic.Uint64
	transferredAccounts     atomic.Uint64
	lockWaitMilliseconds    atomic.Uint64
	transactionMilliseconds atomic.Uint64
}

func (s *GroupAutoTransferService) MetricsSnapshot() GroupAutoTransferMetricsSnapshot {
	if s == nil {
		return GroupAutoTransferMetricsSnapshot{}
	}
	return GroupAutoTransferMetricsSnapshot{
		Succeeded:               s.metrics.succeeded.Load(),
		Failed:                  s.metrics.failed.Load(),
		NoCandidate:             s.metrics.noCandidate.Load(),
		Skipped:                 s.metrics.skipped.Load(),
		TransferredAccounts:     s.metrics.transferredAccounts.Load(),
		LockWaitMilliseconds:    s.metrics.lockWaitMilliseconds.Load(),
		TransactionMilliseconds: s.metrics.transactionMilliseconds.Load(),
	}
}

func normalizeAutoTransferStandbyIDs(ids []int64) ([]int64, error) {
	seen := make(map[int64]struct{}, len(ids))
	result := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id <= 0 {
			return nil, ErrGroupAutoTransferGroupIDInvalid
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		result = append(result, id)
	}
	return result, nil
}

type GroupAutoTransferPolicyInput struct {
	EndConditions    []GroupAutoTransferEndCondition `json:"end_conditions"`
	TieWindowSeconds *int                            `json:"tie_window_seconds"`
	ArchiveGroupID   *int64                          `json:"archive_group_id"`
}

type GroupAutoTransferPolicy struct {
	EndConditions    []GroupAutoTransferEndCondition `json:"end_conditions"`
	TieWindowSeconds int                             `json:"tie_window_seconds"`
	ArchiveGroupID   *int64                          `json:"archive_group_id,omitempty"`
}

type GroupAutoTransferBatchState struct {
	AllRateLimited       bool
	AllOverloaded        bool
	AllTempCooling       bool
	AllDisabledOrExpired bool
	AllUnschedulable     bool
}

func DefaultGroupAutoTransferPolicy() GroupAutoTransferPolicy {
	return GroupAutoTransferPolicy{
		EndConditions:    make([]GroupAutoTransferEndCondition, 0),
		TieWindowSeconds: DefaultGroupAutoTransferTieWindowSeconds,
	}
}

func normalizeGroupAutoTransferPolicy(input GroupAutoTransferPolicyInput, base *GroupAutoTransferPolicy) (GroupAutoTransferPolicy, error) {
	policy := DefaultGroupAutoTransferPolicy()
	if base != nil {
		policy.TieWindowSeconds = base.TieWindowSeconds
		policy.EndConditions = append([]GroupAutoTransferEndCondition(nil), base.EndConditions...)
		if base.ArchiveGroupID != nil {
			archiveGroupID := *base.ArchiveGroupID
			policy.ArchiveGroupID = &archiveGroupID
		}
	}
	if input.TieWindowSeconds != nil {
		if *input.TieWindowSeconds < 0 {
			return GroupAutoTransferPolicy{}, ErrGroupAutoTransferTieWindowInvalid
		}
		policy.TieWindowSeconds = *input.TieWindowSeconds
	}
	if input.EndConditions != nil {
		seen := make(map[GroupAutoTransferEndCondition]struct{}, len(input.EndConditions))
		conditions := make([]GroupAutoTransferEndCondition, 0, len(input.EndConditions))
		for _, condition := range input.EndConditions {
			if !isKnownGroupAutoTransferEndCondition(condition) {
				return GroupAutoTransferPolicy{}, ErrGroupAutoTransferEndConditionInvalid
			}
			if _, ok := seen[condition]; ok {
				continue
			}
			seen[condition] = struct{}{}
			conditions = append(conditions, condition)
		}
		policy.EndConditions = conditions
	}
	if input.ArchiveGroupID != nil {
		if *input.ArchiveGroupID <= 0 {
			return GroupAutoTransferPolicy{}, ErrGroupAutoTransferGroupIDInvalid
		}
		archiveGroupID := *input.ArchiveGroupID
		policy.ArchiveGroupID = &archiveGroupID
	}
	return policy, nil
}

func isKnownGroupAutoTransferEndCondition(condition GroupAutoTransferEndCondition) bool {
	switch condition {
	case GroupAutoTransferEndConditionAllRateLimited,
		GroupAutoTransferEndConditionAllOverloaded,
		GroupAutoTransferEndConditionAllTempCooling,
		GroupAutoTransferEndConditionAllDisabledOrExpired,
		GroupAutoTransferEndConditionAllUnschedulable:
		return true
	default:
		return false
	}
}

// MatchGroupAutoTransferEndCondition applies selected conditions with OR semantics.
func MatchGroupAutoTransferEndCondition(conditions []GroupAutoTransferEndCondition, state GroupAutoTransferBatchState) (GroupAutoTransferEndCondition, bool) {
	for _, condition := range conditions {
		matched := false
		switch condition {
		case GroupAutoTransferEndConditionAllRateLimited:
			matched = state.AllRateLimited
		case GroupAutoTransferEndConditionAllOverloaded:
			matched = state.AllOverloaded
		case GroupAutoTransferEndConditionAllTempCooling:
			matched = state.AllTempCooling
		case GroupAutoTransferEndConditionAllDisabledOrExpired:
			matched = state.AllDisabledOrExpired
		case GroupAutoTransferEndConditionAllUnschedulable:
			matched = state.AllUnschedulable
		}
		if matched {
			return condition, true
		}
	}
	return "", false
}

type GroupAutoTransferStandby struct {
	GroupID                 int64  `json:"group_id"`
	GroupName               string `json:"group_name"`
	Enabled                 bool   `json:"enabled"`
	TotalAccountCount       int    `json:"total_account_count"`
	SchedulableAccountCount int    `json:"schedulable_account_count"`
	NeedsReplenishment      bool   `json:"needs_replenishment"`
	IsBound                 bool   `json:"is_bound"`
	BoundUseGroupID         *int64 `json:"bound_use_group_id,omitempty"`
}

type GroupAutoTransferConfig struct {
	UseGroupID       int64                           `json:"use_group_id"`
	ArchiveGroupID   *int64                          `json:"archive_group_id,omitempty"`
	Enabled          bool                            `json:"enabled"`
	StandbyGroups    []GroupAutoTransferStandby      `json:"standby_groups"`
	EndConditions    []GroupAutoTransferEndCondition `json:"end_conditions"`
	TieWindowSeconds int                             `json:"tie_window_seconds"`
}

type GroupAutoTransferGroupStatus struct {
	GroupID            int64                 `json:"group_id"`
	Role               GroupAutoTransferRole `json:"role"`
	UseGroupID         *int64                `json:"use_group_id,omitempty"`
	BoundUseGroupID    *int64                `json:"bound_use_group_id,omitempty"`
	StandbyCount       int                   `json:"standby_count"`
	NeedsReplenishment bool                  `json:"needs_replenishment"`
}

type GroupAutoTransferOperationsQuery struct {
	Date          string
	Timezone      string
	SourceGroupID *int64
}

type GroupAutoTransferOperationWindow struct {
	Date     string    `json:"date"`
	Timezone string    `json:"timezone"`
	StartAt  time.Time `json:"start_at"`
	EndAt    time.Time `json:"end_at"`
	Now      time.Time `json:"-"`
}

type GroupAutoTransferOperationDailyMetrics struct {
	RequestCount            int64   `json:"request_count"`
	TotalTokens             int64   `json:"total_tokens"`
	ActualCost              float64 `json:"actual_cost"`
	TransferCount           int64   `json:"transfer_count"`
	TransferredAccountCount int64   `json:"transferred_account_count"`
}

type GroupAutoTransferOperationsOverview struct {
	Window       GroupAutoTransferOperationWindow        `json:"window"`
	Config       *GroupAutoTransferConfig                `json:"config,omitempty"`
	Daily        GroupAutoTransferOperationDailyMetrics  `json:"daily"`
	CurrentBatch *GroupAutoTransferOperationBatchSummary `json:"current_batch,omitempty"`
	SourceStats  []GroupAutoTransferOperationSourceStats `json:"source_stats"`
}

type GroupAutoTransferOperationEndReasonCount struct {
	Reason string `json:"reason"`
	Count  int64  `json:"count"`
}

type GroupAutoTransferOperationSourceStats struct {
	SourceGroupID           int64                                      `json:"source_group_id"`
	SourceGroupName         string                                     `json:"source_group_name"`
	BatchCount              int64                                      `json:"batch_count"`
	TransferredAccountCount int64                                      `json:"transferred_account_count"`
	RequestCount            int64                                      `json:"request_count"`
	TotalTokens             int64                                      `json:"total_tokens"`
	ActualCost              float64                                    `json:"actual_cost"`
	AvgAccountsPerBatch     float64                                    `json:"avg_accounts_per_batch"`
	AvgLifetimeSeconds      float64                                    `json:"avg_lifetime_seconds"`
	MinLifetimeSeconds      int64                                      `json:"min_lifetime_seconds"`
	MaxLifetimeSeconds      int64                                      `json:"max_lifetime_seconds"`
	ActiveBatchCount        int64                                      `json:"active_batch_count"`
	AvgRequestsPerAccount   float64                                    `json:"avg_requests_per_account"`
	AvgTokensPerAccount     float64                                    `json:"avg_tokens_per_account"`
	AvgCostPerAccount       float64                                    `json:"avg_cost_per_account"`
	EndReasons              []GroupAutoTransferOperationEndReasonCount `json:"end_reasons"`
}

type GroupAutoTransferOperationBatchSummary struct {
	ID              int64      `json:"id"`
	SourceGroupID   int64      `json:"source_group_id"`
	SourceGroupName string     `json:"source_group_name"`
	TargetGroupID   int64      `json:"target_group_id"`
	TargetGroupName string     `json:"target_group_name"`
	StartedAt       time.Time  `json:"started_at"`
	EndedAt         *time.Time `json:"ended_at,omitempty"`
	LifecycleStatus string     `json:"lifecycle_status"`
	EndReason       *string    `json:"end_reason,omitempty"`
	AccountCount    int        `json:"account_count"`
	LifetimeSeconds int64      `json:"lifetime_seconds"`
	RequestCount    int64      `json:"request_count"`
	TotalTokens     int64      `json:"total_tokens"`
	ActualCost      float64    `json:"actual_cost"`
}

type GroupAutoTransferOperationBatchDetail struct {
	Batch    GroupAutoTransferOperationBatchSummary   `json:"batch"`
	Accounts []GroupAutoTransferOperationBatchAccount `json:"accounts"`
	Window   GroupAutoTransferOperationWindow         `json:"window"`
}

type GroupAutoTransferOperationBatchAccount struct {
	AccountID      int64   `json:"account_id"`
	AccountName    string  `json:"account_name"`
	SourceGroupID  int64   `json:"source_group_id"`
	SourcePriority int     `json:"source_priority"`
	TargetPriority int     `json:"target_priority"`
	CurrentGroupID *int64  `json:"current_group_id,omitempty"`
	CurrentStatus  string  `json:"current_status"`
	Schedulable    bool    `json:"schedulable"`
	RequestCount   int64   `json:"request_count"`
	TotalTokens    int64   `json:"total_tokens"`
	ActualCost     float64 `json:"actual_cost"`
}

type GroupAutoTransferAttempt struct {
	UseGroupID       int64
	TriggerRequestID string
	TriggerReason    string
}

type GroupAccountTransferBatch struct {
	ID               int64                      `json:"id"`
	SourceGroupID    int64                      `json:"source_group_id"`
	TargetGroupID    int64                      `json:"target_group_id"`
	TriggerRequestID *string                    `json:"trigger_request_id,omitempty"`
	TriggerReason    string                     `json:"trigger_reason"`
	AccountCount     int                        `json:"account_count"`
	CreatedAt        time.Time                  `json:"created_at"`
	Items            []GroupAccountTransferItem `json:"items,omitempty"`
}

type GroupAccountTransferItem struct {
	BatchID        int64  `json:"batch_id"`
	AccountID      int64  `json:"account_id"`
	SourcePriority int    `json:"source_priority"`
	TargetPriority int    `json:"target_priority"`
	AccountName    string `json:"account_name"`
	SourceGroupID  int64  `json:"source_group_id"`
}

type GroupAutoTransferOutcome struct {
	Transferred   bool
	BatchID       int64
	SourceGroupID int64
	TargetGroupID int64
	AccountCount  int
	SkipReason    string
}

type GroupAutoTransferRepository interface {
	GetConfig(ctx context.Context, useGroupID int64) (*GroupAutoTransferConfig, error)
	ReplaceConfig(ctx context.Context, useGroupID int64, enabled bool, standbyGroupIDs []int64, policy GroupAutoTransferPolicy) error
	ListGroupRoles(ctx context.Context, groupIDs []int64) (map[int64]GroupAutoTransferGroupStatus, error)
	ListGroupAccounts(ctx context.Context, groupID int64) ([]Account, error)
	TryTransfer(ctx context.Context, input GroupAutoTransferAttempt, evaluator InventorySchedulabilityEvaluator) (*GroupAutoTransferOutcome, error)
	ListHistory(ctx context.Context, groupID int64, page, pageSize int) ([]GroupAccountTransferBatch, int64, error)
	GetOperationsOverview(ctx context.Context, useGroupID int64, window GroupAutoTransferOperationWindow, sourceGroupID *int64) (*GroupAutoTransferOperationsOverview, error)
	ListOperationBatches(ctx context.Context, useGroupID int64, window GroupAutoTransferOperationWindow, sourceGroupID *int64, page, pageSize int) ([]GroupAutoTransferOperationBatchSummary, int64, error)
	GetOperationBatchDetail(ctx context.Context, useGroupID, batchID int64, window GroupAutoTransferOperationWindow) (*GroupAutoTransferOperationBatchDetail, error)
	AssertGroupDeletable(ctx context.Context, groupID int64) error
}

type InventorySchedulabilityEvaluator interface {
	SchedulableAccountIDs(ctx context.Context, accounts []Account) (map[int64]struct{}, error)
}

// EffectiveSourceGroupID returns the permanent account source group when known,
// otherwise the group used for consumption. It intentionally does not inspect
// current account-group membership.
func EffectiveSourceGroupID(account *Account, consumptionGroupID *int64) *int64 {
	if account != nil && account.SourceGroupID != nil {
		return account.SourceGroupID
	}
	return consumptionGroupID
}

func resolveGroupAutoTransferOperationWindow(query GroupAutoTransferOperationsQuery, now time.Time) (GroupAutoTransferOperationWindow, error) {
	timezoneName := strings.TrimSpace(query.Timezone)
	if timezoneName == "" {
		timezoneName = defaultGroupAutoTransferOperationTimezone()
	}
	loc, err := time.LoadLocation(timezoneName)
	if err != nil {
		return GroupAutoTransferOperationWindow{}, ErrGroupAutoTransferOperationTimezoneInvalid
	}
	now = now.In(loc)
	date := strings.TrimSpace(query.Date)
	if date == "" {
		date = now.Format("2006-01-02")
	}
	start, err := time.ParseInLocation("2006-01-02", date, loc)
	if err != nil || start.Format("2006-01-02") != date {
		return GroupAutoTransferOperationWindow{}, ErrGroupAutoTransferOperationDateInvalid
	}
	return GroupAutoTransferOperationWindow{
		Date:     date,
		Timezone: loc.String(),
		StartAt:  start.UTC(),
		EndAt:    start.AddDate(0, 0, 1).UTC(),
		Now:      now.UTC(),
	}, nil
}

func defaultGroupAutoTransferOperationTimezone() string {
	name := strings.TrimSpace(apptimezone.Name())
	if name != "" && name != "Local" {
		return name
	}
	if time.Local != nil {
		if local := strings.TrimSpace(time.Local.String()); local != "" {
			return local
		}
	}
	return "UTC"
}

func validateGroupAutoTransferOperationsQuery(query GroupAutoTransferOperationsQuery) error {
	if query.SourceGroupID != nil && *query.SourceGroupID <= 0 {
		return ErrGroupAutoTransferOperationSourceGroupInvalid
	}
	return nil
}
