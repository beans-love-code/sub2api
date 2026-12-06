package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/stretchr/testify/require"
)

type groupAutoTransferRepositoryStub struct {
	config                *GroupAutoTransferConfig
	replaceErr            error
	replacedWith          []int64
	replacedOn            int64
	replacedSet           bool
	replacedPolicy        GroupAutoTransferPolicy
	transfer              *GroupAutoTransferOutcome
	transferErr           error
	overviewWindow        GroupAutoTransferOperationWindow
	overviewSourceGroupID *int64
	overview              *GroupAutoTransferOperationsOverview
}

func (s *groupAutoTransferRepositoryStub) GetConfig(context.Context, int64) (*GroupAutoTransferConfig, error) {
	return s.config, nil
}

func (s *groupAutoTransferRepositoryStub) ReplaceConfig(_ context.Context, useGroupID int64, _ bool, standbyGroupIDs []int64, policy GroupAutoTransferPolicy) error {
	s.replacedOn = useGroupID
	s.replacedWith = append([]int64(nil), standbyGroupIDs...)
	s.replacedSet = true
	s.replacedPolicy = policy
	return s.replaceErr
}

func (s *groupAutoTransferRepositoryStub) ListGroupRoles(context.Context, []int64) (map[int64]GroupAutoTransferGroupStatus, error) {
	return nil, nil
}

func (s *groupAutoTransferRepositoryStub) ListGroupAccounts(context.Context, int64) ([]Account, error) {
	return nil, nil
}

func (s *groupAutoTransferRepositoryStub) TryTransfer(context.Context, GroupAutoTransferAttempt, InventorySchedulabilityEvaluator) (*GroupAutoTransferOutcome, error) {
	return s.transfer, s.transferErr
}

func TestGroupAutoTransferServiceTryTransferDelegates(t *testing.T) {
	want := &GroupAutoTransferOutcome{Transferred: true, BatchID: 7}
	repo := &groupAutoTransferRepositoryStub{transfer: want}
	svc := NewGroupAutoTransferService(repo)

	got, err := svc.TryTransfer(context.Background(), GroupAutoTransferAttempt{UseGroupID: 1})

	require.NoError(t, err)
	require.Same(t, want, got)
}

func TestGroupAutoTransferServiceTryTransferSkipsMarkedRequest(t *testing.T) {
	repo := &groupAutoTransferRepositoryStub{transfer: &GroupAutoTransferOutcome{Transferred: true}}
	svc := NewGroupAutoTransferService(repo)

	got, err := svc.TryTransfer(ctxkey.WithGroupAutoTransferAttempted(context.Background()), GroupAutoTransferAttempt{UseGroupID: 1})

	require.NoError(t, err)
	require.False(t, got.Transferred)
	require.Equal(t, "already_attempted", got.SkipReason)
}

func TestGroupAutoTransferServiceGetConfigReturnsEmptyCollections(t *testing.T) {
	repo := &groupAutoTransferRepositoryStub{config: &GroupAutoTransferConfig{UseGroupID: 10}}
	svc := NewGroupAutoTransferService(repo)

	got, err := svc.GetConfig(context.Background(), 10)

	require.NoError(t, err)
	require.NotNil(t, got.StandbyGroups)
	require.Empty(t, got.StandbyGroups)
	require.NotNil(t, got.EndConditions)
	require.Empty(t, got.EndConditions)
}

func TestDefaultInventorySchedulabilityEvaluatorUsesOnlyAccountHealth(t *testing.T) {
	now := time.Now()
	future := now.Add(time.Hour)
	past := now.Add(-time.Hour)
	accounts := []Account{
		{ID: 1, Status: StatusActive, Schedulable: true},
		{ID: 2, Status: StatusDisabled, Schedulable: true},
		{ID: 3, Status: StatusActive, Schedulable: false},
		{ID: 4, Status: StatusActive, Schedulable: true, RateLimitResetAt: &future},
		{ID: 5, Status: StatusActive, Schedulable: true, OverloadUntil: &future},
		{ID: 6, Status: StatusActive, Schedulable: true, TempUnschedulableUntil: &future},
		{ID: 7, Status: StatusActive, Schedulable: true, AutoPauseOnExpired: true, ExpiresAt: &past},
	}

	got, err := (&DefaultInventorySchedulabilityEvaluator{}).SchedulableAccountIDs(context.Background(), accounts)

	require.NoError(t, err)
	require.Equal(t, map[int64]struct{}{1: {}}, got)
}

func TestDefaultInventorySchedulabilityEvaluatorHonorsPersistedOpenAIQuotaPause(t *testing.T) {
	account := Account{
		ID:          8,
		Platform:    PlatformOpenAI,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Schedulable: true,
		Extra: map[string]any{
			"codex_7d_used_percent":  95.0,
			"codex_7d_reset_at":      time.Now().Add(time.Hour).Format(time.RFC3339),
			"codex_usage_updated_at": time.Now().Format(time.RFC3339),
		},
	}
	ctx := withOpenAIQuotaAutoPauseSettings(context.Background(), OpsOpenAIAccountQuotaAutoPauseSettings{DefaultThreshold7d: 0.9})

	got, err := (&DefaultInventorySchedulabilityEvaluator{}).SchedulableAccountIDs(ctx, []Account{account})

	require.NoError(t, err)
	require.Empty(t, got)
}

func (s *groupAutoTransferRepositoryStub) ListHistory(context.Context, int64, int, int) ([]GroupAccountTransferBatch, int64, error) {
	return nil, 0, nil
}

func (s *groupAutoTransferRepositoryStub) GetOperationsOverview(_ context.Context, _ int64, window GroupAutoTransferOperationWindow, sourceGroupID *int64) (*GroupAutoTransferOperationsOverview, error) {
	s.overviewWindow = window
	s.overviewSourceGroupID = sourceGroupID
	if s.overview != nil {
		return s.overview, nil
	}
	return &GroupAutoTransferOperationsOverview{}, nil
}

func (s *groupAutoTransferRepositoryStub) ListOperationBatches(context.Context, int64, GroupAutoTransferOperationWindow, *int64, int, int) ([]GroupAutoTransferOperationBatchSummary, int64, error) {
	return nil, 0, nil
}

func (s *groupAutoTransferRepositoryStub) GetOperationBatchDetail(context.Context, int64, int64, GroupAutoTransferOperationWindow) (*GroupAutoTransferOperationBatchDetail, error) {
	return nil, nil
}

func (s *groupAutoTransferRepositoryStub) AssertGroupDeletable(context.Context, int64) error {
	return nil
}

func TestGroupAutoTransferServiceUpdateConfigNormalizesStandbyIDs(t *testing.T) {
	repo := &groupAutoTransferRepositoryStub{}
	svc := NewGroupAutoTransferService(repo)
	archiveGroupID := int64(9)

	_, err := svc.UpdateConfigWithPolicy(context.Background(), 10, true, []int64{3, 2, 3}, GroupAutoTransferPolicyInput{
		ArchiveGroupID: &archiveGroupID,
	})
	require.NoError(t, err)
	require.True(t, repo.replacedSet)
	require.Equal(t, int64(10), repo.replacedOn)
	require.Equal(t, []int64{3, 2}, repo.replacedWith)
	require.NotNil(t, repo.replacedPolicy.ArchiveGroupID)
	require.Equal(t, archiveGroupID, *repo.replacedPolicy.ArchiveGroupID)
}

func TestGroupAutoTransferServiceUpdateConfigRequiresStandbyWhenEnabled(t *testing.T) {
	repo := &groupAutoTransferRepositoryStub{}
	svc := NewGroupAutoTransferService(repo)

	_, err := svc.UpdateConfig(context.Background(), 10, true, nil)
	require.ErrorIs(t, err, ErrGroupAutoTransferStandbyRequired)
	require.False(t, repo.replacedSet)
}

func TestGroupAutoTransferServiceUpdateConfigRequiresArchiveWhenEnabled(t *testing.T) {
	repo := &groupAutoTransferRepositoryStub{}
	svc := NewGroupAutoTransferService(repo)

	_, err := svc.UpdateConfig(context.Background(), 10, true, []int64{2})

	require.ErrorIs(t, err, ErrGroupAutoTransferArchiveRequired)
	require.False(t, repo.replacedSet)
}

func TestGroupAutoTransferServiceUpdateConfigAllowsDisablingWithoutStandby(t *testing.T) {
	repo := &groupAutoTransferRepositoryStub{}
	svc := NewGroupAutoTransferService(repo)

	_, err := svc.UpdateConfig(context.Background(), 10, false, nil)
	require.NoError(t, err)
	require.True(t, repo.replacedSet)
	require.Empty(t, repo.replacedWith)
}

func TestGroupAutoTransferServiceUpdateConfigRejectsInvalidIDs(t *testing.T) {
	repo := &groupAutoTransferRepositoryStub{}
	svc := NewGroupAutoTransferService(repo)

	_, err := svc.UpdateConfig(context.Background(), 10, true, []int64{0})
	require.ErrorIs(t, err, ErrGroupAutoTransferGroupIDInvalid)
	require.False(t, repo.replacedSet)
}

func TestGroupAutoTransferServiceUpdateConfigPropagatesRepositoryError(t *testing.T) {
	repoErr := errors.New("repository unavailable")
	repo := &groupAutoTransferRepositoryStub{replaceErr: repoErr}
	svc := NewGroupAutoTransferService(repo)
	archiveGroupID := int64(9)

	_, err := svc.UpdateConfigWithPolicy(context.Background(), 10, true, []int64{2}, GroupAutoTransferPolicyInput{
		ArchiveGroupID: &archiveGroupID,
	})
	require.ErrorIs(t, err, repoErr)
}

func TestGroupAutoTransferServiceUpdateConfigUsesDefaultPolicy(t *testing.T) {
	repo := &groupAutoTransferRepositoryStub{}
	svc := NewGroupAutoTransferService(repo)
	archiveGroupID := int64(9)

	_, err := svc.UpdateConfigWithPolicy(context.Background(), 10, true, []int64{2}, GroupAutoTransferPolicyInput{
		ArchiveGroupID: &archiveGroupID,
	})

	require.NoError(t, err)
	require.Empty(t, repo.replacedPolicy.EndConditions)
	require.Equal(t, DefaultGroupAutoTransferTieWindowSeconds, repo.replacedPolicy.TieWindowSeconds)
	require.NotNil(t, repo.replacedPolicy.ArchiveGroupID)
	require.Equal(t, archiveGroupID, *repo.replacedPolicy.ArchiveGroupID)
}

func TestGroupAutoTransferServiceUpdateConfigPreservesOmittedPolicyFields(t *testing.T) {
	archiveGroupID := int64(99)
	repo := &groupAutoTransferRepositoryStub{config: &GroupAutoTransferConfig{
		UseGroupID:       10,
		ArchiveGroupID:   &archiveGroupID,
		EndConditions:    []GroupAutoTransferEndCondition{GroupAutoTransferEndConditionAllOverloaded},
		TieWindowSeconds: 7200,
	}}
	svc := NewGroupAutoTransferService(repo)

	_, err := svc.UpdateConfig(context.Background(), 10, true, []int64{2})

	require.NoError(t, err)
	require.Equal(t, []GroupAutoTransferEndCondition{GroupAutoTransferEndConditionAllOverloaded}, repo.replacedPolicy.EndConditions)
	require.Equal(t, 7200, repo.replacedPolicy.TieWindowSeconds)
	require.NotNil(t, repo.replacedPolicy.ArchiveGroupID)
	require.Equal(t, archiveGroupID, *repo.replacedPolicy.ArchiveGroupID)
}

func TestGroupAutoTransferServiceUpdateConfigAppliesExplicitPolicy(t *testing.T) {
	repo := &groupAutoTransferRepositoryStub{}
	svc := NewGroupAutoTransferService(repo)
	window := 0
	archiveGroupID := int64(9)

	_, err := svc.UpdateConfigWithPolicy(context.Background(), 10, true, []int64{2}, GroupAutoTransferPolicyInput{
		EndConditions:    []GroupAutoTransferEndCondition{GroupAutoTransferEndConditionAllTempCooling},
		TieWindowSeconds: &window,
		ArchiveGroupID:   &archiveGroupID,
	})

	require.NoError(t, err)
	require.Equal(t, []GroupAutoTransferEndCondition{GroupAutoTransferEndConditionAllTempCooling}, repo.replacedPolicy.EndConditions)
	require.Zero(t, repo.replacedPolicy.TieWindowSeconds)
	require.NotNil(t, repo.replacedPolicy.ArchiveGroupID)
	require.Equal(t, archiveGroupID, *repo.replacedPolicy.ArchiveGroupID)
}

func TestEffectiveSourceGroupID(t *testing.T) {
	consumptionGroupID := int64(10)
	sourceGroupID := int64(20)

	t.Run("source group takes precedence", func(t *testing.T) {
		got := EffectiveSourceGroupID(&Account{SourceGroupID: &sourceGroupID}, &consumptionGroupID)
		require.Equal(t, &sourceGroupID, got)
	})

	t.Run("falls back to consumption group", func(t *testing.T) {
		got := EffectiveSourceGroupID(&Account{}, &consumptionGroupID)
		require.Equal(t, &consumptionGroupID, got)
	})

	t.Run("returns nil without account source or consumption group", func(t *testing.T) {
		require.Nil(t, EffectiveSourceGroupID(&Account{}, nil))
		require.Nil(t, EffectiveSourceGroupID(nil, nil))
	})
}

func TestGroupAutoTransferRoleValues(t *testing.T) {
	require.Equal(t, GroupAutoTransferRole("none"), GroupAutoTransferRoleNone)
	require.Equal(t, GroupAutoTransferRole("use"), GroupAutoTransferRoleUse)
	require.Equal(t, GroupAutoTransferRole("standby"), GroupAutoTransferRoleStandby)
	require.Equal(t, "no_schedulable_accounts", GroupAutoTransferReasonNoSchedulableAccounts)
}

func TestGroupAutoTransferServiceOperationsParsesStrictTimezoneDay(t *testing.T) {
	repo := &groupAutoTransferRepositoryStub{config: &GroupAutoTransferConfig{UseGroupID: 10}}
	svc := NewGroupAutoTransferService(repo)

	_, err := svc.GetOperationsOverview(context.Background(), 10, GroupAutoTransferOperationsQuery{
		Date:     "2026-08-07",
		Timezone: "Asia/Shanghai",
	})

	require.NoError(t, err)
	require.Equal(t, "2026-08-07", repo.overviewWindow.Date)
	require.Equal(t, "Asia/Shanghai", repo.overviewWindow.Timezone)
	require.Equal(t, time.Date(2026, 8, 6, 16, 0, 0, 0, time.UTC), repo.overviewWindow.StartAt)
	require.Equal(t, time.Date(2026, 8, 7, 16, 0, 0, 0, time.UTC), repo.overviewWindow.EndAt)
	require.False(t, repo.overviewWindow.Now.IsZero())
}

func TestGroupAutoTransferServiceOperationsRejectsInvalidDateAndTimezone(t *testing.T) {
	svc := NewGroupAutoTransferService(&groupAutoTransferRepositoryStub{})

	_, err := svc.GetOperationsOverview(context.Background(), 10, GroupAutoTransferOperationsQuery{
		Date:     "2026-08-32",
		Timezone: "UTC",
	})
	require.ErrorIs(t, err, ErrGroupAutoTransferOperationDateInvalid)

	_, err = svc.GetOperationsOverview(context.Background(), 10, GroupAutoTransferOperationsQuery{
		Date:     "2026-08-07",
		Timezone: "Mars/Olympus",
	})
	require.ErrorIs(t, err, ErrGroupAutoTransferOperationTimezoneInvalid)
}

func TestGroupAutoTransferServiceOperationsRejectsInvalidSourceGroupID(t *testing.T) {
	svc := NewGroupAutoTransferService(&groupAutoTransferRepositoryStub{})
	sourceGroupID := int64(0)

	_, err := svc.GetOperationsOverview(context.Background(), 10, GroupAutoTransferOperationsQuery{
		Date:          "2026-08-07",
		Timezone:      "UTC",
		SourceGroupID: &sourceGroupID,
	})

	require.ErrorIs(t, err, ErrGroupAutoTransferOperationSourceGroupInvalid)
}

func TestGroupAutoTransferServiceOperationsNormalizesSourceStats(t *testing.T) {
	repo := &groupAutoTransferRepositoryStub{
		config: &GroupAutoTransferConfig{UseGroupID: 10},
		overview: &GroupAutoTransferOperationsOverview{
			SourceStats: []GroupAutoTransferOperationSourceStats{{
				SourceGroupID: 20,
			}},
		},
	}
	svc := NewGroupAutoTransferService(repo)

	got, err := svc.GetOperationsOverview(context.Background(), 10, GroupAutoTransferOperationsQuery{
		Date:     "2026-08-07",
		Timezone: "UTC",
	})

	require.NoError(t, err)
	require.NotNil(t, got.SourceStats)
	require.NotNil(t, got.SourceStats[0].EndReasons)
	require.Empty(t, got.SourceStats[0].EndReasons)
}

func TestUsageLogRetainsSourceGroupID(t *testing.T) {
	sourceGroupID := int64(20)
	log := UsageLog{SourceGroupID: &sourceGroupID}

	require.Equal(t, &sourceGroupID, log.SourceGroupID)
}
