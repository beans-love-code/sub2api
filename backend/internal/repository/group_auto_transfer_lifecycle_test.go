package repository

import (
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestGroupAutoTransferLifecycleBuildsTargetState(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	future := now.Add(time.Hour)
	accounts := []service.Account{
		{ID: 1, Status: service.StatusActive, Schedulable: true, RateLimitResetAt: &future},
		{ID: 2, Status: service.StatusActive, Schedulable: true, RateLimitResetAt: &future},
	}

	state := buildGroupAutoTransferBatchState(accounts, map[int64]struct{}{}, now)

	require.True(t, state.AllRateLimited)
	require.True(t, state.AllUnschedulable)
	require.False(t, state.AllOverloaded)
	require.False(t, state.AllDisabledOrExpired)
}

func TestGroupAutoTransferLifecycleDoesNotMatchEmptyTarget(t *testing.T) {
	state := buildGroupAutoTransferBatchState(nil, map[int64]struct{}{}, time.Now())

	require.Equal(t, service.GroupAutoTransferBatchState{}, state)
}

func TestGroupAutoTransferLifecycleEndsOnConfiguredCondition(t *testing.T) {
	decision := decideGroupAutoTransferBatchClosure(
		service.GroupAutoTransferPolicy{
			EndConditions: []service.GroupAutoTransferEndCondition{
				service.GroupAutoTransferEndConditionAllRateLimited,
				service.GroupAutoTransferEndConditionAllOverloaded,
			},
		},
		service.GroupAutoTransferBatchState{AllOverloaded: true},
		false,
	)

	require.True(t, decision.close)
	require.Equal(t, service.GroupAutoTransferBatchLifecycleEnded, decision.status)
	require.Equal(t, string(service.GroupAutoTransferEndConditionAllOverloaded), decision.reason)
}

func TestGroupAutoTransferLifecycleSupersedesOnReplacementWithoutMatch(t *testing.T) {
	decision := decideGroupAutoTransferBatchClosure(
		service.GroupAutoTransferPolicy{EndConditions: []service.GroupAutoTransferEndCondition{service.GroupAutoTransferEndConditionAllRateLimited}},
		service.GroupAutoTransferBatchState{AllOverloaded: true},
		true,
	)

	require.True(t, decision.close)
	require.Equal(t, service.GroupAutoTransferBatchLifecycleSuperseded, decision.status)
	require.Equal(t, service.GroupAutoTransferEndReasonReplacement, decision.reason)
}

func TestGroupAutoTransferLifecycleKeepsBatchWithoutCandidateOrMatch(t *testing.T) {
	decision := decideGroupAutoTransferBatchClosure(
		service.GroupAutoTransferPolicy{EndConditions: []service.GroupAutoTransferEndCondition{service.GroupAutoTransferEndConditionAllRateLimited}},
		service.GroupAutoTransferBatchState{AllOverloaded: true},
		false,
	)

	require.False(t, decision.close)
}
