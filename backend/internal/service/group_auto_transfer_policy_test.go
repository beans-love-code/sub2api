package service

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGroupAutoTransferPolicyDefaults(t *testing.T) {
	policy, err := normalizeGroupAutoTransferPolicy(GroupAutoTransferPolicyInput{}, nil)

	require.NoError(t, err)
	require.Empty(t, policy.EndConditions)
	require.Equal(t, 24*60*60, policy.TieWindowSeconds)
	require.Nil(t, policy.ArchiveGroupID)
}

func TestGroupAutoTransferPolicyNormalizesKnownConditions(t *testing.T) {
	window := 3600
	policy, err := normalizeGroupAutoTransferPolicy(GroupAutoTransferPolicyInput{
		EndConditions: []GroupAutoTransferEndCondition{
			GroupAutoTransferEndConditionAllRateLimited,
			GroupAutoTransferEndConditionAllOverloaded,
			GroupAutoTransferEndConditionAllRateLimited,
		},
		TieWindowSeconds: &window,
	}, nil)

	require.NoError(t, err)
	require.Equal(t, []GroupAutoTransferEndCondition{
		GroupAutoTransferEndConditionAllRateLimited,
		GroupAutoTransferEndConditionAllOverloaded,
	}, policy.EndConditions)
	require.Equal(t, 3600, policy.TieWindowSeconds)
}

func TestGroupAutoTransferPolicyRejectsNegativeTieWindow(t *testing.T) {
	window := -1
	_, err := normalizeGroupAutoTransferPolicy(GroupAutoTransferPolicyInput{TieWindowSeconds: &window}, nil)

	require.ErrorIs(t, err, ErrGroupAutoTransferTieWindowInvalid)
}

func TestGroupAutoTransferPolicyNormalizesArchiveGroup(t *testing.T) {
	archiveGroupID := int64(88)
	policy, err := normalizeGroupAutoTransferPolicy(GroupAutoTransferPolicyInput{ArchiveGroupID: &archiveGroupID}, nil)

	require.NoError(t, err)
	require.NotNil(t, policy.ArchiveGroupID)
	require.Equal(t, archiveGroupID, *policy.ArchiveGroupID)
}

func TestGroupAutoTransferPolicyRejectsInvalidArchiveGroup(t *testing.T) {
	archiveGroupID := int64(0)
	_, err := normalizeGroupAutoTransferPolicy(GroupAutoTransferPolicyInput{ArchiveGroupID: &archiveGroupID}, nil)

	require.ErrorIs(t, err, ErrGroupAutoTransferGroupIDInvalid)
}

func TestGroupAutoTransferPolicyRejectsUnknownCondition(t *testing.T) {
	_, err := normalizeGroupAutoTransferPolicy(GroupAutoTransferPolicyInput{
		EndConditions: []GroupAutoTransferEndCondition{"unknown"},
	}, nil)

	require.ErrorIs(t, err, ErrGroupAutoTransferEndConditionInvalid)
}

func TestGroupAutoTransferPolicyMatchesAnySelectedCondition(t *testing.T) {
	condition, matched := MatchGroupAutoTransferEndCondition(
		[]GroupAutoTransferEndCondition{
			GroupAutoTransferEndConditionAllRateLimited,
			GroupAutoTransferEndConditionAllOverloaded,
		},
		GroupAutoTransferBatchState{AllOverloaded: true},
	)

	require.True(t, matched)
	require.Equal(t, GroupAutoTransferEndConditionAllOverloaded, condition)
}

func TestGroupAutoTransferPolicyDoesNotMatchUnselectedCondition(t *testing.T) {
	_, matched := MatchGroupAutoTransferEndCondition(
		[]GroupAutoTransferEndCondition{GroupAutoTransferEndConditionAllRateLimited},
		GroupAutoTransferBatchState{AllOverloaded: true},
	)

	require.False(t, matched)
}
