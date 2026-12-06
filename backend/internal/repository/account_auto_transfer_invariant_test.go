package repository

import (
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestValidateManagedAccountGroupChangeLocksTransferredAccountToUseGroup(t *testing.T) {
	sourceID := int64(20)
	managed := map[int64]managedAccountGroupRole{
		10: {useGroupID: 10},
		20: {useGroupID: 10, standby: true},
	}

	got, err := validateManagedAccountGroupChange([]int64{10}, []int64{20}, &sourceID, managed)

	require.ErrorIs(t, err, service.ErrGroupAutoTransferSourceConflict)
	require.Nil(t, got)
}

func TestValidateManagedAccountGroupChangeAllowsTransferIntoUseGroup(t *testing.T) {
	sourceID := int64(20)
	managed := map[int64]managedAccountGroupRole{
		10: {useGroupID: 10},
		20: {useGroupID: 10, standby: true},
	}

	got, err := validateManagedAccountGroupChange([]int64{20}, []int64{10}, &sourceID, managed)

	require.NoError(t, err)
	require.Equal(t, &sourceID, got)
}

func TestValidateManagedAccountGroupChangeBackfillsSourceOnlyForSingleManagedGroup(t *testing.T) {
	managed := map[int64]managedAccountGroupRole{
		10: {useGroupID: 10},
	}

	got, err := validateManagedAccountGroupChange(nil, []int64{10}, nil, managed)

	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, int64(10), *got)

	_, err = validateManagedAccountGroupChange(nil, []int64{10, 11}, nil, managed)
	require.ErrorIs(t, err, service.ErrGroupAutoTransferAccountMultiGroup)
}
