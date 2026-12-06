package repository

import (
	"context"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestGroupAutoTransferSelectionUsesEarliestAccountCreatedAt(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got, ok := earliestGroupAutoTransferAccountCreatedAt([]service.Account{
		{ID: 1, CreatedAt: base.Add(48 * time.Hour)},
		{ID: 2, CreatedAt: base},
		{ID: 3, CreatedAt: base.Add(24 * time.Hour)},
	})

	require.True(t, ok)
	require.Equal(t, base, got)
}

func TestGroupAutoTransferSelectionChoosesOldestOutsideTieWindow(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	candidates := []groupAutoTransferCandidate{
		{groupID: 20, earliestAccountCreatedAt: base.Add(25 * time.Hour)},
		{groupID: 10, earliestAccountCreatedAt: base},
	}

	selected, ok := selectGroupAutoTransferCandidate(candidates, 24*time.Hour, func(n int) int {
		require.Equal(t, 1, n)
		return 0
	})

	require.True(t, ok)
	require.Equal(t, int64(10), selected.groupID)
}

func TestGroupAutoTransferSelectionRandomizesCandidatesInsideTieWindow(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	candidates := []groupAutoTransferCandidate{
		{groupID: 10, earliestAccountCreatedAt: base},
		{groupID: 20, earliestAccountCreatedAt: base.Add(23 * time.Hour)},
		{groupID: 30, earliestAccountCreatedAt: base.Add(25 * time.Hour)},
	}

	selected, ok := selectGroupAutoTransferCandidate(candidates, 24*time.Hour, func(n int) int {
		require.Equal(t, 2, n)
		return 1
	})

	require.True(t, ok)
	require.Equal(t, int64(20), selected.groupID)
}

func TestGroupAutoTransferSelectionHandlesNoCandidates(t *testing.T) {
	_, ok := selectGroupAutoTransferCandidate(nil, 24*time.Hour, func(int) int { return 0 })

	require.False(t, ok)
}

func TestGroupAutoTransferSelectionLoadsConfiguredTieWindow(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	mock.ExpectQuery("SELECT").
		WithArgs(int64(10), service.DefaultGroupAutoTransferTieWindowSeconds).
		WillReturnRows(sqlmock.NewRows([]string{"archive_group_id", "end_conditions", "tie_window_seconds"}).AddRow(int64(44), `[]`, 3600))

	policy, err := loadGroupAutoTransferPolicy(context.Background(), db, 10)

	require.NoError(t, err)
	require.Equal(t, 3600, policy.TieWindowSeconds)
	require.NotNil(t, policy.ArchiveGroupID)
	require.Equal(t, int64(44), *policy.ArchiveGroupID)
	require.NoError(t, mock.ExpectationsWereMet())
}
