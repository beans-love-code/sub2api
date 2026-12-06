//go:build unit

package repository

import (
	"context"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestGetAllGroupUsageSummaryIncludesSourceGroupCosts(t *testing.T) {
	db, mock := newSQLMock(t)
	repo := &usageLogRepository{sql: db}
	useGroupUsageRepositoryTestTimezone(t, "UTC")
	todayStart := time.Date(2026, 8, 7, 0, 0, 0, 0, time.UTC)
	yesterdayStart := time.Date(2026, 8, 6, 0, 0, 0, 0, time.UTC)

	rows := sqlmock.NewRows([]string{
		"group_id",
		"total_cost",
		"today_cost",
		"yesterday_cost",
		"source_total_cost",
		"source_today_cost",
	}).AddRow(42, 12.5, 4.25, 2.0, 18.75, 7.5)
	mock.ExpectQuery(`(?s)SELECT.*COUNT\(\*\).*MAX\(closed_before\).*MAX\(expired_before\).*usage_group_rollup_state`).
		WillReturnRows(sqlmock.NewRows([]string{"count", "closed_before", "retained_from", "timezone_name", "expired_before"}).
			AddRow(1, "2026-08-07", yesterdayStart, "UTC", time.Unix(0, 0).UTC()))

	mock.ExpectQuery(regexp.QuoteMeta("COALESCE(ul.source_group_id, ul.group_id)")).
		WithArgs(todayStart, yesterdayStart, "2026-08-06", true, "2026-08-06", "2026-08-07", todayStart, yesterdayStart).
		WillReturnRows(rows)

	got, err := repo.GetAllGroupUsageSummary(context.Background(), todayStart)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, int64(42), got[0].GroupID)
	require.Equal(t, 12.5, got[0].TotalCost)
	require.Equal(t, 4.25, got[0].TodayCost)
	require.Equal(t, 2.0, got[0].YesterdayCost)
	require.Equal(t, 18.75, got[0].SourceTotalCost)
	require.Equal(t, 7.5, got[0].SourceTodayCost)
	require.NoError(t, mock.ExpectationsWereMet())
}
