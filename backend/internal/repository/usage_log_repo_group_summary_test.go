//go:build unit

package repository

import (
	"context"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestUsageLogRepositoryGetAllGroupUsageSummaryUsesRollupTail(t *testing.T) {
	db, mock := newSQLMock(t)
	repo := newUsageLogRepositoryWithSQL(nil, db)
	useGroupUsageRepositoryTestTimezone(t, "America/New_York")
	todayStart := time.Date(2026, 3, 9, 4, 0, 0, 0, time.UTC)
	yesterdayStart := time.Date(2026, 3, 8, 5, 0, 0, 0, time.UTC)

	// 尾段从今日开始，来源分组统计仍从 retained_from 开始。
	mock.ExpectQuery(`(?s)COUNT\(\*\).*MAX\(expired_before\).*usage_group_rollup_state.*WHERE id = 1`).
		WillReturnRows(sqlmock.NewRows([]string{"count", "closed_before", "retained_from", "timezone_name", "expired_before"}).
			AddRow(1, "2026-03-09", yesterdayStart, "America/New_York", time.Unix(0, 0).UTC()))
	mock.ExpectQuery(`(?s)usage_group_daily_rollups.*created_at >= \$7`).
		WithArgs(todayStart, yesterdayStart, "2026-03-08", true, "2026-03-08", "2026-03-09", todayStart, yesterdayStart).
		WillReturnRows(sqlmock.NewRows([]string{
			"group_id", "total_cost", "today_cost", "yesterday_cost", "source_total_cost", "source_today_cost",
		}).AddRow(int64(7), 12.5, 1.25, 2.5, 18.75, 3.5))

	result, err := repo.GetAllGroupUsageSummary(context.Background(), todayStart)
	require.NoError(t, err)
	require.Equal(t, int64(7), result[0].GroupID)
	require.InDelta(t, 12.5, result[0].TotalCost, 0.0000001)
	require.InDelta(t, 1.25, result[0].TodayCost, 0.0000001)
	require.InDelta(t, 2.5, result[0].YesterdayCost, 0.0000001)
	require.InDelta(t, 18.75, result[0].SourceTotalCost, 0.0000001)
	require.InDelta(t, 3.5, result[0].SourceTodayCost, 0.0000001)
	require.NoError(t, mock.ExpectationsWereMet())
}

// Invalid watermarks skip daily rollups and fall back to retained raw usage rows.
func TestUsageLogRepositoryGetAllGroupUsageSummaryFallsBackWhenWatermarkInvalid(t *testing.T) {
	epoch := time.Unix(0, 0).UTC()
	todayStart := time.Date(2026, 3, 9, 4, 0, 0, 0, time.UTC)
	yesterdayStart := time.Date(2026, 3, 8, 5, 0, 0, 0, time.UTC)

	cases := []struct {
		name        string
		rows        *sqlmock.Rows
		sourceStart time.Time
	}{
		{
			name: "watermark row missing",
			rows: sqlmock.NewRows([]string{"count", "closed_before", "retained_from", "timezone_name", "expired_before"}).
				AddRow(0, nil, nil, nil, nil),
			sourceStart: epoch,
		},
		{
			name: "timezone mismatch",
			rows: sqlmock.NewRows([]string{"count", "closed_before", "retained_from", "timezone_name", "expired_before"}).
				AddRow(1, "2026-03-07", time.Date(2026, 2, 1, 5, 0, 0, 0, time.UTC), "Asia/Shanghai", epoch),
			sourceStart: time.Date(2026, 2, 1, 5, 0, 0, 0, time.UTC),
		},
		{
			name: "watermark in the future",
			rows: sqlmock.NewRows([]string{"count", "closed_before", "retained_from", "timezone_name", "expired_before"}).
				AddRow(1, "2026-03-10", time.Date(2026, 2, 1, 5, 0, 0, 0, time.UTC), "America/New_York", epoch),
			sourceStart: time.Date(2026, 2, 1, 5, 0, 0, 0, time.UTC),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, mock := newSQLMock(t)
			repo := newUsageLogRepositoryWithSQL(nil, db)
			useGroupUsageRepositoryTestTimezone(t, "America/New_York")

			mock.ExpectQuery(`(?s)COUNT\(\*\).*MAX\(expired_before\).*usage_group_rollup_state.*WHERE id = 1`).
				WillReturnRows(tc.rows)
			mock.ExpectQuery(`(?s)usage_group_daily_rollups.*FROM usage_logs ul\s+WHERE ul\.created_at >= \$7`).
				WithArgs(todayStart, yesterdayStart, "2026-03-08", false, "1970-01-01", "1970-01-01", epoch, tc.sourceStart).
				WillReturnRows(sqlmock.NewRows([]string{
					"group_id", "total_cost", "today_cost", "yesterday_cost", "source_total_cost", "source_today_cost",
				}))

			_, err := repo.GetAllGroupUsageSummary(context.Background(), todayStart)
			require.NoError(t, err)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

// The raw tail and source-group scan must both honor the retention boundary.
func TestUsageLogRepositoryGetAllGroupUsageSummaryTailStartsAtExpiredBefore(t *testing.T) {
	todayStart := time.Date(2026, 3, 9, 4, 0, 0, 0, time.UTC)
	yesterdayStart := time.Date(2026, 3, 8, 5, 0, 0, 0, time.UTC)
	expiredBefore := time.Date(2026, 2, 10, 5, 0, 0, 0, time.UTC)

	cases := []struct {
		name        string
		rows        *sqlmock.Rows
		valid       bool
		retained    string
		closed      string
		tailStart   time.Time
		sourceStart time.Time
	}{
		{
			name: "valid watermark older than retention boundary",
			rows: sqlmock.NewRows([]string{"count", "closed_before", "retained_from", "timezone_name", "expired_before"}).
				AddRow(1, "2026-02-01", expiredBefore, "America/New_York", expiredBefore),
			valid: true, retained: "2026-02-10", closed: "2026-02-01", tailStart: expiredBefore, sourceStart: expiredBefore,
		},
		{
			name: "retained_from older than retention boundary",
			rows: sqlmock.NewRows([]string{"count", "closed_before", "retained_from", "timezone_name", "expired_before"}).
				AddRow(1, "2026-03-07", time.Date(2026, 1, 20, 5, 0, 0, 0, time.UTC), "America/New_York", expiredBefore),
			valid: true, retained: "2026-02-10", closed: "2026-03-07", tailStart: time.Date(2026, 3, 7, 5, 0, 0, 0, time.UTC), sourceStart: expiredBefore,
		},
		{
			name: "invalid watermark",
			rows: sqlmock.NewRows([]string{"count", "closed_before", "retained_from", "timezone_name", "expired_before"}).
				AddRow(1, "2026-03-07", expiredBefore, "Asia/Shanghai", expiredBefore),
			valid: false, retained: "1970-01-01", closed: "1970-01-01", tailStart: expiredBefore, sourceStart: expiredBefore,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, mock := newSQLMock(t)
			repo := newUsageLogRepositoryWithSQL(nil, db)
			useGroupUsageRepositoryTestTimezone(t, "America/New_York")

			mock.ExpectQuery(`(?s)COUNT\(\*\).*MAX\(expired_before\).*usage_group_rollup_state.*WHERE id = 1`).
				WillReturnRows(tc.rows)
			mock.ExpectQuery(`(?s)usage_group_daily_rollups.*FROM usage_logs ul\s+WHERE ul\.created_at >= \$7`).
				WithArgs(todayStart, yesterdayStart, "2026-03-08", tc.valid, tc.retained, tc.closed, tc.tailStart, tc.sourceStart).
				WillReturnRows(sqlmock.NewRows([]string{
					"group_id", "total_cost", "today_cost", "yesterday_cost", "source_total_cost", "source_today_cost",
				}))

			_, err := repo.GetAllGroupUsageSummary(context.Background(), todayStart)
			require.NoError(t, err)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
