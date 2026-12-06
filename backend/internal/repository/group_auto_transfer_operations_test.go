package repository

import (
	"context"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func newGroupAutoTransferOperationSourceStatsRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{
		"source_group_id",
		"source_group_name",
		"batch_count",
		"transferred_account_count",
		"request_count",
		"total_tokens",
		"actual_cost",
		"avg_accounts_per_batch",
		"avg_lifetime_seconds",
		"min_lifetime_seconds",
		"max_lifetime_seconds",
		"active_batch_count",
		"avg_requests_per_account",
		"avg_tokens_per_account",
		"avg_cost_per_account",
		"end_reasons",
	})
}

func TestGroupAutoTransferOperationsOverviewAggregatesUsageByBatchWindow(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	repo := newGroupAutoTransferRepositoryWithSQL(nil, db)
	window := service.GroupAutoTransferOperationWindow{
		Date:     "2026-08-07",
		Timezone: "Asia/Shanghai",
		StartAt:  time.Date(2026, 8, 6, 16, 0, 0, 0, time.UTC),
		EndAt:    time.Date(2026, 8, 7, 16, 0, 0, 0, time.UTC),
		Now:      time.Date(2026, 8, 7, 8, 0, 0, 0, time.UTC),
	}

	mock.ExpectQuery("FROM group_account_transfer_batches b").
		WithArgs(int64(10), window.StartAt, window.EndAt, window.Now, nil).
		WillReturnRows(sqlmock.NewRows([]string{
			"request_count",
			"total_tokens",
			"actual_cost",
			"transfer_count",
			"transferred_account_count",
		}).AddRow(int64(3), int64(111), float64(1.23), int64(2), int64(5)))

	mock.ExpectQuery("WHERE b.target_group_id = \\$1 AND b.lifecycle_status = \\$2").
		WithArgs(int64(10), service.GroupAutoTransferBatchLifecycleActive, window.StartAt, window.EndAt, window.Now, nil).
		WillReturnRows(sqlmock.NewRows([]string{
			"id",
			"source_group_id",
			"source_group_name",
			"target_group_id",
			"target_group_name",
			"started_at",
			"ended_at",
			"lifecycle_status",
			"end_reason",
			"account_count",
			"lifetime_seconds",
			"request_count",
			"total_tokens",
			"actual_cost",
		}).AddRow(
			int64(99),
			int64(20),
			"standby-b",
			int64(10),
			"use-a",
			window.StartAt.Add(time.Hour),
			nil,
			service.GroupAutoTransferBatchLifecycleActive,
			nil,
			3,
			int64(25200),
			int64(3),
			int64(111),
			float64(1.23),
		))

	mock.ExpectQuery("source_stats").
		WithArgs(int64(10), window.StartAt, window.EndAt, window.Now).
		WillReturnRows(newGroupAutoTransferOperationSourceStatsRows())

	got, err := repo.GetOperationsOverview(context.Background(), 10, window, nil)

	require.NoError(t, err)
	require.Equal(t, int64(3), got.Daily.RequestCount)
	require.Equal(t, int64(111), got.Daily.TotalTokens)
	require.Equal(t, 1.23, got.Daily.ActualCost)
	require.Equal(t, int64(2), got.Daily.TransferCount)
	require.Equal(t, int64(5), got.Daily.TransferredAccountCount)
	require.NotNil(t, got.CurrentBatch)
	require.Equal(t, int64(99), got.CurrentBatch.ID)
	require.Equal(t, int64(25200), got.CurrentBatch.LifetimeSeconds)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestGroupAutoTransferOperationsOverviewFiltersDailyMetricsBySourceAndReturnsSourceStats(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	repo := newGroupAutoTransferRepositoryWithSQL(nil, db)
	sourceGroupID := int64(20)
	window := service.GroupAutoTransferOperationWindow{
		Date:     "2026-08-07",
		Timezone: "UTC",
		StartAt:  time.Date(2026, 8, 7, 0, 0, 0, 0, time.UTC),
		EndAt:    time.Date(2026, 8, 8, 0, 0, 0, 0, time.UTC),
		Now:      time.Date(2026, 8, 7, 12, 0, 0, 0, time.UTC),
	}

	mock.ExpectQuery("daily_usage").
		WithArgs(int64(10), window.StartAt, window.EndAt, window.Now, sourceGroupID).
		WillReturnRows(sqlmock.NewRows([]string{
			"request_count",
			"total_tokens",
			"actual_cost",
			"transfer_count",
			"transferred_account_count",
		}).AddRow(int64(5), int64(500), float64(4.56), int64(1), int64(6)))

	mock.ExpectQuery("WHERE b.target_group_id = \\$1 AND b.lifecycle_status = \\$2").
		WithArgs(int64(10), service.GroupAutoTransferBatchLifecycleActive, window.StartAt, window.EndAt, window.Now, sourceGroupID).
		WillReturnRows(sqlmock.NewRows([]string{
			"id",
			"source_group_id",
			"source_group_name",
			"target_group_id",
			"target_group_name",
			"started_at",
			"ended_at",
			"lifecycle_status",
			"end_reason",
			"account_count",
			"lifetime_seconds",
			"request_count",
			"total_tokens",
			"actual_cost",
		}))

	mock.ExpectQuery("source_stats").
		WithArgs(int64(10), window.StartAt, window.EndAt, window.Now).
		WillReturnRows(newGroupAutoTransferOperationSourceStatsRows().AddRow(
			int64(20),
			"standby-b",
			int64(2),
			int64(6),
			int64(5),
			int64(500),
			float64(4.56),
			float64(3),
			float64(3600),
			int64(1200),
			int64(7200),
			int64(1),
			float64(0.83),
			float64(83.33),
			float64(0.76),
			`[{"reason":"all_rate_limited","count":1}]`,
		))

	got, err := repo.GetOperationsOverview(context.Background(), 10, window, &sourceGroupID)

	require.NoError(t, err)
	require.Equal(t, int64(5), got.Daily.RequestCount)
	require.Equal(t, int64(500), got.Daily.TotalTokens)
	require.Equal(t, 4.56, got.Daily.ActualCost)
	require.Nil(t, got.CurrentBatch)
	require.Len(t, got.SourceStats, 1)
	require.Equal(t, int64(20), got.SourceStats[0].SourceGroupID)
	require.Equal(t, "standby-b", got.SourceStats[0].SourceGroupName)
	require.Equal(t, int64(2), got.SourceStats[0].BatchCount)
	require.Equal(t, int64(6), got.SourceStats[0].TransferredAccountCount)
	require.Equal(t, float64(3), got.SourceStats[0].AvgAccountsPerBatch)
	require.Equal(t, int64(1200), got.SourceStats[0].MinLifetimeSeconds)
	require.Len(t, got.SourceStats[0].EndReasons, 1)
	require.Equal(t, "all_rate_limited", got.SourceStats[0].EndReasons[0].Reason)
	require.Equal(t, int64(1), got.SourceStats[0].EndReasons[0].Count)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestGroupAutoTransferOperationsListBatchesIntersectsDayWindow(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	repo := newGroupAutoTransferRepositoryWithSQL(nil, db)
	window := service.GroupAutoTransferOperationWindow{
		Date:     "2026-08-07",
		Timezone: "UTC",
		StartAt:  time.Date(2026, 8, 7, 0, 0, 0, 0, time.UTC),
		EndAt:    time.Date(2026, 8, 8, 0, 0, 0, 0, time.UTC),
		Now:      time.Date(2026, 8, 7, 12, 0, 0, 0, time.UTC),
	}

	mock.ExpectQuery("SELECT COUNT\\(\\*\\)").
		WithArgs(int64(10), window.StartAt, window.EndAt, window.Now, nil).
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(int64(1)))

	mock.ExpectQuery("SUM\\(COALESCE\\(ul.actual_cost, 0\\)\\)").
		WithArgs(int64(10), window.StartAt, window.EndAt, window.Now, nil, 20, 0).
		WillReturnRows(sqlmock.NewRows([]string{
			"id",
			"source_group_id",
			"source_group_name",
			"target_group_id",
			"target_group_name",
			"started_at",
			"ended_at",
			"lifecycle_status",
			"end_reason",
			"account_count",
			"lifetime_seconds",
			"request_count",
			"total_tokens",
			"actual_cost",
		}).AddRow(
			int64(88),
			int64(30),
			"standby-c",
			int64(10),
			"use-a",
			window.StartAt.Add(-time.Hour),
			window.StartAt.Add(time.Hour),
			service.GroupAutoTransferBatchLifecycleEnded,
			string(service.GroupAutoTransferEndConditionAllRateLimited),
			2,
			int64(7200),
			int64(4),
			int64(222),
			float64(2.34),
		))

	items, total, err := repo.ListOperationBatches(context.Background(), 10, window, nil, 1, 20)

	require.NoError(t, err)
	require.Equal(t, int64(1), total)
	require.Len(t, items, 1)
	require.Equal(t, int64(88), items[0].ID)
	require.Equal(t, int64(222), items[0].TotalTokens)
	require.Equal(t, 2.34, items[0].ActualCost)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestGroupAutoTransferOperationsListBatchesFiltersBySource(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	repo := newGroupAutoTransferRepositoryWithSQL(nil, db)
	sourceGroupID := int64(30)
	window := service.GroupAutoTransferOperationWindow{
		Date:     "2026-08-07",
		Timezone: "UTC",
		StartAt:  time.Date(2026, 8, 7, 0, 0, 0, 0, time.UTC),
		EndAt:    time.Date(2026, 8, 8, 0, 0, 0, 0, time.UTC),
		Now:      time.Date(2026, 8, 7, 12, 0, 0, 0, time.UTC),
	}

	mock.ExpectQuery("SELECT COUNT\\(\\*\\)").
		WithArgs(int64(10), window.StartAt, window.EndAt, window.Now, sourceGroupID).
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(int64(1)))

	mock.ExpectQuery("SUM\\(COALESCE\\(ul.actual_cost, 0\\)\\)").
		WithArgs(int64(10), window.StartAt, window.EndAt, window.Now, sourceGroupID, 20, 0).
		WillReturnRows(sqlmock.NewRows([]string{
			"id",
			"source_group_id",
			"source_group_name",
			"target_group_id",
			"target_group_name",
			"started_at",
			"ended_at",
			"lifecycle_status",
			"end_reason",
			"account_count",
			"lifetime_seconds",
			"request_count",
			"total_tokens",
			"actual_cost",
		}).AddRow(
			int64(88),
			int64(30),
			"standby-c",
			int64(10),
			"use-a",
			window.StartAt.Add(-time.Hour),
			window.StartAt.Add(time.Hour),
			service.GroupAutoTransferBatchLifecycleEnded,
			string(service.GroupAutoTransferEndConditionAllRateLimited),
			2,
			int64(7200),
			int64(4),
			int64(222),
			float64(2.34),
		))

	items, total, err := repo.ListOperationBatches(context.Background(), 10, window, &sourceGroupID, 1, 20)

	require.NoError(t, err)
	require.Equal(t, int64(1), total)
	require.Len(t, items, 1)
	require.Equal(t, int64(30), items[0].SourceGroupID)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestGroupAutoTransferOperationsBatchDetailReturnsAccountUsage(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	repo := newGroupAutoTransferRepositoryWithSQL(nil, db)
	window := service.GroupAutoTransferOperationWindow{
		Date:     "2026-08-07",
		Timezone: "UTC",
		StartAt:  time.Date(2026, 8, 7, 0, 0, 0, 0, time.UTC),
		EndAt:    time.Date(2026, 8, 8, 0, 0, 0, 0, time.UTC),
		Now:      time.Date(2026, 8, 7, 12, 0, 0, 0, time.UTC),
	}

	mock.ExpectQuery("WHERE b.target_group_id = \\$1 AND b.id = \\$2").
		WithArgs(int64(10), int64(77), window.StartAt, window.EndAt, window.Now).
		WillReturnRows(sqlmock.NewRows([]string{
			"id",
			"source_group_id",
			"source_group_name",
			"target_group_id",
			"target_group_name",
			"started_at",
			"ended_at",
			"lifecycle_status",
			"end_reason",
			"account_count",
			"lifetime_seconds",
			"request_count",
			"total_tokens",
			"actual_cost",
		}).AddRow(
			int64(77),
			int64(20),
			"standby-b",
			int64(10),
			"use-a",
			window.StartAt,
			nil,
			service.GroupAutoTransferBatchLifecycleActive,
			nil,
			1,
			int64(43200),
			int64(2),
			int64(100),
			float64(0.75),
		))

	mock.ExpectQuery("FROM group_account_transfer_items gai").
		WithArgs(int64(77), window.StartAt, window.EndAt, window.Now).
		WillReturnRows(sqlmock.NewRows([]string{
			"account_id",
			"account_name",
			"source_group_id",
			"source_priority",
			"target_priority",
			"current_group_id",
			"current_status",
			"schedulable",
			"request_count",
			"total_tokens",
			"actual_cost",
		}).AddRow(
			int64(1001),
			"acct-1",
			int64(20),
			1,
			1,
			int64(10),
			service.StatusActive,
			true,
			int64(2),
			int64(100),
			float64(0.75),
		))

	got, err := repo.GetOperationBatchDetail(context.Background(), 10, 77, window)

	require.NoError(t, err)
	require.Equal(t, int64(77), got.Batch.ID)
	require.Len(t, got.Accounts, 1)
	require.Equal(t, int64(1001), got.Accounts[0].AccountID)
	require.Equal(t, int64(100), got.Accounts[0].TotalTokens)
	require.Equal(t, 0.75, got.Accounts[0].ActualCost)
	require.NoError(t, mock.ExpectationsWereMet())
}
