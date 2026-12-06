package repository

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestGroupAutoTransferRepositoryGetConfigLoadsPolicy(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	repo := newGroupAutoTransferRepositoryWithSQL(nil, db)

	mock.ExpectQuery("SELECT EXISTS").
		WithArgs(int64(10)).
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))
	mock.ExpectQuery("SELECT archive_group_id, end_conditions::text, tie_window_seconds").
		WithArgs(int64(10)).
		WillReturnRows(sqlmock.NewRows([]string{"archive_group_id", "end_conditions", "tie_window_seconds"}).
			AddRow(int64(44), `["all_rate_limited","all_overloaded"]`, 3600))
	mock.ExpectQuery("SELECT b.standby_group_id, g.name, b.enabled").
		WithArgs(int64(10)).
		WillReturnRows(sqlmock.NewRows([]string{"standby_group_id", "name", "enabled"}))

	config, err := repo.GetConfig(context.Background(), 10)

	require.NoError(t, err)
	require.Equal(t, []service.GroupAutoTransferEndCondition{
		service.GroupAutoTransferEndConditionAllRateLimited,
		service.GroupAutoTransferEndConditionAllOverloaded,
	}, config.EndConditions)
	require.Equal(t, 3600, config.TieWindowSeconds)
	require.NotNil(t, config.ArchiveGroupID)
	require.Equal(t, int64(44), *config.ArchiveGroupID)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestUpsertGroupAutoTransferPolicy(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	archiveGroupID := int64(44)
	mock.ExpectExec("INSERT INTO group_auto_transfer_policies").
		WithArgs(int64(10), archiveGroupID, `["all_temp_cooling"]`, 7200).
		WillReturnResult(sqlmock.NewResult(1, 1))

	err = upsertGroupAutoTransferPolicy(context.Background(), db, 10, service.GroupAutoTransferPolicy{
		EndConditions:    []service.GroupAutoTransferEndCondition{service.GroupAutoTransferEndConditionAllTempCooling},
		TieWindowSeconds: 7200,
		ArchiveGroupID:   &archiveGroupID,
	})

	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}
