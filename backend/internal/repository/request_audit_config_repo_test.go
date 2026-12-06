package repository

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/stretchr/testify/require"
)

func TestRequestAuditConfigRepositoryLoadsMissingAsDefault(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	mock.ExpectQuery(regexp.QuoteMeta("SELECT value FROM settings WHERE key = $1")).
		WithArgs(requestaudit.RuntimeConfigSettingKey).
		WillReturnError(sql.ErrNoRows)

	repo := NewRequestAuditConfigRepository(db)
	cfg, err := repo.Load(context.Background())
	require.NoError(t, err)
	require.Equal(t, requestaudit.DefaultRuntimeConfig(), cfg)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditConfigRepositoryUsesParameterizedUpsert(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	mock.ExpectExec("INSERT INTO settings").
		WithArgs(requestaudit.RuntimeConfigSettingKey, sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(0, 1))

	repo := NewRequestAuditConfigRepository(db)
	require.NoError(t, repo.Save(context.Background(), requestaudit.RuntimeConfig{CaptureEnabled: true, RetentionDays: 0}))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditConfigRepositoryLoadsValidVersionedJSON(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	mock.ExpectQuery(regexp.QuoteMeta("SELECT value FROM settings WHERE key = $1")).
		WithArgs(requestaudit.RuntimeConfigSettingKey).
		WillReturnRows(sqlmock.NewRows([]string{"value"}).AddRow(
			`{"version":1,"capture_enabled":true,"model_allowlist":[" GPT-4o ","gpt-4o"],"retention_days":0}`,
		))

	repo := NewRequestAuditConfigRepository(db)
	cfg, err := repo.Load(context.Background())
	require.NoError(t, err)
	require.True(t, cfg.CaptureEnabled)
	require.Equal(t, []string{"gpt-4o"}, cfg.ModelAllowlist)
	require.Zero(t, cfg.RetentionDays)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditConfigRepositoryCorruptJSONReturnsDefaultAndLogs(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	mock.ExpectQuery(regexp.QuoteMeta("SELECT value FROM settings WHERE key = $1")).
		WithArgs(requestaudit.RuntimeConfigSettingKey).
		WillReturnRows(sqlmock.NewRows([]string{"value"}).AddRow(`{"capture_enabled":true,"unexpected":"value"}`))

	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	repo := NewRequestAuditConfigRepository(db)
	cfg, err := repo.Load(context.Background())
	require.ErrorIs(t, err, requestaudit.ErrRuntimeConfigCorrupt)
	require.Equal(t, requestaudit.DefaultRuntimeConfig(), cfg)
	require.True(t, strings.Contains(logs.String(), "request audit runtime config is invalid"), logs.String())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRequestAuditConfigRepositoryReturnsDatabaseErrors(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	dbErr := errors.New("database unavailable")
	mock.ExpectQuery(regexp.QuoteMeta("SELECT value FROM settings WHERE key = $1")).
		WithArgs(requestaudit.RuntimeConfigSettingKey).
		WillReturnError(dbErr)

	repo := NewRequestAuditConfigRepository(db)
	cfg, err := repo.Load(context.Background())
	require.ErrorIs(t, err, dbErr)
	require.Equal(t, requestaudit.DefaultRuntimeConfig(), cfg)
	require.NoError(t, mock.ExpectationsWereMet())
}
