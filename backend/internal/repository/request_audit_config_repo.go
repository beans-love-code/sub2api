package repository

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
)

const requestAuditConfigSelectSQL = `SELECT value FROM settings WHERE key = $1`

const requestAuditConfigUpsertSQL = `INSERT INTO settings (key, value, updated_at)
VALUES ($1, $2, NOW())
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()`

type requestAuditConfigRepository struct {
	db *sql.DB
}

// NewRequestAuditConfigRepository provides the settings-backed persistence
// boundary. The repository is intentionally separate from SnapshotStore: SQL
// is used only during startup/reload and administration updates.
func NewRequestAuditConfigRepository(db *sql.DB) requestaudit.ConfigStore {
	return &requestAuditConfigRepository{db: db}
}

func (r *requestAuditConfigRepository) Load(ctx context.Context) (requestaudit.RuntimeConfig, error) {
	defaults := requestaudit.DefaultRuntimeConfig()
	if r == nil || r.db == nil {
		return defaults, requestaudit.ErrConfigStoreUnavailable
	}
	var raw string
	if err := r.db.QueryRowContext(ctx, requestAuditConfigSelectSQL, requestaudit.RuntimeConfigSettingKey).Scan(&raw); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return defaults, nil
		}
		return defaults, err
	}
	cfg, err := requestaudit.DecodeRuntimeConfig(raw)
	if err != nil {
		slog.Error("request audit runtime config is invalid", "error", err)
		return defaults, err
	}
	return cfg, nil
}

func (r *requestAuditConfigRepository) Save(ctx context.Context, cfg requestaudit.RuntimeConfig) error {
	if r == nil || r.db == nil {
		return requestaudit.ErrConfigStoreUnavailable
	}
	raw, err := requestaudit.EncodeRuntimeConfig(cfg)
	if err != nil {
		return err
	}
	_, err = r.db.ExecContext(ctx, requestAuditConfigUpsertSQL, requestaudit.RuntimeConfigSettingKey, string(raw))
	return err
}
