package migrations

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGroupAutoTransferOperationsMigration(t *testing.T) {
	raw, err := FS.ReadFile("196_group_auto_transfer_operations.sql")
	require.NoError(t, err)

	sql := string(raw)
	require.Contains(t, sql, "CREATE TABLE IF NOT EXISTS group_auto_transfer_policies")
	require.Contains(t, sql, "end_conditions JSONB")
	require.Contains(t, sql, "tie_window_seconds")
	require.Contains(t, sql, "UNIQUE (use_group_id)")
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS started_at")
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS ended_at")
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS lifecycle_status")
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS end_reason")
	require.Contains(t, sql, "lifecycle_status IN ('active', 'ended', 'superseded')")
	require.Contains(t, sql, "idx_group_transfer_target_lifecycle_started")
	require.Contains(t, sql, "idx_group_transfer_source_lifecycle_started")
	require.Contains(t, sql, "ROW_NUMBER() OVER")
	require.Contains(t, sql, "LEAD(COALESCE(started_at, created_at)) OVER")
	require.Contains(t, sql, "PARTITION BY target_group_id")
	require.Contains(t, sql, "ORDER BY COALESCE(started_at, created_at), id")
	require.Contains(t, sql, "lifecycle_status = 'superseded'")
	require.Contains(t, sql, "ended_at = historical_batches.next_started_at")
	require.Contains(t, sql, "end_reason = 'historical_replacement'")
	require.Contains(t, sql, "AND historical_batches.recency_rank > 1")
	require.Contains(t, sql, "SET lifecycle_status = 'active'\nWHERE lifecycle_status IS NULL")
	require.Contains(t, sql, "CREATE UNIQUE INDEX IF NOT EXISTS uq_group_transfer_target_active")
	require.Contains(t, sql, "WHERE lifecycle_status = 'active'")
}

func TestGroupAutoTransferArchivePolicyMigration(t *testing.T) {
	raw, err := FS.ReadFile("197_group_auto_transfer_archive_group.sql")
	require.NoError(t, err)

	sql := string(raw)
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS archive_group_id")
	require.Contains(t, sql, "fk_group_auto_transfer_policy_archive_group")
	require.Contains(t, sql, "REFERENCES groups(id) ON DELETE RESTRICT")
	require.Contains(t, sql, "idx_group_auto_transfer_policy_archive_group")
	require.Contains(t, sql, "group_auto_transfer_policies.archive_group_id")
}
