package migrations

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGroupInventoryAutoTransferMigration(t *testing.T) {
	raw, err := FS.ReadFile("194_group_inventory_auto_transfer.sql")
	require.NoError(t, err)

	sql := string(raw)
	require.Contains(t, sql, "CREATE TABLE IF NOT EXISTS group_auto_transfer_bindings")
	require.Contains(t, sql, "UNIQUE (standby_group_id)")
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS source_group_id BIGINT")
	require.Contains(t, sql, "CREATE TABLE IF NOT EXISTS group_account_transfer_batches")
	require.Contains(t, sql, "CREATE TABLE IF NOT EXISTS group_account_transfer_items")
	require.Contains(t, sql, "ON DELETE RESTRICT")
}
