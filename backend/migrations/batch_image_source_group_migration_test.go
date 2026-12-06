package migrations

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBatchImageSourceGroupMigration(t *testing.T) {
	raw, err := FS.ReadFile("195_batch_image_source_group.sql")
	require.NoError(t, err)

	sql := string(raw)
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS source_group_id BIGINT")
	require.Contains(t, sql, "fk_batch_image_jobs_source_group")
	require.Contains(t, sql, "REFERENCES groups(id) ON DELETE RESTRICT")
	require.Contains(t, sql, "batch_image_jobs_source_group_id_idx")
}
