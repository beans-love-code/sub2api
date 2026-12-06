package migrations

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRequestAuditExportsMigrationContract(t *testing.T) {
	raw, err := FS.ReadFile("223_request_audit_exports.sql")
	require.NoError(t, err)
	sql := strings.ToLower(string(raw))
	for _, fragment := range []string{
		"create table if not exists request_audit_exports",
		"create table if not exists request_audit_export_chunks",
		"filter_json",
		"owner_id",
		"max_file_id",
		"next_file_id",
		"chunk_count",
		"request_audit_exports_status_check",
		"request_audit_export_chunks_status_check",
		"unique (export_id, chunk_no)",
		"unique (file_path)",
		"on delete cascade",
	} {
		require.Contains(t, sql, fragment)
	}
}
