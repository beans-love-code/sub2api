package migrations

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRequestAuditFilesMigration(t *testing.T) {
	content, err := FS.ReadFile("222_request_audit_files.sql")
	require.NoError(t, err)

	sql := strings.ToLower(strings.Join(strings.Fields(string(content)), " "))
	require.Contains(t, sql, "create table if not exists request_audit_files")

	for _, column := range []string{
		"request_id varchar(128)",
		"session_id varchar(191)",
		"user_id bigint",
		"api_key_id bigint",
		"group_id bigint",
		"account_id bigint",
		"protocol varchar(32)",
		"endpoint varchar(191)",
		"requested_model varchar(191)",
		"upstream_model varchar(191)",
		"is_stream boolean",
		"status_code integer",
		"complete boolean",
		"completion_reason varchar(64)",
		"schema_version smallint",
		"file_path varchar(768)",
		"file_size bigint",
		"sha256 char(64)",
		"created_at timestamptz",
		"node_id varchar(191)",
		"node_name varchar(191)",
		"node_ip varchar(64)",
	} {
		require.Contains(t, sql, column)
	}

	require.Contains(t, sql, "unique (file_path)")
	for _, index := range []string{
		"(created_at desc, id desc)",
		"(requested_model, created_at desc)",
		"(user_id, created_at desc)",
		"(api_key_id, created_at desc)",
		"(session_id, created_at desc)",
		"(node_id, created_at desc)",
		"(request_id)",
	} {
		require.Contains(t, sql, index)
	}

	require.NotContains(t, sql, "on delete cascade")
	require.NotContains(t, sql, "references ")
}

func TestRequestAuditSessionSourceMigration(t *testing.T) {
	content, err := FS.ReadFile("227_request_audit_session_source.sql")
	require.NoError(t, err)

	sql := strings.ToLower(strings.Join(strings.Fields(string(content)), " "))
	require.Contains(t, sql, "alter table request_audit_files")
	require.Contains(t, sql, "add column if not exists session_source varchar(64) not null default ''")
}

func TestRequestAuditStorageNodeMigration(t *testing.T) {
	content, err := FS.ReadFile("254_request_audit_storage_node.sql")
	require.NoError(t, err)

	sql := strings.ToLower(strings.Join(strings.Fields(string(content)), " "))
	require.Contains(t, sql, "add column if not exists storage_node_id varchar(191) not null default ''")
	require.Contains(t, sql, "set storage_node_id = node_id")
	require.Contains(t, sql, "where storage_node_id = ''")
	require.Contains(t, sql, "drop constraint if exists request_audit_files_file_path_key")
	require.Contains(t, sql, "unique index if not exists idx_request_audit_files_storage_node_path on request_audit_files (storage_node_id, file_path)")
}

func TestRequestAuditStorageVolumeMigration(t *testing.T) {
	content, err := FS.ReadFile("255_request_audit_storage_volume.sql")
	require.NoError(t, err)

	sql := strings.ToLower(strings.Join(strings.Fields(string(content)), " "))
	require.Contains(t, sql, "add column if not exists storage_volume_id varchar(191) not null default 'default'")
	require.Contains(t, sql, "set storage_volume_id = 'default'")
	require.Contains(t, sql, "drop index if exists idx_request_audit_files_storage_node_path")
	require.Contains(t, sql, "unique index if not exists idx_request_audit_files_storage_node_volume_path")
	require.Contains(t, sql, "on request_audit_files (storage_node_id, storage_volume_id, file_path)")
}
