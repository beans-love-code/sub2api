package schema

import (
	"testing"

	"entgo.io/ent/entc/load"
	"github.com/stretchr/testify/require"
)

func TestBaiduNetdiskUploadSchemas(t *testing.T) {
	spec, err := (&load.Config{Path: "."}).Load()
	require.NoError(t, err)
	schemas := make(map[string]*load.Schema, len(spec.Schemas))
	for _, item := range spec.Schemas {
		schemas[item.Name] = item
	}

	assertSchemaFields := func(name string, fields ...string) {
		t.Helper()
		schema, ok := schemas[name]
		require.True(t, ok, "schema %s should exist", name)
		got := make(map[string]struct{}, len(schema.Fields))
		for _, field := range schema.Fields {
			got[field.Name] = struct{}{}
		}
		for _, field := range fields {
			_, ok := got[field]
			require.True(t, ok, "schema %s should include %s", name, field)
		}
	}
	assertUnique := func(name string, fields ...string) {
		t.Helper()
		schema := schemas[name]
		for _, item := range schema.Indexes {
			if !item.Unique || len(item.Fields) != len(fields) {
				continue
			}
			match := true
			for i := range fields {
				if item.Fields[i] != fields[i] {
					match = false
					break
				}
			}
			if match {
				return
			}
		}
		require.Failf(t, "missing unique index", "%s: %v", name, fields)
	}

	assertSchemaFields("BaiduNetdiskAccount", "baidu_uid", "access_token_ciphertext", "refresh_token_ciphertext", "token_version", "lease_owner")
	assertUnique("BaiduNetdiskAccount", "baidu_uid")
	assertSchemaFields("BaiduNetdiskAuthSession", "state_hash", "admin_user_id", "expires_at", "consumed_at")
	assertUnique("BaiduNetdiskAuthSession", "state_hash")
	assertSchemaFields("RequestAuditUploadModelGroup", "target_account_id", "remote_dir")
	assertSchemaFields("RequestAuditUploadGroupModel", "group_id", "model_name")
	assertUnique("RequestAuditUploadGroupModel", "model_name")
	assertSchemaFields("RequestAuditUploadItem", "audit_file_id", "status", "job_id", "target_account_id")
	assertUnique("RequestAuditUploadItem", "audit_file_id")
	assertSchemaFields("RequestAuditUploadJob", "lease_owner", "lease_expires_at", "remote_path", "sha256")
	assertSchemaFields("RequestAuditUploadJobPart", "job_id", "part_no", "part_sha256", "status")
	assertUnique("RequestAuditUploadJobPart", "job_id", "part_no")
}
