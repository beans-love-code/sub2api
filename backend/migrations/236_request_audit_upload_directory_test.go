package migrations

import (
	"strings"
	"testing"
)

func TestBaiduNetdiskUploadDirectoryMigrationContract(t *testing.T) {
	for name, required := range map[string][]string{
		"236_request_audit_upload_directory.sql": {
			"ADD COLUMN IF NOT EXISTS archive_model_name",
			"ADD COLUMN IF NOT EXISTS archive_part_no",
			"CREATE TABLE IF NOT EXISTS request_audit_upload_archive_sequences",
			"PRIMARY KEY (target_account_id, model_name, source_date)",
		},
		"236a_request_audit_upload_directory_indexes_notx.sql": {
			"CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_request_audit_upload_jobs_archive_path_unique",
			"archive_part_no > 0",
		},
	} {
		content, err := FS.ReadFile(name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		for _, fragment := range required {
			if !strings.Contains(string(content), fragment) {
				t.Errorf("%s does not contain %q", name, fragment)
			}
		}
	}
}
