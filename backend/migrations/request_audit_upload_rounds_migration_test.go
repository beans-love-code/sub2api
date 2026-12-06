package migrations

import (
	"strings"
	"testing"
)

func TestRequestAuditUploadRoundsMigrationDefinesBoundedActiveRound(t *testing.T) {
	raw, err := FS.ReadFile("238_request_audit_upload_rounds.sql")
	if err != nil {
		t.Fatalf("read migration: %v", err)
	}
	sql := string(raw)
	for _, fragment := range []string{
		"CREATE TABLE IF NOT EXISTS request_audit_upload_rounds",
		"max_audit_file_id BIGINT NOT NULL",
		"next_audit_file_id BIGINT NOT NULL",
		"trigger IN ('manual','automatic')",
		"WHERE status IN ('pending','scanning','running','paused')",
		"ADD COLUMN IF NOT EXISTS round_id BIGINT REFERENCES request_audit_upload_rounds",
	} {
		if !strings.Contains(sql, fragment) {
			t.Fatalf("migration missing %q", fragment)
		}
	}
}
