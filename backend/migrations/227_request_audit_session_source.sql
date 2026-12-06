ALTER TABLE request_audit_files
    ADD COLUMN IF NOT EXISTS session_source VARCHAR(64) NOT NULL DEFAULT '';
