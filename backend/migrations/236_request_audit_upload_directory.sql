-- Persist archive-level model and sequence metadata separately from the
-- provider block part number stored in request_audit_upload_job_parts.
SET LOCAL lock_timeout = '5s';

ALTER TABLE request_audit_upload_jobs
    ADD COLUMN IF NOT EXISTS archive_model_name TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS archive_part_no INTEGER NOT NULL DEFAULT 0;

ALTER TABLE request_audit_upload_jobs
    DROP CONSTRAINT IF EXISTS request_audit_upload_jobs_archive_part_no_check;

ALTER TABLE request_audit_upload_jobs
    ADD CONSTRAINT request_audit_upload_jobs_archive_part_no_check
    CHECK (archive_part_no >= 0) NOT VALID;

CREATE TABLE IF NOT EXISTS request_audit_upload_archive_sequences (
    target_account_id BIGINT NOT NULL REFERENCES baidu_netdisk_accounts(id) ON DELETE RESTRICT,
    model_name TEXT NOT NULL,
    source_date DATE NOT NULL,
    last_part_no INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (target_account_id, model_name, source_date),
    CONSTRAINT request_audit_upload_archive_sequences_part_check CHECK (last_part_no >= 0)
);
