-- Enforce the runtime invariants required before archive version 2 jobs are enabled.
SET LOCAL lock_timeout = '5s';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'request_audit_upload_jobs_failure_phase_check'
          AND conrelid = 'request_audit_upload_jobs'::regclass
    ) THEN
        ALTER TABLE request_audit_upload_jobs
            ADD CONSTRAINT request_audit_upload_jobs_failure_phase_check
            CHECK (failure_phase IN ('','packaging','uploading')) NOT VALID;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'request_audit_upload_jobs_archive_v2_metadata_check'
          AND conrelid = 'request_audit_upload_jobs'::regclass
    ) THEN
        ALTER TABLE request_audit_upload_jobs
            ADD CONSTRAINT request_audit_upload_jobs_archive_v2_metadata_check
            CHECK (
                archive_version <> 2 OR (
                    file_count > 0
                    AND BTRIM(remote_dir_snapshot) <> ''
                    AND remote_dir_snapshot = BTRIM(remote_dir_snapshot)
                    AND plan_key ~ '^v2:[0-9a-f]{64}$'
                )
            ) NOT VALID;
    END IF;
END $$;
