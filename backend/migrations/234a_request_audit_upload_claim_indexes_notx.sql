CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_request_audit_upload_jobs_upload_claim_v2
    ON request_audit_upload_jobs (target_account_id, source_date, id)
    INCLUDE (status, failure_phase, archive_version, lease_expires_at, attempt_count, updated_at)
    WHERE status IN ('ready','uploading')
       OR (status = 'failed' AND (failure_phase = 'uploading' OR (archive_version = 1 AND failure_phase = '')));

DROP INDEX CONCURRENTLY IF EXISTS idx_request_audit_upload_jobs_upload_claim;
