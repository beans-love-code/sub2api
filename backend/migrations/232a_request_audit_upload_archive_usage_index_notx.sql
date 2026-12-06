CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_request_audit_upload_jobs_local_archive_usage
    ON request_audit_upload_jobs (target_account_id)
    INCLUDE (file_size)
    WHERE local_path<>'' AND file_size>0;
