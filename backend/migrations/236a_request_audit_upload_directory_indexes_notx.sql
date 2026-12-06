CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_request_audit_upload_jobs_archive_path_unique
    ON request_audit_upload_jobs (target_account_id, source_date, archive_model_name, archive_part_no)
    WHERE archive_part_no > 0 AND source_date IS NOT NULL AND archive_model_name <> '';
