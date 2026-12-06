CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_request_audit_upload_jobs_plan_key_unique
    ON request_audit_upload_jobs (plan_key);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_request_audit_upload_items_job
    ON request_audit_upload_items (job_id);

DROP INDEX CONCURRENTLY IF EXISTS idx_request_audit_upload_items_job_unique;
