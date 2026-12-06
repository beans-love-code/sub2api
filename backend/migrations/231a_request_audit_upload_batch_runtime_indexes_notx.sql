CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_request_audit_upload_items_batch_seed
    ON request_audit_upload_items (target_account_id, source_created_at, source_audit_file_id, id)
    WHERE routing_status = 'routed' AND status = 'pending' AND job_id IS NULL;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_request_audit_upload_items_batch_group
    ON request_audit_upload_items (target_account_id, model_group_id, MD5(remote_dir), source_created_at, source_audit_file_id, id)
    WHERE routing_status = 'routed' AND status = 'pending' AND job_id IS NULL;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_request_audit_upload_jobs_packaging_claim
    ON request_audit_upload_jobs (target_account_id, source_date, id)
    INCLUDE (status, failure_phase, lease_expires_at, attempt_count)
    WHERE archive_version = 2 AND (status = 'packaging' OR (status = 'failed' AND failure_phase = 'packaging'));

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_request_audit_upload_jobs_upload_claim
    ON request_audit_upload_jobs (target_account_id, source_date, id)
    INCLUDE (status, failure_phase, lease_expires_at, attempt_count)
    WHERE status IN ('ready','uploading') OR (status = 'failed' AND failure_phase = 'uploading');
