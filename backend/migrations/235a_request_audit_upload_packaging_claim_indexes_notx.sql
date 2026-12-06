CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_request_audit_upload_jobs_packaging_claim_v2
    ON request_audit_upload_jobs (target_account_id, source_date, id)
    INCLUDE (status, failure_phase, archive_version, lease_expires_at, attempt_count, updated_at)
    WHERE archive_version IN (1,2)
      AND (
          status = 'packaging'
          OR status = 'pending'
          OR (status = 'failed' AND failure_phase = 'packaging')
      );

DROP INDEX CONCURRENTLY IF EXISTS idx_request_audit_upload_jobs_packaging_claim;
