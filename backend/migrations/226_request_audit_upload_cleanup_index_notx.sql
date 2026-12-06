-- Cleanup claims filter pending rows by retry/lease due time and process them
-- in id order. Keep id first so ORDER BY id LIMIT batches can use the index;
-- retry and lease timestamps remain available for due-row filtering.
-- Drop first so a retry repairs an invalid or stale same-name index left by an
-- interrupted pre-release migration attempt.
DROP INDEX CONCURRENTLY IF EXISTS idx_request_audit_upload_items_cleanup_scan;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_request_audit_upload_items_cleanup_scan
    ON request_audit_upload_items (
        id,
        cleanup_next_retry_at,
        cleanup_lease_expires_at
    )
    WHERE cleanup_status = 'pending';
