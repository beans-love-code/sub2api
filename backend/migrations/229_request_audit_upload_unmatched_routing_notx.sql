CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_request_audit_upload_items_unmatched_model
    ON request_audit_upload_items (model_name, id)
    WHERE routing_status = 'unmatched';
