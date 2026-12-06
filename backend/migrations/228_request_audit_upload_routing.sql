-- Persist allocation routing decisions and retain source identity after the
-- live request-audit index is removed by retention.
SET LOCAL lock_timeout = '5s';

ALTER TABLE request_audit_upload_items
    ADD COLUMN IF NOT EXISTS routing_status VARCHAR(32) NOT NULL DEFAULT 'routed',
    ADD COLUMN IF NOT EXISTS routing_attempt_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS routing_last_error TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS routing_next_retry_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS source_created_at TIMESTAMPTZ;

UPDATE request_audit_upload_items AS item
SET source_audit_file_id = COALESCE(item.source_audit_file_id, source.id),
    source_created_at = COALESCE(item.source_created_at, source.created_at)
FROM request_audit_files AS source
WHERE item.audit_file_id = source.id
  AND (item.source_audit_file_id IS NULL OR item.source_created_at IS NULL);

UPDATE request_audit_upload_items
SET routing_status = 'unmatched',
    status = 'pending',
    model_group_id = NULL,
    target_account_id = NULL,
    remote_dir = ''
WHERE status = 'skipped_unmatched';

ALTER TABLE request_audit_upload_items
    DROP CONSTRAINT IF EXISTS request_audit_upload_items_status_check;

ALTER TABLE request_audit_upload_items
    ADD CONSTRAINT request_audit_upload_items_status_check
    CHECK (status IN ('pending','packaged','uploaded','paused','failed'));

ALTER TABLE request_audit_upload_items
    DROP CONSTRAINT IF EXISTS request_audit_upload_items_routing_status_check,
    DROP CONSTRAINT IF EXISTS request_audit_upload_items_routing_attempt_check;

ALTER TABLE request_audit_upload_items
    ADD CONSTRAINT request_audit_upload_items_routing_status_check
        CHECK (routing_status IN ('routed','unmatched')),
    ADD CONSTRAINT request_audit_upload_items_routing_attempt_check
        CHECK (routing_attempt_count >= 0);

CREATE UNIQUE INDEX IF NOT EXISTS idx_request_audit_upload_items_source_audit_file_unique
    ON request_audit_upload_items (source_audit_file_id)
    WHERE source_audit_file_id IS NOT NULL;
