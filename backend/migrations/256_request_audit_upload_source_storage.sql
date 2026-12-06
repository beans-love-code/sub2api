ALTER TABLE request_audit_upload_items
    ADD COLUMN IF NOT EXISTS source_storage_node_id VARCHAR(191) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS source_storage_volume_id VARCHAR(191) NOT NULL DEFAULT '';
