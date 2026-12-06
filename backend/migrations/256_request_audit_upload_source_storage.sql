ALTER TABLE request_audit_upload_items
    ADD COLUMN IF NOT EXISTS source_storage_node_id VARCHAR(191) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS source_storage_volume_id VARCHAR(191) NOT NULL DEFAULT '';

UPDATE request_audit_upload_items AS item
SET source_storage_node_id = COALESCE(NULLIF(item.source_storage_node_id, ''), NULLIF(source.storage_node_id, ''), source.node_id, ''),
    source_storage_volume_id = COALESCE(NULLIF(item.source_storage_volume_id, ''), NULLIF(source.storage_volume_id, ''), 'default')
FROM request_audit_files AS source
WHERE item.source_audit_file_id = source.id
  AND (item.source_storage_node_id = '' OR item.source_storage_volume_id = '');
