ALTER TABLE request_audit_files
    ADD COLUMN IF NOT EXISTS storage_volume_id VARCHAR(191) NOT NULL DEFAULT 'default';

UPDATE request_audit_files
SET storage_volume_id = 'default'
WHERE storage_volume_id = '';

DROP INDEX IF EXISTS idx_request_audit_files_storage_node_path;

CREATE UNIQUE INDEX IF NOT EXISTS idx_request_audit_files_storage_node_volume_path
    ON request_audit_files (storage_node_id, storage_volume_id, file_path);
