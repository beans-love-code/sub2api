ALTER TABLE request_audit_files
    ADD COLUMN IF NOT EXISTS storage_node_id VARCHAR(191) NOT NULL DEFAULT '';

UPDATE request_audit_files
SET storage_node_id = node_id
WHERE storage_node_id = '';

ALTER TABLE request_audit_files
    DROP CONSTRAINT IF EXISTS request_audit_files_file_path_key;

CREATE UNIQUE INDEX IF NOT EXISTS idx_request_audit_files_storage_node_path
    ON request_audit_files (storage_node_id, file_path);
