ALTER TABLE request_audit_files
    ADD COLUMN IF NOT EXISTS storage_node_id VARCHAR(191) NOT NULL DEFAULT '';
