ALTER TABLE request_audit_files
    ADD COLUMN IF NOT EXISTS storage_volume_id VARCHAR(191) NOT NULL DEFAULT 'default';
