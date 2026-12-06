-- Preserve request-audit source metadata after retention removes the live index,
-- and track deferred cleanup of locally uploaded source files.
--
-- Maintenance requirement: stop writes to request_audit_files and
-- request_audit_upload_items while this migration runs. The source backfill and
-- foreign-key replacement scan existing rows. Fail fast instead of waiting
-- behind live traffic; retry the migration during the maintenance window.
SET LOCAL lock_timeout = '5s';

ALTER TABLE request_audit_upload_items
    ADD COLUMN IF NOT EXISTS source_audit_file_id BIGINT,
    ADD COLUMN IF NOT EXISTS source_request_id VARCHAR(128) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS source_file_path VARCHAR(768) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS source_file_size BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS source_file_sha256 CHAR(64) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS cleanup_status VARCHAR(32) NOT NULL DEFAULT 'waiting',
    ADD COLUMN IF NOT EXISTS cleanup_attempt_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS cleanup_last_error TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS cleanup_next_retry_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS cleanup_lease_owner TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS cleanup_lease_expires_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS cleaned_at TIMESTAMPTZ;

-- source_audit_file_id is the migration marker. Restricting the backfill to
-- rows without it keeps a replay from resetting cleanup progress.
UPDATE request_audit_upload_items AS item
SET source_audit_file_id = source.id,
    source_request_id = source.request_id,
    source_file_path = source.file_path,
    source_file_size = source.file_size,
    source_file_sha256 = source.sha256,
    cleanup_status = CASE
        WHEN item.status = 'uploaded' THEN 'pending'
        ELSE 'waiting'
    END
FROM request_audit_files AS source
WHERE item.audit_file_id = source.id
  AND item.source_audit_file_id IS NULL;

ALTER TABLE request_audit_upload_items
    ALTER COLUMN audit_file_id DROP NOT NULL;

ALTER TABLE request_audit_upload_items
    DROP CONSTRAINT IF EXISTS request_audit_upload_items_audit_file_id_fkey;

ALTER TABLE request_audit_upload_items
    ADD CONSTRAINT request_audit_upload_items_audit_file_id_fkey
    FOREIGN KEY (audit_file_id) REFERENCES request_audit_files(id) ON DELETE SET NULL;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'request_audit_upload_items_cleanup_status_check'
          AND conrelid = 'request_audit_upload_items'::regclass
    ) THEN
        ALTER TABLE request_audit_upload_items
            ADD CONSTRAINT request_audit_upload_items_cleanup_status_check
            CHECK (cleanup_status IN ('waiting','pending','completed'));
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'request_audit_upload_items_cleanup_attempt_check'
          AND conrelid = 'request_audit_upload_items'::regclass
    ) THEN
        ALTER TABLE request_audit_upload_items
            ADD CONSTRAINT request_audit_upload_items_cleanup_attempt_check
            CHECK (cleanup_attempt_count >= 0);
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'request_audit_upload_items_source_file_size_check'
          AND conrelid = 'request_audit_upload_items'::regclass
    ) THEN
        ALTER TABLE request_audit_upload_items
            ADD CONSTRAINT request_audit_upload_items_source_file_size_check
            CHECK (source_file_size >= 0);
    END IF;
END $$;
