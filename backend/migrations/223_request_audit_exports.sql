-- Local request-audit export tasks and tar.gz chunks. Remote upload state is
-- intentionally out of scope; Baidu Netdisk will consume these artifacts later.
CREATE TABLE IF NOT EXISTS request_audit_exports (
    id BIGSERIAL PRIMARY KEY,
    owner_id VARCHAR(255) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'queued',
    attempt BIGINT NOT NULL DEFAULT 0,
    filter_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    max_file_id BIGINT NOT NULL DEFAULT 0,
    next_file_id BIGINT NOT NULL DEFAULT 0,
    target_bytes BIGINT NOT NULL DEFAULT 67108864,
    total_files BIGINT NOT NULL DEFAULT 0,
    processed_files BIGINT NOT NULL DEFAULT 0,
    total_bytes BIGINT NOT NULL DEFAULT 0,
    processed_bytes BIGINT NOT NULL DEFAULT 0,
    chunk_count INTEGER NOT NULL DEFAULT 0,
    error_message TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    CONSTRAINT request_audit_exports_status_check CHECK (status IN ('queued','running','completed','failed','canceled','interrupted')),
    CONSTRAINT request_audit_exports_attempt_check CHECK (attempt >= 0),
    CONSTRAINT request_audit_exports_target_bytes_check CHECK (target_bytes > 0)
);

CREATE INDEX IF NOT EXISTS idx_request_audit_exports_status_created
    ON request_audit_exports (owner_id, status, created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS request_audit_export_chunks (
    id BIGSERIAL PRIMARY KEY,
    export_id BIGINT NOT NULL REFERENCES request_audit_exports(id) ON DELETE CASCADE,
    chunk_no INTEGER NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'ready',
    file_path VARCHAR(768) NOT NULL,
    file_size BIGINT NOT NULL DEFAULT 0,
    file_count BIGINT NOT NULL DEFAULT 0,
    sha256 CHAR(64) NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT request_audit_export_chunks_status_check CHECK (status IN ('ready','deleted')),
    CONSTRAINT request_audit_export_chunks_unique_no UNIQUE (export_id, chunk_no),
    CONSTRAINT request_audit_export_chunks_unique_path UNIQUE (file_path)
);

CREATE INDEX IF NOT EXISTS idx_request_audit_export_chunks_export
    ON request_audit_export_chunks (export_id, chunk_no);

-- Keep the migration forward-compatible when an earlier build created the
-- export tables before attempt fencing was added.
ALTER TABLE request_audit_exports
    ADD COLUMN IF NOT EXISTS attempt BIGINT NOT NULL DEFAULT 0;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'request_audit_exports_attempt_check'
    ) THEN
        ALTER TABLE request_audit_exports
            ADD CONSTRAINT request_audit_exports_attempt_check CHECK (attempt >= 0);
    END IF;
END $$;
