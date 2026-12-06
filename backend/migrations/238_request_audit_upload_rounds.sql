-- Persist bounded request-audit upload scans. A round snapshots the highest
-- audit file id at creation time; records written afterwards belong to a
-- later round.

CREATE TABLE IF NOT EXISTS request_audit_upload_rounds (
    id BIGSERIAL PRIMARY KEY,
    trigger VARCHAR(16) NOT NULL,
    admin_user_id BIGINT REFERENCES users(id) ON DELETE SET NULL,
    max_audit_file_id BIGINT NOT NULL DEFAULT 0,
    next_audit_file_id BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    scanned_files BIGINT NOT NULL DEFAULT 0,
    queued_files BIGINT NOT NULL DEFAULT 0,
    uploaded_files BIGINT NOT NULL DEFAULT 0,
    cleaned_files BIGINT NOT NULL DEFAULT 0,
    error_message TEXT NOT NULL DEFAULT '',
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT request_audit_upload_rounds_trigger_check
        CHECK (trigger IN ('manual','automatic')),
    CONSTRAINT request_audit_upload_rounds_status_check
        CHECK (status IN ('pending','scanning','running','completed','paused','failed')),
    CONSTRAINT request_audit_upload_rounds_max_id_check
        CHECK (max_audit_file_id >= 0),
    CONSTRAINT request_audit_upload_rounds_next_id_check
        CHECK (next_audit_file_id >= 0 AND next_audit_file_id <= max_audit_file_id),
    CONSTRAINT request_audit_upload_rounds_progress_check
        CHECK (scanned_files >= 0 AND queued_files >= 0 AND uploaded_files >= 0 AND cleaned_files >= 0)
);

CREATE INDEX IF NOT EXISTS idx_request_audit_upload_rounds_created
    ON request_audit_upload_rounds (created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_request_audit_upload_rounds_status
    ON request_audit_upload_rounds (status, id DESC);
CREATE UNIQUE INDEX IF NOT EXISTS idx_request_audit_upload_rounds_one_active
    ON request_audit_upload_rounds ((1))
    WHERE status IN ('pending','scanning','running','paused');

ALTER TABLE request_audit_upload_items
    ADD COLUMN IF NOT EXISTS round_id BIGINT REFERENCES request_audit_upload_rounds(id) ON DELETE SET NULL;
CREATE INDEX IF NOT EXISTS idx_request_audit_upload_items_round
    ON request_audit_upload_items (round_id, id);

ALTER TABLE request_audit_upload_jobs
    ADD COLUMN IF NOT EXISTS round_id BIGINT REFERENCES request_audit_upload_rounds(id) ON DELETE SET NULL;
CREATE INDEX IF NOT EXISTS idx_request_audit_upload_jobs_round
    ON request_audit_upload_jobs (round_id, id);
