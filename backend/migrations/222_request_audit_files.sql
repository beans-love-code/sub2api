-- Request audit bodies live in local files. This table contains searchable metadata only.
CREATE TABLE IF NOT EXISTS request_audit_files (
    id BIGSERIAL PRIMARY KEY,
    request_id VARCHAR(128) NOT NULL,
    session_id VARCHAR(191) NOT NULL DEFAULT '',
    user_id BIGINT NOT NULL,
    api_key_id BIGINT NOT NULL,
    group_id BIGINT,
    account_id BIGINT,
    protocol VARCHAR(32) NOT NULL,
    endpoint VARCHAR(191) NOT NULL,
    requested_model VARCHAR(191) NOT NULL DEFAULT '',
    upstream_model VARCHAR(191) NOT NULL DEFAULT '',
    is_stream BOOLEAN NOT NULL DEFAULT FALSE,
    status_code INTEGER NOT NULL DEFAULT 0,
    complete BOOLEAN NOT NULL DEFAULT FALSE,
    completion_reason VARCHAR(64) NOT NULL DEFAULT '',
    schema_version SMALLINT NOT NULL,
    file_path VARCHAR(768) NOT NULL,
    file_size BIGINT NOT NULL,
    sha256 CHAR(64) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    node_id VARCHAR(191) NOT NULL DEFAULT '',
    node_name VARCHAR(191) NOT NULL DEFAULT '',
    node_ip VARCHAR(64) NOT NULL DEFAULT '',
    UNIQUE (file_path)
);

CREATE INDEX IF NOT EXISTS idx_request_audit_files_created
    ON request_audit_files (created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_request_audit_files_requested_model_created
    ON request_audit_files (requested_model, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_request_audit_files_user_created
    ON request_audit_files (user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_request_audit_files_api_key_created
    ON request_audit_files (api_key_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_request_audit_files_session_created
    ON request_audit_files (session_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_request_audit_files_node_created
    ON request_audit_files (node_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_request_audit_files_request_id
    ON request_audit_files (request_id);
