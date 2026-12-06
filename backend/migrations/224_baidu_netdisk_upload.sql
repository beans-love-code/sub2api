-- Multi-account Baidu Netdisk upload ledger for request-audit files.
-- OAuth tokens reach this schema only after domain-separated AES-GCM encryption.

CREATE TABLE IF NOT EXISTS baidu_netdisk_accounts (
    id BIGSERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL DEFAULT '',
    baidu_uid VARCHAR(255) NOT NULL,
    display_name TEXT NOT NULL DEFAULT '',
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    auth_status VARCHAR(32) NOT NULL DEFAULT 'unauthorized',
    access_token_ciphertext TEXT,
    refresh_token_ciphertext TEXT,
    token_expires_at TIMESTAMPTZ,
    token_version BIGINT NOT NULL DEFAULT 0,
    scope TEXT NOT NULL DEFAULT '',
    remote_root TEXT NOT NULL DEFAULT '/apps/sub2api',
    quota_total BIGINT NOT NULL DEFAULT 0,
    quota_used BIGINT NOT NULL DEFAULT 0,
    last_verified_at TIMESTAMPTZ,
    last_error TEXT NOT NULL DEFAULT '',
    lease_owner TEXT NOT NULL DEFAULT '',
    lease_expires_at TIMESTAMPTZ,
    version BIGINT NOT NULL DEFAULT 0,
    disabled_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT baidu_netdisk_accounts_unique_uid UNIQUE (baidu_uid),
    CONSTRAINT baidu_netdisk_accounts_auth_status_check
        CHECK (auth_status IN ('unauthorized','authorized','reauth_required','error')),
    CONSTRAINT baidu_netdisk_accounts_token_version_check CHECK (token_version >= 0),
    CONSTRAINT baidu_netdisk_accounts_version_check CHECK (version >= 0),
    CONSTRAINT baidu_netdisk_accounts_quota_check CHECK (quota_total >= 0 AND quota_used >= 0)
);

CREATE INDEX IF NOT EXISTS idx_baidu_netdisk_accounts_enabled_auth
    ON baidu_netdisk_accounts (enabled, auth_status, id);
CREATE INDEX IF NOT EXISTS idx_baidu_netdisk_accounts_lease
    ON baidu_netdisk_accounts (lease_expires_at);

CREATE TABLE IF NOT EXISTS baidu_netdisk_auth_sessions (
    id BIGSERIAL PRIMARY KEY,
    state_hash VARCHAR(128) NOT NULL,
    admin_user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    account_id BIGINT REFERENCES baidu_netdisk_accounts(id) ON DELETE SET NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    consumed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT baidu_netdisk_auth_sessions_unique_state UNIQUE (state_hash)
);

CREATE INDEX IF NOT EXISTS idx_baidu_netdisk_auth_sessions_admin_expiry
    ON baidu_netdisk_auth_sessions (admin_user_id, expires_at);
CREATE INDEX IF NOT EXISTS idx_baidu_netdisk_auth_sessions_expiry
    ON baidu_netdisk_auth_sessions (expires_at);

CREATE TABLE IF NOT EXISTS request_audit_upload_model_groups (
    id BIGSERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    target_account_id BIGINT NOT NULL REFERENCES baidu_netdisk_accounts(id) ON DELETE RESTRICT,
    remote_dir TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT request_audit_upload_model_groups_unique_name UNIQUE (name)
);

CREATE INDEX IF NOT EXISTS idx_request_audit_upload_model_groups_account
    ON request_audit_upload_model_groups (target_account_id, enabled, id);

CREATE TABLE IF NOT EXISTS request_audit_upload_group_models (
    id BIGSERIAL PRIMARY KEY,
    group_id BIGINT NOT NULL REFERENCES request_audit_upload_model_groups(id) ON DELETE CASCADE,
    model_name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT request_audit_upload_group_models_unique_model UNIQUE (model_name),
    CONSTRAINT request_audit_upload_group_models_unique_membership UNIQUE (group_id, model_name)
);

CREATE TABLE IF NOT EXISTS request_audit_upload_jobs (
    id BIGSERIAL PRIMARY KEY,
    target_account_id BIGINT NOT NULL REFERENCES baidu_netdisk_accounts(id) ON DELETE RESTRICT,
    model_group_id BIGINT REFERENCES request_audit_upload_model_groups(id) ON DELETE RESTRICT,
    local_path TEXT NOT NULL DEFAULT '',
    file_size BIGINT NOT NULL DEFAULT 0,
    sha256 VARCHAR(64) NOT NULL DEFAULT '',
    remote_path TEXT NOT NULL DEFAULT '',
    baidu_upload_id TEXT NOT NULL DEFAULT '',
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    lease_owner TEXT NOT NULL DEFAULT '',
    lease_expires_at TIMESTAMPTZ,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    CONSTRAINT request_audit_upload_jobs_status_check
        CHECK (status IN ('pending','packaging','ready','uploading','completed','paused','failed')),
    CONSTRAINT request_audit_upload_jobs_file_size_check CHECK (file_size >= 0),
    CONSTRAINT request_audit_upload_jobs_attempt_check CHECK (attempt_count >= 0)
);

CREATE INDEX IF NOT EXISTS idx_request_audit_upload_jobs_account_status
    ON request_audit_upload_jobs (target_account_id, status, id);
CREATE INDEX IF NOT EXISTS idx_request_audit_upload_jobs_lease
    ON request_audit_upload_jobs (lease_expires_at);
CREATE INDEX IF NOT EXISTS idx_request_audit_upload_jobs_remote_path
    ON request_audit_upload_jobs (remote_path);

CREATE TABLE IF NOT EXISTS request_audit_upload_items (
    id BIGSERIAL PRIMARY KEY,
    audit_file_id BIGINT NOT NULL REFERENCES request_audit_files(id) ON DELETE RESTRICT,
    model_name TEXT NOT NULL,
    model_group_id BIGINT REFERENCES request_audit_upload_model_groups(id) ON DELETE RESTRICT,
    target_account_id BIGINT REFERENCES baidu_netdisk_accounts(id) ON DELETE RESTRICT,
    remote_dir TEXT NOT NULL DEFAULT '',
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    job_id BIGINT REFERENCES request_audit_upload_jobs(id) ON DELETE SET NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    uploaded_at TIMESTAMPTZ,
    CONSTRAINT request_audit_upload_items_unique_audit_file UNIQUE (audit_file_id),
    CONSTRAINT request_audit_upload_items_status_check
        CHECK (status IN ('pending','packaged','uploaded','paused','failed','skipped_unmatched')),
    CONSTRAINT request_audit_upload_items_attempt_check CHECK (attempt_count >= 0)
);

CREATE INDEX IF NOT EXISTS idx_request_audit_upload_items_account_status
    ON request_audit_upload_items (target_account_id, status, id);
CREATE INDEX IF NOT EXISTS idx_request_audit_upload_items_job
    ON request_audit_upload_items (job_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_request_audit_upload_items_job_unique
    ON request_audit_upload_items (job_id)
    WHERE job_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS request_audit_upload_job_parts (
    id BIGSERIAL PRIMARY KEY,
    job_id BIGINT NOT NULL REFERENCES request_audit_upload_jobs(id) ON DELETE CASCADE,
    part_no INTEGER NOT NULL,
    part_sha256 VARCHAR(64) NOT NULL DEFAULT '',
    part_size BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    remote_block_id TEXT NOT NULL DEFAULT '',
    attempt_count INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT request_audit_upload_job_parts_unique_part UNIQUE (job_id, part_no),
    CONSTRAINT request_audit_upload_job_parts_status_check
        CHECK (status IN ('pending','uploading','uploaded','failed')),
    CONSTRAINT request_audit_upload_job_parts_part_no_check CHECK (part_no >= 0),
    CONSTRAINT request_audit_upload_job_parts_size_check CHECK (part_size >= 0),
    CONSTRAINT request_audit_upload_job_parts_attempt_check CHECK (attempt_count >= 0)
);

CREATE INDEX IF NOT EXISTS idx_request_audit_upload_job_parts_status
    ON request_audit_upload_job_parts (job_id, status, part_no);

CREATE TABLE IF NOT EXISTS request_audit_upload_scan_state (
    id SMALLINT PRIMARY KEY DEFAULT 1,
    cursor BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT request_audit_upload_scan_state_singleton CHECK (id = 1),
    CONSTRAINT request_audit_upload_scan_state_cursor_check CHECK (cursor >= 0)
);

INSERT INTO request_audit_upload_scan_state (id, cursor)
VALUES (1, 0)
ON CONFLICT (id) DO NOTHING;
