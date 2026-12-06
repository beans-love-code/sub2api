-- Group inventory auto-transfer configuration, provenance snapshots, and audit history.

ALTER TABLE accounts
    ADD COLUMN IF NOT EXISTS source_group_id BIGINT NULL;

ALTER TABLE usage_logs
    ADD COLUMN IF NOT EXISTS source_group_id BIGINT NULL;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_accounts_source_group'
          AND conrelid = 'accounts'::regclass
    ) THEN
        ALTER TABLE accounts
            ADD CONSTRAINT fk_accounts_source_group
            FOREIGN KEY (source_group_id) REFERENCES groups(id) ON DELETE RESTRICT;
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_usage_logs_source_group'
          AND conrelid = 'usage_logs'::regclass
    ) THEN
        ALTER TABLE usage_logs
            ADD CONSTRAINT fk_usage_logs_source_group
            FOREIGN KEY (source_group_id) REFERENCES groups(id) ON DELETE RESTRICT;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS group_auto_transfer_bindings (
    id BIGSERIAL PRIMARY KEY,
    use_group_id BIGINT NOT NULL,
    standby_group_id BIGINT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_group_auto_transfer_use_group
        FOREIGN KEY (use_group_id) REFERENCES groups(id) ON DELETE RESTRICT,
    CONSTRAINT fk_group_auto_transfer_standby_group
        FOREIGN KEY (standby_group_id) REFERENCES groups(id) ON DELETE RESTRICT,
    CONSTRAINT chk_group_auto_transfer_distinct_groups
        CHECK (use_group_id <> standby_group_id),
    CONSTRAINT uq_group_auto_transfer_pair
        UNIQUE (use_group_id, standby_group_id),
    CONSTRAINT uq_group_auto_transfer_standby
        UNIQUE (standby_group_id)
);

CREATE TABLE IF NOT EXISTS group_account_transfer_batches (
    id BIGSERIAL PRIMARY KEY,
    source_group_id BIGINT NOT NULL,
    target_group_id BIGINT NOT NULL,
    trigger_request_id VARCHAR(64) NULL,
    trigger_reason VARCHAR(64) NOT NULL,
    account_count INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_group_transfer_batch_source_group
        FOREIGN KEY (source_group_id) REFERENCES groups(id) ON DELETE RESTRICT,
    CONSTRAINT fk_group_transfer_batch_target_group
        FOREIGN KEY (target_group_id) REFERENCES groups(id) ON DELETE RESTRICT,
    CONSTRAINT chk_group_transfer_batch_account_count
        CHECK (account_count >= 0)
);

CREATE TABLE IF NOT EXISTS group_account_transfer_items (
    batch_id BIGINT NOT NULL,
    account_id BIGINT NOT NULL,
    source_priority INTEGER NOT NULL,
    target_priority INTEGER NOT NULL,
    CONSTRAINT pk_group_account_transfer_items
        PRIMARY KEY (batch_id, account_id),
    CONSTRAINT fk_group_transfer_item_batch
        FOREIGN KEY (batch_id) REFERENCES group_account_transfer_batches(id) ON DELETE CASCADE,
    CONSTRAINT fk_group_transfer_item_account
        FOREIGN KEY (account_id) REFERENCES accounts(id) ON DELETE RESTRICT
);

CREATE INDEX IF NOT EXISTS idx_accounts_source_group_id
    ON accounts(source_group_id) WHERE source_group_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_usage_logs_source_group_created_at
    ON usage_logs(source_group_id, created_at) WHERE source_group_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_group_auto_transfer_use_group
    ON group_auto_transfer_bindings(use_group_id, enabled);

CREATE INDEX IF NOT EXISTS idx_group_transfer_target_created
    ON group_account_transfer_batches(target_group_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_group_transfer_source_created
    ON group_account_transfer_batches(source_group_id, created_at DESC);

COMMENT ON COLUMN accounts.source_group_id IS
    'Permanent source group for inventory ownership; NULL for legacy or unmanaged accounts.';
COMMENT ON COLUMN usage_logs.source_group_id IS
    'Source-group snapshot used for ownership billing; legacy rows may be NULL.';
COMMENT ON TABLE group_auto_transfer_bindings IS
    'Configured use-group to standby-group inventory relationships.';
COMMENT ON COLUMN group_auto_transfer_bindings.enabled IS
    'Whether this standby group participates in automatic transfers.';
COMMENT ON TABLE group_account_transfer_batches IS
    'Completed atomic group-account transfer batches.';
COMMENT ON COLUMN group_account_transfer_batches.trigger_request_id IS
    'Request that triggered the transfer, when available.';
COMMENT ON COLUMN group_account_transfer_batches.trigger_reason IS
    'Stable machine-readable reason for the transfer.';
COMMENT ON TABLE group_account_transfer_items IS
    'Per-account priority snapshots for a completed transfer batch.';
