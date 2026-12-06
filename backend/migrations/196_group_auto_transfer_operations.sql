-- Group inventory auto-transfer operation policies and batch lifecycle metadata.

CREATE TABLE IF NOT EXISTS group_auto_transfer_policies (
    id BIGSERIAL PRIMARY KEY,
    use_group_id BIGINT NOT NULL,
    end_conditions JSONB NOT NULL DEFAULT '[]'::jsonb,
    tie_window_seconds INTEGER NOT NULL DEFAULT 86400,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_group_auto_transfer_policy_use_group
        FOREIGN KEY (use_group_id) REFERENCES groups(id) ON DELETE RESTRICT,
    CONSTRAINT chk_group_auto_transfer_policy_tie_window
        CHECK (tie_window_seconds >= 0),
    CONSTRAINT uq_group_auto_transfer_policy_use_group
        UNIQUE (use_group_id)
);

ALTER TABLE group_account_transfer_batches
    ADD COLUMN IF NOT EXISTS started_at TIMESTAMPTZ;

-- Existing rows predate lifecycle tracking; their creation time is the only
-- available start-time fact, so use it as a compatible backfill.
UPDATE group_account_transfer_batches
SET started_at = created_at
WHERE started_at IS NULL;

ALTER TABLE group_account_transfer_batches
    ALTER COLUMN started_at SET DEFAULT NOW(),
    ALTER COLUMN started_at SET NOT NULL;

ALTER TABLE group_account_transfer_batches
    ADD COLUMN IF NOT EXISTS ended_at TIMESTAMPTZ;

ALTER TABLE group_account_transfer_batches
    ADD COLUMN IF NOT EXISTS lifecycle_status VARCHAR(16);

ALTER TABLE group_account_transfer_batches
    ADD COLUMN IF NOT EXISTS end_reason VARCHAR(64);

-- Lifecycle columns are nullable only during this migration. This lets a
-- repeated execution distinguish unprocessed legacy rows from live data.
WITH historical_batches AS (
    SELECT
        id,
        ROW_NUMBER() OVER (
            PARTITION BY target_group_id
            ORDER BY COALESCE(started_at, created_at) DESC, id DESC
        ) AS recency_rank,
        LEAD(COALESCE(started_at, created_at)) OVER (
            PARTITION BY target_group_id
            ORDER BY COALESCE(started_at, created_at), id
        ) AS next_started_at
    FROM group_account_transfer_batches
    WHERE lifecycle_status IS NULL
)
UPDATE group_account_transfer_batches AS batches
SET lifecycle_status = 'superseded',
    ended_at = historical_batches.next_started_at,
    end_reason = 'historical_replacement'
FROM historical_batches
WHERE batches.id = historical_batches.id
  AND historical_batches.recency_rank > 1;

UPDATE group_account_transfer_batches
SET lifecycle_status = 'active'
WHERE lifecycle_status IS NULL;

ALTER TABLE group_account_transfer_batches
    ALTER COLUMN lifecycle_status SET DEFAULT 'active',
    ALTER COLUMN lifecycle_status SET NOT NULL;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'chk_group_transfer_batch_lifecycle_status'
          AND conrelid = 'group_account_transfer_batches'::regclass
    ) THEN
        ALTER TABLE group_account_transfer_batches
            ADD CONSTRAINT chk_group_transfer_batch_lifecycle_status
            CHECK (lifecycle_status IN ('active', 'ended', 'superseded'));
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_group_auto_transfer_policy_use_group
    ON group_auto_transfer_policies(use_group_id);

CREATE INDEX IF NOT EXISTS idx_group_transfer_target_lifecycle_started
    ON group_account_transfer_batches(target_group_id, lifecycle_status, started_at DESC);

CREATE INDEX IF NOT EXISTS idx_group_transfer_source_lifecycle_started
    ON group_account_transfer_batches(source_group_id, lifecycle_status, started_at DESC);

CREATE UNIQUE INDEX IF NOT EXISTS uq_group_transfer_target_active
    ON group_account_transfer_batches(target_group_id)
    WHERE lifecycle_status = 'active';

COMMENT ON TABLE group_auto_transfer_policies IS
    'Per-use-group batch lifecycle and standby selection policy.';
COMMENT ON COLUMN group_auto_transfer_policies.end_conditions IS
    'JSON array of lifecycle end-condition identifiers.';
COMMENT ON COLUMN group_auto_transfer_policies.tie_window_seconds IS
    'Window in seconds in which equally old standby groups are randomly selected.';
COMMENT ON COLUMN group_account_transfer_batches.started_at IS
    'Time at which the transferred accounts entered the target group.';
COMMENT ON COLUMN group_account_transfer_batches.ended_at IS
    'Time at which this batch ended or was superseded; NULL while active.';
COMMENT ON COLUMN group_account_transfer_batches.lifecycle_status IS
    'Batch lifecycle: active, ended, or superseded.';
COMMENT ON COLUMN group_account_transfer_batches.end_reason IS
    'Stable machine-readable reason for ending or superseding the batch.';
