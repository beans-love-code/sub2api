-- Archive group support for automatic transfer batch rotation.

ALTER TABLE group_auto_transfer_policies
    ADD COLUMN IF NOT EXISTS archive_group_id BIGINT;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_group_auto_transfer_policy_archive_group'
          AND conrelid = 'group_auto_transfer_policies'::regclass
    ) THEN
        ALTER TABLE group_auto_transfer_policies
            ADD CONSTRAINT fk_group_auto_transfer_policy_archive_group
            FOREIGN KEY (archive_group_id) REFERENCES groups(id) ON DELETE RESTRICT;
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_group_auto_transfer_policy_archive_group
    ON group_auto_transfer_policies(archive_group_id);

COMMENT ON COLUMN group_auto_transfer_policies.archive_group_id IS
    'Optional group that receives previous use-group accounts when a new automatic transfer batch starts.';
