-- Preserve the permanent inventory source group for asynchronous batch-image billing.
ALTER TABLE batch_image_jobs
    ADD COLUMN IF NOT EXISTS source_group_id BIGINT NULL;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_batch_image_jobs_source_group'
          AND conrelid = 'batch_image_jobs'::regclass
    ) THEN
        ALTER TABLE batch_image_jobs
            ADD CONSTRAINT fk_batch_image_jobs_source_group
            FOREIGN KEY (source_group_id) REFERENCES groups(id) ON DELETE RESTRICT;
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS batch_image_jobs_source_group_id_idx
    ON batch_image_jobs (source_group_id) WHERE source_group_id IS NOT NULL;

COMMENT ON COLUMN batch_image_jobs.source_group_id IS
    'Permanent source-group snapshot used for batch-image usage billing; legacy jobs may be NULL.';
