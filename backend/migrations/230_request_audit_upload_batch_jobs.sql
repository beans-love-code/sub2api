-- Add immutable batch planning metadata before enabling multi-item jobs.
SET LOCAL lock_timeout = '5s';

ALTER TABLE request_audit_upload_jobs
    ADD COLUMN IF NOT EXISTS file_count INTEGER,
    ADD COLUMN IF NOT EXISTS source_bytes BIGINT,
    ADD COLUMN IF NOT EXISTS source_date DATE,
    ADD COLUMN IF NOT EXISTS remote_dir_snapshot TEXT,
    ADD COLUMN IF NOT EXISTS archive_version INTEGER,
    ADD COLUMN IF NOT EXISTS plan_key VARCHAR(96),
    ADD COLUMN IF NOT EXISTS failure_phase VARCHAR(32);

WITH item_rollup AS (
    SELECT item.job_id,
           COUNT(*)::INTEGER AS file_count,
           COALESCE(SUM(item.source_file_size), 0)::BIGINT AS source_bytes,
           MIN((COALESCE(item.source_created_at, item.created_at) AT TIME ZONE 'UTC')::DATE) AS source_date,
           MIN(item.remote_dir) AS remote_dir_snapshot
    FROM request_audit_upload_items AS item
    WHERE item.job_id IS NOT NULL
    GROUP BY item.job_id
),
legacy_values AS (
    SELECT job.id,
           COALESCE(rollup.file_count, 0) AS file_count,
           COALESCE(rollup.source_bytes, 0) AS source_bytes,
           COALESCE(rollup.source_date, (job.created_at AT TIME ZONE 'UTC')::DATE) AS source_date,
           COALESCE(rollup.remote_dir_snapshot, '') AS remote_dir_snapshot
    FROM request_audit_upload_jobs AS job
    LEFT JOIN item_rollup AS rollup ON rollup.job_id = job.id
)
UPDATE request_audit_upload_jobs AS job
SET file_count = COALESCE(job.file_count, legacy.file_count),
    source_bytes = COALESCE(job.source_bytes, legacy.source_bytes),
    source_date = COALESCE(job.source_date, legacy.source_date),
    remote_dir_snapshot = COALESCE(job.remote_dir_snapshot, legacy.remote_dir_snapshot),
    archive_version = COALESCE(job.archive_version, 1),
    plan_key = CASE
        WHEN NULLIF(BTRIM(job.plan_key), '') IS NULL THEN 'legacy:v1:job:' || job.id::TEXT
        ELSE job.plan_key
    END,
    failure_phase = COALESCE(job.failure_phase, '')
FROM legacy_values AS legacy
WHERE job.id = legacy.id
  AND (
      job.file_count IS NULL OR job.source_bytes IS NULL OR job.source_date IS NULL
      OR job.remote_dir_snapshot IS NULL OR job.archive_version IS NULL
      OR NULLIF(BTRIM(job.plan_key), '') IS NULL OR job.failure_phase IS NULL
  );

ALTER TABLE request_audit_upload_jobs
    ALTER COLUMN file_count SET NOT NULL,
    ALTER COLUMN source_bytes SET NOT NULL,
    ALTER COLUMN source_date SET NOT NULL,
    ALTER COLUMN remote_dir_snapshot SET NOT NULL,
    ALTER COLUMN archive_version SET NOT NULL,
    ALTER COLUMN plan_key SET NOT NULL,
    ALTER COLUMN failure_phase SET DEFAULT '',
    ALTER COLUMN failure_phase SET NOT NULL;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'request_audit_upload_jobs_file_count_check'
          AND conrelid = 'request_audit_upload_jobs'::regclass
    ) THEN
        ALTER TABLE request_audit_upload_jobs
            ADD CONSTRAINT request_audit_upload_jobs_file_count_check CHECK (file_count >= 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'request_audit_upload_jobs_source_bytes_check'
          AND conrelid = 'request_audit_upload_jobs'::regclass
    ) THEN
        ALTER TABLE request_audit_upload_jobs
            ADD CONSTRAINT request_audit_upload_jobs_source_bytes_check CHECK (source_bytes >= 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'request_audit_upload_jobs_archive_version_check'
          AND conrelid = 'request_audit_upload_jobs'::regclass
    ) THEN
        ALTER TABLE request_audit_upload_jobs
            ADD CONSTRAINT request_audit_upload_jobs_archive_version_check CHECK (archive_version >= 1);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'request_audit_upload_jobs_plan_key_check'
          AND conrelid = 'request_audit_upload_jobs'::regclass
    ) THEN
        ALTER TABLE request_audit_upload_jobs
            ADD CONSTRAINT request_audit_upload_jobs_plan_key_check
            CHECK (plan_key <> '' AND plan_key = BTRIM(plan_key));
    END IF;
END $$;
