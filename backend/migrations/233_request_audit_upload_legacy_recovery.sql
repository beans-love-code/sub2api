-- Requeue unfinished archive-v1 jobs so the archive-v2 planner can rebuild them.
SET LOCAL lock_timeout = '5s';

WITH recoverable_jobs AS MATERIALIZED (
    SELECT job.id
    FROM request_audit_upload_jobs AS job
    WHERE job.archive_version = 1
      AND job.status IN ('pending','packaging')
      AND (job.lease_expires_at IS NULL OR job.lease_expires_at < CLOCK_TIMESTAMP())
      AND NOT EXISTS (
          SELECT 1
          FROM request_audit_upload_items AS uploaded_item
          WHERE uploaded_item.job_id = job.id
            AND uploaded_item.status = 'uploaded'
      )
    FOR UPDATE
)
UPDATE request_audit_upload_items AS item
SET job_id = NULL,
    status = 'pending',
    attempt_count = 0,
    last_error = '',
    uploaded_at = NULL,
    updated_at = NOW()
FROM recoverable_jobs AS job
WHERE item.job_id = job.id
  AND item.status <> 'uploaded';

DELETE FROM request_audit_upload_jobs AS job
WHERE job.archive_version = 1
  AND job.status IN ('pending','packaging')
  AND (job.lease_expires_at IS NULL OR job.lease_expires_at < CLOCK_TIMESTAMP())
  AND NOT EXISTS (
      SELECT 1
      FROM request_audit_upload_items AS item
      WHERE item.job_id = job.id
  );
