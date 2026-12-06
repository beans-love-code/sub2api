-- Validate the v2 runtime checks after their creation transaction has committed.
-- This avoids retaining the creation transaction's ACCESS EXCLUSIVE lock during table scans.
SET LOCAL lock_timeout = '5s';

ALTER TABLE request_audit_upload_jobs VALIDATE CONSTRAINT request_audit_upload_jobs_failure_phase_check;

ALTER TABLE request_audit_upload_jobs VALIDATE CONSTRAINT request_audit_upload_jobs_archive_v2_metadata_check;
