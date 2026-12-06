package migrations

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBaiduNetdiskUploadMigrationContract(t *testing.T) {
	raw, err := FS.ReadFile("224_baidu_netdisk_upload.sql")
	require.NoError(t, err)
	sql := strings.ToLower(string(raw))
	for _, fragment := range []string{
		"create table if not exists baidu_netdisk_accounts",
		"baidu_uid",
		"unique (baidu_uid)",
		"create table if not exists baidu_netdisk_auth_sessions",
		"unique (state_hash)",
		"create table if not exists request_audit_upload_model_groups",
		"create table if not exists request_audit_upload_group_models",
		"unique (model_name)",
		"create table if not exists request_audit_upload_items",
		"unique (audit_file_id)",
		"create table if not exists request_audit_upload_jobs",
		"create table if not exists request_audit_upload_job_parts",
		"create unique index if not exists idx_request_audit_upload_items_job_unique",
		"create table if not exists request_audit_upload_scan_state",
		"request_audit_upload_scan_state_singleton",
		"insert into request_audit_upload_scan_state",
		"unique (job_id, part_no)",
		"request_audit_upload_items_status_check",
		"request_audit_upload_jobs_status_check",
		"request_audit_upload_job_parts_status_check",
		"references request_audit_files(id)",
		"on delete restrict",
	} {
		require.Contains(t, sql, fragment)
	}
}

func TestRequestAuditUploadCleanupMigrationContract(t *testing.T) {
	raw, err := FS.ReadFile("225_request_audit_upload_cleanup.sql")
	require.NoError(t, err)
	sql := strings.ToLower(string(raw))
	for _, fragment := range []string{
		"set local lock_timeout = '5s'",
		"add column if not exists source_audit_file_id bigint",
		"add column if not exists source_request_id varchar(128)",
		"add column if not exists source_file_path varchar(768)",
		"add column if not exists source_file_size bigint",
		"add column if not exists source_file_sha256 char(64)",
		"add column if not exists cleanup_status varchar(32) not null default 'waiting'",
		"add column if not exists cleanup_attempt_count integer not null default 0",
		"add column if not exists cleanup_last_error text not null default ''",
		"add column if not exists cleanup_next_retry_at timestamptz",
		"add column if not exists cleanup_lease_owner text not null default ''",
		"add column if not exists cleanup_lease_expires_at timestamptz",
		"add column if not exists cleaned_at timestamptz",
		"update request_audit_upload_items as item",
		"from request_audit_files as source",
		"item.source_audit_file_id is null",
		"when item.status = 'uploaded' then 'pending'",
		"else 'waiting'",
		"alter column audit_file_id drop not null",
		"on delete set null",
		"request_audit_upload_items_cleanup_status_check",
		"cleanup_status in ('waiting','pending','completed')",
		"request_audit_upload_items_cleanup_attempt_check",
		"cleanup_attempt_count >= 0",
		"request_audit_upload_items_source_file_size_check",
		"source_file_size >= 0",
	} {
		require.Contains(t, sql, fragment)
	}
	require.NotContains(t, sql, "create index")

	indexRaw, err := FS.ReadFile("226_request_audit_upload_cleanup_index_notx.sql")
	require.NoError(t, err)
	indexSQL := strings.ToLower(string(indexRaw))
	for _, fragment := range []string{
		"drop index concurrently if exists idx_request_audit_upload_items_cleanup_scan",
		"create index concurrently if not exists idx_request_audit_upload_items_cleanup_scan",
		"id,",
		"cleanup_next_retry_at,",
		"cleanup_lease_expires_at",
		"where cleanup_status = 'pending'",
	} {
		require.Contains(t, indexSQL, fragment)
	}
}

func TestRequestAuditUploadSourceStorageMigrationContract(t *testing.T) {
	raw, err := FS.ReadFile("256_request_audit_upload_source_storage.sql")
	require.NoError(t, err)
	sql := strings.ToLower(strings.Join(strings.Fields(string(raw)), " "))
	for _, fragment := range []string{
		"add column if not exists source_storage_node_id varchar(191) not null default ''",
		"add column if not exists source_storage_volume_id varchar(191) not null default ''",
		"update request_audit_upload_items as item",
		"from request_audit_files as source",
		"nullif(source.storage_node_id, '')",
		"nullif(source.storage_volume_id, '')",
		"item.source_audit_file_id = source.id",
	} {
		require.Contains(t, sql, fragment)
	}
}

func TestRequestAuditUploadRoutingMigrationContract(t *testing.T) {
	raw, err := FS.ReadFile("228_request_audit_upload_routing.sql")
	require.NoError(t, err)
	sql := strings.ToLower(string(raw))
	for _, fragment := range []string{
		"add column if not exists routing_status varchar(32) not null default 'routed'",
		"add column if not exists routing_attempt_count integer not null default 0",
		"add column if not exists routing_last_error text not null default ''",
		"add column if not exists routing_next_retry_at timestamptz",
		"add column if not exists source_created_at timestamptz",
		"set source_audit_file_id = coalesce(item.source_audit_file_id, source.id)",
		"source_created_at = coalesce(item.source_created_at, source.created_at)",
		"item.source_audit_file_id is null or item.source_created_at is null",
		"set routing_status = 'unmatched'",
		"status = 'pending'",
		"where status = 'skipped_unmatched'",
		"routing_status in ('routed','unmatched')",
		"routing_attempt_count >= 0",
		"create unique index if not exists idx_request_audit_upload_items_source_audit_file_unique",
		"where source_audit_file_id is not null",
	} {
		require.Contains(t, sql, fragment)
	}
	require.NotContains(t, sql, "foreign key (source_audit_file_id)")
	require.NotContains(t, sql, "references request_audit_files(id)")
}

func TestRequestAuditUploadUnmatchedRoutingMigrationContract(t *testing.T) {
	raw, err := FS.ReadFile("229_request_audit_upload_unmatched_routing_notx.sql")
	require.NoError(t, err)
	sql := strings.ToLower(string(raw))
	for _, fragment := range []string{
		"create index concurrently if not exists idx_request_audit_upload_items_unmatched_model",
		"on request_audit_upload_items (model_name, id)",
		"where routing_status = 'unmatched'",
	} {
		require.Contains(t, sql, fragment)
	}
	require.NotContains(t, sql, "set local")
	_, err = FS.ReadFile("229_request_audit_upload_unmatched_routing.sql")
	require.Error(t, err)
}

func TestRequestAuditUploadBatchJobsMigrationContract(t *testing.T) {
	raw, err := FS.ReadFile("230_request_audit_upload_batch_jobs.sql")
	require.NoError(t, err)
	sql := strings.ToLower(string(raw))
	for _, fragment := range []string{
		"set local lock_timeout = '5s'",
		"add column if not exists file_count integer",
		"add column if not exists source_bytes bigint",
		"add column if not exists source_date date",
		"add column if not exists remote_dir_snapshot text",
		"add column if not exists archive_version integer",
		"add column if not exists plan_key varchar(96)",
		"add column if not exists failure_phase varchar(32)",
		"at time zone 'utc'",
		"legacy:v1:job:",
		"alter column plan_key set not null",
		"request_audit_upload_jobs_file_count_check",
		"file_count >= 0",
		"request_audit_upload_jobs_source_bytes_check",
		"source_bytes >= 0",
		"request_audit_upload_jobs_archive_version_check",
		"archive_version >= 1",
		"request_audit_upload_jobs_plan_key_check",
	} {
		require.Contains(t, sql, fragment)
	}
	require.NotContains(t, sql, "concurrently")

	indexRaw, err := FS.ReadFile("230a_request_audit_upload_batch_jobs_indexes_notx.sql")
	require.NoError(t, err)
	indexSQL := strings.ToLower(string(indexRaw))
	for _, fragment := range []string{
		"create unique index concurrently if not exists idx_request_audit_upload_jobs_plan_key_unique",
		"on request_audit_upload_jobs (plan_key)",
		"create index concurrently if not exists idx_request_audit_upload_items_job",
		"on request_audit_upload_items (job_id)",
		"drop index concurrently if exists idx_request_audit_upload_items_job_unique",
	} {
		require.Contains(t, indexSQL, fragment)
	}
	require.NotContains(t, indexSQL, "set local")
}

func TestRequestAuditUploadBatchRuntimeMigrationContract(t *testing.T) {
	raw, err := FS.ReadFile("231_request_audit_upload_batch_runtime.sql")
	require.NoError(t, err)
	sql := strings.ToLower(string(raw))
	for _, fragment := range []string{
		"set local lock_timeout = '5s'",
		"request_audit_upload_jobs_failure_phase_check",
		"failure_phase in ('','packaging','uploading')",
		"request_audit_upload_jobs_archive_v2_metadata_check",
		"archive_version <> 2",
		"file_count > 0",
		"btrim(remote_dir_snapshot) <> ''",
		"remote_dir_snapshot = btrim(remote_dir_snapshot)",
		"plan_key ~ '^v2:[0-9a-f]{64}$'",
	} {
		require.Contains(t, sql, fragment)
	}
	require.Equal(t, 2, strings.Count(sql, "not valid"))
	require.NotContains(t, sql, "validate constraint")
	require.NotContains(t, sql, "plan_key ~ '^[0-9a-f]{64}$'")
	require.NotContains(t, sql, "concurrently")

	indexRaw, err := FS.ReadFile("231a_request_audit_upload_batch_runtime_indexes_notx.sql")
	require.NoError(t, err)
	indexSQL := strings.ToLower(string(indexRaw))
	for _, fragment := range []string{
		"create index concurrently if not exists idx_request_audit_upload_items_batch_seed",
		"on request_audit_upload_items (target_account_id, source_created_at, source_audit_file_id, id)",
		"create index concurrently if not exists idx_request_audit_upload_items_batch_group",
		"on request_audit_upload_items (target_account_id, model_group_id, md5(remote_dir), source_created_at, source_audit_file_id, id)",
		"where routing_status = 'routed' and status = 'pending' and job_id is null",
		"create index concurrently if not exists idx_request_audit_upload_jobs_packaging_claim",
		"on request_audit_upload_jobs (target_account_id, source_date, id)",
		"include (status, failure_phase, lease_expires_at, attempt_count)",
		"where archive_version = 2 and (status = 'packaging' or (status = 'failed' and failure_phase = 'packaging'))",
		"create index concurrently if not exists idx_request_audit_upload_jobs_upload_claim",
		"on request_audit_upload_jobs (target_account_id, source_date, id)",
		"where status in ('ready','uploading') or (status = 'failed' and failure_phase = 'uploading')",
	} {
		require.Contains(t, indexSQL, fragment)
	}
	require.Equal(t, 2, strings.Count(indexSQL, "include (status, failure_phase, lease_expires_at, attempt_count)"))
	require.NotContains(t, indexSQL, "on request_audit_upload_jobs (target_account_id, id)")
	require.NotContains(t, indexSQL, "on request_audit_upload_jobs (target_account_id, status, failure_phase")
	require.NotContains(t, indexSQL, "set local")

	validateRaw, err := FS.ReadFile("231b_request_audit_upload_batch_runtime_validate.sql")
	require.NoError(t, err)
	validateSQL := strings.ToLower(string(validateRaw))
	for _, fragment := range []string{
		"set local lock_timeout = '5s'",
		"alter table request_audit_upload_jobs validate constraint request_audit_upload_jobs_failure_phase_check",
		"alter table request_audit_upload_jobs validate constraint request_audit_upload_jobs_archive_v2_metadata_check",
	} {
		require.Contains(t, validateSQL, fragment)
	}
	require.NotContains(t, validateSQL, "add constraint")
	require.NotContains(t, validateSQL, "not valid")
}

func TestRequestAuditUploadArchiveUsageIndexMigrationContract(t *testing.T) {
	raw, err := FS.ReadFile("232a_request_audit_upload_archive_usage_index_notx.sql")
	require.NoError(t, err)
	sql := strings.ToLower(string(raw))
	for _, fragment := range []string{
		"create index concurrently if not exists idx_request_audit_upload_jobs_local_archive_usage",
		"on request_audit_upload_jobs (target_account_id)",
		"include (file_size)",
		"where local_path<>'' and file_size>0",
	} {
		require.Contains(t, sql, fragment)
	}
	require.NotContains(t, sql, "set local")
	require.NotContains(t, sql, "drop index")
}

func TestRequestAuditUploadLegacyRecoveryMigrationContract(t *testing.T) {
	raw, err := FS.ReadFile("233_request_audit_upload_legacy_recovery.sql")
	require.NoError(t, err)
	sql := strings.ToLower(string(raw))
	for _, fragment := range []string{
		"set local lock_timeout = '5s'",
		"archive_version = 1",
		"status in ('pending','packaging')",
		"job.lease_expires_at is null or job.lease_expires_at < clock_timestamp()",
		"status <> 'uploaded'",
		"set job_id = null",
		"status = 'pending'",
		"attempt_count = 0",
		"delete from request_audit_upload_jobs",
	} {
		require.Contains(t, sql, fragment)
	}
	require.NotContains(t, sql, "concurrently")
}

func TestRequestAuditUploadClaimIndexMigrationContract(t *testing.T) {
	raw, err := FS.ReadFile("234a_request_audit_upload_claim_indexes_notx.sql")
	require.NoError(t, err)
	sql := strings.ToLower(string(raw))
	for _, fragment := range []string{
		"create index concurrently if not exists idx_request_audit_upload_jobs_upload_claim_v2",
		"on request_audit_upload_jobs (target_account_id, source_date, id)",
		"status in ('ready','uploading')",
		"archive_version = 1 and failure_phase = ''",
		"drop index concurrently if exists idx_request_audit_upload_jobs_upload_claim",
	} {
		require.Contains(t, sql, fragment)
	}
	require.NotContains(t, sql, "set local")
}

func TestRequestAuditUploadPackagingClaimCompatibilityIndexMigrationContract(t *testing.T) {
	raw, err := FS.ReadFile("235a_request_audit_upload_packaging_claim_indexes_notx.sql")
	require.NoError(t, err)
	sql := strings.ToLower(string(raw))
	for _, fragment := range []string{
		"create index concurrently if not exists idx_request_audit_upload_jobs_packaging_claim_v2",
		"on request_audit_upload_jobs (target_account_id, source_date, id)",
		"archive_version in (1,2)",
		"status = 'pending'",
		"drop index concurrently if exists idx_request_audit_upload_jobs_packaging_claim",
	} {
		require.Contains(t, sql, fragment)
	}
	require.NotContains(t, sql, "set local")
}
