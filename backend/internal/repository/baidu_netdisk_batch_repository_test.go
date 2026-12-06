package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

var _ service.BaiduNetdiskUploadBatchPlanningRepository = (*baiduUploadServiceAdapter)(nil)
var _ service.BaiduNetdiskPackagingLeaseRepository = (*baiduUploadServiceAdapter)(nil)
var _ service.BaiduNetdiskUploadJobLeaseRenewer = (*baiduUploadServiceAdapter)(nil)

type baiduPackagingRequeueRepository interface {
	RequeuePackaging(ctx context.Context, jobID int64, owner, lastError string, refundAttempt bool) (bool, error)
}

const requeuePackagingSQL = `UPDATE request_audit_upload_jobs
		SET status='packaging',failure_phase='',last_error=$2,attempt_count=CASE WHEN $4 THEN GREATEST(attempt_count-1,0) ELSE attempt_count END,lease_owner='',lease_expires_at=CASE WHEN $4 THEN NULL ELSE CLOCK_TIMESTAMP()-INTERVAL '1 second' END,updated_at=NOW()
		WHERE id=$1
		  AND lease_owner=$3
		  AND lease_expires_at IS NOT NULL
		  AND lease_expires_at>NOW()
		  AND lease_expires_at>CLOCK_TIMESTAMP()
		  AND (status='packaging' OR (status='failed' AND failure_phase='packaging'))`

func TestBaiduNetdiskBatchRepositoryRejectsInvalidInputsWithoutDatabaseWork(t *testing.T) {
	adapter := &baiduUploadServiceAdapter{}
	now := time.Date(2026, time.August, 17, 10, 0, 0, 0, time.UTC)

	batch, planned, err := adapter.PlanNextBatch(context.Background(), 0, "worker", now, service.BaiduNetdiskUploadBatchLimits{})
	require.NoError(t, err)
	require.False(t, planned)
	require.Empty(t, batch)

	batch, claimed, err := adapter.ClaimNextPackagingJob(context.Background(), 7, "", now, now.Add(time.Minute), 3)
	require.NoError(t, err)
	require.False(t, claimed)
	require.Empty(t, batch)

	job, applied, err := adapter.CompletePackaging(context.Background(), 0, "worker", service.BaiduNetdiskUploadArtifact{})
	require.NoError(t, err)
	require.False(t, applied)
	require.Empty(t, job)

	count, applied, err := adapter.FailPackaging(context.Background(), 0, "worker", "failed")
	require.NoError(t, err)
	require.False(t, applied)
	require.Zero(t, count)

	renewed, err := adapter.RenewJobLease(context.Background(), 0, "worker", now.Add(time.Minute))
	require.NoError(t, err)
	require.False(t, renewed)
}

func TestBaiduNetdiskBatchRepositorySelectsBoundedPrefix(t *testing.T) {
	items := make([]service.BaiduNetdiskUploadItem, 101)
	for index := range items {
		items[index] = service.BaiduNetdiskUploadItem{ID: int64(index + 1), SourceSize: 1 << 20}
	}

	t.Run("one hundred files", func(t *testing.T) {
		selected, total := selectBaiduBatchPrefix(items, service.BaiduNetdiskUploadBatchLimits{MaxFiles: 100, MaxSourceBytes: 1 << 30})
		require.Len(t, selected, 100)
		require.Equal(t, int64(100<<20), total)
	})

	t.Run("exact byte boundary", func(t *testing.T) {
		selected, total := selectBaiduBatchPrefix([]service.BaiduNetdiskUploadItem{
			{ID: 1, SourceSize: 128 << 20},
			{ID: 2, SourceSize: 128 << 20},
			{ID: 3, SourceSize: 1},
		}, service.BaiduNetdiskUploadBatchLimits{MaxFiles: 100, MaxSourceBytes: 256 << 20})
		require.Len(t, selected, 2)
		require.Equal(t, int64(256<<20), total)
	})

	t.Run("first oversized file is isolated", func(t *testing.T) {
		selected, total := selectBaiduBatchPrefix([]service.BaiduNetdiskUploadItem{
			{ID: 1, SourceSize: 300 << 20},
			{ID: 2, SourceSize: 1},
		}, service.BaiduNetdiskUploadBatchLimits{MaxFiles: 100, MaxSourceBytes: 256 << 20})
		require.Equal(t, []service.BaiduNetdiskUploadItem{{ID: 1, SourceSize: 300 << 20}}, selected)
		require.Equal(t, int64(300<<20), total)
	})

	t.Run("sum overflow stops before the overflowing item", func(t *testing.T) {
		selected, total := selectBaiduBatchPrefix([]service.BaiduNetdiskUploadItem{
			{ID: 1, SourceSize: math.MaxInt64 - 4},
			{ID: 2, SourceSize: 8},
		}, service.BaiduNetdiskUploadBatchLimits{MaxFiles: 100, MaxSourceBytes: math.MaxInt64})
		require.Len(t, selected, 1)
		require.Equal(t, int64(math.MaxInt64-4), total)
	})
}

func TestBaiduNetdiskBatchRepositoryPlanNextBatch(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Date(2026, time.August, 17, 23, 30, 0, 0, time.FixedZone("UTC+8", 8*60*60))
	createdAt := time.Date(2026, time.August, 17, 15, 30, 0, 0, time.UTC)
	shaA := strings.Repeat("a", 64)
	shaB := strings.Repeat("b", 64)

	planKey, err := service.BuildBaiduNetdiskUploadPlanKey(service.BaiduNetdiskUploadPlan{
		ArchiveVersion: 2,
		AccountID:      7,
		ModelGroupID:   8,
		RemoteDir:      "audit/gpt-5",
		SourceDate:     createdAt,
		Sources: []service.BaiduNetdiskUploadPlanSource{
			{SourceAuditFileID: 101, SHA256: shaA},
			{SourceAuditFileID: 102, SHA256: shaB},
		},
	})
	require.NoError(t, err)
	remotePath := "/apps/sub2api/2026-08-17/gpt-5/gpt-5-2026-08-17-part-00001.zip"

	mock.ExpectBegin()
	expectBatchAccountLock(mock, 7, true, "authorized", "worker-a", true, "/apps/sub2api")
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items AS item.*JOIN request_audit_upload_model_groups AS seed_group ON seed_group.id=item.model_group_id.*seed_group.enabled=TRUE.*seed_group.target_account_id=\$1.*FOR UPDATE OF item SKIP LOCKED LIMIT 1`).
		WithArgs(int64(7)).
		WillReturnRows(batchItemRows().AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 64<<20, shaA, createdAt)...))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT enabled,target_account_id FROM request_audit_upload_model_groups WHERE id=$1 FOR UPDATE")).
		WithArgs(int64(8)).
		WillReturnRows(sqlmock.NewRows([]string{"enabled", "target_account_id"}).AddRow(true, 7))
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items AS item.*item.model_name=\$3.*MD5\(item.remote_dir\)=MD5\(\$4\).*item.remote_dir=\$4.*item.source_created_at>=\$5.*item.source_created_at<\$6.*item.round_id IS NOT DISTINCT FROM .*id=\$7.*ORDER BY item.source_created_at,item.source_audit_file_id,item.id.*FOR UPDATE OF item SKIP LOCKED LIMIT \$8`).
		WithArgs(int64(7), int64(8), "gpt-5", "audit/gpt-5", time.Date(2026, 8, 17, 0, 0, 0, 0, time.UTC), time.Date(2026, 8, 18, 0, 0, 0, 0, time.UTC), int64(1), 100).
		WillReturnRows(batchItemRows().
			AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 64<<20, shaA, createdAt)...).
			AddRow(batchItemValues(2, 102, 8, 7, "gpt-5", "audit/gpt-5", 64<<20, shaB, createdAt.Add(time.Minute))...))
	mock.ExpectExec(`(?s)INSERT INTO request_audit_upload_archive_sequences`).
		WithArgs(int64(7), "gpt-5", "2026-08-17").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(`(?s)UPDATE request_audit_upload_archive_sequences .*RETURNING last_part_no`).
		WithArgs(int64(7), "gpt-5", "2026-08-17").
		WillReturnRows(sqlmock.NewRows([]string{"last_part_no"}).AddRow(1))
	mock.ExpectQuery(`(?s)INSERT INTO request_audit_upload_jobs .*RETURNING id,created_at,updated_at`).
		WithArgs(int64(7), int64(8), remotePath, service.BaiduUploadJobPackaging, 2, int64(128<<20), "2026-08-17", "audit/gpt-5", 2, planKey, service.BaiduUploadFailureNone, "gpt-5", 1, int64(1)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "created_at", "updated_at"}).AddRow(int64(55), now, now))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_items SET job_id=\$1,status='packaged'.*WHERE id=ANY\(\$2::bigint\[\]\).*MD5\(remote_dir\)=MD5\(\$3\).*remote_dir=\$3`).
		WithArgs(int64(55), pq.Array([]int64{1, 2}), "audit/gpt-5", int64(7), int64(8), time.Date(2026, 8, 17, 0, 0, 0, 0, time.UTC), time.Date(2026, 8, 18, 0, 0, 0, 0, time.UTC)).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectCommit()

	batch, planned, err := adapter.PlanNextBatch(context.Background(), 7, " worker-a ", now, service.BaiduNetdiskUploadBatchLimits{})
	require.NoError(t, err)
	require.True(t, planned)
	require.Equal(t, int64(55), batch.Job.ID)
	require.Equal(t, service.BaiduUploadJobPackaging, batch.Job.Status)
	require.Equal(t, remotePath, batch.Job.RemotePath)
	require.Equal(t, planKey, batch.Job.PlanKey)
	require.Equal(t, "2026-08-17", batch.Job.SourceDate)
	require.Len(t, batch.Items, 2)
	require.Equal(t, []int64{1, 2}, []int64{batch.Items[0].ID, batch.Items[1].ID})
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskBatchRepositoryPlanRollsBackWhenGuardedItemCountDiffers(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	sha := strings.Repeat("a", 64)

	mock.ExpectBegin()
	expectBatchAccountLock(mock, 7, true, "authorized", "worker", true, "/apps/sub2api")
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items AS item.*LIMIT 1`).
		WithArgs(int64(7)).
		WillReturnRows(batchItemRows().AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 10, sha, now)...))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT enabled,target_account_id FROM request_audit_upload_model_groups WHERE id=$1 FOR UPDATE")).
		WithArgs(int64(8)).
		WillReturnRows(sqlmock.NewRows([]string{"enabled", "target_account_id"}).AddRow(true, 7))
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items AS item.*LIMIT \$8`).
		WillReturnRows(batchItemRows().AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 10, sha, now)...))
	mock.ExpectExec(`(?s)INSERT INTO request_audit_upload_archive_sequences`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(`(?s)UPDATE request_audit_upload_archive_sequences .*RETURNING last_part_no`).
		WillReturnRows(sqlmock.NewRows([]string{"last_part_no"}).AddRow(1))
	mock.ExpectQuery(`(?s)INSERT INTO request_audit_upload_jobs .*RETURNING id,created_at,updated_at`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "created_at", "updated_at"}).AddRow(int64(55), now, now))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_items SET job_id=\$1,status='packaged'`).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectRollback()

	_, planned, err := adapter.PlanNextBatch(context.Background(), 7, "worker", now, service.BaiduNetdiskUploadBatchLimits{})
	require.ErrorContains(t, err, "planned item update count")
	require.False(t, planned)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskBatchRepositoryPlanKeyConflictRollsBackWithoutReadingExistingJob(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	sha := strings.Repeat("a", 64)

	for range baiduBatchPlanConflictRetries {
		mock.ExpectBegin()
		expectBatchAccountLock(mock, 7, true, "authorized", "worker", true, "/apps/sub2api")
		mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items AS item.*LIMIT 1`).
			WillReturnRows(batchItemRows().AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 10, sha, now)...))
		mock.ExpectQuery(regexp.QuoteMeta("SELECT enabled,target_account_id FROM request_audit_upload_model_groups WHERE id=$1 FOR UPDATE")).
			WillReturnRows(sqlmock.NewRows([]string{"enabled", "target_account_id"}).AddRow(true, 7))
		mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items AS item.*LIMIT \$8`).
			WillReturnRows(batchItemRows().AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 10, sha, now)...))
		mock.ExpectExec(`(?s)INSERT INTO request_audit_upload_archive_sequences`).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery(`(?s)UPDATE request_audit_upload_archive_sequences .*RETURNING last_part_no`).
			WillReturnRows(sqlmock.NewRows([]string{"last_part_no"}).AddRow(1))
		mock.ExpectQuery(`(?s)INSERT INTO request_audit_upload_jobs .*RETURNING id,created_at,updated_at`).
			WillReturnError(&pq.Error{Code: "23505", Constraint: "idx_request_audit_upload_jobs_plan_key_unique"})
		mock.ExpectRollback()
	}

	_, planned, err := adapter.PlanNextBatch(context.Background(), 7, "worker", now, service.BaiduNetdiskUploadBatchLimits{})
	require.ErrorIs(t, err, errBaiduBatchPlanKeyConflict)
	require.False(t, planned)
	require.NoError(t, mock.ExpectationsWereMet(), "a conflict must not query or lock the existing job after item locks are held")
}

func TestBaiduNetdiskBatchRepositoryClaimPackagingAttemptBoundaries(t *testing.T) {
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	for _, testCase := range []struct {
		name             string
		status           service.BaiduNetdiskUploadJobStatus
		failurePhase     service.BaiduNetdiskUploadFailurePhase
		leaseUntil       any
		attempts         int
		expectedAttempts int
		expectedCharged  bool
	}{
		{name: "first claim at max minus one", status: service.BaiduUploadJobPackaging, attempts: 4, expectedAttempts: 5, expectedCharged: true},
		{name: "failed at max minus one", status: service.BaiduUploadJobFailed, failurePhase: service.BaiduUploadFailurePackaging, attempts: 4, expectedAttempts: 5, expectedCharged: true},
		{name: "expired active at max", status: service.BaiduUploadJobPackaging, leaseUntil: now.Add(-time.Second), attempts: 5, expectedAttempts: 5, expectedCharged: false},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			adapter := &baiduUploadServiceAdapter{db: db}

			mock.ExpectBegin()
			expectBatchAccountLock(mock, 7, true, "authorized", "worker", true, "/apps/sub2api")
			mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j.*attempt_count.*FOR UPDATE OF j SKIP LOCKED LIMIT 1`).
				WithArgs(int64(7), 5).
				WillReturnRows(batchJobRows().AddRow(batchJobValues(55, testCase.status, testCase.failurePhase, testCase.attempts, testCase.leaseUntil, "", now)...))
			mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items WHERE job_id=\$1 ORDER BY id FOR UPDATE`).
				WithArgs(int64(55)).
				WillReturnRows(batchItemRows().AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 10, strings.Repeat("a", 64), now)...))
			mock.ExpectExec(`(?s)UPDATE request_audit_upload_items SET status='packaged'.*WHERE job_id=\$1`).
				WithArgs(int64(55)).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET status='packaging'.*WHERE id=\$1.*\$3>CLOCK_TIMESTAMP\(\)`).
				WithArgs(int64(55), "worker", now.Add(time.Minute), testCase.expectedAttempts).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectCommit()

			batch, claimed, err := adapter.ClaimNextPackagingJob(context.Background(), 7, "worker", now, now.Add(time.Minute), 5)
			require.NoError(t, err)
			require.True(t, claimed)
			require.Equal(t, testCase.expectedAttempts, batch.Job.Attempts)
			require.Equal(t, testCase.expectedCharged, batch.Job.AttemptCharged)
			require.Equal(t, service.BaiduUploadJobPackaging, batch.Job.Status)
			require.Len(t, batch.Items, 1)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBaiduNetdiskBatchRepositoryClaimsV1PendingAndUpgradesToV2(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	until := now.Add(time.Minute)
	jobValues := batchJobValues(55, service.BaiduUploadJobPending, service.BaiduUploadFailureNone, 0, nil, "", now)
	jobValues[19] = 1
	jobValues[20] = "legacy:v1:job:55"

	mock.ExpectBegin()
	expectBatchAccountLock(mock, 7, true, "authorized", "worker", true, "/apps/sub2api")
	mock.ExpectQuery(`(?s)SELECT .*archive_version IN \(1,2\).*status='pending'.*FOR UPDATE OF j SKIP LOCKED LIMIT 1`).
		WithArgs(int64(7), 5).
		WillReturnRows(batchJobRows().AddRow(jobValues...))
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items WHERE job_id=\$1 ORDER BY id FOR UPDATE`).
		WithArgs(int64(55)).
		WillReturnRows(batchItemRows().AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 10, strings.Repeat("a", 64), now)...))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET archive_version=2.*plan_key=.*status='packaging'.*WHERE id=\$1`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_items SET status='packaged'.*WHERE job_id=\$1`).
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET status='packaging'.*WHERE id=\$1.*\$3>CLOCK_TIMESTAMP\(\)`).
		WithArgs(int64(55), "worker", until, 1).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	batch, claimed, err := adapter.ClaimNextPackagingJob(context.Background(), 7, "worker", now, until, 5)

	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, service.BaiduUploadJobPackaging, batch.Job.Status)
	require.Equal(t, 2, batch.Job.ArchiveVersion)
	require.True(t, batch.Job.AttemptCharged)
	require.Equal(t, 1, batch.Job.Attempts)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskBatchRepositoryClaimsFailedPackagingOnlyWhenBackoffIsDue(t *testing.T) {
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	for _, testCase := range []struct {
		name    string
		rows    *sqlmock.Rows
		claimed bool
	}{
		{
			name: "due",
			rows: batchJobRows().AddRow(batchJobValues(
				55, service.BaiduUploadJobFailed, service.BaiduUploadFailurePackaging, 4, nil, "", now.Add(-5*time.Minute),
			)...),
			claimed: true,
		},
		{name: "not due", rows: batchJobRows(), claimed: false},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			adapter := &baiduUploadServiceAdapter{db: db}
			until := now.Add(time.Minute)

			mock.ExpectBegin()
			expectBatchAccountLock(mock, 7, true, "authorized", "worker", true, "/apps/sub2api")
			mock.ExpectQuery(`(?s)SELECT .*j\.status='failed'.*j\.updated_at \+ CASE.*INTERVAL '30 seconds'.*INTERVAL '30 minutes'.*END <= CLOCK_TIMESTAMP\(\).*FOR UPDATE OF j SKIP LOCKED LIMIT 1`).
				WithArgs(int64(7), 5).
				WillReturnRows(testCase.rows)
			if !testCase.claimed {
				mock.ExpectRollback()
				batch, claimed, err := adapter.ClaimNextPackagingJob(context.Background(), 7, "worker", now, until, 5)
				require.NoError(t, err)
				require.False(t, claimed)
				require.Empty(t, batch)
				require.NoError(t, mock.ExpectationsWereMet())
				return
			}
			mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items WHERE job_id=\$1 ORDER BY id FOR UPDATE`).
				WithArgs(int64(55)).
				WillReturnRows(batchItemRows().AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 10, strings.Repeat("a", 64), now)...))
			mock.ExpectExec(`(?s)UPDATE request_audit_upload_items SET status='packaged'.*WHERE job_id=\$1`).
				WithArgs(int64(55)).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET status='packaging'.*attempt_count=\$4.*WHERE id=\$1`).
				WithArgs(int64(55), "worker", until, 5).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectCommit()
			mock.ExpectExec(regexp.QuoteMeta(requeuePackagingSQL)).
				WithArgs(int64(55), "resource pressure", "worker", true).
				WillReturnResult(sqlmock.NewResult(0, 1))

			batch, claimed, err := adapter.ClaimNextPackagingJob(context.Background(), 7, "worker", now, until, 5)
			require.NoError(t, err)
			require.True(t, claimed)
			require.Equal(t, 5, batch.Job.Attempts)
			require.True(t, batch.Job.AttemptCharged)
			applied, err := adapter.RequeuePackaging(context.Background(), batch.Job.ID, "worker", "resource pressure", batch.Job.AttemptCharged)
			require.NoError(t, err)
			require.True(t, applied)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBaiduNetdiskBatchRepositoryPackagingBackoffUsesDatabaseClock(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)

	mock.ExpectBegin()
	expectBatchAccountLock(mock, 7, true, "authorized", "worker", true, "/apps/sub2api")
	mock.ExpectQuery(`(?s)SELECT .*j\.status='failed'.*j\.updated_at \+ CASE.*END <= CLOCK_TIMESTAMP\(\).*ORDER BY j\.source_date,j\.id.*FOR UPDATE OF j SKIP LOCKED LIMIT 1`).
		WithArgs(int64(7), 5).
		WillReturnRows(batchJobRows())
	mock.ExpectRollback()

	batch, claimed, err := adapter.ClaimNextPackagingJob(context.Background(), 7, "worker", now, now.Add(time.Minute), 5)

	require.NoError(t, err)
	require.False(t, claimed)
	require.Empty(t, batch)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskBatchRepositoryClaimPackagingDoesNotClaimAboveMax(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)

	mock.ExpectBegin()
	expectBatchAccountLock(mock, 7, true, "authorized", "worker", true, "/apps/sub2api")
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j.*FOR UPDATE OF j SKIP LOCKED LIMIT 1`).
		WithArgs(int64(7), 5).
		WillReturnError(sql.ErrNoRows)
	mock.ExpectRollback()

	batch, claimed, err := adapter.ClaimNextPackagingJob(context.Background(), 7, "worker", now, now.Add(time.Minute), 5)
	require.NoError(t, err)
	require.False(t, claimed)
	require.Empty(t, batch)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskBatchRepositoryClaimRollsBackItemsWhenUntilIsNotFutureAtDatabase(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	until := now.Add(time.Minute)

	mock.ExpectBegin()
	expectBatchAccountLock(mock, 7, true, "authorized", "worker", true, "/apps/sub2api")
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j.*lease_expires_at<CLOCK_TIMESTAMP\(\).*FOR UPDATE OF j SKIP LOCKED LIMIT 1`).
		WithArgs(int64(7), 5).
		WillReturnRows(batchJobRows().AddRow(batchJobValues(55, service.BaiduUploadJobPackaging, service.BaiduUploadFailureNone, 0, nil, "", now)...))
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items WHERE job_id=\$1 ORDER BY id FOR UPDATE`).
		WithArgs(int64(55)).
		WillReturnRows(batchItemRows().AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 10, strings.Repeat("a", 64), now)...))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_items SET status='packaged'.*WHERE job_id=\$1`).
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET status='packaging'.*WHERE id=\$1.*\$3>CLOCK_TIMESTAMP\(\)`).
		WithArgs(int64(55), "worker", until, 1).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectRollback()

	batch, claimed, err := adapter.ClaimNextPackagingJob(context.Background(), 7, "worker", now, until, 5)
	require.NoError(t, err)
	require.False(t, claimed)
	require.Empty(t, batch)
	require.NoError(t, mock.ExpectationsWereMet(), "the item update must roll back when the database rejects an expired until value")
}

func TestBaiduNetdiskBatchRepositoryCompletePackagingValidatesLeaseAndAggregate(t *testing.T) {
	now := time.Now().UTC()
	artifact := service.BaiduNetdiskUploadArtifact{
		LocalPath:  "/var/lib/sub2api/audit.zip",
		RemotePath: "/apps/sub2api/audit/gpt-5/2026/08/17/audit-2026-08-17-abcdef012345.zip",
		SHA256:     strings.Repeat("c", 64),
		Size:       4096,
	}

	t.Run("aggregate mismatch rolls back", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		adapter := &baiduUploadServiceAdapter{db: db}

		mock.ExpectBegin()
		mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j WHERE j.id=\$1 FOR UPDATE OF j`).
			WithArgs(int64(55)).
			WillReturnRows(batchJobRows().AddRow(batchJobValues(55, service.BaiduUploadJobPackaging, service.BaiduUploadFailureNone, 1, now.Add(time.Minute), "worker", now)...))
		mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items WHERE job_id=\$1 ORDER BY id FOR UPDATE`).
			WillReturnRows(batchItemRows())
		mock.ExpectRollback()

		_, applied, err := adapter.CompletePackaging(context.Background(), 55, "worker", artifact)
		require.ErrorContains(t, err, "item count")
		require.False(t, applied)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("success publishes exact planned path", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		adapter := &baiduUploadServiceAdapter{db: db}

		mock.ExpectBegin()
		mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j WHERE j.id=\$1 FOR UPDATE OF j`).
			WillReturnRows(batchJobRows().AddRow(batchJobValuesWithRemote(55, service.BaiduUploadJobPackaging, service.BaiduUploadFailureNone, 1, now.Add(time.Minute), "worker", now, artifact.RemotePath)...))
		mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items WHERE job_id=\$1 ORDER BY id FOR UPDATE`).
			WillReturnRows(batchItemRows().AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 10, strings.Repeat("a", 64), now)...))
		mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET local_path=\$1,remote_path=\$2.*status='ready'.*WHERE id=\$5.*status='packaging'.*lease_owner=\$6.*lease_expires_at IS NOT NULL.*lease_expires_at>NOW\(\)`).
			WithArgs(artifact.LocalPath, artifact.RemotePath, artifact.Size, artifact.SHA256, int64(55), "worker").
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()

		job, applied, err := adapter.CompletePackaging(context.Background(), 55, "worker", artifact)
		require.NoError(t, err)
		require.True(t, applied)
		require.Equal(t, service.BaiduUploadJobReady, job.Status)
		require.Equal(t, artifact.LocalPath, job.LocalPath)
		require.Equal(t, artifact.SHA256, job.SHA256)
		require.NotNil(t, job.LeaseUntil)
		require.Equal(t, time.Unix(0, 0).UTC(), job.LeaseUntil.UTC())
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestBaiduNetdiskBatchRepositoryCompletePackagingHandsAttemptToUploadWithoutChargingAgain(t *testing.T) {
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	expiredHandoff := time.Unix(0, 0).UTC()
	for _, attempts := range []int{3, 5} {
		t.Run(fmt.Sprintf("attempts_%d", attempts), func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			adapter := &baiduUploadServiceAdapter{db: db}
			queue := requireBaiduUploadQueueRepository(t, adapter)
			artifact := service.BaiduNetdiskUploadArtifact{
				LocalPath:  "/var/lib/sub2api/handoff.zip",
				RemotePath: "/apps/sub2api/audit/gpt-5/handoff.zip",
				SHA256:     strings.Repeat("1", 64),
				Size:       1024,
			}
			leaseUntil := now.Add(time.Minute)

			mock.ExpectBegin()
			mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j WHERE j.id=\$1 FOR UPDATE OF j`).
				WithArgs(int64(55)).
				WillReturnRows(batchJobRows().AddRow(batchJobValuesWithRemote(55, service.BaiduUploadJobPackaging, service.BaiduUploadFailureNone, attempts, leaseUntil, "worker", now, artifact.RemotePath)...))
			mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items WHERE job_id=\$1 ORDER BY id FOR UPDATE`).
				WithArgs(int64(55)).
				WillReturnRows(batchItemRows().AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 10, strings.Repeat("a", 64), now)...))
			mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET local_path=\$1.*status='ready'.*lease_owner='',lease_expires_at=TIMESTAMPTZ 'epoch'.*WHERE id=\$5`).
				WithArgs(artifact.LocalPath, artifact.RemotePath, artifact.Size, artifact.SHA256, int64(55), "worker").
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectCommit()

			completed, applied, err := adapter.CompletePackaging(context.Background(), 55, "worker", artifact)
			require.NoError(t, err)
			require.True(t, applied)
			require.Equal(t, attempts, completed.Attempts)
			require.NotNil(t, completed.LeaseUntil)
			require.Equal(t, expiredHandoff, completed.LeaseUntil.UTC())

			claimNow := now.Add(2 * time.Minute)
			claimUntil := claimNow.Add(time.Minute)
			mock.ExpectBegin()
			expectBatchAccountLock(mock, 7, true, "authorized", "upload-worker", true, "/apps/sub2api")
			mock.ExpectQuery(`(?s)SELECT .*j.status='ready' AND j.lease_expires_at<CLOCK_TIMESTAMP\(\) AND j.attempt_count<=\$2.*FOR UPDATE OF j SKIP LOCKED LIMIT 1`).
				WithArgs(int64(7), 5).
				WillReturnRows(batchJobRows().AddRow(batchJobValuesWithRemote(55, service.BaiduUploadJobReady, service.BaiduUploadFailureNone, attempts, expiredHandoff, "", claimNow, artifact.RemotePath)...))
			mock.ExpectQuery(regexp.QuoteMeta(`SELECT id FROM request_audit_upload_items WHERE job_id=$1 ORDER BY id FOR UPDATE`)).
				WithArgs(int64(55)).
				WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(1)))
			mock.ExpectExec(`UPDATE request_audit_upload_jobs SET status='uploading'.*attempt_count=\$4.*WHERE id=\$1`).
				WithArgs(int64(55), "upload-worker", claimUntil, attempts).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectExec(`UPDATE request_audit_upload_items SET status='packaged',last_error='',updated_at=NOW\(\) WHERE job_id=\$1`).
				WithArgs(int64(55)).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectCommit()

			claimed, ok, err := queue.ClaimNextUploadJob(context.Background(), 7, "upload-worker", claimNow, claimUntil, 5)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, attempts, claimed.Attempts)
			require.False(t, claimed.AttemptCharged)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBaiduNetdiskBatchRepositoryFailPackagingFencesOwnerAndUpdatesAllItems(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()

	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j WHERE j.id=\$1 FOR UPDATE OF j`).
		WithArgs(int64(55)).
		WillReturnRows(batchJobRows().AddRow(batchJobValues(55, service.BaiduUploadJobPackaging, service.BaiduUploadFailureNone, 3, now.Add(time.Minute), "worker", now)...))
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items WHERE job_id=\$1 ORDER BY id FOR UPDATE`).
		WithArgs(int64(55)).
		WillReturnRows(batchItemRows().
			AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 10, strings.Repeat("a", 64), now)...).
			AddRow(batchItemValues(2, 102, 8, 7, "gpt-5", "audit/gpt-5", 20, strings.Repeat("b", 64), now)...))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET status='failed'.*failure_phase='packaging'.*WHERE id=\$1.*status='packaging'.*lease_owner=\$3.*lease_expires_at IS NOT NULL.*lease_expires_at>NOW\(\)`).
		WithArgs(int64(55), "disk full", "worker").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_items SET status='failed',attempt_count=\$2,last_error=\$3.*WHERE job_id=\$1`).
		WithArgs(int64(55), 3, "disk full").
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectCommit()

	count, applied, err := adapter.FailPackaging(context.Background(), 55, "worker", "disk full")
	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, 2, count)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskBatchRepositoryRequeuePackagingClearsOwnedLeaseWithoutConsumingAttemptOrMutatingItems(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	requeue, ok := any(adapter).(baiduPackagingRequeueRepository)
	require.True(t, ok, "upload adapter must expose owner-fenced packaging requeue")

	mock.ExpectExec(regexp.QuoteMeta(requeuePackagingSQL)).
		WithArgs(int64(55), "resource pressure", "worker", true).
		WillReturnResult(sqlmock.NewResult(0, 1))

	applied, err := requeue.RequeuePackaging(context.Background(), 55, " worker ", " resource pressure ", true)

	require.NoError(t, err)
	require.True(t, applied)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskBatchRepositoryExpiredPackagingTakeoverRequeueDoesNotRefundHistoricalAttempt(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	until := now.Add(time.Minute)

	mock.ExpectBegin()
	expectBatchAccountLock(mock, 7, true, "authorized", "worker", true, "/apps/sub2api")
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j.*FOR UPDATE OF j SKIP LOCKED LIMIT 1`).
		WithArgs(int64(7), 5).
		WillReturnRows(batchJobRows().AddRow(batchJobValues(55, service.BaiduUploadJobPackaging, service.BaiduUploadFailureNone, 5, now.Add(-time.Second), "old-worker", now)...))
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items WHERE job_id=\$1 ORDER BY id FOR UPDATE`).
		WithArgs(int64(55)).
		WillReturnRows(batchItemRows().AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 10, strings.Repeat("a", 64), now)...))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_items SET status='packaged'.*WHERE job_id=\$1`).
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET status='packaging'.*attempt_count=\$4.*WHERE id=\$1`).
		WithArgs(int64(55), "worker", until, 5).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	mock.ExpectExec(regexp.QuoteMeta(requeuePackagingSQL)).
		WithArgs(int64(55), "resource pressure", "worker", false).
		WillReturnResult(sqlmock.NewResult(0, 1))
	retryNow := now.Add(time.Second)
	retryUntil := retryNow.Add(time.Minute)
	mock.ExpectBegin()
	expectBatchAccountLock(mock, 7, true, "authorized", "worker-2", true, "/apps/sub2api")
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j.*FOR UPDATE OF j SKIP LOCKED LIMIT 1`).
		WithArgs(int64(7), 5).
		WillReturnRows(batchJobRows().AddRow(batchJobValues(55, service.BaiduUploadJobPackaging, service.BaiduUploadFailureNone, 5, now.Add(-time.Second), "", retryNow)...))
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items WHERE job_id=\$1 ORDER BY id FOR UPDATE`).
		WithArgs(int64(55)).
		WillReturnRows(batchItemRows().AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 10, strings.Repeat("a", 64), now)...))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_items SET status='packaged'.*WHERE job_id=\$1`).
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET status='packaging'.*attempt_count=\$4.*WHERE id=\$1`).
		WithArgs(int64(55), "worker-2", retryUntil, 5).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	batch, claimed, err := adapter.ClaimNextPackagingJob(context.Background(), 7, "worker", now, until, 5)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, 5, batch.Job.Attempts)
	require.False(t, batch.Job.AttemptCharged)
	applied, err := adapter.RequeuePackaging(context.Background(), batch.Job.ID, "worker", "resource pressure", batch.Job.AttemptCharged)
	require.NoError(t, err)
	require.True(t, applied)
	reclaimed, claimed, err := adapter.ClaimNextPackagingJob(context.Background(), 7, "worker-2", retryNow, retryUntil, 5)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, 5, reclaimed.Job.Attempts)
	require.False(t, reclaimed.Job.AttemptCharged)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskBatchRepositoryRequeuePackagingRejectsLostOwnerFence(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	requeue, ok := any(adapter).(baiduPackagingRequeueRepository)
	require.True(t, ok, "upload adapter must expose owner-fenced packaging requeue")

	mock.ExpectExec(regexp.QuoteMeta(requeuePackagingSQL)).
		WithArgs(int64(55), "resource pressure", "worker", true).
		WillReturnResult(sqlmock.NewResult(0, 0))

	applied, err := requeue.RequeuePackaging(context.Background(), 55, "worker", "resource pressure", true)

	require.NoError(t, err)
	require.False(t, applied)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskBatchRepositoryFailRejectsWrongOwnerOrState(t *testing.T) {
	now := time.Now().UTC()
	for _, testCase := range []struct {
		name       string
		status     service.BaiduNetdiskUploadJobStatus
		leaseOwner string
		leaseUntil any
	}{
		{name: "wrong owner", status: service.BaiduUploadJobPackaging, leaseOwner: "other", leaseUntil: now.Add(time.Minute)},
		{name: "wrong state", status: service.BaiduUploadJobReady, leaseOwner: "worker", leaseUntil: now.Add(time.Minute)},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			adapter := &baiduUploadServiceAdapter{db: db}

			mock.ExpectBegin()
			mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j WHERE j.id=\$1 FOR UPDATE OF j`).
				WillReturnRows(batchJobRows().AddRow(batchJobValues(55, testCase.status, service.BaiduUploadFailureNone, 1, testCase.leaseUntil, testCase.leaseOwner, now)...))
			mock.ExpectRollback()

			count, applied, err := adapter.FailPackaging(context.Background(), 55, "worker", "failed")
			require.NoError(t, err)
			require.False(t, applied)
			require.Zero(t, count)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBaiduNetdiskBatchRepositoryRenewJobLeaseUsesOwnerFencedForwardCAS(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	until := time.Now().UTC().Add(time.Minute)

	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET lease_expires_at=\$3,updated_at=NOW\(\).*status IN \('packaging','uploading'\).*lease_owner=\$2.*lease_expires_at>NOW\(\).*\$3>lease_expires_at`).
		WithArgs(int64(55), "worker", until).
		WillReturnResult(sqlmock.NewResult(0, 1))

	renewed, err := adapter.RenewJobLease(context.Background(), 55, " worker ", until)
	require.NoError(t, err)
	require.True(t, renewed)
	require.NoError(t, mock.ExpectationsWereMet())
}

func expectBatchAccountLock(mock sqlmock.Sqlmock, accountID int64, enabled bool, authStatus, leaseOwner string, leaseValid bool, remoteRoot string) {
	mock.ExpectQuery(regexp.QuoteMeta("SELECT remote_root,enabled,auth_status,lease_owner,COALESCE(lease_expires_at>CLOCK_TIMESTAMP(),FALSE) FROM baidu_netdisk_accounts WHERE id=$1 FOR UPDATE")).
		WithArgs(accountID).
		WillReturnRows(sqlmock.NewRows([]string{"remote_root", "enabled", "auth_status", "lease_owner", "lease_valid"}).
			AddRow(remoteRoot, enabled, authStatus, leaseOwner, leaseValid))
}

func batchItemRows() *sqlmock.Rows {
	return sqlmock.NewRows(baiduUploadItemTestColumns())
}

func batchItemValues(id, sourceID, groupID, accountID int64, model, remoteDir string, sourceSize int64, sha string, sourceCreatedAt time.Time) []driver.Value {
	return []driver.Value{
		id, sourceID, sourceID, "request-" + model, groupID, accountID,
		model, remoteDir, "/audit/" + model + ".json", "node-a", "volume-a", sourceSize, sha, sourceCreatedAt,
		"routed", 0, "", nil, "pending", 0, "", "waiting", 0, "", nil, "", nil, nil,
		sourceCreatedAt, sourceCreatedAt,
	}
}

func batchJobRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{
		"id", "target_account_id", "model_group_id", "remote_path", "local_path", "baidu_upload_id", "file_size", "sha256",
		"status", "attempt_count", "lease_owner", "lease_expires_at", "last_error", "created_at", "updated_at",
		"file_count", "source_bytes", "source_date", "remote_dir_snapshot", "archive_version", "plan_key", "failure_phase",
	})
}

func batchJobValues(id int64, status service.BaiduNetdiskUploadJobStatus, failurePhase service.BaiduNetdiskUploadFailurePhase, attempts int, leaseUntil any, leaseOwner string, now time.Time) []driver.Value {
	return batchJobValuesWithRemote(id, status, failurePhase, attempts, leaseUntil, leaseOwner, now, "/apps/sub2api/audit/gpt-5/2026/08/17/audit-2026-08-17-abcdef012345.zip")
}

func batchJobValuesWithRemote(id int64, status service.BaiduNetdiskUploadJobStatus, failurePhase service.BaiduNetdiskUploadFailurePhase, attempts int, leaseUntil any, leaseOwner string, now time.Time, remotePath string) []driver.Value {
	return []driver.Value{
		id, int64(7), int64(8), remotePath, "", "", int64(0), "", status, attempts, leaseOwner, leaseUntil, "", now, now,
		1, int64(10), "2026-08-17", "audit/gpt-5", 2, "v2:" + strings.Repeat("a", 64), failurePhase,
	}
}

func TestBaiduNetdiskBatchRepositoryAccountGate(t *testing.T) {
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	for _, testCase := range []struct {
		name       string
		enabled    bool
		authStatus string
		leaseOwner string
		leaseValid bool
	}{
		{name: "disabled", authStatus: "authorized", leaseOwner: "worker", leaseValid: true},
		{name: "unauthorized", enabled: true, authStatus: "unauthorized", leaseOwner: "worker", leaseValid: true},
		{name: "wrong owner", enabled: true, authStatus: "authorized", leaseOwner: "other", leaseValid: true},
		{name: "expired lease", enabled: true, authStatus: "authorized", leaseOwner: "worker"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			adapter := &baiduUploadServiceAdapter{db: db}

			mock.ExpectBegin()
			expectBatchAccountLock(mock, 7, testCase.enabled, testCase.authStatus, testCase.leaseOwner, testCase.leaseValid, "/apps/sub2api")
			mock.ExpectRollback()

			_, planned, err := adapter.PlanNextBatch(context.Background(), 7, "worker", now, service.BaiduNetdiskUploadBatchLimits{})
			require.NoError(t, err)
			require.False(t, planned)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBaiduNetdiskBatchRepositoryGroupGate(t *testing.T) {
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	sha := strings.Repeat("a", 64)
	for _, testCase := range []struct {
		name      string
		enabled   bool
		accountID int64
	}{
		{name: "disabled", accountID: 7},
		{name: "account mismatch", enabled: true, accountID: 9},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			adapter := &baiduUploadServiceAdapter{db: db}

			mock.ExpectBegin()
			expectBatchAccountLock(mock, 7, true, "authorized", "worker", true, "/apps/sub2api")
			mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items AS item.*LIMIT 1`).
				WillReturnRows(batchItemRows().AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 10, sha, now)...))
			mock.ExpectQuery(regexp.QuoteMeta("SELECT enabled,target_account_id FROM request_audit_upload_model_groups WHERE id=$1 FOR UPDATE")).
				WithArgs(int64(8)).
				WillReturnRows(sqlmock.NewRows([]string{"enabled", "target_account_id"}).AddRow(testCase.enabled, testCase.accountID))
			mock.ExpectRollback()

			_, planned, err := adapter.PlanNextBatch(context.Background(), 7, "worker", now, service.BaiduNetdiskUploadBatchLimits{})
			require.NoError(t, err)
			require.False(t, planned)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBaiduNetdiskBatchRepositoryCompleteRejectsWrongOwnerOrState(t *testing.T) {
	now := time.Now().UTC()
	artifact := service.BaiduNetdiskUploadArtifact{
		LocalPath:  "/var/lib/sub2api/audit.zip",
		RemotePath: "/apps/sub2api/audit/gpt-5/2026/08/17/audit-2026-08-17-abcdef012345.zip",
		SHA256:     strings.Repeat("c", 64),
		Size:       4096,
	}
	for _, testCase := range []struct {
		name       string
		status     service.BaiduNetdiskUploadJobStatus
		leaseOwner string
		leaseUntil any
	}{
		{name: "wrong owner", status: service.BaiduUploadJobPackaging, leaseOwner: "other", leaseUntil: now.Add(time.Minute)},
		{name: "wrong state", status: service.BaiduUploadJobReady, leaseOwner: "worker", leaseUntil: now.Add(time.Minute)},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			adapter := &baiduUploadServiceAdapter{db: db}

			mock.ExpectBegin()
			mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j WHERE j.id=\$1 FOR UPDATE OF j`).
				WillReturnRows(batchJobRows().AddRow(batchJobValuesWithRemote(55, testCase.status, service.BaiduUploadFailureNone, 1, testCase.leaseUntil, testCase.leaseOwner, now, artifact.RemotePath)...))
			mock.ExpectRollback()

			_, applied, err := adapter.CompletePackaging(context.Background(), 55, "worker", artifact)
			require.NoError(t, err)
			require.False(t, applied)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBaiduNetdiskBatchRepositoryCompleteRollsBackWhenFinalLeaseCASIsLost(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()
	artifact := service.BaiduNetdiskUploadArtifact{
		LocalPath:  "/var/lib/sub2api/audit.zip",
		RemotePath: "/apps/sub2api/audit/gpt-5/2026/08/17/audit-2026-08-17-abcdef012345.zip",
		SHA256:     strings.Repeat("c", 64),
		Size:       4096,
	}

	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j WHERE j.id=\$1 FOR UPDATE OF j`).
		WillReturnRows(batchJobRows().AddRow(batchJobValuesWithRemote(55, service.BaiduUploadJobPackaging, service.BaiduUploadFailureNone, 1, now.Add(-time.Minute), "worker", now, artifact.RemotePath)...))
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items WHERE job_id=\$1 ORDER BY id FOR UPDATE`).
		WillReturnRows(batchItemRows().AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 10, strings.Repeat("a", 64), now)...))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET local_path=\$1,remote_path=\$2.*status='ready'.*status='packaging'.*lease_owner=\$6.*lease_expires_at>NOW\(\).*lease_expires_at>CLOCK_TIMESTAMP\(\)`).
		WithArgs(artifact.LocalPath, artifact.RemotePath, artifact.Size, artifact.SHA256, int64(55), "worker").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectRollback()

	job, applied, err := adapter.CompletePackaging(context.Background(), 55, "worker", artifact)
	require.NoError(t, err)
	require.False(t, applied)
	require.Empty(t, job)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduNetdiskBatchRepositoryFailRollsBackItemsWhenFinalLeaseCASIsLost(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()

	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j WHERE j.id=\$1 FOR UPDATE OF j`).
		WillReturnRows(batchJobRows().AddRow(batchJobValues(55, service.BaiduUploadJobPackaging, service.BaiduUploadFailureNone, 1, now.Add(-time.Minute), "worker", now)...))
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_items WHERE job_id=\$1 ORDER BY id FOR UPDATE`).
		WillReturnRows(batchItemRows().AddRow(batchItemValues(1, 101, 8, 7, "gpt-5", "audit/gpt-5", 10, strings.Repeat("a", 64), now)...))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET status='failed'.*status='packaging'.*lease_owner=\$3.*lease_expires_at>NOW\(\).*lease_expires_at>CLOCK_TIMESTAMP\(\)`).
		WithArgs(int64(55), "failed", "worker").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectRollback()

	count, applied, err := adapter.FailPackaging(context.Background(), 55, "worker", "failed")
	require.NoError(t, err)
	require.False(t, applied)
	require.Zero(t, count)
	require.NoError(t, mock.ExpectationsWereMet(), "items must not be updated after the final job lease CAS is lost")
}

func TestBaiduNetdiskBatchRepositoryCompleteRejectsInvalidArtifact(t *testing.T) {
	adapter := &baiduUploadServiceAdapter{}
	_, applied, err := adapter.CompletePackaging(context.Background(), 55, "worker", service.BaiduNetdiskUploadArtifact{
		LocalPath:  "relative.zip",
		RemotePath: "/apps/sub2api/audit.zip",
		SHA256:     strings.Repeat("a", 64),
		Size:       1,
	})
	require.ErrorContains(t, err, "local path")
	require.False(t, applied)
}

func TestBaiduNetdiskBatchRepositoryPropagatesUnexpectedAccountLookupError(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()

	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT remote_root,enabled,auth_status,lease_owner,COALESCE(lease_expires_at>CLOCK_TIMESTAMP(),FALSE) FROM baidu_netdisk_accounts WHERE id=$1 FOR UPDATE")).
		WillReturnError(errors.New("database unavailable"))
	mock.ExpectRollback()

	_, planned, err := adapter.PlanNextBatch(context.Background(), 7, "worker", now, service.BaiduNetdiskUploadBatchLimits{})
	require.ErrorContains(t, err, "database unavailable")
	require.False(t, planned)
	require.NoError(t, mock.ExpectationsWereMet())
}
