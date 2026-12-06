package repository

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

const retryJobSnapshotSQL = `SELECT status,local_path,remote_path,baidu_upload_id,file_size,sha256,archive_version,failure_phase,file_count FROM request_audit_upload_jobs WHERE id=$1`
const retryJobLockSQL = `SELECT status,local_path,remote_path,baidu_upload_id,file_size,sha256,archive_version,failure_phase,file_count FROM request_audit_upload_jobs WHERE id=$1 FOR UPDATE`
const retryJobItemsLockSQL = `SELECT id FROM request_audit_upload_items WHERE job_id=$1 ORDER BY id FOR UPDATE`
const retryJobUpdateSQL = `UPDATE request_audit_upload_jobs SET status=$2,attempt_count=0,last_error='',failure_phase='',lease_owner='',lease_expires_at=NULL,local_path=CASE WHEN $3 THEN local_path ELSE '' END,file_size=CASE WHEN $3 THEN file_size ELSE 0 END,sha256=CASE WHEN $3 THEN sha256 ELSE '' END,baidu_upload_id=CASE WHEN $3 THEN baidu_upload_id ELSE '' END,completed_at=NULL,updated_at=NOW() WHERE id=$1 AND status='failed'`
const retryItemsUpdateSQL = `UPDATE request_audit_upload_items SET status=$2,attempt_count=0,last_error='',updated_at=NOW() WHERE job_id=$1`
const retryLegacyItemsDetachSQL = `UPDATE request_audit_upload_items SET job_id=NULL,status='pending',attempt_count=0,last_error='',updated_at=NOW() WHERE job_id=$1`
const retryLegacyJobDeleteSQL = `DELETE FROM request_audit_upload_jobs WHERE id=$1 AND status='failed' AND archive_version=1`

const claimFailedUploadWithBackoffPattern = `(?s)SELECT .*j\.status='failed'.*j\.updated_at \+ CASE.*INTERVAL '30 seconds'.*INTERVAL '30 minutes'.*END <= CLOCK_TIMESTAMP\(\).*FOR UPDATE OF j SKIP LOCKED LIMIT 1`

func TestBaiduUploadQueueClaimQueryUsesDatabaseClockOrderedIndexAndLegacyV1(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	queue := requireBaiduUploadQueueRepository(t, adapter)
	now := time.Date(2026, time.August, 17, 12, 0, 0, 0, time.UTC)

	mock.ExpectBegin()
	expectBatchAccountLock(mock, 7, true, "authorized", "worker", true, "/apps/sub2api")
	mock.ExpectQuery(`(?s)SELECT .*j\.status='failed'.*j\.archive_version=1 AND j\.failure_phase=''.*END <= CLOCK_TIMESTAMP\(\).*ORDER BY j\.source_date,j\.id.*FOR UPDATE OF j SKIP LOCKED LIMIT 1`).
		WithArgs(int64(7), 5).
		WillReturnRows(batchJobRows())
	mock.ExpectRollback()

	job, claimed, err := queue.ClaimNextUploadJob(context.Background(), 7, "worker", now, now.Add(time.Minute), 5)

	require.NoError(t, err)
	require.False(t, claimed)
	require.Empty(t, job)
	require.NoError(t, mock.ExpectationsWereMet())
}

func retrySnapshotRows(status service.BaiduNetdiskUploadJobStatus, localPath string, size int, sha string, archiveVersion, fileCount int) *sqlmock.Rows {
	failurePhase := service.BaiduUploadFailureUploading
	if archiveVersion < 2 {
		failurePhase = service.BaiduUploadFailureNone
	}
	return sqlmock.NewRows([]string{"status", "local_path", "remote_path", "baidu_upload_id", "file_size", "sha256", "archive_version", "failure_phase", "file_count"}).
		AddRow(status, localPath, "/apps/sub2api/a.zip", "upload-1", size, sha, archiveVersion, failurePhase, fileCount)
}

func TestBaiduUploadAdapterRetryJobKeepsExistingArchiveAndRetriesAllItems(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()
	archivePath := filepath.Join(t.TempDir(), "audit-batch.tar.gz")
	archive := []byte("archive")
	archiveSHA := retryTestDigest(archive)
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), archiveSHA, 2, 2))
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), archiveSHA, 2, 2))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)).AddRow(int64(34)))
	mock.ExpectExec(regexp.QuoteMeta(retryJobUpdateSQL)).
		WithArgs(int64(42), service.BaiduUploadJobReady, true).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(retryItemsUpdateSQL)).
		WithArgs(int64(42), service.BaiduUploadItemPackaged).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT ` + baiduUploadJobColumns + ` FROM request_audit_upload_jobs j` + baiduUploadJobItemsAggregateJoin + ` WHERE j.id=$1`)).
		WithArgs(int64(42)).
		WillReturnRows(retryAggregatedJobRows(now, archivePath, int64(len(archive)), archiveSHA, service.BaiduUploadJobReady, 2))
	mock.ExpectCommit()

	result, err := adapter.RetryJob(context.Background(), 42)

	require.NoError(t, err)
	require.Equal(t, service.BaiduNetdiskUploadRetryJobRequeued, result.Disposition)
	require.NotNil(t, result.Job)
	job := *result.Job
	require.Equal(t, int64(42), job.ID)
	require.Zero(t, job.ItemID)
	require.Empty(t, job.ModelName)
	require.Equal(t, 2, job.FileCount)
	require.Equal(t, archivePath, job.LocalPath)
	require.Equal(t, service.BaiduUploadJobReady, job.Status)
	require.Zero(t, job.Attempts)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobKeepsValidV1JobReady(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()
	archivePath := filepath.Join(t.TempDir(), "audit.tar.gz")
	archive := []byte("legacy archive")
	archiveSHA := retryTestDigest(archive)
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), archiveSHA, 1, 1))
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), archiveSHA, 1, 1))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)))
	mock.ExpectExec(regexp.QuoteMeta(retryJobUpdateSQL)).
		WithArgs(int64(42), service.BaiduUploadJobReady, true).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(retryItemsUpdateSQL)).
		WithArgs(int64(42), service.BaiduUploadItemPackaged).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT ` + baiduUploadJobColumns + ` FROM request_audit_upload_jobs j` + baiduUploadJobItemsAggregateJoin + ` WHERE j.id=$1`)).
		WithArgs(int64(42)).
		WillReturnRows(retryV1ReadyJobRows(now, archivePath, int64(len(archive)), archiveSHA))
	mock.ExpectCommit()

	result, err := adapter.RetryJob(context.Background(), 42)

	require.NoError(t, err)
	require.Equal(t, service.BaiduNetdiskUploadRetryJobRequeued, result.Disposition)
	require.NotNil(t, result.Job)
	require.Equal(t, int64(42), result.Job.ID)
	require.Equal(t, int64(33), result.Job.ItemID)
	require.Equal(t, service.BaiduUploadJobReady, result.Job.Status)
	require.Equal(t, 1, result.Job.ArchiveVersion)
	require.Equal(t, archivePath, result.Job.LocalPath)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobRequeuesLegacyItemWhenArchiveIsMissing(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	missingPath := filepath.Join(t.TempDir(), "missing.tar.gz")

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, missingPath, 100, strings.Repeat("a", 64), 1, 1))
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, missingPath, 100, strings.Repeat("a", 64), 1, 1))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)))
	mock.ExpectExec(regexp.QuoteMeta(retryLegacyItemsDetachSQL)).
		WithArgs(int64(42)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(retryLegacyJobDeleteSQL)).
		WithArgs(int64(42)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	result, err := adapter.RetryJob(context.Background(), 42)

	require.NoError(t, err)
	require.Equal(t, service.BaiduNetdiskUploadRetryRequeuedForReplanning, result.Disposition)
	require.Nil(t, result.Job)
	require.Equal(t, int64(42), result.RetiredJobID)
	require.Equal(t, []int64{33}, result.RequeuedItemIDs)
	require.NoFileExists(t, missingPath)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobRequeuesLegacyItemWhenArchiveIsCorrupt(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	trustedRoot := t.TempDir()
	adapter := &baiduUploadServiceAdapter{db: db, trustedUploadRoot: trustedRoot}
	archivePath := filepath.Join(trustedRoot, "corrupt.tar.gz")
	archive := []byte("corrupt archive")
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), strings.Repeat("f", 64), 1, 1))
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), strings.Repeat("f", 64), 1, 1))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)))
	mock.ExpectExec(regexp.QuoteMeta(retryLegacyItemsDetachSQL)).
		WithArgs(int64(42)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(retryLegacyJobDeleteSQL)).
		WithArgs(int64(42)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	result, err := adapter.RetryJob(context.Background(), 42)

	require.NoError(t, err)
	require.Equal(t, service.BaiduNetdiskUploadRetryRequeuedForReplanning, result.Disposition)
	require.Nil(t, result.Job)
	require.Equal(t, int64(42), result.RetiredJobID)
	require.Equal(t, []int64{33}, result.RequeuedItemIDs)
	require.NoFileExists(t, archivePath)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobRejectsCorruptArchiveOutsideTrustedUploadRoot(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	trustedRoot := t.TempDir()
	archivePath := filepath.Join(t.TempDir(), "corrupt.tar.gz")
	archive := []byte("corrupt archive")
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))
	renameCalls := 0
	removeCalls := 0
	adapter := &baiduUploadServiceAdapter{
		db:                db,
		trustedUploadRoot: trustedRoot,
		renameRetryFileAt: func(oldDirFD int, oldName string, newDirFD int, newName string) error {
			renameCalls++
			return renameBaiduRetryFileAt(oldDirFD, oldName, newDirFD, newName)
		},
		removeRetryFileAt: func(dirFD int, name string) error {
			removeCalls++
			return removeBaiduRetryFileAt(dirFD, name)
		},
	}

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), strings.Repeat("f", 64), 1, 1))

	result, err := adapter.RetryJob(context.Background(), 42)

	require.ErrorContains(t, err, "trusted upload root")
	require.Empty(t, result)
	require.Zero(t, renameCalls)
	require.Zero(t, removeCalls)
	require.FileExists(t, archivePath)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobRejectsCorruptArchiveThroughSymlinkDirectory(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	trustedRoot := t.TempDir()
	outsideRoot := t.TempDir()
	symlinkDir := filepath.Join(trustedRoot, "escape")
	require.NoError(t, os.Symlink(outsideRoot, symlinkDir))
	archivePath := filepath.Join(symlinkDir, "corrupt.tar.gz")
	archive := []byte("corrupt archive")
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))
	renameCalls := 0
	removeCalls := 0
	adapter := &baiduUploadServiceAdapter{
		db:                db,
		trustedUploadRoot: trustedRoot,
		renameRetryFileAt: func(oldDirFD int, oldName string, newDirFD int, newName string) error {
			renameCalls++
			return renameBaiduRetryFileAt(oldDirFD, oldName, newDirFD, newName)
		},
		removeRetryFileAt: func(dirFD int, name string) error {
			removeCalls++
			return removeBaiduRetryFileAt(dirFD, name)
		},
	}

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), strings.Repeat("f", 64), 1, 1))

	result, err := adapter.RetryJob(context.Background(), 42)

	require.ErrorContains(t, err, "trusted upload root")
	require.Empty(t, result)
	require.Zero(t, renameCalls)
	require.Zero(t, removeCalls)
	require.FileExists(t, archivePath)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestResolveTrustedBaiduRetryArchivePathRejectsUnsafeRootsAndPaths(t *testing.T) {
	trustedRoot := t.TempDir()
	outsideRoot := t.TempDir()
	outsidePath := filepath.Join(outsideRoot, "corrupt.tar.gz")
	require.NoError(t, os.WriteFile(outsidePath, []byte("corrupt archive"), 0o600))
	rootFile := filepath.Join(t.TempDir(), "not-a-directory")
	require.NoError(t, os.WriteFile(rootFile, []byte("root file"), 0o600))

	tests := []struct {
		name      string
		root      string
		localPath string
	}{
		{name: "empty root", root: "", localPath: outsidePath},
		{name: "unparseable root", root: string([]byte{0}), localPath: outsidePath},
		{name: "root is a file", root: rootFile, localPath: rootFile},
		{name: "root itself", root: trustedRoot, localPath: trustedRoot},
		{
			name:      "parent traversal escape",
			root:      trustedRoot,
			localPath: trustedRoot + string(filepath.Separator) + ".." + string(filepath.Separator) + filepath.Base(outsideRoot) + string(filepath.Separator) + filepath.Base(outsidePath),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resolved, err := resolveTrustedBaiduRetryArchivePath(test.root, test.localPath)

			require.Error(t, err)
			require.Equal(t, baiduRetryArchiveTarget{}, resolved)
		})
	}
}

func TestBaiduUploadAdapterRetryJobRollsBackWhenCorruptArchiveRemovalFails(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	removeErr := errors.New("archive removal denied")
	trustedRoot := t.TempDir()
	adapter := &baiduUploadServiceAdapter{
		db:                db,
		trustedUploadRoot: trustedRoot,
		removeRetryFileAt: func(int, string) error {
			return removeErr
		},
	}
	archivePath := filepath.Join(trustedRoot, "corrupt.tar.gz")
	archive := []byte("corrupt archive")
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), strings.Repeat("f", 64), 1, 1))
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), strings.Repeat("f", 64), 1, 1))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)))
	mock.ExpectRollback()

	result, err := adapter.RetryJob(context.Background(), 42)

	require.ErrorIs(t, err, removeErr)
	require.Empty(t, result)
	require.FileExists(t, archivePath)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobDoesNotDeletePathReplacementAfterInspection(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	trustedRoot := t.TempDir()
	archivePath := filepath.Join(trustedRoot, "corrupt.tar.gz")
	displacedPath := archivePath + ".inspected"
	archive := []byte("corrupt archive")
	replacement := []byte("replacement must survive")
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))
	removeCalls := 0
	adapter := &baiduUploadServiceAdapter{
		db:                db,
		trustedUploadRoot: trustedRoot,
		renameRetryFileAt: func(oldDirFD int, oldName string, newDirFD int, newName string) error {
			if err := os.Rename(archivePath, displacedPath); err != nil {
				return err
			}
			if err := os.WriteFile(archivePath, replacement, 0o600); err != nil {
				return err
			}
			return renameBaiduRetryFileAt(oldDirFD, oldName, newDirFD, newName)
		},
		removeRetryFileAt: func(dirFD int, name string) error {
			removeCalls++
			return removeBaiduRetryFileAt(dirFD, name)
		},
	}

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), strings.Repeat("f", 64), 1, 1))
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), strings.Repeat("f", 64), 1, 1))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)))
	mock.ExpectRollback()

	result, err := adapter.RetryJob(context.Background(), 42)

	require.ErrorContains(t, err, "upload archive changed before removal")
	require.Empty(t, result)
	require.Zero(t, removeCalls)
	require.FileExists(t, displacedPath)
	restored, readErr := os.ReadFile(archivePath)
	require.NoError(t, readErr)
	require.Equal(t, replacement, restored)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobDoesNotDeleteArchiveWhenParentMovesOutsideTrustedRoot(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	trustedRoot := t.TempDir()
	parentDir := filepath.Join(trustedRoot, "account")
	require.NoError(t, os.Mkdir(parentDir, 0o700))
	outsideRoot := t.TempDir()
	movedParent := filepath.Join(outsideRoot, "account-moved")
	archivePath := filepath.Join(parentDir, "corrupt.tar.gz")
	archive := []byte("corrupt archive")
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))
	renameCalls := 0
	removeCalls := 0
	adapter := &baiduUploadServiceAdapter{
		db:                db,
		trustedUploadRoot: trustedRoot,
		renameRetryFileAt: func(oldDirFD int, oldName string, newDirFD int, newName string) error {
			renameCalls++
			require.NoError(t, os.Rename(parentDir, movedParent))
			require.NoError(t, os.Symlink(movedParent, parentDir))
			return renameBaiduRetryFileAt(oldDirFD, oldName, newDirFD, newName)
		},
		removeRetryFileAt: func(dirFD int, name string) error {
			removeCalls++
			return removeBaiduRetryFileAt(dirFD, name)
		},
	}

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), strings.Repeat("f", 64), 1, 1))
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), strings.Repeat("f", 64), 1, 1))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)))
	mock.ExpectRollback()

	result, err := adapter.RetryJob(context.Background(), 42)

	require.ErrorContains(t, err, "trusted upload root")
	require.Empty(t, result)
	require.Equal(t, 1, renameCalls)
	require.Zero(t, removeCalls)
	require.FileExists(t, filepath.Join(movedParent, "corrupt.tar.gz"))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobRemovesCorruptArchiveUsingExactPath(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	trustedRoot := t.TempDir()
	adapter := &baiduUploadServiceAdapter{db: db, trustedUploadRoot: trustedRoot}
	archivePath := filepath.Join(trustedRoot, "corrupt.tar.gz ")
	archive := []byte("corrupt archive")
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), strings.Repeat("f", 64), 1, 1))
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), strings.Repeat("f", 64), 1, 1))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)))
	mock.ExpectExec(regexp.QuoteMeta(retryLegacyItemsDetachSQL)).
		WithArgs(int64(42)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(retryLegacyJobDeleteSQL)).
		WithArgs(int64(42)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	result, err := adapter.RetryJob(context.Background(), 42)

	require.NoError(t, err)
	require.Equal(t, service.BaiduNetdiskUploadRetryRequeuedForReplanning, result.Disposition)
	require.NoFileExists(t, archivePath)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobCanRetryAsMissingAfterCorruptRemovalCommitFails(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	trustedRoot := t.TempDir()
	adapter := &baiduUploadServiceAdapter{db: db, trustedUploadRoot: trustedRoot}
	archivePath := filepath.Join(trustedRoot, "corrupt.tar.gz")
	archive := []byte("corrupt archive")
	expectedSHA := strings.Repeat("f", 64)
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))

	expectLegacyRetry := func() {
		mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
			WithArgs(int64(42)).
			WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), expectedSHA, 1, 1))
		mock.ExpectBegin()
		mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
			WithArgs(int64(42)).
			WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), expectedSHA, 1, 1))
		mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
			WithArgs(int64(42)).
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)))
		mock.ExpectExec(regexp.QuoteMeta(retryLegacyItemsDetachSQL)).
			WithArgs(int64(42)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec(regexp.QuoteMeta(retryLegacyJobDeleteSQL)).
			WithArgs(int64(42)).
			WillReturnResult(sqlmock.NewResult(0, 1))
	}

	commitErr := errors.New("commit failed")
	expectLegacyRetry()
	mock.ExpectCommit().WillReturnError(commitErr)

	_, err = adapter.RetryJob(context.Background(), 42)

	require.ErrorIs(t, err, commitErr)
	require.NoFileExists(t, archivePath)

	expectLegacyRetry()
	mock.ExpectCommit()

	result, err := adapter.RetryJob(context.Background(), 42)

	require.NoError(t, err)
	require.Equal(t, service.BaiduNetdiskUploadRetryRequeuedForReplanning, result.Disposition)
	require.Equal(t, int64(42), result.RetiredJobID)
	require.Equal(t, []int64{33}, result.RequeuedItemIDs)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobRechecksLegacyArchiveAfterLock(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	inspectionCalls := 0
	adapter := &baiduUploadServiceAdapter{
		db: db,
		inspectRetryFile: func(string, int64, string) (baiduRetryArchiveInspection, error) {
			inspectionCalls++
			if inspectionCalls == 1 {
				return baiduRetryArchiveInspection{State: baiduRetryArchiveValid}, nil
			}
			return baiduRetryArchiveInspection{State: baiduRetryArchiveMissing}, nil
		},
	}
	archivePath := filepath.Join(t.TempDir(), "archive.tar.gz")
	archive := []byte("valid before lock")
	archiveSHA := retryTestDigest(archive)
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), archiveSHA, 1, 1))
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), archiveSHA, 1, 1))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)))
	mock.ExpectExec(regexp.QuoteMeta(retryLegacyItemsDetachSQL)).
		WithArgs(int64(42)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(retryLegacyJobDeleteSQL)).
		WithArgs(int64(42)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	result, err := adapter.RetryJob(context.Background(), 42)

	require.NoError(t, err)
	require.Equal(t, 2, inspectionCalls)
	require.Equal(t, service.BaiduNetdiskUploadRetryRequeuedForReplanning, result.Disposition)
	require.Equal(t, int64(42), result.RetiredJobID)
	require.Equal(t, []int64{33}, result.RequeuedItemIDs)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobRepackagesMissingArchiveForV2Batch(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	missingPath := filepath.Join(t.TempDir(), "missing-batch.tar.gz")

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, missingPath, 100, strings.Repeat("a", 64), 2, 2))
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, missingPath, 100, strings.Repeat("a", 64), 2, 2))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)).AddRow(int64(34)))
	mock.ExpectExec(regexp.QuoteMeta(retryJobUpdateSQL)).
		WithArgs(int64(42), service.BaiduUploadJobPackaging, false).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM request_audit_upload_job_parts WHERE job_id=$1`)).
		WithArgs(int64(42)).
		WillReturnResult(sqlmock.NewResult(0, 3))
	mock.ExpectExec(regexp.QuoteMeta(retryItemsUpdateSQL)).
		WithArgs(int64(42), service.BaiduUploadItemPackaged).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT ` + baiduUploadJobColumns + ` FROM request_audit_upload_jobs j` + baiduUploadJobItemsAggregateJoin + ` WHERE j.id=$1`)).
		WithArgs(int64(42)).
		WillReturnRows(retryV2RepackagingJobRows(time.Now().UTC()))
	mock.ExpectCommit()

	result, err := adapter.RetryJob(context.Background(), 42)

	require.NoError(t, err)
	require.Equal(t, service.BaiduNetdiskUploadRetryJobRequeued, result.Disposition)
	require.NotNil(t, result.Job)
	job := *result.Job
	require.Equal(t, service.BaiduUploadJobPackaging, job.Status)
	require.Equal(t, 2, job.FileCount)
	require.Empty(t, job.LocalPath)
	require.Equal(t, "/apps/sub2api/a.zip", job.RemotePath)
	require.Empty(t, job.UploadID)
	require.Equal(t, service.BaiduUploadFailureNone, job.FailurePhase)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobRepackagesCorruptArchiveForV2Batch(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	trustedRoot := t.TempDir()
	adapter := &baiduUploadServiceAdapter{db: db, trustedUploadRoot: trustedRoot}
	archivePath := filepath.Join(trustedRoot, "corrupt-batch.tar.gz")
	archive := []byte("corrupt batch")
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), strings.Repeat("f", 64), 2, 2))
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), strings.Repeat("f", 64), 2, 2))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)).AddRow(int64(34)))
	mock.ExpectExec(regexp.QuoteMeta(retryJobUpdateSQL)).
		WithArgs(int64(42), service.BaiduUploadJobPackaging, false).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM request_audit_upload_job_parts WHERE job_id=$1`)).
		WithArgs(int64(42)).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectExec(regexp.QuoteMeta(retryItemsUpdateSQL)).
		WithArgs(int64(42), service.BaiduUploadItemPackaged).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT ` + baiduUploadJobColumns + ` FROM request_audit_upload_jobs j` + baiduUploadJobItemsAggregateJoin + ` WHERE j.id=$1`)).
		WithArgs(int64(42)).
		WillReturnRows(retryV2RepackagingJobRows(time.Now().UTC()))
	mock.ExpectCommit()

	result, err := adapter.RetryJob(context.Background(), 42)

	require.NoError(t, err)
	require.Equal(t, service.BaiduNetdiskUploadRetryJobRequeued, result.Disposition)
	require.NotNil(t, result.Job)
	job := *result.Job
	require.Equal(t, service.BaiduUploadJobPackaging, job.Status)
	require.Equal(t, 2, job.FileCount)
	require.NoFileExists(t, archivePath)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobKeepsV2FailedWhenCorruptArchiveRemovalFails(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	trustedRoot := t.TempDir()
	archivePath := filepath.Join(trustedRoot, "corrupt-batch.tar.gz")
	archive := []byte("corrupt batch")
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))
	adapter := &baiduUploadServiceAdapter{
		db: db, trustedUploadRoot: trustedRoot,
		removeRetryFileAt: func(int, string) error { return errors.New("forced v2 quarantine removal failure") },
	}

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), strings.Repeat("f", 64), 2, 2))
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), strings.Repeat("f", 64), 2, 2))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)).AddRow(int64(34)))
	mock.ExpectRollback()

	_, err = adapter.RetryJob(context.Background(), 42)

	require.ErrorContains(t, err, "forced v2 quarantine removal failure")
	require.FileExists(t, archivePath)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobLocksJobBeforeItemsAndRejectsNonFailedJob(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobReady, "/tmp/a.tar.gz", 100, strings.Repeat("a", 64), 1, 1))

	_, err = adapter.RetryJob(context.Background(), 42)

	require.ErrorIs(t, err, sql.ErrNoRows)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobRejectsMissingJob(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnError(sql.ErrNoRows)

	_, err = adapter.RetryJob(context.Background(), 42)

	require.ErrorIs(t, err, sql.ErrNoRows)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobRejectsJobWithoutItems(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, "", 0, "", 1, 1))
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, "", 0, "", 1, 1))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectRollback()

	_, err = adapter.RetryJob(context.Background(), 42)

	require.EqualError(t, err, "failed upload job has no items")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobRollsBackWhenItemBatchChanges(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	archivePath := filepath.Join(t.TempDir(), "audit-batch.tar.gz")
	archive := []byte("archive")
	archiveSHA := retryTestDigest(archive)
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), archiveSHA, 2, 2))
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), archiveSHA, 2, 2))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)).AddRow(int64(34)))
	mock.ExpectExec(regexp.QuoteMeta(retryJobUpdateSQL)).
		WithArgs(int64(42), service.BaiduUploadJobReady, true).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(retryItemsUpdateSQL)).
		WithArgs(int64(42), service.BaiduUploadItemPackaged).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectRollback()

	_, err = adapter.RetryJob(context.Background(), 42)

	require.EqualError(t, err, "retried upload item count changed: locked 2, updated 1")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobReturnsUnexpectedArchiveStatError(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	invalidPath := string([]byte{'/', 't', 'm', 'p', '/', 0, 'a'})

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, invalidPath, 100, strings.Repeat("a", 64), 1, 1))

	_, err = adapter.RetryJob(context.Background(), 42)

	require.Error(t, err)
	require.False(t, errors.Is(err, os.ErrNotExist))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobRejectsNonRegularArchiveWithoutStartingTransaction(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	directoryPath := filepath.Join(t.TempDir(), "archive.tar.gz")
	require.NoError(t, os.Mkdir(directoryPath, 0o700))

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, directoryPath, 100, strings.Repeat("a", 64), 1, 1))

	_, err = adapter.RetryJob(context.Background(), 42)

	require.EqualError(t, err, "upload archive path is not a regular file")
	require.DirExists(t, directoryPath)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobRollsBackWhenArtifactMetadataChangesAfterValidation(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	archivePath := filepath.Join(t.TempDir(), "archive.tar.gz")
	archive := []byte("archive")
	archiveSHA := retryTestDigest(archive)
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), archiveSHA, 2, 2))
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive)+1, archiveSHA, 2, 2))
	mock.ExpectRollback()

	_, err = adapter.RetryJob(context.Background(), 42)

	require.EqualError(t, err, "upload retry state changed")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadAdapterRetryJobRollsBackWhenStatusChangesAfterValidation(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	archivePath := filepath.Join(t.TempDir(), "archive.tar.gz")
	archive := []byte("archive")
	archiveSHA := retryTestDigest(archive)
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))

	mock.ExpectQuery(regexp.QuoteMeta(retryJobSnapshotSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobFailed, archivePath, len(archive), archiveSHA, 2, 2))
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(retryJobLockSQL)).
		WithArgs(int64(42)).
		WillReturnRows(retrySnapshotRows(service.BaiduUploadJobReady, archivePath, len(archive), archiveSHA, 2, 2))
	mock.ExpectRollback()

	_, err = adapter.RetryJob(context.Background(), 42)

	require.EqualError(t, err, "upload retry state changed")
	require.NoError(t, mock.ExpectationsWereMet())
}

func requireBaiduUploadQueueRepository(t *testing.T, adapter *baiduUploadServiceAdapter) service.BaiduNetdiskUploadQueueRepository {
	t.Helper()
	queue, ok := any(adapter).(service.BaiduNetdiskUploadQueueRepository)
	require.True(t, ok, "upload adapter must implement the batch upload queue contract")
	return queue
}

func TestBaiduUploadQueueClaimsReadyBatchAndAllItems(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	queue := requireBaiduUploadQueueRepository(t, adapter)
	now := time.Now().UTC()
	until := now.Add(time.Minute)

	mock.ExpectBegin()
	expectBatchAccountLock(mock, 7, true, "authorized", "worker", true, "/apps/sub2api")
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j.*j.target_account_id=\$1.*j.status='ready'.*FOR UPDATE OF j SKIP LOCKED LIMIT 1`).
		WithArgs(int64(7), 5).
		WillReturnRows(batchJobRows().AddRow(batchJobValues(55, service.BaiduUploadJobReady, service.BaiduUploadFailureNone, 1, nil, "", now)...))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(1)))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET status='uploading'.*lease_owner=\$2.*lease_expires_at=\$3.*attempt_count=\$4.*failure_phase=''.*WHERE id=\$1.*\$3>CLOCK_TIMESTAMP\(\)`).
		WithArgs(int64(55), "worker", until, 2).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE request_audit_upload_items SET status='packaged',last_error='',updated_at=NOW\(\) WHERE job_id=\$1`).
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	job, claimed, err := queue.ClaimNextUploadJob(context.Background(), 7, " worker ", now, until, 5)

	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, service.BaiduUploadJobUploading, job.Status)
	require.Equal(t, "worker", job.LeaseOwner)
	require.Equal(t, 2, job.Attempts)
	require.True(t, job.AttemptCharged)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadQueueClaimsFailedUploadWhenBackoffIsDue(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	queue := requireBaiduUploadQueueRepository(t, adapter)
	now := time.Date(2026, time.August, 17, 12, 0, 0, 0, time.UTC)
	until := now.Add(time.Minute)
	failedAt := now.Add(-5 * time.Minute)
	jobValues := batchJobValues(55, service.BaiduUploadJobFailed, service.BaiduUploadFailureUploading, 4, nil, "", failedAt)

	mock.ExpectBegin()
	expectBatchAccountLock(mock, 7, true, "authorized", "worker", true, "/apps/sub2api")
	mock.ExpectQuery(claimFailedUploadWithBackoffPattern).
		WithArgs(int64(7), 5).
		WillReturnRows(batchJobRows().AddRow(jobValues...))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(1)))
	mock.ExpectExec(`UPDATE request_audit_upload_jobs SET status='uploading',lease_owner=\$2,lease_expires_at=\$3,attempt_count=\$4,failure_phase='',last_error='',updated_at=NOW\(\) WHERE id=\$1 AND \$3>CLOCK_TIMESTAMP\(\)`).
		WithArgs(int64(55), "worker", until, 5).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE request_audit_upload_items SET status='packaged',last_error='',updated_at=NOW\(\) WHERE job_id=\$1`).
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j WHERE j.id=\$1 FOR UPDATE OF j`).
		WithArgs(int64(55)).
		WillReturnRows(batchJobRows().AddRow(batchJobValues(55, service.BaiduUploadJobUploading, service.BaiduUploadFailureNone, 5, until, "worker", now)...))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(1)))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET status=CASE WHEN \$4 THEN 'ready' ELSE 'uploading' END.*attempt_count=CASE WHEN \$4 THEN GREATEST\(attempt_count-1,0\) ELSE attempt_count END.*lease_expires_at=CASE WHEN \$4 THEN NULL ELSE CLOCK_TIMESTAMP\(\)-INTERVAL '1 second' END`).
		WithArgs(int64(55), "quota unavailable", "worker", true).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE request_audit_upload_items SET status='packaged',last_error='',updated_at=NOW\(\) WHERE job_id=\$1`).
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	job, claimed, err := queue.ClaimNextUploadJob(context.Background(), 7, "worker", now, until, 5)

	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, service.BaiduUploadJobUploading, job.Status)
	require.Equal(t, 5, job.Attempts)
	require.True(t, job.AttemptCharged)
	count, applied, err := queue.RequeueLeasedUpload(context.Background(), job.ID, "worker", "quota unavailable", job.AttemptCharged)
	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, 1, count)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadQueueExpiredTakeoverRequeueDoesNotRefundHistoricalAttempt(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	queue := requireBaiduUploadQueueRepository(t, adapter)
	now := time.Date(2026, time.August, 17, 12, 0, 0, 0, time.UTC)
	until := now.Add(time.Minute)

	mock.ExpectBegin()
	expectBatchAccountLock(mock, 7, true, "authorized", "worker", true, "/apps/sub2api")
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j.*j.status='uploading'.*FOR UPDATE OF j SKIP LOCKED LIMIT 1`).
		WithArgs(int64(7), 5).
		WillReturnRows(batchJobRows().AddRow(batchJobValues(55, service.BaiduUploadJobUploading, service.BaiduUploadFailureNone, 5, now.Add(-time.Second), "old-worker", now)...))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(1)))
	mock.ExpectExec(`UPDATE request_audit_upload_jobs SET status='uploading'.*attempt_count=\$4.*WHERE id=\$1`).
		WithArgs(int64(55), "worker", until, 5).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE request_audit_upload_items SET status='packaged',last_error='',updated_at=NOW\(\) WHERE job_id=\$1`).
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j WHERE j.id=\$1 FOR UPDATE OF j`).
		WithArgs(int64(55)).
		WillReturnRows(batchJobRows().AddRow(batchJobValues(55, service.BaiduUploadJobUploading, service.BaiduUploadFailureNone, 5, until, "worker", now)...))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(1)))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET status=CASE WHEN \$4 THEN 'ready' ELSE 'uploading' END.*attempt_count=CASE WHEN \$4 THEN GREATEST\(attempt_count-1,0\) ELSE attempt_count END.*lease_expires_at=CASE WHEN \$4 THEN NULL ELSE CLOCK_TIMESTAMP\(\)-INTERVAL '1 second' END`).
		WithArgs(int64(55), "quota unavailable", "worker", false).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE request_audit_upload_items SET status='packaged',last_error='',updated_at=NOW\(\) WHERE job_id=\$1`).
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	retryNow := now.Add(time.Second)
	retryUntil := retryNow.Add(time.Minute)
	mock.ExpectBegin()
	expectBatchAccountLock(mock, 7, true, "authorized", "worker-2", true, "/apps/sub2api")
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j.*j.status='uploading'.*FOR UPDATE OF j SKIP LOCKED LIMIT 1`).
		WithArgs(int64(7), 5).
		WillReturnRows(batchJobRows().AddRow(batchJobValues(55, service.BaiduUploadJobUploading, service.BaiduUploadFailureNone, 5, now.Add(-time.Second), "", retryNow)...))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(1)))
	mock.ExpectExec(`UPDATE request_audit_upload_jobs SET status='uploading'.*attempt_count=\$4.*WHERE id=\$1`).
		WithArgs(int64(55), "worker-2", retryUntil, 5).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE request_audit_upload_items SET status='packaged',last_error='',updated_at=NOW\(\) WHERE job_id=\$1`).
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	job, claimed, err := queue.ClaimNextUploadJob(context.Background(), 7, "worker", now, until, 5)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, 5, job.Attempts)
	require.False(t, job.AttemptCharged)
	count, applied, err := queue.RequeueLeasedUpload(context.Background(), job.ID, "worker", "quota unavailable", job.AttemptCharged)
	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, 1, count)
	reclaimed, claimed, err := queue.ClaimNextUploadJob(context.Background(), 7, "worker-2", retryNow, retryUntil, 5)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, 5, reclaimed.Attempts)
	require.False(t, reclaimed.AttemptCharged)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadQueueDoesNotClaimFailedUploadBeforeBackoffIsDue(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	queue := requireBaiduUploadQueueRepository(t, adapter)
	now := time.Date(2026, time.August, 17, 12, 0, 0, 0, time.UTC)
	until := now.Add(time.Minute)

	mock.ExpectBegin()
	expectBatchAccountLock(mock, 7, true, "authorized", "worker", true, "/apps/sub2api")
	mock.ExpectQuery(claimFailedUploadWithBackoffPattern).
		WithArgs(int64(7), 5).
		WillReturnRows(batchJobRows())
	mock.ExpectRollback()

	job, claimed, err := queue.ClaimNextUploadJob(context.Background(), 7, "worker", now, until, 5)

	require.NoError(t, err)
	require.False(t, claimed)
	require.Empty(t, job)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadQueueFailsLeasedBatchAtomically(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	queue := requireBaiduUploadQueueRepository(t, adapter)
	now := time.Now().UTC()
	jobValues := batchJobValues(55, service.BaiduUploadJobUploading, service.BaiduUploadFailureNone, 2, now.Add(time.Minute), "worker", now)
	jobValues[15] = 2
	jobValues[16] = int64(20)

	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j WHERE j.id=\$1 FOR UPDATE OF j`).
		WithArgs(int64(55)).
		WillReturnRows(batchJobRows().AddRow(jobValues...))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(1)).AddRow(int64(2)))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET status='failed',failure_phase='uploading'.*attempt_count=CASE WHEN \$4 THEN 2147483647 ELSE attempt_count END.*WHERE id=\$1.*status='uploading'.*lease_owner=\$3`).
		WithArgs(int64(55), "access_token=***", "worker", false).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE request_audit_upload_items SET status='failed',attempt_count=\$2,last_error=\$3,updated_at=NOW\(\) WHERE job_id=\$1`).
		WithArgs(int64(55), 2, "access_token=***").
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectCommit()

	count, applied, err := queue.FailLeasedUpload(context.Background(), 55, "worker", "access_token=secret", false)

	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, 2, count)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadQueueRequeuesLeasedBatchWithoutDetachingItems(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	queue := requireBaiduUploadQueueRepository(t, adapter)
	now := time.Now().UTC()

	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j WHERE j.id=\$1 FOR UPDATE OF j`).
		WithArgs(int64(55)).
		WillReturnRows(batchJobRows().AddRow(batchJobValues(55, service.BaiduUploadJobUploading, service.BaiduUploadFailureNone, 2, now.Add(time.Minute), "worker", now)...))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(1)))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET status=CASE WHEN \$4 THEN 'ready' ELSE 'uploading' END,failure_phase='',last_error=\$2,attempt_count=CASE WHEN \$4 THEN GREATEST\(attempt_count-1,0\) ELSE attempt_count END.*WHERE id=\$1.*status='uploading'.*lease_owner=\$3`).
		WithArgs(int64(55), "quota unavailable", "worker", true).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE request_audit_upload_items SET status='packaged',last_error='',updated_at=NOW\(\) WHERE job_id=\$1`).
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	count, applied, err := queue.RequeueLeasedUpload(context.Background(), 55, "worker", "quota unavailable", true)

	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, 1, count)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadQueueCheckpointsUploadIDUnderCurrentLease(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	checkpoint, ok := any(adapter).(service.BaiduNetdiskUploadCheckpointRepository)
	require.True(t, ok)

	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET baidu_upload_id=\$3,updated_at=NOW\(\) WHERE id=\$1 AND status='uploading' AND lease_owner=\$2 AND lease_expires_at IS NOT NULL AND lease_expires_at>NOW\(\) AND lease_expires_at>CLOCK_TIMESTAMP\(\)`).
		WithArgs(int64(55), "worker", "upload-2").
		WillReturnResult(sqlmock.NewResult(0, 1))

	applied, err := checkpoint.UpdateLeasedUploadCheckpoint(context.Background(), 55, " worker ", " upload-2 ")

	require.NoError(t, err)
	require.True(t, applied)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadQueueRequeuesInvalidArtifactForPackaging(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Now().UTC()
	jobValues := batchJobValues(55, service.BaiduUploadJobUploading, service.BaiduUploadFailureNone, 2, now.Add(time.Minute), "worker", now)
	jobValues[15] = 2
	jobValues[16] = int64(20)

	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j WHERE j.id=\$1 FOR UPDATE OF j`).
		WithArgs(int64(55)).
		WillReturnRows(batchJobRows().AddRow(jobValues...))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(1)).AddRow(int64(2)))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET status='packaging',failure_phase='',last_error=\$2,attempt_count=CASE WHEN \$4 THEN GREATEST\(attempt_count-1,0\) ELSE attempt_count END,local_path='',file_size=0,sha256='',baidu_upload_id=''.*lease_expires_at=CASE WHEN \$4 THEN NULL ELSE CLOCK_TIMESTAMP\(\)-INTERVAL '1 second' END.*WHERE id=\$1.*status='uploading'.*lease_owner=\$3.*lease_expires_at>NOW\(\).*lease_expires_at>CLOCK_TIMESTAMP\(\)`).
		WithArgs(int64(55), "invalid archive", "worker", true).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM request_audit_upload_job_parts WHERE job_id=$1`)).
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 3))
	mock.ExpectExec(`UPDATE request_audit_upload_items SET status='packaged',last_error='',updated_at=NOW\(\) WHERE job_id=\$1`).
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectCommit()

	count, applied, err := adapter.RequeueLeasedUploadForPackaging(context.Background(), 55, "worker", "invalid archive", true)

	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, 2, count)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBaiduUploadQueueRepackagesExpiredTakeoverWithoutMakingNextClaimFresh(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	adapter := &baiduUploadServiceAdapter{db: db}
	now := time.Date(2026, time.August, 17, 12, 0, 0, 0, time.UTC)
	until := now.Add(time.Minute)
	jobValues := batchJobValues(55, service.BaiduUploadJobUploading, service.BaiduUploadFailureNone, 5, until, "worker", now)
	jobValues[15] = 1

	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT .* FROM request_audit_upload_jobs AS j WHERE j.id=\$1 FOR UPDATE OF j`).
		WithArgs(int64(55)).
		WillReturnRows(batchJobRows().AddRow(jobValues...))
	mock.ExpectQuery(regexp.QuoteMeta(retryJobItemsLockSQL)).
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(1)))
	mock.ExpectExec(`(?s)UPDATE request_audit_upload_jobs SET status='packaging'.*attempt_count=CASE WHEN \$4 THEN GREATEST\(attempt_count-1,0\) ELSE attempt_count END.*lease_expires_at=CASE WHEN \$4 THEN NULL ELSE CLOCK_TIMESTAMP\(\)-INTERVAL '1 second' END`).
		WithArgs(int64(55), "invalid archive", "worker", false).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM request_audit_upload_job_parts WHERE job_id=$1`)).
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(`UPDATE request_audit_upload_items SET status='packaged',last_error='',updated_at=NOW\(\) WHERE job_id=\$1`).
		WithArgs(int64(55)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	retryNow := now.Add(2 * time.Second)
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

	count, applied, err := adapter.RequeueLeasedUploadForPackaging(context.Background(), 55, "worker", "invalid archive", false)
	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, 1, count)
	reclaimed, claimed, err := adapter.ClaimNextPackagingJob(context.Background(), 7, "worker-2", retryNow, retryUntil, 5)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, 5, reclaimed.Job.Attempts)
	require.False(t, reclaimed.Job.AttemptCharged)
	require.NoError(t, mock.ExpectationsWereMet())
}

func retryAggregatedJobRows(now time.Time, archivePath string, archiveSize int64, archiveSHA string, status service.BaiduNetdiskUploadJobStatus, fileCount int) *sqlmock.Rows {
	return sqlmock.NewRows(baiduUploadJobTestColumns()).AddRow(
		42, 7, 8, "/apps/sub2api/a.tar.gz", archivePath, "upload-1", archiveSize, archiveSHA, status, 0, "", nil, "", now, now,
		fileCount, 200, "2026-08-16", "gpt-5", 2, "v2:"+strings.Repeat("a", 64), "", nil, nil,
		"waiting", 0, "", nil, fileCount, 0, 0,
	)
}

func retryTestDigest(data []byte) string {
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}

func retryV1ReadyJobRows(now time.Time, archivePath string, archiveSize int64, archiveSHA string) *sqlmock.Rows {
	return sqlmock.NewRows(baiduUploadJobTestColumns()).AddRow(
		42, 7, 8, "/apps/sub2api/a.tar.gz", archivePath, "upload-1", archiveSize, archiveSHA, service.BaiduUploadJobReady, 0, "", nil, "", now, now,
		1, 100, "2026-08-16", "gpt-5", 1, "plan-key", "", int64(33), "gpt-5",
		"waiting", 0, "", nil, 1, 0, 0,
	)
}

func retryV2RepackagingJobRows(now time.Time) *sqlmock.Rows {
	return sqlmock.NewRows(baiduUploadJobTestColumns()).AddRow(
		42, 7, 8, "/apps/sub2api/a.zip", "", "", 0, "", service.BaiduUploadJobPackaging, 0, "", nil, "", now, now,
		2, 200, "2026-08-16", "gpt-5", 2, "v2:"+strings.Repeat("a", 64), "", nil, nil,
		"waiting", 0, "", nil, 2, 0, 0,
	)
}
