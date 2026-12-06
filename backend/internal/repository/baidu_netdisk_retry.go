package repository

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

// RetryJob resets a failed job and every item attached to it as one transaction.
// Existing archives can be uploaded again directly. Legacy single-item jobs
// with invalid archives are retired so their items can be planned again.
func (r *baiduUploadServiceAdapter) RetryJob(ctx context.Context, id int64) (service.BaiduNetdiskUploadRetryResult, error) {
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadRetryResult{}, errors.New("upload repository is unavailable")
	}
	type retrySnapshot struct {
		Status         service.BaiduNetdiskUploadJobStatus
		LocalPath      string
		RemotePath     string
		UploadID       string
		Size           int64
		SHA256         string
		ArchiveVersion int
		FailurePhase   service.BaiduNetdiskUploadFailurePhase
		FileCount      int
	}
	var snapshot retrySnapshot
	if err := r.db.QueryRowContext(ctx, `SELECT status,local_path,remote_path,baidu_upload_id,file_size,sha256,archive_version,failure_phase,file_count FROM request_audit_upload_jobs WHERE id=$1`, id).Scan(
		&snapshot.Status, &snapshot.LocalPath, &snapshot.RemotePath, &snapshot.UploadID,
		&snapshot.Size, &snapshot.SHA256, &snapshot.ArchiveVersion, &snapshot.FailurePhase, &snapshot.FileCount,
	); err != nil {
		return service.BaiduNetdiskUploadRetryResult{}, err
	}
	if snapshot.Status != service.BaiduUploadJobFailed {
		return service.BaiduNetdiskUploadRetryResult{}, sql.ErrNoRows
	}
	inspectArchive := inspectBaiduRetryArchive
	if strings.TrimSpace(r.trustedUploadRoot) != "" {
		inspectArchive = func(localPath string, expectedSize int64, expectedSHA string) (baiduRetryArchiveInspection, error) {
			return inspectTrustedBaiduRetryArchive(r.trustedUploadRoot, localPath, expectedSize, expectedSHA)
		}
	}
	if r.inspectRetryFile != nil {
		inspectArchive = r.inspectRetryFile
	}
	archiveInspection, err := inspectArchive(snapshot.LocalPath, snapshot.Size, snapshot.SHA256)
	if err != nil {
		return service.BaiduNetdiskUploadRetryResult{}, err
	}
	archiveAvailable := archiveInspection.State == baiduRetryArchiveValid
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return service.BaiduNetdiskUploadRetryResult{}, err
	}
	defer tx.Rollback()

	var locked retrySnapshot
	if err := tx.QueryRowContext(ctx, `SELECT status,local_path,remote_path,baidu_upload_id,file_size,sha256,archive_version,failure_phase,file_count FROM request_audit_upload_jobs WHERE id=$1 FOR UPDATE`, id).Scan(
		&locked.Status, &locked.LocalPath, &locked.RemotePath, &locked.UploadID,
		&locked.Size, &locked.SHA256, &locked.ArchiveVersion, &locked.FailurePhase, &locked.FileCount,
	); err != nil {
		return service.BaiduNetdiskUploadRetryResult{}, err
	}
	if locked != snapshot {
		return service.BaiduNetdiskUploadRetryResult{}, errors.New("upload retry state changed")
	}
	if locked.Status != service.BaiduUploadJobFailed {
		return service.BaiduNetdiskUploadRetryResult{}, sql.ErrNoRows
	}
	if locked.ArchiveVersion < 2 {
		archiveInspection, err = inspectArchive(locked.LocalPath, locked.Size, locked.SHA256)
		if err != nil {
			return service.BaiduNetdiskUploadRetryResult{}, err
		}
		archiveAvailable = archiveInspection.State == baiduRetryArchiveValid
	}
	itemIDs, err := lockBaiduRetryJobItemIDs(ctx, tx, id)
	if err != nil {
		return service.BaiduNetdiskUploadRetryResult{}, err
	}
	itemCount := len(itemIDs)
	if itemCount == 0 {
		return service.BaiduNetdiskUploadRetryResult{}, errors.New("failed upload job has no items")
	}
	if itemCount != locked.FileCount {
		return service.BaiduNetdiskUploadRetryResult{}, fmt.Errorf("failed upload item count mismatch: job=%d actual=%d", locked.FileCount, itemCount)
	}
	if !archiveAvailable && locked.ArchiveVersion < 2 && itemCount != 1 {
		return service.BaiduNetdiskUploadRetryResult{}, fmt.Errorf("legacy upload job must contain exactly one item: actual=%d", itemCount)
	}
	var corruptArchiveTarget baiduRetryArchiveTarget
	if archiveInspection.State == baiduRetryArchiveCorrupt {
		corruptArchiveTarget = archiveInspection.Target
		if corruptArchiveTarget.RootPath == "" {
			corruptArchiveTarget, err = resolveTrustedBaiduRetryArchivePath(r.trustedUploadRoot, locked.LocalPath)
		}
		if err != nil {
			return service.BaiduNetdiskUploadRetryResult{}, fmt.Errorf("validate corrupt upload archive path: %w", err)
		}
		renameFileAt := renameBaiduRetryFileAt
		if r.renameRetryFileAt != nil {
			renameFileAt = r.renameRetryFileAt
		}
		removeFileAt := removeBaiduRetryFileAt
		if r.removeRetryFileAt != nil {
			removeFileAt = r.removeRetryFileAt
		}
		if err := removeBaiduRetryCorruptArchive(corruptArchiveTarget, archiveInspection, renameFileAt, removeFileAt); err != nil {
			return service.BaiduNetdiskUploadRetryResult{}, fmt.Errorf("remove corrupt upload archive: %w", err)
		}
	}
	if !archiveAvailable && locked.ArchiveVersion < 2 {
		result, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_items SET job_id=NULL,status='pending',attempt_count=0,last_error='',updated_at=NOW() WHERE job_id=$1`, id)
		if err != nil {
			return service.BaiduNetdiskUploadRetryResult{}, err
		}
		updated, err := result.RowsAffected()
		if err != nil {
			return service.BaiduNetdiskUploadRetryResult{}, err
		}
		if updated != int64(itemCount) {
			return service.BaiduNetdiskUploadRetryResult{}, fmt.Errorf("legacy retry item count changed: locked %d, updated %d", itemCount, updated)
		}
		result, err = tx.ExecContext(ctx, `DELETE FROM request_audit_upload_jobs WHERE id=$1 AND status='failed' AND archive_version=1`, id)
		if err != nil {
			return service.BaiduNetdiskUploadRetryResult{}, err
		}
		updated, err = result.RowsAffected()
		if err != nil {
			return service.BaiduNetdiskUploadRetryResult{}, err
		}
		if updated != 1 {
			return service.BaiduNetdiskUploadRetryResult{}, errors.New("failed legacy upload job changed during retry")
		}
		if err := tx.Commit(); err != nil {
			return service.BaiduNetdiskUploadRetryResult{}, err
		}
		return service.BaiduNetdiskUploadRetryResult{
			Disposition:     service.BaiduNetdiskUploadRetryRequeuedForReplanning,
			RetiredJobID:    id,
			RequeuedItemIDs: itemIDs,
		}, nil
	}

	nextJobStatus := service.BaiduUploadJobReady
	nextItemStatus := service.BaiduUploadItemPackaged
	if !archiveAvailable {
		nextJobStatus = service.BaiduUploadJobPackaging
		if locked.ArchiveVersion < 2 {
			nextItemStatus = service.BaiduUploadItemPending
		}
	}
	result, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_jobs SET status=$2,attempt_count=0,last_error='',failure_phase='',lease_owner='',lease_expires_at=NULL,local_path=CASE WHEN $3 THEN local_path ELSE '' END,file_size=CASE WHEN $3 THEN file_size ELSE 0 END,sha256=CASE WHEN $3 THEN sha256 ELSE '' END,baidu_upload_id=CASE WHEN $3 THEN baidu_upload_id ELSE '' END,completed_at=NULL,updated_at=NOW() WHERE id=$1 AND status='failed'`, id, nextJobStatus, archiveAvailable)
	if err != nil {
		return service.BaiduNetdiskUploadRetryResult{}, err
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return service.BaiduNetdiskUploadRetryResult{}, err
	}
	if updated != 1 {
		return service.BaiduNetdiskUploadRetryResult{}, errors.New("failed upload job changed during retry")
	}
	if !archiveAvailable {
		if _, err := tx.ExecContext(ctx, `DELETE FROM request_audit_upload_job_parts WHERE job_id=$1`, id); err != nil {
			return service.BaiduNetdiskUploadRetryResult{}, err
		}
	}
	result, err = tx.ExecContext(ctx, `UPDATE request_audit_upload_items SET status=$2,attempt_count=0,last_error='',updated_at=NOW() WHERE job_id=$1`, id, nextItemStatus)
	if err != nil {
		return service.BaiduNetdiskUploadRetryResult{}, err
	}
	updated, err = result.RowsAffected()
	if err != nil {
		return service.BaiduNetdiskUploadRetryResult{}, err
	}
	if updated != int64(itemCount) {
		return service.BaiduNetdiskUploadRetryResult{}, fmt.Errorf("retried upload item count changed: locked %d, updated %d", itemCount, updated)
	}
	job, err := scanBaiduUploadJob(tx.QueryRowContext(ctx, `SELECT `+baiduUploadJobColumns+` FROM request_audit_upload_jobs j`+baiduUploadJobItemsAggregateJoin+` WHERE j.id=$1`, id))
	if err != nil {
		return service.BaiduNetdiskUploadRetryResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return service.BaiduNetdiskUploadRetryResult{}, err
	}
	return service.BaiduNetdiskUploadRetryResult{
		Disposition: service.BaiduNetdiskUploadRetryJobRequeued,
		Job:         &job,
	}, nil
}

type baiduRetryArchiveTarget struct {
	RootPath     string
	RelativePath string
}

type baiduRetryRenameAtFunc func(int, string, int, string) error
type baiduRetryRemoveAtFunc func(int, string) error

func resolveTrustedBaiduRetryArchivePath(trustedRoot, localPath string) (baiduRetryArchiveTarget, error) {
	trustedRoot = strings.TrimSpace(trustedRoot)
	if trustedRoot == "" {
		return baiduRetryArchiveTarget{}, errors.New("trusted upload root is unavailable")
	}
	rootAbs, err := filepath.Abs(trustedRoot)
	if err != nil {
		return baiduRetryArchiveTarget{}, fmt.Errorf("resolve trusted upload root: %w", err)
	}
	rootInfo, err := os.Stat(rootAbs)
	if err != nil {
		return baiduRetryArchiveTarget{}, fmt.Errorf("inspect trusted upload root: %w", err)
	}
	if !rootInfo.IsDir() {
		return baiduRetryArchiveTarget{}, errors.New("trusted upload root is not a directory")
	}
	rootReal, err := filepath.EvalSymlinks(rootAbs)
	if err != nil {
		return baiduRetryArchiveTarget{}, fmt.Errorf("resolve trusted upload root links: %w", err)
	}
	if strings.TrimSpace(localPath) == "" {
		return baiduRetryArchiveTarget{}, errors.New("upload archive is outside trusted upload root")
	}
	candidateAbs, err := filepath.Abs(localPath)
	if err != nil {
		return baiduRetryArchiveTarget{}, fmt.Errorf("resolve upload archive path: %w", err)
	}
	rel, err := filepath.Rel(rootAbs, candidateAbs)
	if err != nil || !isStrictlyWithinBaiduRetryRoot(rel) {
		return baiduRetryArchiveTarget{}, errors.New("upload archive is outside trusted upload root")
	}
	candidateReal, err := filepath.EvalSymlinks(candidateAbs)
	if err != nil {
		return baiduRetryArchiveTarget{}, fmt.Errorf("resolve upload archive links under trusted upload root: %w", err)
	}
	realRel, err := filepath.Rel(rootReal, candidateReal)
	if err != nil || !isStrictlyWithinBaiduRetryRoot(realRel) {
		return baiduRetryArchiveTarget{}, errors.New("upload archive resolves outside trusted upload root")
	}
	expectedReal := filepath.Join(rootReal, rel)
	if filepath.Clean(candidateReal) != filepath.Clean(expectedReal) {
		return baiduRetryArchiveTarget{}, errors.New("upload archive path contains a symbolic link under trusted upload root")
	}
	return baiduRetryArchiveTarget{RootPath: rootReal, RelativePath: realRel}, nil
}

func isStrictlyWithinBaiduRetryRoot(relativePath string) bool {
	return relativePath != "." && relativePath != ".." && !strings.HasPrefix(relativePath, ".."+string(filepath.Separator)) && !filepath.IsAbs(relativePath)
}

type baiduRetryArchiveState uint8

const (
	baiduRetryArchiveMissing baiduRetryArchiveState = iota
	baiduRetryArchiveValid
	baiduRetryArchiveCorrupt
)

type baiduRetryArchiveInspection struct {
	State  baiduRetryArchiveState
	Info   os.FileInfo
	Target baiduRetryArchiveTarget
}

func resolveTrustedBaiduArchiveTarget(trustedRoot, localPath string) (baiduRetryArchiveTarget, error) {
	trustedRoot = strings.TrimSpace(trustedRoot)
	if trustedRoot == "" {
		return baiduRetryArchiveTarget{}, errors.New("trusted upload root is unavailable")
	}
	rootAbs, err := filepath.Abs(trustedRoot)
	if err != nil {
		return baiduRetryArchiveTarget{}, fmt.Errorf("resolve trusted upload root: %w", err)
	}
	rootInfo, err := os.Lstat(rootAbs)
	if err != nil {
		return baiduRetryArchiveTarget{}, fmt.Errorf("inspect trusted upload root: %w", err)
	}
	if !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return baiduRetryArchiveTarget{}, errors.New("trusted upload root is not a real directory")
	}
	rootReal, err := filepath.EvalSymlinks(rootAbs)
	if err != nil {
		return baiduRetryArchiveTarget{}, fmt.Errorf("resolve trusted upload root links: %w", err)
	}
	if strings.TrimSpace(localPath) == "" {
		return baiduRetryArchiveTarget{}, errors.New("upload archive is outside trusted upload root")
	}
	candidateAbs, err := filepath.Abs(localPath)
	if err != nil {
		return baiduRetryArchiveTarget{}, fmt.Errorf("resolve upload archive path: %w", err)
	}
	rel, err := filepath.Rel(rootAbs, candidateAbs)
	if err != nil || !isStrictlyWithinBaiduRetryRoot(rel) {
		return baiduRetryArchiveTarget{}, errors.New("upload archive is outside trusted upload root")
	}
	return baiduRetryArchiveTarget{RootPath: rootReal, RelativePath: rel}, nil
}

func inspectTrustedBaiduRetryArchive(trustedRoot, localPath string, expectedSize int64, expectedSHA string) (baiduRetryArchiveInspection, error) {
	if strings.TrimSpace(localPath) == "" {
		return baiduRetryArchiveInspection{State: baiduRetryArchiveMissing}, nil
	}
	target, err := resolveTrustedBaiduArchiveTarget(trustedRoot, localPath)
	if err != nil {
		return baiduRetryArchiveInspection{}, err
	}
	file, err := openBaiduRetryArchive(target)
	if errors.Is(err, os.ErrNotExist) {
		return baiduRetryArchiveInspection{State: baiduRetryArchiveMissing, Target: target}, nil
	}
	if err != nil {
		return baiduRetryArchiveInspection{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return baiduRetryArchiveInspection{}, errors.Join(err, errors.New("upload archive path is not a regular file"))
	}
	inspection := baiduRetryArchiveInspection{State: baiduRetryArchiveCorrupt, Info: info, Target: target}
	if strings.TrimSpace(expectedSHA) == "" || expectedSize < 0 || info.Size() != expectedSize {
		return inspection, nil
	}
	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		return baiduRetryArchiveInspection{}, err
	}
	if strings.EqualFold(hex.EncodeToString(digest.Sum(nil)), strings.TrimSpace(expectedSHA)) {
		inspection.State = baiduRetryArchiveValid
	}
	return inspection, nil
}

func lockBaiduRetryJobItemIDs(ctx context.Context, tx *sql.Tx, jobID int64) ([]int64, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id FROM request_audit_upload_items WHERE job_id=$1 ORDER BY id FOR UPDATE`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	itemIDs := make([]int64, 0)
	for rows.Next() {
		var itemID int64
		if err := rows.Scan(&itemID); err != nil {
			return nil, err
		}
		itemIDs = append(itemIDs, itemID)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return itemIDs, nil
}

func inspectBaiduRetryArchive(localPath string, expectedSize int64, expectedSHA string) (baiduRetryArchiveInspection, error) {
	expectedSHA = strings.TrimSpace(expectedSHA)
	if strings.TrimSpace(localPath) == "" {
		return baiduRetryArchiveInspection{State: baiduRetryArchiveMissing}, nil
	}
	pathInfo, err := os.Lstat(localPath)
	if errors.Is(err, os.ErrNotExist) {
		return baiduRetryArchiveInspection{State: baiduRetryArchiveMissing}, nil
	}
	if err != nil {
		return baiduRetryArchiveInspection{}, err
	}
	if !pathInfo.Mode().IsRegular() {
		return baiduRetryArchiveInspection{}, errors.New("upload archive path is not a regular file")
	}
	inspection := baiduRetryArchiveInspection{State: baiduRetryArchiveCorrupt, Info: pathInfo}
	if expectedSHA == "" || expectedSize < 0 || pathInfo.Size() != expectedSize {
		return inspection, nil
	}
	file, err := os.Open(localPath)
	if err != nil {
		return baiduRetryArchiveInspection{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return baiduRetryArchiveInspection{}, err
	}
	if !info.Mode().IsRegular() || !os.SameFile(pathInfo, info) {
		return baiduRetryArchiveInspection{}, errors.New("upload archive changed during validation")
	}
	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		return baiduRetryArchiveInspection{}, err
	}
	info, err = file.Stat()
	if err != nil {
		return baiduRetryArchiveInspection{}, err
	}
	if !info.Mode().IsRegular() || !os.SameFile(pathInfo, info) {
		return baiduRetryArchiveInspection{}, errors.New("upload archive changed during validation")
	}
	inspection.Info = info
	if info.Size() == expectedSize && strings.EqualFold(hex.EncodeToString(digest.Sum(nil)), expectedSHA) {
		inspection.State = baiduRetryArchiveValid
	}
	return inspection, nil
}
