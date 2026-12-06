package service

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/shirou/gopsutil/v4/disk"
	"github.com/stretchr/testify/require"
)

func TestEffectiveUploadConcurrencyHonorsBufferBudget(t *testing.T) {
	require.Equal(t, 3, effectiveUploadConcurrency(16, 24<<20, 4<<20))
	require.Equal(t, 1, effectiveUploadConcurrency(0, 1, 4<<20))
	require.Equal(t, 4, effectiveUploadConcurrency(4, 128<<20, 4<<20))
}

func TestEffectiveUploadBufferSlotsUsesTheGlobalBudget(t *testing.T) {
	require.Equal(t, 3, effectiveUploadBufferSlots(24<<20, 4<<20))
	require.Equal(t, 1, effectiveUploadBufferSlots(1, 4<<20))
	require.Equal(t, 16, effectiveUploadBufferSlots(128<<20, 4<<20))
}

func TestRequestAuditUploadResourceGuardReasons(t *testing.T) {
	guard := NewRequestAuditUploadResourceGuard(t.TempDir(), 1000)
	guard.minimumFreeBytes = 100

	require.Equal(t, pressureLocalArchiveLimit, guard.Reason(900, 101, 1000))
	require.Equal(t, pressureFilesystemFree, guard.Reason(100, 1, 100))
	require.Equal(t, pressureFilesystemFree, guard.Reason(100, 101, 200))
	require.Equal(t, pressureNone, guard.Reason(100, 100, 1000))
}

func TestRequestAuditUploadResourceGuardUsesRepositoryArchiveUsage(t *testing.T) {
	root := t.TempDir()
	guard := NewRequestAuditUploadResourceGuard(root, 1<<30)
	guard.diskUsage = func(string) (*disk.UsageStat, error) { return &disk.UsageStat{Free: 2 << 30}, nil }
	uploads := &resourceArchiveUsageUploadRepository{archiveBytes: 700}

	snapshot, err := guard.Snapshot(context.Background(), uploads, 7)

	require.NoError(t, err)
	require.Equal(t, int64(700), snapshot.UsedArchiveBytes)
	require.Equal(t, int64(2<<30), snapshot.FreeBytes)
	require.Equal(t, int64(7), uploads.accountID)
	require.False(t, uploads.listJobsCalled)
}

func TestRequestAuditUploadResourceGuardSupportsAllAccountArchiveUsage(t *testing.T) {
	guard := NewRequestAuditUploadResourceGuard(t.TempDir(), 1<<30)
	guard.diskUsage = func(string) (*disk.UsageStat, error) { return &disk.UsageStat{Free: 2 << 30}, nil }
	uploads := &resourceArchiveUsageUploadRepository{archiveBytes: 900}

	snapshot, err := guard.Snapshot(context.Background(), uploads, 0)

	require.NoError(t, err)
	require.Equal(t, int64(900), snapshot.UsedArchiveBytes)
	require.Zero(t, uploads.accountID)
}

func TestRequestAuditUploadResourceGuardRejectsRepositoryWithoutArchiveUsage(t *testing.T) {
	guard := NewRequestAuditUploadResourceGuard(t.TempDir(), 1<<30)

	_, err := guard.Snapshot(context.Background(), &resourceUploadRepository{}, 7)

	require.Error(t, err)
	require.Contains(t, strings.ToLower(err.Error()), "archive usage")
}

func TestRequestAuditUploadResourceGuardReturnsArchiveUsageError(t *testing.T) {
	guard := NewRequestAuditUploadResourceGuard(t.TempDir(), 1<<30)
	uploads := &resourceArchiveUsageUploadRepository{archiveUsageErr: errors.New("sum failed")}

	_, err := guard.Snapshot(context.Background(), uploads, 7)

	require.ErrorIs(t, err, uploads.archiveUsageErr)
}

type resourceUploadRepository struct {
	listJobsCalled bool
}

func (r *resourceUploadRepository) EnsureItem(context.Context, BaiduNetdiskUploadItem) (BaiduNetdiskUploadItem, error) {
	return BaiduNetdiskUploadItem{}, nil
}
func (r *resourceUploadRepository) ListItems(context.Context, int64, []BaiduNetdiskUploadItemStatus, int) ([]BaiduNetdiskUploadItem, error) {
	return nil, nil
}
func (r *resourceUploadRepository) UpdateItem(context.Context, BaiduNetdiskUploadItem, BaiduNetdiskUploadItemStatus) (bool, error) {
	return true, nil
}
func (r *resourceUploadRepository) CreateJob(context.Context, BaiduNetdiskUploadJob) (BaiduNetdiskUploadJob, error) {
	return BaiduNetdiskUploadJob{}, nil
}
func (r *resourceUploadRepository) ListJobs(_ context.Context, _ int64, statuses []BaiduNetdiskUploadJobStatus, _ int) ([]BaiduNetdiskUploadJob, error) {
	r.listJobsCalled = true
	return nil, errors.New("ListJobs must not be used for archive accounting")
}
func (r *resourceUploadRepository) UpdateJob(context.Context, BaiduNetdiskUploadJob, BaiduNetdiskUploadJobStatus) (bool, error) {
	return true, nil
}
func (r *resourceUploadRepository) ListJobsForItems(context.Context, []int64) ([]BaiduNetdiskUploadJob, error) {
	return nil, nil
}
func (r *resourceUploadRepository) ListParts(context.Context, int64) ([]BaiduNetdiskUploadPart, error) {
	return nil, nil
}
func (r *resourceUploadRepository) UpsertPart(context.Context, BaiduNetdiskUploadPart) error {
	return nil
}

type resourceArchiveUsageUploadRepository struct {
	resourceUploadRepository
	archiveBytes    int64
	archiveUsageErr error
	accountID       int64
}

func (r *resourceArchiveUsageUploadRepository) GetLocalArchiveUsage(ctx context.Context, accountID int64) (int64, error) {
	r.accountID = accountID
	return r.archiveBytes, r.archiveUsageErr
}
