package service

import (
	"context"
	"errors"
	"math"
	"path/filepath"

	"github.com/shirou/gopsutil/v4/disk"
)

const (
	requestAuditUploadPartOverheadBytes = 4 << 20
	requestAuditUploadDefaultFreeBytes  = 256 << 20
	requestAuditUploadDefaultArchiveMax = 4 << 30
)

type requestAuditUploadPressureReason string

const (
	pressureNone              requestAuditUploadPressureReason = ""
	pressureLocalArchiveLimit requestAuditUploadPressureReason = "local_archive_limit"
	pressureFilesystemFree    requestAuditUploadPressureReason = "filesystem_free_space"
)

type requestAuditUploadDiskUsage func(string) (*disk.UsageStat, error)

type RequestAuditUploadResourceSnapshot struct {
	UsedArchiveBytes int64
	FreeBytes        int64
}

type RequestAuditUploadResourceGuard struct {
	uploadRoot           string
	localArchiveMaxBytes int64
	minimumFreeBytes     int64
	diskUsage            requestAuditUploadDiskUsage
}

func NewRequestAuditUploadResourceGuard(uploadRoot string, localArchiveMaxBytes int64) *RequestAuditUploadResourceGuard {
	if localArchiveMaxBytes <= 0 {
		localArchiveMaxBytes = requestAuditUploadDefaultArchiveMax
	}
	return &RequestAuditUploadResourceGuard{
		uploadRoot:           filepath.Clean(uploadRoot),
		localArchiveMaxBytes: localArchiveMaxBytes,
		minimumFreeBytes:     requestAuditUploadDefaultFreeBytes,
		diskUsage:            disk.Usage,
	}
}

func (g *RequestAuditUploadResourceGuard) Reason(used, expected, free int64) requestAuditUploadPressureReason {
	if g == nil {
		return pressureNone
	}
	if used < 0 {
		used = 0
	}
	if expected < 0 {
		expected = 0
	}
	if g.localArchiveMaxBytes > 0 && (used > g.localArchiveMaxBytes || expected > g.localArchiveMaxBytes-used) {
		return pressureLocalArchiveLimit
	}
	if free >= 0 && g.minimumFreeBytes > 0 && (free < g.minimumFreeBytes || expected > free-g.minimumFreeBytes) {
		return pressureFilesystemFree
	}
	return pressureNone
}

func (g *RequestAuditUploadResourceGuard) Snapshot(ctx context.Context, uploads BaiduNetdiskUploadRepository, accountID int64) (RequestAuditUploadResourceSnapshot, error) {
	if g == nil || uploads == nil || accountID < 0 {
		return RequestAuditUploadResourceSnapshot{}, errors.New("upload resource guard is unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	archiveUsage, ok := uploads.(BaiduNetdiskUploadArchiveUsageRepository)
	if !ok {
		return RequestAuditUploadResourceSnapshot{}, errors.New("upload archive usage repository is unavailable")
	}
	used, err := archiveUsage.GetLocalArchiveUsage(ctx, accountID)
	if err != nil {
		return RequestAuditUploadResourceSnapshot{}, err
	}
	if used < 0 {
		return RequestAuditUploadResourceSnapshot{}, errors.New("upload archive usage cannot be negative")
	}
	if g.diskUsage == nil {
		return RequestAuditUploadResourceSnapshot{}, errors.New("disk usage provider is unavailable")
	}
	usage, err := g.diskUsage(g.uploadRoot)
	if err != nil {
		return RequestAuditUploadResourceSnapshot{}, err
	}
	if usage == nil || usage.Free > math.MaxInt64 {
		return RequestAuditUploadResourceSnapshot{}, errors.New("disk usage provider returned invalid free space")
	}
	return RequestAuditUploadResourceSnapshot{UsedArchiveBytes: used, FreeBytes: int64(usage.Free)}, nil
}

func effectiveUploadConcurrency(configured int, budgetBytes, partSizeBytes int64) int {
	if configured < 1 {
		configured = 1
	}
	bufferSlots := effectiveUploadBufferSlots(budgetBytes, partSizeBytes)
	if bufferSlots < configured {
		return bufferSlots
	}
	return configured
}

func effectiveUploadBufferSlots(budgetBytes, partSizeBytes int64) int {
	if partSizeBytes <= 0 {
		partSizeBytes = 4 << 20
	}
	perUpload := partSizeBytes + requestAuditUploadPartOverheadBytes
	if perUpload <= 0 {
		return 1
	}
	byBudget := budgetBytes / perUpload
	if byBudget < 1 {
		return 1
	}
	if byBudget > int64(math.MaxInt) {
		return math.MaxInt
	}
	return int(byBudget)
}

func estimatedLocalArchiveBytes(sourceBytes int64) int64 {
	if sourceBytes < 0 || sourceBytes > math.MaxInt64-64<<10 {
		return math.MaxInt64
	}
	return sourceBytes + 64<<10
}
