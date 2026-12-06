package service

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

var ErrRequestAuditUploadPackagingIntegrity = errors.New("request audit upload packaging integrity check failed")

type BaiduUploadArchiveManifest struct {
	ArchiveVersion    int                                `json:"archive_version"`
	PlanKey           string                             `json:"plan_key"`
	AccountID         int64                              `json:"account_id"`
	ModelGroupID      int64                              `json:"model_group_id"`
	RemoteDirSnapshot string                             `json:"remote_dir"`
	SourceDate        string                             `json:"source_date"`
	FileCount         int                                `json:"file_count"`
	SourceBytes       int64                              `json:"source_bytes"`
	Sources           []BaiduUploadArchiveManifestSource `json:"sources"`
}

type BaiduUploadArchiveManifestSource struct {
	SourceAuditFileID int64  `json:"source_audit_file_id"`
	RequestID         string `json:"request_id"`
	RequestedModel    string `json:"requested_model"`
	SourcePath        string `json:"source_path"`
	Size              int64  `json:"size"`
	SHA256            string `json:"sha256"`
}

func NewBaiduUploadArchiveManifest(batch BaiduNetdiskUploadBatch) (BaiduUploadArchiveManifest, error) {
	job := batch.Job
	if job.ArchiveVersion != 2 {
		return BaiduUploadArchiveManifest{}, packagingIntegrityError(nil, "archive version must be 2")
	}
	if job.AccountID <= 0 || job.ModelGroupID <= 0 {
		return BaiduUploadArchiveManifest{}, packagingIntegrityError(nil, "account and model group are required")
	}
	if job.FileCount <= 0 || job.FileCount != len(batch.Items) {
		return BaiduUploadArchiveManifest{}, packagingIntegrityError(nil, "file count mismatch")
	}
	sourceDate, err := time.Parse("2006-01-02", strings.TrimSpace(job.SourceDate))
	if err != nil {
		return BaiduUploadArchiveManifest{}, packagingIntegrityError(err, "source date is invalid")
	}

	manifest := BaiduUploadArchiveManifest{
		ArchiveVersion:    job.ArchiveVersion,
		PlanKey:           strings.TrimSpace(job.PlanKey),
		AccountID:         job.AccountID,
		ModelGroupID:      job.ModelGroupID,
		RemoteDirSnapshot: job.RemoteDirSnapshot,
		SourceDate:        sourceDate.UTC().Format("2006-01-02"),
		FileCount:         job.FileCount,
		SourceBytes:       job.SourceBytes,
		Sources:           make([]BaiduUploadArchiveManifestSource, len(batch.Items)),
	}
	planSources := make([]BaiduNetdiskUploadPlanSource, len(batch.Items))
	var sourceBytes int64
	for index := range batch.Items {
		item := batch.Items[index]
		if item.SourceAuditFileID <= 0 || strings.TrimSpace(item.SourceRequestID) == "" || strings.TrimSpace(item.SourcePath) == "" {
			return BaiduUploadArchiveManifest{}, packagingIntegrityError(nil, "source identity is incomplete")
		}
		if item.SourceSize < 0 || item.SourceSize > math.MaxInt64-sourceBytes {
			return BaiduUploadArchiveManifest{}, packagingIntegrityError(nil, "source size is invalid")
		}
		sourceBytes += item.SourceSize
		manifest.Sources[index] = BaiduUploadArchiveManifestSource{
			SourceAuditFileID: item.SourceAuditFileID,
			RequestID:         item.SourceRequestID,
			RequestedModel:    item.ModelName,
			SourcePath:        item.SourcePath,
			Size:              item.SourceSize,
			SHA256:            strings.ToLower(strings.TrimSpace(item.SourceSHA256)),
		}
		planSources[index] = BaiduNetdiskUploadPlanSource{SourceAuditFileID: item.SourceAuditFileID, SHA256: item.SourceSHA256}
	}
	if sourceBytes != job.SourceBytes {
		return BaiduUploadArchiveManifest{}, packagingIntegrityError(nil, "source byte count mismatch")
	}
	expectedPlanKey, err := BuildBaiduNetdiskUploadPlanKey(BaiduNetdiskUploadPlan{
		ArchiveVersion: job.ArchiveVersion,
		AccountID:      job.AccountID,
		ModelGroupID:   job.ModelGroupID,
		RemoteDir:      job.RemoteDirSnapshot,
		SourceDate:     sourceDate,
		Sources:        planSources,
	})
	if err != nil {
		return BaiduUploadArchiveManifest{}, packagingIntegrityError(err, "upload plan is invalid")
	}
	if manifest.PlanKey != expectedPlanKey {
		return BaiduUploadArchiveManifest{}, packagingIntegrityError(nil, "plan key mismatch")
	}
	return manifest, nil
}

func packagingIntegrityError(cause error, message string) error {
	if cause == nil {
		return fmt.Errorf("%w: %s", ErrRequestAuditUploadPackagingIntegrity, message)
	}
	return fmt.Errorf("%w: %s: %w", ErrRequestAuditUploadPackagingIntegrity, message, cause)
}
