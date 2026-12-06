package service

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBaiduUploadArchiveManifestPreservesPlannedSourceOrder(t *testing.T) {
	now := time.Date(2026, 8, 17, 2, 3, 4, 0, time.UTC)
	items := []BaiduNetdiskUploadItem{
		{
			ID: 11, SourceAuditFileID: 102, SourceRequestID: "req-102", ModelName: "gpt-5",
			SourcePath: "records/102.json", SourceSize: 20, SourceSHA256: manifestTestSHA("second"), SourceCreatedAt: now,
		},
		{
			ID: 10, SourceAuditFileID: 101, SourceRequestID: "req-101", ModelName: "gpt-5",
			SourcePath: "records/101.json", SourceSize: 10, SourceSHA256: manifestTestSHA("first"), SourceCreatedAt: now.Add(-time.Second),
		},
	}
	batch := BaiduNetdiskUploadBatch{
		Job: BaiduNetdiskUploadJob{
			ID: 7, AccountID: 9, ModelGroupID: 2, FileCount: 2, SourceBytes: 30,
			SourceDate: "2026-08-17", RemoteDirSnapshot: "audit/gpt-5", ArchiveVersion: 2,
		},
		Items: items,
	}
	batch.Job.PlanKey = mustBatchPlanKey(t, batch)

	manifest, err := NewBaiduUploadArchiveManifest(batch)

	require.NoError(t, err)
	require.Equal(t, 2, manifest.ArchiveVersion)
	require.Equal(t, batch.Job.PlanKey, manifest.PlanKey)
	require.Equal(t, 2, manifest.FileCount)
	require.Equal(t, int64(30), manifest.SourceBytes)
	require.Equal(t, int64(102), manifest.Sources[0].SourceAuditFileID)
	require.Equal(t, "req-102", manifest.Sources[0].RequestID)
	require.Equal(t, "records/102.json", manifest.Sources[0].SourcePath)
	require.Equal(t, int64(101), manifest.Sources[1].SourceAuditFileID)
	require.Equal(t, "gpt-5", manifest.Sources[1].RequestedModel)
}

func TestBaiduUploadArchiveManifestRejectsAggregateMismatch(t *testing.T) {
	batch := BaiduNetdiskUploadBatch{
		Job: BaiduNetdiskUploadJob{
			AccountID: 9, ModelGroupID: 2, FileCount: 2, SourceBytes: 1,
			SourceDate: "2026-08-17", RemoteDirSnapshot: "audit/gpt-5", ArchiveVersion: 2,
			PlanKey: "v2:" + manifestTestSHA("plan"),
		},
		Items: []BaiduNetdiskUploadItem{{SourceAuditFileID: 101, SourceSize: 1, SourceSHA256: manifestTestSHA("source")}},
	}

	_, err := NewBaiduUploadArchiveManifest(batch)

	require.Error(t, err)
	require.ErrorIs(t, err, ErrRequestAuditUploadPackagingIntegrity)
}

func manifestTestSHA(value string) string {
	digest := sha256.Sum256([]byte(value))
	return hex.EncodeToString(digest[:])
}
