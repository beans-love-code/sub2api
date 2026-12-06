package service

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBaiduNetdiskAccountConfigValidation(t *testing.T) {
	valid := BaiduNetdiskAccountConfigInput{
		Name:                  "主账号",
		AppKey:                "app-key",
		SecretKey:             "secret-key",
		RedirectURI:           " https://example.test/oauth/callback ",
		AccountTypeMode:       BaiduNetdiskAccountTypeModeAuto,
		ConfiguredAccountType: "personal",
		UploadConcurrency:     8,
		PartSizeBytes:         8 << 20,
		RemoteRoot:            "\\apps\\sub2api\\logs",
	}
	normalized, err := NormalizeBaiduNetdiskAccountConfig(valid)
	require.NoError(t, err)
	require.Equal(t, "https://example.test/oauth/callback", normalized.RedirectURI)
	require.Equal(t, "/apps/sub2api/logs", normalized.RemoteRoot)

	for _, input := range []BaiduNetdiskAccountConfigInput{
		{RedirectURI: ""},
		{RedirectURI: "oob", AccountTypeMode: "invalid"},
		{RedirectURI: "oob", UploadConcurrency: 31},
		{RedirectURI: "oob", PartSizeBytes: 1 << 20},
		{RedirectURI: "oob", RemoteRoot: "/tmp"},
	} {
		_, err := NormalizeBaiduNetdiskAccountConfig(input)
		require.Error(t, err)
	}
}

func TestBaiduNetdiskAccountConfigJSONDoesNotExposeSecret(t *testing.T) {
	payload, err := json.Marshal(BaiduNetdiskAccount{
		AppKey:              "public-app-key",
		SecretKeyConfigured: true,
		RedirectURI:         "oob",
	})
	require.NoError(t, err)
	require.NotContains(t, string(payload), "public-app-key")
	require.NotContains(t, string(payload), "secret_key_ciphertext")
	require.Contains(t, string(payload), `"secret_key_configured":true`)
}

type baiduUploadJobItemsRepositoryStub struct{}

func (baiduUploadJobItemsRepositoryStub) ListJobItems(context.Context, int64) ([]BaiduNetdiskUploadItem, error) {
	return nil, nil
}

var _ BaiduNetdiskUploadJobItemsRepository = baiduUploadJobItemsRepositoryStub{}

func TestNormalizeBaiduNetdiskBatchLimits(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		limits := NormalizeBaiduNetdiskBatchLimits(BaiduNetdiskUploadBatchLimits{})

		require.Equal(t, 100, limits.MaxFiles)
		require.Equal(t, int64(256<<20), limits.MaxSourceBytes)
		require.Equal(t, 2, limits.ArchiveVersion)
	})

	t.Run("clamps boundaries and fixes archive version", func(t *testing.T) {
		lower := NormalizeBaiduNetdiskBatchLimits(BaiduNetdiskUploadBatchLimits{
			MaxFiles:       -1,
			MaxSourceBytes: 1,
			ArchiveVersion: 1,
		})
		require.Equal(t, 1, lower.MaxFiles)
		require.Equal(t, int64(1<<20), lower.MaxSourceBytes)
		require.Equal(t, 2, lower.ArchiveVersion)

		upper := NormalizeBaiduNetdiskBatchLimits(BaiduNetdiskUploadBatchLimits{
			MaxFiles:       101,
			MaxSourceBytes: (1 << 30) + 1,
			ArchiveVersion: 99,
		})
		require.Equal(t, 100, upper.MaxFiles)
		require.Equal(t, int64(1<<30), upper.MaxSourceBytes)
		require.Equal(t, 2, upper.ArchiveVersion)
	})

	t.Run("preserves valid boundary values", func(t *testing.T) {
		lower := NormalizeBaiduNetdiskBatchLimits(BaiduNetdiskUploadBatchLimits{
			MaxFiles:       1,
			MaxSourceBytes: 1 << 20,
			ArchiveVersion: 2,
		})
		require.Equal(t, 1, lower.MaxFiles)
		require.Equal(t, int64(1<<20), lower.MaxSourceBytes)
		require.Equal(t, 2, lower.ArchiveVersion)

		upper := NormalizeBaiduNetdiskBatchLimits(BaiduNetdiskUploadBatchLimits{
			MaxFiles:       100,
			MaxSourceBytes: 1 << 30,
			ArchiveVersion: 2,
		})
		require.Equal(t, 100, upper.MaxFiles)
		require.Equal(t, int64(1<<30), upper.MaxSourceBytes)
		require.Equal(t, 2, upper.ArchiveVersion)
	})
}

func TestBaiduNetdiskQuotaRemainingClampsAtZero(t *testing.T) {
	tests := []struct {
		name  string
		total int64
		used  int64
		want  int64
	}{
		{name: "unused capacity", total: 1024, used: 128, want: 896},
		{name: "fully used", total: 1024, used: 1024, want: 0},
		{name: "upstream usage exceeds quota", total: 1024, used: 2048, want: 0},
		{name: "unknown quota", total: 0, used: 0, want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := BaiduNetdiskQuotaRemaining(tt.total, tt.used); got != tt.want {
				t.Fatalf("BaiduNetdiskQuotaRemaining(%d, %d) = %d, want %d", tt.total, tt.used, got, tt.want)
			}
		})
	}
}

func TestBaiduNetdiskQuotaReservationPreventsSameRoundOversubscription(t *testing.T) {
	reservation := NewBaiduNetdiskQuotaReservation(1000, 100, 100)

	require.Equal(t, int64(800), reservation.Available())
	require.True(t, reservation.Reserve(500))
	require.Equal(t, int64(300), reservation.Available())
	require.False(t, reservation.Reserve(301))
	require.Equal(t, int64(300), reservation.Available())
	require.True(t, reservation.Reserve(300))
	require.Zero(t, reservation.Available())
}

func TestBaiduNetdiskQuotaReservationRejectsInvalidValues(t *testing.T) {
	reservation := NewBaiduNetdiskQuotaReservation(-1, -1, -1)

	require.Zero(t, reservation.Available())
	require.False(t, reservation.Reserve(0))
	require.False(t, reservation.Reserve(-1))
	require.False(t, reservation.Reserve(1))
}

func TestBaiduNetdiskQuotaReservationIsAtomicAcrossConcurrentJobs(t *testing.T) {
	reservation := NewBaiduNetdiskQuotaReservation(100, 0, 0)
	var reserved atomic.Int64
	var group sync.WaitGroup
	for range 200 {
		group.Add(1)
		go func() {
			defer group.Done()
			if reservation.Reserve(1) {
				reserved.Add(1)
			}
		}()
	}
	group.Wait()

	require.Equal(t, int64(100), reserved.Load())
	require.Zero(t, reservation.Available())
}

func TestBaiduNetdiskUploadDTOsRedactInternalStorageFields(t *testing.T) {
	jobJSON, err := json.Marshal(BaiduNetdiskUploadJob{
		LocalPath:             "/srv/sub2api/private/archive.tar.gz",
		UploadID:              "private-upload-session",
		FileCount:             3,
		SourceBytes:           4096,
		CleanupWaitingCount:   1,
		CleanupPendingCount:   1,
		CleanupCompletedCount: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	itemJSON, err := json.Marshal(BaiduNetdiskUploadItem{
		SourcePath:   "records/private.json",
		SourceSHA256: "source-sha",
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, payload := range []string{string(jobJSON), string(itemJSON)} {
		if strings.Contains(payload, "local_path") ||
			strings.Contains(payload, "source_path") ||
			strings.Contains(payload, "source_sha256") ||
			strings.Contains(payload, "upload_id") ||
			strings.Contains(payload, "/srv/") ||
			strings.Contains(payload, "records/private.json") ||
			strings.Contains(payload, "private-upload-session") {
			t.Fatalf("upload DTO leaked server path: %s", payload)
		}
	}
	for _, field := range []string{
		`"file_count":3`,
		`"source_bytes":4096`,
		`"cleanup_waiting_count":1`,
		`"cleanup_pending_count":1`,
		`"cleanup_completed_count":1`,
	} {
		if !strings.Contains(string(jobJSON), field) {
			t.Fatalf("upload job JSON missing aggregate field %s: %s", field, jobJSON)
		}
	}
	if strings.Contains(string(jobJSON), `"item_id"`) || strings.Contains(string(jobJSON), `"model_name"`) {
		t.Fatalf("aggregate upload job JSON exposed a synthetic single item: %s", jobJSON)
	}
}
