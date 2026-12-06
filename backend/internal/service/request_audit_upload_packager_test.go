package service

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/stretchr/testify/require"
)

func TestRequestAuditUploadPackagerStoresArchiveDigestAndValidatesRecord(t *testing.T) {
	root := t.TempDir()
	uploadRoot := t.TempDir()
	payload := mustPackagerRecord(t, "request-1")
	if err := os.MkdirAll(filepath.Join(root, "records"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "records", "1.json"), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	payloadDigest := sha256.Sum256(payload)
	audit := &fakePackagerAuditRepository{index: requestaudit.FileIndex{ID: 1, RequestID: "request-1", RequestedModel: "gpt-5", FilePath: "records/1.json", FileSize: int64(len(payload)), SHA256: hex.EncodeToString(payloadDigest[:])}}
	groups := &fakePackagerModelGroupRepository{group: BaiduNetdiskModelGroup{ID: 2, AccountID: 9, RemoteDir: "audit/gpt-5", Models: []string{"gpt-5"}}}
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9, RemoteRoot: "/apps/sub2api"}}
	uploads := &fakePackagerUploadRepository{}
	packager := NewRequestAuditUploadPackager(audit, uploads, groups, accounts, root, uploadRoot)

	job, err := packager.PackItem(context.Background(), BaiduNetdiskUploadItem{ID: 3, AuditFileID: 1, AccountID: 9, ModelGroupID: 2, ModelName: "gpt-5", RemoteDir: "audit/gpt-5"})
	if err != nil {
		t.Fatalf("PackItem() error = %v", err)
	}
	archive, err := os.ReadFile(job.LocalPath)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(archive)
	if job.SHA256 != hex.EncodeToString(digest[:]) {
		t.Fatalf("job SHA256 = %q, want archive digest %q", job.SHA256, hex.EncodeToString(digest[:]))
	}
	if job.SHA256 == hex.EncodeToString(payloadDigest[:]) {
		t.Fatal("job SHA256 unexpectedly contains source record digest")
	}
	if !isWithinPath(uploadRoot, job.LocalPath) {
		t.Fatalf("local path = %q, want it under configured upload root %q", job.LocalPath, uploadRoot)
	}
	manifestData := readPackagerArchiveEntry(t, archive, "manifest.json")
	var manifest struct {
		RequestedModel string `json:"requested_model"`
		SourcePath     string `json:"source_path"`
	}
	if err := json.Unmarshal(manifestData, &manifest); err != nil {
		t.Fatalf("decode manifest: %v", err)
	}
	if manifest.RequestedModel != "gpt-5" || manifest.SourcePath != "records/1.json" {
		t.Fatalf("manifest route = %#v", manifest)
	}
	if job.RemotePath != "/apps/sub2api/audit/gpt-5/1970/01/01/audit-1-"+hex.EncodeToString(payloadDigest[:])[:12]+".tar.gz" {
		t.Fatalf("remote path = %q", job.RemotePath)
	}
}

func readPackagerArchiveEntry(t *testing.T, archive []byte, name string) []byte {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()
	reader := tar.NewReader(gz)
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if header.Name == name {
			data, err := io.ReadAll(reader)
			if err != nil {
				t.Fatal(err)
			}
			return data
		}
	}
	t.Fatalf("archive entry %q not found", name)
	return nil
}

func TestRequestAuditUploadPackagerRejectsInvalidRecordSchema(t *testing.T) {
	root := t.TempDir()
	payload := []byte(`{"schema_version":1,"request_id":"request-1"}`)
	if err := os.MkdirAll(filepath.Join(root, "records"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "records", "1.json"), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(payload)
	audit := &fakePackagerAuditRepository{index: requestaudit.FileIndex{ID: 1, RequestID: "request-1", RequestedModel: "gpt-5", FilePath: "records/1.json", FileSize: int64(len(payload)), SHA256: hex.EncodeToString(digest[:])}}
	groups := &fakePackagerModelGroupRepository{group: BaiduNetdiskModelGroup{ID: 2, AccountID: 9, RemoteDir: "audit/gpt-5", Models: []string{"gpt-5"}}}
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9, RemoteRoot: "/apps/sub2api"}}
	packager := NewRequestAuditUploadPackager(audit, &fakePackagerUploadRepository{}, groups, accounts, root, filepath.Join(root, "uploads"))

	_, err := packager.PackItem(context.Background(), BaiduNetdiskUploadItem{ID: 3, AuditFileID: 1, AccountID: 9, ModelGroupID: 2, ModelName: "gpt-5", RemoteDir: "audit/gpt-5"})
	if err == nil || !strings.Contains(err.Error(), "integrity") {
		t.Fatalf("PackItem() error = %v, want integrity error", err)
	}
}

func TestRequestAuditUploadPackagerRemovesArchiveWhenJobCreationFails(t *testing.T) {
	root := t.TempDir()
	uploadRoot := t.TempDir()
	payload := mustPackagerRecord(t, "request-orphan")
	if err := os.MkdirAll(filepath.Join(root, "records"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "records", "1.json"), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(payload)
	audit := &fakePackagerAuditRepository{index: requestaudit.FileIndex{ID: 1, RequestID: "request-orphan", RequestedModel: "gpt-5", FilePath: "records/1.json", FileSize: int64(len(payload)), SHA256: hex.EncodeToString(digest[:])}}
	groups := &fakePackagerModelGroupRepository{group: BaiduNetdiskModelGroup{ID: 2, AccountID: 9, RemoteDir: "audit/gpt-5", Enabled: true, Models: []string{"gpt-5"}}}
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9, RemoteRoot: "/apps/sub2api"}}
	uploads := &fakePackagerUploadRepository{createErr: errors.New("database unavailable")}
	packager := NewRequestAuditUploadPackager(audit, uploads, groups, accounts, root, uploadRoot)

	_, err := packager.PackItem(context.Background(), BaiduNetdiskUploadItem{ID: 3, AuditFileID: 1, AccountID: 9, ModelGroupID: 2, ModelName: "gpt-5", RemoteDir: "audit/gpt-5"})
	if err == nil {
		t.Fatal("PackItem() unexpectedly succeeded")
	}
	entries, readErr := os.ReadDir(filepath.Join(uploadRoot, "9"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	if len(entries) != 0 {
		t.Fatalf("orphan archive entries = %v, want none", entries)
	}
}

func TestRequestAuditUploadPackagerRemovesReplacementWhenExistingJobIsCompleted(t *testing.T) {
	root := t.TempDir()
	uploadRoot := t.TempDir()
	payload := mustPackagerRecord(t, "request-completed")
	require.NoError(t, os.MkdirAll(filepath.Join(root, "records"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "records", "1.json"), payload, 0o600))
	digest := sha256.Sum256(payload)
	audit := &fakePackagerAuditRepository{index: requestaudit.FileIndex{ID: 1, RequestID: "request-completed", RequestedModel: "gpt-5", FilePath: "records/1.json", FileSize: int64(len(payload)), SHA256: hex.EncodeToString(digest[:])}}
	groups := &fakePackagerModelGroupRepository{group: BaiduNetdiskModelGroup{ID: 2, AccountID: 9, RemoteDir: "audit/gpt-5", Enabled: true, Models: []string{"gpt-5"}}}
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9, RemoteRoot: "/apps/sub2api"}}
	uploads := &fakePackagerUploadRepository{createResult: &BaiduNetdiskUploadJob{ID: 99, LocalPath: filepath.Join(uploadRoot, "9", "old.tar.gz"), Status: BaiduUploadJobCompleted}}
	packager := NewRequestAuditUploadPackager(audit, uploads, groups, accounts, root, uploadRoot)

	job, err := packager.PackItem(context.Background(), BaiduNetdiskUploadItem{ID: 3, AuditFileID: 1, AccountID: 9, ModelGroupID: 2, ModelName: "gpt-5", RemoteDir: "audit/gpt-5"})
	require.NoError(t, err)
	require.Equal(t, int64(99), job.ID)
	entries, readErr := os.ReadDir(filepath.Join(uploadRoot, "9"))
	require.NoError(t, readErr)
	require.Empty(t, entries)
}

func TestRequestAuditUploadPackagerRejectsSymlinkedRecord(t *testing.T) {
	root := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside.json")
	payload := mustPackagerRecord(t, "request-symlink")
	if err := os.WriteFile(outside, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "records"), 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "records", "1.json")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(payload)
	audit := &fakePackagerAuditRepository{index: requestaudit.FileIndex{ID: 1, RequestID: "request-symlink", RequestedModel: "gpt-5", FilePath: "records/1.json", FileSize: int64(len(payload)), SHA256: hex.EncodeToString(digest[:])}}
	groups := &fakePackagerModelGroupRepository{group: BaiduNetdiskModelGroup{ID: 2, AccountID: 9, RemoteDir: "audit/gpt-5"}}
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9, RemoteRoot: "/apps/sub2api"}}
	packager := NewRequestAuditUploadPackager(audit, &fakePackagerUploadRepository{}, groups, accounts, root, filepath.Join(root, "uploads"))

	_, err := packager.PackItem(context.Background(), BaiduNetdiskUploadItem{ID: 3, AuditFileID: 1, AccountID: 9, ModelGroupID: 2, ModelName: "gpt-5", RemoteDir: "audit/gpt-5"})
	if !errors.Is(err, requestaudit.ErrUnsafeFilePath) {
		t.Fatalf("PackItem() error = %v, want unsafe path error", err)
	}
}

func TestRequestAuditUploadPackagerRejectsAccountRootOutsideApps(t *testing.T) {
	root := t.TempDir()
	payload := mustPackagerRecord(t, "request-root")
	if err := os.MkdirAll(filepath.Join(root, "records"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "records", "1.json"), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(payload)
	audit := &fakePackagerAuditRepository{index: requestaudit.FileIndex{ID: 1, RequestID: "request-root", RequestedModel: "gpt-5", FilePath: "records/1.json", FileSize: int64(len(payload)), SHA256: hex.EncodeToString(digest[:]), CreatedAt: time.Date(2026, 8, 15, 0, 0, 0, 0, time.UTC)}}
	groups := &fakePackagerModelGroupRepository{group: BaiduNetdiskModelGroup{ID: 2, AccountID: 9, RemoteDir: "audit/gpt-5"}}
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9, RemoteRoot: "/tmp/sub2api"}}
	packager := NewRequestAuditUploadPackager(audit, &fakePackagerUploadRepository{}, groups, accounts, root, filepath.Join(root, "uploads"))

	_, err := packager.PackItem(context.Background(), BaiduNetdiskUploadItem{ID: 3, AuditFileID: 1, AccountID: 9, ModelGroupID: 2, ModelName: "gpt-5", RemoteDir: "audit/gpt-5"})
	if err == nil || !strings.Contains(err.Error(), "/apps/") {
		t.Fatalf("PackItem() error = %v, want /apps/ validation error", err)
	}
}

func TestRequestAuditUploadPackagerPackBatchBuildsDeterministicZIP(t *testing.T) {
	packager, batch, payloads, uploadRoot := newBatchPackagerFixture(t)

	artifact, reused, err := packager.PackBatch(context.Background(), batch)

	require.NoError(t, err)
	require.False(t, reused)
	require.Equal(t, batch.Job.RemotePath, artifact.RemotePath)
	require.Equal(t, filepath.Join(uploadRoot, "9", "audit-2026-08-17-"+strings.TrimPrefix(batch.Job.PlanKey, "v2:")[:16]+".zip"), artifact.LocalPath)
	info, err := os.Lstat(artifact.LocalPath)
	require.NoError(t, err)
	require.True(t, info.Mode().IsRegular())
	require.Equal(t, info.Size(), artifact.Size)
	require.Equal(t, mustHashFile(t, artifact.LocalPath), artifact.SHA256)

	reader, err := zip.OpenReader(artifact.LocalPath)
	require.NoError(t, err)
	defer reader.Close()
	require.Len(t, reader.File, 3)
	require.Equal(t, []string{"manifest.json", "records/101.json", "records/102.json"}, []string{reader.File[0].Name, reader.File[1].Name, reader.File[2].Name})
	for _, entry := range reader.File {
		require.Equal(t, time.Unix(0, 0).UTC(), entry.Modified.UTC())
		require.Equal(t, os.FileMode(0o600), entry.Mode().Perm())
	}
	var manifest BaiduUploadArchiveManifest
	require.NoError(t, json.Unmarshal(readZIPEntry(t, reader.File[0]), &manifest))
	require.Equal(t, batch.Job.PlanKey, manifest.PlanKey)
	require.Equal(t, []byte(payloads[101]), readZIPEntry(t, reader.File[1]))
	require.Equal(t, []byte(payloads[102]), readZIPEntry(t, reader.File[2]))
	require.Empty(t, batchTempEntries(t, filepath.Join(uploadRoot, "9")))
}

func TestRequestAuditUploadPackagerPackBatchReadsSourceNodeAndVolumeFromUploadItem(t *testing.T) {
	packager, batch, payloads, _ := newBatchPackagerFixture(t)
	for i := range batch.Items {
		batch.Items[i].SourceStorageNodeID = "overflow-node"
		batch.Items[i].SourceStorageVolumeID = fmt.Sprintf("volume-%d", i+1)
		require.NoError(t, os.Remove(filepath.Join(packager.sourceRoot, filepath.FromSlash(batch.Items[i].SourcePath))))
	}
	var readIndexes []requestaudit.FileIndex
	packager.SetIndexedFileReader(func(_ context.Context, index requestaudit.FileIndex) ([]byte, error) {
		readIndexes = append(readIndexes, index)
		payload, ok := payloads[index.ID]
		if !ok {
			return nil, os.ErrNotExist
		}
		return []byte(payload), nil
	})

	_, _, err := packager.PackBatch(context.Background(), batch)

	require.NoError(t, err)
	require.Len(t, readIndexes, len(batch.Items))
	for i, index := range readIndexes {
		require.Equal(t, batch.Items[i].SourceAuditFileID, index.ID)
		require.Equal(t, "overflow-node", index.StorageNodeID)
		require.Equal(t, fmt.Sprintf("volume-%d", i+1), index.StorageVolumeID)
	}
}

func TestRequestAuditUploadPackagerPackBatchReusesAndRebuildsArtifact(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)

	first, reused, err := packager.PackBatch(context.Background(), batch)
	require.NoError(t, err)
	require.False(t, reused)
	batch.Job.LocalPath = first.LocalPath
	batch.Job.Size = first.Size
	batch.Job.SHA256 = first.SHA256

	second, reused, err := packager.PackBatch(context.Background(), batch)
	require.NoError(t, err)
	require.True(t, reused)
	require.Equal(t, first, second)

	require.NoError(t, os.WriteFile(first.LocalPath, []byte("corrupt"), 0o600))
	rebuilt, reused, err := packager.PackBatch(context.Background(), batch)
	require.NoError(t, err)
	require.False(t, reused)
	require.Equal(t, first.SHA256, rebuilt.SHA256)
	require.Equal(t, first.Size, rebuilt.Size)
}

func TestRequestAuditUploadPackagerPackBatchRebuildsArtifactWithWrongManifest(t *testing.T) {
	packager, batch, payloads, _ := newBatchPackagerFixture(t)
	first, _, err := packager.PackBatch(context.Background(), batch)
	require.NoError(t, err)
	manifest, err := NewBaiduUploadArchiveManifest(batch)
	require.NoError(t, err)
	manifest.PlanKey = "v2:" + manifestTestSHA("wrong-plan")
	writeBatchArchiveFixture(t, first.LocalPath, manifest, batch.Items, payloads)

	rebuilt, reused, err := packager.PackBatch(context.Background(), batch)

	require.NoError(t, err)
	require.False(t, reused)
	require.Equal(t, first.SHA256, rebuilt.SHA256)
}

func TestRequestAuditUploadPackagerPackBatchRejectsUnsafeOrCorruptSources(t *testing.T) {
	t.Run("path traversal", func(t *testing.T) {
		packager, batch, _, uploadRoot := newBatchPackagerFixture(t)
		batch.Items[1].SourcePath = "../outside.json"

		_, _, err := packager.PackBatch(context.Background(), batch)

		require.ErrorIs(t, err, requestaudit.ErrUnsafeFilePath)
		require.Empty(t, batchArchiveEntries(t, filepath.Join(uploadRoot, "9")))
	})

	t.Run("symlink", func(t *testing.T) {
		packager, batch, _, uploadRoot := newBatchPackagerFixture(t)
		source := filepath.Join(packager.sourceRoot, filepath.FromSlash(batch.Items[1].SourcePath))
		require.NoError(t, os.Remove(source))
		require.NoError(t, os.Symlink(filepath.Join(packager.sourceRoot, filepath.FromSlash(batch.Items[0].SourcePath)), source))

		_, _, err := packager.PackBatch(context.Background(), batch)

		require.ErrorIs(t, err, requestaudit.ErrUnsafeFilePath)
		require.Empty(t, batchArchiveEntries(t, filepath.Join(uploadRoot, "9")))
	})

	t.Run("size mismatch", func(t *testing.T) {
		packager, batch, payloads, uploadRoot := newBatchPackagerFixture(t)
		source := filepath.Join(packager.sourceRoot, filepath.FromSlash(batch.Items[1].SourcePath))
		require.NoError(t, os.WriteFile(source, append([]byte(payloads[102]), '\n'), 0o600))

		_, _, err := packager.PackBatch(context.Background(), batch)

		require.ErrorIs(t, err, requestaudit.ErrRecordIntegrity)
		require.Contains(t, err.Error(), "file size mismatch")
		require.Empty(t, batchArchiveEntries(t, filepath.Join(uploadRoot, "9")))
	})

	t.Run("sha mismatch", func(t *testing.T) {
		packager, batch, payloads, uploadRoot := newBatchPackagerFixture(t)
		source := filepath.Join(packager.sourceRoot, filepath.FromSlash(batch.Items[1].SourcePath))
		changed := strings.Replace(payloads[102], "req-102", "req-103", 1)
		require.Len(t, changed, len(payloads[102]))
		require.NoError(t, os.WriteFile(source, []byte(changed), 0o600))

		_, _, err := packager.PackBatch(context.Background(), batch)

		require.ErrorIs(t, err, requestaudit.ErrRecordIntegrity)
		require.Contains(t, err.Error(), "sha256 mismatch")
		require.Empty(t, batchArchiveEntries(t, filepath.Join(uploadRoot, "9")))
	})

	t.Run("invalid json", func(t *testing.T) {
		packager, batch, _, uploadRoot := newBatchPackagerFixture(t)
		source := filepath.Join(packager.sourceRoot, filepath.FromSlash(batch.Items[1].SourcePath))
		payload := []byte(`{"schema_version":1,"request_id":"req-102"}`)
		require.NoError(t, os.WriteFile(source, payload, 0o600))
		batch.Items[1].SourceSize = int64(len(payload))
		batch.Items[1].SourceSHA256 = manifestTestSHA(string(payload))
		batch.Job.SourceBytes = batch.Items[0].SourceSize + batch.Items[1].SourceSize
		batch.Job.PlanKey = mustBatchPlanKey(t, batch)

		_, _, err := packager.PackBatch(context.Background(), batch)

		require.ErrorIs(t, err, ErrRequestAuditUploadPackagingIntegrity)
		require.ErrorIs(t, err, requestaudit.ErrRecordIntegrity)
		require.Empty(t, batchArchiveEntries(t, filepath.Join(uploadRoot, "9")))
	})
}

func TestRequestAuditUploadPackagerPackBatchCancellationDoesNotPublish(t *testing.T) {
	packager, batch, _, uploadRoot := newBatchPackagerFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, _, err := packager.PackBatch(ctx, batch)

	require.ErrorIs(t, err, ErrRequestAuditUploadPackagingIntegrity)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, batchArchiveEntries(t, filepath.Join(uploadRoot, "9")))
}

func TestRequestAuditUploadPackagerPackBatchPublishGuardPreventsRename(t *testing.T) {
	packager, batch, _, uploadRoot := newBatchPackagerFixture(t)
	guardErr := errors.New("account disabled before archive publication")

	_, _, err := packager.PackBatchGuarded(context.Background(), batch, func(context.Context) error {
		return guardErr
	})

	require.ErrorIs(t, err, guardErr)
	require.Empty(t, batchArchiveEntries(t, filepath.Join(uploadRoot, "9")))
}

func TestRequestAuditUploadPackagerPackBatchCannotRebuildWithoutSource(t *testing.T) {
	packager, batch, _, _ := newBatchPackagerFixture(t)
	artifact, _, err := packager.PackBatch(context.Background(), batch)
	require.NoError(t, err)
	batch.Job.LocalPath = artifact.LocalPath
	batch.Job.Size = artifact.Size
	batch.Job.SHA256 = artifact.SHA256
	require.NoError(t, os.WriteFile(artifact.LocalPath, []byte("corrupt"), 0o600))
	require.NoError(t, os.Remove(filepath.Join(packager.sourceRoot, filepath.FromSlash(batch.Items[0].SourcePath))))

	_, _, err = packager.PackBatch(context.Background(), batch)

	require.ErrorIs(t, err, ErrRequestAuditUploadPackagingIntegrity)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func newBatchPackagerFixture(t *testing.T) (*RequestAuditUploadPackager, BaiduNetdiskUploadBatch, map[int64]string, string) {
	t.Helper()
	sourceRoot := t.TempDir()
	uploadRoot := t.TempDir()
	createdAt := time.Date(2026, 8, 17, 12, 0, 0, 0, time.UTC)
	payloads := map[int64]string{
		101: string(mustPackagerRecord(t, "req-101")),
		102: string(mustPackagerRecord(t, "req-102")),
	}
	items := make([]BaiduNetdiskUploadItem, 0, len(payloads))
	for _, id := range []int64{101, 102} {
		relative := filepath.ToSlash(filepath.Join("records", fmt.Sprintf("%d.json", id)))
		absolute := filepath.Join(sourceRoot, filepath.FromSlash(relative))
		require.NoError(t, os.MkdirAll(filepath.Dir(absolute), 0o700))
		require.NoError(t, os.WriteFile(absolute, []byte(payloads[id]), 0o600))
		items = append(items, BaiduNetdiskUploadItem{
			ID: id + 1000, AuditFileID: id, SourceAuditFileID: id, SourceRequestID: fmt.Sprintf("req-%d", id),
			ModelGroupID: 2, AccountID: 9, ModelName: "gpt-5", RemoteDir: "audit/gpt-5",
			SourcePath: relative, SourceSize: int64(len(payloads[id])), SourceSHA256: manifestTestSHA(payloads[id]), SourceCreatedAt: createdAt,
		})
	}
	batch := BaiduNetdiskUploadBatch{
		Job: BaiduNetdiskUploadJob{
			ID: 7, AccountID: 9, ModelGroupID: 2, FileCount: len(items),
			SourceBytes: items[0].SourceSize + items[1].SourceSize, SourceDate: "2026-08-17",
			RemoteDirSnapshot: "audit/gpt-5", ArchiveVersion: 2, Status: BaiduUploadJobPackaging,
		},
		Items: items,
	}
	batch.Job.PlanKey = mustBatchPlanKey(t, batch)
	hash := strings.TrimPrefix(batch.Job.PlanKey, "v2:")
	batch.Job.RemotePath = "/apps/sub2api/audit/gpt-5/2026/08/17/audit-2026-08-17-" + hash[:12] + ".zip"
	return &RequestAuditUploadPackager{sourceRoot: sourceRoot, uploadRoot: uploadRoot}, batch, payloads, uploadRoot
}

func mustBatchPlanKey(t *testing.T, batch BaiduNetdiskUploadBatch) string {
	t.Helper()
	sourceDate, err := time.Parse("2006-01-02", batch.Job.SourceDate)
	require.NoError(t, err)
	sources := make([]BaiduNetdiskUploadPlanSource, len(batch.Items))
	for index := range batch.Items {
		sources[index] = BaiduNetdiskUploadPlanSource{SourceAuditFileID: batch.Items[index].SourceAuditFileID, SHA256: batch.Items[index].SourceSHA256}
	}
	key, err := BuildBaiduNetdiskUploadPlanKey(BaiduNetdiskUploadPlan{
		ArchiveVersion: batch.Job.ArchiveVersion, AccountID: batch.Job.AccountID, ModelGroupID: batch.Job.ModelGroupID,
		RemoteDir: batch.Job.RemoteDirSnapshot, SourceDate: sourceDate, Sources: sources,
	})
	require.NoError(t, err)
	return key
}

func readZIPEntry(t *testing.T, entry *zip.File) []byte {
	t.Helper()
	reader, err := entry.Open()
	require.NoError(t, err)
	defer reader.Close()
	payload, err := io.ReadAll(reader)
	require.NoError(t, err)
	return payload
}

func mustHashFile(t *testing.T, path string) string {
	t.Helper()
	digest, err := hashFileSHA256(path)
	require.NoError(t, err)
	return digest
}

func batchTempEntries(t *testing.T, directory string) []string {
	t.Helper()
	entries, err := os.ReadDir(directory)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".pack-") || strings.HasSuffix(entry.Name(), ".tmp") {
			names = append(names, entry.Name())
		}
	}
	return names
}

func batchArchiveEntries(t *testing.T, directory string) []string {
	t.Helper()
	entries, err := os.ReadDir(directory)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func writeBatchArchiveFixture(t *testing.T, archivePath string, manifest BaiduUploadArchiveManifest, items []BaiduNetdiskUploadItem, payloads map[int64]string) {
	t.Helper()
	file, err := os.Create(archivePath)
	require.NoError(t, err)
	writer := zip.NewWriter(file)
	manifestEntry, err := writer.CreateHeader(deterministicZIPHeader("manifest.json"))
	require.NoError(t, err)
	manifestBytes, err := json.Marshal(manifest)
	require.NoError(t, err)
	_, err = manifestEntry.Write(manifestBytes)
	require.NoError(t, err)
	for _, item := range items {
		entry, createErr := writer.CreateHeader(deterministicZIPHeader(fmt.Sprintf("records/%d.json", item.SourceAuditFileID)))
		require.NoError(t, createErr)
		_, writeErr := entry.Write([]byte(payloads[item.SourceAuditFileID]))
		require.NoError(t, writeErr)
	}
	require.NoError(t, writer.Close())
	require.NoError(t, file.Sync())
	require.NoError(t, file.Close())
}

func mustPackagerRecord(t *testing.T, requestID string) []byte {
	t.Helper()
	data, err := json.Marshal(requestaudit.RecordV2{SchemaVersion: requestaudit.RecordSchemaVersionV2, MetadataV2: requestaudit.MetadataV2{RequestID: requestID}, Route: requestaudit.RouteV2{RequestedModel: "gpt-5"}})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

type fakePackagerAuditRepository struct {
	index  requestaudit.FileIndex
	getErr error
}

func (f *fakePackagerAuditRepository) Upsert(context.Context, requestaudit.FileIndex) (int64, error) {
	return f.index.ID, nil
}
func (f *fakePackagerAuditRepository) List(context.Context, requestaudit.FileFilter) (requestaudit.FilePage, error) {
	return requestaudit.FilePage{}, nil
}
func (f *fakePackagerAuditRepository) GetByID(context.Context, int64) (requestaudit.FileIndex, error) {
	return f.index, f.getErr
}
func (f *fakePackagerAuditRepository) Summary(context.Context, requestaudit.FileFilter) (requestaudit.FileSummary, error) {
	return requestaudit.FileSummary{}, nil
}
func (f *fakePackagerAuditRepository) Tree(context.Context, requestaudit.FileFilter) ([]requestaudit.TreeEntry, error) {
	return nil, nil
}
func (f *fakePackagerAuditRepository) Nodes(context.Context, requestaudit.FileFilter) ([]requestaudit.NodeSummary, error) {
	return nil, nil
}
func (f *fakePackagerAuditRepository) ListAfterID(context.Context, requestaudit.FileFilter, int64, int64, int) ([]requestaudit.FileIndex, error) {
	return nil, nil
}
func (f *fakePackagerAuditRepository) DeleteByIDs(context.Context, []int64) error { return nil }

type fakePackagerModelGroupRepository struct{ group BaiduNetdiskModelGroup }

func (f *fakePackagerModelGroupRepository) Create(context.Context, BaiduNetdiskModelGroup) (BaiduNetdiskModelGroup, error) {
	return f.group, nil
}
func (f *fakePackagerModelGroupRepository) Update(context.Context, BaiduNetdiskModelGroup) (BaiduNetdiskModelGroup, error) {
	return f.group, nil
}
func (f *fakePackagerModelGroupRepository) Delete(context.Context, int64) error { return nil }
func (f *fakePackagerModelGroupRepository) List(context.Context) ([]BaiduNetdiskModelGroup, error) {
	return []BaiduNetdiskModelGroup{f.group}, nil
}
func (f *fakePackagerModelGroupRepository) FindByModel(context.Context, string) (BaiduNetdiskModelGroup, error) {
	return f.group, nil
}

type fakePackagerAccountRepository struct{ account BaiduNetdiskAccount }

func (f *fakePackagerAccountRepository) Create(context.Context, string) (BaiduNetdiskAccount, error) {
	return f.account, nil
}
func (f *fakePackagerAccountRepository) List(context.Context) ([]BaiduNetdiskAccount, error) {
	return []BaiduNetdiskAccount{f.account}, nil
}
func (f *fakePackagerAccountRepository) Get(_ context.Context, id int64) (BaiduNetdiskAccount, error) {
	if id != f.account.ID {
		return BaiduNetdiskAccount{}, sql.ErrNoRows
	}
	return f.account, nil
}
func (f *fakePackagerAccountRepository) GetCredential(context.Context, int64) (BaiduNetdiskAccountCredential, error) {
	return BaiduNetdiskAccountCredential{BaiduNetdiskAccount: f.account}, nil
}
func (f *fakePackagerAccountRepository) FindByUID(context.Context, string) (BaiduNetdiskAccount, error) {
	return BaiduNetdiskAccount{}, sql.ErrNoRows
}
func (f *fakePackagerAccountRepository) SaveAuthorization(context.Context, int64, string, string, string, time.Time, int64, int64) error {
	return nil
}
func (f *fakePackagerAccountRepository) SetEnabled(context.Context, int64, bool) error { return nil }
func (f *fakePackagerAccountRepository) SetStatus(context.Context, int64, BaiduNetdiskAccountStatus, string) error {
	return nil
}
func (f *fakePackagerAccountRepository) BeginTokenLease(context.Context, int64, string, time.Time) (bool, error) {
	return true, nil
}
func (f *fakePackagerAccountRepository) UpdateTokens(context.Context, int64, int64, string, string, time.Time) (bool, error) {
	return true, nil
}
func (f *fakePackagerAccountRepository) CreateAuthSession(context.Context, BaiduNetdiskAuthSession) (int64, error) {
	return 1, nil
}
func (f *fakePackagerAccountRepository) ConsumeAuthSession(context.Context, string, time.Time) (BaiduNetdiskAuthSession, error) {
	return BaiduNetdiskAuthSession{}, nil
}

type fakePackagerUploadRepository struct {
	job          BaiduNetdiskUploadJob
	createErr    error
	createResult *BaiduNetdiskUploadJob
}

func (f *fakePackagerUploadRepository) EnsureItem(context.Context, BaiduNetdiskUploadItem) (BaiduNetdiskUploadItem, error) {
	return BaiduNetdiskUploadItem{}, nil
}
func (f *fakePackagerUploadRepository) ListItems(context.Context, int64, []BaiduNetdiskUploadItemStatus, int) ([]BaiduNetdiskUploadItem, error) {
	return nil, nil
}
func (f *fakePackagerUploadRepository) UpdateItem(context.Context, BaiduNetdiskUploadItem, BaiduNetdiskUploadItemStatus) (bool, error) {
	return true, nil
}
func (f *fakePackagerUploadRepository) CreateJob(_ context.Context, job BaiduNetdiskUploadJob) (BaiduNetdiskUploadJob, error) {
	if f.createErr != nil {
		return BaiduNetdiskUploadJob{}, f.createErr
	}
	f.job = job
	if f.createResult != nil {
		return *f.createResult, nil
	}
	return job, nil
}
func (f *fakePackagerUploadRepository) ListJobs(context.Context, int64, []BaiduNetdiskUploadJobStatus, int) ([]BaiduNetdiskUploadJob, error) {
	return nil, nil
}
func (f *fakePackagerUploadRepository) UpdateJob(context.Context, BaiduNetdiskUploadJob, BaiduNetdiskUploadJobStatus) (bool, error) {
	return true, nil
}
func (f *fakePackagerUploadRepository) ListJobsForItems(context.Context, []int64) ([]BaiduNetdiskUploadJob, error) {
	return nil, nil
}
func (f *fakePackagerUploadRepository) ListParts(context.Context, int64) ([]BaiduNetdiskUploadPart, error) {
	return nil, nil
}
func (f *fakePackagerUploadRepository) UpsertPart(context.Context, BaiduNetdiskUploadPart) error {
	return nil
}

func TestBaiduBatchArchiveNameUsesCanonicalRemoteFilename(t *testing.T) {
	name, err := baiduBatchArchiveName(BaiduNetdiskUploadJob{
		RemotePath: "/apps/sub2api/2026-07-28/claude-fable-5/claude-fable-5-2026-07-28-part-00165.zip",
	})
	if err != nil {
		t.Fatal(err)
	}
	if name != "claude-fable-5-2026-07-28-part-00165.zip" {
		t.Fatalf("archive name = %q", name)
	}
}
