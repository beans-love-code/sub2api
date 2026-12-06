package requestaudit

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type exportTestRepository struct {
	mu    sync.Mutex
	items []FileIndex
}

type managerExportTestRepository struct {
	*exportTestRepository
	*MemoryExportStore
}

type retentionExportRepository struct {
	*managerExportTestRepository
	item          FileIndex
	readStarted   chan struct{}
	allowRead     chan struct{}
	readStartOnce sync.Once
	deleteMu      sync.Mutex
	deletedIDs    []int64
}

func (r *retentionExportRepository) ListAfterID(ctx context.Context, _ FileFilter, afterID, maxID int64, _ int) ([]FileIndex, error) {
	if afterID >= r.item.ID || (maxID > 0 && r.item.ID > maxID) {
		return nil, nil
	}
	r.readStartOnce.Do(func() { close(r.readStarted) })
	select {
	case <-r.allowRead:
		return []FileIndex{r.item}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (r *retentionExportRepository) List(context.Context, FileFilter) (FilePage, error) {
	r.deleteMu.Lock()
	defer r.deleteMu.Unlock()
	if len(r.deletedIDs) > 0 {
		return FilePage{}, nil
	}
	return FilePage{Items: []FileIndex{r.item}, Total: 1}, nil
}

func (r *retentionExportRepository) DeleteByIDs(_ context.Context, ids []int64) error {
	r.deleteMu.Lock()
	r.deletedIDs = append(r.deletedIDs, ids...)
	r.deleteMu.Unlock()
	return nil
}

func (r *retentionExportRepository) wasDeleted() bool {
	r.deleteMu.Lock()
	defer r.deleteMu.Unlock()
	return len(r.deletedIDs) > 0
}

type blockingExportSource struct {
	started chan struct{}
	release chan struct{}
	item    FileIndex
	once    sync.Once
}

func (r *blockingExportSource) MaxID(context.Context) (int64, error) { return r.item.ID, nil }
func (r *blockingExportSource) ListAfterID(ctx context.Context, _ FileFilter, afterID, _ int64, _ int) ([]FileIndex, error) {
	if afterID >= r.item.ID {
		return nil, nil
	}
	r.once.Do(func() { close(r.started) })
	select {
	case <-r.release:
		return []FileIndex{r.item}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (r *exportTestRepository) Upsert(context.Context, FileIndex) (int64, error) { return 0, nil }
func (r *exportTestRepository) List(context.Context, FileFilter) (FilePage, error) {
	return FilePage{}, nil
}
func (r *exportTestRepository) GetByID(_ context.Context, id int64) (FileIndex, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, item := range r.items {
		if item.ID == id {
			return item, nil
		}
	}
	return FileIndex{}, os.ErrNotExist
}
func (r *exportTestRepository) Summary(context.Context, FileFilter) (FileSummary, error) {
	return FileSummary{}, nil
}
func (r *exportTestRepository) Tree(context.Context, FileFilter) ([]TreeEntry, error) {
	return nil, nil
}
func (r *exportTestRepository) Nodes(context.Context, FileFilter) ([]NodeSummary, error) {
	return nil, nil
}
func (r *exportTestRepository) ListAfterID(_ context.Context, filter FileFilter, afterID, maxID int64, limit int) ([]FileIndex, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]FileIndex, 0, limit)
	for _, item := range r.items {
		if item.ID <= afterID || (maxID > 0 && item.ID > maxID) {
			continue
		}
		if filter.RequestedModel != "" && item.RequestedModel != filter.RequestedModel {
			continue
		}
		result = append(result, item)
		if len(result) >= limit {
			break
		}
	}
	return result, nil
}
func (r *exportTestRepository) DeleteByIDs(context.Context, []int64) error { return nil }
func (r *exportTestRepository) MaxID(context.Context) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var max int64
	for _, item := range r.items {
		if item.ID > max {
			max = item.ID
		}
	}
	return max, nil
}

func TestAuditExportCapturesFilterAndMaximumID(t *testing.T) {
	repo := &exportTestRepository{items: []FileIndex{{ID: 9}}}
	service := NewExportService(ExportOptions{RootDir: t.TempDir(), Repository: repo, Store: NewMemoryExportStore(), ChunkSizeBytes: 1024})
	job, err := service.Create(context.Background(), FileFilter{RequestedModel: "gpt-4o"}, 1024)
	require.NoError(t, err)
	require.Equal(t, int64(9), job.MaxFileID)
	require.Equal(t, "gpt-4o", job.Filter.RequestedModel)
	require.JSONEq(t, `{"requested_model":"gpt-4o"}`, string(job.FilterSnapshot))
}

func TestAuditExportUsesIDCursorAndCreatesManifestWithSHA256(t *testing.T) {
	root := t.TempDir()
	body1, body2 := []byte(`{"schema_version":2,"request_id":"one"}`), []byte(`{"schema_version":2,"request_id":"two"}`)
	path1 := filepath.Join(root, "openai", "one.json")
	path2 := filepath.Join(root, "openai", "two.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(path1), 0o750))
	require.NoError(t, os.WriteFile(path1, body1, 0o640))
	require.NoError(t, os.WriteFile(path2, body2, 0o640))
	repo := &exportTestRepository{items: []FileIndex{{ID: 1, FilePath: "openai/one.json"}, {ID: 2, FilePath: "openai/two.json"}}}
	service := NewExportService(ExportOptions{RootDir: root, Repository: repo, Store: NewMemoryExportStore(), ChunkSizeBytes: 1})
	job, err := service.Create(context.Background(), FileFilter{}, 1)
	require.NoError(t, err)
	service.RunOnce(context.Background(), job.ID)
	got, err := service.Get(context.Background(), job.ID)
	require.NoError(t, err)
	require.Equal(t, ExportStatusCompleted, got.Status)
	require.Equal(t, int64(2), got.TotalFiles)
	chunks, err := service.Chunks(context.Background(), job.ID)
	require.NoError(t, err)
	require.Len(t, chunks, 2)
	require.FileExists(t, filepath.Join(root, chunks[0].FilePath))
	manifest, err := os.ReadFile(filepath.Join(root, "exports", jobIDString(job.ID), "manifest.json"))
	require.NoError(t, err)
	var decoded ExportManifest
	require.NoError(t, json.Unmarshal(manifest, &decoded))
	require.Len(t, decoded.Entries, 2)
	digest := sha256.Sum256(body1)
	require.Equal(t, hex.EncodeToString(digest[:]), decoded.Entries[0].SHA256)

	reader, _, err := service.OpenChunk(context.Background(), job.ID, chunks[0].ChunkNo)
	require.NoError(t, err)
	defer reader.Close()
	gzipReader, err := gzip.NewReader(reader)
	require.NoError(t, err)
	tarReader := tar.NewReader(gzipReader)
	_, err = tarReader.Next()
	require.NoError(t, err)
	_, err = io.ReadAll(tarReader)
	require.NoError(t, err)
}

func TestAuditExportReadsRecordThroughStorageAwareReader(t *testing.T) {
	root := t.TempDir()
	relative := "openai/remote.json"
	body := []byte(`{"schema_version":2,"request_id":"remote"}`)
	repo := &exportTestRepository{items: []FileIndex{{ID: 1, RequestID: "remote", FilePath: relative, StorageNodeID: "remote-node"}}}
	called := false
	service := NewExportService(ExportOptions{
		RootDir:    root,
		Repository: repo,
		Store:      NewMemoryExportStore(),
		ReadFile: func(ctx context.Context, index FileIndex) ([]byte, error) {
			called = true
			require.Equal(t, "remote-node", index.StorageNodeID)
			return body, nil
		},
	})
	job, err := service.Create(context.Background(), FileFilter{}, 1024)
	require.NoError(t, err)
	require.NoError(t, service.RunOnce(context.Background(), job.ID))
	require.True(t, called)
	got, err := service.Get(context.Background(), job.ID)
	require.NoError(t, err)
	require.Equal(t, ExportStatusCompleted, got.Status)
}

func TestAuditExportDoesNotCompleteWhenDirectorySyncFails(t *testing.T) {
	root := t.TempDir()
	body := []byte(`{"schema_version":2,"request_id":"sync-failure"}`)
	relative := "openai/sync-failure.json"
	path := filepath.Join(root, filepath.FromSlash(relative))
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, body, 0o640))
	repo := &exportTestRepository{items: []FileIndex{{ID: 1, FilePath: relative}}}
	store := NewMemoryExportStore()
	service := NewExportService(ExportOptions{RootDir: root, Repository: repo, Store: store, ChunkSizeBytes: 1024})
	directorySyncErr := errors.New("directory sync unavailable")
	service.syncDirectory = func(string) error { return directorySyncErr }
	job, err := service.Create(context.Background(), FileFilter{}, 1024)
	require.NoError(t, err)

	service.RunOnce(context.Background(), job.ID)

	got, err := service.Get(context.Background(), job.ID)
	require.NoError(t, err)
	require.Equal(t, ExportStatusFailed, got.Status)
	require.Contains(t, got.ErrorMessage, directorySyncErr.Error())
	chunks, err := service.Chunks(context.Background(), job.ID)
	require.NoError(t, err)
	require.Empty(t, chunks)
}

func TestAuditExportFailsWhenRecordFileIsMissing(t *testing.T) {
	repo := &exportTestRepository{items: []FileIndex{{ID: 1, FilePath: "missing.json"}}}
	service := NewExportService(ExportOptions{RootDir: t.TempDir(), Repository: repo, Store: NewMemoryExportStore()})
	job, err := service.Create(context.Background(), FileFilter{}, 1024)
	require.NoError(t, err)
	require.NoError(t, service.RunOnce(context.Background(), job.ID))

	got, err := service.Get(context.Background(), job.ID)
	require.NoError(t, err)
	require.Equal(t, ExportStatusFailed, got.Status)
	require.Contains(t, got.ErrorMessage, "missing.json")
}

func TestAuditExportRejectsRecordThatDoesNotMatchIndexDigest(t *testing.T) {
	root := t.TempDir()
	relative := "openai/request.json"
	body := []byte(`{"schema_version":2,"request_id":"req-1"}`)
	path := filepath.Join(root, filepath.FromSlash(relative))
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, body, 0o640))
	originalDigest := sha256.Sum256([]byte(`{"schema_version":2,"request_id":"original"}`))
	repo := &exportTestRepository{items: []FileIndex{{ID: 1, RequestID: "req-1", FilePath: relative, FileSize: int64(len(body)), SHA256: hex.EncodeToString(originalDigest[:])}}}
	service := NewExportService(ExportOptions{RootDir: root, Repository: repo, Store: NewMemoryExportStore()})
	job, err := service.Create(context.Background(), FileFilter{}, 1024)
	require.NoError(t, err)
	require.NoError(t, service.RunOnce(context.Background(), job.ID))

	got, err := service.Get(context.Background(), job.ID)
	require.NoError(t, err)
	require.Equal(t, ExportStatusFailed, got.Status)
	require.Contains(t, got.ErrorMessage, "sha256 mismatch")
}

func TestAuditExportRejectsSymlinkedExportDirectory(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	require.NoError(t, os.Symlink(outside, filepath.Join(root, "exports")))
	service := NewExportService(ExportOptions{RootDir: root, Repository: &exportTestRepository{}, Store: NewMemoryExportStore()})
	job, err := service.Create(context.Background(), FileFilter{}, 1024)
	require.NoError(t, err)
	require.NoError(t, service.RunOnce(context.Background(), job.ID))

	got, err := service.Get(context.Background(), job.ID)
	require.NoError(t, err)
	require.Equal(t, ExportStatusFailed, got.Status)
	require.Contains(t, got.ErrorMessage, ErrUnsafeFilePath.Error())
	require.NoFileExists(t, filepath.Join(outside, jobIDString(job.ID), "manifest.json"))
}

func TestAuditExportRejectsTamperedChunkDownload(t *testing.T) {
	root := t.TempDir()
	store := NewMemoryExportStore()
	service := NewExportService(ExportOptions{RootDir: root, Repository: &exportTestRepository{}, Store: store})
	job, err := service.Create(context.Background(), FileFilter{}, 1024)
	require.NoError(t, err)
	relative := filepath.ToSlash(filepath.Join("exports", jobIDString(job.ID), "part-000001.tar.gz"))
	absolute := filepath.Join(root, filepath.FromSlash(relative))
	require.NoError(t, os.MkdirAll(filepath.Dir(absolute), 0o750))
	require.NoError(t, os.WriteFile(absolute, []byte("tampered"), 0o640))
	require.NoError(t, store.CreateExportChunk(context.Background(), ExportChunk{ExportID: job.ID, ChunkNo: 1, FilePath: relative, FileSize: 8, SHA256: strings.Repeat("0", 64)}))

	reader, _, err := service.OpenChunk(context.Background(), job.ID, 1)
	require.Error(t, err)
	require.Nil(t, reader)
}

func TestAuditExportRejectsChunksOwnedByAnotherNode(t *testing.T) {
	root := t.TempDir()
	store := NewMemoryExportStore()
	now := time.Now().UTC()
	job, err := store.CreateExport(context.Background(), ExportTask{
		OwnerID: "node-a", Status: ExportStatusCompleted, CreatedAt: now, UpdatedAt: now,
	})
	require.NoError(t, err)
	relative := filepath.ToSlash(filepath.Join("exports", jobIDString(job.ID), "part-000001.tar.gz"))
	absolute := filepath.Join(root, filepath.FromSlash(relative))
	require.NoError(t, os.MkdirAll(filepath.Dir(absolute), 0o750))
	require.NoError(t, os.WriteFile(absolute, []byte("chunk"), 0o640))
	require.NoError(t, store.CreateExportChunk(context.Background(), ExportChunk{
		ExportID: job.ID, ChunkNo: 1, FilePath: relative, FileSize: 5,
	}))
	service := NewExportService(ExportOptions{
		RootDir: root, OwnerID: "node-b", Repository: &exportTestRepository{}, Store: store,
	})

	_, err = service.Chunks(context.Background(), job.ID)
	require.ErrorIs(t, err, sql.ErrNoRows)
	reader, _, err := service.OpenChunk(context.Background(), job.ID, 1)
	require.ErrorIs(t, err, sql.ErrNoRows)
	require.Nil(t, reader)
}

func TestAuditExportCancelRetryAndInterruptedAreIdempotent(t *testing.T) {
	store := NewMemoryExportStore()
	service := NewExportService(ExportOptions{RootDir: t.TempDir(), Repository: &exportTestRepository{}, Store: store})
	job, err := service.Create(context.Background(), FileFilter{}, 1024)
	require.NoError(t, err)
	require.NoError(t, service.Cancel(context.Background(), job.ID))
	require.NoError(t, service.Cancel(context.Background(), job.ID))
	got, err := service.Get(context.Background(), job.ID)
	require.NoError(t, err)
	require.Equal(t, ExportStatusCancelled, got.Status)

	job2, err := service.Create(context.Background(), FileFilter{}, 1024)
	require.NoError(t, err)
	require.NoError(t, store.MarkRunning(context.Background(), job2.ID))
	require.NoError(t, service.MarkInterrupted(context.Background()))
	got, err = service.Get(context.Background(), job2.ID)
	require.NoError(t, err)
	require.Equal(t, ExportStatusInterrupted, got.Status)
	require.NoError(t, service.Retry(context.Background(), job2.ID))
	got, err = service.Get(context.Background(), job2.ID)
	require.NoError(t, err)
	require.Equal(t, ExportStatusPending, got.Status)
}

func TestAuditExportCancelCannotBeOverwrittenByWorkerCompletion(t *testing.T) {
	root := t.TempDir()
	body := []byte(`{"schema_version":2,"request_id":"req-cancel"}`)
	relative := "openai/request.json"
	path := filepath.Join(root, filepath.FromSlash(relative))
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, body, 0o640))
	digest := sha256.Sum256(body)
	source := &blockingExportSource{started: make(chan struct{}), release: make(chan struct{}), item: FileIndex{ID: 1, RequestID: "req-cancel", FilePath: relative, FileSize: int64(len(body)), SHA256: hex.EncodeToString(digest[:])}}
	store := NewMemoryExportStore()
	service := NewExportService(ExportOptions{RootDir: root, Repository: source, Store: store})
	job, err := service.Create(context.Background(), FileFilter{}, 1024)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- service.RunOnce(context.Background(), job.ID) }()
	<-source.started
	require.NoError(t, service.Cancel(context.Background(), job.ID))
	close(source.release)
	require.NoError(t, <-done)

	got, err := service.Get(context.Background(), job.ID)
	require.NoError(t, err)
	require.Equal(t, ExportStatusCanceled, got.Status)
}

func TestAuditExportConcurrentRetryHasSingleWinner(t *testing.T) {
	store := NewMemoryExportStore()
	service := NewExportService(ExportOptions{RootDir: t.TempDir(), Repository: &exportTestRepository{}, Store: store})
	job, err := store.CreateExport(context.Background(), ExportTask{OwnerID: service.ownerID, Status: ExportStatusFailed, CreatedAt: time.Now(), UpdatedAt: time.Now()})
	require.NoError(t, err)
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); results <- service.Retry(context.Background(), job.ID) }()
	}
	wg.Wait()
	close(results)
	var succeeded, failed int
	for err := range results {
		if err == nil {
			succeeded++
		} else {
			failed++
		}
	}
	require.Equal(t, 1, succeeded)
	require.Equal(t, 1, failed)
}

func TestAuditExportRetryCleansOldArtifactsAfterWorkerClaim(t *testing.T) {
	root := t.TempDir()
	store := NewMemoryExportStore()
	service := NewExportService(ExportOptions{RootDir: root, OwnerID: "node-a", Repository: &exportTestRepository{}, Store: store})
	now := time.Now().UTC()
	job, err := store.CreateExport(context.Background(), ExportTask{
		OwnerID: "node-a", Status: ExportStatusFailed, TargetBytes: 1 << 20, CreatedAt: now, UpdatedAt: now,
	})
	require.NoError(t, err)
	oldRelative := filepath.ToSlash(filepath.Join("exports", jobIDString(job.ID), "part-000009.tar.gz"))
	oldAbsolute := filepath.Join(root, filepath.FromSlash(oldRelative))
	require.NoError(t, os.MkdirAll(filepath.Dir(oldAbsolute), 0o750))
	require.NoError(t, os.WriteFile(oldAbsolute, []byte("old"), 0o640))
	require.NoError(t, store.CreateExportChunk(context.Background(), ExportChunk{
		ExportID: job.ID, ChunkNo: 9, FilePath: oldRelative, FileSize: 3,
	}))

	require.NoError(t, service.Retry(context.Background(), job.ID))
	require.NoError(t, service.RunOnce(context.Background(), job.ID))

	got, err := service.Get(context.Background(), job.ID)
	require.NoError(t, err)
	require.Equal(t, ExportStatusCompleted, got.Status)
	require.NoFileExists(t, oldAbsolute)
	chunks, err := service.Chunks(context.Background(), job.ID)
	require.NoError(t, err)
	require.Empty(t, chunks)
	require.FileExists(t, filepath.Join(root, "exports", jobIDString(job.ID), "manifest.json"))
}

func TestAuditExportManagerRequiresStartedLifecycle(t *testing.T) {
	repo := &managerExportTestRepository{exportTestRepository: &exportTestRepository{}, MemoryExportStore: NewMemoryExportStore()}
	disabled := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: t.TempDir()}}, nil, repo)
	_, err := disabled.CreateExport(context.Background(), ExportCreateOptions{})
	require.Error(t, err)

	started := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{Enabled: false, RootDir: t.TempDir()}}, nil, repo)
	require.NoError(t, started.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, started.Stop(context.Background())) })
	_, err = started.CreateExport(context.Background(), ExportCreateOptions{})
	require.NoError(t, err)

	stopped := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{Enabled: true, RootDir: t.TempDir()}}, nil, repo)
	_, err = stopped.CreateExport(context.Background(), ExportCreateOptions{})
	require.Error(t, err)
}

func TestAuditExportManagerRejectsCreateAndRetryWhileStopping(t *testing.T) {
	repo := &managerExportTestRepository{exportTestRepository: &exportTestRepository{}, MemoryExportStore: NewMemoryExportStore()}
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{Enabled: true, RootDir: t.TempDir()}}, nil, repo)
	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { _ = manager.Stop(context.Background()) })
	now := time.Now().UTC()
	job, err := repo.CreateExport(context.Background(), ExportTask{
		OwnerID: manager.exportOwner, Status: ExportStatusFailed, TargetBytes: 1 << 20, CreatedAt: now, UpdatedAt: now,
	})
	require.NoError(t, err)
	manager.stopMu.Lock()
	manager.exportStopping = true
	manager.stopMu.Unlock()

	_, err = manager.CreateExport(context.Background(), ExportCreateOptions{})
	require.Error(t, err)
	_, err = manager.RetryExport(context.Background(), job.ID)
	require.Error(t, err)
	got, err := repo.GetExport(context.Background(), job.ID)
	require.NoError(t, err)
	require.Equal(t, ExportStatusFailed, got.Status)
}

func TestAuditExportManagerRecoversOwnedQueuedTask(t *testing.T) {
	repo := &managerExportTestRepository{exportTestRepository: &exportTestRepository{}, MemoryExportStore: NewMemoryExportStore()}
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{Enabled: true, RootDir: t.TempDir()}}, nil, repo)
	now := time.Now().UTC()
	task, err := repo.CreateExport(context.Background(), ExportTask{OwnerID: manager.exportOwner, Status: ExportStatusQueued, TargetBytes: 1 << 20, CreatedAt: now, UpdatedAt: now})
	require.NoError(t, err)
	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { _ = manager.Stop(context.Background()) })
	require.Eventually(t, func() bool {
		got, getErr := repo.GetExport(context.Background(), task.ID)
		return getErr == nil && got.Status == ExportStatusCompleted
	}, time.Second, 10*time.Millisecond)
}

func TestAuditExportManagerPreventsRetentionFromDeletingActiveSnapshot(t *testing.T) {
	root := t.TempDir()
	body := []byte(`{"schema_version":2,"derivation_version":1,"request_id":"retention-export","created_at":"2026-07-01T00:00:00Z","identity":{"user_id":1,"api_key_id":1},"route":{"protocol":"openai","endpoint":"/v1/responses","requested_model":"gpt-4o","is_stream":false},"request":{},"response":{},"usage":{},"runtime":{"complete":true}}`)
	relative := filepath.ToSlash(filepath.Join("node", "openai", "gpt-4o", "2026-07-01", "retention-export.json"))
	absolute := filepath.Join(root, filepath.FromSlash(relative))
	require.NoError(t, os.MkdirAll(filepath.Dir(absolute), 0o750))
	require.NoError(t, os.WriteFile(absolute, body, 0o640))
	digest := sha256.Sum256(body)
	item := FileIndex{
		ID: 1, RequestID: "retention-export", NodeID: "retention-export-node", FilePath: relative,
		FileSize: int64(len(body)), SHA256: hex.EncodeToString(digest[:]),
		CreatedAt: time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC),
	}
	base := &managerExportTestRepository{
		exportTestRepository: &exportTestRepository{items: []FileIndex{item}},
		MemoryExportStore:    NewMemoryExportStore(),
	}
	repo := &retentionExportRepository{
		managerExportTestRepository: base,
		item:                        item,
		readStarted:                 make(chan struct{}),
		allowRead:                   make(chan struct{}),
	}
	require.NoError(t, os.WriteFile(filepath.Join(root, ".node-id"), []byte(item.NodeID+"\n"), 0o640))
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4, ScanIntervalSeconds: 60,
	}}, &memoryRuntimeStore{cfg: RuntimeConfig{RetentionDays: 0}}, repo)
	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })
	_, err := manager.snapshotStore.Publish(RuntimeConfig{RetentionDays: 30})
	require.NoError(t, err)

	job, err := manager.CreateExport(context.Background(), ExportCreateOptions{TargetBytes: 1 << 20})
	require.NoError(t, err)
	select {
	case <-repo.readStarted:
	case <-time.After(time.Second):
		t.Fatal("export did not begin reading its snapshot")
	}

	cleanupDone := make(chan error, 1)
	go func() {
		_, cleanupErr := manager.CleanupExpired(context.Background(), time.Date(2026, 8, 15, 0, 0, 0, 0, time.UTC), 100)
		cleanupDone <- cleanupErr
	}()
	require.Never(t, repo.wasDeleted, 100*time.Millisecond, 10*time.Millisecond)
	require.FileExists(t, absolute)

	close(repo.allowRead)
	require.Eventually(t, func() bool {
		got, getErr := manager.GetExport(context.Background(), job.ID)
		return getErr == nil && got.Status == ExportStatusCompleted
	}, time.Second, 10*time.Millisecond)
	require.NoError(t, <-cleanupDone)
	require.True(t, repo.wasDeleted())
	require.NoFileExists(t, absolute)
}

func TestAuditExportRejectsPathEscapeAndStreamsDownload(t *testing.T) {
	service := NewExportService(ExportOptions{RootDir: t.TempDir(), Repository: &exportTestRepository{}, Store: NewMemoryExportStore()})
	job, err := service.Create(context.Background(), FileFilter{}, 1)
	require.NoError(t, err)
	_, err = service.AddTestChunk(context.Background(), job.ID, ExportChunk{ChunkNo: 1, FilePath: "../escape.tar.gz"})
	require.ErrorIs(t, err, ErrUnsafeFilePath)
	_, _, err = service.OpenChunk(context.Background(), job.ID, 1)
	require.Error(t, err)
}

func TestAuditExportChunkManifestSizeAndSHA(t *testing.T) {
	manifest := ExportManifest{Entries: []ExportManifestEntry{{Path: "a.json", Size: 3, SHA256: "abc"}}, GeneratedAt: time.Now()}
	require.Equal(t, int64(3), manifest.TotalBytes())
}

func TestAuditExportFilterSnapshotKeepsEqualTimeBounds(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Nanosecond)
	payload, err := marshalFilterSnapshot(FileFilter{CreatedFrom: &now, CreatedTo: &now})
	require.NoError(t, err)
	filter, err := unmarshalFilterSnapshot(payload)
	require.NoError(t, err)
	require.NotNil(t, filter.CreatedFrom)
	require.NotNil(t, filter.CreatedTo)
	require.Equal(t, now, *filter.CreatedFrom)
	require.Equal(t, now, *filter.CreatedTo)
}

func TestAuditExportFilterSnapshotRejectsReversedTimeBounds(t *testing.T) {
	_, err := unmarshalFilterSnapshot([]byte(`{"created_from":"2026-08-15T00:00:00Z","created_to":"2026-08-14T00:00:00Z"}`))
	require.Error(t, err)
}
