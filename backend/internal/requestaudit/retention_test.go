package requestaudit

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestCleanupExpiredDeletesOnlyRecordsOutsideRetentionWindow(t *testing.T) {
	now := time.Date(2026, time.August, 15, 12, 0, 0, 0, time.UTC)
	root := t.TempDir()
	repo := &retentionRepository{}
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root}}, nil, repo)
	old := createRetentionFile(t, root, 1, "old.json", now.AddDate(0, 0, -31))
	fresh := createRetentionFile(t, root, 2, "fresh.json", now.AddDate(0, 0, -29))
	foreign := createRetentionFile(t, root, 3, "foreign-old.json", now.AddDate(0, 0, -40))
	old.NodeID = manager.exportOwner
	fresh.NodeID = manager.exportOwner
	foreign.NodeID = "another-node"
	repo.items = []FileIndex{old, fresh, foreign}
	_, err := manager.snapshotStore.Publish(RuntimeConfig{RetentionDays: 30})
	require.NoError(t, err)

	result, err := manager.CleanupExpired(context.Background(), now, 100)

	require.NoError(t, err)
	require.Equal(t, 1, result.DeletedIndexes)
	require.Equal(t, 1, result.DeletedFiles)
	require.NoFileExists(t, filepath.Join(root, old.FilePath))
	require.FileExists(t, filepath.Join(root, fresh.FilePath))
	require.FileExists(t, filepath.Join(root, foreign.FilePath))
	require.Equal(t, []int64{1}, repo.deletedIDs)
	require.Len(t, repo.filters, 1)
	require.Equal(t, now.AddDate(0, 0, -30), *repo.filters[0].CreatedTo)
	require.Equal(t, manager.exportOwner, repo.filters[0].NodeID)
}

func TestCleanupExpiredUsesConfiguredNodeID(t *testing.T) {
	now := time.Date(2026, time.August, 15, 12, 0, 0, 0, time.UTC)
	root := t.TempDir()
	repo := &retentionRepository{}
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		RootDir: root,
		NodeID:  "audit-node-a",
	}}, nil, repo)
	item := createRetentionFile(t, root, 1, "expired.json", now.AddDate(0, 0, -31))
	item.NodeID = "audit-node-a"
	repo.items = []FileIndex{item}
	_, err := manager.snapshotStore.Publish(RuntimeConfig{RetentionDays: 30})
	require.NoError(t, err)

	result, err := manager.CleanupExpired(context.Background(), now, 100)

	require.NoError(t, err)
	require.Equal(t, 1, result.DeletedIndexes)
	require.Equal(t, "audit-node-a", repo.filters[0].NodeID)
}

func TestCleanupExpiredPreservesFilesWithActiveUploadLedger(t *testing.T) {
	now := time.Date(2026, time.August, 15, 12, 0, 0, 0, time.UTC)
	root := t.TempDir()
	repo := &guardedRetentionRepository{retentionRepository: &retentionRepository{}}
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root}}, nil, repo)
	protected := createRetentionFile(t, root, 1, "protected.json", now.AddDate(0, 0, -31))
	deletable := createRetentionFile(t, root, 2, "deletable.json", now.AddDate(0, 0, -31))
	protected.NodeID, deletable.NodeID = manager.exportOwner, manager.exportOwner
	repo.items = []FileIndex{protected, deletable}
	repo.protected = map[int64]bool{protected.ID: true}
	_, err := manager.snapshotStore.Publish(RuntimeConfig{RetentionDays: 30})
	require.NoError(t, err)

	result, err := manager.CleanupExpired(context.Background(), now, 100)

	require.NoError(t, err)
	require.Equal(t, 1, result.DeletedIndexes)
	require.FileExists(t, filepath.Join(root, protected.FilePath))
	require.NoFileExists(t, filepath.Join(root, deletable.FilePath))
}

func TestCleanupExpiredContinuesPastProtectedFirstBatch(t *testing.T) {
	now := time.Date(2026, time.August, 15, 12, 0, 0, 0, time.UTC)
	root := t.TempDir()
	repo := &guardedRetentionRepository{retentionRepository: &retentionRepository{}, protected: map[int64]bool{1: true, 2: true}}
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root}}, nil, repo)
	for id := int64(1); id <= 3; id++ {
		item := createRetentionFile(t, root, id, filepath.Join("old", string(rune('a'+id-1))+".json"), now.AddDate(0, 0, -31))
		item.NodeID = manager.exportOwner
		repo.items = append(repo.items, item)
	}
	_, err := manager.snapshotStore.Publish(RuntimeConfig{RetentionDays: 30})
	require.NoError(t, err)

	result, err := manager.CleanupExpired(context.Background(), now, 2)

	require.NoError(t, err)
	require.Equal(t, 1, result.DeletedIndexes)
	require.FileExists(t, filepath.Join(root, "old", "a.json"))
	require.FileExists(t, filepath.Join(root, "old", "b.json"))
	require.NoFileExists(t, filepath.Join(root, "old", "c.json"))
}

func TestCleanupExpiredRetentionDisabledDoesNotQueryRepository(t *testing.T) {
	repo := &retentionRepository{}
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: t.TempDir()}}, nil, repo)
	_, err := manager.snapshotStore.Publish(RuntimeConfig{RetentionDays: 0})
	require.NoError(t, err)

	result, err := manager.CleanupExpired(context.Background(), time.Now(), 100)

	require.NoError(t, err)
	require.Zero(t, result.DeletedIndexes)
	require.Empty(t, repo.filters)
}

func TestCleanupExpiredProcessesMultipleBatches(t *testing.T) {
	now := time.Date(2026, time.August, 15, 12, 0, 0, 0, time.UTC)
	root := t.TempDir()
	repo := &retentionRepository{}
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root}}, nil, repo)
	for id := int64(1); id <= 3; id++ {
		item := createRetentionFile(t, root, id, filepath.Join("old", time.Unix(id, 0).UTC().Format("150405")+".json"), now.AddDate(0, 0, -40))
		item.NodeID = manager.exportOwner
		repo.items = append(repo.items, item)
	}
	_, err := manager.snapshotStore.Publish(RuntimeConfig{RetentionDays: 30})
	require.NoError(t, err)

	result, err := manager.CleanupExpired(context.Background(), now, 2)

	require.NoError(t, err)
	require.Equal(t, 3, result.DeletedIndexes)
	require.Equal(t, 3, result.DeletedFiles)
	require.Equal(t, []int64{1, 2, 3}, repo.deletedIDs)
	require.Len(t, repo.filters, 2)
}

func TestAuditManagerStartRunsRetentionCleanup(t *testing.T) {
	now := time.Now().UTC()
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, ".node-id"), []byte("retention-node\n"), 0o640))
	repo := &retentionRepository{}
	old := createRetentionFile(t, root, 1, "expired.json", now.AddDate(0, 0, -31))
	old.NodeID = "retention-node"
	repo.items = []FileIndex{old}
	store := &memoryRuntimeStore{cfg: RuntimeConfig{RetentionDays: 30}}
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4, ScanIntervalSeconds: 60,
	}}, store, repo)
	events := make(chan RetentionCleanupEvent, 1)
	manager.SetRetentionCleanupObserver(func(_ context.Context, event RetentionCleanupEvent) error {
		events <- event
		return nil
	})

	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })

	require.Eventually(t, func() bool {
		return !slices.Contains(repo.currentIDs(), old.ID)
	}, time.Second, 10*time.Millisecond)
	require.NoFileExists(t, filepath.Join(root, old.FilePath))
	select {
	case event := <-events:
		require.True(t, event.Success)
		require.Equal(t, "retention-node", event.NodeID)
		require.Equal(t, 30, event.RetentionDays)
		require.Equal(t, 1, event.DeletedIndexes)
		require.Equal(t, 1, event.DeletedFiles)
		require.Zero(t, event.WarningCount)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for retention cleanup event")
	}
}

func TestAuditManagerRuntimeLoadFailureSkipsRetentionCleanup(t *testing.T) {
	now := time.Now().UTC()
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, ".node-id"), []byte("retention-node\n"), 0o640))
	repo := &retentionRepository{}
	old := createRetentionFile(t, root, 1, "must-be-preserved.json", now.AddDate(0, 0, -365))
	old.NodeID = "retention-node"
	repo.items = []FileIndex{old}
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4, ScanIntervalSeconds: 60,
	}}, &memoryRuntimeStore{loadErr: context.DeadlineExceeded}, repo)

	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })

	require.ErrorIs(t, manager.AuditReady(), ErrAuditUnavailable)
	require.FileExists(t, filepath.Join(root, old.FilePath))
	require.Empty(t, repo.filters)
	require.Equal(t, []int64{1}, repo.currentIDs())
}

func createRetentionFile(t *testing.T, root string, id int64, relative string, createdAt time.Time) FileIndex {
	t.Helper()
	path := filepath.Join(root, relative)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte(`{"schema_version":2}`), 0o640))
	return FileIndex{ID: id, FilePath: filepath.ToSlash(relative), CreatedAt: createdAt}
}

type retentionRepository struct {
	mu         sync.Mutex
	items      []FileIndex
	filters    []FileFilter
	deletedIDs []int64
}

type guardedRetentionRepository struct {
	*retentionRepository
	protected map[int64]bool
}

func (r *guardedRetentionRepository) ActiveUploadFileIDs(_ context.Context, ids []int64) (map[int64]bool, error) {
	result := make(map[int64]bool)
	for _, id := range ids {
		if r.protected[id] {
			result[id] = true
		}
	}
	return result, nil
}

func (r *retentionRepository) Upsert(context.Context, FileIndex) (int64, error) { return 0, nil }

func (r *retentionRepository) List(_ context.Context, filter FileFilter) (FilePage, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.filters = append(r.filters, filter)
	items := make([]FileIndex, 0, len(r.items))
	for _, item := range r.items {
		if filter.NodeID != "" && item.NodeID != filter.NodeID {
			continue
		}
		if filter.CreatedTo != nil && item.CreatedAt.After(*filter.CreatedTo) {
			continue
		}
		items = append(items, item)
	}
	total := len(items)
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}
	if offset >= len(items) {
		items = nil
	} else {
		items = items[offset:]
		if filter.Limit > 0 && len(items) > filter.Limit {
			items = items[:filter.Limit]
		}
	}
	return FilePage{Items: items, Total: int64(total)}, nil
}

func (r *retentionRepository) DeleteByIDs(_ context.Context, ids []int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deletedIDs = append(r.deletedIDs, ids...)
	remaining := r.items[:0]
	for _, item := range r.items {
		if !slices.Contains(ids, item.ID) {
			remaining = append(remaining, item)
		}
	}
	r.items = remaining
	return nil
}

func (r *retentionRepository) currentIDs() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	ids := make([]int64, 0, len(r.items))
	for _, item := range r.items {
		ids = append(ids, item.ID)
	}
	return ids
}
