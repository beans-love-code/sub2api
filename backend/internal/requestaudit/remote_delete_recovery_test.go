package requestaudit

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestAuditManagerRetriesRemoteRestoreAfterRestartWhenRequestIsLost(t *testing.T) {
	localRoot := t.TempDir()
	remoteRoot := t.TempDir()
	token := "receiver-token-with-enough-entropy-for-tests"
	original := filepath.Join(remoteRoot, "audit.body")
	require.NoError(t, os.WriteFile(original, []byte("audit body"), 0o640))
	receiver := NewAuditReceiver(AuditReceiverOptions{RootDir: remoteRoot, NodeID: "archive", Token: token})
	var restoreCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if strings.HasSuffix(request.URL.Path, "/files/delete/restore") && restoreCalls.Add(1) == 1 {
			http.Error(w, "restore request was lost", http.StatusServiceUnavailable)
			return
		}
		receiver.ServeHTTP(w, request)
	}))
	defer server.Close()

	repository := &remoteDeleteRetryRepository{}
	newManager := func() *Manager {
		return NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
			Enabled: true, RootDir: localRoot, NodeID: "load-node", OverflowReceiverURL: server.URL,
			OverflowReceiverToken: token, OverflowReceiverNodeID: "archive", WorkerCount: 1,
			QueueSize: 4, MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 60,
		}}, nil, repository)
	}

	first := newManager()
	require.NoError(t, first.Start(context.Background()))
	_, err := first.DeleteFiles(context.Background(), []FileIndex{{
		ID: 19, StorageNodeID: "archive", StorageVolumeID: "default", FilePath: "audit.body",
	}})
	require.ErrorContains(t, err, "database unavailable")
	require.NoError(t, first.Stop(context.Background()))
	require.NoFileExists(t, original)
	require.EqualValues(t, 1, restoreCalls.Load())

	second := newManager()
	require.NoError(t, second.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, second.Stop(context.Background())) })

	deadline := time.After(4 * time.Second)
	for {
		body, readErr := os.ReadFile(original)
		if readErr == nil && string(body) == "audit body" {
			break
		}
		select {
		case <-deadline:
			t.Fatal("sender did not replay the restore intent after restart")
		case <-time.After(20 * time.Millisecond):
		}
	}
	require.GreaterOrEqual(t, restoreCalls.Load(), int32(2))
	trashEntries, err := os.ReadDir(filepath.Join(remoteRoot, ".trash"))
	require.NoError(t, err)
	require.Empty(t, trashEntries)
}

func TestExecuteRemoteDeleteJournalDoesNotReplayJournalRemovedAfterScan(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		RootDir: t.TempDir(), OverflowReceiverURL: server.URL, OverflowReceiverToken: "token",
		OverflowReceiverNodeID: "archive",
	}}, nil, nil)
	manager.overflowStorage, _ = NewRemoteAuditStorage(server.URL, "token", nil)
	path := filepath.Join(t.TempDir(), "removed.json")
	journal := remoteDeleteJournal{
		OperationID: "b74e88e0-1d2d-4ac4-a8d7-1920a95a0e6b", StorageNodeID: "archive",
		Intent: remoteDeleteIntentStage, VolumeIDs: []string{"default"},
		Items: []remoteDeleteItem{{ID: 1, FilePath: "audit.json"}},
	}

	_, err := manager.executeRemoteDeleteJournal(context.Background(), path, &journal)

	require.NoError(t, err)
	require.Zero(t, requests.Load())
}

func TestSaveRemoteDeleteJournalRejectsReceiverBatchLimitOverflow(t *testing.T) {
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: t.TempDir()}}, nil, nil)
	items := make([]remoteDeleteItem, 5001)
	for index := range items {
		items[index] = remoteDeleteItem{ID: int64(index + 1), FilePath: filepath.ToSlash(filepath.Join("audit", "file"+strconv.Itoa(index)+".json"))}
	}

	_, err := manager.saveRemoteDeleteJournal(remoteDeleteJournal{
		OperationID: "b74e88e0-1d2d-4ac4-a8d7-1920a95a0e6b", StorageNodeID: "archive",
		Intent: remoteDeleteIntentStage, VolumeIDs: []string{"default"}, Items: items,
	})

	require.ErrorContains(t, err, "invalid remote request audit delete journal")
}

func TestSaveRemoteDeleteJournalRejectsUnreferencedVolumes(t *testing.T) {
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: t.TempDir()}}, nil, nil)

	_, err := manager.saveRemoteDeleteJournal(remoteDeleteJournal{
		OperationID: "b74e88e0-1d2d-4ac4-a8d7-1920a95a0e6b", StorageNodeID: "archive",
		Intent: remoteDeleteIntentStage, VolumeIDs: []string{"default", "unused"},
		Items: []remoteDeleteItem{{ID: 1, FilePath: "audit.json"}},
	})

	require.ErrorContains(t, err, "unreferenced volume")
}

func TestRemoteDeleteJournalUsesAnAvailableConfiguredVolume(t *testing.T) {
	base := t.TempDir()
	missingMount := filepath.Join(base, "disk-a")
	availableMount := filepath.Join(base, "disk-b")
	unmountedRoot := filepath.Join(missingMount, "audit")
	availableRoot := filepath.Join(availableMount, "audit")
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		RootDir: unmountedRoot,
		Volumes: []config.RequestAuditVolumeConfig{
			{ID: "a", RootDir: unmountedRoot, MountPoint: missingMount},
			{ID: "b", RootDir: availableRoot, MountPoint: availableMount},
		},
	}}, nil, nil)
	manager.mountPointPresent = func(path string) (bool, error) { return filepath.Clean(path) == filepath.Clean(availableMount), nil }

	dir, err := manager.remoteDeleteJournalDir()

	require.NoError(t, err)
	require.Equal(t, filepath.Join(availableRoot, ".spool", "remote-delete"), dir)
	require.DirExists(t, dir)
	require.NoDirExists(t, unmountedRoot)

	dirs, err := manager.remoteDeleteJournalDirs()
	require.NoError(t, err)
	require.NotContains(t, dirs, filepath.Join(unmountedRoot, ".spool", "remote-delete"))
}

func TestRemoteDeleteJournalRecoveryIncludesLegacyRootInsideMountedVolume(t *testing.T) {
	base := t.TempDir()
	mountPoint := filepath.Join(base, "disk")
	volumeRoot := filepath.Join(mountPoint, "audit")
	legacyRoot := filepath.Join(volumeRoot, "legacy")
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		RootDir: legacyRoot,
		Volumes: []config.RequestAuditVolumeConfig{{ID: "a", RootDir: volumeRoot, MountPoint: mountPoint}},
	}}, nil, nil)
	manager.mountPointPresent = func(path string) (bool, error) { return filepath.Clean(path) == filepath.Clean(mountPoint), nil }

	dirs, err := manager.remoteDeleteJournalDirs()

	require.NoError(t, err)
	require.ElementsMatch(t, []string{
		filepath.Join(volumeRoot, ".spool", "remote-delete"),
		filepath.Join(legacyRoot, ".spool", "remote-delete"),
	}, dirs)
}

type remoteDeleteRetryRepository struct{}

func (*remoteDeleteRetryRepository) Upsert(context.Context, FileIndex) (int64, error) {
	return 1, nil
}

func (*remoteDeleteRetryRepository) DeleteByIDs(context.Context, []int64) error {
	return errors.New("database unavailable")
}
