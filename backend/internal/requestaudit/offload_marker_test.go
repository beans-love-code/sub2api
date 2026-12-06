package requestaudit

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func writeTestOffloadMarker(t *testing.T, ready string, update func(*spoolOffloadMarker)) string {
	t.Helper()
	payload, err := os.ReadFile(ready)
	require.NoError(t, err)
	digest := sha256.Sum256(payload)
	claim := spoolOffloadMarker{
		Version: 1, ClaimID: strings.Repeat("a", sha256.Size*2),
		SpoolKey:    "spool-current:node/" + filepath.Base(ready),
		InputSHA256: hex.EncodeToString(digest[:]), InputSize: int64(len(payload)),
	}
	if update != nil {
		update(&claim)
	}
	marker := spoolBase(ready) + offloadMarkerSuffix
	data, err := json.Marshal(claim)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(marker, data, 0o600))
	return marker
}

func TestRemoteOffloadOwnsSealedSpoolAfterMarkerPublication(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "remote-offloaded-ready")
	repo := &memoryFileRepository{}
	manager := &Manager{
		finalizer: NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo}),
		ctx:       context.Background(), metrics: &Metrics{},
	}
	marker := writeTestOffloadMarker(t, ready, nil)
	base := spoolBase(ready)

	// A crash can leave both the marker and original .ready in place. The next
	// local worker must yield, leaving the remote producer able to resume.
	manager.inflight = map[string]struct{}{base: {}}
	manager.processQueueItem(auditQueueItem{path: ready, base: base})
	require.Empty(t, manager.inflight)
	require.Zero(t, manager.metrics.failed.Load())
	require.Zero(t, manager.metrics.finalized.Load())
	require.Empty(t, repo.upserts)
	require.FileExists(t, ready)
	require.FileExists(t, marker)
	require.NoFileExists(t, base+".processing")

	// A worker may already hold a queued path when the remote producer moves it.
	outbox := filepath.Join(root, "claimed.ready")
	require.NoError(t, os.Rename(ready, outbox))
	manager.inflight[base] = struct{}{}
	manager.processQueueItem(auditQueueItem{path: ready, base: base})
	require.Empty(t, manager.inflight)
	require.Zero(t, manager.metrics.failed.Load())
	require.Zero(t, manager.metrics.finalized.Load())
	require.Empty(t, repo.upserts)
	require.FileExists(t, outbox)
	require.FileExists(t, marker)
}

func TestRemoteOffloadInvalidMarkerLeavesSpoolUntouched(t *testing.T) {
	cases := []struct {
		name   string
		edit   func(*spoolOffloadMarker)
		expect string
	}{
		{"version", func(c *spoolOffloadMarker) { c.Version = 2 }, "invalid request audit offload marker"},
		{"wrong spool", func(c *spoolOffloadMarker) { c.SpoolKey = "spool-current:node/unrelated.ready" }, "invalid request audit offload marker"},
		{"wrong size", func(c *spoolOffloadMarker) { c.InputSize++ }, "spool size differs from offload marker"},
		{"wrong hash", func(c *spoolOffloadMarker) { c.InputSHA256 = strings.Repeat("0", sha256.Size*2) }, "spool hash differs from offload marker"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			ready := createFinalizerTestSpool(t, root, "remote-offloaded-invalid")
			marker := writeTestOffloadMarker(t, ready, test.edit)
			repo := &memoryFileRepository{}
			finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo})
			require.ErrorContains(t, finalizer.Process(context.Background(), ready, false), test.expect)
			require.Empty(t, repo.upserts)
			require.FileExists(t, ready)
			require.FileExists(t, marker)
			require.NoFileExists(t, spoolBase(ready)+".processing")
		})
	}
}

func TestRemoteOffloadLocalFinalizerRespectsProducerInodeLock(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "remote-offloaded-lock")
	file, err := openRecoveryFile(ready, os.O_RDWR, 0)
	require.NoError(t, err)
	lock, busy, err := tryLockSpoolFile(file)
	require.NoError(t, err)
	require.False(t, busy)
	defer func() { require.NoError(t, closeSpoolFile(file, lock)) }()

	repo := &memoryFileRepository{}
	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo})
	require.ErrorIs(t, finalizer.Process(context.Background(), ready, false), errSpoolLockBusy)
	writeTestOffloadMarker(t, ready, nil)
	require.NoError(t, lock.Unlock())

	require.ErrorIs(t, finalizer.Process(context.Background(), ready, false), errSpoolOffloaded)
	require.Empty(t, repo.upserts)
	require.FileExists(t, ready)
	require.NoFileExists(t, spoolBase(ready)+".processing")
}
