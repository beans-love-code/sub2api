package requestaudit

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRecoverySkipsActiveOpenAndQueuesStaleClosedOpen(t *testing.T) {
	root := t.TempDir()
	active, err := newSpoolWriter(root, "active")
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = active.Discard() })
	require.NoError(t, appendRecoveryTestMetadata(active, "active"))
	require.NoError(t, active.Checkpoint())
	closed, err := newSpoolWriter(root, "closed")
	require.NoError(t, err)
	require.NoError(t, appendRecoveryTestMetadata(closed, "closed"))
	closedPath := closed.OpenPath()
	require.NoError(t, closed.Close())
	old := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(active.OpenPath(), old, old))
	require.NoError(t, os.Chtimes(closedPath, old, old))

	recovery := NewRecovery(RecoveryOptions{RootDir: root, StaleOpenAfter: time.Minute, Now: time.Now})
	jobs, err := recovery.Scan(context.Background())
	require.NoError(t, err)
	require.NotContains(t, jobs, active.OpenPath())
	ready := strings.TrimSuffix(closedPath, ".open") + ".ready"
	require.Contains(t, jobs, ready)
	var completion RuntimeV2
	require.NoError(t, readSpoolFrames(ready, func(frame spoolFrame) error {
		if frame.Type == spoolFrameCompletion {
			return json.Unmarshal(frame.Payload, &completion)
		}
		return nil
	}))
	require.True(t, completion.Interrupted)
	require.Equal(t, "stale_open_recovery", completion.InterruptionReason)
}

func TestRecoveryScanEachAssociatesInterleavedTempWithReadyBase(t *testing.T) {
	root := t.TempDir()
	directory := filepath.Join(root, ".spool", "00")
	require.NoError(t, os.MkdirAll(directory, 0o750))
	blockedBase := filepath.Join(directory, "prefix")
	blockedReady := blockedBase + ".ready"
	interleavedReady := filepath.Join(directory, "prefix-bar.ready")
	require.NoError(t, os.WriteFile(blockedReady, []byte("blocked"), 0o640))
	require.NoError(t, os.WriteFile(interleavedReady, []byte("eligible"), 0o640))
	temporaryPath := createFreshRecoveryDiscardMarkerTemp(t, blockedBase, "0123456789abcdef")
	var jobs []string

	err := NewRecovery(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Hour,
	}).ScanEach(context.Background(), func(path string) error {
		jobs = append(jobs, path)
		return nil
	})

	require.NoError(t, err)
	require.Equal(t, []string{interleavedReady}, jobs)
	require.FileExists(t, blockedReady)
	require.FileExists(t, temporaryPath)
}

func TestRecoveryScanEachRequiresAllTemporaryMarkersSettled(t *testing.T) {
	root := t.TempDir()
	directory := filepath.Join(root, ".spool", "00")
	require.NoError(t, os.MkdirAll(directory, 0o750))
	blockedBase := filepath.Join(directory, "multiple-temps")
	blockedReady := blockedBase + ".ready"
	unrelatedReady := filepath.Join(directory, "unrelated.ready")
	require.NoError(t, os.WriteFile(blockedReady, []byte("blocked"), 0o640))
	require.NoError(t, os.WriteFile(unrelatedReady, []byte("eligible"), 0o640))
	settledTemp := createRecoveryDiscardMarkerTemp(t, blockedBase, "0000000000000000")
	pendingTemp := createFreshRecoveryDiscardMarkerTemp(t, blockedBase, "ffffffffffffffff")
	var jobs []string

	err := NewRecovery(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}).ScanEach(context.Background(), func(path string) error {
		jobs = append(jobs, path)
		return nil
	})

	require.NoError(t, err)
	require.Equal(t, []string{unrelatedReady}, jobs)
	require.FileExists(t, blockedReady)
	require.NoFileExists(t, settledTemp)
	require.FileExists(t, pendingTemp)
	require.FileExists(t, blockedBase+".discard")
}

func TestRecoveryScanEachPreservesStateConflictPriority(t *testing.T) {
	root := t.TempDir()
	directory := filepath.Join(root, ".spool", "00")
	require.NoError(t, os.MkdirAll(directory, 0o750))
	base := filepath.Join(directory, "streaming-conflict")
	ready := base + ".ready"
	failed := base + ".failed"
	require.NoError(t, os.WriteFile(ready, []byte("ready-primary"), 0o640))
	require.NoError(t, os.WriteFile(failed, []byte("failed-conflict"), 0o640))
	var jobs []string

	err := NewRecovery(RecoveryOptions{RootDir: root}).ScanEach(context.Background(), func(path string) error {
		jobs = append(jobs, path)
		return nil
	})

	require.NoError(t, err)
	require.Equal(t, []string{ready}, jobs)
	require.NoFileExists(t, failed)
	conflicts, err := filepath.Glob(base + "-failed-*.quarantine")
	require.NoError(t, err)
	require.Len(t, conflicts, 1)
}

func TestRecoveryScanEachSyncsPersistedDirectoryOnce(t *testing.T) {
	root := t.TempDir()
	directory := filepath.Join(root, ".spool", "00")
	require.NoError(t, os.MkdirAll(directory, 0o750))
	first := filepath.Join(directory, "first.ready")
	second := filepath.Join(directory, "second.ready")
	require.NoError(t, os.WriteFile(first, []byte("first"), 0o640))
	require.NoError(t, os.WriteFile(second, []byte("second"), 0o640))
	ops := defaultRecoveryOps()
	baseSync := ops.syncDirectory
	var syncCalls atomic.Int32
	ops.syncDirectory = func(path string) error {
		if path == directory {
			syncCalls.Add(1)
		}
		return baseSync(path)
	}
	var jobs []string

	err := newRecoveryWithOps(RecoveryOptions{RootDir: root}, ops).ScanEach(context.Background(), func(path string) error {
		jobs = append(jobs, path)
		return nil
	})

	require.NoError(t, err)
	require.ElementsMatch(t, []string{first, second}, jobs)
	require.Equal(t, int32(1), syncCalls.Load())
}

func TestRecoveryScanEachStopsAfterVisitorError(t *testing.T) {
	root := t.TempDir()
	directory := filepath.Join(root, ".spool", "00")
	require.NoError(t, os.MkdirAll(directory, 0o750))
	first := filepath.Join(directory, "a-first.ready")
	laterProcessing := filepath.Join(directory, "z-later.processing")
	laterReady := spoolBase(laterProcessing) + ".ready"
	require.NoError(t, os.WriteFile(first, []byte("first"), 0o640))
	require.NoError(t, os.WriteFile(laterProcessing, []byte("later"), 0o640))
	visitorErr := errors.New("stop recovery visitor")
	var visited []string

	err := NewRecovery(RecoveryOptions{RootDir: root}).ScanEach(context.Background(), func(path string) error {
		visited = append(visited, path)
		return visitorErr
	})

	require.ErrorIs(t, err, visitorErr)
	require.Equal(t, []string{first}, visited)
	require.FileExists(t, laterProcessing)
	require.NoFileExists(t, laterReady)
}

func TestRecoveryScanEachIgnoresOpenFileThatDisappearsBeforeStat(t *testing.T) {
	root := t.TempDir()
	openPath := createRecoveryTestStaleOpen(t, root, "vanishing-open")
	ops := defaultRecoveryOps()
	ops.entryInfo = func(entry fs.DirEntry) (fs.FileInfo, error) {
		if entry.Name() == filepath.Base(openPath) {
			return nil, fs.ErrNotExist
		}
		return entry.Info()
	}
	var visited []string

	err := newRecoveryWithOps(RecoveryOptions{RootDir: root, StaleOpenAfter: time.Minute}, ops).ScanEach(context.Background(), func(path string) error {
		visited = append(visited, path)
		return nil
	})

	require.NoError(t, err)
	require.Empty(t, visited)
}

func TestRecoveryScanEachStopsAfterContextCancellation(t *testing.T) {
	root := t.TempDir()
	directory := filepath.Join(root, ".spool", "00")
	require.NoError(t, os.MkdirAll(directory, 0o750))
	first := filepath.Join(directory, "a-first.ready")
	laterProcessing := filepath.Join(directory, "z-later.processing")
	laterReady := spoolBase(laterProcessing) + ".ready"
	require.NoError(t, os.WriteFile(first, []byte("first"), 0o640))
	require.NoError(t, os.WriteFile(laterProcessing, []byte("later"), 0o640))
	ctx, cancel := context.WithCancel(context.Background())
	var visited []string

	err := NewRecovery(RecoveryOptions{RootDir: root}).ScanEach(ctx, func(path string) error {
		visited = append(visited, path)
		cancel()
		return nil
	})

	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, []string{first}, visited)
	require.FileExists(t, laterProcessing)
	require.NoFileExists(t, laterReady)
}

func TestRecoverySkipsStaleOpenLockedOutsideProcessMap(t *testing.T) {
	root := t.TempDir()
	openPath := createRecoveryTestStaleOpen(t, root, "externally-locked")
	probe, err := openSpoolFile(openPath, os.O_RDWR, 0)
	require.NoError(t, err)
	lock, busy, err := tryLockSpoolFile(probe)
	require.NoError(t, err)
	require.False(t, busy)
	require.NotNil(t, lock)

	recovery := NewRecovery(RecoveryOptions{RootDir: root, StaleOpenAfter: time.Minute})
	jobs, err := recovery.Scan(context.Background())
	require.NoError(t, err)
	require.Empty(t, jobs)
	require.FileExists(t, openPath)

	require.NoError(t, lock.Unlock())
	require.NoError(t, probe.Close())
	jobs, err = recovery.Scan(context.Background())
	require.NoError(t, err)
	ready := strings.TrimSuffix(openPath, ".open") + ".ready"
	require.Equal(t, []string{ready}, jobs)
	require.FileExists(t, ready)
}

func TestRecoveryRechecksStalenessAfterLock(t *testing.T) {
	root := t.TempDir()
	openPath := createRecoveryTestStaleOpen(t, root, "fresh-after-lock")
	now := time.Now()
	ops := defaultRecoveryOps()
	var statCalls atomic.Int32
	ops.stat = func(path string) (fs.FileInfo, error) {
		if path != openPath {
			return os.Stat(path)
		}
		statCalls.Add(1)
		fresh := now.Add(-time.Second)
		require.NoError(t, os.Chtimes(path, fresh, fresh))
		return os.Stat(path)
	}

	recovery := newRecoveryWithOps(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
		Now:            func() time.Time { return now },
	}, ops)
	jobs, err := recovery.Scan(context.Background())
	require.NoError(t, err)
	require.Empty(t, jobs)
	require.Equal(t, int32(1), statCalls.Load())
	require.FileExists(t, openPath)

	probe, err := openSpoolFile(openPath, os.O_RDWR, 0)
	require.NoError(t, err)
	defer probe.Close()
	lock, busy, err := tryLockSpoolFile(probe)
	require.NoError(t, err)
	require.False(t, busy)
	require.NotNil(t, lock)
	require.NoError(t, lock.Unlock())
}

func TestRecoveryUsesOSLockAsAuthorityWhenActiveMapIsStale(t *testing.T) {
	root := t.TempDir()
	openPath := createRecoveryTestStaleOpen(t, root, "stale-active-map")
	activeSpoolWriters.Store(openPath, struct{}{})
	t.Cleanup(func() { activeSpoolWriters.Delete(openPath) })

	jobs, err := NewRecovery(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}).Scan(context.Background())

	require.NoError(t, err)
	ready := spoolBase(openPath) + ".ready"
	require.Equal(t, []string{ready}, jobs)
	require.FileExists(t, ready)
}

func TestRecoveryKeepsOpenLockedThroughRenameAndDirectorySync(t *testing.T) {
	root := t.TempDir()
	openPath := createRecoveryTestStaleOpen(t, root, "lock-through-publish")
	probe, err := openSpoolFile(openPath, os.O_RDWR, 0)
	require.NoError(t, err)
	defer probe.Close()

	assertBusy := func() {
		lock, busy, lockErr := tryLockSpoolFile(probe)
		require.NoError(t, lockErr)
		if lock != nil {
			require.NoError(t, lock.Unlock())
		}
		require.True(t, busy)
		require.Nil(t, lock)
	}
	ops := defaultRecoveryOps()
	baseRename := ops.renameNoReplace
	ops.renameNoReplace = func(oldPath, newPath string) error {
		assertBusy()
		return baseRename(oldPath, newPath)
	}
	baseSyncDirectory := ops.syncDirectory
	ops.syncDirectory = func(path string) error {
		assertBusy()
		return baseSyncDirectory(path)
	}

	jobs, err := newRecoveryWithOps(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}, ops).Scan(context.Background())
	require.NoError(t, err)
	require.Len(t, jobs, 1)

	lock, busy, err := tryLockSpoolFile(probe)
	require.NoError(t, err)
	require.False(t, busy)
	require.NotNil(t, lock)
	require.NoError(t, lock.Unlock())
}

func TestRecoveryDiscardMarkerCleansEverySourceState(t *testing.T) {
	root := t.TempDir()
	base := createRecoveryDiscardGroup(t, root, "all-states", ".open", ".ready", ".failed", ".processing")

	jobs, err := NewRecovery(RecoveryOptions{RootDir: root}).Scan(context.Background())

	require.NoError(t, err)
	require.Empty(t, jobs)
	for _, extension := range []string{".open", ".ready", ".failed", ".processing", ".discard"} {
		require.NoFileExists(t, base+extension)
	}
}

func TestRecoveryDiscardMarkerWaitsForLock(t *testing.T) {
	root := t.TempDir()
	base := createRecoveryDiscardGroup(t, root, "locked", ".open")
	probe, err := openSpoolFile(base+".open", os.O_RDWR, 0)
	require.NoError(t, err)
	lock, busy, err := tryLockSpoolFile(probe)
	require.NoError(t, err)
	require.False(t, busy)
	require.NotNil(t, lock)

	recovery := NewRecovery(RecoveryOptions{RootDir: root})
	jobs, err := recovery.Scan(context.Background())
	require.NoError(t, err)
	require.Empty(t, jobs)
	require.FileExists(t, base+".open")
	require.FileExists(t, base+".discard")

	require.NoError(t, lock.Unlock())
	require.NoError(t, probe.Close())
	jobs, err = recovery.Scan(context.Background())
	require.NoError(t, err)
	require.Empty(t, jobs)
	require.NoFileExists(t, base+".open")
	require.NoFileExists(t, base+".discard")
}

func TestRecoveryDiscardMarkerRetriesFailures(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*recoveryOps, string, error)
	}{
		{
			name: "source retire",
			configure: func(ops *recoveryOps, base string, injected error) {
				baseRename := ops.renameNoReplace
				var calls atomic.Int32
				ops.renameNoReplace = func(oldPath, newPath string) error {
					if oldPath == base+".ready" && filepath.Ext(newPath) == ".deleting" && calls.Add(1) == 1 {
						return injected
					}
					return baseRename(oldPath, newPath)
				}
			},
		},
		{
			name: "source directory sync",
			configure: func(ops *recoveryOps, _ string, injected error) {
				baseSync := ops.syncDirectory
				var calls atomic.Int32
				ops.syncDirectory = func(path string) error {
					if calls.Add(1) == 1 {
						return injected
					}
					return baseSync(path)
				}
			},
		},
		{
			name: "marker remove",
			configure: func(ops *recoveryOps, base string, injected error) {
				baseRemove := ops.remove
				var calls atomic.Int32
				ops.remove = func(path string) error {
					if path == base+".discard" && calls.Add(1) == 1 {
						return injected
					}
					return baseRemove(path)
				}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			base := createRecoveryDiscardGroup(t, root, test.name, ".ready")
			injected := errors.New(test.name + " unavailable")
			ops := defaultRecoveryOps()
			test.configure(&ops, base, injected)
			recovery := newRecoveryWithOps(RecoveryOptions{RootDir: root}, ops)

			jobs, err := recovery.Scan(context.Background())
			require.ErrorIs(t, err, injected)
			require.Empty(t, jobs)
			require.FileExists(t, base+".discard")

			jobs, err = recovery.Scan(context.Background())
			require.NoError(t, err)
			require.Empty(t, jobs)
			require.NoFileExists(t, base+".ready")
			require.NoFileExists(t, base+".discard")
		})
	}
}

func TestRecoveryRetriesDeletingAfterMarkerRemovalWithoutReindex(t *testing.T) {
	root := t.TempDir()
	base := createRecoveryDiscardGroup(t, root, "deleting-restart-window", ".ready")
	deleteErr := errors.New("deleting remove unavailable")
	ops := defaultRecoveryOps()
	baseRemove := ops.remove
	var deletingRemoveCalls atomic.Int32
	ops.remove = func(path string) error {
		if filepath.Ext(path) == ".deleting" && deletingRemoveCalls.Add(1) == 1 {
			return deleteErr
		}
		return baseRemove(path)
	}
	recovery := newRecoveryWithOps(RecoveryOptions{RootDir: root}, ops)

	jobs, err := recovery.Scan(context.Background())

	require.NoError(t, err)
	require.Empty(t, jobs)
	require.NoFileExists(t, base+".ready")
	require.NoFileExists(t, base+".discard")
	deleting, globErr := filepath.Glob(base + "-ready-*.deleting")
	require.NoError(t, globErr)
	require.Len(t, deleting, 1)

	jobs, err = recovery.Scan(context.Background())
	require.NoError(t, err)
	require.Empty(t, jobs)
	require.NoFileExists(t, deleting[0])
}

func TestRecoveryRejectsUnsafeDiscardMarkerWithoutRetiringSource(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "unsafe-discard-marker")
	marker := spoolBase(ready) + ".discard"
	require.NoError(t, os.Mkdir(marker, 0o750))

	jobs, err := NewRecovery(RecoveryOptions{RootDir: root}).Scan(context.Background())

	require.ErrorIs(t, err, ErrUnsafeFilePath)
	require.Empty(t, jobs)
	require.FileExists(t, ready)
	require.DirExists(t, marker)
	deleting, globErr := filepath.Glob(spoolBase(ready) + "-ready-*.deleting")
	require.NoError(t, globErr)
	require.Empty(t, deleting)
}

func TestRecoveryPromotesDurableDiscardMarkerTempBeforeIndexing(t *testing.T) {
	tests := []struct {
		name   string
		create func(*testing.T, string) string
	}{
		{
			name: "ready",
			create: func(t *testing.T, root string) string {
				return createFinalizerTestSpool(t, root, "durable-temp-ready")
			},
		},
		{
			name: "open",
			create: func(t *testing.T, root string) string {
				return createRecoveryTestStaleOpen(t, root, "durable-temp-open")
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			source := test.create(t, root)
			base := spoolBase(source)
			temporaryPath := createRecoveryDiscardMarkerTemp(t, base, "0123456789abcdef")
			var promoteCalls atomic.Int32
			ops := defaultRecoveryOps()
			baseRename := ops.renameNoReplace
			ops.renameNoReplace = func(oldPath, newPath string) error {
				if oldPath == temporaryPath && newPath == base+".discard" {
					promoteCalls.Add(1)
				}
				return baseRename(oldPath, newPath)
			}

			jobs, err := newRecoveryWithOps(RecoveryOptions{
				RootDir:        root,
				StaleOpenAfter: time.Minute,
			}, ops).Scan(context.Background())

			require.NoError(t, err)
			require.Empty(t, jobs)
			require.Equal(t, int32(1), promoteCalls.Load())
			require.NoFileExists(t, source)
			require.NoFileExists(t, temporaryPath)
			require.NoFileExists(t, base+".discard")
		})
	}
}

func TestRecoveryDeduplicatesDurableDiscardMarkerTempWhenMarkerExists(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "durable-temp-existing-marker")
	base := spoolBase(ready)
	marker := base + ".discard"
	markerContents := []byte("existing-durable-marker")
	require.NoError(t, os.WriteFile(marker, markerContents, 0o640))
	temporaryPath := createRecoveryDiscardMarkerTemp(t, base, "0123456789abcdef")
	var promoteCalls atomic.Int32
	ops := defaultRecoveryOps()
	baseRename := ops.renameNoReplace
	ops.renameNoReplace = func(oldPath, newPath string) error {
		if oldPath == temporaryPath && newPath == marker {
			promoteCalls.Add(1)
		}
		return baseRename(oldPath, newPath)
	}
	baseRemove := ops.remove
	ops.remove = func(path string) error {
		if path == marker {
			contents, err := os.ReadFile(marker)
			require.NoError(t, err)
			require.Equal(t, markerContents, contents)
		}
		return baseRemove(path)
	}

	jobs, err := newRecoveryWithOps(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}, ops).Scan(context.Background())

	require.NoError(t, err)
	require.Empty(t, jobs)
	require.Equal(t, int32(1), promoteCalls.Load())
	require.NoFileExists(t, ready)
	require.NoFileExists(t, temporaryPath)
	require.NoFileExists(t, marker)
}

func TestRecoveryFreshDiscardMarkerTempSuppressesOnlySameBaseJob(t *testing.T) {
	root := t.TempDir()
	blockedReady := createFinalizerTestSpool(t, root, "fresh-temp-blocked-ready")
	unrelatedReady := createFinalizerTestSpool(t, root, "fresh-temp-unrelated-ready")
	temporaryPath := createFreshRecoveryDiscardMarkerTemp(t, spoolBase(blockedReady), "0123456789abcdef")

	jobs, err := NewRecovery(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Hour,
	}).Scan(context.Background())

	require.NoError(t, err)
	require.Equal(t, []string{unrelatedReady}, jobs)
	require.FileExists(t, blockedReady)
	require.FileExists(t, temporaryPath)
}

func TestRecoveryMultipleDiscardMarkerTempsRequireAllSettled(t *testing.T) {
	tests := []struct {
		name          string
		prepareSecond func(*testing.T, string, *recoveryOps) (string, func())
	}{
		{
			name: "fresh",
			prepareSecond: func(t *testing.T, base string, _ *recoveryOps) (string, func()) {
				return createFreshRecoveryDiscardMarkerTemp(t, base, "ffffffffffffffff"), func() {}
			},
		},
		{
			name: "busy",
			prepareSecond: func(t *testing.T, base string, _ *recoveryOps) (string, func()) {
				path := createRecoveryDiscardMarkerTemp(t, base, "ffffffffffffffff")
				file, err := openSpoolFile(path, os.O_RDWR, 0)
				require.NoError(t, err)
				lock, busy, err := tryLockSpoolFile(file)
				require.NoError(t, err)
				require.False(t, busy)
				require.NotNil(t, lock)
				return path, func() {
					require.NoError(t, lock.Unlock())
					require.NoError(t, file.Close())
				}
			},
		},
		{
			name: "promotion failure",
			prepareSecond: func(t *testing.T, base string, ops *recoveryOps) (string, func()) {
				path := createRecoveryDiscardMarkerTemp(t, base, "ffffffffffffffff")
				baseRename := ops.renameNoReplace
				ops.renameNoReplace = func(oldPath, newPath string) error {
					if oldPath == path {
						return errors.New("second temporary marker promotion unavailable")
					}
					return baseRename(oldPath, newPath)
				}
				return path, func() {}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			ready := createFinalizerTestSpool(t, root, "multiple-discard-temps-"+test.name)
			base := spoolBase(ready)
			firstTemp := createRecoveryDiscardMarkerTemp(t, base, "0000000000000000")
			ops := defaultRecoveryOps()
			ops.warn = func(string, ...any) {}
			secondTemp, cleanup := test.prepareSecond(t, base, &ops)
			t.Cleanup(cleanup)

			jobs, err := newRecoveryWithOps(RecoveryOptions{
				RootDir:        root,
				StaleOpenAfter: time.Minute,
			}, ops).Scan(context.Background())

			require.NoError(t, err)
			require.Empty(t, jobs)
			require.FileExists(t, ready)
			require.NoFileExists(t, firstTemp)
			require.FileExists(t, secondTemp)
			require.FileExists(t, base+".discard")
		})
	}
}

func TestRecoveryDeletingCleanupFailureDoesNotBlockReadyJobs(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "ready-beside-deleting-failure")
	deletingDirectory := filepath.Join(root, ".spool", "00")
	require.NoError(t, os.MkdirAll(deletingDirectory, 0o750))
	deletingPath := filepath.Join(deletingDirectory, "orphan-ready-0123456789abcdef.deleting")
	require.NoError(t, os.WriteFile(deletingPath, []byte("retired"), 0o640))
	removeErr := errors.New("deleting cleanup unavailable")
	ops := defaultRecoveryOps()
	var warningMessage string
	var warningArgs []any
	ops.warn = func(message string, args ...any) {
		warningMessage = message
		warningArgs = append([]any(nil), args...)
	}
	baseRemove := ops.remove
	ops.remove = func(path string) error {
		if path == deletingPath {
			return removeErr
		}
		return baseRemove(path)
	}

	jobs, err := newRecoveryWithOps(RecoveryOptions{RootDir: root}, ops).Scan(context.Background())

	require.NoError(t, err)
	require.Equal(t, []string{ready}, jobs)
	require.FileExists(t, deletingPath)
	require.Equal(t, "request audit deleting cleanup failed", warningMessage)
	require.Len(t, warningArgs, 4)
	require.Equal(t, "path", warningArgs[0])
	require.Equal(t, deletingPath, warningArgs[1])
	require.Equal(t, "error", warningArgs[2])
	warningErr, ok := warningArgs[3].(error)
	require.True(t, ok)
	require.ErrorIs(t, warningErr, removeErr)
}

func TestRecoveryIgnoresNonMatchingDiscardMarkerTemps(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "discard-marker-temps")
	base := spoolBase(ready)
	unrelatedTemp := base + "-discard-not-a-random-suffix.tmp"
	require.NoError(t, os.WriteFile(unrelatedTemp, nil, 0o640))

	jobs, err := NewRecovery(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}).Scan(context.Background())

	require.NoError(t, err)
	require.Equal(t, []string{ready}, jobs)
	require.FileExists(t, unrelatedTemp)
}

func TestRecoveryTemporaryMarkerPromotionFailureDoesNotBlockOtherJobs(t *testing.T) {
	root := t.TempDir()
	blockedReady := createFinalizerTestSpool(t, root, "discard-marker-temp-promotion-failure")
	unrelatedReady := createFinalizerTestSpool(t, root, "discard-marker-temp-unrelated-ready")
	temporaryPath := createRecoveryDiscardMarkerTemp(t, spoolBase(blockedReady), "0123456789abcdef")
	promoteErr := errors.New("temporary marker promotion unavailable")
	ops := defaultRecoveryOps()
	baseRename := ops.renameNoReplace
	ops.renameNoReplace = func(oldPath, newPath string) error {
		if oldPath == temporaryPath {
			return promoteErr
		}
		return baseRename(oldPath, newPath)
	}

	jobs, err := newRecoveryWithOps(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}, ops).Scan(context.Background())

	require.NoError(t, err)
	require.Equal(t, []string{unrelatedReady}, jobs)
	require.FileExists(t, blockedReady)
	require.FileExists(t, temporaryPath)
}

func TestRecoveryRetriesPromotedMarkerSyncBeforeRetiringSource(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "promoted-marker-sync-retry")
	base := spoolBase(ready)
	temporaryPath := createRecoveryDiscardMarkerTemp(t, base, "0123456789abcdef")
	marker := base + ".discard"
	syncErr := errors.New("promoted marker directory sync unavailable")
	var events []string
	var markerPublished atomic.Bool
	var markerSyncCalls atomic.Int32
	ops := defaultRecoveryOps()
	ops.warn = func(string, ...any) {}
	baseRename := ops.renameNoReplace
	ops.renameNoReplace = func(oldPath, newPath string) error {
		if oldPath == temporaryPath && newPath == marker {
			events = append(events, "marker-rename")
			markerPublished.Store(true)
		}
		if filepath.Ext(newPath) == ".deleting" {
			events = append(events, "source-retire")
		}
		return baseRename(oldPath, newPath)
	}
	baseSync := ops.syncDirectory
	ops.syncDirectory = func(path string) error {
		if markerPublished.Load() && path == filepath.Dir(marker) {
			call := markerSyncCalls.Add(1)
			events = append(events, "marker-sync")
			if call == 1 {
				return syncErr
			}
		}
		return baseSync(path)
	}
	recovery := newRecoveryWithOps(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}, ops)

	jobs, err := recovery.Scan(context.Background())
	require.NoError(t, err)
	require.Empty(t, jobs)
	require.FileExists(t, ready)
	require.FileExists(t, marker)
	require.NoFileExists(t, temporaryPath)

	jobs, err = recovery.Scan(context.Background())
	require.NoError(t, err)
	require.Empty(t, jobs)
	require.NoFileExists(t, ready)
	require.NoFileExists(t, marker)
	requireRecoveryEventOrder(t, events, "marker-rename", "marker-sync", "marker-sync", "source-retire")
}

func TestRecoveryRechecksDiscardMarkerAfterLock(t *testing.T) {
	root := t.TempDir()
	openPath := createRecoveryTestStaleOpen(t, root, "marker-after-lock")
	marker := spoolBase(openPath) + ".discard"
	ops := defaultRecoveryOps()
	baseTryLock := ops.tryLock
	ops.tryLock = func(file spoolFile) (spoolFileLock, bool, error) {
		lock, busy, err := baseTryLock(file)
		if err == nil && !busy {
			require.NoError(t, os.WriteFile(marker, nil, 0o640))
		}
		return lock, busy, err
	}

	jobs, err := newRecoveryWithOps(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}, ops).Scan(context.Background())
	require.NoError(t, err)
	require.Empty(t, jobs)
	require.FileExists(t, openPath)
	require.FileExists(t, marker)

	jobs, err = NewRecovery(RecoveryOptions{RootDir: root}).Scan(context.Background())
	require.NoError(t, err)
	require.Empty(t, jobs)
	require.NoFileExists(t, openPath)
	require.NoFileExists(t, marker)
}

func TestRecoveryTruncatesPartialV2Tail(t *testing.T) {
	tests := []struct {
		name string
		tail func() []byte
	}{
		{
			name: "header",
			tail: func() []byte {
				header := encodeSpoolFrameHeader(spoolFrameResponseChunk, 4)
				return append([]byte(nil), header[:3]...)
			},
		},
		{
			name: "payload",
			tail: func() []byte {
				header := encodeSpoolFrameHeader(spoolFrameResponseChunk, 5)
				return append(append([]byte(nil), header[:]...), []byte("ab")...)
			},
		},
		{
			name: "checksum",
			tail: func() []byte {
				payload := []byte("abc")
				frame := encodeRecoveryTestFrame(true, spoolFrameResponseChunk, payload)
				return frame[:len(frame)-2]
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			openPath := createRecoveryTestStaleOpen(t, root, "partial-v2-"+test.name)
			appendRecoveryTestTail(t, openPath, test.tail())

			jobs, err := NewRecovery(RecoveryOptions{
				RootDir:        root,
				StaleOpenAfter: time.Minute,
			}).Scan(context.Background())

			require.NoError(t, err)
			require.Len(t, jobs, 1)
			metadata, completions := inspectRecoveryTestFrames(t, jobs[0])
			require.True(t, metadata)
			require.Equal(t, 1, completions)
		})
	}
}

func TestRecoveryRepairsLegacyV1PartialTail(t *testing.T) {
	root := t.TempDir()
	metadata, err := json.Marshal(MetadataV2{RequestID: "legacy-partial", CreatedAt: time.Now().UTC()})
	require.NoError(t, err)
	contents := append([]byte(nil), spoolMagicV1...)
	contents = append(contents, encodeRecoveryTestFrame(false, spoolFrameMetadata, metadata)...)
	header := encodeSpoolFrameHeader(spoolFrameResponseChunk, 8)
	contents = append(contents, header[:]...)
	contents = append(contents, []byte("short")...)
	openPath := createRecoveryTestOpenFile(t, root, "legacy-partial", contents)

	jobs, err := NewRecovery(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}).Scan(context.Background())

	require.NoError(t, err)
	require.Equal(t, []string{spoolBase(openPath) + ".ready"}, jobs)
	metadataFound, completions := inspectRecoveryTestFrames(t, jobs[0])
	require.True(t, metadataFound)
	require.Equal(t, 1, completions)
}

func TestRecoveryDoesNotDuplicateCompletionAfterPartialTail(t *testing.T) {
	root := t.TempDir()
	writer, err := newSpoolWriter(root, "completed-partial")
	require.NoError(t, err)
	require.NoError(t, appendRecoveryTestMetadata(writer, "completed-partial"))
	require.NoError(t, writer.AppendString(spoolFrameCompletion, `{"complete":true,"completion_reason":"done"}`))
	openPath := writer.OpenPath()
	require.NoError(t, writer.Close())
	header := encodeSpoolFrameHeader(spoolFrameResponseChunk, 10)
	appendRecoveryTestTail(t, openPath, header[:4])

	jobs, err := NewRecovery(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}).Scan(context.Background())

	require.NoError(t, err)
	require.Len(t, jobs, 1)
	_, completions := inspectRecoveryTestFrames(t, jobs[0])
	require.Equal(t, 1, completions)
}

func TestRecoveryQuarantinesCorruptOrIncompleteSpool(t *testing.T) {
	tests := []struct {
		name   string
		create func(*testing.T, string) string
	}{
		{
			name: "checksum mismatch",
			create: func(t *testing.T, root string) string {
				path := createRecoveryTestStaleOpen(t, root, "checksum-mismatch")
				contents, err := os.ReadFile(path)
				require.NoError(t, err)
				contents[len(spoolMagic)+spoolFrameHeaderSize] ^= 0xff
				require.NoError(t, os.WriteFile(path, contents, 0o640))
				markRecoveryTestStale(t, path)
				return path
			},
		},
		{
			name: "invalid magic",
			create: func(t *testing.T, root string) string {
				return createRecoveryTestOpenFile(t, root, "invalid-magic", []byte("INVALID!"))
			},
		},
		{
			name: "partial magic",
			create: func(t *testing.T, root string) string {
				return createRecoveryTestOpenFile(t, root, "partial-magic", []byte("AUDS"))
			},
		},
		{
			name: "oversized frame",
			create: func(t *testing.T, root string) string {
				contents := append([]byte(nil), spoolMagic...)
				header := encodeSpoolFrameHeader(spoolFrameMetadata, maxSpoolFrameSize+1)
				contents = append(contents, header[:]...)
				return createRecoveryTestOpenFile(t, root, "oversized-frame", contents)
			},
		},
		{
			name: "missing metadata",
			create: func(t *testing.T, root string) string {
				writer, err := newSpoolWriter(root, "missing-metadata")
				require.NoError(t, err)
				require.NoError(t, writer.AppendString(spoolFrameCompletion, `{"complete":true}`))
				path := writer.OpenPath()
				require.NoError(t, writer.Close())
				markRecoveryTestStale(t, path)
				return path
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			openPath := test.create(t, root)

			jobs, err := NewRecovery(RecoveryOptions{
				RootDir:        root,
				StaleOpenAfter: time.Minute,
			}).Scan(context.Background())

			require.NoError(t, err)
			require.Empty(t, jobs)
			require.NoFileExists(t, openPath)
			require.FileExists(t, spoolBase(openPath)+".quarantine")
		})
	}
}

func TestRecoverySkipsWhenLockedPathWasReplaced(t *testing.T) {
	root := t.TempDir()
	openPath := createRecoveryTestStaleOpen(t, root, "replaced-after-open")
	displaced := spoolBase(openPath) + ".swapped"
	replacement := []byte("replacement")
	ops := defaultRecoveryOps()
	baseTryLock := ops.tryLock
	ops.tryLock = func(file spoolFile) (spoolFileLock, bool, error) {
		lock, busy, err := baseTryLock(file)
		if err == nil && !busy {
			require.NoError(t, os.Rename(openPath, displaced))
			require.NoError(t, os.WriteFile(openPath, replacement, 0o640))
			markRecoveryTestStale(t, openPath)
		}
		return lock, busy, err
	}

	jobs, err := newRecoveryWithOps(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}, ops).Scan(context.Background())

	require.NoError(t, err)
	require.Empty(t, jobs)
	got, err := os.ReadFile(openPath)
	require.NoError(t, err)
	require.Equal(t, replacement, got)
	require.FileExists(t, displaced)
}

func TestRecoverySkipsWhenLockedPathWasReplacedBySymlink(t *testing.T) {
	root := t.TempDir()
	openPath := createRecoveryTestStaleOpen(t, root, "symlink-after-open")
	displaced := spoolBase(openPath) + ".displaced"
	ops := defaultRecoveryOps()
	baseTryLock := ops.tryLock
	ops.tryLock = func(file spoolFile) (spoolFileLock, bool, error) {
		lock, busy, err := baseTryLock(file)
		if err == nil && !busy {
			require.NoError(t, os.Rename(openPath, displaced))
			require.NoError(t, os.Symlink(displaced, openPath))
		}
		return lock, busy, err
	}

	jobs, err := newRecoveryWithOps(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}, ops).Scan(context.Background())

	require.NoError(t, err)
	require.Empty(t, jobs)
	info, err := os.Lstat(openPath)
	require.NoError(t, err)
	require.NotZero(t, info.Mode()&os.ModeSymlink)
	require.FileExists(t, displaced)
}

func TestRecoveryIgnoresSymlinkedSpoolEntry(t *testing.T) {
	root := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside.ready")
	contents := []byte("outside-owner")
	require.NoError(t, os.WriteFile(outside, contents, 0o640))
	spoolDir := filepath.Join(root, ".spool", "00")
	require.NoError(t, os.MkdirAll(spoolDir, 0o750))
	link := filepath.Join(spoolDir, "linked.ready")
	require.NoError(t, os.Symlink(outside, link))

	jobs, err := NewRecovery(RecoveryOptions{RootDir: root}).Scan(context.Background())

	require.NoError(t, err)
	require.Empty(t, jobs)
	got, err := os.ReadFile(outside)
	require.NoError(t, err)
	require.Equal(t, contents, got)
}

func TestRecoveryPersistsTailRepairBeforePublishing(t *testing.T) {
	root := t.TempDir()
	openPath := createRecoveryTestStaleOpen(t, root, "durable-tail-repair")
	header := encodeSpoolFrameHeader(spoolFrameResponseChunk, 4)
	appendRecoveryTestTail(t, openPath, header[:3])
	var events []string
	ops := defaultRecoveryOps()
	ops.openFile = func(path string, flag int, perm fs.FileMode) (recoveryFile, error) {
		file, err := openRecoveryFile(path, flag, perm)
		if err != nil {
			return nil, err
		}
		return &recoveryEventFile{File: file.(*os.File), events: &events}, nil
	}
	baseRename := ops.renameNoReplace
	ops.renameNoReplace = func(oldPath, newPath string) error {
		events = append(events, "rename")
		return baseRename(oldPath, newPath)
	}
	baseSyncDirectory := ops.syncDirectory
	ops.syncDirectory = func(path string) error {
		events = append(events, "directory-sync")
		return baseSyncDirectory(path)
	}

	jobs, err := newRecoveryWithOps(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}, ops).Scan(context.Background())

	require.NoError(t, err)
	require.Len(t, jobs, 1)
	requireRecoveryEventOrder(t, events, "truncate", "seek", "write", "file-sync", "rename", "directory-sync")
}

func TestRecoverySyncsCompletedOpenBeforePublishing(t *testing.T) {
	root := t.TempDir()
	writer, err := newSpoolWriter(root, "durable-completed-open")
	require.NoError(t, err)
	require.NoError(t, appendRecoveryTestMetadata(writer, "durable-completed-open"))
	require.NoError(t, writer.AppendString(spoolFrameCompletion, `{"complete":true}`))
	openPath := writer.OpenPath()
	require.NoError(t, writer.Close())
	markRecoveryTestStale(t, openPath)
	var events []string
	ops := defaultRecoveryOps()
	ops.openFile = func(path string, flag int, perm fs.FileMode) (recoveryFile, error) {
		file, err := openRecoveryFile(path, flag, perm)
		if err != nil {
			return nil, err
		}
		return &recoveryEventFile{File: file.(*os.File), events: &events}, nil
	}
	baseRename := ops.renameNoReplace
	ops.renameNoReplace = func(oldPath, newPath string) error {
		events = append(events, "rename")
		return baseRename(oldPath, newPath)
	}
	baseSyncDirectory := ops.syncDirectory
	ops.syncDirectory = func(path string) error {
		events = append(events, "directory-sync")
		return baseSyncDirectory(path)
	}

	jobs, err := newRecoveryWithOps(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}, ops).Scan(context.Background())

	require.NoError(t, err)
	require.Len(t, jobs, 1)
	_, completions := inspectRecoveryTestFrames(t, jobs[0])
	require.Equal(t, 1, completions)
	requireRecoveryEventOrder(t, events, "file-sync", "rename", "directory-sync")
}

func TestRecoveryRollsProcessingBackToReady(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "recover")
	processing := strings.TrimSuffix(ready, ".ready") + ".processing"
	require.NoError(t, os.Rename(ready, processing))

	recovery := NewRecovery(RecoveryOptions{RootDir: root, StaleOpenAfter: time.Minute})
	jobs, err := recovery.Scan(context.Background())
	require.NoError(t, err)
	require.Contains(t, jobs, ready)
	_, err = os.Stat(ready)
	require.NoError(t, err)
	_, err = os.Stat(processing)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Equal(t, filepath.Dir(ready), filepath.Dir(processing))
}

func TestRecoveryRollsProcessingBackDurably(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "durable-processing-rollback")
	processing := spoolBase(ready) + ".processing"
	require.NoError(t, os.Rename(ready, processing))
	var events []string
	ops := defaultRecoveryOps()
	baseRename := ops.renameNoReplace
	ops.renameNoReplace = func(oldPath, newPath string) error {
		events = append(events, "rename")
		return baseRename(oldPath, newPath)
	}
	baseSyncDirectory := ops.syncDirectory
	ops.syncDirectory = func(path string) error {
		events = append(events, "directory-sync")
		return baseSyncDirectory(path)
	}

	jobs, err := newRecoveryWithOps(RecoveryOptions{RootDir: root}, ops).Scan(context.Background())

	require.NoError(t, err)
	require.Equal(t, []string{ready}, jobs)
	requireRecoveryEventOrder(t, events, "rename", "directory-sync")
}

func TestRecoveryRetriesProcessingRollbackAfterDirectorySyncFailure(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "processing-sync-retry")
	processing := spoolBase(ready) + ".processing"
	require.NoError(t, os.Rename(ready, processing))
	directorySyncErr := errors.New("processing directory sync unavailable")
	ops := defaultRecoveryOps()
	baseSyncDirectory := ops.syncDirectory
	var syncCalls atomic.Int32
	ops.syncDirectory = func(path string) error {
		if syncCalls.Add(1) == 1 {
			return directorySyncErr
		}
		return baseSyncDirectory(path)
	}
	recovery := newRecoveryWithOps(RecoveryOptions{RootDir: root}, ops)

	jobs, err := recovery.Scan(context.Background())
	require.ErrorIs(t, err, directorySyncErr)
	require.Empty(t, jobs)
	require.FileExists(t, ready)
	require.NoFileExists(t, processing)

	jobs, err = recovery.Scan(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{ready}, jobs)
	require.Equal(t, int32(2), syncCalls.Load())
}

func TestRecoveryRetriesQuarantineDirectorySyncFailure(t *testing.T) {
	root := t.TempDir()
	openPath := createRecoveryTestOpenFile(t, root, "quarantine-sync-retry", []byte("INVALID!"))
	directorySyncErr := errors.New("quarantine directory sync unavailable")
	ops := defaultRecoveryOps()
	baseSyncDirectory := ops.syncDirectory
	var syncCalls atomic.Int32
	ops.syncDirectory = func(path string) error {
		if syncCalls.Add(1) == 1 {
			return directorySyncErr
		}
		return baseSyncDirectory(path)
	}
	recovery := newRecoveryWithOps(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}, ops)

	jobs, err := recovery.Scan(context.Background())
	require.ErrorIs(t, err, directorySyncErr)
	require.Empty(t, jobs)
	require.NoFileExists(t, openPath)
	require.FileExists(t, spoolBase(openPath)+".quarantine")

	jobs, err = recovery.Scan(context.Background())
	require.NoError(t, err)
	require.Empty(t, jobs)
	require.Equal(t, int32(2), syncCalls.Load())
}

func TestRecoveryQuarantinesProcessingConflictDurably(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "processing-conflict")
	processing := spoolBase(ready) + ".processing"
	contents, err := os.ReadFile(ready)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(processing, contents, 0o640))
	var events []string
	ops := defaultRecoveryOps()
	baseRename := ops.renameNoReplace
	ops.renameNoReplace = func(oldPath, newPath string) error {
		events = append(events, "rename")
		return baseRename(oldPath, newPath)
	}
	baseSyncDirectory := ops.syncDirectory
	ops.syncDirectory = func(path string) error {
		events = append(events, "directory-sync")
		return baseSyncDirectory(path)
	}

	jobs, err := newRecoveryWithOps(RecoveryOptions{RootDir: root}, ops).Scan(context.Background())

	require.NoError(t, err)
	require.Equal(t, []string{ready}, jobs)
	require.NoFileExists(t, processing)
	quarantines, err := filepath.Glob(spoolBase(ready) + "-processing-*.quarantine")
	require.NoError(t, err)
	require.Len(t, quarantines, 1)
	requireRecoveryEventOrder(t, events, "rename", "directory-sync")
}

func TestRecoverySkipsProcessingOwnedByActiveFinalizer(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "active-finalizer")
	repositoryStarted := make(chan struct{})
	releaseRepository := make(chan struct{})
	repository := &blockingFinalizerRepository{started: repositoryStarted, release: releaseRepository}
	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repository})
	finalizerDone := make(chan error, 1)
	released := false
	defer func() {
		if !released {
			close(releaseRepository)
		}
	}()
	go func() {
		finalizerDone <- finalizer.Process(context.Background(), ready, false)
	}()

	select {
	case <-repositoryStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for finalizer to own processing spool")
	}
	processing := spoolBase(ready) + ".processing"
	require.FileExists(t, processing)
	markRecoveryTestStale(t, processing)

	jobs, err := NewRecovery(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}).Scan(context.Background())

	require.NoError(t, err)
	require.Empty(t, jobs)
	require.FileExists(t, processing)
	require.NoFileExists(t, ready)

	close(releaseRepository)
	released = true
	require.NoError(t, <-finalizerDone)
	require.NoFileExists(t, processing)
	require.NoFileExists(t, ready)
}

func TestRecoveryFreezesOpenReadyConflictWhileOpenIsLocked(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "locked-open-ready-conflict")
	base := spoolBase(ready)
	readyContents, err := os.ReadFile(ready)
	require.NoError(t, err)
	openContents := []byte("locked-open-conflict")
	openPath := base + ".open"
	require.NoError(t, os.WriteFile(openPath, openContents, 0o640))
	markRecoveryTestStale(t, openPath)
	probe, err := openSpoolFile(openPath, os.O_RDWR, 0)
	require.NoError(t, err)
	lock, busy, err := tryLockSpoolFile(probe)
	require.NoError(t, err)
	require.False(t, busy)
	require.NotNil(t, lock)

	recovery := NewRecovery(RecoveryOptions{RootDir: root, StaleOpenAfter: time.Minute})
	jobs, err := recovery.Scan(context.Background())
	require.NoError(t, err)
	require.Empty(t, jobs)
	require.FileExists(t, ready)
	require.FileExists(t, openPath)
	conflicts, err := filepath.Glob(base + "-open-*.quarantine")
	require.NoError(t, err)
	require.Empty(t, conflicts)

	require.NoError(t, lock.Unlock())
	require.NoError(t, probe.Close())
	jobs, err = recovery.Scan(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{ready}, jobs)
	require.NoFileExists(t, openPath)
	gotReady, err := os.ReadFile(ready)
	require.NoError(t, err)
	require.Equal(t, readyContents, gotReady)
	conflicts, err = filepath.Glob(base + "-open-*.quarantine")
	require.NoError(t, err)
	require.Len(t, conflicts, 1)
	gotOpen, err := os.ReadFile(conflicts[0])
	require.NoError(t, err)
	require.Equal(t, openContents, gotOpen)
}

func TestRecoveryPreservesReadyFailedConflictWithoutDoubleQueue(t *testing.T) {
	root := t.TempDir()
	directory := filepath.Join(root, ".spool", "00")
	require.NoError(t, os.MkdirAll(directory, 0o750))
	base := filepath.Join(directory, "ready-failed-conflict")
	ready := base + ".ready"
	failed := base + ".failed"
	readyContents := []byte("ready-primary")
	failedContents := []byte("failed-conflict")
	require.NoError(t, os.WriteFile(ready, readyContents, 0o640))
	require.NoError(t, os.WriteFile(failed, failedContents, 0o640))

	jobs, err := NewRecovery(RecoveryOptions{RootDir: root}).Scan(context.Background())

	require.NoError(t, err)
	require.Equal(t, []string{ready}, jobs)
	require.FileExists(t, ready)
	require.NoFileExists(t, failed)
	gotReady, err := os.ReadFile(ready)
	require.NoError(t, err)
	require.Equal(t, readyContents, gotReady)
	conflicts, err := filepath.Glob(base + "-failed-*.quarantine")
	require.NoError(t, err)
	require.Len(t, conflicts, 1)
	gotFailed, err := os.ReadFile(conflicts[0])
	require.NoError(t, err)
	require.Equal(t, failedContents, gotFailed)
}

func TestRecoveryCollapsesHardLinkedStateNamesWithoutQuarantine(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "hard-linked-state-conflict")
	base := spoolBase(ready)
	failed := base + ".failed"
	require.NoError(t, os.Link(ready, failed))

	ops := defaultRecoveryOps()
	baseTryLock := ops.tryLock
	var lockCalls atomic.Int32
	ops.tryLock = func(file spoolFile) (spoolFileLock, bool, error) {
		lockCalls.Add(1)
		return baseTryLock(file)
	}
	var suffixCalls atomic.Int32
	ops.randomSuffix = func() (string, error) {
		suffixCalls.Add(1)
		return "unexpected", nil
	}

	jobs, err := newRecoveryWithOps(RecoveryOptions{RootDir: root}, ops).Scan(context.Background())

	require.NoError(t, err)
	require.Equal(t, []string{ready}, jobs)
	require.Equal(t, int32(1), lockCalls.Load())
	require.Zero(t, suffixCalls.Load())
	require.FileExists(t, ready)
	require.NoFileExists(t, failed)
	quarantines, err := filepath.Glob(base + "-failed-*.quarantine")
	require.NoError(t, err)
	require.Empty(t, quarantines)
}

func TestRecoveryDoesNotOverwriteExistingQuarantine(t *testing.T) {
	root := t.TempDir()
	corrupt := []byte("INVALID!")
	openPath := createRecoveryTestOpenFile(t, root, "existing-quarantine", corrupt)
	base := spoolBase(openPath)
	fixedQuarantine := base + ".quarantine"
	existing := []byte("existing-quarantine")
	require.NoError(t, os.WriteFile(fixedQuarantine, existing, 0o640))

	jobs, err := NewRecovery(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Minute,
	}).Scan(context.Background())

	require.NoError(t, err)
	require.Empty(t, jobs)
	require.NoFileExists(t, openPath)
	gotExisting, err := os.ReadFile(fixedQuarantine)
	require.NoError(t, err)
	require.Equal(t, existing, gotExisting)
	quarantines, err := filepath.Glob(base + "-open-*.quarantine")
	require.NoError(t, err)
	require.Len(t, quarantines, 1)
	gotCorrupt, err := os.ReadFile(quarantines[0])
	require.NoError(t, err)
	require.Equal(t, corrupt, gotCorrupt)
}

func TestFinalizerRejectsSecondOwnerOfProcessingSpool(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "competing-finalizers")
	repositoryStarted := make(chan struct{})
	releaseRepository := make(chan struct{})
	first := NewFinalizer(FinalizerOptions{
		RootDir: root,
		Repository: &blockingFinalizerRepository{
			started: repositoryStarted,
			release: releaseRepository,
		},
	})
	firstDone := make(chan error, 1)
	released := false
	defer func() {
		if !released {
			close(releaseRepository)
		}
	}()
	go func() {
		firstDone <- first.Process(context.Background(), ready, false)
	}()

	select {
	case <-repositoryStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first finalizer to own processing spool")
	}
	processing := spoolBase(ready) + ".processing"
	second := NewFinalizer(FinalizerOptions{RootDir: root, Repository: &memoryFileRepository{}})

	err := second.Process(context.Background(), processing, false)

	require.ErrorIs(t, err, errSpoolLockBusy)
	require.FileExists(t, processing)
	require.NoFileExists(t, ready)

	close(releaseRepository)
	released = true
	require.NoError(t, <-firstDone)
	require.NoFileExists(t, processing)
	require.NoFileExists(t, ready)
}

func TestFinalizerClaimDoesNotOverwriteExistingProcessing(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "existing-processing")
	processing := spoolBase(ready) + ".processing"
	readyContents, err := os.ReadFile(ready)
	require.NoError(t, err)
	processingContents := []byte("existing-processing-owner")
	require.NoError(t, os.WriteFile(processing, processingContents, 0o640))
	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: &memoryFileRepository{}})

	err = finalizer.Process(context.Background(), ready, false)

	require.Error(t, err)
	gotReady, readErr := os.ReadFile(ready)
	require.NoError(t, readErr)
	require.Equal(t, readyContents, gotReady)
	gotProcessing, readErr := os.ReadFile(processing)
	require.NoError(t, readErr)
	require.Equal(t, processingContents, gotProcessing)
}

func TestRecoveryAppendsInterruptedCompletionToLegacyV1Spool(t *testing.T) {
	root := t.TempDir()
	spoolDir := filepath.Join(root, ".spool", "00")
	require.NoError(t, os.MkdirAll(spoolDir, 0o750))
	path := filepath.Join(spoolDir, "legacy.open")
	metadata, err := json.Marshal(MetadataV2{RequestID: "legacy", CreatedAt: time.Now().UTC()})
	require.NoError(t, err)
	contents := append([]byte(nil), spoolMagicV1...)
	var header [spoolFrameHeaderSize]byte
	header[0] = byte(spoolFrameMetadata)
	binary.BigEndian.PutUint64(header[1:], uint64(len(metadata)))
	contents = append(contents, header[:]...)
	contents = append(contents, metadata...)
	require.NoError(t, os.WriteFile(path, contents, 0o640))
	old := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(path, old, old))

	jobs, err := NewRecovery(RecoveryOptions{RootDir: root, StaleOpenAfter: time.Minute}).Scan(context.Background())
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	var completion RuntimeV2
	require.NoError(t, readSpoolFrames(jobs[0], func(frame spoolFrame) error {
		if frame.Type == spoolFrameCompletion {
			return json.Unmarshal(frame.Payload, &completion)
		}
		return nil
	}))
	require.True(t, completion.Interrupted)
	require.Equal(t, "stale_open_recovery", completion.InterruptionReason)
}

func createRecoveryTestStaleOpen(t *testing.T, root, requestID string) string {
	t.Helper()
	writer, err := newSpoolWriter(root, requestID)
	require.NoError(t, err)
	require.NoError(t, appendRecoveryTestMetadata(writer, requestID))
	openPath := writer.OpenPath()
	require.NoError(t, writer.Close())
	markRecoveryTestStale(t, openPath)
	return openPath
}

func appendRecoveryTestMetadata(writer *spoolWriter, requestID string) error {
	payload, err := json.Marshal(MetadataV2{RequestID: requestID, CreatedAt: time.Now().UTC()})
	if err != nil {
		return err
	}
	return writer.Append(spoolFrameMetadata, payload)
}

func createRecoveryDiscardMarkerTemp(t *testing.T, base, suffix string) string {
	t.Helper()
	path := createFreshRecoveryDiscardMarkerTemp(t, base, suffix)
	old := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(path, old, old))
	return path
}

func createFreshRecoveryDiscardMarkerTemp(t *testing.T, base, suffix string) string {
	t.Helper()
	path := base + "-discard-" + suffix + ".tmp"
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
	require.NoError(t, err)
	require.NoError(t, file.Sync())
	require.NoError(t, file.Close())
	return path
}

func createRecoveryDiscardGroup(t *testing.T, root, name string, extensions ...string) string {
	t.Helper()
	directory := filepath.Join(root, ".spool", "00")
	require.NoError(t, os.MkdirAll(directory, 0o750))
	base := filepath.Join(directory, strings.ReplaceAll(name, " ", "-"))
	for _, extension := range extensions {
		require.NoError(t, os.WriteFile(base+extension, []byte("source"), 0o640))
	}
	require.NoError(t, os.WriteFile(base+".discard", nil, 0o640))
	return base
}

func createRecoveryTestOpenFile(t *testing.T, root, name string, contents []byte) string {
	t.Helper()
	directory := filepath.Join(root, ".spool", "00")
	require.NoError(t, os.MkdirAll(directory, 0o750))
	path := filepath.Join(directory, name+".open")
	require.NoError(t, os.WriteFile(path, contents, 0o640))
	markRecoveryTestStale(t, path)
	return path
}

func markRecoveryTestStale(t *testing.T, path string) {
	t.Helper()
	old := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(path, old, old))
}

func appendRecoveryTestTail(t *testing.T, path string, tail []byte) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	require.NoError(t, err)
	_, writeErr := file.Write(tail)
	closeErr := file.Close()
	require.NoError(t, errors.Join(writeErr, closeErr))
	markRecoveryTestStale(t, path)
}

func encodeRecoveryTestFrame(checksummed bool, frameType spoolFrameType, payload []byte) []byte {
	header := encodeSpoolFrameHeader(frameType, int64(len(payload)))
	frame := append([]byte(nil), header[:]...)
	frame = append(frame, payload...)
	if checksummed {
		var checksum [4]byte
		hasher := newSpoolFrameChecksum(frameType, int64(len(payload)))
		_, _ = hasher.Write(payload)
		binary.BigEndian.PutUint32(checksum[:], hasher.Sum32())
		frame = append(frame, checksum[:]...)
	}
	return frame
}

func inspectRecoveryTestFrames(t *testing.T, path string) (metadata bool, completions int) {
	t.Helper()
	require.NoError(t, readSpoolFrames(path, func(frame spoolFrame) error {
		switch frame.Type {
		case spoolFrameMetadata:
			metadata = true
		case spoolFrameCompletion:
			completions++
		}
		return nil
	}))
	return metadata, completions
}

type recoveryEventFile struct {
	*os.File
	events *[]string
}

type blockingFinalizerRepository struct {
	started chan<- struct{}
	release <-chan struct{}
}

func (r *blockingFinalizerRepository) Upsert(_ context.Context, _ FileIndex) (int64, error) {
	close(r.started)
	<-r.release
	return 1, nil
}

func (f *recoveryEventFile) Truncate(size int64) error {
	*f.events = append(*f.events, "truncate")
	return f.File.Truncate(size)
}

func (f *recoveryEventFile) Seek(offset int64, whence int) (int64, error) {
	*f.events = append(*f.events, "seek")
	return f.File.Seek(offset, whence)
}

func (f *recoveryEventFile) Write(payload []byte) (int, error) {
	*f.events = append(*f.events, "write")
	return f.File.Write(payload)
}

func (f *recoveryEventFile) Sync() error {
	*f.events = append(*f.events, "file-sync")
	return f.File.Sync()
}

func requireRecoveryEventOrder(t *testing.T, events []string, want ...string) {
	t.Helper()
	position := 0
	for _, event := range events {
		if position < len(want) && event == want[position] {
			position++
		}
	}
	require.Equal(t, len(want), position, "events %v do not contain ordered sequence %v", events, want)
}
