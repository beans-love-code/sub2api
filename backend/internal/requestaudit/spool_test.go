package requestaudit

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefaultSpoolWriterOpsUsesPlatformSpoolOpener(t *testing.T) {
	ops := defaultSpoolWriterOps()
	require.Equal(t, reflect.ValueOf(openSpoolFile).Pointer(), reflect.ValueOf(ops.openFile).Pointer())
}

func TestSpoolWriterCreatesPrivateShardedPaths(t *testing.T) {
	root := t.TempDir()
	requestID := "../../account/request with spaces"
	writer, err := newSpoolWriter(root, requestID)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = writer.Discard() })

	spoolDir := filepath.Join(root, ".spool")
	assert.Equal(t, filepath.Join(spoolDir, spoolShard(requestID)), filepath.Dir(writer.OpenPath()))
	assert.Equal(t, filepath.Dir(writer.OpenPath()), filepath.Dir(writer.ReadyPath()))
	assert.Equal(t, filepath.Dir(writer.OpenPath()), filepath.Dir(writer.DiscardPath()))
	assert.Equal(t, ".open", filepath.Ext(writer.OpenPath()))
	assert.NotContains(t, filepath.Base(writer.OpenPath()), "..")
	assert.NotContains(t, filepath.Base(writer.OpenPath()), "/")
	assert.Regexp(t, `^[0-9a-f]{2}$`, spoolShard(requestID))

	assertSpoolMode(t, spoolDir, 0o750)
	assertSpoolMode(t, filepath.Dir(writer.OpenPath()), 0o750)
	assertSpoolMode(t, writer.OpenPath(), 0o640)
}

func TestSpoolEnsurePrivateDirIsIdempotentUnderConcurrency(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "openai", "gpt-5_6-luna-e33230db")
	const workers = 64
	start := make(chan struct{})
	errs := make(chan error, workers)
	var group sync.WaitGroup
	group.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer group.Done()
			<-start
			errs <- spoolEnsurePrivateDir(root, target)
		}()
	}
	close(start)
	group.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}
	require.DirExists(t, target)
}

func TestSpoolWriterRejectsSymlinkedSpoolDirectory(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	require.NoError(t, os.Symlink(outside, filepath.Join(root, ".spool")))

	_, err := newSpoolWriter(root, "symlinked-spool")

	require.ErrorIs(t, err, ErrUnsafeFilePath)
	entries, readErr := os.ReadDir(outside)
	require.NoError(t, readErr)
	require.Empty(t, entries)
}

func TestOpenSpoolFileRejectsDirectory(t *testing.T) {
	directory := t.TempDir()

	file, err := openSpoolFile(directory, os.O_RDONLY, 0)
	if file != nil {
		_ = file.Close()
	}

	require.ErrorIs(t, err, ErrUnsafeFilePath)
}

func TestRenameSpoolNoReplaceFallbackPolicy(t *testing.T) {
	unsupported := errors.New("rename no-replace unsupported")
	ioErr := errors.New("rename I/O failure")
	tests := []struct {
		name         string
		primaryErr   error
		wantErr      error
		wantFallback bool
	}{
		{name: "unsupported", primaryErr: unsupported, wantFallback: true},
		{name: "target exists", primaryErr: fs.ErrExist, wantErr: fs.ErrExist},
		{name: "I/O failure", primaryErr: ioErr, wantErr: ioErr},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fallbackCalled := false
			err := renameSpoolNoReplaceUsing(
				"source",
				"target",
				func(string, string) error { return test.primaryErr },
				func(string, string) error {
					fallbackCalled = true
					return nil
				},
				func(err error) bool { return errors.Is(err, unsupported) },
			)

			require.Equal(t, test.wantFallback, fallbackCalled)
			if test.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, test.wantErr)
			}
		})
	}
}

func TestSpoolFrameUsesMagicTypeBigEndianLengthAndChecksum(t *testing.T) {
	root := t.TempDir()
	writer, err := newSpoolWriter(root, "frame-format")
	require.NoError(t, err)

	payload := []byte("metadata")
	require.NoError(t, writer.Append(spoolFrameMetadata, payload))
	readyPath, err := writer.Commit()
	require.NoError(t, err)

	contents, err := os.ReadFile(readyPath)
	require.NoError(t, err)
	require.Len(t, contents, len(spoolMagic)+spoolFrameHeaderSize+len(payload)+4)
	assert.Equal(t, []byte("AUDSP002"), contents[:len(spoolMagic)])
	header := contents[len(spoolMagic) : len(spoolMagic)+spoolFrameHeaderSize]
	assert.Equal(t, byte(spoolFrameMetadata), header[0])
	assert.Equal(t, uint64(len(payload)), binary.BigEndian.Uint64(header[1:]))
	payloadStart := len(spoolMagic) + spoolFrameHeaderSize
	assert.Equal(t, payload, contents[payloadStart:payloadStart+len(payload)])
	checksummed := append([]byte(nil), header...)
	checksummed = append(checksummed, payload...)
	assert.Equal(t, crc32.ChecksumIEEE(checksummed), binary.BigEndian.Uint32(contents[payloadStart+len(payload):]))
}

func TestSpoolReaderRejectsPayloadChecksumMismatch(t *testing.T) {
	writer, err := newSpoolWriter(t.TempDir(), "checksum-mismatch")
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameMetadata, []byte("metadata")))
	readyPath, err := writer.Commit()
	require.NoError(t, err)

	contents, err := os.ReadFile(readyPath)
	require.NoError(t, err)
	contents[len(spoolMagic)+spoolFrameHeaderSize] ^= 0xff
	require.NoError(t, os.WriteFile(readyPath, contents, 0o640))

	err = readSpoolFrames(readyPath, nil)
	var corruption *spoolCorruptionError
	require.ErrorAs(t, err, &corruption)
	require.ErrorContains(t, err, "checksum")
}

func TestSpoolReaderRejectsHeaderChecksumMismatch(t *testing.T) {
	writer, err := newSpoolWriter(t.TempDir(), "header-checksum-mismatch")
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameMetadata, []byte("metadata")))
	readyPath, err := writer.Commit()
	require.NoError(t, err)

	contents, err := os.ReadFile(readyPath)
	require.NoError(t, err)
	contents[len(spoolMagic)] = byte(spoolFrameRawRequest)
	require.NoError(t, os.WriteFile(readyPath, contents, 0o640))

	err = readSpoolFrames(readyPath, nil)
	var corruption *spoolCorruptionError
	require.ErrorAs(t, err, &corruption)
	require.ErrorContains(t, err, "checksum")
}

func TestSpoolReaderAcceptsLegacyV1Frames(t *testing.T) {
	payload := []byte("legacy")
	contents := append([]byte(nil), []byte("AUDSP001")...)
	var header [spoolFrameHeaderSize]byte
	header[0] = byte(spoolFrameMetadata)
	binary.BigEndian.PutUint64(header[1:], uint64(len(payload)))
	contents = append(contents, header[:]...)
	contents = append(contents, payload...)
	path := filepath.Join(t.TempDir(), "legacy.ready")
	require.NoError(t, os.WriteFile(path, contents, 0o640))

	var frames []spoolFrame
	require.NoError(t, readSpoolFrames(path, func(frame spoolFrame) error {
		frames = append(frames, frame)
		return nil
	}))
	require.Equal(t, []spoolFrame{{Type: spoolFrameMetadata, Payload: payload}}, frames)
}

func TestSpoolScannerRejectsVisitorPayloadAboveLimitBeforeVisit(t *testing.T) {
	payload := bytes.Repeat([]byte("x"), 64)
	header := encodeSpoolFrameHeader(spoolFrameResponseChunk, int64(len(payload)))
	contents := append([]byte(nil), spoolMagic...)
	contents = append(contents, header[:]...)
	contents = append(contents, payload...)
	hasher := newSpoolFrameChecksum(spoolFrameResponseChunk, int64(len(payload)))
	_, _ = hasher.Write(payload)
	var checksum [4]byte
	binary.BigEndian.PutUint32(checksum[:], hasher.Sum32())
	contents = append(contents, checksum[:]...)
	visited := false

	_, err := scanSpoolFrames(bytes.NewReader(contents), func(spoolFrame) error {
		visited = true
		return nil
	}, spoolPayloadLimits{captured: 32, control: 32})

	require.ErrorIs(t, err, errSpoolFrameTooLarge)
	require.False(t, visited)
}

func TestSpoolScannerRejectsUnknownFrameType(t *testing.T) {
	unknownType := spoolFrameType(0xff)
	header := encodeSpoolFrameHeader(unknownType, 0)
	contents := append([]byte(nil), spoolMagic...)
	contents = append(contents, header[:]...)
	hasher := newSpoolFrameChecksum(unknownType, 0)
	var checksum [4]byte
	binary.BigEndian.PutUint32(checksum[:], hasher.Sum32())
	contents = append(contents, checksum[:]...)

	_, err := scanSpoolFrames(bytes.NewReader(contents), nil, spoolPayloadLimits{})

	var corruption *spoolCorruptionError
	require.ErrorAs(t, err, &corruption)
	require.Contains(t, err.Error(), "unknown request audit spool frame type")
}

func TestSpoolFramesRoundTripInAppendOrder(t *testing.T) {
	writer, err := newSpoolWriter(t.TempDir(), "round-trip")
	require.NoError(t, err)

	want := []spoolFrame{
		{Type: spoolFrameMetadata, Payload: []byte(`{"request_id":"round-trip"}`)},
		{Type: spoolFrameRawRequest, Payload: []byte{0, 1, 2, 3}},
		{Type: spoolFrameResponseChunk, Payload: []byte("data: hello\n\n")},
		{Type: spoolFrameCompletion, Payload: []byte(`{"complete":true}`)},
	}
	for _, frame := range want {
		require.NoError(t, writer.Append(frame.Type, frame.Payload))
	}
	readyPath, err := writer.Commit()
	require.NoError(t, err)

	var got []spoolFrame
	err = readSpoolFrames(readyPath, func(frame spoolFrame) error {
		got = append(got, spoolFrame{Type: frame.Type, Payload: append([]byte(nil), frame.Payload...)})
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestSpoolRejectsInvalidFrameSizesBeforeWriting(t *testing.T) {
	writer, err := newSpoolWriter(t.TempDir(), "frame-limit")
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = writer.Discard() })

	err = writer.AppendReader(spoolFrameResponseChunk, strings.NewReader(""), maxSpoolFrameSize+1)
	assert.ErrorIs(t, err, errSpoolFrameTooLarge)
	err = writer.AppendReader(spoolFrameResponseChunk, strings.NewReader(""), -1)
	assert.ErrorIs(t, err, errSpoolInvalidFrameSize)

	// Rejected lengths must not poison an otherwise healthy writer.
	require.NoError(t, writer.Append(spoolFrameMetadata, []byte("ok")))
}

func TestSpoolCommitDoesNotPublishAfterPartialWrite(t *testing.T) {
	root := t.TempDir()
	ops := defaultSpoolWriterOps()
	ops.openFile = func(path string, flag int, perm fs.FileMode) (spoolFile, error) {
		file, err := os.OpenFile(path, flag, perm)
		if err != nil {
			return nil, err
		}
		return &spoolShortWriteFile{File: file, remaining: 4}, nil
	}
	writer, err := newSpoolWriterWithOps(root, "partial-write", ops)
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameMetadata, []byte("metadata")))

	_, err = writer.Commit()
	assert.ErrorIs(t, err, io.ErrShortWrite)
	_, statErr := os.Stat(writer.OpenPath())
	require.NoError(t, statErr)
	_, statErr = os.Stat(writer.ReadyPath())
	assert.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestSpoolCommitDoesNotPublishWhenSyncFails(t *testing.T) {
	root := t.TempDir()
	syncErr := errors.New("sync unavailable")
	ops := defaultSpoolWriterOps()
	ops.openFile = func(path string, flag int, perm fs.FileMode) (spoolFile, error) {
		file, err := os.OpenFile(path, flag, perm)
		if err != nil {
			return nil, err
		}
		return &spoolSyncFailFile{File: file, err: syncErr}, nil
	}
	writer, err := newSpoolWriterWithOps(root, "sync-failure", ops)
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameMetadata, []byte("metadata")))

	_, err = writer.Commit()
	assert.ErrorIs(t, err, syncErr)
	_, statErr := os.Stat(writer.OpenPath())
	require.NoError(t, statErr)
	_, statErr = os.Stat(writer.ReadyPath())
	assert.ErrorIs(t, statErr, os.ErrNotExist)

	_, err = writer.Commit()
	assert.ErrorIs(t, err, syncErr)
}

func TestSpoolCheckpointFlushesAndSyncsWithoutSealingWriter(t *testing.T) {
	root := t.TempDir()
	var tracked *spoolSyncCountFile
	ops := defaultSpoolWriterOps()
	ops.openFile = func(path string, flag int, perm fs.FileMode) (spoolFile, error) {
		file, err := os.OpenFile(path, flag, perm)
		if err != nil {
			return nil, err
		}
		tracked = &spoolSyncCountFile{File: file}
		return tracked, nil
	}
	writer, err := newSpoolWriterWithOps(root, "checkpoint", ops)
	require.NoError(t, err)
	require.NoError(t, writer.AppendString(spoolFrameMetadata, `{"request_id":"checkpoint"}`))

	require.NoError(t, writer.Checkpoint())
	require.Equal(t, int32(1), tracked.syncCalls.Load())
	var frames []spoolFrame
	require.NoError(t, readSpoolFrames(writer.OpenPath(), func(frame spoolFrame) error {
		frames = append(frames, frame)
		return nil
	}))
	require.Len(t, frames, 1)

	require.NoError(t, writer.AppendString(spoolFrameCompletion, `{"complete":true}`))
	_, err = writer.Commit()
	require.NoError(t, err)
	require.Equal(t, int32(2), tracked.syncCalls.Load())
}

func TestSpoolCheckpointReportsSyncFailure(t *testing.T) {
	syncErr := errors.New("checkpoint sync unavailable")
	ops := defaultSpoolWriterOps()
	ops.openFile = func(path string, flag int, perm fs.FileMode) (spoolFile, error) {
		file, err := os.OpenFile(path, flag, perm)
		if err != nil {
			return nil, err
		}
		return &spoolSyncFailFile{File: file, err: syncErr}, nil
	}
	writer, err := newSpoolWriterWithOps(t.TempDir(), "checkpoint-failure", ops)
	require.NoError(t, err)
	require.NoError(t, writer.AppendString(spoolFrameMetadata, `{"request_id":"checkpoint-failure"}`))

	err = writer.Checkpoint()
	require.ErrorIs(t, err, syncErr)
}

func TestSpoolWriterCreationRequiresDurableDirectoryEntry(t *testing.T) {
	directorySyncErr := errors.New("directory sync unavailable")
	ops := defaultSpoolWriterOps()
	ops.syncDirectory = func(string) error { return directorySyncErr }

	_, err := newSpoolWriterWithOps(t.TempDir(), "directory-sync-failure", ops)

	require.ErrorIs(t, err, directorySyncErr)
}

func TestSpoolCommitRetriesDirectorySyncWithoutRepeatingRename(t *testing.T) {
	root := t.TempDir()
	directorySyncErr := errors.New("directory sync unavailable")
	var directorySyncCalls atomic.Int32
	var renameCalls atomic.Int32
	ops := defaultSpoolWriterOps()
	ops.syncDirectory = func(path string) error {
		if directorySyncCalls.Add(1) == 2 {
			return directorySyncErr
		}
		return syncDirectory(path)
	}
	ops.rename = func(oldPath, newPath string) error {
		renameCalls.Add(1)
		return os.Rename(oldPath, newPath)
	}
	writer, err := newSpoolWriterWithOps(root, "commit-directory-sync", ops)
	require.NoError(t, err)
	require.NoError(t, writer.AppendString(spoolFrameCompletion, `{"complete":true}`))

	_, err = writer.Commit()
	require.ErrorIs(t, err, directorySyncErr)
	require.ErrorIs(t, writer.AppendString(spoolFrameMetadata, "late"), errSpoolWriterClosed)
	probe, err := os.OpenFile(writer.ReadyPath(), os.O_RDWR, 0)
	require.NoError(t, err)
	defer probe.Close()
	lock, busy, lockErr := tryLockSpoolFile(probe)
	require.NoError(t, lockErr)
	require.True(t, busy)
	require.Nil(t, lock)
	readyPath, err := writer.Commit()
	require.NoError(t, err)
	require.Equal(t, int32(1), renameCalls.Load())
	require.FileExists(t, readyPath)
	lock, busy, lockErr = tryLockSpoolFile(probe)
	require.NoError(t, lockErr)
	require.False(t, busy)
	require.NotNil(t, lock)
	require.NoError(t, lock.Unlock())
}

func TestSpoolCommitRetriesRenameWhileRemainingSealedAndLocked(t *testing.T) {
	renameErr := errors.New("rename unavailable")
	var renameCalls atomic.Int32
	ops := defaultSpoolWriterOps()
	ops.rename = func(oldPath, newPath string) error {
		if renameCalls.Add(1) == 1 {
			return renameErr
		}
		return os.Rename(oldPath, newPath)
	}
	writer, err := newSpoolWriterWithOps(t.TempDir(), "commit-rename-retry", ops)
	require.NoError(t, err)
	require.NoError(t, writer.AppendString(spoolFrameCompletion, `{"complete":true}`))

	_, err = writer.Commit()

	require.ErrorIs(t, err, renameErr)
	require.ErrorIs(t, writer.AppendString(spoolFrameMetadata, "late"), errSpoolWriterClosed)
	probe, err := os.OpenFile(writer.OpenPath(), os.O_RDWR, 0)
	require.NoError(t, err)
	defer probe.Close()
	lock, busy, lockErr := tryLockSpoolFile(probe)
	require.NoError(t, lockErr)
	require.True(t, busy)
	require.Nil(t, lock)

	readyPath, err := writer.Commit()
	require.NoError(t, err)
	require.Equal(t, int32(2), renameCalls.Load())
	require.FileExists(t, readyPath)
}

func TestSpoolCommitCloseFailureIsStableAndDoesNotDoubleClose(t *testing.T) {
	closeErr := errors.New("close unavailable")
	var tracked *spoolCloseHookFile
	ops := defaultSpoolWriterOps()
	ops.openFile = func(path string, flag int, perm fs.FileMode) (spoolFile, error) {
		file, err := os.OpenFile(path, flag, perm)
		if err != nil {
			return nil, err
		}
		tracked = &spoolCloseHookFile{File: file, close: func() error { return closeErr }}
		return tracked, nil
	}
	writer, err := newSpoolWriterWithOps(t.TempDir(), "commit-close-failure", ops)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tracked.File.Close() })
	require.NoError(t, writer.AppendString(spoolFrameCompletion, `{"complete":true}`))

	_, firstErr := writer.Commit()
	_, secondErr := writer.Commit()

	require.ErrorIs(t, firstErr, closeErr)
	require.ErrorIs(t, secondErr, closeErr)
	require.Equal(t, int32(1), tracked.closeCalls.Load())
}

func TestSpoolClosePreventsFurtherAppend(t *testing.T) {
	writer, err := newSpoolWriter(t.TempDir(), "closed")
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	t.Cleanup(func() { _, _ = writer.Discard() })

	assert.ErrorIs(t, writer.Append(spoolFrameMetadata, []byte("late")), errSpoolWriterClosed)
	assert.ErrorIs(t, writer.AppendString(spoolFrameMetadata, "late"), errSpoolWriterClosed)
	assert.ErrorIs(t, writer.AppendReader(spoolFrameMetadata, strings.NewReader("late"), 4), errSpoolWriterClosed)
}

func TestSpoolCommitIsIdempotent(t *testing.T) {
	root := t.TempDir()
	var renameCalls atomic.Int32
	ops := defaultSpoolWriterOps()
	ops.rename = func(oldPath, newPath string) error {
		renameCalls.Add(1)
		return os.Rename(oldPath, newPath)
	}
	writer, err := newSpoolWriterWithOps(root, "idempotent", ops)
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameMetadata, []byte("metadata")))

	first, err := writer.Commit()
	require.NoError(t, err)
	second, err := writer.Commit()
	require.NoError(t, err)
	assert.Equal(t, first, second)
	assert.Equal(t, int32(1), renameCalls.Load())
	assert.ErrorIs(t, writer.Append(spoolFrameCompletion, nil), errSpoolWriterClosed)
}

func TestSpoolCommitAtomicallyRenamesOpenFileInSameDirectory(t *testing.T) {
	root := t.TempDir()
	var observed bool
	ops := defaultSpoolWriterOps()
	ops.rename = func(oldPath, newPath string) error {
		observed = true
		assert.Equal(t, filepath.Dir(oldPath), filepath.Dir(newPath))
		assert.Equal(t, ".open", filepath.Ext(oldPath))
		assert.Equal(t, ".ready", filepath.Ext(newPath))
		_, err := os.Stat(oldPath)
		require.NoError(t, err)
		_, err = os.Stat(newPath)
		assert.ErrorIs(t, err, os.ErrNotExist)
		return os.Rename(oldPath, newPath)
	}
	writer, err := newSpoolWriterWithOps(root, "atomic-rename", ops)
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameCompletion, []byte(`{"complete":true}`)))

	readyPath, err := writer.Commit()
	require.NoError(t, err)
	assert.True(t, observed)
	_, err = os.Stat(writer.OpenPath())
	assert.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(readyPath)
	require.NoError(t, err)
}

func TestSpoolCommitDoesNotOverwriteExistingReady(t *testing.T) {
	root := t.TempDir()
	writer, err := newSpoolWriter(root, "existing-ready")
	require.NoError(t, err)
	defer writer.Close()
	require.NoError(t, writer.AppendString(spoolFrameCompletion, `{"complete":true}`))
	existingReady := []byte("existing-ready-owner")
	require.NoError(t, os.WriteFile(writer.ReadyPath(), existingReady, 0o640))

	_, err = writer.Commit()

	require.Error(t, err)
	require.FileExists(t, writer.OpenPath())
	gotReady, readErr := os.ReadFile(writer.ReadyPath())
	require.NoError(t, readErr)
	require.Equal(t, existingReady, gotReady)
}

func TestSpoolCommitKeepsSourceLockedThroughRename(t *testing.T) {
	root := t.TempDir()
	var observed bool
	ops := defaultSpoolWriterOps()
	ops.rename = func(oldPath, newPath string) error {
		probe, err := os.OpenFile(oldPath, os.O_RDWR, 0)
		require.NoError(t, err)
		defer probe.Close()

		lock, busy, lockErr := tryLockSpoolFile(probe)
		require.NoError(t, lockErr)
		if lock != nil {
			defer lock.Unlock()
		}
		require.True(t, busy)
		require.Nil(t, lock)
		observed = true
		return os.Rename(oldPath, newPath)
	}
	writer, err := newSpoolWriterWithOps(root, "commit-lock-through-rename", ops)
	require.NoError(t, err)
	require.NoError(t, writer.AppendString(spoolFrameCompletion, `{"complete":true}`))

	_, err = writer.Commit()

	require.NoError(t, err)
	require.True(t, observed)
}

func TestSpoolWriterLockLifecycle(t *testing.T) {
	tests := []struct {
		name   string
		finish func(*testing.T, *spoolWriter)
	}{
		{
			name: "commit",
			finish: func(t *testing.T, writer *spoolWriter) {
				_, err := writer.Commit()
				require.NoError(t, err)
			},
		},
		{
			name: "close",
			finish: func(t *testing.T, writer *spoolWriter) {
				require.NoError(t, writer.Close())
			},
		},
		{
			name: "discard",
			finish: func(t *testing.T, writer *spoolWriter) {
				_, err := writer.Discard()
				require.NoError(t, err)
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			writer, err := newSpoolWriter(t.TempDir(), "lock-lifecycle-"+test.name)
			require.NoError(t, err)
			probe, err := os.OpenFile(writer.OpenPath(), os.O_RDWR, 0)
			require.NoError(t, err)
			defer probe.Close()

			lock, busy, err := tryLockSpoolFile(probe)
			require.NoError(t, err)
			require.True(t, busy)
			require.Nil(t, lock)

			test.finish(t, writer)

			lock, busy, err = tryLockSpoolFile(probe)
			require.NoError(t, err)
			require.False(t, busy)
			require.NotNil(t, lock)
			require.NoError(t, lock.Unlock())
		})
	}
}

func TestSpoolWriterLockFailureCleansNewFile(t *testing.T) {
	root := t.TempDir()
	lockErr := errors.New("lock unavailable")
	var tracked *spoolCloseCountFile
	var directorySyncCalls atomic.Int32
	ops := defaultSpoolWriterOps()
	ops.randomSuffix = func() (string, error) { return "lock-failure", nil }
	ops.openFile = func(path string, flag int, perm fs.FileMode) (spoolFile, error) {
		file, err := os.OpenFile(path, flag, perm)
		if err != nil {
			return nil, err
		}
		tracked = &spoolCloseCountFile{File: file}
		return tracked, nil
	}
	ops.tryLock = func(spoolFile) (spoolFileLock, bool, error) {
		return nil, false, lockErr
	}
	ops.syncDirectory = func(path string) error {
		directorySyncCalls.Add(1)
		return syncDirectory(path)
	}

	_, err := newSpoolWriterWithOps(root, "lock-failure", ops)

	require.ErrorIs(t, err, lockErr)
	require.NotNil(t, tracked)
	require.Equal(t, int32(1), tracked.closeCalls.Load())
	require.Equal(t, int32(1), directorySyncCalls.Load())
	matches, globErr := filepath.Glob(filepath.Join(root, ".spool", "*", "*.open"))
	require.NoError(t, globErr)
	require.Empty(t, matches)
}

func TestSpoolDiscardMarkerBeforeSourceRemoval(t *testing.T) {
	root := t.TempDir()
	var events []string
	tracking := false
	ops := defaultSpoolWriterOps()
	ops.openFile = func(path string, flag int, perm fs.FileMode) (spoolFile, error) {
		file, err := os.OpenFile(path, flag, perm)
		if err != nil {
			return nil, err
		}
		switch filepath.Ext(path) {
		case ".open":
			return &spoolEventFile{File: file, onClose: func() {
				if tracking {
					events = append(events, "source-close")
				}
			}}, nil
		case ".tmp":
			return &spoolEventFile{
				File:    file,
				onSync:  func() { events = append(events, "marker-sync") },
				onClose: func() { events = append(events, "marker-close") },
			}, nil
		default:
			return file, nil
		}
	}
	baseRename := ops.rename
	ops.rename = func(oldPath, newPath string) error {
		if tracking {
			switch filepath.Ext(newPath) {
			case ".discard":
				events = append(events, "marker-rename")
			case ".deleting":
				events = append(events, "source-retire")
			}
		}
		return baseRename(oldPath, newPath)
	}
	ops.remove = func(path string) error {
		if tracking {
			events = append(events, "source-remove")
		}
		return os.Remove(path)
	}
	ops.syncDirectory = func(path string) error {
		if tracking {
			events = append(events, "directory-sync")
		}
		return syncDirectory(path)
	}
	writer, err := newSpoolWriterWithOps(root, "discard-order", ops)
	require.NoError(t, err)
	tracking = true

	_, err = writer.Discard()

	require.NoError(t, err)
	require.Equal(t, []string{
		"marker-sync", "marker-rename", "directory-sync", "marker-close",
		"source-retire", "directory-sync", "source-close", "source-remove", "directory-sync",
	}, events)
}

func TestSpoolDiscardRejectsUnsafeExistingMarker(t *testing.T) {
	root := t.TempDir()
	writer, err := newSpoolWriter(root, "unsafe-existing-discard-marker")
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	require.NoError(t, os.Mkdir(writer.DiscardPath(), 0o750))

	_, err = writer.Discard()

	require.ErrorIs(t, err, ErrUnsafeFilePath)
	require.FileExists(t, writer.OpenPath())
	require.DirExists(t, writer.DiscardPath())
	deleting, globErr := filepath.Glob(spoolBase(writer.OpenPath()) + "-open-*.deleting")
	require.NoError(t, globErr)
	require.Empty(t, deleting)
}

func TestSpoolDiscardRejectsReplacedExistingMarker(t *testing.T) {
	root := t.TempDir()
	var markerPath string
	var replaced atomic.Bool
	ops := defaultSpoolWriterOps()
	ops.stat = func(path string) (fs.FileInfo, error) {
		if path == markerPath && replaced.CompareAndSwap(false, true) {
			backup := markerPath + ".backup"
			require.NoError(t, os.Rename(markerPath, backup))
			require.NoError(t, os.WriteFile(markerPath, nil, 0o640))
		}
		return os.Lstat(path)
	}
	writer, err := newSpoolWriterWithOps(root, "replaced-existing-discard-marker", ops)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	markerPath = writer.DiscardPath()
	require.NoError(t, os.WriteFile(markerPath, nil, 0o640))

	_, err = writer.Discard()

	require.ErrorIs(t, err, ErrUnsafeFilePath)
	require.True(t, replaced.Load())
	require.FileExists(t, writer.OpenPath())
	deleting, globErr := filepath.Glob(spoolBase(writer.OpenPath()) + "-open-*.deleting")
	require.NoError(t, globErr)
	require.Empty(t, deleting)
}

func TestSpoolDiscardKeepsTemporaryMarkerLockedThroughPublish(t *testing.T) {
	root := t.TempDir()
	ops := defaultSpoolWriterOps()
	baseRename := ops.rename
	var observedPublish atomic.Bool
	ops.rename = func(oldPath, newPath string) error {
		if filepath.Ext(newPath) == ".discard" {
			observedPublish.Store(true)
			probe, err := openSpoolFile(oldPath, os.O_RDWR, 0)
			require.NoError(t, err)
			lock, busy, lockErr := tryLockSpoolFile(probe)
			require.NoError(t, lockErr)
			if lock != nil {
				require.NoError(t, lock.Unlock())
			}
			require.True(t, busy)
			require.NoError(t, probe.Close())
		}
		return baseRename(oldPath, newPath)
	}
	writer, err := newSpoolWriterWithOps(root, "locked-discard-marker-temp", ops)
	require.NoError(t, err)

	_, err = writer.Discard()

	require.NoError(t, err)
	require.True(t, observedPublish.Load())
}

func TestRecoveryDoesNotDeleteActiveDiscardMarkerTemp(t *testing.T) {
	root := t.TempDir()
	renameStarted := make(chan string, 1)
	releaseRename := make(chan struct{})
	released := false
	defer func() {
		if !released {
			close(releaseRename)
		}
	}()
	ops := defaultSpoolWriterOps()
	baseRename := ops.rename
	ops.rename = func(oldPath, newPath string) error {
		if filepath.Ext(newPath) == ".discard" {
			old := time.Now().Add(-time.Hour)
			require.NoError(t, os.Chtimes(oldPath, old, old))
			renameStarted <- oldPath
			<-releaseRename
		}
		return baseRename(oldPath, newPath)
	}
	writer, err := newSpoolWriterWithOps(root, "active-discard-marker-temp", ops)
	require.NoError(t, err)
	discardDone := make(chan error, 1)
	go func() {
		_, discardErr := writer.Discard()
		discardDone <- discardErr
	}()
	temporaryPath := <-renameStarted

	jobs, err := NewRecovery(RecoveryOptions{
		RootDir:        root,
		StaleOpenAfter: time.Millisecond,
		Now:            func() time.Time { return time.Now().Add(time.Hour) },
	}).Scan(context.Background())

	require.NoError(t, err)
	require.Empty(t, jobs)
	require.FileExists(t, temporaryPath)
	close(releaseRename)
	released = true
	require.NoError(t, <-discardDone)
}

func TestSpoolDiscardMarkerRenameFailureKeepsSource(t *testing.T) {
	root := t.TempDir()
	markerRenameErr := errors.New("discard marker rename unavailable")
	ops := defaultSpoolWriterOps()
	baseRename := ops.rename
	ops.rename = func(oldPath, newPath string) error {
		if filepath.Ext(newPath) == ".discard" {
			return markerRenameErr
		}
		return baseRename(oldPath, newPath)
	}
	writer, err := newSpoolWriterWithOps(root, "discard-marker-rename", ops)
	require.NoError(t, err)

	_, err = writer.Discard()

	require.ErrorIs(t, err, markerRenameErr)
	require.FileExists(t, writer.OpenPath())
	require.NoFileExists(t, writer.DiscardPath())
	deleting, globErr := filepath.Glob(spoolBase(writer.OpenPath()) + "-open-*.deleting")
	require.NoError(t, globErr)
	require.Empty(t, deleting)
}

func TestSpoolDiscardSourceDeleteFailureLeavesDeletingState(t *testing.T) {
	root := t.TempDir()
	deleteErr := errors.New("discard deleting remove unavailable")
	ops := defaultSpoolWriterOps()
	baseRemove := ops.remove
	var deletingRemoveCalls atomic.Int32
	ops.remove = func(path string) error {
		if filepath.Ext(path) == ".deleting" && deletingRemoveCalls.Add(1) == 1 {
			return deleteErr
		}
		return baseRemove(path)
	}
	writer, err := newSpoolWriterWithOps(root, "discard-delete-retry", ops)
	require.NoError(t, err)

	_, err = writer.Discard()

	require.ErrorIs(t, err, deleteErr)
	require.NoFileExists(t, writer.OpenPath())
	require.FileExists(t, writer.DiscardPath())
	deleting, globErr := filepath.Glob(spoolBase(writer.OpenPath()) + "-open-*.deleting")
	require.NoError(t, globErr)
	require.Len(t, deleting, 1)

	_, err = writer.Discard()
	require.NoError(t, err)
	require.NoFileExists(t, deleting[0])
}

func TestSpoolDiscardMarkerSyncFailureKeepsSourceLocked(t *testing.T) {
	root := t.TempDir()
	markerSyncErr := errors.New("marker sync unavailable")
	var markerSyncCalls atomic.Int32
	ops := defaultSpoolWriterOps()
	ops.openFile = func(path string, flag int, perm fs.FileMode) (spoolFile, error) {
		file, err := os.OpenFile(path, flag, perm)
		if err != nil {
			return nil, err
		}
		if filepath.Ext(path) != ".tmp" {
			return file, nil
		}
		return &spoolSyncHookFile{File: file, sync: func() error {
			if markerSyncCalls.Add(1) == 1 {
				return markerSyncErr
			}
			return file.Sync()
		}}, nil
	}
	writer, err := newSpoolWriterWithOps(root, "discard-marker-sync", ops)
	require.NoError(t, err)
	probe, err := os.OpenFile(writer.OpenPath(), os.O_RDWR, 0)
	require.NoError(t, err)
	defer probe.Close()

	_, err = writer.Discard()

	require.ErrorIs(t, err, markerSyncErr)
	require.FileExists(t, writer.OpenPath())
	require.NoError(t, writer.AppendString(spoolFrameMetadata, "retryable"))
	lock, busy, lockErr := tryLockSpoolFile(probe)
	require.NoError(t, lockErr)
	require.True(t, busy)
	require.Nil(t, lock)

	_, err = writer.Discard()
	require.NoError(t, err)
	require.NoFileExists(t, writer.OpenPath())
	require.FileExists(t, writer.DiscardPath())
}

func TestSpoolCommittedDiscardMarkerFailuresKeepReadyLocked(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*spoolWriterOps, error)
	}{
		{
			name: "open",
			configure: func(ops *spoolWriterOps, markerErr error) {
				baseOpenFile := ops.openFile
				var markerOpenCalls atomic.Int32
				ops.openFile = func(path string, flag int, perm fs.FileMode) (spoolFile, error) {
					if filepath.Ext(path) == ".tmp" && markerOpenCalls.Add(1) == 1 {
						return nil, markerErr
					}
					return baseOpenFile(path, flag, perm)
				}
			},
		},
		{
			name: "sync",
			configure: func(ops *spoolWriterOps, markerErr error) {
				baseOpenFile := ops.openFile
				var markerSyncCalls atomic.Int32
				ops.openFile = func(path string, flag int, perm fs.FileMode) (spoolFile, error) {
					file, err := baseOpenFile(path, flag, perm)
					if err != nil || filepath.Ext(path) != ".tmp" {
						return file, err
					}
					return &spoolSyncHookFile{File: file.(*os.File), sync: func() error {
						if markerSyncCalls.Add(1) == 1 {
							return markerErr
						}
						return file.Sync()
					}}, nil
				}
			},
		},
		{
			name: "directory sync",
			configure: func(ops *spoolWriterOps, markerErr error) {
				var directorySyncCalls atomic.Int32
				ops.syncDirectory = func(path string) error {
					if directorySyncCalls.Add(1) == 3 {
						return markerErr
					}
					return syncDirectory(path)
				}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			markerErr := errors.New("marker " + test.name + " unavailable")
			ops := defaultSpoolWriterOps()
			test.configure(&ops, markerErr)
			writer, err := newSpoolWriterWithOps(t.TempDir(), "committed-marker-"+test.name, ops)
			require.NoError(t, err)
			require.NoError(t, writer.AppendString(spoolFrameCompletion, `{"complete":true}`))
			readyPath, err := writer.Commit()
			require.NoError(t, err)

			probe, err := os.OpenFile(readyPath, os.O_RDWR, 0)
			require.NoError(t, err)
			defer probe.Close()

			_, err = writer.Discard()
			require.ErrorIs(t, err, markerErr)
			require.FileExists(t, readyPath)
			lock, busy, lockErr := tryLockSpoolFile(probe)
			require.NoError(t, lockErr)
			require.True(t, busy)
			require.Nil(t, lock)

			_, err = writer.Discard()
			require.NoError(t, err)
			require.NoFileExists(t, readyPath)
			require.FileExists(t, writer.DiscardPath())
			lock, busy, lockErr = tryLockSpoolFile(probe)
			require.NoError(t, lockErr)
			require.False(t, busy)
			require.NotNil(t, lock)
			require.NoError(t, lock.Unlock())
		})
	}
}

func TestSpoolDiscardRetiredRemoveFailureRetainsMarkerForRetry(t *testing.T) {
	root := t.TempDir()
	removeErr := errors.New("source remove unavailable")
	var sourceRemoveCalls atomic.Int32
	var markerOpenCalls atomic.Int32
	tracking := false
	ops := defaultSpoolWriterOps()
	ops.openFile = func(path string, flag int, perm fs.FileMode) (spoolFile, error) {
		if tracking && filepath.Ext(path) == ".tmp" {
			markerOpenCalls.Add(1)
		}
		return os.OpenFile(path, flag, perm)
	}
	ops.remove = func(path string) error {
		if tracking && filepath.Ext(path) == ".deleting" && sourceRemoveCalls.Add(1) == 1 {
			return removeErr
		}
		return os.Remove(path)
	}
	writer, err := newSpoolWriterWithOps(root, "discard-remove-retry", ops)
	require.NoError(t, err)
	tracking = true

	_, err = writer.Discard()

	require.ErrorIs(t, err, removeErr)
	require.NoFileExists(t, writer.OpenPath())
	require.FileExists(t, writer.DiscardPath())
	deleting, globErr := filepath.Glob(spoolBase(writer.OpenPath()) + "-open-*.deleting")
	require.NoError(t, globErr)
	require.Len(t, deleting, 1)

	first, err := writer.Discard()
	require.NoError(t, err)
	second, err := writer.Discard()
	require.NoError(t, err)
	require.Equal(t, writer.DiscardPath(), first)
	require.Equal(t, first, second)
	require.Equal(t, int32(1), markerOpenCalls.Load())
	require.Equal(t, int32(2), sourceRemoveCalls.Load())
	require.NoFileExists(t, writer.OpenPath())
	require.NoFileExists(t, deleting[0])
	require.FileExists(t, writer.DiscardPath())
}

func TestSpoolDiscardPublishesDiscardMarkerWithoutReadyFile(t *testing.T) {
	writer, err := newSpoolWriter(t.TempDir(), "discard")
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameMetadata, []byte("metadata")))

	first, err := writer.Discard()
	require.NoError(t, err)
	second, err := writer.Discard()
	require.NoError(t, err)
	assert.Equal(t, writer.DiscardPath(), first)
	assert.Equal(t, first, second)
	_, err = os.Stat(writer.OpenPath())
	assert.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(writer.ReadyPath())
	assert.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(writer.DiscardPath())
	require.NoError(t, err)
}

func TestSpoolConcurrentAppendSerializesCompleteFrames(t *testing.T) {
	writer, err := newSpoolWriter(t.TempDir(), "concurrent")
	require.NoError(t, err)

	const count = 96
	want := make(map[string]struct{}, count)
	for i := 0; i < count; i++ {
		want[fmt.Sprintf("%03d:%s", i, strings.Repeat(string(rune('a'+i%26)), 2048))] = struct{}{}
	}

	var wg sync.WaitGroup
	errs := make(chan error, count)
	for payload := range want {
		payload := payload
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- writer.AppendString(spoolFrameResponseChunk, payload)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	readyPath, err := writer.Commit()
	require.NoError(t, err)
	got := make(map[string]struct{}, count)
	err = readSpoolFrames(readyPath, func(frame spoolFrame) error {
		assert.Equal(t, spoolFrameResponseChunk, frame.Type)
		got[string(frame.Payload)] = struct{}{}
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func assertSpoolMode(t *testing.T, path string, want fs.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, want, info.Mode().Perm())
}

type spoolShortWriteFile struct {
	*os.File
	remaining int
}

func (f *spoolShortWriteFile) Write(payload []byte) (int, error) {
	if f.remaining <= 0 {
		return f.File.Write(payload)
	}
	written := min(f.remaining, len(payload))
	f.remaining = 0
	return written, nil
}

type spoolSyncFailFile struct {
	*os.File
	err error
}

func (f *spoolSyncFailFile) Sync() error {
	return f.err
}

type spoolSyncCountFile struct {
	*os.File
	syncCalls atomic.Int32
}

func (f *spoolSyncCountFile) Sync() error {
	f.syncCalls.Add(1)
	return f.File.Sync()
}

type spoolCloseCountFile struct {
	*os.File
	closeCalls atomic.Int32
}

type spoolCloseHookFile struct {
	*os.File
	closeCalls atomic.Int32
	close      func() error
}

func (f *spoolCloseHookFile) Close() error {
	f.closeCalls.Add(1)
	return f.close()
}

func (f *spoolCloseCountFile) Close() error {
	f.closeCalls.Add(1)
	return f.File.Close()
}

type spoolEventFile struct {
	*os.File
	onSync  func()
	onClose func()
}

func (f *spoolEventFile) Sync() error {
	if f.onSync != nil {
		f.onSync()
	}
	return f.File.Sync()
}

func (f *spoolEventFile) Close() error {
	if f.onClose != nil {
		f.onClose()
	}
	return f.File.Close()
}

type spoolSyncHookFile struct {
	*os.File
	sync func() error
}

func (f *spoolSyncHookFile) Sync() error {
	return f.sync()
}
