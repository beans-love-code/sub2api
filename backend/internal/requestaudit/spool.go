package requestaudit

import (
	"bufio"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

const (
	spoolBufferSize      = 64 << 10
	spoolFrameHeaderSize = 9
	maxSpoolFrameSize    = int64(1 << 30)
)

var (
	spoolMagicV1             = []byte("AUDSP001")
	spoolMagic               = []byte("AUDSP002")
	errSpoolWriterClosed     = errors.New("request audit spool writer is closed")
	errSpoolWriterDiscarded  = errors.New("request audit spool writer is discarded")
	errSpoolLockBusy         = errors.New("request audit spool file lock is busy")
	errSpoolFrameTooLarge    = errors.New("request audit spool frame is too large")
	errSpoolInvalidFrameSize = errors.New("request audit spool frame size is invalid")
	activeSpoolWriters       sync.Map
)

type spoolFrameType byte

const (
	spoolFrameMetadata spoolFrameType = iota + 1
	spoolFrameRawRequest
	spoolFrameRequestedModel
	spoolFrameSession
	spoolFrameUpstreamAttemptStart
	spoolFrameUpstreamRequest
	spoolFrameUpstreamAttemptResult
	spoolFrameResponseChunk
	spoolFrameUsage
	spoolFrameStreamStatus
	spoolFrameCompletion
	spoolFrameDiscard
)

type spoolFrame struct {
	Type    spoolFrameType
	Payload []byte
}

type spoolFile interface {
	io.Writer
	Sync() error
	Close() error
	Stat() (fs.FileInfo, error)
	Name() string
	Fd() uintptr
}

type spoolFileLock interface {
	Unlock() error
}

type spoolWriterOps struct {
	openFile      func(string, int, fs.FileMode) (spoolFile, error)
	stat          func(string) (fs.FileInfo, error)
	tryLock       func(spoolFile) (spoolFileLock, bool, error)
	rename        func(string, string) error
	remove        func(string) error
	randomSuffix  func() (string, error)
	syncDirectory func(string) error
}

func defaultSpoolWriterOps() spoolWriterOps {
	return spoolWriterOps{
		openFile:      openSpoolFile,
		stat:          os.Lstat,
		tryLock:       tryLockSpoolFile,
		rename:        renameSpoolNoReplace,
		remove:        os.Remove,
		randomSuffix:  spoolRandomSuffix,
		syncDirectory: syncDirectory,
	}
}

type spoolWriter struct {
	mu sync.Mutex

	file    spoolFile
	lock    spoolFileLock
	buffer  *bufio.Writer
	ops     spoolWriterOps
	open    string
	ready   string
	discard string

	closed               bool
	sealed               bool
	published            bool
	committed            bool
	discardPublished     bool
	discardSourceFile    spoolFile
	discardSourceLock    spoolFileLock
	discardSourceGone    bool
	discardRetiredPath   string
	discardRetiredSynced bool
	discarded            bool
	writeErr             error
	commitErr            error
}

func newSpoolWriter(rootDir, requestID string) (*spoolWriter, error) {
	return newSpoolWriterWithOps(rootDir, requestID, defaultSpoolWriterOps())
}

func newSpoolWriterWithOps(rootDir, requestID string, ops spoolWriterOps) (*spoolWriter, error) {
	if ops.openFile == nil || ops.rename == nil {
		return nil, errors.New("request audit spool operations are incomplete")
	}
	if ops.remove == nil {
		ops.remove = os.Remove
	}
	if ops.stat == nil {
		ops.stat = os.Lstat
	}
	if ops.tryLock == nil {
		ops.tryLock = tryLockSpoolFile
	}
	if ops.randomSuffix == nil {
		ops.randomSuffix = spoolRandomSuffix
	}
	if ops.syncDirectory == nil {
		ops.syncDirectory = syncDirectory
	}

	rootDir = strings.TrimSpace(rootDir)
	if rootDir == "" {
		return nil, errors.New("request audit spool root directory is empty")
	}
	absoluteRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return nil, fmt.Errorf("resolve request audit spool root: %w", err)
	}

	spoolDir := filepath.Join(absoluteRoot, ".spool")
	if err := spoolEnsurePrivateDir(absoluteRoot, spoolDir); err != nil {
		return nil, fmt.Errorf("create request audit spool directory: %w", err)
	}
	shardDir := filepath.Join(spoolDir, spoolShard(requestID))
	if err := spoolEnsurePrivateDir(absoluteRoot, shardDir); err != nil {
		return nil, fmt.Errorf("create request audit spool shard: %w", err)
	}

	baseName := spoolSafeBase(requestID)
	var file spoolFile
	var openPath string
	for attempt := 0; attempt < 16; attempt++ {
		suffix, suffixErr := ops.randomSuffix()
		if suffixErr != nil {
			return nil, fmt.Errorf("generate request audit spool name: %w", suffixErr)
		}
		openPath = filepath.Join(shardDir, baseName+"-"+suffix+".open")
		file, err = ops.openFile(openPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
		if err == nil {
			break
		}
		if !errors.Is(err, fs.ErrExist) {
			return nil, fmt.Errorf("create request audit spool: %w", err)
		}
	}
	if file == nil {
		return nil, errors.New("create request audit spool: unique name attempts exhausted")
	}
	lock, busy, lockErr := ops.tryLock(file)
	if busy {
		lockErr = errors.Join(errSpoolLockBusy, lockErr)
	}
	if lockErr != nil {
		cleanupErr := cleanupCreatedSpool(file, lock, openPath, shardDir, ops)
		return nil, errors.Join(fmt.Errorf("lock request audit spool: %w", lockErr), cleanupErr)
	}
	if err := os.Chmod(openPath, 0o640); err != nil {
		cleanupErr := cleanupCreatedSpool(file, lock, openPath, shardDir, ops)
		return nil, errors.Join(fmt.Errorf("set request audit spool permissions: %w", err), cleanupErr)
	}
	if err := ops.syncDirectory(shardDir); err != nil {
		cleanupErr := cleanupCreatedSpool(file, lock, openPath, shardDir, ops)
		return nil, errors.Join(fmt.Errorf("sync request audit spool directory: %w", err), cleanupErr)
	}

	basePath := strings.TrimSuffix(openPath, ".open")
	writer := &spoolWriter{
		file:    file,
		lock:    lock,
		buffer:  bufio.NewWriterSize(file, spoolBufferSize),
		ops:     ops,
		open:    openPath,
		ready:   basePath + ".ready",
		discard: basePath + ".discard",
	}
	activeSpoolWriters.Store(openPath, struct{}{})
	if _, err := writer.buffer.Write(spoolMagic); err != nil {
		activeSpoolWriters.Delete(openPath)
		cleanupErr := cleanupCreatedSpool(file, lock, openPath, shardDir, ops)
		return nil, errors.Join(fmt.Errorf("write request audit spool magic: %w", err), cleanupErr)
	}
	return writer, nil
}

func cleanupCreatedSpool(file spoolFile, lock spoolFileLock, path, directory string, ops spoolWriterOps) error {
	closeErr := closeSpoolFile(file, lock)
	removeErr := ops.remove(path)
	if errors.Is(removeErr, os.ErrNotExist) {
		removeErr = nil
	}
	return errors.Join(closeErr, removeErr, ops.syncDirectory(directory))
}

func closeSpoolFile(file spoolFile, lock spoolFileLock) error {
	if file == nil {
		if lock != nil {
			return lock.Unlock()
		}
		return nil
	}
	closeErr := file.Close()
	if closeErr == nil || lock == nil {
		return closeErr
	}
	return errors.Join(closeErr, lock.Unlock())
}

func (w *spoolWriter) OpenPath() string {
	if w == nil {
		return ""
	}
	return w.open
}

func (w *spoolWriter) ReadyPath() string {
	if w == nil {
		return ""
	}
	return w.ready
}

func (w *spoolWriter) DiscardPath() string {
	if w == nil {
		return ""
	}
	return w.discard
}

func (w *spoolWriter) Append(frameType spoolFrameType, payload []byte) error {
	if w == nil {
		return errors.New("request audit spool writer is nil")
	}
	if int64(len(payload)) > maxSpoolFrameSize {
		return fmt.Errorf("%w: %d exceeds %d bytes", errSpoolFrameTooLarge, len(payload), maxSpoolFrameSize)
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	return w.appendBytesLocked(frameType, payload)
}

func (w *spoolWriter) AppendString(frameType spoolFrameType, payload string) error {
	if w == nil {
		return errors.New("request audit spool writer is nil")
	}
	if int64(len(payload)) > maxSpoolFrameSize {
		return fmt.Errorf("%w: %d exceeds %d bytes", errSpoolFrameTooLarge, len(payload), maxSpoolFrameSize)
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.appendHeaderLocked(frameType, int64(len(payload))); err != nil {
		return err
	}
	if _, err := w.buffer.WriteString(payload); err != nil {
		return w.rememberWriteErrorLocked("write request audit spool frame payload", err)
	}
	hasher := newSpoolFrameChecksum(frameType, int64(len(payload)))
	_, _ = io.WriteString(hasher, payload)
	return w.appendChecksumLocked(hasher.Sum32())
}

func (w *spoolWriter) AppendReader(frameType spoolFrameType, reader io.Reader, size int64) error {
	if w == nil {
		return errors.New("request audit spool writer is nil")
	}
	if size < 0 {
		return fmt.Errorf("%w: %d", errSpoolInvalidFrameSize, size)
	}
	if size > maxSpoolFrameSize {
		return fmt.Errorf("%w: %d exceeds %d bytes", errSpoolFrameTooLarge, size, maxSpoolFrameSize)
	}
	if reader == nil {
		return errors.New("request audit spool frame reader is nil")
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.appendHeaderLocked(frameType, size); err != nil {
		return err
	}
	hasher := newSpoolFrameChecksum(frameType, size)
	written, err := io.CopyN(io.MultiWriter(w.buffer, hasher), reader, size)
	if err != nil {
		return w.rememberWriteErrorLocked(
			fmt.Sprintf("write request audit spool frame payload after %d bytes", written),
			err,
		)
	}
	return w.appendChecksumLocked(hasher.Sum32())
}

func (w *spoolWriter) appendBytesLocked(frameType spoolFrameType, payload []byte) error {
	if err := w.appendHeaderLocked(frameType, int64(len(payload))); err != nil {
		return err
	}
	if _, err := w.buffer.Write(payload); err != nil {
		return w.rememberWriteErrorLocked("write request audit spool frame payload", err)
	}
	hasher := newSpoolFrameChecksum(frameType, int64(len(payload)))
	_, _ = hasher.Write(payload)
	return w.appendChecksumLocked(hasher.Sum32())
}

func (w *spoolWriter) appendChecksumLocked(checksum uint32) error {
	var encoded [4]byte
	binary.BigEndian.PutUint32(encoded[:], checksum)
	if _, err := w.buffer.Write(encoded[:]); err != nil {
		return w.rememberWriteErrorLocked("write request audit spool frame checksum", err)
	}
	return nil
}

func (w *spoolWriter) appendHeaderLocked(frameType spoolFrameType, size int64) error {
	if w.closed || w.sealed || w.committed {
		return errSpoolWriterClosed
	}
	if w.discarded {
		return errSpoolWriterDiscarded
	}
	if w.writeErr != nil {
		return w.writeErr
	}

	header := encodeSpoolFrameHeader(frameType, size)
	if _, err := w.buffer.Write(header[:]); err != nil {
		return w.rememberWriteErrorLocked("write request audit spool frame header", err)
	}
	return nil
}

func encodeSpoolFrameHeader(frameType spoolFrameType, size int64) [spoolFrameHeaderSize]byte {
	var header [spoolFrameHeaderSize]byte
	header[0] = byte(frameType)
	binary.BigEndian.PutUint64(header[1:], uint64(size))
	return header
}

func newSpoolFrameChecksum(frameType spoolFrameType, size int64) hash.Hash32 {
	hasher := crc32.NewIEEE()
	header := encodeSpoolFrameHeader(frameType, size)
	_, _ = hasher.Write(header[:])
	return hasher
}

// Checkpoint makes all frames written so far durable without sealing the
// spool. A fail-closed request uses it immediately before its first upstream
// dispatch, then continues appending response and completion frames normally.
func (w *spoolWriter) Checkpoint() error {
	if w == nil {
		return errors.New("request audit spool writer is nil")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.sealed || w.committed {
		return errSpoolWriterClosed
	}
	if w.discarded {
		return errSpoolWriterDiscarded
	}
	if w.writeErr != nil {
		return w.writeErr
	}
	if err := w.buffer.Flush(); err != nil {
		return w.rememberWriteErrorLocked("flush request audit spool checkpoint", err)
	}
	if err := w.file.Sync(); err != nil {
		return w.rememberWriteErrorLocked("sync request audit spool checkpoint", err)
	}
	return nil
}

func (w *spoolWriter) rememberWriteErrorLocked(operation string, err error) error {
	if w.writeErr == nil {
		w.writeErr = fmt.Errorf("%s: %w", operation, err)
	}
	return w.writeErr
}

func (w *spoolWriter) Commit() (string, error) {
	if w == nil {
		return "", errors.New("request audit spool writer is nil")
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.committed {
		return w.ready, nil
	}
	if w.discarded {
		return "", errSpoolWriterDiscarded
	}
	if w.commitErr != nil {
		return "", w.commitErr
	}
	if w.closed && !w.sealed {
		return "", errSpoolWriterClosed
	}

	if !w.sealed {
		if w.writeErr != nil {
			return "", w.abortCommitLocked(w.writeErr)
		}
		if err := w.buffer.Flush(); err != nil {
			return "", w.abortCommitLocked(fmt.Errorf("flush request audit spool: %w", err))
		}
		if err := w.file.Sync(); err != nil {
			return "", w.abortCommitLocked(fmt.Errorf("sync request audit spool: %w", err))
		}
		w.sealed = true
	}

	if !w.published {
		if err := w.ops.rename(w.open, w.ready); err != nil {
			return "", fmt.Errorf("publish request audit spool: %w", err)
		}
		w.published = true
	}
	if err := w.ops.syncDirectory(filepath.Dir(w.ready)); err != nil {
		return "", fmt.Errorf("sync published request audit spool: %w", err)
	}
	if err := w.closeWriterFileLocked(); err != nil {
		w.commitErr = fmt.Errorf("close request audit spool: %w", err)
		return "", w.commitErr
	}
	w.committed = true
	return w.ready, nil
}

func (w *spoolWriter) abortCommitLocked(commitErr error) error {
	closeErr := w.closeWriterFileLocked()
	w.commitErr = errors.Join(commitErr, closeErr)
	return w.commitErr
}

func (w *spoolWriter) closeWriterFileLocked() error {
	if w.closed {
		return nil
	}
	closeErr := closeSpoolFile(w.file, w.lock)
	w.closed = true
	w.lock = nil
	activeSpoolWriters.Delete(w.open)
	return closeErr
}

func (w *spoolWriter) Close() error {
	if w == nil {
		return nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.committed || w.discarded {
		return nil
	}
	flushErr := w.buffer.Flush()
	closeErr := w.closeWriterFileLocked()
	return errors.Join(flushErr, closeErr)
}

func (w *spoolWriter) Discard() (string, error) {
	if w == nil {
		return "", nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.discarded {
		return w.discard, nil
	}

	sourcePath := w.open
	if w.published || w.committed {
		sourcePath = w.ready
	}
	if err := w.lockDiscardSourceLocked(sourcePath); err != nil {
		return "", err
	}
	if !w.discardPublished {
		if err := w.persistDiscardMarkerLocked(); err != nil {
			return "", err
		}
		w.discardPublished = true
	}
	if err := w.retireDiscardSourceLocked(sourcePath); err != nil {
		return "", err
	}

	closeErr := w.closeDiscardSourceLocked()
	if !w.closed {
		closeErr = errors.Join(closeErr, w.closeWriterFileLocked())
	}
	if closeErr != nil {
		return "", fmt.Errorf("close discarded request audit spool: %w", closeErr)
	}

	if w.discardRetiredPath != "" {
		if err := w.ops.remove(w.discardRetiredPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("remove retired request audit spool: %w", err)
		}
		if err := w.ops.syncDirectory(filepath.Dir(w.discardRetiredPath)); err != nil {
			return "", fmt.Errorf("sync removed retired request audit spool: %w", err)
		}
		w.discardRetiredPath = ""
	}
	w.discarded = true
	return w.discard, nil
}

func (w *spoolWriter) lockDiscardSourceLocked(sourcePath string) error {
	if w.discardSourceGone || !w.closed || w.discardSourceFile != nil {
		return nil
	}
	file, err := w.ops.openFile(sourcePath, os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		w.discardSourceGone = true
		return nil
	}
	if err != nil {
		return fmt.Errorf("open request audit spool for discard: %w", err)
	}
	lock, busy, lockErr := w.ops.tryLock(file)
	if busy {
		lockErr = errors.Join(errSpoolLockBusy, lockErr)
	}
	if lockErr != nil {
		return errors.Join(fmt.Errorf("lock request audit spool for discard: %w", lockErr), closeSpoolFile(file, lock))
	}
	w.discardSourceFile = file
	w.discardSourceLock = lock
	return nil
}

func (w *spoolWriter) closeDiscardSourceLocked() error {
	if w.discardSourceFile == nil && w.discardSourceLock == nil {
		return nil
	}
	err := closeSpoolFile(w.discardSourceFile, w.discardSourceLock)
	w.discardSourceFile = nil
	w.discardSourceLock = nil
	return err
}

func (w *spoolWriter) retireDiscardSourceLocked(sourcePath string) error {
	if !w.discardSourceGone {
		retiredPath, err := moveSpoolToUniqueDeleting(sourcePath, w.ops.rename, w.ops.randomSuffix)
		if errors.Is(err, os.ErrNotExist) {
			w.discardSourceGone = true
			return nil
		}
		if err != nil {
			return fmt.Errorf("retire discarded request audit spool: %w", err)
		}
		w.discardSourceGone = true
		w.discardRetiredPath = retiredPath
	}
	if w.discardRetiredPath != "" && !w.discardRetiredSynced {
		if err := w.ops.syncDirectory(filepath.Dir(w.discardRetiredPath)); err != nil {
			return fmt.Errorf("sync retired request audit spool: %w", err)
		}
		w.discardRetiredSynced = true
	}
	return nil
}

func (w *spoolWriter) persistDiscardMarkerLocked() error {
	directory := filepath.Dir(w.discard)
	exists, err := w.discardMarkerExistsLocked()
	if err != nil {
		return err
	}
	if exists {
		return w.ops.syncDirectory(directory)
	}

	var marker spoolFile
	var temporaryPath string
	for attempt := 0; attempt < 16; attempt++ {
		suffix, err := w.ops.randomSuffix()
		if err != nil {
			return fmt.Errorf("generate request audit discard marker name: %w", err)
		}
		temporaryPath = fmt.Sprintf("%s-discard-%s.tmp", spoolBase(w.discard), suffix)
		marker, err = w.ops.openFile(temporaryPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
		if err == nil {
			break
		}
		if !errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("create temporary request audit discard marker: %w", err)
		}
	}
	if marker == nil {
		return errors.New("create temporary request audit discard marker: unique name attempts exhausted")
	}
	markerLock, busy, lockErr := w.ops.tryLock(marker)
	if busy {
		lockErr = errors.Join(errSpoolLockBusy, lockErr)
	}
	if lockErr != nil {
		cleanupErr := w.cleanupDiscardMarkerTempLocked(temporaryPath)
		closeErr := closeSpoolFile(marker, markerLock)
		return errors.Join(fmt.Errorf("lock temporary request audit discard marker: %w", lockErr), cleanupErr, closeErr)
	}
	if syncErr := marker.Sync(); syncErr != nil {
		cleanupErr := w.cleanupDiscardMarkerTempLocked(temporaryPath)
		closeErr := closeSpoolFile(marker, markerLock)
		return errors.Join(fmt.Errorf("persist temporary request audit discard marker: %w", syncErr), cleanupErr, closeErr)
	}
	if err := w.ops.rename(temporaryPath, w.discard); err != nil {
		cleanupErr := w.cleanupDiscardMarkerTempLocked(temporaryPath)
		closeErr := closeSpoolFile(marker, markerLock)
		if errors.Is(err, fs.ErrExist) {
			exists, markerErr := w.discardMarkerExistsLocked()
			if markerErr == nil && !exists {
				markerErr = os.ErrNotExist
			}
			return errors.Join(cleanupErr, closeErr, markerErr, w.ops.syncDirectory(directory))
		}
		return errors.Join(fmt.Errorf("publish request audit discard marker: %w", err), cleanupErr, closeErr)
	}
	syncErr := w.ops.syncDirectory(directory)
	closeErr := closeSpoolFile(marker, markerLock)
	if err := errors.Join(syncErr, closeErr); err != nil {
		return fmt.Errorf("finish request audit discard marker publish: %w", err)
	}
	return nil
}

func (w *spoolWriter) discardMarkerExistsLocked() (exists bool, resultErr error) {
	file, err := w.ops.openFile(w.discard, os.O_RDONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("open existing request audit discard marker: %w", err)
	}
	defer func() {
		resultErr = errors.Join(resultErr, file.Close())
	}()
	if err := verifyOpenedSpoolPath(file, w.discard, w.ops.stat); err != nil {
		return false, fmt.Errorf("verify existing request audit discard marker: %w", err)
	}
	return true, nil
}

func verifyOpenedSpoolPath(file spoolFile, path string, stat func(string) (fs.FileInfo, error)) error {
	fileInfo, err := file.Stat()
	if err != nil {
		return err
	}
	pathInfo, err := stat(path)
	if err != nil {
		return err
	}
	if pathInfo.Mode()&os.ModeSymlink != 0 || !pathInfo.Mode().IsRegular() || !os.SameFile(fileInfo, pathInfo) {
		return ErrUnsafeFilePath
	}
	return nil
}

func (w *spoolWriter) cleanupDiscardMarkerTempLocked(path string) error {
	removeErr := w.ops.remove(path)
	if errors.Is(removeErr, os.ErrNotExist) {
		removeErr = nil
	}
	if removeErr != nil {
		return removeErr
	}
	return w.ops.syncDirectory(filepath.Dir(path))
}

func spoolShard(requestID string) string {
	hash := sha256.Sum256([]byte(requestID))
	return fmt.Sprintf("%02x", hash[0])
}

func spoolSafeBase(requestID string) string {
	requestID = strings.TrimSpace(requestID)
	var builder strings.Builder
	builder.Grow(min(len(requestID), 80))
	lastSeparator := false
	for _, char := range requestID {
		isSafe := char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || char == '-' || char == '_'
		if isSafe {
			builder.WriteRune(char)
			lastSeparator = false
		} else if !lastSeparator && builder.Len() > 0 {
			builder.WriteByte('_')
			lastSeparator = true
		}
		if builder.Len() >= 80 {
			break
		}
	}
	base := strings.Trim(builder.String(), "_-")
	if base == "" {
		return "audit"
	}
	return base
}

func spoolRandomSuffix() (string, error) {
	var random [8]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", random[:]), nil
}

func moveSpoolToUniqueQuarantine(
	path string,
	renameNoReplace func(string, string) error,
	randomSuffix func() (string, error),
) (string, error) {
	return moveSpoolToUniqueState(path, ".quarantine", renameNoReplace, randomSuffix)
}

func moveSpoolToUniqueDeleting(
	path string,
	renameNoReplace func(string, string) error,
	randomSuffix func() (string, error),
) (string, error) {
	return moveSpoolToUniqueState(path, ".deleting", renameNoReplace, randomSuffix)
}

func moveSpoolToUniqueState(
	path, targetExtension string,
	renameNoReplace func(string, string) error,
	randomSuffix func() (string, error),
) (string, error) {
	state := strings.TrimPrefix(filepath.Ext(path), ".")
	for attempt := 0; attempt < 16; attempt++ {
		suffix, err := randomSuffix()
		if err != nil {
			return "", fmt.Errorf("generate request audit quarantine name: %w", err)
		}
		target := fmt.Sprintf("%s-%s-%s%s", spoolBase(path), state, suffix, targetExtension)
		if err := renameNoReplace(path, target); err == nil {
			return target, nil
		} else if !errors.Is(err, fs.ErrExist) {
			return "", fmt.Errorf("move request audit spool to unique %s state: %w", targetExtension, err)
		}
	}
	return "", fmt.Errorf("move request audit spool to unique %s state: unique name attempts exhausted", targetExtension)
}

func spoolEnsurePrivateDir(root, path string) error {
	absoluteRoot, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	absolutePath, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	if err := ensurePathWithin(absoluteRoot, absolutePath); err != nil {
		return ErrUnsafeFilePath
	}
	if err := os.MkdirAll(absoluteRoot, 0o750); err != nil {
		return err
	}
	rootInfo, err := os.Lstat(absoluteRoot)
	if err != nil {
		return err
	}
	if rootInfo.Mode()&os.ModeSymlink != 0 || !rootInfo.IsDir() {
		return ErrUnsafeFilePath
	}
	relative, err := filepath.Rel(absoluteRoot, absolutePath)
	if err != nil {
		return err
	}
	current := absoluteRoot
	for _, segment := range strings.Split(relative, string(filepath.Separator)) {
		if segment == "" || segment == "." {
			continue
		}
		current = filepath.Join(current, segment)
		info, statErr := os.Lstat(current)
		if errors.Is(statErr, os.ErrNotExist) {
			if err := os.Mkdir(current, 0o750); err != nil {
				if !errors.Is(err, os.ErrExist) {
					return err
				}
			}
			info, statErr = os.Lstat(current)
		}
		if statErr != nil {
			return statErr
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return ErrUnsafeFilePath
		}
		if err := os.Chmod(current, 0o750); err != nil {
			return err
		}
	}
	return nil
}

func isActiveSpoolWriter(path string) bool {
	_, active := activeSpoolWriters.Load(path)
	return active
}

type spoolCorruptionError struct {
	Offset int64
	Err    error
}

func (e *spoolCorruptionError) Error() string {
	return fmt.Sprintf("request audit spool is corrupt at offset %d: %v", e.Offset, e.Err)
}

func (e *spoolCorruptionError) Unwrap() error {
	return e.Err
}

type spoolTailError struct {
	Offset int64
	Err    error
}

func (e *spoolTailError) Error() string {
	return fmt.Sprintf("request audit spool has an incomplete tail at offset %d: %v", e.Offset, e.Err)
}

func (e *spoolTailError) Unwrap() error {
	return e.Err
}

type spoolScanResult struct {
	Checksummed    bool
	LastGoodOffset int64
	HasMetadata    bool
	HasCompletion  bool
}

type spoolPayloadLimits struct {
	captured int64
	control  int64
}

func (l spoolPayloadLimits) forFrame(frameType spoolFrameType) int64 {
	switch frameType {
	case spoolFrameRawRequest, spoolFrameUpstreamRequest, spoolFrameResponseChunk:
		return l.captured
	default:
		return l.control
	}
}

func readSpoolFrames(path string, visit func(spoolFrame) error) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	_, err = scanSpoolFrames(file, visit, spoolPayloadLimits{
		captured: maxSpoolFrameSize,
		control:  maxSpoolFrameSize,
	})
	return err
}

func scanSpoolFrames(reader io.ReadSeeker, visit func(spoolFrame) error, payloadLimits spoolPayloadLimits) (spoolScanResult, error) {
	var result spoolScanResult
	size, err := reader.Seek(0, io.SeekEnd)
	if err != nil {
		return result, fmt.Errorf("seek request audit spool end: %w", err)
	}
	if _, err := reader.Seek(0, io.SeekStart); err != nil {
		return result, fmt.Errorf("seek request audit spool start: %w", err)
	}
	if size < int64(len(spoolMagic)) {
		return result, &spoolCorruptionError{Offset: 0, Err: io.ErrUnexpectedEOF}
	}

	magic := make([]byte, len(spoolMagic))
	if _, err := io.ReadFull(reader, magic); err != nil {
		return result, &spoolCorruptionError{Offset: 0, Err: err}
	}
	switch string(magic) {
	case string(spoolMagic):
		result.Checksummed = true
	case string(spoolMagicV1):
	default:
		return result, &spoolCorruptionError{Offset: 0, Err: errors.New("unknown request audit spool version")}
	}

	offset := int64(len(spoolMagic))
	result.LastGoodOffset = offset
	var header [spoolFrameHeaderSize]byte
	for {
		remaining := size - offset
		if remaining == 0 {
			return result, nil
		}
		if remaining < spoolFrameHeaderSize {
			return result, &spoolTailError{Offset: offset, Err: io.ErrUnexpectedEOF}
		}
		if _, err := io.ReadFull(reader, header[:]); err != nil {
			return result, &spoolCorruptionError{Offset: offset, Err: err}
		}
		length := binary.BigEndian.Uint64(header[1:])
		if length > uint64(maxSpoolFrameSize) {
			return result, &spoolCorruptionError{
				Offset: offset,
				Err:    fmt.Errorf("frame length %d exceeds %d bytes", length, maxSpoolFrameSize),
			}
		}
		checksumSize := int64(0)
		if result.Checksummed {
			checksumSize = 4
		}
		frameSize := int64(spoolFrameHeaderSize) + int64(length) + checksumSize
		if frameSize > remaining {
			return result, &spoolTailError{Offset: offset, Err: io.ErrUnexpectedEOF}
		}
		frameType := spoolFrameType(header[0])
		if frameType < spoolFrameMetadata || frameType > spoolFrameDiscard {
			return result, &spoolCorruptionError{
				Offset: offset,
				Err:    fmt.Errorf("unknown request audit spool frame type %d", frameType),
			}
		}
		payloadLimit := payloadLimits.forFrame(frameType)
		if visit != nil && payloadLimit > 0 && length > uint64(payloadLimit) {
			return result, &spoolCorruptionError{
				Offset: offset,
				Err:    fmt.Errorf("%w: frame length %d exceeds visitor limit %d", errSpoolFrameTooLarge, length, payloadLimit),
			}
		}

		var payload []byte
		var hasher hash.Hash32
		if result.Checksummed {
			hasher = newSpoolFrameChecksum(frameType, int64(length))
		}
		if visit != nil {
			payload = make([]byte, int(length))
			if _, err := io.ReadFull(reader, payload); err != nil {
				return result, &spoolCorruptionError{Offset: offset, Err: err}
			}
			if hasher != nil {
				_, _ = hasher.Write(payload)
			}
		} else {
			writer := io.Writer(io.Discard)
			if hasher != nil {
				writer = hasher
			}
			if _, err := io.CopyN(writer, reader, int64(length)); err != nil {
				return result, &spoolCorruptionError{Offset: offset, Err: err}
			}
		}
		if result.Checksummed {
			var encodedChecksum [4]byte
			if _, err := io.ReadFull(reader, encodedChecksum[:]); err != nil {
				return result, &spoolCorruptionError{Offset: offset, Err: err}
			}
			want := binary.BigEndian.Uint32(encodedChecksum[:])
			if got := hasher.Sum32(); got != want {
				return result, &spoolCorruptionError{Offset: offset, Err: fmt.Errorf("frame checksum mismatch: got %08x, want %08x", got, want)}
			}
		}

		switch frameType {
		case spoolFrameMetadata:
			result.HasMetadata = true
		case spoolFrameCompletion:
			result.HasCompletion = true
		}
		result.LastGoodOffset = offset + frameSize
		if visit != nil {
			if err := visit(spoolFrame{Type: frameType, Payload: payload}); err != nil {
				return result, err
			}
		}
		offset = result.LastGoodOffset
	}
}
