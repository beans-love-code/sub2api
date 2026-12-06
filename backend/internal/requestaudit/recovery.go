package requestaudit

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type RecoveryOptions struct {
	RootDir        string
	StaleOpenAfter time.Duration
	Now            func() time.Time
}

type recoveryFile interface {
	spoolFile
	io.Reader
	io.Seeker
	Stat() (fs.FileInfo, error)
	Truncate(int64) error
}

type recoveryOps struct {
	openFile        func(string, int, fs.FileMode) (recoveryFile, error)
	stat            func(string) (fs.FileInfo, error)
	entryInfo       func(fs.DirEntry) (fs.FileInfo, error)
	tryLock         func(spoolFile) (spoolFileLock, bool, error)
	renameNoReplace func(string, string) error
	remove          func(string) error
	randomSuffix    func() (string, error)
	syncDirectory   func(string) error
	warn            func(string, ...any)
}

func defaultRecoveryOps() recoveryOps {
	return recoveryOps{
		openFile:        openRecoveryFile,
		stat:            os.Lstat,
		entryInfo:       func(entry fs.DirEntry) (fs.FileInfo, error) { return entry.Info() },
		tryLock:         tryLockSpoolFile,
		renameNoReplace: renameSpoolNoReplace,
		remove:          os.Remove,
		randomSuffix:    spoolRandomSuffix,
		syncDirectory:   syncDirectory,
		warn:            slog.Warn,
	}
}

func openRecoveryFile(path string, flag int, perm fs.FileMode) (recoveryFile, error) {
	file, err := openSpoolFile(path, flag, perm)
	if err != nil {
		return nil, err
	}
	recovery, ok := file.(recoveryFile)
	if !ok {
		closeErr := file.Close()
		return nil, errors.Join(errors.New("request audit spool file does not support recovery"), closeErr)
	}
	return recovery, nil
}

type Recovery struct {
	spoolDir       string
	staleOpenAfter time.Duration
	now            func() time.Time
	ops            recoveryOps
}

type recoverySpoolGroup struct {
	base     string
	paths    map[string]string
	openInfo fs.FileInfo
}

func NewRecovery(options RecoveryOptions) *Recovery {
	return newRecoveryWithOps(options, defaultRecoveryOps())
}

func newRecoveryWithOps(options RecoveryOptions, ops recoveryOps) *Recovery {
	root := strings.TrimSpace(options.RootDir)
	if absolute, err := filepath.Abs(root); err == nil {
		root = absolute
	}
	if options.StaleOpenAfter <= 0 {
		options.StaleOpenAfter = 5 * time.Minute
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	defaults := defaultRecoveryOps()
	if ops.openFile == nil {
		ops.openFile = defaults.openFile
	}
	if ops.stat == nil {
		ops.stat = defaults.stat
	}
	if ops.entryInfo == nil {
		ops.entryInfo = defaults.entryInfo
	}
	if ops.tryLock == nil {
		ops.tryLock = defaults.tryLock
	}
	if ops.renameNoReplace == nil {
		ops.renameNoReplace = defaults.renameNoReplace
	}
	if ops.remove == nil {
		ops.remove = defaults.remove
	}
	if ops.randomSuffix == nil {
		ops.randomSuffix = defaults.randomSuffix
	}
	if ops.syncDirectory == nil {
		ops.syncDirectory = defaults.syncDirectory
	}
	if ops.warn == nil {
		ops.warn = defaults.warn
	}
	return &Recovery{
		spoolDir:       filepath.Join(root, ".spool"),
		staleOpenAfter: options.StaleOpenAfter,
		now:            options.Now,
		ops:            ops,
	}
}

func (r *Recovery) Scan(ctx context.Context) ([]string, error) {
	if r == nil {
		return nil, nil
	}
	jobs := make([]string, 0)
	err := r.ScanEach(ctx, func(path string) error {
		jobs = append(jobs, path)
		return nil
	})
	sort.Strings(jobs)
	return jobs, err
}

func (r *Recovery) ScanEach(ctx context.Context, visit func(string) error) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if visit == nil {
		visit = func(string) error { return nil }
	}

	return filepath.WalkDir(r.spoolDir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, os.ErrNotExist) && path == r.spoolDir {
				return nil
			}
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !entry.IsDir() {
			return nil
		}
		return r.scanRecoveryDirectory(ctx, path, visit)
	})
}

func (r *Recovery) scanRecoveryDirectory(ctx context.Context, directory string, visit func(string) error) error {
	entries, err := os.ReadDir(directory)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	temporaryBases := make(map[string]struct{})
	pendingTemporaryBases := make(map[string]struct{})
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		path := filepath.Join(directory, entry.Name())
		if base, ok := parseDiscardMarkerTemp(path); ok {
			temporaryBases[base] = struct{}{}
			recoveredBase, settled, recoveryErr := r.recoverTemporaryDiscardMarker(path)
			if recoveryErr != nil {
				r.ops.warn("request audit temporary discard marker recovery failed", "path", path, "base", recoveredBase, "error", recoveryErr)
			}
			if recoveryErr != nil || !settled {
				// Any unresolved matching entry, including an unsafe symlink or
				// non-regular file, freezes only its own base for this scan.
				pendingTemporaryBases[base] = struct{}{}
			}
			continue
		}
		if filepath.Ext(path) == ".deleting" {
			r.cleanupDeletingBestEffort(path)
		}
	}

	temporaryBaseList := make([]string, 0, len(temporaryBases))
	for base := range temporaryBases {
		temporaryBaseList = append(temporaryBaseList, base)
	}
	sort.Strings(temporaryBaseList)
	discardedTemporaryBases := make(map[string]struct{})
	for _, base := range temporaryBaseList {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, pending := pendingTemporaryBases[base]; pending {
			continue
		}
		hasMarker, markerErr := r.discardMarkerExists(base)
		if markerErr != nil {
			return markerErr
		}
		if !hasMarker {
			continue
		}
		retiredPaths, _, cleanupErr := r.cleanupDiscardGroup(base)
		for _, path := range retiredPaths {
			r.cleanupDeletingBestEffort(path)
		}
		if cleanupErr != nil {
			return cleanupErr
		}
		discardedTemporaryBases[base] = struct{}{}
	}

	var currentGroup *recoverySpoolGroup
	persistedDirectorySynced := false
	processCurrent := func() error {
		if currentGroup == nil {
			return nil
		}
		return r.processRecoveryGroup(ctx, currentGroup, &persistedDirectorySynced, visit)
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		path := filepath.Join(directory, entry.Name())
		extension := filepath.Ext(path)
		switch extension {
		case ".discard", ".ready", ".failed", ".processing", ".open", ".quarantine":
		default:
			continue
		}
		base := spoolBase(path)
		if _, pending := pendingTemporaryBases[base]; pending {
			continue
		}
		if _, discarded := discardedTemporaryBases[base]; discarded {
			continue
		}
		if currentGroup != nil && currentGroup.base != base {
			if err := processCurrent(); err != nil {
				return err
			}
			currentGroup = nil
		}
		if currentGroup == nil {
			currentGroup = &recoverySpoolGroup{base: base, paths: make(map[string]string)}
		}
		currentGroup.paths[extension] = path
		if extension == ".open" {
			info, infoErr := r.ops.entryInfo(entry)
			if infoErr != nil {
				if errors.Is(infoErr, fs.ErrNotExist) {
					delete(currentGroup.paths, extension)
					continue
				}
				return infoErr
			}
			currentGroup.openInfo = info
		}
	}
	return processCurrent()
}

func (r *Recovery) cleanupDeletingBestEffort(path string) {
	if _, err := r.cleanupDeletingSpool(path); err != nil {
		r.ops.warn("request audit deleting cleanup failed", "path", path, "error", err)
	}
}

func (r *Recovery) processRecoveryGroup(
	ctx context.Context,
	group *recoverySpoolGroup,
	persistedDirectorySynced *bool,
	visit func(string) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	hasMarker, err := r.discardMarkerExists(group.base)
	if err != nil {
		return err
	}
	if hasMarker {
		retiredPaths, _, cleanupErr := r.cleanupDiscardGroup(group.base)
		for _, path := range retiredPaths {
			r.cleanupDeletingBestEffort(path)
		}
		return cleanupErr
	}
	if groupHasPersistedRecoveryState(group) && !*persistedDirectorySynced {
		if err := r.ops.syncDirectory(filepath.Dir(group.base)); err != nil {
			return fmt.Errorf("sync persisted request audit spool state: %w", err)
		}
		*persistedDirectorySynced = true
	}
	primaryState, primaryPath, available, err := r.resolveActiveStateConflict(group)
	if err != nil || !available {
		return err
	}
	job := ""
	switch primaryState {
	case ".ready", ".failed":
		job = primaryPath
	case ".processing":
		job, err = r.recoverProcessing(primaryPath)
	case ".open":
		if group.openInfo == nil || r.now().Sub(group.openInfo.ModTime()) < r.staleOpenAfter {
			return nil
		}
		job, err = r.recoverStaleOpen(primaryPath)
	}
	if err != nil || job == "" {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return visit(job)
}

func groupHasPersistedRecoveryState(group *recoverySpoolGroup) bool {
	if group == nil {
		return false
	}
	return group.paths[".ready"] != "" || group.paths[".failed"] != "" || group.paths[".quarantine"] != ""
}

var recoveryStatePriority = []string{".ready", ".failed", ".processing", ".open"}

type lockedRecoveryState struct {
	state string
	path  string
	file  recoveryFile
	lock  spoolFileLock
	info  fs.FileInfo
}

func (r *Recovery) resolveActiveStateConflict(group *recoverySpoolGroup) (primaryState, primaryPath string, available bool, resultErr error) {
	states := make([]lockedRecoveryState, 0, len(recoveryStatePriority))
	for _, state := range recoveryStatePriority {
		if path := group.paths[state]; path != "" {
			states = append(states, lockedRecoveryState{state: state, path: path})
		}
	}
	if len(states) == 0 {
		return "", "", true, nil
	}
	if len(states) == 1 {
		return states[0].state, states[0].path, true, nil
	}

	defer func() {
		for index := len(states) - 1; index >= 0; index-- {
			resultErr = errors.Join(resultErr, closeSpoolFile(states[index].file, states[index].lock))
		}
	}()

	for index := range states {
		state := &states[index]
		file, err := r.ops.openFile(state.path, os.O_RDWR, 0)
		if errors.Is(err, os.ErrNotExist) {
			return "", "", false, nil
		}
		if err != nil {
			return "", "", false, fmt.Errorf("open conflicting request audit spool: %w", err)
		}
		state.file = file
		state.info, err = file.Stat()
		if err != nil {
			return "", "", false, fmt.Errorf("stat conflicting request audit spool: %w", err)
		}

		sharesLockedFile := false
		for previous := 0; previous < index; previous++ {
			if os.SameFile(state.info, states[previous].info) {
				sharesLockedFile = true
				break
			}
		}
		if !sharesLockedFile {
			lock, busy, lockErr := r.ops.tryLock(file)
			if busy {
				return "", "", false, nil
			}
			if lockErr != nil {
				return "", "", false, fmt.Errorf("lock conflicting request audit spool: %w", lockErr)
			}
			state.lock = lock
		}

		pathInfo, err := r.ops.stat(state.path)
		if errors.Is(err, os.ErrNotExist) {
			return "", "", false, nil
		}
		if err != nil {
			return "", "", false, fmt.Errorf("restat conflicting request audit spool: %w", err)
		}
		if !os.SameFile(state.info, pathInfo) {
			return "", "", false, nil
		}
	}

	primary := states[0]
	for _, state := range states[1:] {
		if os.SameFile(primary.info, state.info) {
			if err := r.ops.remove(state.path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return "", "", false, fmt.Errorf("remove duplicate request audit spool state: %w", err)
			}
			continue
		}
		if _, err := r.moveLockedSpoolToUniqueQuarantine(state.path); err != nil {
			return "", "", false, err
		}
	}
	if err := r.ops.syncDirectory(filepath.Dir(group.base)); err != nil {
		return "", "", false, fmt.Errorf("sync resolved request audit spool conflict: %w", err)
	}
	return primary.state, primary.path, true, nil
}

func (r *Recovery) recoverProcessing(path string) (readyPath string, resultErr error) {
	file, err := r.ops.openFile(path, os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("open processing request audit spool: %w", err)
	}
	var lock spoolFileLock
	defer func() {
		resultErr = errors.Join(resultErr, closeSpoolFile(file, lock))
	}()

	lock, busy, err := r.ops.tryLock(file)
	if busy {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("lock processing request audit spool: %w", err)
	}
	fileInfo, err := file.Stat()
	if err != nil {
		return "", fmt.Errorf("stat locked processing request audit spool: %w", err)
	}
	pathInfo, err := r.ops.stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("restat processing request audit spool: %w", err)
	}
	if !os.SameFile(fileInfo, pathInfo) {
		return "", nil
	}
	ready := spoolBase(path) + ".ready"
	if _, err := r.ops.stat(ready); err == nil {
		quarantine, err := r.moveLockedSpoolToUniqueQuarantine(path)
		if err != nil {
			return "", err
		}
		if err := r.ops.syncDirectory(filepath.Dir(quarantine)); err != nil {
			return "", err
		}
		return ready, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if err := r.ops.renameNoReplace(path, ready); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return "", nil
		}
		return "", err
	}
	if err := r.ops.syncDirectory(filepath.Dir(ready)); err != nil {
		return "", err
	}
	return ready, nil
}

func (r *Recovery) discardMarkerExists(base string) (bool, error) {
	marker := base + ".discard"
	file, err := r.ops.openFile(marker, os.O_RDONLY, 0)
	if err == nil {
		verifyErr := verifyOpenedSpoolPath(file, marker, r.ops.stat)
		closeErr := file.Close()
		if err := errors.Join(verifyErr, closeErr); err != nil {
			return false, fmt.Errorf("verify request audit discard marker: %w", err)
		}
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, fmt.Errorf("open request audit discard marker: %w", err)
}

func parseDiscardMarkerTemp(path string) (string, bool) {
	name := filepath.Base(path)
	if !strings.HasSuffix(name, ".tmp") {
		return "", false
	}
	stem := strings.TrimSuffix(name, ".tmp")
	markerIndex := strings.LastIndex(stem, "-discard-")
	if markerIndex <= 0 {
		return "", false
	}
	suffix := stem[markerIndex+len("-discard-"):]
	if len(suffix) != 16 {
		return "", false
	}
	for index := range suffix {
		char := suffix[index]
		if char < '0' || char > '9' {
			if char < 'a' || char > 'f' {
				return "", false
			}
		}
	}
	directoryPrefix := strings.TrimSuffix(path, name)
	return directoryPrefix + stem[:markerIndex], true
}

func isDiscardMarkerTemp(path string) bool {
	_, ok := parseDiscardMarkerTemp(path)
	return ok
}

func (r *Recovery) recoverTemporaryDiscardMarker(path string) (base string, settled bool, resultErr error) {
	base, ok := parseDiscardMarkerTemp(path)
	if !ok {
		return "", false, nil
	}
	file, err := r.ops.openFile(path, os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return base, false, nil
	}
	if err != nil {
		return base, false, fmt.Errorf("open temporary request audit discard marker: %w", err)
	}
	var lock spoolFileLock
	defer func() {
		resultErr = errors.Join(resultErr, closeSpoolFile(file, lock))
	}()
	lock, busy, err := r.ops.tryLock(file)
	if busy {
		return base, false, nil
	}
	if err != nil {
		return base, false, fmt.Errorf("lock temporary request audit discard marker: %w", err)
	}
	if err := verifyOpenedSpoolPath(file, path, r.ops.stat); err != nil {
		return base, false, fmt.Errorf("verify temporary request audit discard marker: %w", err)
	}
	fileInfo, err := file.Stat()
	if err != nil {
		return base, false, fmt.Errorf("stat temporary request audit discard marker: %w", err)
	}
	if r.now().Sub(fileInfo.ModTime()) < r.staleOpenAfter {
		return base, false, nil
	}
	marker := base + ".discard"
	if err := r.ops.renameNoReplace(path, marker); err == nil {
		if err := r.ops.syncDirectory(filepath.Dir(marker)); err != nil {
			return base, false, fmt.Errorf("sync promoted request audit discard marker: %w", err)
		}
		return base, true, nil
	} else if !errors.Is(err, fs.ErrExist) {
		return base, false, fmt.Errorf("promote temporary request audit discard marker: %w", err)
	}
	hasMarker, err := r.discardMarkerExists(base)
	if err != nil {
		return base, false, err
	}
	if !hasMarker {
		return base, false, errors.New("request audit discard marker disappeared during temporary marker promotion")
	}
	if err := r.ops.remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return base, false, fmt.Errorf("remove duplicate temporary request audit discard marker: %w", err)
	}
	if err := r.ops.syncDirectory(filepath.Dir(path)); err != nil {
		return base, false, fmt.Errorf("sync removed duplicate temporary request audit discard marker: %w", err)
	}
	return base, true, nil
}

func (r *Recovery) cleanupDiscardGroup(base string) (retiredPaths []string, complete bool, resultErr error) {
	directory := filepath.Dir(base)
	if err := r.ops.syncDirectory(directory); err != nil {
		return nil, false, fmt.Errorf("sync request audit discard marker before source retirement: %w", err)
	}
	for _, extension := range []string{".open", ".ready", ".failed", ".processing"} {
		path := base + extension
		file, err := r.ops.openFile(path, os.O_RDWR, 0)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return retiredPaths, false, fmt.Errorf("open discarded request audit spool: %w", err)
		}
		lock, busy, lockErr := r.ops.tryLock(file)
		if busy {
			return retiredPaths, false, closeSpoolFile(file, lock)
		}
		if lockErr != nil {
			return retiredPaths, false, errors.Join(fmt.Errorf("lock discarded request audit spool: %w", lockErr), closeSpoolFile(file, lock))
		}
		fileInfo, statErr := file.Stat()
		if statErr != nil {
			return retiredPaths, false, errors.Join(fmt.Errorf("stat discarded request audit spool: %w", statErr), closeSpoolFile(file, lock))
		}
		pathInfo, statErr := r.ops.stat(path)
		if errors.Is(statErr, os.ErrNotExist) {
			return retiredPaths, false, closeSpoolFile(file, lock)
		}
		if statErr != nil {
			return retiredPaths, false, errors.Join(fmt.Errorf("restat discarded request audit spool: %w", statErr), closeSpoolFile(file, lock))
		}
		if !os.SameFile(fileInfo, pathInfo) {
			return retiredPaths, false, closeSpoolFile(file, lock)
		}
		retiredPath, retireErr := r.moveLockedSpoolToUniqueDeleting(path)
		if retireErr == nil {
			retiredPaths = append(retiredPaths, retiredPath)
			retireErr = r.ops.syncDirectory(directory)
		}
		closeErr := closeSpoolFile(file, lock)
		if err := errors.Join(retireErr, closeErr); err != nil {
			return retiredPaths, false, fmt.Errorf("retire discarded request audit spool: %w", err)
		}
	}

	// This makes every active-name retirement durable before the marker can
	// disappear. Any remaining .deleting name is never eligible for indexing.
	if err := r.ops.syncDirectory(directory); err != nil {
		return retiredPaths, false, fmt.Errorf("sync discarded request audit spool directory: %w", err)
	}
	marker := base + ".discard"
	if err := r.ops.remove(marker); err != nil && !errors.Is(err, os.ErrNotExist) {
		return retiredPaths, false, fmt.Errorf("remove request audit discard marker: %w", err)
	}
	if err := r.ops.syncDirectory(directory); err != nil {
		return retiredPaths, false, fmt.Errorf("sync removed request audit discard marker: %w", err)
	}
	return retiredPaths, true, nil
}

func (r *Recovery) cleanupDeletingSpool(path string) (complete bool, resultErr error) {
	file, err := r.ops.openFile(path, os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("open deleting request audit spool: %w", err)
	}
	var lock spoolFileLock
	defer func() {
		resultErr = errors.Join(resultErr, closeSpoolFile(file, lock))
	}()
	lock, busy, err := r.ops.tryLock(file)
	if busy {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("lock deleting request audit spool: %w", err)
	}
	fileInfo, err := file.Stat()
	if err != nil {
		return false, fmt.Errorf("stat deleting request audit spool: %w", err)
	}
	pathInfo, err := r.ops.stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("restat deleting request audit spool: %w", err)
	}
	if !os.SameFile(fileInfo, pathInfo) {
		return false, nil
	}
	if err := r.ops.remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("remove deleting request audit spool: %w", err)
	}
	if err := r.ops.syncDirectory(filepath.Dir(path)); err != nil {
		return false, fmt.Errorf("sync removed deleting request audit spool: %w", err)
	}
	return true, nil
}

func (r *Recovery) recoverStaleOpen(path string) (job string, resultErr error) {
	file, err := r.ops.openFile(path, os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("open stale request audit spool: %w", err)
	}
	var lock spoolFileLock
	defer func() {
		resultErr = errors.Join(resultErr, closeSpoolFile(file, lock))
	}()

	lock, busy, err := r.ops.tryLock(file)
	if busy {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("lock stale request audit spool: %w", err)
	}
	fileInfo, err := file.Stat()
	if err != nil {
		return "", fmt.Errorf("stat locked stale request audit spool: %w", err)
	}
	pathInfo, err := r.ops.stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("restat stale request audit spool: %w", err)
	}
	if !os.SameFile(fileInfo, pathInfo) {
		return "", nil
	}
	fileInfo, err = file.Stat()
	if err != nil {
		return "", fmt.Errorf("restat locked stale request audit spool: %w", err)
	}
	hasMarker, err := r.discardMarkerExists(spoolBase(path))
	if err != nil {
		return "", err
	}
	if hasMarker {
		return "", nil
	}
	if r.now().Sub(fileInfo.ModTime()) < r.staleOpenAfter {
		return "", nil
	}

	scan, scanErr := scanSpoolFrames(file, nil, spoolPayloadLimits{})
	modified := false
	if scanErr != nil {
		var tail *spoolTailError
		if errors.As(scanErr, &tail) {
			if err := file.Truncate(scan.LastGoodOffset); err != nil {
				return "", fmt.Errorf("truncate incomplete request audit spool tail: %w", err)
			}
			if _, err := file.Seek(scan.LastGoodOffset, io.SeekStart); err != nil {
				return "", fmt.Errorf("seek repaired request audit spool tail: %w", err)
			}
			modified = true
		} else {
			var corruption *spoolCorruptionError
			if !errors.As(scanErr, &corruption) {
				return "", scanErr
			}
			return r.quarantineLockedSpool(path)
		}
	}
	if !scan.HasMetadata {
		if modified {
			if err := file.Sync(); err != nil {
				return "", fmt.Errorf("sync repaired request audit spool: %w", err)
			}
		}
		return r.quarantineLockedSpool(path)
	}
	if !scan.HasCompletion {
		if err := appendInterruptedCompletion(file, scan.Checksummed); err != nil {
			return "", err
		}
		modified = true
	}
	if err := file.Sync(); err != nil {
		return "", fmt.Errorf("sync recovered request audit spool: %w", err)
	}
	ready := strings.TrimSuffix(path, ".open") + ".ready"
	if err := r.ops.renameNoReplace(path, ready); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return "", nil
		}
		return "", err
	}
	if err := r.ops.syncDirectory(filepath.Dir(ready)); err != nil {
		return "", err
	}
	return ready, nil
}

func (r *Recovery) quarantineLockedSpool(path string) (string, error) {
	quarantine := spoolBase(path) + ".quarantine"
	if err := r.ops.renameNoReplace(path, quarantine); errors.Is(err, fs.ErrExist) {
		var uniqueErr error
		quarantine, uniqueErr = r.moveLockedSpoolToUniqueQuarantine(path)
		if uniqueErr != nil {
			return "", uniqueErr
		}
	} else if err != nil {
		return "", fmt.Errorf("quarantine corrupt request audit spool: %w", err)
	}
	if err := r.ops.syncDirectory(filepath.Dir(quarantine)); err != nil {
		return "", fmt.Errorf("sync quarantined request audit spool: %w", err)
	}
	return "", nil
}

func (r *Recovery) moveLockedSpoolToUniqueQuarantine(path string) (string, error) {
	return moveSpoolToUniqueQuarantine(path, r.ops.renameNoReplace, r.ops.randomSuffix)
}

func (r *Recovery) moveLockedSpoolToUniqueDeleting(path string) (string, error) {
	return moveSpoolToUniqueDeleting(path, r.ops.renameNoReplace, r.ops.randomSuffix)
}

func appendInterruptedCompletion(file recoveryFile, checksummed bool) error {
	payload, err := json.Marshal(RuntimeV2{
		Complete:           false,
		CompletionReason:   "interrupted",
		Interrupted:        true,
		InterruptionReason: "stale_open_recovery",
	})
	if err != nil {
		return err
	}
	if _, err := file.Seek(0, io.SeekEnd); err != nil {
		return fmt.Errorf("seek request audit spool completion: %w", err)
	}
	var header [spoolFrameHeaderSize]byte
	header[0] = byte(spoolFrameCompletion)
	binary.BigEndian.PutUint64(header[1:], uint64(len(payload)))
	if err := writeAll(file, header[:]); err != nil {
		return err
	}
	if err := writeAll(file, payload); err != nil {
		return err
	}
	if checksummed {
		var checksum [4]byte
		hasher := newSpoolFrameChecksum(spoolFrameCompletion, int64(len(payload)))
		_, _ = hasher.Write(payload)
		binary.BigEndian.PutUint32(checksum[:], hasher.Sum32())
		if err := writeAll(file, checksum[:]); err != nil {
			return err
		}
	}
	return nil
}

func writeAll(writer io.Writer, payload []byte) error {
	for len(payload) > 0 {
		written, err := writer.Write(payload)
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrShortWrite
		}
		payload = payload[written:]
	}
	return nil
}
