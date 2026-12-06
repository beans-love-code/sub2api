package requestaudit

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/google/uuid"
)

type ProcessingStatus struct {
	Enabled         bool                     `json:"enabled"`
	Started         bool                     `json:"started"`
	QueueDepth      int                      `json:"queue_depth"`
	ActiveRecorders int64                    `json:"active_recorders"`
	WorkerCount     int                      `json:"worker_count"`
	QueueCapacity   int                      `json:"queue_capacity"`
	Spool           MetricsSnapshot          `json:"spool"`
	SpoolState      SpoolStateSnapshot       `json:"spool_state"`
	Rates           ProcessingRateSnapshot   `json:"rates"`
	Health          ProcessingHealthSnapshot `json:"health"`
	LastError       string                   `json:"last_error,omitempty"`
	LastErrorAt     *time.Time               `json:"last_error_at,omitempty"`
}

type ReindexResult struct {
	Scanned         int `json:"scanned"`
	Indexed         int `json:"indexed"`
	Skipped         int `json:"skipped"`
	SkippedExisting int `json:"skipped_existing"`
	Mismatched      int `json:"mismatched"`
}

type DeleteResult struct {
	DeletedIndexes int      `json:"deleted_indexes"`
	DeletedFiles   int      `json:"deleted_files"`
	Warnings       []string `json:"warnings,omitempty"`
}

type RetentionCleanupEvent struct {
	OccurredAt     time.Time
	NodeID         string
	RetentionDays  int
	DeletedIndexes int
	DeletedFiles   int
	WarningCount   int
	Success        bool
}

const (
	defaultRetentionBatchSize = 500
	retentionCleanupInterval  = 24 * time.Hour
)

type managerErrorSource string

const (
	managerErrorSourceUnknown  managerErrorSource = ""
	managerErrorSourceScan     managerErrorSource = "scan"
	managerErrorSourceFinalize managerErrorSource = "finalize"
	managerErrorSourceStatus   managerErrorSource = "status"
)

type auditQueueItem struct {
	path string
	base string
}

type managerStopState struct {
	ctx  context.Context
	done chan struct{}
	err  error
}

type Manager struct {
	static              config.RequestAuditConfig
	runtimeStore        ConfigStore
	indexWriter         IndexWriter
	snapshotStore       *SnapshotStore
	finalizer           *Finalizer
	recovery            *Recovery
	metrics             *Metrics
	queue               chan auditQueueItem
	queueMu             sync.Mutex
	queued              map[string]struct{}
	inflight            map[string]struct{}
	deferredSpools      map[string]struct{}
	ctx                 context.Context
	cancel              context.CancelFunc
	workers             sync.WaitGroup
	exportWG            sync.WaitGroup
	exportMu            sync.Mutex
	exportCancels       map[int64]context.CancelFunc
	exportDone          map[int64]chan struct{}
	exportOwner         string
	nodeName            string
	nodeIP              string
	exportStopping      bool
	started             atomic.Bool
	infrastructureReady atomic.Bool
	ready               atomic.Bool
	active              atomic.Int64
	lifecycleMu         sync.Mutex
	lifecycleStop       *managerStopState
	stopMu              sync.Mutex
	exportOps           sync.WaitGroup
	maintenanceMu       sync.RWMutex
	retentionObserverMu sync.RWMutex
	retentionObserver   func(context.Context, RetentionCleanupEvent) error
	syncDirectory       func(string) error
	lastErrorMu         sync.RWMutex
	lastError           string
	lastErrorAt         time.Time
	lastErrorGeneration uint64
	lastErrorSource     managerErrorSource
	rateWindow          *processingRateWindow
	finalizerOptions    FinalizerOptions
}

func NewManager(cfg *config.Config, runtimeStore ConfigStore, indexWriter IndexWriter) *Manager {
	var static config.RequestAuditConfig
	if cfg != nil {
		static = cfg.RequestAudit
	}
	if static.RootDir == "" {
		static.RootDir = filepath.Join("data", "request-audit")
	}
	if static.WorkerCount <= 0 {
		static.WorkerCount = 1
	}
	if static.QueueSize <= 0 {
		static.QueueSize = 256
	}
	if static.MaxRecordBytes <= 0 {
		static.MaxRecordBytes = 64 << 20
	}
	if static.StaleOpenAfterSeconds <= 0 {
		static.StaleOpenAfterSeconds = 300
	}
	if static.ScanIntervalSeconds <= 0 {
		static.ScanIntervalSeconds = 5
	}
	owner, _ := os.Hostname()
	owner = strings.TrimSpace(owner)
	if owner == "" {
		owner = "local"
	}
	addresses, _ := net.InterfaceAddrs()
	return &Manager{
		static: static, runtimeStore: runtimeStore, indexWriter: indexWriter,
		snapshotStore: NewSnapshotStore(static.Enabled), metrics: &Metrics{},
		exportCancels:  make(map[int64]context.CancelFunc),
		exportDone:     make(map[int64]chan struct{}),
		queued:         make(map[string]struct{}),
		inflight:       make(map[string]struct{}),
		deferredSpools: make(map[string]struct{}),
		rateWindow:     newProcessingRateWindow(30 * time.Second),
		exportOwner:    uuid.NewString(),
		nodeName:       owner,
		nodeIP:         selectNodeIP(addresses),
		syncDirectory:  syncDirectory,
	}
}

func selectNodeIP(addresses []net.Addr) string {
	for _, ipv4 := range []bool{true, false} {
		for _, address := range addresses {
			var ip net.IP
			switch value := address.(type) {
			case *net.IPNet:
				ip = value.IP
			case *net.IPAddr:
				ip = value.IP
			default:
				if parsed, _, err := net.ParseCIDR(address.String()); err == nil {
					ip = parsed
				} else {
					ip = net.ParseIP(address.String())
				}
			}
			if ip == nil || !ip.IsGlobalUnicast() || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
				continue
			}
			isIPv4 := ip.To4() != nil
			if isIPv4 != ipv4 {
				continue
			}
			if isIPv4 {
				return ip.To4().String()
			}
			return ip.String()
		}
	}
	return ""
}

func (m *Manager) Start(parent context.Context) error {
	if m == nil {
		return nil
	}
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	if !m.started.CompareAndSwap(false, true) {
		return nil
	}
	m.lifecycleStop = nil
	m.ready.Store(false)
	m.infrastructureReady.Store(false)
	m.stopMu.Lock()
	m.exportStopping = false
	m.stopMu.Unlock()
	root, err := filepath.Abs(m.static.RootDir)
	if err != nil {
		m.started.Store(false)
		return err
	}
	if err := spoolEnsurePrivateDir(root, filepath.Join(root, ".spool")); err != nil {
		m.started.Store(false)
		return err
	}
	if err := m.loadExportOwner(); err != nil {
		m.started.Store(false)
		return err
	}
	runtimeReady := true
	if m.runtimeStore != nil {
		if runtime, err := m.runtimeStore.Load(parent); err != nil {
			m.setError(err)
			runtimeReady = false
		} else if _, err := m.snapshotStore.Publish(runtime); err != nil {
			m.setError(err)
			runtimeReady = false
		}
	}
	m.queue = make(chan auditQueueItem, m.static.QueueSize)
	m.resetQueueReservations()
	finalizerOptions := m.finalizerOptions
	finalizerOptions.RootDir = m.static.RootDir
	finalizerOptions.Repository = m.indexWriter
	finalizerOptions.MaxRecordBytes = int(m.static.MaxRecordBytes)
	m.finalizer = NewFinalizer(finalizerOptions)
	m.recovery = NewRecovery(RecoveryOptions{RootDir: m.static.RootDir, StaleOpenAfter: time.Duration(m.static.StaleOpenAfterSeconds) * time.Second})
	ctx := parent
	if ctx == nil {
		ctx = context.Background()
	}
	m.ctx, m.cancel = context.WithCancel(ctx)
	if err := m.finalizer.StartCoordinator(m.ctx, m.completeQueueItem); err != nil {
		m.cancel()
		m.started.Store(false)
		return err
	}
	m.infrastructureReady.Store(true)
	m.ready.Store(runtimeReady)
	if err := m.recoverTrash(m.ctx); err != nil {
		m.setError(err)
	}
	if store, ok := m.indexWriter.(interface {
		MarkRunningExportsInterruptedForOwner(context.Context, string) error
	}); ok {
		if err := store.MarkRunningExportsInterruptedForOwner(m.ctx, m.exportOwner); err != nil {
			m.setError(err)
		}
	} else if store, ok := m.indexWriter.(interface{ MarkRunningExportsInterrupted(context.Context) error }); ok {
		if err := store.MarkRunningExportsInterrupted(m.ctx); err != nil {
			m.setError(err)
		}
	}
	m.recoverQueuedExports(m.ctx)
	workers := m.static.WorkerCount
	if workers > 64 {
		workers = 64
	}
	for i := 0; i < workers; i++ {
		m.workers.Add(1)
		go m.runWorker()
	}
	m.workers.Add(1)
	go m.runScanner(m.ctx)
	if runtimeReady && m.Snapshot().RetentionDays() > 0 {
		m.workers.Add(1)
		go func(ctx context.Context) {
			defer m.workers.Done()
			if _, err := m.runRetentionCleanup(ctx, time.Now().UTC(), defaultRetentionBatchSize); err != nil && ctx.Err() == nil {
				m.setError(err)
			}
		}(m.ctx)
	}
	return nil
}

func (m *Manager) recoverQueuedExports(ctx context.Context) {
	store, ok := m.indexWriter.(interface {
		ListQueuedExports(context.Context, string) ([]ExportTask, error)
	})
	if !ok {
		return
	}
	jobs, err := store.ListQueuedExports(ctx, m.exportOwner)
	if err != nil {
		m.setError(err)
		return
	}
	for _, job := range jobs {
		m.startExport(job.ID)
	}
}

// loadExportOwner persists the local worker identity below the audit root. A
// hostname is only used to seed the identity; container or process restarts
// must not strand queued jobs merely because the hostname changed.
func (m *Manager) loadExportOwner() error {
	root, err := filepath.Abs(m.static.RootDir)
	if err != nil {
		return err
	}
	path := filepath.Join(root, ".node-id")
	if info, statErr := os.Lstat(path); statErr == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return ErrUnsafeFilePath
		}
		value, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		owner := strings.TrimSpace(string(value))
		if owner == "" || len(owner) > 255 || strings.ContainsAny(owner, "/\\\n\r") {
			return errors.New("request audit node identity is invalid")
		}
		m.exportOwner = owner
		return nil
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	candidate := strings.TrimSpace(m.exportOwner)
	if candidate == "" {
		candidate = "local"
	}
	if len(candidate) > 255 || strings.ContainsAny(candidate, "/\\\n\r") {
		return errors.New("request audit node identity is invalid")
	}
	file, createErr := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
	if errors.Is(createErr, os.ErrExist) {
		return m.loadExportOwner()
	}
	if createErr != nil {
		return createErr
	}
	keep := false
	defer func() {
		if !keep {
			_ = os.Remove(path)
		}
	}()
	if _, err := file.WriteString(candidate + "\n"); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := m.syncDirectory(root); err != nil {
		return fmt.Errorf("sync request audit node identity directory: %w", err)
	}
	keep = true
	m.exportOwner = candidate
	return nil
}

func (m *Manager) Stop(ctx context.Context) error {
	if m == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	m.lifecycleMu.Lock()
	if !m.started.Load() {
		m.lifecycleMu.Unlock()
		return nil
	}
	state := m.lifecycleStop
	if state == nil {
		state = &managerStopState{ctx: ctx, done: make(chan struct{})}
		m.lifecycleStop = state
		m.ready.Store(false)
		m.stopMu.Lock()
		m.exportStopping = true
		if m.cancel != nil {
			m.cancel()
		}
		m.stopMu.Unlock()
		m.exportMu.Lock()
		for _, cancel := range m.exportCancels {
			cancel()
		}
		m.exportMu.Unlock()
		go m.finishStop(state)
	}
	m.lifecycleMu.Unlock()
	select {
	case <-state.done:
		return state.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *Manager) finishStop(state *managerStopState) {
	m.workers.Wait()
	var stopErr error
	if m.finalizer != nil {
		_ = m.finalizer.StopCoordinator(state.ctx)
		stopErr = m.finalizer.StopCoordinator(context.Background())
	}
	m.exportWG.Wait()
	m.exportOps.Wait()
	for m.active.Load() != 0 {
		time.Sleep(time.Millisecond)
	}
	m.lifecycleMu.Lock()
	m.resetQueueReservations()
	m.started.Store(false)
	m.ready.Store(false)
	m.infrastructureReady.Store(false)
	state.err = stopErr
	close(state.done)
	m.lifecycleMu.Unlock()
}

func (m *Manager) Snapshot() *Snapshot { return m.snapshotStore.Current() }

func (m *Manager) StaticConfig() config.RequestAuditConfig {
	if m == nil {
		return config.RequestAuditConfig{}
	}
	return m.static
}

func (m *Manager) ReadFile(relativePath string) ([]byte, error) {
	if m == nil {
		return nil, errors.New("request audit manager is unavailable")
	}
	path, err := m.safeFilePath(relativePath)
	if err != nil {
		return nil, err
	}
	return os.ReadFile(path)
}

// RemoveFile deletes one finalized audit file. The returned boolean is false
// when the index points to a file that has already been removed.
func (m *Manager) RemoveFile(relativePath string) (bool, error) {
	if m == nil {
		return false, errors.New("request audit manager is unavailable")
	}
	path, err := m.safeFilePath(relativePath)
	if err != nil {
		return false, err
	}
	if err := os.Remove(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

type deletionManifest struct {
	IndexID   int64  `json:"index_id"`
	FilePath  string `json:"file_path"`
	TrashFile string `json:"trash_file"`
}

type stagedDeleteFile struct {
	original string
	trash    string
	manifest string
}

func (m *Manager) DeleteFiles(ctx context.Context, items []FileIndex) (DeleteResult, error) {
	result := DeleteResult{Warnings: make([]string, 0)}
	if m == nil || m.indexWriter == nil {
		return result, errors.New("request audit repository is unavailable")
	}
	if len(items) == 0 {
		return result, nil
	}
	m.maintenanceMu.Lock()
	defer m.maintenanceMu.Unlock()
	root, err := filepath.Abs(m.static.RootDir)
	if err != nil {
		return result, err
	}
	trashDir := filepath.Join(root, ".trash")
	if err := os.MkdirAll(trashDir, 0o750); err != nil {
		return result, err
	}
	if err := m.syncDirectory(root); err != nil {
		return result, err
	}
	staged := make([]stagedDeleteFile, 0, len(items))
	rollback := func() error {
		var rollbackErr error
		for i := len(staged) - 1; i >= 0; i-- {
			file := staged[i]
			if err := os.Rename(file.trash, file.original); err != nil && !errors.Is(err, os.ErrNotExist) {
				rollbackErr = errors.Join(rollbackErr, err)
				continue
			}
			rollbackErr = errors.Join(rollbackErr, m.syncDirectory(filepath.Dir(file.original)), m.syncDirectory(trashDir))
			if err := os.Remove(file.manifest); err != nil && !errors.Is(err, os.ErrNotExist) {
				rollbackErr = errors.Join(rollbackErr, err)
			}
			rollbackErr = errors.Join(rollbackErr, m.syncDirectory(trashDir))
		}
		return rollbackErr
	}
	ids := make([]int64, 0, len(items))
	for _, item := range items {
		if err := ctx.Err(); err != nil {
			return result, errors.Join(err, rollback())
		}
		path, err := m.safeFilePath(item.FilePath)
		if err != nil {
			return result, errors.Join(err, rollback())
		}
		info, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			result.Warnings = append(result.Warnings, "request audit file already absent: "+item.FilePath)
			ids = append(ids, item.ID)
			continue
		}
		if err != nil {
			return result, errors.Join(err, rollback())
		}
		if info.IsDir() {
			return result, errors.Join(ErrUnsafeFilePath, rollback())
		}
		temp, err := os.CreateTemp(trashDir, ".delete-*.body")
		if err != nil {
			return result, errors.Join(err, rollback())
		}
		trashPath := temp.Name()
		if err := temp.Close(); err != nil {
			_ = os.Remove(trashPath)
			return result, errors.Join(err, rollback())
		}
		if err := os.Remove(trashPath); err != nil {
			return result, errors.Join(err, rollback())
		}
		manifestPath := trashPath + ".json"
		manifest := deletionManifest{IndexID: item.ID, FilePath: filepath.ToSlash(item.FilePath), TrashFile: filepath.Base(trashPath)}
		if err := writeAtomicJSON(manifestPath, manifest, m.syncDirectory); err != nil {
			return result, errors.Join(err, rollback())
		}
		if err := os.Rename(path, trashPath); err != nil {
			_ = os.Remove(manifestPath)
			return result, errors.Join(err, rollback())
		}
		staged = append(staged, stagedDeleteFile{original: path, trash: trashPath, manifest: manifestPath})
		if err := errors.Join(m.syncDirectory(filepath.Dir(path)), m.syncDirectory(trashDir)); err != nil {
			return result, errors.Join(err, rollback())
		}
		ids = append(ids, item.ID)
	}
	if err := m.DeleteIndexes(ctx, ids); err != nil {
		if rollbackErr := rollback(); rollbackErr != nil {
			return result, errors.Join(err, fmt.Errorf("restore staged request audit files: %w", rollbackErr))
		}
		return result, err
	}
	result.DeletedIndexes = len(ids)
	result.DeletedFiles = len(staged)
	for _, file := range staged {
		if err := os.Remove(file.trash); err != nil && !errors.Is(err, os.ErrNotExist) {
			result.Warnings = append(result.Warnings, "failed to purge staged request audit file")
			continue
		}
		if err := os.Remove(file.manifest); err != nil && !errors.Is(err, os.ErrNotExist) {
			result.Warnings = append(result.Warnings, "failed to purge request audit trash manifest")
		}
	}
	if err := m.syncDirectory(trashDir); err != nil {
		result.Warnings = append(result.Warnings, "failed to sync request audit trash directory")
	}
	if err := os.Remove(trashDir); err == nil {
		if err := m.syncDirectory(root); err != nil {
			result.Warnings = append(result.Warnings, "failed to sync request audit root directory")
		}
	}
	return result, nil
}

// CleanupExpired removes finalized records owned by this node after their
// configured retention window. Empty node IDs are deliberately excluded so
// legacy or foreign-node indexes are never deleted automatically.
func (m *Manager) CleanupExpired(ctx context.Context, now time.Time, batchSize int) (DeleteResult, error) {
	result := DeleteResult{Warnings: make([]string, 0)}
	if m == nil || m.indexWriter == nil {
		return result, nil
	}
	retentionDays := m.Snapshot().RetentionDays()
	if retentionDays <= 0 {
		return result, nil
	}
	nodeID := strings.TrimSpace(m.exportOwner)
	if nodeID == "" {
		return result, nil
	}
	repository, ok := m.indexWriter.(interface {
		List(context.Context, FileFilter) (FilePage, error)
	})
	if !ok {
		return result, errors.New("request audit repository does not support retention queries")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if batchSize <= 0 || batchSize > defaultRetentionBatchSize {
		batchSize = defaultRetentionBatchSize
	}
	cutoff := now.UTC().AddDate(0, 0, -retentionDays)
	protectedOffset := 0
	for {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		page, err := repository.List(ctx, FileFilter{
			NodeID:    nodeID,
			CreatedTo: &cutoff,
			Limit:     batchSize,
			Offset:    protectedOffset,
		})
		if err != nil {
			return result, err
		}
		if len(page.Items) == 0 {
			return result, nil
		}
		candidates := page.Items
		if guard, ok := m.indexWriter.(interface {
			ActiveUploadFileIDs(context.Context, []int64) (map[int64]bool, error)
		}); ok {
			ids := make([]int64, 0, len(page.Items))
			for _, item := range page.Items {
				ids = append(ids, item.ID)
			}
			protected, guardErr := guard.ActiveUploadFileIDs(ctx, ids)
			if guardErr != nil {
				return result, guardErr
			}
			candidates = make([]FileIndex, 0, len(page.Items))
			for _, item := range page.Items {
				if !protected[item.ID] {
					candidates = append(candidates, item)
				}
			}
			protectedOffset += len(page.Items) - len(candidates)
		}
		if len(candidates) == 0 {
			if len(page.Items) < batchSize {
				return result, nil
			}
			continue
		}
		deleted, err := m.DeleteFiles(ctx, candidates)
		result.DeletedIndexes += deleted.DeletedIndexes
		result.DeletedFiles += deleted.DeletedFiles
		result.Warnings = append(result.Warnings, deleted.Warnings...)
		if err != nil {
			return result, err
		}
		if len(page.Items) < batchSize {
			return result, nil
		}
	}
}

func (m *Manager) SetRetentionCleanupObserver(observer func(context.Context, RetentionCleanupEvent) error) {
	if m == nil {
		return
	}
	m.retentionObserverMu.Lock()
	m.retentionObserver = observer
	m.retentionObserverMu.Unlock()
}

func (m *Manager) runRetentionCleanup(ctx context.Context, now time.Time, batchSize int) (DeleteResult, error) {
	retentionDays := 0
	if snapshot := m.Snapshot(); snapshot != nil {
		retentionDays = snapshot.RetentionDays()
	}
	result, err := m.CleanupExpired(ctx, now, batchSize)
	if retentionDays > 0 && (err != nil || result.DeletedIndexes > 0 || result.DeletedFiles > 0 || len(result.Warnings) > 0) {
		observerErr := m.notifyRetentionCleanup(ctx, RetentionCleanupEvent{
			OccurredAt: now.UTC(), NodeID: strings.TrimSpace(m.exportOwner), RetentionDays: retentionDays,
			DeletedIndexes: result.DeletedIndexes, DeletedFiles: result.DeletedFiles,
			WarningCount: len(result.Warnings), Success: err == nil,
		})
		err = errors.Join(err, observerErr)
	}
	return result, err
}

func (m *Manager) notifyRetentionCleanup(ctx context.Context, event RetentionCleanupEvent) (err error) {
	m.retentionObserverMu.RLock()
	observer := m.retentionObserver
	m.retentionObserverMu.RUnlock()
	if observer == nil {
		return nil
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("request audit retention observer panic: %v", recovered)
		}
	}()
	return observer(ctx, event)
}

func writeAtomicJSON(path string, value any, syncDir func(string) error) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".manifest-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	removeTemp := true
	defer func() {
		_ = tmp.Close()
		if removeTemp {
			_ = os.Remove(tmpPath)
		}
	}()
	body, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if _, err := tmp.Write(body); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	if syncDir == nil {
		syncDir = syncDirectory
	}
	if err := syncDir(dir); err != nil {
		_ = os.Remove(path)
		_ = syncDir(dir)
		return err
	}
	removeTemp = false
	return nil
}

func (m *Manager) recoverTrash(ctx context.Context) error {
	if m == nil || m.indexWriter == nil {
		return nil
	}
	lookup, ok := m.indexWriter.(interface {
		GetByID(context.Context, int64) (FileIndex, error)
	})
	if !ok {
		return nil
	}
	root, err := filepath.Abs(m.static.RootDir)
	if err != nil {
		return err
	}
	trashDir := filepath.Join(root, ".trash")
	entries, err := os.ReadDir(trashDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		manifestPath := filepath.Join(trashDir, entry.Name())
		body, err := os.ReadFile(manifestPath)
		if err != nil {
			return err
		}
		var manifest deletionManifest
		if err := json.Unmarshal(body, &manifest); err != nil || manifest.IndexID <= 0 || ValidateRelativeFilePath(manifest.FilePath) != nil || filepath.Base(manifest.TrashFile) != manifest.TrashFile {
			return fmt.Errorf("invalid request audit trash manifest %s", entry.Name())
		}
		trashPath := filepath.Join(trashDir, manifest.TrashFile)
		original, err := m.safeFilePath(manifest.FilePath)
		if err != nil {
			return err
		}
		_, indexErr := lookup.GetByID(ctx, manifest.IndexID)
		switch {
		case indexErr == nil:
			if _, originalErr := os.Stat(original); originalErr == nil {
				if _, trashErr := os.Stat(trashPath); trashErr == nil {
					return fmt.Errorf("request audit trash conflict for %s", manifest.FilePath)
				}
				_ = os.Remove(manifestPath)
				continue
			}
			if err := os.MkdirAll(filepath.Dir(original), 0o750); err != nil {
				return err
			}
			if err := os.Rename(trashPath, original); err != nil {
				return err
			}
		case errors.Is(indexErr, sql.ErrNoRows):
			if err := os.Remove(trashPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		default:
			return indexErr
		}
		if err := os.Remove(manifestPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	_ = os.Remove(trashDir)
	return nil
}

// ReindexLocal rebuilds searchable indexes from finalized JSON records below
// RootDir. Spool state is deliberately left to the normal recovery worker.
func (m *Manager) ReindexLocal(ctx context.Context) (ReindexResult, error) {
	if m == nil || m.indexWriter == nil {
		return ReindexResult{}, errors.New("request audit repository is unavailable")
	}
	root, err := filepath.Abs(m.static.RootDir)
	if err != nil {
		return ReindexResult{}, err
	}
	maxBytes := m.static.MaxRecordBytes
	if maxBytes <= 0 {
		maxBytes = 64 << 20
	}
	result := ReindexResult{}
	if _, err := os.Stat(root); errors.Is(err, os.ErrNotExist) {
		return result, nil
	} else if err != nil {
		return result, err
	}
	err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() {
			if path != root && (entry.Name() == ".spool" || entry.Name() == ".trash") {
				return filepath.SkipDir
			}
			return nil
		}
		if entry.Type()&os.ModeSymlink != 0 || filepath.Ext(path) != ".json" {
			return nil
		}
		result.Scanned++
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if info.Size() <= 0 || info.Size() > maxBytes {
			result.Skipped++
			return nil
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if int64(len(body)) > maxBytes {
			result.Skipped++
			return nil
		}
		var record RecordV2
		if err := json.Unmarshal(body, &record); err != nil || record.SchemaVersion != RecordSchemaVersionV2 || record.RequestID == "" {
			result.Skipped++
			return nil
		}
		relative, err := filepath.Rel(root, path)
		if err != nil || ValidateRelativeFilePath(relative) != nil {
			result.Skipped++
			return nil
		}
		index := indexFromRecord(record)
		index.FilePath = filepath.ToSlash(relative)
		index.FileSize = int64(len(body))
		digest := sha256.Sum256(body)
		index.SHA256 = hex.EncodeToString(digest[:])
		if lookup, ok := m.indexWriter.(interface {
			GetByPath(context.Context, string) (FileIndex, error)
		}); ok {
			existing, lookupErr := lookup.GetByPath(ctx, index.FilePath)
			switch {
			case lookupErr == nil && existing.FileSize == index.FileSize && strings.EqualFold(existing.SHA256, index.SHA256):
				result.Skipped++
				result.SkippedExisting++
				return nil
			case lookupErr == nil:
				result.Skipped++
				result.Mismatched++
				return nil
			case !errors.Is(lookupErr, sql.ErrNoRows):
				return lookupErr
			}
		}
		if _, err := m.indexWriter.Upsert(ctx, index); err != nil {
			return err
		}
		result.Indexed++
		return nil
	})
	if err != nil {
		return result, err
	}
	return result, nil
}

func (m *Manager) safeFilePath(relativePath string) (string, error) {
	if err := ValidateRelativeFilePath(relativePath); err != nil {
		return "", err
	}
	root, err := filepath.Abs(m.static.RootDir)
	if err != nil {
		return "", err
	}
	path, err := filepath.Abs(filepath.Join(root, filepath.FromSlash(relativePath)))
	if err != nil || (path != root && !strings.HasPrefix(path, root+string(filepath.Separator))) {
		return "", ErrUnsafeFilePath
	}
	// Existing files are resolved before reading so a symlink inside RootDir
	// cannot expose content outside the configured audit directory.
	resolved, err := filepath.EvalSymlinks(path)
	if err == nil {
		rootResolved, rootErr := filepath.EvalSymlinks(root)
		if rootErr != nil || (resolved != rootResolved && !strings.HasPrefix(resolved, rootResolved+string(filepath.Separator))) {
			return "", ErrUnsafeFilePath
		}
	}
	return path, nil
}

func (m *Manager) DeleteIndexes(ctx context.Context, ids []int64) error {
	if m == nil || m.indexWriter == nil {
		return errors.New("request audit repository is unavailable")
	}
	repository, ok := m.indexWriter.(interface {
		DeleteByIDs(context.Context, []int64) error
	})
	if !ok {
		return fmt.Errorf("request audit repository does not support deletion")
	}
	return repository.DeleteByIDs(ctx, ids)
}

func (m *Manager) MiddlewareOptions() MiddlewareOptions {
	return MiddlewareOptions{
		Enabled: true, RootDir: m.static.RootDir, FailureMode: FailureMode(m.static.FailureMode),
		MaxRecordBytes: m.static.MaxRecordBytes, Store: m.snapshotStore,
		OnRecorderStart: m.BeginRecorder, OnRecorderEnd: m.EndRecorder,
		OnCommit:    m.enqueueCommitted,
		OnTruncated: m.RecordTruncated,
		Readiness:   m.AuditReady,
		Metadata: func() MetadataV2 {
			return MetadataV2{NodeID: m.exportOwner, NodeName: m.nodeName, NodeIP: m.nodeIP}
		},
	}
}

func (m *Manager) AuditReady() error {
	if m == nil {
		return nil
	}
	if !m.ready.Load() {
		return ErrAuditUnavailable
	}
	return nil
}

func (m *Manager) UpdateRuntimeConfig(ctx context.Context, runtime RuntimeConfig) (*Snapshot, error) {
	if m == nil {
		return nil, ErrSnapshotStoreUnavailable
	}
	normalized, err := NormalizeRuntimeConfig(runtime)
	if err != nil {
		return nil, err
	}
	if m.runtimeStore != nil {
		if err := m.runtimeStore.Save(ctx, normalized); err != nil {
			return nil, err
		}
	}
	snapshot, err := m.snapshotStore.Publish(normalized)
	if err == nil && m.infrastructureReady.Load() {
		m.ready.Store(true)
	}
	return snapshot, err
}

func (m *Manager) BeginRecorder() {
	if m != nil {
		m.active.Add(1)
		m.metrics.activeRecorders.Add(1)
	}
}
func (m *Manager) EndRecorder() {
	if m != nil {
		if m.active.Add(-1) < 0 {
			m.active.Store(0)
		}
		if m.metrics.activeRecorders.Add(-1) < 0 {
			m.metrics.activeRecorders.Store(0)
		}
	}
}
func (m *Manager) RecordQueueDepth(depth int) {
	if m != nil {
		m.metrics.queueDepth.Store(int64(depth))
	}
}

func (m *Manager) RecordTruncated() {
	if m != nil && m.metrics != nil {
		m.metrics.truncated.Add(1)
	}
}

func (m *Manager) ProcessingStatus() ProcessingStatus {
	if m == nil {
		return ProcessingStatus{}
	}
	metrics := m.metrics.Snapshot()
	queueDepth := 0
	if m.queue != nil {
		queueDepth = len(m.queue)
		m.metrics.queueDepth.Store(int64(queueDepth))
		metrics.QueueDepth = int64(queueDepth)
	}
	now := time.Now().UTC()
	spoolState, err := collectSpoolState(m.static.RootDir, time.Duration(m.static.StaleOpenAfterSeconds)*time.Second, now)
	if err != nil {
		m.setErrorFrom(managerErrorSourceStatus, err)
	} else {
		m.clearErrorSource(managerErrorSourceStatus)
	}
	rates := m.rateWindow.Observe(now, metrics.Incoming, metrics.Completed, spoolState.Pending)
	m.lastErrorMu.RLock()
	lastError := m.lastError
	lastErrorAtValue := m.lastErrorAt
	m.lastErrorMu.RUnlock()
	var lastErrorAt *time.Time
	if !lastErrorAtValue.IsZero() {
		copy := lastErrorAtValue
		lastErrorAt = &copy
	}
	health := deriveProcessingHealth(spoolState, rates, m.started.Load(), m.infrastructureReady.Load(), lastError != "")
	return ProcessingStatus{
		Enabled: m.static.Enabled, Started: m.started.Load(), QueueDepth: queueDepth,
		ActiveRecorders: m.active.Load(), WorkerCount: m.static.WorkerCount, QueueCapacity: m.static.QueueSize,
		Spool: metrics, SpoolState: spoolState, Rates: rates, Health: health,
		LastError: lastError, LastErrorAt: lastErrorAt,
	}
}

func (m *Manager) Enqueue(path string) bool {
	return m.enqueue(path, false)
}

func (m *Manager) enqueueCommitted(path string) bool {
	if m != nil && m.metrics != nil {
		m.metrics.incoming.Add(1)
	}
	return m.enqueue(path, true)
}

func (m *Manager) enqueue(path string, deferredOnFull bool) bool {
	if m == nil || m.queue == nil || path == "" {
		if deferredOnFull && m != nil && path != "" {
			m.recordDeferred(spoolBase(path))
		}
		return false
	}
	item, reserved := m.reserveQueueItem(path)
	if !reserved {
		return true
	}
	select {
	case m.queue <- item:
		m.clearDeferred(item.base)
		m.RecordQueueDepth(len(m.queue))
		return true
	default:
		m.releaseQueued(item.base)
		if deferredOnFull {
			m.recordDeferred(item.base)
		} else {
			m.metrics.dropped.Add(1)
		}
		return false
	}
}

func (m *Manager) reserveQueueItem(path string) (auditQueueItem, bool) {
	item := auditQueueItem{path: path, base: spoolBase(path)}
	m.queueMu.Lock()
	defer m.queueMu.Unlock()
	if _, exists := m.queued[item.base]; exists {
		return item, false
	}
	if _, exists := m.inflight[item.base]; exists {
		return item, false
	}
	m.queued[item.base] = struct{}{}
	return item, true
}

func (m *Manager) releaseQueued(base string) {
	m.queueMu.Lock()
	delete(m.queued, base)
	m.queueMu.Unlock()
}

func (m *Manager) beginInflight(base string) {
	m.queueMu.Lock()
	delete(m.queued, base)
	m.inflight[base] = struct{}{}
	m.queueMu.Unlock()
}

func (m *Manager) releaseInflight(base string) {
	m.queueMu.Lock()
	delete(m.inflight, base)
	m.queueMu.Unlock()
}

func (m *Manager) recordDeferred(base string) {
	if m == nil || m.metrics == nil || base == "" {
		return
	}
	m.queueMu.Lock()
	if _, exists := m.deferredSpools[base]; exists {
		m.queueMu.Unlock()
		return
	}
	m.deferredSpools[base] = struct{}{}
	m.queueMu.Unlock()
	m.metrics.deferred.Add(1)
}

func (m *Manager) clearDeferred(base string) {
	if m == nil || base == "" {
		return
	}
	m.queueMu.Lock()
	delete(m.deferredSpools, base)
	m.queueMu.Unlock()
}

func (m *Manager) resetQueueReservations() {
	m.queueMu.Lock()
	clear(m.queued)
	clear(m.inflight)
	clear(m.deferredSpools)
	m.queueMu.Unlock()
}

func (m *Manager) enqueueRecoveredBlocking(ctx context.Context, path string) error {
	item, reserved := m.reserveQueueItem(path)
	if !reserved {
		return nil
	}
	select {
	case m.queue <- item:
		m.clearDeferred(item.base)
		m.RecordQueueDepth(len(m.queue))
		return nil
	case <-ctx.Done():
		m.releaseQueued(item.base)
		return ctx.Err()
	}
}

func (m *Manager) enqueueRecoveredPeriodic(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	item, reserved := m.reserveQueueItem(path)
	if !reserved {
		return nil
	}
	select {
	case m.queue <- item:
		m.clearDeferred(item.base)
		m.RecordQueueDepth(len(m.queue))
	default:
		m.releaseQueued(item.base)
		m.recordDeferred(item.base)
	}
	return nil
}

func (m *Manager) runWorker() {
	defer m.workers.Done()
	for {
		select {
		case <-m.ctx.Done():
			return
		case item := <-m.queue:
			m.RecordQueueDepth(len(m.queue))
			m.beginInflight(item.base)
			m.processQueueItem(item)
		}
	}
}

func (m *Manager) processQueueItem(item auditQueueItem) {
	if m.finalizer == nil {
		m.releaseInflight(item.base)
		return
	}
	prepared, err := m.finalizer.Prepare(m.ctx, item.path, false)
	if errors.Is(err, errSpoolOffloaded) {
		m.releaseInflight(item.base)
		return
	}
	if err != nil {
		m.completeQueueItem(item.base, err)
		return
	}
	if prepared == nil {
		m.completeQueueItem(item.base, nil)
		return
	}
	// Once JSON is published, shutdown must hand the locked processing spool to
	// the coordinator so Stop can drain it with its independent context.
	if err := m.finalizer.Submit(context.Background(), item.base, prepared); err != nil {
		m.completeQueueItem(item.base, err)
	}
}

func (m *Manager) completeQueueItem(base string, err error) {
	m.releaseInflight(base)
	if err != nil {
		m.metrics.failed.Add(1)
		m.setErrorFrom(managerErrorSourceFinalize, err)
	} else {
		m.clearErrorSource(managerErrorSourceFinalize)
		m.metrics.completed.Add(1)
		m.metrics.finalized.Add(1)
	}
}

func (m *Manager) runScanner(ctx context.Context) {
	defer m.workers.Done()
	if err := m.recovery.ScanEach(ctx, func(path string) error {
		return m.enqueueRecoveredBlocking(ctx, path)
	}); err != nil {
		if ctx.Err() != nil {
			return
		}
		m.setErrorFrom(managerErrorSourceScan, err)
	} else {
		m.clearErrorSource(managerErrorSourceScan)
	}
	ticker := time.NewTicker(time.Duration(m.static.ScanIntervalSeconds) * time.Second)
	defer ticker.Stop()
	retentionTicker := time.NewTicker(retentionCleanupInterval)
	defer retentionTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-retentionTicker.C:
			if m.ready.Load() {
				if _, err := m.runRetentionCleanup(ctx, now.UTC(), defaultRetentionBatchSize); err != nil {
					m.setError(err)
				}
			}
		case <-ticker.C:
			m.recoverQueuedExports(ctx)
			if err := m.recovery.ScanEach(ctx, func(path string) error {
				return m.enqueueRecoveredPeriodic(ctx, path)
			}); err != nil {
				if ctx.Err() != nil {
					return
				}
				m.setErrorFrom(managerErrorSourceScan, err)
			} else {
				m.clearErrorSource(managerErrorSourceScan)
			}
		}
	}
}

func (m *Manager) setError(err error) uint64 {
	return m.setErrorFrom(managerErrorSourceUnknown, err)
}

func (m *Manager) setErrorFrom(source managerErrorSource, err error) uint64 {
	if m == nil || err == nil {
		return 0
	}
	m.lastErrorMu.Lock()
	m.lastErrorGeneration++
	generation := m.lastErrorGeneration
	m.lastError = err.Error()
	m.lastErrorAt = time.Now().UTC()
	m.lastErrorSource = source
	m.lastErrorMu.Unlock()
	slog.Error("request audit manager error", "error", err)
	return generation
}

func (m *Manager) clearErrorIfCurrent(generation uint64) uint64 {
	if m == nil || generation == 0 {
		return 0
	}
	m.lastErrorMu.Lock()
	defer m.lastErrorMu.Unlock()
	if m.lastErrorGeneration != generation {
		return 0
	}
	m.lastError = ""
	m.lastErrorAt = time.Time{}
	m.lastErrorSource = managerErrorSourceUnknown
	return generation
}

func (m *Manager) clearErrorSource(source managerErrorSource) uint64 {
	if m == nil {
		return 0
	}
	m.lastErrorMu.Lock()
	defer m.lastErrorMu.Unlock()
	if m.lastErrorSource != source {
		return 0
	}
	generation := m.lastErrorGeneration
	m.lastError = ""
	m.lastErrorAt = time.Time{}
	m.lastErrorSource = managerErrorSourceUnknown
	return generation
}
