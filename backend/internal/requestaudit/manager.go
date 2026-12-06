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
	mountPointPresent   MountPointProbe
	partitionProvider   requestAuditPartitionProvider
	startupVolumes      []StorageVolume
	startupPartitions   []requestAuditPartition
	startupVolumesReady bool
	runtimeStore        ConfigStore
	indexWriter         IndexWriter
	snapshotStore       *SnapshotStore
	finalizer           *Finalizer
	finalizers          map[string]*Finalizer
	receiverFinalizer   *Finalizer
	receiver            *AuditReceiver
	storageRouter       *storageRouter
	overflowStorage     *RemoteAuditStorage
	storageInitErr      error
	recovery            *Recovery
	recoveries          map[string]*Recovery
	volumeRoots         map[string]string
	remoteDeleteMu      sync.Mutex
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
	manager := &Manager{
		static: static, runtimeStore: runtimeStore, indexWriter: indexWriter,
		snapshotStore: NewSnapshotStore(static.Enabled), metrics: &Metrics{},
		exportCancels:     make(map[int64]context.CancelFunc),
		exportDone:        make(map[int64]chan struct{}),
		queued:            make(map[string]struct{}),
		inflight:          make(map[string]struct{}),
		deferredSpools:    make(map[string]struct{}),
		rateWindow:        newProcessingRateWindow(30 * time.Second),
		exportOwner:       uuid.NewString(),
		nodeName:          owner,
		nodeIP:            selectNodeIP(addresses),
		syncDirectory:     syncDirectory,
		mountPointPresent: requestAuditMountPointPresent,
		partitionProvider: requestAuditMountedPartitions,
		finalizers:        make(map[string]*Finalizer),
		recoveries:        make(map[string]*Recovery),
		volumeRoots:       make(map[string]string),
	}
	// Keep construction side-effect free. The storage clients are initialized
	// during Start after the durable node identity has been loaded.
	return manager
}

func (m *Manager) localStorageVolumes() []StorageVolume {
	if m == nil {
		return nil
	}
	if m.startupVolumesReady {
		return append([]StorageVolume(nil), m.startupVolumes...)
	}
	return m.configuredStorageVolumes()
}

func (m *Manager) configuredStorageVolumes() []StorageVolume {
	if m == nil {
		return nil
	}
	if len(m.static.Volumes) == 0 {
		return []StorageVolume{{ID: "default", RootDir: m.static.RootDir}}
	}
	volumes := make([]StorageVolume, 0, len(m.static.Volumes))
	for _, volume := range m.static.Volumes {
		id := strings.TrimSpace(volume.ID)
		root := strings.TrimSpace(volume.RootDir)
		if id == "" || root == "" {
			continue
		}
		volumes = append(volumes, StorageVolume{ID: id, RootDir: root, MountPoint: strings.TrimSpace(volume.MountPoint)})
	}
	return volumes
}

func (m *Manager) initializeStartupVolumes() {
	if m == nil || m.startupVolumesReady {
		return
	}
	volumes := m.configuredStorageVolumes()
	if m.static.AutoDiscoverVolumes && (m.static.Enabled || m.static.ReceiverEnabled) {
		// Keep RootDir as a writable system-volume candidate alongside explicit
		// data volumes. This also preserves the legacy "default" index root.
		if len(m.static.Volumes) > 0 {
			rootDir := strings.TrimSpace(m.static.RootDir)
			rootPresent := false
			for _, volume := range volumes {
				if volume.ID == "default" || filepath.Clean(volume.RootDir) == filepath.Clean(rootDir) {
					rootPresent = true
					break
				}
			}
			if !rootPresent && rootDir != "" {
				volumes = append(volumes, StorageVolume{ID: "default", RootDir: rootDir})
			}
		}
		provider := m.partitionProvider
		if provider == nil {
			provider = requestAuditMountedPartitions
		}
		partitions, err := provider()
		if err != nil {
			slog.Warn("request audit startup volume discovery failed; continuing with configured volumes", "error", err)
		} else {
			m.startupPartitions = append([]requestAuditPartition(nil), partitions...)
			discoveryExisting := append([]StorageVolume(nil), volumes...)
			if m.static.ReceiverEnabled && len(m.static.Volumes) == 0 {
				receiverRoot := strings.TrimSpace(m.static.ReceiverRootDir)
				if receiverRoot == "" {
					receiverRoot = strings.TrimSpace(m.static.RootDir)
				}
				if receiverRoot != "" {
					discoveryExisting = append(discoveryExisting, StorageVolume{RootDir: receiverRoot})
				}
			}
			for _, volume := range discoverRequestAuditVolumes(partitions, discoveryExisting, m.mountPointPresent) {
				volumes = appendStorageVolumeIfUnique(volumes, volume)
			}
		}
	}
	m.startupVolumes = append([]StorageVolume(nil), volumes...)
	m.startupVolumesReady = true
}

func appendStorageVolumeIfUnique(volumes []StorageVolume, candidate StorageVolume) []StorageVolume {
	id := strings.TrimSpace(candidate.ID)
	root := filepath.Clean(strings.TrimSpace(candidate.RootDir))
	if id == "" || root == "." || root == "" {
		return volumes
	}
	for _, existing := range volumes {
		if strings.TrimSpace(existing.ID) == id || filepath.Clean(strings.TrimSpace(existing.RootDir)) == root {
			return volumes
		}
	}
	candidate.ID = id
	candidate.RootDir = root
	return append(volumes, candidate)
}

func (m *Manager) availableStorageVolumes() []StorageVolume {
	if m == nil {
		return nil
	}
	volumes := m.localStorageVolumes()
	available := make([]StorageVolume, 0, len(volumes))
	probe := m.mountPointPresent
	if probe == nil {
		probe = requestAuditMountPointPresent
	}
	for _, volume := range volumes {
		if volume.MountPoint != "" {
			present, err := probe(volume.MountPoint)
			if err != nil {
				slog.Warn("request audit volume mount check failed", "volume_id", volume.ID, "mount_point", volume.MountPoint, "error", err)
				continue
			}
			if !present {
				slog.Warn("request audit volume mount is unavailable; skipping volume", "volume_id", volume.ID, "mount_point", volume.MountPoint)
				continue
			}
			if !pathIsWithin(volume.MountPoint, volume.RootDir) {
				slog.Warn("request audit volume root is outside its mount point; skipping volume", "volume_id", volume.ID, "root_dir", volume.RootDir, "mount_point", volume.MountPoint)
				continue
			}
		}
		available = append(available, volume)
	}
	return available
}

func (m *Manager) initializeStorage() error {
	if m == nil {
		return errors.New("request audit manager is unavailable")
	}
	if m.storageInitErr != nil {
		return m.storageInitErr
	}
	nodeID := m.localStorageNodeID()
	if nodeID == "" {
		nodeID = "local"
	}
	m.storageRouter = nil
	m.overflowStorage = nil
	if strings.TrimSpace(m.static.OverflowReceiverURL) != "" || strings.TrimSpace(m.static.OverflowReceiverToken) != "" || strings.TrimSpace(m.static.OverflowReceiverNodeID) != "" {
		storage, err := NewRemoteAuditStorage(m.static.OverflowReceiverURL, m.static.OverflowReceiverToken, nil)
		if err != nil {
			m.storageInitErr = err
			return err
		}
		m.overflowStorage = storage
	}
	m.storageRouter = newStorageRouter(StorageRouterOptions{
		RootDir: m.static.RootDir, Volumes: m.localStorageVolumes(), MountPointPresent: m.mountPointPresent, NodeID: nodeID,
		OverflowNodeID:   m.static.OverflowReceiverNodeID,
		ThresholdPercent: m.static.DiskThresholdPercent,
		OverflowSpoolFactory: func(ctx context.Context, requestID string) (recorderSpool, error) {
			return m.overflowStorage.OpenSpool(ctx, requestID)
		},
	})
	return nil
}

func (m *Manager) initializeReceiver() error {
	if m == nil || !m.static.ReceiverEnabled {
		return nil
	}
	nodeID := m.localStorageNodeID()
	volumes := m.availableStorageVolumes()
	finalizers := m.finalizers
	if len(m.static.Volumes) == 0 {
		root := strings.TrimSpace(m.static.ReceiverRootDir)
		if root == "" {
			root = m.static.RootDir
		}
		absolute, err := filepath.Abs(root)
		if err != nil {
			return err
		}
		if err := spoolEnsurePrivateDir(absolute, filepath.Join(absolute, ".spool")); err != nil {
			return err
		}
		volume := StorageVolume{ID: "receiver", RootDir: absolute}
		configuredVolumes := volumes
		volumes = []StorageVolume{volume}
		m.volumeRoots[volume.ID] = absolute
		options := m.finalizerOptions
		options.RootDir = absolute
		options.Repository = m.indexWriter
		options.MaxRecordBytes = int(m.static.MaxRecordBytes)
		m.receiverFinalizer = NewFinalizer(options)
		finalizers = map[string]*Finalizer{volume.ID: m.receiverFinalizer}
		for _, configured := range configuredVolumes {
			configuredRoot, err := filepath.Abs(configured.RootDir)
			if err != nil {
				return err
			}
			if configured.ID == "default" && configuredRoot == absolute {
				continue
			}
			receiverIdentity := requestAuditFilesystemIdentityForPath(absolute, m.startupPartitions)
			configuredIdentity := requestAuditFilesystemIdentityForPath(configuredRoot, m.startupPartitions)
			if receiverIdentity != "" && receiverIdentity == configuredIdentity {
				continue
			}
			volumes = appendStorageVolumeIfUnique(volumes, configured)
			if finalizer := m.finalizers[configured.ID]; finalizer != nil {
				finalizers[configured.ID] = finalizer
			}
		}
	}
	if len(volumes) == 0 {
		return errors.New("request audit receiver has no available local storage volumes")
	}
	receiverRouter := newStorageRouter(StorageRouterOptions{
		Volumes: volumes, MountPointPresent: m.mountPointPresent, NodeID: nodeID,
		ThresholdPercent: m.static.DiskThresholdPercent,
	})
	m.receiver = NewAuditReceiver(AuditReceiverOptions{
		RootDir: m.static.ReceiverRootDir, NodeID: nodeID, Token: m.static.ReceiverToken,
		MaxFrameBytes: m.static.MaxRecordBytes, Router: receiverRouter, Finalizers: finalizers,
	})
	return nil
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
	m.initializeStartupVolumes()
	if len(m.static.Volumes) == 0 {
		root, err := filepath.Abs(m.static.RootDir)
		if err != nil {
			m.started.Store(false)
			return err
		}
		if err := spoolEnsurePrivateDir(root, filepath.Join(root, ".spool")); err != nil {
			m.started.Store(false)
			return err
		}
	}
	if err := m.loadExportOwner(); err != nil {
		m.started.Store(false)
		return err
	}
	if err := m.initializeStorage(); err != nil {
		m.started.Store(false)
		return err
	}
	m.queue = make(chan auditQueueItem, m.static.QueueSize)
	m.resetQueueReservations()
	ctx := parent
	if ctx == nil {
		ctx = context.Background()
	}
	m.ctx, m.cancel = context.WithCancel(ctx)
	// Prepare one independent spool/finalized-file pipeline per volume. A
	// request chooses a volume once when its recorder is created; the same root
	// is then used by recovery, finalization, reads and deletes.
	m.finalizers = make(map[string]*Finalizer)
	m.recoveries = make(map[string]*Recovery)
	m.volumeRoots = make(map[string]string)
	for _, volume := range m.availableStorageVolumes() {
		rootDir, absErr := filepath.Abs(volume.RootDir)
		if absErr != nil {
			m.started.Store(false)
			return absErr
		}
		if err := spoolEnsurePrivateDir(rootDir, filepath.Join(rootDir, ".spool")); err != nil {
			m.started.Store(false)
			return err
		}
		m.volumeRoots[volume.ID] = rootDir
		finalizerOptions := m.finalizerOptions
		finalizerOptions.RootDir = rootDir
		finalizerOptions.Repository = m.indexWriter
		finalizerOptions.MaxRecordBytes = int(m.static.MaxRecordBytes)
		m.finalizers[volume.ID] = NewFinalizer(finalizerOptions)
		m.recoveries[volume.ID] = NewRecovery(RecoveryOptions{RootDir: rootDir, StaleOpenAfter: time.Duration(m.static.StaleOpenAfterSeconds) * time.Second})
	}
	if len(m.finalizers) == 0 && (m.overflowStorage == nil || m.static.OverflowReceiverNodeID == "") {
		m.started.Store(false)
		return errors.New("request audit has no local storage volumes and overflow storage is not configured")
	}
	for _, finalizer := range m.finalizers {
		if err := finalizer.StartCoordinator(m.ctx, m.completeQueueItem); err != nil {
			m.cancel()
			for _, startedFinalizer := range m.finalizers {
				_ = startedFinalizer.StopCoordinator(context.Background())
			}
			m.started.Store(false)
			return err
		}
	}
	for id, finalizer := range m.finalizers {
		if m.finalizer == nil || id == "default" {
			m.finalizer = finalizer
		}
	}
	for id, recovery := range m.recoveries {
		if m.recovery == nil || id == "default" {
			m.recovery = recovery
		}
	}
	if err := m.initializeReceiver(); err != nil {
		m.cancel()
		for _, startedFinalizer := range m.finalizers {
			_ = startedFinalizer.StopCoordinator(context.Background())
		}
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
	if m.receiver != nil {
		if err := m.receiver.Recover(m.ctx); err != nil {
			m.cancel()
			for _, finalizer := range m.finalizers {
				_ = finalizer.StopCoordinator(context.Background())
			}
			m.started.Store(false)
			return err
		}
	}
	m.infrastructureReady.Store(true)
	m.ready.Store(runtimeReady)
	if err := m.recoverTrash(m.ctx); err != nil {
		m.setError(err)
	}
	if err := m.recoverRemoteDeleteJournals(m.ctx); err != nil {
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
	root := strings.TrimSpace(m.static.RootDir)
	if len(m.static.Volumes) > 0 {
		volumes := m.availableStorageVolumes()
		if len(volumes) == 0 {
			// A stable configured node ID can still identify an overflow-only
			// instance. Never write the identity into RootDir here: in a
			// multi-volume setup that path may be an unmounted disk's mountpoint.
			if nodeID := strings.TrimSpace(m.static.NodeID); nodeID != "" {
				m.exportOwner = nodeID
				return nil
			}
			return errors.New("no request audit storage volumes are available")
		}
		root = volumes[0].RootDir
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	if err := spoolEnsurePrivateDir(root, filepath.Join(root, ".spool")); err != nil {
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
	for _, finalizer := range m.finalizers {
		_ = finalizer.StopCoordinator(state.ctx)
		stopErr = errors.Join(stopErr, finalizer.StopCoordinator(context.Background()))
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

func (m *Manager) localVolumeForPath(path string) (string, string, bool) {
	if m == nil {
		return "", "", false
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", "", false
	}
	var selectedID, selectedRoot string
	for id, root := range m.volumeRoots {
		if absRoot, rootErr := filepath.Abs(root); rootErr == nil && (abs == absRoot || strings.HasPrefix(abs, absRoot+string(filepath.Separator))) && len(absRoot) > len(selectedRoot) {
			selectedID, selectedRoot = id, absRoot
		}
	}
	return selectedID, selectedRoot, selectedID != ""
}

func (m *Manager) volumeIDForIndex(index FileIndex) string {
	id := strings.TrimSpace(index.StorageVolumeID)
	if id == "" {
		return "default"
	}
	return id
}

func (m *Manager) isLocalStorageNode(nodeID string) bool {
	if m == nil {
		return false
	}
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" {
		return true
	}
	return nodeID == strings.TrimSpace(m.static.NodeID) || nodeID == strings.TrimSpace(m.exportOwner)
}

func (m *Manager) localStorageNodeID() string {
	if m == nil {
		return ""
	}
	if nodeID := strings.TrimSpace(m.static.NodeID); nodeID != "" {
		return nodeID
	}
	return strings.TrimSpace(m.exportOwner)
}

func (m *Manager) safeFilePathForVolume(volumeID, relativePath string) (string, error) {
	if err := ValidateRelativeFilePath(relativePath); err != nil {
		return "", err
	}
	root, ok := m.volumeRoots[volumeID]
	if !ok && (volumeID == "default" || volumeID == "") {
		root, ok = m.static.RootDir, strings.TrimSpace(m.static.RootDir) != ""
	}
	if !ok {
		return "", fmt.Errorf("request audit storage volume %q is unavailable", volumeID)
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	path, err := filepath.Abs(filepath.Join(root, filepath.FromSlash(relativePath)))
	if err != nil || (path != root && !strings.HasPrefix(path, root+string(filepath.Separator))) {
		return "", ErrUnsafeFilePath
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err == nil {
		rootResolved, rootErr := filepath.EvalSymlinks(root)
		if rootErr != nil || (resolved != rootResolved && !strings.HasPrefix(resolved, rootResolved+string(filepath.Separator))) {
			return "", ErrUnsafeFilePath
		}
	}
	return path, nil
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

func (m *Manager) readVolumeFile(volumeID, relativePath string) ([]byte, error) {
	path, err := m.safeFilePathForVolume(volumeID, relativePath)
	if err != nil {
		return nil, err
	}
	return os.ReadFile(path)
}

// AuditReceiver returns the private HTTP handler used by other Sub2API nodes
// to stream overflow audit spools to this manager.
func (m *Manager) AuditReceiver() *AuditReceiver {
	if m == nil {
		return nil
	}
	return m.receiver
}

// ReadIndexedFile reads an audit file from the storage node recorded in its
// index. Legacy rows use node_id as the storage node when storage_node_id is empty.
func (m *Manager) ReadIndexedFile(ctx context.Context, index FileIndex) ([]byte, error) {
	if m == nil {
		return nil, errors.New("request audit manager is unavailable")
	}
	storageNodeID := strings.TrimSpace(index.StorageNodeID)
	if storageNodeID == "" {
		storageNodeID = strings.TrimSpace(index.NodeID)
	}
	if storageNodeID == "" {
		return nil, errors.New("request audit storage node is missing")
	}
	if m.isLocalStorageNode(storageNodeID) {
		return m.readVolumeFile(m.volumeIDForIndex(index), index.FilePath)
	}
	if m.overflowStorage != nil && storageNodeID == strings.TrimSpace(m.static.OverflowReceiverNodeID) {
		return m.overflowStorage.ReadFile(ctx, index.StorageVolumeID, index.FilePath)
	}
	return nil, fmt.Errorf("request audit storage node %q is unavailable", storageNodeID)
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
	VolumeID  string `json:"volume_id,omitempty"`
	FilePath  string `json:"file_path"`
	TrashFile string `json:"trash_file"`
}

type stagedDeleteFile struct {
	original string
	trash    string
	manifest string
}

func (m *Manager) deleteLocalFiles(ctx context.Context, items []FileIndex) (DeleteResult, error) {
	result := DeleteResult{Warnings: make([]string, 0)}
	if m == nil || m.indexWriter == nil {
		return result, errors.New("request audit repository is unavailable")
	}
	if len(items) == 0 {
		return result, nil
	}
	byVolume := make(map[string][]FileIndex)
	for _, item := range items {
		id := m.volumeIDForIndex(item)
		byVolume[id] = append(byVolume[id], item)
	}
	for id, volumeItems := range byVolume {
		part, err := m.deleteLocalVolumeFiles(ctx, id, volumeItems)
		result.DeletedIndexes += part.DeletedIndexes
		result.DeletedFiles += part.DeletedFiles
		result.Warnings = append(result.Warnings, part.Warnings...)
		if err != nil {
			return result, err
		}
	}
	return result, nil
}

func (m *Manager) deleteLocalVolumeFiles(ctx context.Context, volumeID string, items []FileIndex) (DeleteResult, error) {
	result := DeleteResult{Warnings: make([]string, 0)}
	m.maintenanceMu.Lock()
	defer m.maintenanceMu.Unlock()
	root, ok := m.volumeRoots[volumeID]
	if !ok && volumeID == "default" {
		root = m.static.RootDir
	}
	if !ok && volumeID != "default" {
		return result, fmt.Errorf("request audit storage volume %q is unavailable", volumeID)
	}
	root, err := filepath.Abs(root)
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
		path, err := m.safeFilePathForVolume(volumeID, item.FilePath)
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
		manifest := deletionManifest{IndexID: item.ID, VolumeID: volumeID, FilePath: filepath.ToSlash(item.FilePath), TrashFile: filepath.Base(trashPath)}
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

func (m *Manager) remoteStorageForNode(nodeID string) *RemoteAuditStorage {
	if m == nil || m.overflowStorage == nil {
		return nil
	}
	if strings.TrimSpace(nodeID) == strings.TrimSpace(m.static.OverflowReceiverNodeID) {
		return m.overflowStorage
	}
	return nil
}

// deleteRemoteFiles stages remote files before removing their indexes. The
// receiver can restore the staged files if the index deletion fails.
func (m *Manager) deleteRemoteFiles(ctx context.Context, items []FileIndex) (DeleteResult, error) {
	result := DeleteResult{Warnings: make([]string, 0)}
	if len(items) == 0 {
		return result, nil
	}
	for start := 0; start < len(items); start += maxRemoteDeleteItems {
		end := min(start+maxRemoteDeleteItems, len(items))
		batchResult, err := m.deleteRemoteFileBatch(ctx, items[start:end])
		result.DeletedIndexes += batchResult.DeletedIndexes
		result.DeletedFiles += batchResult.DeletedFiles
		result.Warnings = append(result.Warnings, batchResult.Warnings...)
		if err != nil {
			return result, err
		}
	}
	return result, nil
}

func (m *Manager) deleteRemoteFileBatch(ctx context.Context, items []FileIndex) (DeleteResult, error) {
	result := DeleteResult{Warnings: make([]string, 0)}
	if len(items) == 0 {
		return result, nil
	}
	if m == nil || m.indexWriter == nil {
		return result, errors.New("request audit repository is unavailable")
	}
	nodeID := strings.TrimSpace(items[0].StorageNodeID)
	storage := m.remoteStorageForNode(nodeID)
	if storage == nil {
		return result, fmt.Errorf("request audit storage node %q is unavailable", nodeID)
	}
	for _, item := range items {
		if strings.TrimSpace(item.StorageNodeID) != nodeID {
			return result, errors.New("remote request audit deletion contains multiple storage nodes")
		}
	}
	operationID := uuid.NewString()
	volumeIDs := make([]string, 0, len(items))
	seenVolumes := make(map[string]struct{}, len(items))
	for _, item := range items {
		volumeID := strings.TrimSpace(item.StorageVolumeID)
		if volumeID == "" {
			volumeID = "default"
		}
		if _, ok := seenVolumes[volumeID]; ok {
			continue
		}
		seenVolumes[volumeID] = struct{}{}
		volumeIDs = append(volumeIDs, volumeID)
	}
	journal := remoteDeleteJournal{
		OperationID: operationID, StorageNodeID: nodeID, Intent: remoteDeleteIntentStage,
		VolumeIDs: volumeIDs, Items: remoteDeleteItemsFromIndexes(items),
	}
	journalPath, err := m.saveRemoteDeleteJournal(journal)
	if err != nil {
		return result, fmt.Errorf("persist remote request audit delete operation: %w", err)
	}
	indexesDeleted, err := m.executeRemoteDeleteJournal(ctx, journalPath, &journal)
	if err != nil {
		if indexesDeleted {
			result.DeletedIndexes = len(items)
			result.Warnings = append(result.Warnings, "remote request audit cleanup remains pending")
		}
		return result, err
	}
	result.DeletedIndexes = len(items)
	result.DeletedFiles = len(items)
	return result, nil
}

func (m *Manager) DeleteFiles(ctx context.Context, items []FileIndex) (DeleteResult, error) {
	if len(items) == 0 {
		return DeleteResult{Warnings: []string{}}, nil
	}
	local := make([]FileIndex, 0, len(items))
	remote := make(map[string][]FileIndex)
	for _, item := range items {
		nodeID := strings.TrimSpace(item.StorageNodeID)
		if nodeID == "" {
			nodeID = strings.TrimSpace(item.NodeID)
		}
		if nodeID == "" {
			return DeleteResult{Warnings: []string{}}, errors.New("request audit storage node is missing")
		}
		item.StorageNodeID = nodeID
		if m.isLocalStorageNode(nodeID) {
			local = append(local, item)
			continue
		}
		remote[nodeID] = append(remote[nodeID], item)
	}
	result := DeleteResult{Warnings: make([]string, 0)}
	if len(local) > 0 {
		deleted, err := m.deleteLocalFiles(ctx, local)
		result.DeletedIndexes += deleted.DeletedIndexes
		result.DeletedFiles += deleted.DeletedFiles
		result.Warnings = append(result.Warnings, deleted.Warnings...)
		if err != nil {
			return result, err
		}
	}
	for nodeID, group := range remote {
		deleted, err := m.deleteRemoteFiles(ctx, group)
		result.DeletedIndexes += deleted.DeletedIndexes
		result.DeletedFiles += deleted.DeletedFiles
		result.Warnings = append(result.Warnings, deleted.Warnings...)
		if err != nil {
			return result, fmt.Errorf("delete request audit files on storage node %s: %w", nodeID, err)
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
	nodeID := m.localStorageNodeID()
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
			OccurredAt: now.UTC(), NodeID: m.localStorageNodeID(), RetentionDays: retentionDays,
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
		// Rename has already replaced the old file. Keep the new state visible
		// so callers can retry the directory sync or recover from its intent.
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
	roots := m.volumeRoots
	if len(roots) == 0 {
		// Keep direct recovery calls and the single-root configuration usable
		// before Start has populated volumeRoots. availableStorageVolumes keeps
		// configured mount checks in force for multi-volume setups.
		roots = make(map[string]string)
		for _, volume := range m.availableStorageVolumes() {
			roots[volume.ID] = volume.RootDir
		}
	}
	for volumeID, root := range roots {
		if err := m.recoverVolumeTrash(ctx, lookup, volumeID, root); err != nil {
			return err
		}
	}
	return nil
}

func (m *Manager) recoverVolumeTrash(ctx context.Context, lookup interface {
	GetByID(context.Context, int64) (FileIndex, error)
}, volumeID, rootDir string) error {
	root, err := filepath.Abs(rootDir)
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
		manifestVolumeID := strings.TrimSpace(manifest.VolumeID)
		if manifestVolumeID == "" {
			manifestVolumeID = "default"
		}
		if manifestVolumeID != volumeID {
			continue
		}
		original, err := m.safeFilePathForVolume(volumeID, manifest.FilePath)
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
	result := ReindexResult{}
	for _, volume := range m.availableStorageVolumes() {
		part, err := m.reindexVolume(ctx, volume.ID, volume.RootDir)
		result.Scanned += part.Scanned
		result.Indexed += part.Indexed
		result.Skipped += part.Skipped
		result.SkippedExisting += part.SkippedExisting
		result.Mismatched += part.Mismatched
		if err != nil {
			return result, err
		}
	}
	return result, nil
}

func (m *Manager) reindexVolume(ctx context.Context, volumeID, rootDir string) (ReindexResult, error) {
	root, err := filepath.Abs(rootDir)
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
		index.StorageNodeID = strings.TrimSpace(m.static.NodeID)
		if index.StorageNodeID == "" {
			index.StorageNodeID = strings.TrimSpace(m.exportOwner)
		}
		index.StorageVolumeID = volumeID
		if lookup, ok := m.indexWriter.(interface {
			GetByStorageNodeVolumeAndPath(context.Context, string, string, string) (FileIndex, error)
		}); ok {
			existing, lookupErr := lookup.GetByStorageNodeVolumeAndPath(ctx, index.StorageNodeID, volumeID, index.FilePath)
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
		} else if lookup, ok := m.indexWriter.(interface {
			GetByStorageNodeAndPath(context.Context, string, string) (FileIndex, error)
		}); ok {
			existing, lookupErr := lookup.GetByStorageNodeAndPath(ctx, index.StorageNodeID, index.FilePath)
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
		} else if lookup, ok := m.indexWriter.(interface {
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
	nodeID := m.localStorageNodeID()
	return MiddlewareOptions{
		Enabled: true, RootDir: m.static.RootDir, FailureMode: FailureMode(m.static.FailureMode),
		MaxRecordBytes: m.static.MaxRecordBytes, Store: m.snapshotStore,
		StorageRouter:   m.storageRouter,
		OnRecorderStart: m.BeginRecorder, OnRecorderEnd: m.EndRecorder,
		OnCommit:    m.enqueueCommitted,
		OnTruncated: m.RecordTruncated,
		Readiness:   m.AuditReady,
		Metadata: func() MetadataV2 {
			return MetadataV2{NodeID: nodeID, NodeName: m.nodeName, NodeIP: m.nodeIP}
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
	volumeID, _, ok := m.localVolumeForPath(item.path)
	finalizer := m.finalizers[volumeID]
	if !ok && m.finalizer != nil {
		finalizer = m.finalizer
	}
	if finalizer == nil {
		m.releaseInflight(item.base)
		return
	}
	prepared, err := finalizer.Prepare(m.ctx, item.path, false)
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
	if err := finalizer.Submit(context.Background(), item.base, prepared); err != nil {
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
	scanAll := func(enqueue func(string) error) error {
		for _, recovery := range m.recoveries {
			if err := recovery.ScanEach(ctx, enqueue); err != nil {
				return err
			}
		}
		return nil
	}
	if err := scanAll(func(path string) error {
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
			err := scanAll(func(path string) error {
				return m.enqueueRecoveredPeriodic(ctx, path)
			})
			if err == nil {
				err = m.recoverSeparateReceiverRoot(ctx)
			}
			if err == nil && m.receiver != nil {
				err = m.receiver.RecoverDeleteOperations(ctx)
			}
			if err == nil {
				err = m.recoverRemoteDeleteJournals(ctx)
			}
			if err != nil {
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

func (m *Manager) recoverSeparateReceiverRoot(ctx context.Context) error {
	if m == nil || m.receiver == nil || m.receiverFinalizer == nil {
		return nil
	}
	receiverRoot := strings.TrimSpace(m.static.ReceiverRootDir)
	if receiverRoot == "" {
		receiverRoot = m.static.RootDir
	}
	receiverRoot, err := filepath.Abs(receiverRoot)
	if err != nil {
		return err
	}
	for _, volume := range m.localStorageVolumes() {
		localRoot, err := filepath.Abs(volume.RootDir)
		if err != nil {
			return err
		}
		if localRoot == receiverRoot {
			// The regular local scanner already covers this root.
			return nil
		}
	}
	return m.receiver.Recover(ctx)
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
