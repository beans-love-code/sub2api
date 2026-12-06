package requestaudit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestSelectNodeIPPrefersGlobalUnicastIPv4(t *testing.T) {
	addresses := []net.Addr{
		&net.IPNet{IP: net.ParseIP("::1"), Mask: net.CIDRMask(128, 128)},
		&net.IPNet{IP: net.ParseIP("2001:db8::10"), Mask: net.CIDRMask(64, 128)},
		&net.IPNet{IP: net.ParseIP("127.0.0.1"), Mask: net.CIDRMask(8, 32)},
		&net.IPNet{IP: net.ParseIP("10.20.30.40"), Mask: net.CIDRMask(24, 32)},
	}

	require.Equal(t, "10.20.30.40", selectNodeIP(addresses))
}

func TestSelectNodeIPFallsBackToGlobalUnicastIPv6(t *testing.T) {
	addresses := []net.Addr{
		&net.IPNet{IP: net.ParseIP("169.254.1.2"), Mask: net.CIDRMask(16, 32)},
		&net.IPNet{IP: net.ParseIP("2001:db8::20"), Mask: net.CIDRMask(64, 128)},
	}

	require.Equal(t, "2001:db8::20", selectNodeIP(addresses))
}

func TestAuditManagerRecoversReadyAndProcessingSpoolsOnStart(t *testing.T) {
	for _, spoolState := range []string{"ready", "processing"} {
		t.Run(spoolState, func(t *testing.T) {
			root := t.TempDir()
			readyPath := createFinalizerTestSpool(t, root, "restart-"+spoolState)
			spoolPath := readyPath
			if spoolState == "processing" {
				spoolPath = strings.TrimSuffix(readyPath, ".ready") + ".processing"
				require.NoError(t, os.Rename(readyPath, spoolPath))
			}
			repository := &managerRecoveryRepository{upserted: make(chan FileIndex, 1)}
			manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
				Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4,
				MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 60,
			}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, repository)

			require.NoError(t, manager.Start(context.Background()))
			t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })

			var index FileIndex
			select {
			case index = <-repository.upserted:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for recovered spool to be indexed")
			}
			payload, err := manager.ReadFile(index.FilePath)
			require.NoError(t, err)
			record, err := ValidateRecordFile(payload, index)
			require.NoError(t, err)
			require.Equal(t, "restart-"+spoolState, record.RequestID)
			require.NoFileExists(t, spoolPath)
			require.NoFileExists(t, strings.TrimSuffix(spoolPath, filepath.Ext(spoolPath))+".ready")
		})
	}
}

func TestAuditManagerRetriesReceiverSpoolsAfterRepositoryFailure(t *testing.T) {
	root := t.TempDir()
	receiverRoot := t.TempDir()
	repository := &retryingReceiverRepository{failed: make(chan struct{}, 1), upserted: make(chan FileIndex, 1)}
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, ReceiverEnabled: true, ReceiverRootDir: receiverRoot,
		ReceiverToken: "receiver-token-with-enough-entropy-for-tests", WorkerCount: 1, QueueSize: 4,
		MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 1,
	}}, nil, repository)
	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })

	readyPath := createFinalizerTestSpool(t, receiverRoot, "receiver-retry-after-db-failure")
	select {
	case <-repository.failed:
	case <-time.After(3 * time.Second):
		t.Fatal("receiver spool was not attempted")
	}

	var index FileIndex
	select {
	case index = <-repository.upserted:
	case <-time.After(5 * time.Second):
		t.Fatal("receiver spool was not retried after repository recovery")
	}
	require.Equal(t, "receiver-retry-after-db-failure", index.RequestID)
	require.NoFileExists(t, readyPath)
	require.NoFileExists(t, strings.TrimSuffix(readyPath, filepath.Ext(readyPath))+".failed")
}

func TestAuditManagerRetriesReceiverDeleteRestore(t *testing.T) {
	root := t.TempDir()
	receiverRoot := t.TempDir()
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, ReceiverEnabled: true, ReceiverRootDir: receiverRoot,
		ReceiverToken: "receiver-token-with-enough-entropy-for-tests", WorkerCount: 1, QueueSize: 4,
		MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 1,
	}}, nil, &memoryFileRepository{})
	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })

	operationID := uuid.NewString()
	original := filepath.Join(receiverRoot, "audit.body")
	require.NoError(t, os.WriteFile(original, []byte("audit body"), 0o640))
	require.NoError(t, manager.receiver.stageDeleteOperation("receiver", operationID, []string{"audit.body"}))
	require.NoError(t, os.WriteFile(original, []byte("restore conflict"), 0o640))
	require.Error(t, manager.receiver.restoreDeleteOperation("receiver", operationID))
	require.NoError(t, os.Remove(original))

	deadline := time.After(4 * time.Second)
	opDir := filepath.Join(receiverRoot, ".trash", "remote-"+operationID)
	for {
		body, err := os.ReadFile(original)
		_, opDirErr := os.Stat(opDir)
		if err == nil && string(body) == "audit body" && errors.Is(opDirErr, os.ErrNotExist) {
			return
		}
		select {
		case <-deadline:
			t.Fatal("receiver did not retry the requested delete restore")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

type retryingReceiverRepository struct {
	attempts atomic.Int32
	failed   chan struct{}
	upserted chan FileIndex
}

func (r *retryingReceiverRepository) Upsert(_ context.Context, index FileIndex) (int64, error) {
	return r.upsert(index)
}

func (r *retryingReceiverRepository) UpsertBatch(_ context.Context, indexes []FileIndex) error {
	for _, index := range indexes {
		if _, err := r.upsert(index); err != nil {
			return err
		}
	}
	return nil
}

func (r *retryingReceiverRepository) upsert(index FileIndex) (int64, error) {
	if r.attempts.Add(1) == 1 {
		r.failed <- struct{}{}
		return 0, errors.New("temporary database outage")
	}
	r.upserted <- index
	return int64(r.attempts.Load()), nil
}

type managerRecoveryRepository struct {
	upserted chan FileIndex
}

func (r *managerRecoveryRepository) Upsert(_ context.Context, index FileIndex) (int64, error) {
	r.upserted <- index
	return 1, nil
}

type blockingManagerRepository struct {
	started     chan struct{}
	release     chan struct{}
	releaseOnce sync.Once
	attempts    atomic.Int32
}

func newBlockingManagerRepository() *blockingManagerRepository {
	return &blockingManagerRepository{started: make(chan struct{}, 16), release: make(chan struct{})}
}

func (r *blockingManagerRepository) Upsert(ctx context.Context, _ FileIndex) (int64, error) {
	r.attempts.Add(1)
	r.started <- struct{}{}
	select {
	case <-r.release:
		return int64(r.attempts.Load()), nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (r *blockingManagerRepository) Release() {
	r.releaseOnce.Do(func() { close(r.release) })
}

type retryManagerRepository struct {
	attempts atomic.Int32
	success  chan struct{}
}

type batchManagerRepository struct {
	mu            sync.Mutex
	batches       [][]FileIndex
	batchCalls    chan []FileIndex
	singleUpserts atomic.Int32
	err           error
}

type blockingBatchManagerRepository struct {
	started     chan struct{}
	release     chan struct{}
	returned    chan struct{}
	releaseOnce sync.Once
}

func newBlockingBatchManagerRepository() *blockingBatchManagerRepository {
	return &blockingBatchManagerRepository{
		started: make(chan struct{}, 1), release: make(chan struct{}), returned: make(chan struct{}),
	}
}

func (r *blockingBatchManagerRepository) Upsert(context.Context, FileIndex) (int64, error) {
	return 0, errors.New("single request audit upsert is disabled")
}

func (r *blockingBatchManagerRepository) UpsertBatch(context.Context, []FileIndex) error {
	r.started <- struct{}{}
	<-r.release
	close(r.returned)
	return nil
}

func (r *blockingBatchManagerRepository) Release() {
	r.releaseOnce.Do(func() { close(r.release) })
}

func newBatchManagerRepository(err error) *batchManagerRepository {
	return &batchManagerRepository{batchCalls: make(chan []FileIndex, 16), err: err}
}

func (r *batchManagerRepository) Upsert(context.Context, FileIndex) (int64, error) {
	r.singleUpserts.Add(1)
	return 0, errors.New("single request audit upsert is disabled")
}

func (r *batchManagerRepository) UpsertBatch(_ context.Context, indexes []FileIndex) error {
	batch := append([]FileIndex(nil), indexes...)
	r.mu.Lock()
	r.batches = append(r.batches, batch)
	r.mu.Unlock()
	r.batchCalls <- batch
	return r.err
}

func (r *batchManagerRepository) batchCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.batches)
}

func (r *retryManagerRepository) Upsert(_ context.Context, _ FileIndex) (int64, error) {
	attempt := r.attempts.Add(1)
	if attempt == 1 {
		return 0, errors.New("transient index failure")
	}
	select {
	case r.success <- struct{}{}:
	default:
	}
	return int64(attempt), nil
}

func TestAuditManagerStartupRecoveryAdmitsBacklogWithoutDrops(t *testing.T) {
	root := t.TempDir()
	for index := 0; index < 3; index++ {
		createFinalizerTestSpool(t, root, fmt.Sprintf("startup-backlog-%d", index))
	}
	repository := newBlockingManagerRepository()
	t.Cleanup(repository.Release)
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 1,
		MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 60,
	}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, repository)

	startedAt := time.Now()
	require.NoError(t, manager.Start(context.Background()))
	require.Less(t, time.Since(startedAt), time.Second)
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })

	select {
	case <-repository.started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for startup recovery worker")
	}
	require.Zero(t, manager.ProcessingStatus().Spool.Dropped)
	repository.Release()
	require.Eventually(t, func() bool {
		return manager.ProcessingStatus().Spool.Finalized == 3
	}, 3*time.Second, 10*time.Millisecond)
}

func TestAuditManagerStopCancelsBlockedStartupAdmission(t *testing.T) {
	root := t.TempDir()
	for index := 0; index < 3; index++ {
		createFinalizerTestSpool(t, root, fmt.Sprintf("stop-blocked-startup-%d", index))
	}
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 1,
		MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 60,
	}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, &memoryFileRepository{})
	manager.static.WorkerCount = 0

	require.NoError(t, manager.Start(context.Background()))
	require.Eventually(t, func() bool { return len(manager.queue) == 1 }, time.Second, 10*time.Millisecond)
	stopCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, manager.Stop(stopCtx))
	require.Zero(t, manager.ProcessingStatus().Spool.Dropped)
	manager.queueMu.Lock()
	require.Empty(t, manager.queued)
	require.Empty(t, manager.inflight)
	manager.queueMu.Unlock()
}

func TestAuditManagerRestartClearsQueuedReservation(t *testing.T) {
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: t.TempDir(), WorkerCount: 1, QueueSize: 1,
		ScanIntervalSeconds: 60,
	}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, &memoryFileRepository{})
	manager.static.WorkerCount = 0
	base := filepath.Join(manager.static.RootDir, ".spool", "00", "restart-reservation")

	require.NoError(t, manager.Start(context.Background()))
	require.True(t, manager.Enqueue(base+".ready"))
	require.Len(t, manager.queue, 1)
	require.NoError(t, manager.Stop(context.Background()))

	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })
	require.True(t, manager.Enqueue(base+".failed"))
	require.Len(t, manager.queue, 1)
}

func TestAuditManagerEnqueueDeduplicatesQueuedAndInflightBySpoolBase(t *testing.T) {
	t.Run("queued", func(t *testing.T) {
		manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
			Enabled: true, RootDir: t.TempDir(), WorkerCount: 1, QueueSize: 4,
			ScanIntervalSeconds: 60,
		}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, &memoryFileRepository{})
		manager.static.WorkerCount = 0
		require.NoError(t, manager.Start(context.Background()))
		t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })
		base := filepath.Join(manager.static.RootDir, ".spool", "00", "queued-dedup")

		require.True(t, manager.Enqueue(base+".ready"))
		require.True(t, manager.Enqueue(base+".failed"))
		require.Len(t, manager.queue, 1)
		require.Zero(t, manager.ProcessingStatus().Spool.Dropped)
	})

	t.Run("inflight", func(t *testing.T) {
		root := t.TempDir()
		ready := createFinalizerTestSpool(t, root, "inflight-dedup")
		repository := newBlockingManagerRepository()
		t.Cleanup(repository.Release)
		manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
			Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4,
			MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 60,
		}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, repository)
		require.NoError(t, manager.Start(context.Background()))
		t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })

		select {
		case <-repository.started:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for inflight spool")
		}
		require.True(t, manager.Enqueue(spoolBase(ready)+".failed"))
		require.Empty(t, manager.queue)
		require.Zero(t, manager.ProcessingStatus().Spool.Dropped)
		repository.Release()
	})
}

func TestAuditManagerWorkerWithoutFinalizerReleasesInflightBase(t *testing.T) {
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: t.TempDir(), WorkerCount: 1, QueueSize: 1,
	}}, nil, nil)
	manager.queue = make(chan auditQueueItem, 1)
	manager.ctx, manager.cancel = context.WithCancel(context.Background())
	manager.workers.Add(1)
	go manager.runWorker()
	defer func() {
		manager.cancel()
		manager.workers.Wait()
	}()
	base := filepath.Join(manager.static.RootDir, ".spool", "00", "nil-finalizer")

	require.True(t, manager.Enqueue(base+".ready"))
	require.Eventually(t, func() bool {
		manager.queueMu.Lock()
		defer manager.queueMu.Unlock()
		_, queued := manager.queued[base]
		_, inflight := manager.inflight[base]
		return !queued && !inflight
	}, time.Second, 10*time.Millisecond)
	require.True(t, manager.Enqueue(base+".failed"))
}

func TestAuditManagerMiddlewareOptionsEnqueuesCommittedSpoolImmediately(t *testing.T) {
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: t.TempDir(), WorkerCount: 1, QueueSize: 1,
	}}, nil, nil)
	manager.queue = make(chan auditQueueItem, 1)
	options := manager.MiddlewareOptions()
	require.NotNil(t, options.OnCommit)

	first := filepath.Join(manager.static.RootDir, ".spool", "00", "first.ready")
	require.True(t, options.OnCommit(first))
	require.Len(t, manager.queue, 1)

	second := filepath.Join(manager.static.RootDir, ".spool", "00", "second.ready")
	require.False(t, options.OnCommit(second))
	require.Equal(t, int64(1), manager.ProcessingStatus().Spool.Deferred)
	require.Zero(t, manager.ProcessingStatus().Spool.Dropped)
}

func TestAuditManagerCompletionMetricsCountSuccessfulItems(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	manager.completeQueueItem("successful-item", nil)
	manager.completeQueueItem("failed-item", errors.New("index failed"))

	metrics := manager.ProcessingStatus().Spool
	require.Equal(t, int64(1), metrics.Completed)
	require.Equal(t, int64(1), metrics.Finalized)
	require.Equal(t, int64(1), metrics.Failed)
}

func TestAuditManagerMiddlewareOptionsCountTruncatedRecorders(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	options := manager.MiddlewareOptions()
	require.NotNil(t, options.OnTruncated)

	options.OnTruncated()

	require.Equal(t, int64(1), manager.ProcessingStatus().Spool.Truncated)
}

func TestAuditManagerPeriodicDefersSameSpoolOnlyOnce(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	manager.queue = make(chan auditQueueItem, 1)
	manager.queue <- auditQueueItem{path: "already-full", base: "already-full"}
	path := filepath.Join(t.TempDir(), "pending.ready")

	require.NoError(t, manager.enqueueRecoveredPeriodic(context.Background(), path))
	require.NoError(t, manager.enqueueRecoveredPeriodic(context.Background(), path))

	require.Equal(t, int64(1), manager.ProcessingStatus().Spool.Deferred)
}

func TestAuditManagerPeriodicQueueFullDefersWithoutDropping(t *testing.T) {
	root := t.TempDir()
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 1,
		MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 1,
	}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, &memoryFileRepository{})
	manager.static.WorkerCount = 0
	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })
	createFinalizerTestSpool(t, root, "periodic-full-first")
	createFinalizerTestSpool(t, root, "periodic-full-second")

	require.Eventually(t, func() bool {
		return manager.ProcessingStatus().Spool.Deferred > 0
	}, 3*time.Second, 20*time.Millisecond)
	require.Zero(t, manager.ProcessingStatus().Spool.Dropped)
}

func TestAuditManagerPeriodicScanDoesNotDuplicateQueuedSpool(t *testing.T) {
	root := t.TempDir()
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4,
		MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 1,
	}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, &memoryFileRepository{})
	manager.static.WorkerCount = 0
	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })
	createFinalizerTestSpool(t, root, "periodic-dedup")

	require.Eventually(t, func() bool { return len(manager.queue) == 1 }, 2*time.Second, 20*time.Millisecond)
	time.Sleep(1200 * time.Millisecond)
	require.Len(t, manager.queue, 1)
	require.Zero(t, manager.ProcessingStatus().Spool.Deferred)
	require.Zero(t, manager.ProcessingStatus().Spool.Dropped)
}

func TestAuditManagerProcessingCompletionReleasesBaseForRetry(t *testing.T) {
	root := t.TempDir()
	createFinalizerTestSpool(t, root, "retry-after-completion")
	repository := &retryManagerRepository{success: make(chan struct{}, 1)}
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 1,
		MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 1,
	}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, repository)
	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })

	select {
	case <-repository.success:
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for failed spool retry")
	}
	require.Equal(t, int32(2), repository.attempts.Load())
	require.Eventually(t, func() bool {
		return manager.ProcessingStatus().Spool.Finalized == 1
	}, time.Second, 10*time.Millisecond)
}

func TestAuditManagerBatchesOneHundredPreparedIndexes(t *testing.T) {
	root := t.TempDir()
	repository := newBatchManagerRepository(nil)
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 128,
		MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 60,
	}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, repository)
	manager.finalizerOptions.FlushInterval = time.Hour
	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })
	for index := 0; index < 100; index++ {
		ready := createFinalizerTestSpool(t, root, fmt.Sprintf("batch-hundred-%03d", index))
		require.True(t, manager.Enqueue(ready))
	}

	select {
	case batch := <-repository.batchCalls:
		require.Len(t, batch, 100)
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for 100-item request audit batch")
	}
	require.Eventually(t, func() bool {
		return manager.ProcessingStatus().Spool.Finalized == 100
	}, 4*time.Second, 10*time.Millisecond)
	require.Equal(t, 1, repository.batchCount())
	require.Zero(t, repository.singleUpserts.Load())
}

func TestAuditManagerFlushesPreparedIndexesAfterTwoHundredMilliseconds(t *testing.T) {
	root := t.TempDir()
	repository := newBatchManagerRepository(nil)
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4,
		MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 60,
	}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, repository)
	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })
	ready := createFinalizerTestSpool(t, root, "timer-flush")
	startedAt := time.Now()
	require.True(t, manager.Enqueue(ready))

	select {
	case <-repository.batchCalls:
		require.GreaterOrEqual(t, time.Since(startedAt), 150*time.Millisecond)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for request audit timer flush")
	}
	require.Zero(t, repository.singleUpserts.Load())
}

func TestAuditManagerIsolatesCorruptSpoolFromPreparedBatch(t *testing.T) {
	root := t.TempDir()
	repository := newBatchManagerRepository(nil)
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4,
		MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 60,
	}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, repository)
	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })
	valid := createFinalizerTestSpool(t, root, "valid-beside-corrupt")
	corrupt := filepath.Join(filepath.Dir(valid), "corrupt-beside-valid.ready")
	require.NoError(t, os.WriteFile(corrupt, []byte("not-a-spool"), 0o640))
	require.True(t, manager.Enqueue(corrupt))
	require.True(t, manager.Enqueue(valid))

	select {
	case batch := <-repository.batchCalls:
		require.Len(t, batch, 1)
		require.Equal(t, "valid-beside-corrupt", batch[0].RequestID)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for valid request audit batch")
	}
	require.FileExists(t, spoolBase(corrupt)+".quarantine")
	require.Eventually(t, func() bool {
		return manager.ProcessingStatus().Spool.Finalized == 1 && manager.ProcessingStatus().Spool.Failed == 1
	}, time.Second, 10*time.Millisecond)
}

func TestAuditManagerMovesWholeFailedBatchToFailedSpools(t *testing.T) {
	root := t.TempDir()
	repository := newBatchManagerRepository(errors.New("database unavailable"))
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4,
		MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 60,
	}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, repository)
	manager.finalizerOptions.BatchSize = 2
	manager.finalizerOptions.FlushInterval = time.Hour
	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })
	first := createFinalizerTestSpool(t, root, "failed-batch-one")
	second := createFinalizerTestSpool(t, root, "failed-batch-two")
	require.True(t, manager.Enqueue(first))
	require.True(t, manager.Enqueue(second))

	select {
	case batch := <-repository.batchCalls:
		require.Len(t, batch, 2)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for failed request audit batch")
	}
	require.Eventually(t, func() bool {
		return fileExists(spoolBase(first)+".failed") && fileExists(spoolBase(second)+".failed")
	}, time.Second, 10*time.Millisecond)
	require.Zero(t, repository.singleUpserts.Load())
}

func TestAuditManagerStopFlushesPreparedIndexesBeforeReturning(t *testing.T) {
	root := t.TempDir()
	repository := newBatchManagerRepository(nil)
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4,
		MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 60,
	}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, repository)
	manager.finalizerOptions.FlushInterval = time.Hour
	require.NoError(t, manager.Start(context.Background()))
	ready := createFinalizerTestSpool(t, root, "stop-flush")
	base := spoolBase(ready)
	manager.beginInflight(base)
	prepared, err := manager.finalizer.Prepare(manager.ctx, ready, false)
	require.NoError(t, err)
	require.NoError(t, manager.finalizer.Submit(manager.ctx, base, prepared))
	processing := spoolBase(ready) + ".processing"
	require.FileExists(t, processing)

	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, manager.Stop(stopCtx))

	select {
	case batch := <-repository.batchCalls:
		require.Len(t, batch, 1)
	case <-time.After(time.Second):
		t.Fatal("stop returned without flushing prepared request audit index")
	}
	require.NoFileExists(t, processing)
	require.Zero(t, repository.singleUpserts.Load())
}

func TestAuditManagerPreparedBatchKeepsProcessingLockUntilFlush(t *testing.T) {
	root := t.TempDir()
	repository := newBatchManagerRepository(nil)
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4,
		MaxRecordBytes: 1 << 20, StaleOpenAfterSeconds: 1, ScanIntervalSeconds: 60,
	}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, repository)
	manager.finalizerOptions.FlushInterval = time.Hour
	require.NoError(t, manager.Start(context.Background()))
	ready := createFinalizerTestSpool(t, root, "locked-until-flush")
	base := spoolBase(ready)
	manager.beginInflight(base)
	prepared, err := manager.finalizer.Prepare(manager.ctx, ready, false)
	require.NoError(t, err)
	require.NoError(t, manager.finalizer.Submit(manager.ctx, base, prepared))
	processing := base + ".processing"
	stale := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(processing, stale, stale))

	var recovered []string
	require.NoError(t, manager.recovery.ScanEach(context.Background(), func(path string) error {
		recovered = append(recovered, path)
		return nil
	}))
	require.Empty(t, recovered)
	require.FileExists(t, processing)
	require.NoError(t, manager.Stop(context.Background()))
	require.NoFileExists(t, processing)
}

func TestAuditManagerStopCancelsContextIgnoringActiveBatch(t *testing.T) {
	root := t.TempDir()
	repository := newBlockingBatchManagerRepository()
	t.Cleanup(repository.Release)
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4,
		MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 60,
	}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, repository)
	manager.finalizerOptions.BatchSize = 1
	require.NoError(t, manager.Start(context.Background()))
	ready := createFinalizerTestSpool(t, root, "retry-stop-after-timeout")
	base := spoolBase(ready)
	manager.beginInflight(base)
	prepared, err := manager.finalizer.Prepare(manager.ctx, ready, false)
	require.NoError(t, err)
	require.NoError(t, manager.finalizer.Submit(manager.ctx, base, prepared))
	select {
	case <-repository.started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for blocked request audit batch")
	}

	stopCtx, cancelStop := context.WithTimeout(context.Background(), time.Second)
	defer cancelStop()
	require.NoError(t, manager.Stop(stopCtx))
	select {
	case <-manager.finalizer.coordinatorDone:
	default:
		t.Fatal("manager Stop returned before the request audit coordinator exited")
	}
	require.NoFileExists(t, base+".processing")
	failedPath := base + ".failed"
	require.FileExists(t, failedPath)
	requireFinalizerSpoolUnlocked(t, failedPath)
	repository.Release()
	select {
	case <-repository.returned:
	case <-time.After(time.Second):
		t.Fatal("timed out cleaning up context-ignoring manager repository")
	}
	require.False(t, manager.ProcessingStatus().Started)
}

func TestAuditManagerStopSignalsCoordinatorAfterContextExpiresWhileWaitingForWorkers(t *testing.T) {
	root := t.TempDir()
	repository := newBatchManagerRepository(nil)
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4,
		MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 60,
	}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, repository)
	manager.finalizerOptions.FlushInterval = time.Hour
	require.NoError(t, manager.Start(context.Background()))
	ready := createFinalizerTestSpool(t, root, "expired-while-waiting-workers")
	base := spoolBase(ready)
	manager.beginInflight(base)
	prepared, err := manager.finalizer.Prepare(manager.ctx, ready, false)
	require.NoError(t, err)
	require.NoError(t, manager.finalizer.Submit(manager.ctx, base, prepared))

	workersRelease := make(chan struct{})
	manager.workers.Add(1)
	go func() {
		<-workersRelease
		manager.workers.Done()
	}()
	stopCtx, cancelStop := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelStop()
	require.ErrorIs(t, manager.Stop(stopCtx), context.DeadlineExceeded)
	manager.lifecycleMu.Lock()
	firstStop := manager.lifecycleStop
	manager.lifecycleMu.Unlock()
	require.NotNil(t, firstStop)
	require.Same(t, stopCtx, firstStop.ctx)

	secondObserved := make(chan struct{})
	secondStopDone := make(chan error, 1)
	go func() {
		secondStopDone <- manager.Stop(&observedContext{
			Context: context.Background(), observed: secondObserved,
		})
	}()
	select {
	case <-secondObserved:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for second manager Stop")
	}
	manager.lifecycleMu.Lock()
	require.Same(t, firstStop, manager.lifecycleStop)
	manager.lifecycleMu.Unlock()

	close(workersRelease)
	select {
	case <-manager.finalizer.coordinatorDone:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("expired manager Stop context did not signal the request audit coordinator")
	}
	require.NoError(t, <-secondStopDone)
	require.NoFileExists(t, base+".processing")
	failedPath := base + ".failed"
	require.FileExists(t, failedPath)
	requireFinalizerSpoolUnlocked(t, failedPath)
	require.NoError(t, manager.Stop(context.Background()))
	require.False(t, manager.ProcessingStatus().Started)

	require.NoError(t, manager.Start(context.Background()))
	manager.lifecycleMu.Lock()
	require.Nil(t, manager.lifecycleStop)
	manager.lifecycleMu.Unlock()
	require.NoError(t, manager.Stop(context.Background()))
}

func TestAuditManagerStopCompletesLifecycleAfterAllCallersTimeout(t *testing.T) {
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: t.TempDir(), WorkerCount: 1, QueueSize: 4,
		MaxRecordBytes: 1 << 20, ScanIntervalSeconds: 60,
	}}, &memoryRuntimeStore{cfg: RuntimeConfig{CaptureEnabled: true}}, &memoryFileRepository{})
	require.NoError(t, manager.Start(context.Background()))
	manager.beginInflight("background-stop-cleanup")

	workersRelease := make(chan struct{})
	manager.workers.Add(1)
	go func() {
		<-workersRelease
		manager.workers.Done()
	}()
	firstCtx, cancelFirst := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelFirst()
	require.ErrorIs(t, manager.Stop(firstCtx), context.DeadlineExceeded)
	manager.lifecycleMu.Lock()
	state := manager.lifecycleStop
	manager.lifecycleMu.Unlock()
	require.NotNil(t, state)

	secondObserved := make(chan struct{})
	secondBaseCtx, cancelSecond := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelSecond()
	secondStopDone := make(chan error, 1)
	go func() {
		secondStopDone <- manager.Stop(&observedContext{
			Context: secondBaseCtx, observed: secondObserved,
		})
	}()
	select {
	case <-secondObserved:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for second expiring manager Stop")
	}
	require.ErrorIs(t, <-secondStopDone, context.DeadlineExceeded)
	manager.lifecycleMu.Lock()
	require.Same(t, state, manager.lifecycleStop)
	manager.lifecycleMu.Unlock()

	close(workersRelease)
	select {
	case <-state.done:
	case <-time.After(time.Second):
		t.Fatal("manager stop lifecycle depended on a live Stop caller")
	}
	require.NoError(t, state.err)
	require.False(t, manager.ProcessingStatus().Started)
	manager.queueMu.Lock()
	require.Empty(t, manager.queued)
	require.Empty(t, manager.inflight)
	manager.queueMu.Unlock()

	require.NoError(t, manager.Start(context.Background()))
	manager.lifecycleMu.Lock()
	require.Nil(t, manager.lifecycleStop)
	manager.lifecycleMu.Unlock()
	require.NoError(t, manager.Stop(context.Background()))
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func TestAuditManagerStartsWhenStaticSwitchIsDisabled(t *testing.T) {
	root := filepath.Join(t.TempDir(), "request-audit")
	cfg := &config.Config{RequestAudit: config.RequestAuditConfig{Enabled: false, RootDir: root}}
	m := NewManager(cfg, nil, &memoryFileRepository{})
	require.NoError(t, m.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, m.Stop(context.Background())) })
	require.Eventually(t, func() bool { return m.ProcessingStatus().Started }, time.Second, 10*time.Millisecond)
	status := m.ProcessingStatus()
	require.False(t, status.Enabled)
	require.True(t, status.Started)
	_, err := os.Stat(root)
	require.NoError(t, err)
}

func TestAuditManagerDiscoversStartupVolumesOnceForBothRouters(t *testing.T) {
	root := filepath.Join(t.TempDir(), "request-audit")
	explicitMount := newAuditTestMount(t)
	mountPoint := newAuditTestMount(t)
	providerCalls := 0
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, AutoDiscoverVolumes: true,
		Volumes:         []config.RequestAuditVolumeConfig{{ID: "explicit", RootDir: filepath.Join(explicitMount, "audit"), MountPoint: explicitMount}},
		ReceiverEnabled: true, ReceiverToken: "receiver-token-with-enough-entropy-for-tests",
		WorkerCount: 1, QueueSize: 4, MaxRecordBytes: 1 << 20,
	}}, nil, &memoryFileRepository{})
	manager.partitionProvider = func() ([]requestAuditPartition, error) {
		providerCalls++
		return []requestAuditPartition{{
			device: "/dev/test-audit", mountPoint: mountPoint, filesystem: "ext4", identity: "startup-test-fs", options: []string{"rw"},
		}}, nil
	}
	manager.mountPointPresent = func(path string) (bool, error) { return path == mountPoint || path == explicitMount, nil }

	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })

	volumes := manager.localStorageVolumes()
	require.Len(t, volumes, 3)
	require.Equal(t, 1, providerCalls)
	var discovered StorageVolume
	for _, volume := range volumes {
		if volume.MountPoint == mountPoint {
			discovered = volume
		}
	}
	require.NotEmpty(t, discovered.ID)
	require.Contains(t, volumes, StorageVolume{ID: "default", RootDir: root})
	require.Contains(t, volumes, StorageVolume{ID: "explicit", RootDir: filepath.Join(explicitMount, "audit"), MountPoint: explicitMount})
	require.Contains(t, manager.volumeRoots, discovered.ID)
	require.Contains(t, manager.finalizers, discovered.ID)
	require.Contains(t, manager.recoveries, discovered.ID)
	require.Contains(t, manager.storageRouter.volumes, discovered)
	require.Contains(t, manager.receiver.storageRouter.volumes, discovered)
	require.NotNil(t, manager.receiver.finalizers[discovered.ID])
	_, ok := manager.receiver.volumeRoots[discovered.ID]
	require.True(t, ok)

	_ = manager.localStorageVolumes()
	require.Equal(t, 1, providerCalls, "volume discovery must not rescan after startup")
}

func TestAuditManagerSkipsVolumeDiscoveryWhenDisabled(t *testing.T) {
	root := t.TempDir()
	mountPoint := newAuditTestMount(t)
	providerCalls := 0
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, AutoDiscoverVolumes: false,
		Volumes:     []config.RequestAuditVolumeConfig{{ID: "explicit", RootDir: filepath.Join(mountPoint, "audit"), MountPoint: mountPoint}},
		WorkerCount: 1, QueueSize: 4, MaxRecordBytes: 1 << 20,
	}}, nil, &memoryFileRepository{})
	manager.partitionProvider = func() ([]requestAuditPartition, error) {
		providerCalls++
		return nil, nil
	}
	manager.mountPointPresent = func(path string) (bool, error) { return path == mountPoint, nil }

	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })

	require.Zero(t, providerCalls)
	require.Equal(t, []StorageVolume{{ID: "explicit", RootDir: filepath.Join(mountPoint, "audit"), MountPoint: mountPoint}}, manager.localStorageVolumes())
	require.Equal(t, []StorageVolume{{ID: "explicit", RootDir: filepath.Join(mountPoint, "audit"), MountPoint: mountPoint}}, manager.storageRouter.volumes)
}

func TestAuditManagerDoesNotDuplicateReceiverRootFilesystem(t *testing.T) {
	mountPoint := newAuditTestMount(t)
	root := filepath.Join(mountPoint, "local-audit")
	receiverRoot := filepath.Join(mountPoint, "receiver-audit")
	providerCalls := 0
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, ReceiverRootDir: receiverRoot, ReceiverEnabled: true,
		ReceiverToken: "receiver-token-with-enough-entropy-for-tests", AutoDiscoverVolumes: true,
		WorkerCount: 1, QueueSize: 4, MaxRecordBytes: 1 << 20,
	}}, nil, &memoryFileRepository{})
	manager.partitionProvider = func() ([]requestAuditPartition, error) {
		providerCalls++
		return []requestAuditPartition{{
			device: "/dev/test-shared", mountPoint: mountPoint, filesystem: "ext4", identity: "shared-fs", options: []string{"rw"},
		}}, nil
	}
	manager.mountPointPresent = func(path string) (bool, error) { return path == mountPoint, nil }

	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })

	require.Equal(t, 1, providerCalls)
	require.Equal(t, []StorageVolume{{ID: "default", RootDir: root}}, manager.localStorageVolumes())
	require.Equal(t, []StorageVolume{{ID: "receiver", RootDir: receiverRoot}}, manager.receiver.storageRouter.volumes)
	require.Equal(t, map[string]string{"receiver": receiverRoot}, manager.receiver.volumeRoots)
}

func TestAuditManagerKeepsSeparateReceiverRootOutOfLocalCaptureVolumes(t *testing.T) {
	systemMount := newAuditTestMount(t)
	receiverMount := newAuditTestMount(t)
	root := filepath.Join(systemMount, "local-audit")
	receiverRoot := filepath.Join(receiverMount, "receiver-audit")
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, ReceiverRootDir: receiverRoot, ReceiverEnabled: true,
		ReceiverToken: "receiver-token-with-enough-entropy-for-tests", AutoDiscoverVolumes: true,
		WorkerCount: 1, QueueSize: 4, MaxRecordBytes: 1 << 20,
	}}, nil, &memoryFileRepository{})
	manager.partitionProvider = func() ([]requestAuditPartition, error) {
		return []requestAuditPartition{
			{device: "/dev/system", mountPoint: systemMount, filesystem: "ext4", identity: "system-fs", options: []string{"rw"}},
			{device: "/dev/receiver", mountPoint: receiverMount, filesystem: "xfs", identity: "receiver-fs", options: []string{"rw"}},
		}, nil
	}
	manager.mountPointPresent = func(path string) (bool, error) { return path == systemMount || path == receiverMount, nil }

	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })

	require.Equal(t, []StorageVolume{{ID: "default", RootDir: root}}, manager.localStorageVolumes())
	require.ElementsMatch(t, []StorageVolume{
		{ID: "receiver", RootDir: receiverRoot},
		{ID: "default", RootDir: root},
	}, manager.receiver.storageRouter.volumes)
	for _, volume := range manager.localStorageVolumes() {
		require.NotEqual(t, receiverMount, volume.MountPoint)
	}
}

func TestAuditManagerMiddlewareRemainsEnabledWhenStaticSwitchIsDisabled(t *testing.T) {
	m := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{Enabled: false}}, nil, nil)
	options := m.MiddlewareOptions()
	require.True(t, options.Enabled)
}

func TestAuditManagerPublishesRuntimeSnapshotAndStops(t *testing.T) {
	root := filepath.Join(t.TempDir(), "request-audit")
	cfg := &config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4, MaxRecordBytes: 1 << 20,
		StaleOpenAfterSeconds: 60, ScanIntervalSeconds: 1,
	}}
	store := &memoryRuntimeStore{cfg: DefaultRuntimeConfig()}
	m := NewManager(cfg, store, &memoryFileRepository{})
	require.NoError(t, m.Start(context.Background()))
	require.Eventually(t, func() bool { return m.ProcessingStatus().Started }, time.Second, 10*time.Millisecond)
	require.False(t, m.Snapshot().CaptureEnabled())
	_, err := m.UpdateRuntimeConfig(context.Background(), RuntimeConfig{CaptureEnabled: true, ModelAllowlist: []string{"GPT-4o"}})
	require.NoError(t, err)
	require.True(t, m.Snapshot().CaptureEnabled())
	require.True(t, m.Snapshot().AllowsModel("gpt-4o"))
	require.NoError(t, m.Stop(context.Background()))
	require.False(t, m.ProcessingStatus().Started)
}

func TestAuditManagerRepeatedStartPreservesReadiness(t *testing.T) {
	m := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: t.TempDir(), WorkerCount: 1, QueueSize: 4,
	}}, &memoryRuntimeStore{cfg: DefaultRuntimeConfig()}, &memoryFileRepository{})
	require.NoError(t, m.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, m.Stop(context.Background())) })
	require.NoError(t, m.AuditReady())

	require.NoError(t, m.Start(context.Background()))
	require.NoError(t, m.AuditReady())
}

func TestAuditManagerStopMarksUnavailableBeforeWaitingForRecorders(t *testing.T) {
	m := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: t.TempDir(), WorkerCount: 1, QueueSize: 4,
	}}, &memoryRuntimeStore{cfg: DefaultRuntimeConfig()}, &memoryFileRepository{})
	require.NoError(t, m.Start(context.Background()))
	m.BeginRecorder()
	stopDone := make(chan error, 1)
	go func() { stopDone <- m.Stop(context.Background()) }()
	released := false
	defer func() {
		if !released {
			m.EndRecorder()
			<-stopDone
		}
	}()

	require.Eventually(t, func() bool {
		return errors.Is(m.AuditReady(), ErrAuditUnavailable)
	}, time.Second, 10*time.Millisecond)
	m.EndRecorder()
	released = true
	require.NoError(t, <-stopDone)
}

func TestAuditManagerRuntimeLoadFailureRemainsUnavailableForFailClosed(t *testing.T) {
	root := filepath.Join(t.TempDir(), "request-audit")
	store := &memoryRuntimeStore{loadErr: context.DeadlineExceeded}
	m := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4,
	}}, store, &memoryFileRepository{})

	require.NoError(t, m.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, m.Stop(context.Background())) })
	require.ErrorIs(t, m.AuditReady(), ErrAuditUnavailable)
	require.ErrorIs(t, m.MiddlewareOptions().Readiness(), ErrAuditUnavailable)
}

func TestAuditManagerMiddlewareMetadataUsesStableNodeIdentity(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, ".node-id"), []byte("stable-node-id\n"), 0o640))
	m := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4,
	}}, &memoryRuntimeStore{cfg: DefaultRuntimeConfig()}, &memoryFileRepository{})
	require.NoError(t, m.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, m.Stop(context.Background())) })

	metadata := m.MiddlewareOptions().Metadata()

	require.Equal(t, "stable-node-id", metadata.NodeID)
	require.NotEmpty(t, metadata.NodeName)
}

func TestAuditManagerCreatesUniqueNodeIdentityIndependentFromHostname(t *testing.T) {
	first := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: t.TempDir()}}, nil, nil)
	second := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: t.TempDir()}}, nil, nil)

	require.NotEqual(t, first.exportOwner, second.exportOwner)
	require.Equal(t, first.nodeName, second.nodeName)
	_, err := uuid.Parse(first.exportOwner)
	require.NoError(t, err)
	_, err = uuid.Parse(second.exportOwner)
	require.NoError(t, err)
}

func TestAuditManagerPersistsExportOwnerAcrossRestarts(t *testing.T) {
	root := t.TempDir()
	first := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root}}, nil, nil)
	first.exportOwner = "node-before-restart"
	require.NoError(t, first.loadExportOwner())
	require.Equal(t, "node-before-restart", first.exportOwner)

	second := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root}}, nil, nil)
	second.exportOwner = "node-after-restart"
	require.NoError(t, second.loadExportOwner())
	require.Equal(t, "node-before-restart", second.exportOwner)
	require.FileExists(t, filepath.Join(root, ".node-id"))
}

func TestAuditManagerPersistsIdentityOnMountedVolume(t *testing.T) {
	systemRoot := t.TempDir()
	mountPoint := filepath.Join(t.TempDir(), "disk-a")
	volumeRoot := filepath.Join(mountPoint, "request-audit")
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		RootDir: systemRoot,
		Volumes: []config.RequestAuditVolumeConfig{{ID: "disk-a", RootDir: volumeRoot, MountPoint: mountPoint}},
	}}, nil, &memoryFileRepository{})
	manager.mountPointPresent = func(path string) (bool, error) { return path == mountPoint, nil }

	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })

	require.FileExists(t, filepath.Join(volumeRoot, ".node-id"))
	require.NoFileExists(t, filepath.Join(systemRoot, ".node-id"))
}

func TestAuditManagerDoesNotPersistIdentityOnUnavailableConfiguredVolume(t *testing.T) {
	systemRoot := t.TempDir()
	mountPoint := filepath.Join(t.TempDir(), "disk-a")
	volumeRoot := filepath.Join(mountPoint, "request-audit")
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		RootDir: systemRoot,
		Volumes: []config.RequestAuditVolumeConfig{{ID: "disk-a", RootDir: volumeRoot, MountPoint: mountPoint}},
	}}, nil, &memoryFileRepository{})
	manager.mountPointPresent = func(string) (bool, error) { return false, nil }

	err := manager.loadExportOwner()

	require.ErrorContains(t, err, "no request audit storage volumes are available")
	require.NoFileExists(t, filepath.Join(systemRoot, ".node-id"))
	require.NoDirExists(t, volumeRoot)
}

func TestAuditManagerAllowsLocalThresholdWithoutOverflowDestination(t *testing.T) {
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		RootDir: t.TempDir(), DiskThresholdPercent: 90,
	}}, nil, nil)

	require.NoError(t, manager.initializeStorage())
	require.NotNil(t, manager.storageRouter)
}

func TestAuditManagerReadsLegacyStorageNodeFromExportOwner(t *testing.T) {
	root := t.TempDir()
	relativePath := filepath.Join("2026", "12", "legacy.json")
	payload := []byte(`{"request_id":"legacy"}`)
	fullPath := filepath.Join(root, relativePath)
	require.NoError(t, os.MkdirAll(filepath.Dir(fullPath), 0o750))
	require.NoError(t, os.WriteFile(fullPath, payload, 0o640))
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		RootDir: root, NodeID: "stable-node-id",
	}}, nil, nil)
	manager.exportOwner = "legacy-export-owner"
	manager.volumeRoots["default"] = root

	actual, err := manager.ReadIndexedFile(context.Background(), FileIndex{
		StorageNodeID: "legacy-export-owner", StorageVolumeID: "default", FilePath: filepath.ToSlash(relativePath),
	})

	require.NoError(t, err)
	require.Equal(t, payload, actual)
}

func TestAuditManagerRoutesLegacyNodeIDInsteadOfAssumingLocal(t *testing.T) {
	root := t.TempDir()
	relativePath := filepath.Join("2026", "12", "legacy.json")
	localPath := filepath.Join(root, relativePath)
	require.NoError(t, os.MkdirAll(filepath.Dir(localPath), 0o750))
	require.NoError(t, os.WriteFile(localPath, []byte("second-node-file"), 0o640))
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		RootDir: root, NodeID: "second-node",
	}}, nil, nil)
	manager.volumeRoots["default"] = root

	_, err := manager.ReadIndexedFile(context.Background(), FileIndex{
		NodeID: "first-node", FilePath: filepath.ToSlash(relativePath),
	})

	require.ErrorContains(t, err, `request audit storage node "first-node" is unavailable`)
	require.FileExists(t, localPath)
}

func TestAuditManagerRefusesUnknownLegacyStorageOwner(t *testing.T) {
	root := t.TempDir()
	relativePath := filepath.Join("2026", "12", "unknown.json")
	localPath := filepath.Join(root, relativePath)
	require.NoError(t, os.MkdirAll(filepath.Dir(localPath), 0o750))
	require.NoError(t, os.WriteFile(localPath, []byte("must remain"), 0o640))
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		RootDir: root, NodeID: "second-node",
	}}, nil, nil)
	manager.volumeRoots["default"] = root

	_, err := manager.DeleteFiles(context.Background(), []FileIndex{{ID: 7, FilePath: filepath.ToSlash(relativePath)}})

	require.ErrorContains(t, err, "storage node is missing")
	require.FileExists(t, localPath)
}

func TestAuditManagerNodeIdentityRequiresDurableDirectoryEntry(t *testing.T) {
	root := t.TempDir()
	directorySyncErr := errors.New("directory sync unavailable")
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root}}, nil, nil)
	manager.syncDirectory = func(string) error { return directorySyncErr }

	err := manager.loadExportOwner()

	require.ErrorIs(t, err, directorySyncErr)
	_, statErr := os.Stat(filepath.Join(root, ".node-id"))
	require.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestWriteAtomicJSONKeepsRenamedFileWhenDirectorySyncFails(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "manifest.json")
	initial := map[string]string{"state": "stage"}
	require.NoError(t, writeAtomicJSON(path, initial, syncDirectory))
	directorySyncErr := errors.New("directory sync unavailable")

	err := writeAtomicJSON(path, map[string]string{"state": "restore"}, func(string) error {
		return directorySyncErr
	})

	require.ErrorIs(t, err, directorySyncErr)
	body, readErr := os.ReadFile(path)
	require.NoError(t, readErr)
	var current map[string]string
	require.NoError(t, json.Unmarshal(body, &current))
	require.Equal(t, "restore", current["state"])
}

func TestAuditManagerActiveRecorderAndQueueCountersAreRaceSafe(t *testing.T) {
	m := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{Enabled: false}}, nil, nil)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				m.BeginRecorder()
				m.EndRecorder()
				m.RecordQueueDepth(j)
				_ = m.ProcessingStatus()
			}
		}()
	}
	wg.Wait()
	require.Zero(t, m.ProcessingStatus().ActiveRecorders)
}

func TestAuditManagerReadFileRejectsSymlinkOutsideRoot(t *testing.T) {
	root := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside.json")
	require.NoError(t, os.WriteFile(outside, []byte(`{"secret":true}`), 0o640))
	require.NoError(t, os.Symlink(outside, filepath.Join(root, "linked.json")))
	m := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root}}, nil, nil)

	_, err := m.ReadFile("linked.json")

	require.ErrorIs(t, err, ErrUnsafeFilePath)
}

func TestAuditManagerRemoveFileRejectsRootDirectory(t *testing.T) {
	root := t.TempDir()
	m := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root}}, nil, nil)

	removed, err := m.RemoveFile(".")

	require.False(t, removed)
	require.ErrorIs(t, err, ErrUnsafeFilePath)
	require.DirExists(t, root)
}

func TestAuditManagerReindexLocalIndexesFinalizedRecords(t *testing.T) {
	root := t.TempDir()
	repo := &memoryFileRepository{}
	record := NewRecordV2(MetadataV2{RequestID: "req-reindex", SessionID: "session-reindex", SessionSource: "body:thread_id", CreatedAt: time.Now()})
	record.Identity.UserID = 1
	record.Route.Protocol = "openai"
	record.Route.RequestedModel = "gpt-4o"
	body, err := json.Marshal(record)
	require.NoError(t, err)
	path := filepath.Join(root, "openai", "gpt-4o", "2026-08-14", "req-reindex.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, body, 0o640))
	m := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root, MaxRecordBytes: 1 << 20}}, nil, repo)

	result, err := m.ReindexLocal(context.Background())

	require.NoError(t, err)
	require.Equal(t, 1, result.Scanned)
	require.Equal(t, 1, result.Indexed)
	require.Len(t, repo.upserts, 1)
	require.Equal(t, "openai/gpt-4o/2026-08-14/req-reindex.json", repo.upserts[0].FilePath)
	require.Equal(t, "session-reindex", repo.upserts[0].SessionID)
	require.Equal(t, "body:thread_id", repo.upserts[0].SessionSource)
}

func TestAuditManagerReindexLocalIndexesLegacyV2RecordWithoutSessionSource(t *testing.T) {
	root := t.TempDir()
	repo := &memoryFileRepository{}
	body := []byte(`{
		"schema_version":2,
		"derivation_version":1,
		"request_id":"req-legacy-reindex",
		"session_id":"legacy-session",
		"created_at":"2026-08-14T12:00:00Z",
		"identity":{"user_id":1},
		"route":{"protocol":"openai","requested_model":"gpt-4o"},
		"request":{},
		"response":{},
		"runtime":{}
	}`)
	path := filepath.Join(root, "openai", "gpt-4o", "2026-08-14", "req-legacy-reindex.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, body, 0o640))
	m := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root, MaxRecordBytes: 1 << 20}}, nil, repo)

	result, err := m.ReindexLocal(context.Background())

	require.NoError(t, err)
	require.Equal(t, 1, result.Scanned)
	require.Equal(t, 1, result.Indexed)
	require.Len(t, repo.upserts, 1)
	require.Equal(t, "legacy-session", repo.upserts[0].SessionID)
	require.Empty(t, repo.upserts[0].SessionSource)
}

type reindexLookupRepository struct {
	memoryFileRepository
	existing FileIndex
}

func (r *reindexLookupRepository) GetByPath(context.Context, string) (FileIndex, error) {
	return r.existing, nil
}

func TestAuditManagerReindexLocalDoesNotTrustModifiedExistingFile(t *testing.T) {
	root := t.TempDir()
	record := NewRecordV2(MetadataV2{RequestID: "req-existing", CreatedAt: time.Now()})
	record.Route.Protocol = "openai"
	record.Route.RequestedModel = "gpt-4o"
	body, err := json.Marshal(record)
	require.NoError(t, err)
	path := filepath.Join(root, "openai", "gpt-4o", "req-existing.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, body, 0o640))
	repo := &reindexLookupRepository{existing: FileIndex{FilePath: "openai/gpt-4o/req-existing.json", FileSize: int64(len(body)), SHA256: "old-digest"}}
	m := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root, MaxRecordBytes: 1 << 20}}, nil, repo)

	result, err := m.ReindexLocal(context.Background())

	require.NoError(t, err)
	require.Equal(t, 1, result.Mismatched)
	require.Zero(t, result.Indexed)
	require.Empty(t, repo.upserts)
}

type memoryRuntimeStore struct {
	mu      sync.Mutex
	cfg     RuntimeConfig
	loadErr error
}

func (s *memoryRuntimeStore) Load(context.Context) (RuntimeConfig, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.loadErr != nil {
		return RuntimeConfig{}, s.loadErr
	}
	return cloneRuntimeConfig(s.cfg), nil
}

func (s *memoryRuntimeStore) Save(_ context.Context, cfg RuntimeConfig) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cfg = cloneRuntimeConfig(cfg)
	return nil
}
