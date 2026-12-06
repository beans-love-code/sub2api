package requestaudit

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type ExportStatus string

const (
	ExportStatusQueued      ExportStatus = "queued"
	ExportStatusPending     ExportStatus = ExportStatusQueued
	ExportStatusRunning     ExportStatus = "running"
	ExportStatusCompleted   ExportStatus = "completed"
	ExportStatusFailed      ExportStatus = "failed"
	ExportStatusCanceled    ExportStatus = "canceled"
	ExportStatusCancelled   ExportStatus = ExportStatusCanceled
	ExportStatusInterrupted ExportStatus = "interrupted"

	DefaultExportChunkBytes   int64 = 64 << 20
	MaxExportChunkBytes       int64 = 512 << 20
	exportFinalizeTimeout           = 10 * time.Second
	maxQueuedExportsOnStartup       = 256
)

type ExportTask struct {
	ID             int64           `json:"id"`
	OwnerID        string          `json:"-"`
	Status         ExportStatus    `json:"status"`
	Attempt        int64           `json:"attempt"`
	Filter         FileFilter      `json:"filter"`
	FilterSnapshot json.RawMessage `json:"filter_snapshot,omitempty"`
	MaxFileID      int64           `json:"max_file_id"`
	NextFileID     int64           `json:"next_file_id"`
	TargetBytes    int64           `json:"target_bytes"`
	TotalFiles     int64           `json:"total_files"`
	ProcessedFiles int64           `json:"processed_files"`
	TotalBytes     int64           `json:"total_bytes"`
	ProcessedBytes int64           `json:"processed_bytes"`
	ChunkCount     int             `json:"chunk_count"`
	ErrorMessage   string          `json:"error_message,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
	StartedAt      *time.Time      `json:"started_at,omitempty"`
	FinishedAt     *time.Time      `json:"finished_at,omitempty"`
}

type ExportJob = ExportTask

type ExportChunk struct {
	ID           int64     `json:"id"`
	ExportID     int64     `json:"export_id"`
	JobID        int64     `json:"job_id,omitempty"`
	ChunkNo      int       `json:"chunk_no"`
	Status       string    `json:"status"`
	FilePath     string    `json:"file_path"`
	ManifestPath string    `json:"manifest_path,omitempty"`
	FileSize     int64     `json:"file_size"`
	FileCount    int64     `json:"file_count"`
	RecordCount  int64     `json:"record_count,omitempty"`
	SHA256       string    `json:"sha256"`
	CreatedAt    time.Time `json:"created_at"`
}

type ExportCreateOptions struct {
	Filter      FileFilter `json:"filter"`
	TargetBytes int64      `json:"target_bytes"`
}

type ExportOptions struct {
	RootDir    string
	OwnerID    string
	Repository exportSource
	Store      ExportStore
	// ReadFile optionally resolves an indexed record from storage other than
	// the local audit root. The complete index is provided so callers can use
	// StorageNodeID to select the backing node.
	ReadFile       func(context.Context, FileIndex) ([]byte, error)
	ChunkSizeBytes int64
	BatchSize      int
	Now            func() time.Time
}

type ExportManifestEntry struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

type ExportManifest struct {
	JobID       int64                 `json:"job_id"`
	GeneratedAt time.Time             `json:"generated_at"`
	Entries     []ExportManifestEntry `json:"entries"`
}

func (m ExportManifest) TotalBytes() int64 {
	var total int64
	for _, entry := range m.Entries {
		total += entry.Size
	}
	return total
}

type ExportStore interface {
	CreateExport(context.Context, ExportTask) (ExportTask, error)
	GetExport(context.Context, int64) (ExportTask, error)
	UpdateExport(context.Context, ExportTask) error
	CreateExportChunk(context.Context, ExportChunk) error
	ListExportChunks(context.Context, int64) ([]ExportChunk, error)
	GetExportChunk(context.Context, int64, int) (ExportChunk, error)
	DeleteExportChunks(context.Context, int64) error
	MarkRunningExportsInterrupted(context.Context) error
}

type exportCASStore interface {
	UpdateExportIfStatus(context.Context, ExportTask, ExportStatus) (bool, error)
}

type exportCASStateStore interface {
	UpdateExportIfState(context.Context, ExportTask, ExportStatus, int64) (bool, error)
}

type exportOwnerStore interface {
	MarkRunningExportsInterruptedForOwner(context.Context, string) error
	ListQueuedExports(context.Context, string) ([]ExportTask, error)
}

func updateExportIfStatus(ctx context.Context, store ExportStore, task ExportTask, expected ExportStatus) (bool, error) {
	return updateExportIfState(ctx, store, task, expected, task.Attempt)
}

func updateExportIfState(ctx context.Context, store ExportStore, task ExportTask, expected ExportStatus, expectedAttempt int64) (bool, error) {
	if cas, ok := store.(exportCASStateStore); ok {
		return cas.UpdateExportIfState(ctx, task, expected, expectedAttempt)
	}
	if cas, ok := store.(exportCASStore); ok {
		if expectedAttempt != task.Attempt {
			return false, errors.New("request audit export state transition requires an attempt-aware store")
		}
		return cas.UpdateExportIfStatus(ctx, task, expected)
	}
	if expectedAttempt != task.Attempt {
		return false, errors.New("request audit export state transition requires an attempt-aware store")
	}
	if err := store.UpdateExport(ctx, task); err != nil {
		return false, err
	}
	return true, nil
}

type exportSource interface {
	ListAfterID(context.Context, FileFilter, int64, int64, int) ([]FileIndex, error)
}

type exportMaxIDSource interface {
	MaxID(context.Context) (int64, error)
}

type exportSnapshotSource interface {
	Snapshot(context.Context, FileFilter) (int64, int64, error)
}

type ExportService struct {
	rootDir       string
	ownerID       string
	source        exportSource
	store         ExportStore
	storageReader func(context.Context, FileIndex) ([]byte, error)
	chunkSize     int64
	batchSize     int
	now           func() time.Time
	syncDirectory func(string) error
}

func NewExportService(options ExportOptions) *ExportService {
	root := strings.TrimSpace(options.RootDir)
	if root == "" {
		root = filepath.Join("data", "request-audit")
	}
	if absolute, err := filepath.Abs(root); err == nil {
		root = absolute
	}
	if options.ChunkSizeBytes <= 0 {
		options.ChunkSizeBytes = DefaultExportChunkBytes
	}
	if options.ChunkSizeBytes > MaxExportChunkBytes {
		options.ChunkSizeBytes = MaxExportChunkBytes
	}
	if options.BatchSize <= 0 {
		options.BatchSize = 200
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	ownerID := strings.TrimSpace(options.OwnerID)
	if ownerID == "" {
		ownerID, _ = os.Hostname()
		ownerID = strings.TrimSpace(ownerID)
	}
	if ownerID == "" {
		ownerID = "local"
	}
	store := options.Store
	if store == nil {
		store = NewMemoryExportStore()
	}
	return &ExportService{
		rootDir: root, ownerID: ownerID, source: options.Repository, store: store,
		storageReader: options.ReadFile,
		chunkSize:     options.ChunkSizeBytes, batchSize: options.BatchSize, now: options.Now,
		syncDirectory: syncDirectory,
	}
}

func normalizeExportTargetBytes(value int64) (int64, error) {
	if value == 0 {
		return DefaultExportChunkBytes, nil
	}
	if value < 1<<20 || value > MaxExportChunkBytes {
		return 0, fmt.Errorf("export target_bytes must be between %d and %d", 1<<20, MaxExportChunkBytes)
	}
	return value, nil
}

func (s *ExportService) Create(ctx context.Context, filter FileFilter, targetBytes int64) (ExportJob, error) {
	if s == nil || s.source == nil || s.store == nil {
		return ExportJob{}, errors.New("request audit export service is unavailable")
	}
	if targetBytes <= 0 {
		targetBytes = s.chunkSize
	}
	if targetBytes > MaxExportChunkBytes {
		return ExportJob{}, fmt.Errorf("export target_bytes exceeds %d", MaxExportChunkBytes)
	}
	totalFiles, maxID, err := s.snapshot(ctx, filter)
	if err != nil {
		return ExportJob{}, err
	}
	snapshot, err := marshalFilterSnapshot(filter)
	if err != nil {
		return ExportJob{}, err
	}
	now := s.now().UTC()
	return s.store.CreateExport(ctx, ExportJob{OwnerID: s.ownerID, Status: ExportStatusQueued, Filter: filter, FilterSnapshot: snapshot, MaxFileID: maxID, TargetBytes: targetBytes, TotalFiles: totalFiles, CreatedAt: now, UpdatedAt: now})
}

func (s *ExportService) snapshot(ctx context.Context, filter FileFilter) (int64, int64, error) {
	if source, ok := s.source.(exportSnapshotSource); ok {
		return source.Snapshot(ctx, filter)
	}
	maxID, err := s.snapshotMaxID(ctx, filter)
	return 0, maxID, err
}

func (s *ExportService) snapshotMaxID(ctx context.Context, filter FileFilter) (int64, error) {
	if source, ok := s.source.(exportMaxIDSource); ok {
		return source.MaxID(ctx)
	}
	var maxID int64
	cursor := int64(0)
	for {
		items, err := s.source.ListAfterID(ctx, filter, cursor, math.MaxInt64, s.batchSize)
		if err != nil {
			return 0, err
		}
		if len(items) == 0 {
			return maxID, nil
		}
		for _, item := range items {
			if item.ID > maxID {
				maxID = item.ID
			}
			if item.ID > cursor {
				cursor = item.ID
			}
		}
		if len(items) < s.batchSize {
			return maxID, nil
		}
	}
}

func (s *ExportService) RunOnce(ctx context.Context, id int64) error {
	if s == nil || s.store == nil {
		return errors.New("request audit export service is unavailable")
	}
	job, err := s.Get(ctx, id)
	if err != nil {
		return err
	}
	if job.Status == ExportStatusCanceled || job.Status == ExportStatusCompleted {
		return nil
	}
	now := s.now().UTC()
	job.Status, job.StartedAt, job.UpdatedAt = ExportStatusRunning, &now, now
	claimed, err := updateExportIfStatus(ctx, s.store, job, ExportStatusQueued)
	if err != nil {
		return err
	}
	if !claimed {
		return nil
	}
	err = s.resetExportArtifacts(ctx, job.ID)
	if err == nil {
		err = s.writeExport(ctx, &job)
	}
	if err != nil {
		finalCtx, cancel := context.WithTimeout(context.Background(), exportFinalizeTimeout)
		defer cancel()
		latest, getErr := s.Get(finalCtx, id)
		if getErr == nil && latest.Status == ExportStatusCanceled {
			return nil
		}
		job.Status = ExportStatusFailed
		if errors.Is(err, context.Canceled) {
			job.Status = ExportStatusInterrupted
		}
		job.ErrorMessage = strings.ReplaceAll(err.Error(), s.rootDir, "<audit-root>")
	} else {
		job.Status = ExportStatusCompleted
	}
	finished := s.now().UTC()
	job.FinishedAt, job.UpdatedAt = &finished, finished
	finalCtx, cancel := context.WithTimeout(context.Background(), exportFinalizeTimeout)
	defer cancel()
	_, updateErr := updateExportIfStatus(finalCtx, s.store, job, ExportStatusRunning)
	return updateErr
}

func (s *ExportService) writeExport(ctx context.Context, job *ExportJob) error {
	manifestEntries := make([]ExportManifestEntry, 0)
	if job.MaxFileID > 0 {
		cursor := job.NextFileID
		chunkNo := 1
		pending := make([]FileIndex, 0, s.batchSize)
		var pendingBytes int64
		for cursor < job.MaxFileID {
			items, err := s.source.ListAfterID(ctx, job.Filter, cursor, job.MaxFileID, s.batchSize)
			if err != nil {
				return err
			}
			if len(items) == 0 {
				break
			}
			for _, item := range items {
				if item.ID <= cursor {
					continue
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				estimatedSize := item.FileSize
				if estimatedSize <= 0 {
					estimatedSize = 1
				}
				if len(pending) > 0 && pendingBytes+estimatedSize > job.TargetBytes {
					written, err := s.writeChunk(ctx, job, chunkNo, pending)
					if err != nil {
						return err
					}
					manifestEntries = append(manifestEntries, written...)
					chunkNo++
					pending = pending[:0]
					pendingBytes = 0
				}
				pending = append(pending, item)
				pendingBytes += estimatedSize
				cursor = item.ID
				job.NextFileID = cursor
			}
		}
		if len(pending) > 0 {
			written, err := s.writeChunk(ctx, job, chunkNo, pending)
			if err != nil {
				return err
			}
			manifestEntries = append(manifestEntries, written...)
		}
	}
	job.TotalFiles = int64(len(manifestEntries))
	job.TotalBytes = 0
	for _, entry := range manifestEntries {
		job.TotalBytes += entry.Size
	}
	return s.writeManifest(job.ID, ExportManifest{JobID: job.ID, GeneratedAt: s.now().UTC(), Entries: manifestEntries})
}

func (s *ExportService) writeChunk(ctx context.Context, job *ExportJob, chunkNo int, entries []FileIndex) ([]ExportManifestEntry, error) {
	dir, err := s.ensureExportDir(job.ID)
	if err != nil {
		return nil, err
	}
	tmp, err := os.CreateTemp(dir, ".part-*.tmp")
	if err != nil {
		return nil, err
	}
	tmpPath := tmp.Name()
	removeTemp := true
	defer func() {
		_ = tmp.Close()
		if removeTemp {
			_ = os.Remove(tmpPath)
		}
	}()
	gz := gzip.NewWriter(tmp)
	tarWriter := tar.NewWriter(gz)
	manifest := make([]ExportManifestEntry, 0, len(entries))
	for _, item := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		body, err := s.readRecordFile(ctx, item)
		if err != nil {
			return nil, err
		}
		if _, err := ValidateRecordFile(body, item); err != nil {
			return nil, err
		}
		digest := sha256.Sum256(body)
		entry := ExportManifestEntry{Path: filepath.ToSlash(item.FilePath), Size: int64(len(body)), SHA256: hex.EncodeToString(digest[:])}
		header := &tar.Header{Name: entry.Path, Mode: 0o640, Size: int64(len(body)), ModTime: item.CreatedAt}
		if err := tarWriter.WriteHeader(header); err != nil {
			return nil, err
		}
		if _, err := tarWriter.Write(body); err != nil {
			return nil, err
		}
		manifest = append(manifest, entry)
		job.ProcessedFiles++
		job.ProcessedBytes += int64(len(body))
	}
	manifestBody, err := json.Marshal(manifest)
	if err != nil {
		return nil, err
	}
	if err := tarWriter.WriteHeader(&tar.Header{Name: "manifest.json", Mode: 0o640, Size: int64(len(manifestBody)), ModTime: s.now().UTC()}); err != nil {
		return nil, err
	}
	if _, err := tarWriter.Write(manifestBody); err != nil {
		return nil, err
	}
	if err := tarWriter.Close(); err != nil {
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	if err := tmp.Sync(); err != nil {
		return nil, err
	}
	if err := tmp.Close(); err != nil {
		return nil, err
	}
	relative := filepath.ToSlash(filepath.Join("exports", strconv.FormatInt(job.ID, 10), fmt.Sprintf("part-%06d.tar.gz", chunkNo)))
	finalPath := filepath.Join(s.rootDir, filepath.FromSlash(relative))
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return nil, err
	}
	if err := s.syncDir(filepath.Dir(finalPath)); err != nil {
		_ = os.Remove(finalPath)
		_ = s.syncDir(filepath.Dir(finalPath))
		return nil, err
	}
	removeTemp = false
	fileSize, digest, err := hashFile(finalPath)
	if err != nil {
		return nil, err
	}
	chunk := ExportChunk{ExportID: job.ID, JobID: job.ID, ChunkNo: chunkNo, Status: "ready", FilePath: relative, ManifestPath: filepath.ToSlash(filepath.Join("exports", strconv.FormatInt(job.ID, 10), "manifest.json")), FileSize: fileSize, FileCount: int64(len(entries)), RecordCount: int64(len(entries)), SHA256: digest, CreatedAt: s.now().UTC()}
	if err := s.store.CreateExportChunk(ctx, chunk); err != nil {
		return nil, err
	}
	job.ChunkCount = chunkNo
	job.UpdatedAt = s.now().UTC()
	updated, err := updateExportIfStatus(ctx, s.store, *job, ExportStatusRunning)
	if err != nil {
		return nil, err
	}
	if !updated {
		return nil, context.Canceled
	}
	return manifest, nil
}

func (s *ExportService) writeManifest(id int64, manifest ExportManifest) error {
	dir, err := s.ensureExportDir(id)
	if err != nil {
		return err
	}
	body, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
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
	if _, err := tmp.Write(body); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	manifestPath := filepath.Join(dir, "manifest.json")
	if err := os.Rename(tmpPath, manifestPath); err != nil {
		return err
	}
	if err := s.syncDir(dir); err != nil {
		_ = os.Remove(manifestPath)
		_ = s.syncDir(dir)
		return err
	}
	removeTemp = false
	return nil
}

func (s *ExportService) ensureExportDir(id int64) (string, error) {
	if id <= 0 {
		return "", errors.New("invalid export id")
	}
	root, err := filepath.Abs(s.rootDir)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(root, 0o750); err != nil {
		return "", err
	}
	exports := filepath.Join(root, "exports")
	if info, err := os.Lstat(exports); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return "", ErrUnsafeFilePath
		}
	} else if errors.Is(err, os.ErrNotExist) {
		if err := os.Mkdir(exports, 0o750); err != nil && !errors.Is(err, os.ErrExist) {
			return "", err
		}
		if err := s.syncDir(root); err != nil {
			return "", err
		}
	} else {
		return "", err
	}
	dir := filepath.Join(exports, strconv.FormatInt(id, 10))
	if info, err := os.Lstat(dir); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return "", ErrUnsafeFilePath
		}
	} else if errors.Is(err, os.ErrNotExist) {
		if err := os.Mkdir(dir, 0o750); err != nil && !errors.Is(err, os.ErrExist) {
			return "", err
		}
		if err := s.syncDir(exports); err != nil {
			return "", err
		}
	} else {
		return "", err
	}
	return dir, nil
}

func (s *ExportService) syncDir(path string) error {
	if s != nil && s.syncDirectory != nil {
		return s.syncDirectory(path)
	}
	return syncDirectory(path)
}

func (s *ExportService) resetExportArtifacts(ctx context.Context, id int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id <= 0 {
		return errors.New("invalid export id")
	}
	root, err := filepath.Abs(s.rootDir)
	if err != nil {
		return err
	}
	exports := filepath.Join(root, "exports")
	if info, statErr := os.Lstat(exports); statErr == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return ErrUnsafeFilePath
		}
		dir := filepath.Join(exports, strconv.FormatInt(id, 10))
		if dirInfo, dirErr := os.Lstat(dir); dirErr == nil {
			if dirInfo.Mode()&os.ModeSymlink != 0 || !dirInfo.IsDir() {
				return ErrUnsafeFilePath
			}
			if err := os.RemoveAll(dir); err != nil {
				return err
			}
		} else if !errors.Is(dirErr, os.ErrNotExist) {
			return dirErr
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	return s.store.DeleteExportChunks(ctx, id)
}

func (s *ExportService) readFile(relative string) ([]byte, error) {
	path, err := s.safePath(relative)
	if err != nil {
		return nil, err
	}
	return os.ReadFile(path)
}

func (s *ExportService) readRecordFile(ctx context.Context, index FileIndex) ([]byte, error) {
	if s != nil && s.storageReader != nil {
		return s.storageReader(ctx, index)
	}
	return s.readFile(index.FilePath)
}

func (s *ExportService) safePath(relative string) (string, error) {
	if err := ValidateRelativeFilePath(relative); err != nil {
		return "", err
	}
	root, err := filepath.Abs(s.rootDir)
	if err != nil {
		return "", err
	}
	path, err := filepath.Abs(filepath.Join(root, filepath.FromSlash(relative)))
	if err != nil || (path != root && !strings.HasPrefix(path, root+string(filepath.Separator))) {
		return "", ErrUnsafeFilePath
	}
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		resolvedRoot, rootErr := filepath.EvalSymlinks(root)
		if rootErr != nil || (resolved != resolvedRoot && !strings.HasPrefix(resolved, resolvedRoot+string(filepath.Separator))) {
			return "", ErrUnsafeFilePath
		}
	}
	return path, nil
}

func (s *ExportService) Get(ctx context.Context, id int64) (ExportJob, error) {
	if s == nil || s.store == nil {
		return ExportJob{}, errors.New("request audit export service is unavailable")
	}
	job, err := s.store.GetExport(ctx, id)
	if err != nil {
		return ExportJob{}, err
	}
	if job.OwnerID != "" && job.OwnerID != s.ownerID {
		return ExportJob{}, sql.ErrNoRows
	}
	return job, nil
}

func (s *ExportService) Chunks(ctx context.Context, id int64) ([]ExportChunk, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("request audit export service is unavailable")
	}
	if _, err := s.Get(ctx, id); err != nil {
		return nil, err
	}
	return s.store.ListExportChunks(ctx, id)
}

func (s *ExportService) OpenChunk(ctx context.Context, id int64, chunkNo int) (io.ReadCloser, ExportChunk, error) {
	if s == nil || s.store == nil {
		return nil, ExportChunk{}, errors.New("request audit export service is unavailable")
	}
	if err := ctx.Err(); err != nil {
		return nil, ExportChunk{}, err
	}
	if _, err := s.Get(ctx, id); err != nil {
		return nil, ExportChunk{}, err
	}
	chunk, err := s.store.GetExportChunk(ctx, id, chunkNo)
	if err != nil {
		return nil, ExportChunk{}, err
	}
	if err := ValidateRelativeFilePath(chunk.FilePath); err != nil {
		return nil, ExportChunk{}, err
	}
	path, err := s.safePath(chunk.FilePath)
	if err != nil {
		return nil, ExportChunk{}, err
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, ExportChunk{}, err
	}
	closeOnError := true
	defer func() {
		if closeOnError {
			_ = file.Close()
		}
	}()
	info, err := file.Stat()
	if err != nil {
		return nil, ExportChunk{}, err
	}
	if chunk.FileSize > 0 && info.Size() != chunk.FileSize {
		return nil, ExportChunk{}, fmt.Errorf("export chunk failed integrity validation")
	}
	if chunk.SHA256 != "" {
		digest := sha256.New()
		if _, err := io.Copy(digest, file); err != nil {
			return nil, ExportChunk{}, err
		}
		if !strings.EqualFold(hex.EncodeToString(digest.Sum(nil)), chunk.SHA256) {
			return nil, ExportChunk{}, fmt.Errorf("export chunk failed integrity validation")
		}
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			return nil, ExportChunk{}, err
		}
	}
	closeOnError = false
	return file, chunk, nil
}

func (s *ExportService) Cancel(ctx context.Context, id int64) error {
	job, err := s.Get(ctx, id)
	if err != nil {
		return err
	}
	if job.Status == ExportStatusCompleted || job.Status == ExportStatusFailed || job.Status == ExportStatusInterrupted || job.Status == ExportStatusCanceled {
		return nil
	}
	finished := s.now().UTC()
	job.Status, job.ErrorMessage, job.UpdatedAt, job.FinishedAt = ExportStatusCanceled, "canceled by administrator", finished, &finished
	for _, expected := range []ExportStatus{ExportStatusQueued, ExportStatusRunning} {
		updated, err := updateExportIfStatus(ctx, s.store, job, expected)
		if err != nil {
			return err
		}
		if updated {
			return nil
		}
		job, err = s.Get(ctx, id)
		if err != nil {
			return err
		}
		if job.Status == ExportStatusCanceled || job.Status == ExportStatusCompleted || job.Status == ExportStatusFailed || job.Status == ExportStatusInterrupted {
			return nil
		}
		job.Status, job.ErrorMessage, job.UpdatedAt, job.FinishedAt = ExportStatusCanceled, "canceled by administrator", finished, &finished
	}
	return nil
}

func (s *ExportService) Retry(ctx context.Context, id int64) error {
	job, err := s.Get(ctx, id)
	if err != nil {
		return err
	}
	if job.Status != ExportStatusFailed && job.Status != ExportStatusInterrupted && job.Status != ExportStatusCanceled {
		return fmt.Errorf("export %d is not retryable", id)
	}
	previousStatus := job.Status
	previousAttempt := job.Attempt
	job.Status, job.ErrorMessage = ExportStatusQueued, ""
	job.Attempt = previousAttempt + 1
	job.NextFileID, job.ProcessedFiles, job.ProcessedBytes, job.ChunkCount = 0, 0, 0, 0
	job.TotalFiles, job.TotalBytes = 0, 0
	job.FinishedAt, job.StartedAt, job.UpdatedAt = nil, nil, s.now().UTC()
	updated, err := updateExportIfState(ctx, s.store, job, previousStatus, previousAttempt)
	if err != nil {
		return err
	}
	if !updated {
		return fmt.Errorf("export %d is already being retried", id)
	}
	return nil
}

func (s *ExportService) MarkInterrupted(ctx context.Context) error {
	return s.store.MarkRunningExportsInterrupted(ctx)
}

func (s *ExportService) AddTestChunk(ctx context.Context, id int64, chunk ExportChunk) (ExportChunk, error) {
	if err := ValidateRelativeFilePath(chunk.FilePath); err != nil {
		return ExportChunk{}, err
	}
	if chunk.ExportID == 0 {
		chunk.ExportID = id
	}
	if chunk.JobID == 0 {
		chunk.JobID = id
	}
	if err := s.store.CreateExportChunk(ctx, chunk); err != nil {
		return ExportChunk{}, err
	}
	return chunk, nil
}

func marshalFilterSnapshot(filter FileFilter) (json.RawMessage, error) {
	value := make(map[string]any)
	if filter.Protocol != "" {
		value["protocol"] = filter.Protocol
	}
	if filter.RequestedModel != "" {
		value["requested_model"] = filter.RequestedModel
	}
	if filter.UserID != 0 {
		value["user_id"] = filter.UserID
	}
	if filter.APIKeyID != 0 {
		value["api_key_id"] = filter.APIKeyID
	}
	if filter.GroupID != 0 {
		value["group_id"] = filter.GroupID
	}
	if filter.RequestID != "" {
		value["request_id"] = filter.RequestID
	}
	if filter.SessionID != "" {
		value["session_id"] = filter.SessionID
	}
	if filter.NodeID != "" {
		value["node_id"] = filter.NodeID
	}
	if filter.CreatedFrom != nil {
		value["created_from"] = filter.CreatedFrom.UTC().Format(time.RFC3339Nano)
	}
	if filter.CreatedTo != nil {
		value["created_to"] = filter.CreatedTo.UTC().Format(time.RFC3339Nano)
	}
	return json.Marshal(value)
}

func unmarshalFilterSnapshot(payload []byte) (FileFilter, error) {
	var raw struct {
		Protocol       string `json:"protocol"`
		RequestedModel string `json:"requested_model"`
		UserID         int64  `json:"user_id"`
		APIKeyID       int64  `json:"api_key_id"`
		GroupID        int64  `json:"group_id"`
		RequestID      string `json:"request_id"`
		SessionID      string `json:"session_id"`
		NodeID         string `json:"node_id"`
		CreatedFrom    string `json:"created_from"`
		CreatedTo      string `json:"created_to"`
	}
	if len(payload) == 0 {
		payload = []byte(`{}`)
	}
	if err := json.Unmarshal(payload, &raw); err != nil {
		return FileFilter{}, err
	}
	filter := FileFilter{
		Protocol: raw.Protocol, RequestedModel: raw.RequestedModel, UserID: raw.UserID,
		APIKeyID: raw.APIKeyID, GroupID: raw.GroupID, RequestID: raw.RequestID,
		SessionID: raw.SessionID, NodeID: raw.NodeID,
	}
	if raw.CreatedFrom != "" {
		parsed, err := time.Parse(time.RFC3339Nano, raw.CreatedFrom)
		if err != nil {
			return FileFilter{}, err
		}
		filter.CreatedFrom = &parsed
	}
	if raw.CreatedTo != "" {
		parsed, err := time.Parse(time.RFC3339Nano, raw.CreatedTo)
		if err != nil {
			return FileFilter{}, err
		}
		filter.CreatedTo = &parsed
	}
	if filter.CreatedFrom != nil && filter.CreatedTo != nil && filter.CreatedFrom.After(*filter.CreatedTo) {
		return FileFilter{}, errors.New("request audit export filter has an invalid time range")
	}
	return filter, nil
}

func jobIDString(id int64) string { return strconv.FormatInt(id, 10) }

func hashFile(path string) (int64, string, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer file.Close()
	digest := sha256.New()
	size, err := io.Copy(digest, file)
	if err != nil {
		return 0, "", err
	}
	return size, hex.EncodeToString(digest.Sum(nil)), nil
}

type MemoryExportStore struct {
	mu     sync.Mutex
	nextID int64
	jobs   map[int64]ExportTask
	chunks map[int64][]ExportChunk
}

func NewMemoryExportStore() *MemoryExportStore {
	return &MemoryExportStore{nextID: 1, jobs: make(map[int64]ExportTask), chunks: make(map[int64][]ExportChunk)}
}

func (s *MemoryExportStore) CreateExport(_ context.Context, job ExportTask) (ExportTask, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.jobs == nil {
		s.nextID, s.jobs, s.chunks = 1, make(map[int64]ExportTask), make(map[int64][]ExportChunk)
	}
	if job.ID == 0 {
		job.ID, s.nextID = s.nextID, s.nextID+1
	}
	s.jobs[job.ID] = job
	return job, nil
}

func (s *MemoryExportStore) GetExport(_ context.Context, id int64) (ExportTask, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[id]
	if !ok {
		return ExportTask{}, sql.ErrNoRows
	}
	job.FilterSnapshot = append(json.RawMessage(nil), job.FilterSnapshot...)
	return job, nil
}

func (s *MemoryExportStore) UpdateExport(_ context.Context, job ExportTask) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.jobs[job.ID]; !ok {
		return sql.ErrNoRows
	}
	s.jobs[job.ID] = job
	return nil
}

func (s *MemoryExportStore) UpdateExportIfStatus(_ context.Context, job ExportTask, expected ExportStatus) (bool, error) {
	return s.UpdateExportIfState(context.Background(), job, expected, job.Attempt)
}

func (s *MemoryExportStore) UpdateExportIfState(_ context.Context, job ExportTask, expected ExportStatus, expectedAttempt int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.jobs[job.ID]
	if !ok {
		return false, sql.ErrNoRows
	}
	if current.Status != expected || current.Attempt != expectedAttempt {
		return false, nil
	}
	s.jobs[job.ID] = job
	return true, nil
}

func (s *MemoryExportStore) CreateExportChunk(_ context.Context, chunk ExportChunk) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if chunk.ExportID == 0 {
		chunk.ExportID = chunk.JobID
	}
	if chunk.JobID == 0 {
		chunk.JobID = chunk.ExportID
	}
	for i, existing := range s.chunks[chunk.ExportID] {
		if existing.ChunkNo == chunk.ChunkNo {
			s.chunks[chunk.ExportID][i] = chunk
			return nil
		}
	}
	s.chunks[chunk.ExportID] = append(s.chunks[chunk.ExportID], chunk)
	sort.Slice(s.chunks[chunk.ExportID], func(i, j int) bool { return s.chunks[chunk.ExportID][i].ChunkNo < s.chunks[chunk.ExportID][j].ChunkNo })
	return nil
}

func (s *MemoryExportStore) ListExportChunks(_ context.Context, id int64) ([]ExportChunk, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]ExportChunk(nil), s.chunks[id]...), nil
}

func (s *MemoryExportStore) GetExportChunk(_ context.Context, id int64, no int) (ExportChunk, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, chunk := range s.chunks[id] {
		if chunk.ChunkNo == no {
			return chunk, nil
		}
	}
	return ExportChunk{}, sql.ErrNoRows
}

func (s *MemoryExportStore) DeleteExportChunks(_ context.Context, id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.chunks, id)
	return nil
}

func (s *MemoryExportStore) MarkRunningExportsInterrupted(_ context.Context) error {
	return s.MarkRunningExportsInterruptedForOwner(context.Background(), "")
}

func (s *MemoryExportStore) MarkRunningExportsInterruptedForOwner(_ context.Context, owner string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	for id, job := range s.jobs {
		if job.Status == ExportStatusRunning && (owner == "" || job.OwnerID == owner) {
			job.Status, job.ErrorMessage, job.UpdatedAt = ExportStatusInterrupted, "export interrupted by restart", now
			s.jobs[id] = job
		}
	}
	return nil
}

func (s *MemoryExportStore) ListQueuedExports(_ context.Context, owner string) ([]ExportTask, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]ExportTask, 0)
	for _, job := range s.jobs {
		if job.Status == ExportStatusQueued && (owner == "" || job.OwnerID == owner) {
			result = append(result, job)
			if len(result) >= maxQueuedExportsOnStartup {
				break
			}
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result, nil
}

// MarkRunning is retained for tests and operational recovery tools.
func (s *MemoryExportStore) MarkRunning(ctx context.Context, id int64) error {
	job, err := s.GetExport(ctx, id)
	if err != nil {
		return err
	}
	job.Status = ExportStatusRunning
	return s.UpdateExport(ctx, job)
}

type SQLExportStore struct{ db *sql.DB }

func NewSQLExportStore(db *sql.DB) ExportStore { return &SQLExportStore{db: db} }

func (s *SQLExportStore) available() error {
	if s == nil || s.db == nil {
		return errors.New("request audit export store is unavailable")
	}
	return nil
}

func (s *SQLExportStore) CreateExport(ctx context.Context, job ExportTask) (ExportTask, error) {
	if err := s.available(); err != nil {
		return ExportTask{}, err
	}
	if len(job.FilterSnapshot) == 0 {
		job.FilterSnapshot = json.RawMessage(`{}`)
	}
	if job.Status == ExportStatusPending {
		job.Status = ExportStatusQueued
	}
	if job.CreatedAt.IsZero() {
		job.CreatedAt = time.Now().UTC()
	}
	if job.UpdatedAt.IsZero() {
		job.UpdatedAt = job.CreatedAt
	}
	var id int64
	err := s.db.QueryRowContext(ctx, `INSERT INTO request_audit_exports (owner_id,status,attempt,filter_json,max_file_id,next_file_id,target_bytes,total_files,processed_files,total_bytes,processed_bytes,chunk_count,error_message,created_at,updated_at,started_at,finished_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17) RETURNING id`, job.OwnerID, job.Status, job.Attempt, string(job.FilterSnapshot), job.MaxFileID, job.NextFileID, job.TargetBytes, job.TotalFiles, job.ProcessedFiles, job.TotalBytes, job.ProcessedBytes, job.ChunkCount, job.ErrorMessage, job.CreatedAt, job.UpdatedAt, job.StartedAt, job.FinishedAt).Scan(&id)
	job.ID = id
	return job, err
}

func (s *SQLExportStore) GetExport(ctx context.Context, id int64) (ExportTask, error) {
	if err := s.available(); err != nil {
		return ExportTask{}, err
	}
	var job ExportTask
	var filter []byte
	err := s.db.QueryRowContext(ctx, `SELECT id,owner_id,status,attempt,filter_json,max_file_id,next_file_id,target_bytes,total_files,processed_files,total_bytes,processed_bytes,chunk_count,error_message,created_at,updated_at,started_at,finished_at FROM request_audit_exports WHERE id=$1`, id).Scan(&job.ID, &job.OwnerID, &job.Status, &job.Attempt, &filter, &job.MaxFileID, &job.NextFileID, &job.TargetBytes, &job.TotalFiles, &job.ProcessedFiles, &job.TotalBytes, &job.ProcessedBytes, &job.ChunkCount, &job.ErrorMessage, &job.CreatedAt, &job.UpdatedAt, &job.StartedAt, &job.FinishedAt)
	job.FilterSnapshot = json.RawMessage(filter)
	if err == nil {
		job.Filter, err = unmarshalFilterSnapshot(filter)
	}
	return job, err
}

func (s *SQLExportStore) UpdateExport(ctx context.Context, job ExportTask) error {
	if err := s.available(); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `UPDATE request_audit_exports SET status=$2, attempt=$3, next_file_id=$4, processed_files=$5, total_files=$6, processed_bytes=$7, total_bytes=$8, chunk_count=$9, error_message=$10, updated_at=$11, started_at=$12, finished_at=$13 WHERE id=$1`, job.ID, job.Status, job.Attempt, job.NextFileID, job.ProcessedFiles, job.TotalFiles, job.ProcessedBytes, job.TotalBytes, job.ChunkCount, job.ErrorMessage, job.UpdatedAt, job.StartedAt, job.FinishedAt)
	return err
}

func (s *SQLExportStore) UpdateExportIfStatus(ctx context.Context, job ExportTask, expected ExportStatus) (bool, error) {
	return s.UpdateExportIfState(ctx, job, expected, job.Attempt)
}

func (s *SQLExportStore) UpdateExportIfState(ctx context.Context, job ExportTask, expected ExportStatus, expectedAttempt int64) (bool, error) {
	if err := s.available(); err != nil {
		return false, err
	}
	result, err := s.db.ExecContext(ctx, `UPDATE request_audit_exports SET status=$2, attempt=$3, next_file_id=$4, processed_files=$5, total_files=$6, processed_bytes=$7, total_bytes=$8, chunk_count=$9, error_message=$10, updated_at=$11, started_at=$12, finished_at=$13 WHERE id=$1 AND status=$14 AND attempt=$15`, job.ID, job.Status, job.Attempt, job.NextFileID, job.ProcessedFiles, job.TotalFiles, job.ProcessedBytes, job.TotalBytes, job.ChunkCount, job.ErrorMessage, job.UpdatedAt, job.StartedAt, job.FinishedAt, expected, expectedAttempt)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	return affected == 1, err
}

func (s *SQLExportStore) CreateExportChunk(ctx context.Context, chunk ExportChunk) error {
	if err := s.available(); err != nil {
		return err
	}
	if err := ValidateRelativeFilePath(chunk.FilePath); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO request_audit_export_chunks (export_id,chunk_no,status,file_path,file_size,file_count,sha256,created_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT (export_id,chunk_no) DO UPDATE SET status=EXCLUDED.status,file_path=EXCLUDED.file_path,file_size=EXCLUDED.file_size,file_count=EXCLUDED.file_count,sha256=EXCLUDED.sha256`, chunk.ExportID, chunk.ChunkNo, chunk.Status, chunk.FilePath, chunk.FileSize, chunk.FileCount, chunk.SHA256, chunk.CreatedAt)
	return err
}

func (s *SQLExportStore) ListExportChunks(ctx context.Context, id int64) ([]ExportChunk, error) {
	if err := s.available(); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id,export_id,chunk_no,status,file_path,file_size,file_count,sha256,created_at FROM request_audit_export_chunks WHERE export_id=$1 ORDER BY chunk_no`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]ExportChunk, 0)
	for rows.Next() {
		var chunk ExportChunk
		if err := rows.Scan(&chunk.ID, &chunk.ExportID, &chunk.ChunkNo, &chunk.Status, &chunk.FilePath, &chunk.FileSize, &chunk.FileCount, &chunk.SHA256, &chunk.CreatedAt); err != nil {
			return nil, err
		}
		chunk.JobID, chunk.RecordCount = chunk.ExportID, chunk.FileCount
		if err := ValidateRelativeFilePath(chunk.FilePath); err != nil {
			return nil, err
		}
		result = append(result, chunk)
	}
	return result, rows.Err()
}

func (s *SQLExportStore) GetExportChunk(ctx context.Context, id int64, no int) (ExportChunk, error) {
	if err := s.available(); err != nil {
		return ExportChunk{}, err
	}
	var chunk ExportChunk
	err := s.db.QueryRowContext(ctx, `SELECT id,export_id,chunk_no,status,file_path,file_size,file_count,sha256,created_at FROM request_audit_export_chunks WHERE export_id=$1 AND chunk_no=$2`, id, no).Scan(&chunk.ID, &chunk.ExportID, &chunk.ChunkNo, &chunk.Status, &chunk.FilePath, &chunk.FileSize, &chunk.FileCount, &chunk.SHA256, &chunk.CreatedAt)
	chunk.JobID, chunk.RecordCount = chunk.ExportID, chunk.FileCount
	if err == nil {
		err = ValidateRelativeFilePath(chunk.FilePath)
	}
	return chunk, err
}

func (s *SQLExportStore) DeleteExportChunks(ctx context.Context, id int64) error {
	if err := s.available(); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `DELETE FROM request_audit_export_chunks WHERE export_id=$1`, id)
	return err
}

func (s *SQLExportStore) MarkRunningExportsInterrupted(ctx context.Context) error {
	if err := s.available(); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `UPDATE request_audit_exports SET status='interrupted', error_message='export interrupted by restart', updated_at=NOW() WHERE status='running'`)
	return err
}

func (s *SQLExportStore) MarkRunningExportsInterruptedForOwner(ctx context.Context, owner string) error {
	if err := s.available(); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `UPDATE request_audit_exports SET status='interrupted', error_message='export interrupted by restart', updated_at=NOW(), finished_at=NOW() WHERE status='running' AND owner_id=$1`, owner)
	return err
}

func (s *SQLExportStore) ListQueuedExports(ctx context.Context, owner string) ([]ExportTask, error) {
	if err := s.available(); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id,owner_id,status,attempt,filter_json,max_file_id,next_file_id,target_bytes,total_files,processed_files,total_bytes,processed_bytes,chunk_count,error_message,created_at,updated_at,started_at,finished_at FROM request_audit_exports WHERE owner_id=$1 AND status='queued' ORDER BY id LIMIT 256`, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]ExportTask, 0)
	for rows.Next() {
		var job ExportTask
		var filter []byte
		if err := rows.Scan(&job.ID, &job.OwnerID, &job.Status, &job.Attempt, &filter, &job.MaxFileID, &job.NextFileID, &job.TargetBytes, &job.TotalFiles, &job.ProcessedFiles, &job.TotalBytes, &job.ProcessedBytes, &job.ChunkCount, &job.ErrorMessage, &job.CreatedAt, &job.UpdatedAt, &job.StartedAt, &job.FinishedAt); err != nil {
			return nil, err
		}
		job.FilterSnapshot = json.RawMessage(filter)
		job.Filter, err = unmarshalFilterSnapshot(filter)
		if err != nil {
			return nil, err
		}
		result = append(result, job)
	}
	return result, rows.Err()
}

func (m *Manager) exportDependencies() (ExportStore, exportSource, error) {
	if m == nil || m.indexWriter == nil {
		return nil, nil, errors.New("request audit export manager is unavailable")
	}
	store, ok := m.indexWriter.(ExportStore)
	if !ok {
		return nil, nil, errors.New("request audit export store is unavailable")
	}
	source, ok := m.indexWriter.(exportSource)
	if !ok {
		return nil, nil, errors.New("request audit export source is unavailable")
	}
	return store, source, nil
}

func (m *Manager) exportService() (*ExportService, error) {
	store, source, err := m.exportDependencies()
	if err != nil {
		return nil, err
	}
	return NewExportService(ExportOptions{RootDir: m.static.RootDir, OwnerID: m.exportOwner, Repository: source, Store: store, ReadFile: m.ReadIndexedFile}), nil
}

func (m *Manager) beginExportOperation(ctx context.Context) (context.Context, func(), bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	m.stopMu.Lock()
	if !m.started.Load() || m.exportStopping {
		m.stopMu.Unlock()
		return nil, nil, false
	}
	base := m.ctx
	if base == nil {
		base = context.Background()
	}
	m.exportOps.Add(1)
	m.stopMu.Unlock()
	operationCtx, cancel := context.WithCancel(ctx)
	stopWatch := context.AfterFunc(base, cancel)
	finish := func() {
		stopWatch()
		cancel()
		m.exportOps.Done()
	}
	return operationCtx, finish, true
}

func (m *Manager) startExport(id int64) bool {
	return m.startExportWithLease(id, false)
}

// startExportWithLease transfers an already-held maintenance read lease to
// the export goroutine when leaseHeld is true. This closes the gap between
// freezing an export snapshot and beginning to read its files.
func (m *Manager) startExportWithLease(id int64, leaseHeld bool) bool {
	service, err := m.exportService()
	if err != nil {
		return false
	}
	m.stopMu.Lock()
	started := m.startExportLocked(service, id, leaseHeld)
	m.stopMu.Unlock()
	return started
}

func (m *Manager) startExportLocked(service *ExportService, id int64, leaseHeld bool) bool {
	if !m.started.Load() || m.exportStopping {
		return false
	}
	base := m.ctx
	if base == nil {
		base = context.Background()
	}
	ctx, cancel := context.WithCancel(base)
	done := make(chan struct{})
	m.exportMu.Lock()
	if m.exportCancels == nil {
		m.exportCancels = make(map[int64]context.CancelFunc)
	}
	if m.exportDone == nil {
		m.exportDone = make(map[int64]chan struct{})
	}
	if _, exists := m.exportDone[id]; exists {
		m.exportMu.Unlock()
		cancel()
		return false
	}
	if !leaseHeld {
		m.maintenanceMu.RLock()
	}
	m.exportCancels[id] = cancel
	m.exportDone[id] = done
	m.exportWG.Add(1)
	m.exportMu.Unlock()
	go func() {
		defer m.exportWG.Done()
		defer m.maintenanceMu.RUnlock()
		defer func() {
			m.exportMu.Lock()
			close(done)
			delete(m.exportCancels, id)
			delete(m.exportDone, id)
			m.exportMu.Unlock()
		}()
		var lastErr error
		for attempt := 0; attempt < 3; attempt++ {
			lastErr = service.RunOnce(ctx, id)
			if lastErr == nil || ctx.Err() != nil {
				return
			}
			m.setError(lastErr)
			backoff := time.Duration(attempt+1) * 100 * time.Millisecond
			timer := time.NewTimer(backoff)
			select {
			case <-timer.C:
			case <-ctx.Done():
				if !timer.Stop() {
					<-timer.C
				}
				return
			}
		}
		if lastErr != nil && ctx.Err() == nil {
			failedCtx, cancel := context.WithTimeout(context.Background(), exportFinalizeTimeout)
			defer cancel()
			if queued, getErr := service.Get(failedCtx, id); getErr == nil && queued.Status == ExportStatusQueued {
				queued.Status = ExportStatusFailed
				queued.ErrorMessage = strings.ReplaceAll(lastErr.Error(), service.rootDir, "<audit-root>")
				queued.UpdatedAt = service.now().UTC()
				_, _ = updateExportIfStatus(failedCtx, service.store, queued, ExportStatusQueued)
			}
		}
	}()
	return true
}

func (m *Manager) CreateExport(ctx context.Context, options ExportCreateOptions) (ExportTask, error) {
	if m == nil {
		return ExportTask{}, errors.New("request audit export manager is unavailable")
	}
	service, err := m.exportService()
	if err != nil {
		return ExportTask{}, err
	}
	target, err := normalizeExportTargetBytes(options.TargetBytes)
	if err != nil {
		return ExportTask{}, err
	}
	operationCtx, finish, ok := m.beginExportOperation(ctx)
	if !ok {
		return ExportTask{}, errors.New("request audit export manager is not started")
	}
	defer finish()
	m.maintenanceMu.RLock()
	job, err := service.Create(operationCtx, options.Filter, target)
	if err == nil {
		if !m.startExportWithLease(job.ID, true) {
			m.maintenanceMu.RUnlock()
			cancelCtx, cancel := context.WithTimeout(context.Background(), exportFinalizeTimeout)
			_ = service.Cancel(cancelCtx, job.ID)
			cancel()
			return ExportTask{}, errors.New("request audit export manager is stopping")
		}
		return job, nil
	}
	m.maintenanceMu.RUnlock()
	return job, err
}

func (m *Manager) GetExport(ctx context.Context, id int64) (ExportTask, error) {
	service, err := m.exportService()
	if err != nil {
		return ExportTask{}, err
	}
	return service.Get(ctx, id)
}
func (m *Manager) ListExportChunks(ctx context.Context, id int64) ([]ExportChunk, error) {
	service, err := m.exportService()
	if err != nil {
		return nil, err
	}
	return service.Chunks(ctx, id)
}
func (m *Manager) OpenExportChunk(ctx context.Context, id int64, no int) (ExportChunk, io.ReadCloser, error) {
	service, err := m.exportService()
	if err != nil {
		return ExportChunk{}, nil, err
	}
	reader, chunk, err := service.OpenChunk(ctx, id, no)
	return chunk, reader, err
}
func (m *Manager) CancelExport(ctx context.Context, id int64) (ExportTask, error) {
	service, err := m.exportService()
	if err != nil {
		return ExportTask{}, err
	}
	if err := service.Cancel(ctx, id); err != nil {
		return ExportTask{}, err
	}
	m.exportMu.Lock()
	if cancel := m.exportCancels[id]; cancel != nil {
		cancel()
	}
	m.exportMu.Unlock()
	return service.Get(ctx, id)
}
func (m *Manager) RetryExport(ctx context.Context, id int64) (ExportTask, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	m.exportMu.Lock()
	done := m.exportDone[id]
	m.exportMu.Unlock()
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return ExportTask{}, ctx.Err()
		}
	}
	service, err := m.exportService()
	if err != nil {
		return ExportTask{}, err
	}
	operationCtx, finish, ok := m.beginExportOperation(ctx)
	if !ok {
		return ExportTask{}, errors.New("request audit export manager is not started")
	}
	defer finish()
	m.maintenanceMu.RLock()
	if err := service.Retry(operationCtx, id); err != nil {
		m.maintenanceMu.RUnlock()
		return ExportTask{}, err
	}
	job, err := service.Get(operationCtx, id)
	if err == nil {
		if !m.startExportWithLease(id, true) {
			m.maintenanceMu.RUnlock()
			cancelCtx, cancel := context.WithTimeout(context.Background(), exportFinalizeTimeout)
			_ = service.Cancel(cancelCtx, id)
			cancel()
			return ExportTask{}, errors.New("request audit export manager is stopping")
		}
		return job, nil
	}
	m.maintenanceMu.RUnlock()
	return job, err
}
