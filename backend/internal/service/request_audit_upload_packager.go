package service

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
)

type RequestAuditUploadPackager struct {
	audits          requestaudit.Repository
	uploads         BaiduNetdiskUploadRepository
	groups          BaiduNetdiskModelGroupRepository
	accounts        BaiduNetdiskAccountRepository
	sourceRoot      string
	uploadRoot      string
	readIndexedFile func(context.Context, requestaudit.FileIndex) ([]byte, error)
}

func NewRequestAuditUploadPackager(audits requestaudit.Repository, uploads BaiduNetdiskUploadRepository, groups BaiduNetdiskModelGroupRepository, accounts BaiduNetdiskAccountRepository, sourceRoot, uploadRoot string) *RequestAuditUploadPackager {
	return &RequestAuditUploadPackager{audits: audits, uploads: uploads, groups: groups, accounts: accounts, sourceRoot: sourceRoot, uploadRoot: uploadRoot}
}

// SetIndexedFileReader injects storage-aware audit reads. When configured,
// PackItem and PackBatch use it for every source record, allowing records
// stored on an overflow receiver to be packaged without assuming that the
// file exists below sourceRoot on this process.
func (p *RequestAuditUploadPackager) SetIndexedFileReader(reader func(context.Context, requestaudit.FileIndex) ([]byte, error)) {
	if p != nil {
		p.readIndexedFile = reader
	}
}

func (p *RequestAuditUploadPackager) PackItem(ctx context.Context, item BaiduNetdiskUploadItem) (BaiduNetdiskUploadJob, error) {
	if p == nil || p.audits == nil || p.uploads == nil || p.groups == nil || p.accounts == nil {
		return BaiduNetdiskUploadJob{}, errors.New("upload packager is unavailable")
	}
	if item.ID <= 0 {
		return BaiduNetdiskUploadJob{}, errors.New("upload item id is required")
	}
	index, err := p.audits.GetByID(ctx, item.AuditFileID)
	if err != nil {
		return BaiduNetdiskUploadJob{}, err
	}
	if err := requestaudit.ValidateRelativeFilePath(index.FilePath); err != nil {
		return BaiduNetdiskUploadJob{}, err
	}
	var payload []byte
	if p.readIndexedFile != nil {
		payload, err = p.readIndexedFile(ctx, index)
	} else {
		payload, err = readLocalAuditFile(p.sourceRoot, index.FilePath)
	}
	if err != nil {
		return BaiduNetdiskUploadJob{}, err
	}
	if _, err := requestaudit.ValidateRecordFile(payload, index); err != nil {
		return BaiduNetdiskUploadJob{}, err
	}
	digest := sha256.Sum256(payload)
	actualSHA := hex.EncodeToString(digest[:])
	account, err := p.accounts.Get(ctx, item.AccountID)
	if err != nil {
		return BaiduNetdiskUploadJob{}, err
	}
	remoteRoot, err := cleanRemoteRoot(account.RemoteRoot)
	if err != nil {
		return BaiduNetdiskUploadJob{}, err
	}
	remoteDir, err := cleanRemoteDir(item.RemoteDir)
	if err != nil {
		return BaiduNetdiskUploadJob{}, err
	}
	localDir := filepath.Join(p.uploadRoot, fmt.Sprintf("%d", item.AccountID))
	if err := os.MkdirAll(localDir, 0o700); err != nil {
		return BaiduNetdiskUploadJob{}, err
	}
	name := fmt.Sprintf("audit-%d-%s.tar.gz", item.AuditFileID, actualSHA[:12])
	createdAt := index.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Unix(0, 0).UTC()
	}
	dateDir := createdAt.UTC().Format("2006/01/02")
	finalPath := filepath.Join(localDir, name)
	tmp, err := os.CreateTemp(localDir, ".pack-*.tmp")
	if err != nil {
		return BaiduNetdiskUploadJob{}, err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := writeAuditTar(tmp, item, index, payload, actualSHA); err != nil {
		tmp.Close()
		return BaiduNetdiskUploadJob{}, err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return BaiduNetdiskUploadJob{}, err
	}
	if err := tmp.Close(); err != nil {
		return BaiduNetdiskUploadJob{}, err
	}
	if err := os.Rename(tmpName, finalPath); err != nil {
		return BaiduNetdiskUploadJob{}, err
	}
	archiveCommitted := false
	defer func() {
		if !archiveCommitted {
			_ = os.Remove(finalPath)
		}
	}()
	stat, err := os.Stat(finalPath)
	if err != nil {
		return BaiduNetdiskUploadJob{}, err
	}
	archiveSHA, err := hashFileSHA256(finalPath)
	if err != nil {
		return BaiduNetdiskUploadJob{}, err
	}
	job := BaiduNetdiskUploadJob{ItemID: item.ID, ModelGroupID: item.ModelGroupID, ModelName: item.ModelName, AccountID: item.AccountID, RemotePath: path.Join(remoteRoot, remoteDir, dateDir, name), LocalPath: finalPath, Size: stat.Size(), SHA256: archiveSHA, Status: BaiduUploadJobReady, CreatedAt: time.Now(), UpdatedAt: time.Now()}
	created, err := p.uploads.CreateJob(ctx, job)
	if err != nil {
		return BaiduNetdiskUploadJob{}, err
	}
	if created.Status == BaiduUploadJobCompleted || filepath.Clean(created.LocalPath) != filepath.Clean(finalPath) {
		// The repository may return an existing completed/leased job. Its archive
		// is authoritative, so the replacement produced by this attempt is not
		// part of the queue and must not become an orphan.
		_ = os.Remove(finalPath)
	}
	archiveCommitted = true
	return created, nil
}

func (p *RequestAuditUploadPackager) PackBatch(ctx context.Context, batch BaiduNetdiskUploadBatch) (BaiduNetdiskUploadArtifact, bool, error) {
	return p.packBatch(ctx, batch, nil)
}

func (p *RequestAuditUploadPackager) PackBatchGuarded(ctx context.Context, batch BaiduNetdiskUploadBatch, beforePublish func(context.Context) error) (BaiduNetdiskUploadArtifact, bool, error) {
	return p.packBatch(ctx, batch, beforePublish)
}

func (p *RequestAuditUploadPackager) packBatch(ctx context.Context, batch BaiduNetdiskUploadBatch, beforePublish func(context.Context) error) (BaiduNetdiskUploadArtifact, bool, error) {
	if p == nil {
		return BaiduNetdiskUploadArtifact{}, false, errors.New("upload packager is unavailable")
	}
	if batch.Job.ArchiveVersion <= 1 {
		if len(batch.Items) != 1 {
			return BaiduNetdiskUploadArtifact{}, false, packagingIntegrityError(nil, "legacy archive requires exactly one item")
		}
		job, err := p.PackItem(ctx, batch.Items[0])
		if err != nil {
			return BaiduNetdiskUploadArtifact{}, false, err
		}
		return BaiduNetdiskUploadArtifact{LocalPath: job.LocalPath, RemotePath: job.RemotePath, SHA256: job.SHA256, Size: job.Size}, false, nil
	}
	manifest, err := NewBaiduUploadArchiveManifest(batch)
	if err != nil {
		return BaiduNetdiskUploadArtifact{}, false, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return BaiduNetdiskUploadArtifact{}, false, packagingIntegrityError(err, "packaging canceled")
	}
	if path.Clean(batch.Job.RemotePath) != batch.Job.RemotePath || !strings.HasPrefix(batch.Job.RemotePath, "/apps/") || !strings.HasSuffix(batch.Job.RemotePath, ".zip") {
		return BaiduNetdiskUploadArtifact{}, false, packagingIntegrityError(nil, "remote archive path is invalid")
	}

	finalPath, err := baiduBatchArchivePath(p.uploadRoot, batch.Job)
	if err != nil {
		return BaiduNetdiskUploadArtifact{}, false, err
	}
	accountDir := filepath.Dir(finalPath)
	if err := ensureBatchArchiveDirectory(p.uploadRoot, accountDir); err != nil {
		return BaiduNetdiskUploadArtifact{}, false, err
	}
	if artifact, valid := p.validateBatchArtifact(ctx, finalPath, batch, manifest); valid {
		return artifact, true, nil
	}

	tmp, err := os.CreateTemp(accountDir, ".pack-*.tmp")
	if err != nil {
		return BaiduNetdiskUploadArtifact{}, false, err
	}
	tmpPath := tmp.Name()
	tmpClosed := false
	defer func() {
		if !tmpClosed {
			_ = tmp.Close()
		}
		_ = os.Remove(tmpPath)
	}()
	if err := p.writeBatchZIP(ctx, tmp, batch, manifest); err != nil {
		return BaiduNetdiskUploadArtifact{}, false, err
	}
	if err := tmp.Sync(); err != nil {
		return BaiduNetdiskUploadArtifact{}, false, err
	}
	if err := tmp.Close(); err != nil {
		return BaiduNetdiskUploadArtifact{}, false, err
	}
	tmpClosed = true
	if beforePublish != nil {
		if err := beforePublish(ctx); err != nil {
			return BaiduNetdiskUploadArtifact{}, false, err
		}
	}
	if err := ctx.Err(); err != nil {
		return BaiduNetdiskUploadArtifact{}, false, packagingIntegrityError(err, "packaging canceled before publication")
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return BaiduNetdiskUploadArtifact{}, false, err
	}
	if err := syncDirectory(accountDir); err != nil {
		return BaiduNetdiskUploadArtifact{}, false, err
	}
	artifact, valid := p.validateBatchArtifact(ctx, finalPath, batch, manifest)
	if !valid {
		return BaiduNetdiskUploadArtifact{}, false, packagingIntegrityError(nil, "published archive failed validation")
	}
	return artifact, false, nil
}

func (p *RequestAuditUploadPackager) writeBatchZIP(ctx context.Context, destination io.Writer, batch BaiduNetdiskUploadBatch, manifest BaiduUploadArchiveManifest) error {
	writer := zip.NewWriter(destination)
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return packagingIntegrityError(err, "encode archive manifest")
	}
	manifestEntry, err := writer.CreateHeader(deterministicZIPHeader("manifest.json"))
	if err != nil {
		return packagingIntegrityError(err, "create archive manifest entry")
	}
	if _, err := manifestEntry.Write(manifestBytes); err != nil {
		return packagingIntegrityError(err, "write archive manifest entry")
	}
	for index := range batch.Items {
		item := batch.Items[index]
		source, sourceIndex, err := p.openBatchAuditSource(ctx, item)
		if err != nil {
			_ = writer.Close()
			return err
		}
		entry, err := writer.CreateHeader(deterministicZIPHeader(fmt.Sprintf("records/%d.json", item.SourceAuditFileID)))
		if err != nil {
			source.Close()
			_ = writer.Close()
			return packagingIntegrityError(err, "create audit record entry")
		}
		_, validationErr := requestaudit.ValidateRecordStream(ctx, source, sourceIndex, entry)
		closeErr := source.Close()
		if validationErr != nil {
			_ = writer.Close()
			return packagingIntegrityError(validationErr, fmt.Sprintf("validate source audit file %d", item.SourceAuditFileID))
		}
		if closeErr != nil {
			_ = writer.Close()
			return packagingIntegrityError(closeErr, fmt.Sprintf("close source audit file %d", item.SourceAuditFileID))
		}
	}
	if err := writer.Close(); err != nil {
		return packagingIntegrityError(err, "close zip archive")
	}
	return nil
}

func (p *RequestAuditUploadPackager) validateBatchArtifact(ctx context.Context, archivePath string, batch BaiduNetdiskUploadBatch, expectedManifest BaiduUploadArchiveManifest) (BaiduNetdiskUploadArtifact, bool) {
	pathInfo, err := os.Lstat(archivePath)
	if err != nil || pathInfo.Mode()&os.ModeSymlink != 0 || !pathInfo.Mode().IsRegular() {
		return BaiduNetdiskUploadArtifact{}, false
	}
	archive, err := os.Open(archivePath)
	if err != nil {
		return BaiduNetdiskUploadArtifact{}, false
	}
	defer archive.Close()
	info, err := archive.Stat()
	if err != nil || !info.Mode().IsRegular() || !os.SameFile(pathInfo, info) {
		return BaiduNetdiskUploadArtifact{}, false
	}
	if batch.Job.Size > 0 && info.Size() != batch.Job.Size {
		return BaiduNetdiskUploadArtifact{}, false
	}
	hasher := sha256.New()
	if _, err := io.Copy(hasher, archive); err != nil {
		return BaiduNetdiskUploadArtifact{}, false
	}
	digest := hex.EncodeToString(hasher.Sum(nil))
	if batch.Job.SHA256 != "" && !strings.EqualFold(digest, batch.Job.SHA256) {
		return BaiduNetdiskUploadArtifact{}, false
	}
	reader, err := zip.NewReader(archive, info.Size())
	if err != nil {
		return BaiduNetdiskUploadArtifact{}, false
	}
	if len(reader.File) != len(batch.Items)+1 || reader.File[0].Name != "manifest.json" || !validDeterministicZIPEntry(reader.File[0]) || reader.File[0].UncompressedSize64 > 1<<20 {
		return BaiduNetdiskUploadArtifact{}, false
	}
	manifestReader, err := reader.File[0].Open()
	if err != nil {
		return BaiduNetdiskUploadArtifact{}, false
	}
	var actualManifest BaiduUploadArchiveManifest
	decoder := json.NewDecoder(io.LimitReader(manifestReader, 1<<20))
	decoder.DisallowUnknownFields()
	decodeErr := decoder.Decode(&actualManifest)
	var trailing any
	trailingErr := decoder.Decode(&trailing)
	closeErr := manifestReader.Close()
	if decodeErr != nil || !errors.Is(trailingErr, io.EOF) || closeErr != nil || !reflect.DeepEqual(actualManifest, expectedManifest) {
		return BaiduNetdiskUploadArtifact{}, false
	}
	for index := range batch.Items {
		entry := reader.File[index+1]
		item := batch.Items[index]
		if entry.Name != fmt.Sprintf("records/%d.json", item.SourceAuditFileID) || !validDeterministicZIPEntry(entry) || entry.UncompressedSize64 != uint64(item.SourceSize) {
			return BaiduNetdiskUploadArtifact{}, false
		}
		entryReader, err := entry.Open()
		if err != nil {
			return BaiduNetdiskUploadArtifact{}, false
		}
		_, validationErr := requestaudit.ValidateRecordStream(ctx, entryReader, batchSourceIndex(item), io.Discard)
		closeErr := entryReader.Close()
		if validationErr != nil || closeErr != nil {
			return BaiduNetdiskUploadArtifact{}, false
		}
	}
	return BaiduNetdiskUploadArtifact{LocalPath: archivePath, RemotePath: batch.Job.RemotePath, SHA256: digest, Size: info.Size()}, true
}

func baiduBatchArchiveName(job BaiduNetdiskUploadJob) (string, error) {
	remotePath := strings.TrimSpace(strings.ReplaceAll(job.RemotePath, `\`, "/"))
	remoteName := path.Base(remotePath)
	if strings.HasSuffix(remoteName, ".zip") && strings.Contains(remoteName, "-part-") && remoteName != "." {
		return remoteName, nil
	}
	hash := strings.TrimPrefix(strings.TrimSpace(job.PlanKey), "v2:")
	if len(hash) != sha256.Size*2 {
		return "", packagingIntegrityError(nil, "plan key is invalid")
	}
	if _, err := hex.DecodeString(hash); err != nil {
		return "", packagingIntegrityError(err, "plan key is invalid")
	}
	date, err := time.Parse("2006-01-02", strings.TrimSpace(job.SourceDate))
	if err != nil {
		return "", packagingIntegrityError(err, "source date is invalid")
	}
	return fmt.Sprintf("audit-%s-%s.zip", date.UTC().Format("2006-01-02"), hash[:16]), nil
}

func baiduBatchArchivePath(uploadRoot string, job BaiduNetdiskUploadJob) (string, error) {
	uploadRoot = strings.TrimSpace(uploadRoot)
	if uploadRoot == "" {
		return "", packagingIntegrityError(nil, "upload root is unavailable")
	}
	archiveName, err := baiduBatchArchiveName(job)
	if err != nil {
		return "", err
	}
	if job.AccountID <= 0 {
		return "", packagingIntegrityError(nil, "account is invalid")
	}
	return filepath.Join(uploadRoot, fmt.Sprintf("%d", job.AccountID), archiveName), nil
}

func deterministicZIPHeader(name string) *zip.FileHeader {
	header := &zip.FileHeader{Name: name, Method: zip.Deflate}
	header.SetModTime(time.Unix(0, 0).UTC())
	header.SetMode(0o600)
	return header
}

func validDeterministicZIPEntry(entry *zip.File) bool {
	return entry != nil && entry.Modified.UTC().Equal(time.Unix(0, 0).UTC()) && entry.Mode().IsRegular() && entry.Mode().Perm() == 0o600
}

func (p *RequestAuditUploadPackager) openBatchAuditSource(ctx context.Context, item BaiduNetdiskUploadItem) (io.ReadCloser, requestaudit.FileIndex, error) {
	sourceIndex := batchSourceIndex(item)
	if p != nil && p.readIndexedFile != nil {
		if p.audits != nil {
			if item.SourceAuditFileID <= 0 {
				return nil, requestaudit.FileIndex{}, packagingIntegrityError(errors.New("source audit file ID is missing"), "read indexed source audit file")
			}
			indexed, err := p.audits.GetByID(ctx, item.SourceAuditFileID)
			if err != nil {
				return nil, requestaudit.FileIndex{}, packagingIntegrityError(err, "read indexed source audit file")
			}
			sourceIndex = indexed
		}
		payload, err := p.readIndexedFile(ctx, sourceIndex)
		if err != nil {
			return nil, requestaudit.FileIndex{}, packagingIntegrityError(err, "read indexed source audit file")
		}
		return io.NopCloser(bytes.NewReader(payload)), sourceIndex, nil
	}
	return openLocalBatchAuditSource(p.sourceRoot, item)
}

func openLocalBatchAuditSource(sourceRoot string, item BaiduNetdiskUploadItem) (*os.File, requestaudit.FileIndex, error) {
	if err := requestaudit.ValidateRelativeFilePath(item.SourcePath); err != nil {
		return nil, requestaudit.FileIndex{}, packagingIntegrityError(err, "source path is unsafe")
	}
	rootAbs, err := filepath.Abs(sourceRoot)
	if err != nil {
		return nil, requestaudit.FileIndex{}, packagingIntegrityError(err, "resolve source root")
	}
	rootReal, err := filepath.EvalSymlinks(rootAbs)
	if err != nil {
		return nil, requestaudit.FileIndex{}, packagingIntegrityError(err, "resolve source root")
	}
	sourceAbs := filepath.Join(rootAbs, filepath.FromSlash(item.SourcePath))
	if !isWithinPath(rootAbs, sourceAbs) {
		return nil, requestaudit.FileIndex{}, packagingIntegrityError(requestaudit.ErrUnsafeFilePath, "source path escapes audit root")
	}
	sourceReal, err := filepath.EvalSymlinks(sourceAbs)
	if err != nil {
		return nil, requestaudit.FileIndex{}, packagingIntegrityError(err, "resolve source audit file")
	}
	expectedReal := filepath.Join(rootReal, filepath.FromSlash(item.SourcePath))
	if !isWithinPath(rootReal, sourceReal) || filepath.Clean(sourceReal) != filepath.Clean(expectedReal) {
		return nil, requestaudit.FileIndex{}, packagingIntegrityError(requestaudit.ErrUnsafeFilePath, "source path contains a symbolic link")
	}
	info, err := os.Lstat(sourceAbs)
	if err != nil {
		return nil, requestaudit.FileIndex{}, packagingIntegrityError(err, "inspect source audit file")
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, requestaudit.FileIndex{}, packagingIntegrityError(requestaudit.ErrUnsafeFilePath, "source audit file is not regular")
	}
	file, err := os.Open(sourceAbs)
	if err != nil {
		return nil, requestaudit.FileIndex{}, packagingIntegrityError(err, "open source audit file")
	}
	openedInfo, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, requestaudit.FileIndex{}, packagingIntegrityError(err, "inspect opened source audit file")
	}
	if !openedInfo.Mode().IsRegular() || !os.SameFile(info, openedInfo) {
		file.Close()
		return nil, requestaudit.FileIndex{}, packagingIntegrityError(requestaudit.ErrUnsafeFilePath, "source audit file changed while opening")
	}
	openedReal, err := filepath.EvalSymlinks(sourceAbs)
	if err != nil || filepath.Clean(openedReal) != filepath.Clean(expectedReal) {
		file.Close()
		if err != nil {
			return nil, requestaudit.FileIndex{}, packagingIntegrityError(err, "recheck source audit path")
		}
		return nil, requestaudit.FileIndex{}, packagingIntegrityError(requestaudit.ErrUnsafeFilePath, "source audit path changed while opening")
	}
	return file, batchSourceIndex(item), nil
}

func readLocalAuditFile(sourceRoot, relativePath string) ([]byte, error) {
	if err := requestaudit.ValidateRelativeFilePath(relativePath); err != nil {
		return nil, err
	}
	rootAbs, err := filepath.Abs(sourceRoot)
	if err != nil {
		return nil, err
	}
	rootReal, err := filepath.EvalSymlinks(rootAbs)
	if err != nil {
		return nil, err
	}
	sourceAbs := filepath.Join(rootAbs, filepath.FromSlash(relativePath))
	if !isWithinPath(rootAbs, sourceAbs) {
		return nil, requestaudit.ErrUnsafeFilePath
	}
	sourceReal, err := filepath.EvalSymlinks(sourceAbs)
	if err != nil {
		return nil, err
	}
	expectedReal := filepath.Join(rootReal, filepath.FromSlash(relativePath))
	if !isWithinPath(rootReal, sourceReal) || filepath.Clean(sourceReal) != filepath.Clean(expectedReal) {
		return nil, requestaudit.ErrUnsafeFilePath
	}
	info, err := os.Lstat(sourceAbs)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, requestaudit.ErrUnsafeFilePath
	}
	return os.ReadFile(sourceReal)
}

func batchSourceIndex(item BaiduNetdiskUploadItem) requestaudit.FileIndex {
	return requestaudit.FileIndex{
		ID:              item.SourceAuditFileID,
		RequestID:       item.SourceRequestID,
		RequestedModel:  item.ModelName,
		FilePath:        item.SourcePath,
		FileSize:        item.SourceSize,
		SHA256:          item.SourceSHA256,
		CreatedAt:       item.SourceCreatedAt,
		StorageNodeID:   item.SourceStorageNodeID,
		StorageVolumeID: item.SourceStorageVolumeID,
	}
}

func ensureBatchArchiveDirectory(uploadRoot, accountDir string) error {
	rootAbs, err := filepath.Abs(uploadRoot)
	if err != nil {
		return err
	}
	accountAbs, err := filepath.Abs(accountDir)
	if err != nil || !isWithinPath(rootAbs, accountAbs) {
		return requestaudit.ErrUnsafeFilePath
	}
	if err := os.MkdirAll(accountAbs, 0o700); err != nil {
		return err
	}
	info, err := os.Lstat(accountAbs)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return requestaudit.ErrUnsafeFilePath
	}
	return nil
}

func syncDirectory(directory string) error {
	handle, err := os.Open(directory)
	if err != nil {
		return err
	}
	defer handle.Close()
	return handle.Sync()
}

func hashFileSHA256(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		return "", err
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func writeAuditTar(w io.Writer, item BaiduNetdiskUploadItem, index requestaudit.FileIndex, payload []byte, sha string) error {
	gz := gzip.NewWriter(w)
	tarWriter := tar.NewWriter(gz)
	manifest := struct {
		AuditFileID    int64  `json:"audit_file_id"`
		RequestID      string `json:"request_id"`
		RequestedModel string `json:"requested_model"`
		SourcePath     string `json:"source_path"`
		SHA256         string `json:"sha256"`
		Size           int64  `json:"size"`
	}{item.AuditFileID, index.RequestID, item.ModelName, index.FilePath, sha, int64(len(payload))}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	if err := writeTarEntry(tarWriter, "manifest.json", manifestBytes, 0o600); err != nil {
		return err
	}
	if err := writeTarEntry(tarWriter, fmt.Sprintf("records/%d.json", item.AuditFileID), payload, 0o600); err != nil {
		return err
	}
	if err := tarWriter.Close(); err != nil {
		return err
	}
	return gz.Close()
}

func writeTarEntry(w *tar.Writer, name string, data []byte, mode int64) error {
	if err := w.WriteHeader(&tar.Header{Name: name, Mode: mode, Size: int64(len(data)), ModTime: time.Unix(0, 0).UTC()}); err != nil {
		return err
	}
	_, err := w.Write(data)
	return err
}

func cleanRemoteRoot(value string) (string, error) {
	return NormalizeBaiduNetdiskRemoteRoot(value)
}

func cleanRemoteDir(value string) (string, error) {
	value = strings.TrimSpace(strings.ReplaceAll(value, "\\", "/"))
	if value == "" || strings.HasPrefix(value, "/") {
		return "", errors.New("remote directory is required")
	}
	clean := path.Clean(value)
	if clean == "" || clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return "", errors.New("remote directory escapes root")
	}
	return clean, nil
}

func isWithinPath(root, candidate string) bool {
	rel, err := filepath.Rel(root, candidate)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}
