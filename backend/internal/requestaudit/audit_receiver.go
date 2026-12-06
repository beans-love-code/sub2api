package requestaudit

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

type AuditReceiverOptions struct {
	RootDir       string
	NodeID        string
	Token         string
	MaxFrameBytes int64
	MaxSessions   int
	Finalizer     *Finalizer
	Finalizers    map[string]*Finalizer
	Router        *storageRouter
	OnCommit      func(string) bool
}

type AuditReceiver struct {
	rootDir       string
	nodeID        string
	token         []byte
	maxFrameBytes int64
	maxSessions   int
	finalizer     *Finalizer
	finalizers    map[string]*Finalizer
	storageRouter *storageRouter
	volumeRoots   map[string]string
	onCommit      func(string) bool
	mu            sync.Mutex
	sessions      map[string]*auditReceiverSession
	deleteMu      sync.Mutex
}

type auditReceiverSession struct {
	mu              sync.Mutex
	requestID       string
	spool           *spoolWriter
	rootDir         string
	storageVolumeID string
	finalizer       *Finalizer
	expectedSeq     uint64
	frameDigests    map[uint64]string
	metadataSeen    bool
	readyPath       string
	committed       bool
	commitAccepted  bool
	discarded       bool
	finalized       bool
	updatedAt       time.Time
}

type receiverCreateRequest struct {
	SessionID string `json:"session_id"`
	RequestID string `json:"request_id"`
}

type receiverDeleteManifest struct {
	OperationID      string                `json:"operation_id"`
	Files            []receiverDeleteEntry `json:"files"`
	RestoreRequested bool                  `json:"restore_requested,omitempty"`
	PurgeRequested   bool                  `json:"purge_requested,omitempty"`
}

type receiverDeleteEntry struct {
	Original string `json:"original"`
	Trash    string `json:"trash"`
}

func NewAuditReceiver(options AuditReceiverOptions) *AuditReceiver {
	root := strings.TrimSpace(options.RootDir)
	if root == "" {
		root = filepath.Join("data", "request-audit")
	}
	if absolute, err := filepath.Abs(root); err == nil {
		root = absolute
	}
	if options.MaxFrameBytes <= 0 || options.MaxFrameBytes > maxSpoolFrameSize {
		options.MaxFrameBytes = maxSpoolFrameSize
	}
	if options.MaxSessions <= 0 || options.MaxSessions > maxReceiverSessions {
		options.MaxSessions = maxReceiverSessions
	}
	finalizers := make(map[string]*Finalizer, len(options.Finalizers)+1)
	for id, finalizer := range options.Finalizers {
		if strings.TrimSpace(id) != "" && finalizer != nil {
			finalizers[id] = finalizer
		}
	}
	if options.Finalizer != nil && finalizers["default"] == nil {
		finalizers["default"] = options.Finalizer
	}
	router := options.Router
	volumeRoots := make(map[string]string)
	if router == nil {
		router = newStorageRouter(StorageRouterOptions{RootDir: root, NodeID: strings.TrimSpace(options.NodeID)})
		volumeRoots["default"] = root
	} else {
		for _, volume := range router.volumes {
			volumeRoots[volume.ID] = volume.RootDir
		}
	}
	return &AuditReceiver{
		rootDir: root, nodeID: strings.TrimSpace(options.NodeID), token: []byte(options.Token),
		maxFrameBytes: options.MaxFrameBytes, maxSessions: options.MaxSessions,
		finalizer: options.Finalizer, finalizers: finalizers, storageRouter: router, volumeRoots: volumeRoots,
		onCommit: options.OnCommit, sessions: make(map[string]*auditReceiverSession),
	}
}

func (r *AuditReceiver) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	if r == nil || len(r.token) == 0 {
		http.Error(w, "request audit receiver unavailable", http.StatusServiceUnavailable)
		return
	}
	if !r.authorized(request) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	path := strings.TrimPrefix(request.URL.Path, auditReceiverPrefix)
	if path == request.URL.Path {
		http.NotFound(w, request)
		return
	}
	path = strings.Trim(path, "/")
	parts := strings.Split(path, "/")
	if len(parts) == 1 && parts[0] == "spools" && request.Method == http.MethodPost {
		r.createSpool(w, request)
		return
	}
	if len(parts) >= 2 && parts[0] == "spools" {
		session, ok := r.getSession(parts[1])
		if !ok {
			http.Error(w, "request audit spool session not found", http.StatusNotFound)
			return
		}
		if len(parts) == 4 && parts[2] == "frames" && request.Method == http.MethodPost {
			r.appendFrame(w, request, parts[1], session, parts[3])
			return
		}
		if len(parts) == 3 && request.Method == http.MethodPost {
			switch parts[2] {
			case "checkpoint":
				r.checkpoint(w, session)
			case "commit":
				r.commit(w, request, session)
			case "discard":
				r.discard(w, session)
			default:
				http.NotFound(w, request)
			}
			return
		}
	}
	if path == "files" && request.Method == http.MethodGet {
		r.readFile(w, request)
		return
	}
	if path == "files/delete/stage" && request.Method == http.MethodPost {
		r.stageDelete(w, request)
		return
	}
	if path == "files/delete/restore" && request.Method == http.MethodPost {
		r.restoreDelete(w, request)
		return
	}
	if path == "files/delete/purge" && request.Method == http.MethodPost {
		r.purgeDelete(w, request)
		return
	}
	http.NotFound(w, request)
}

func (r *AuditReceiver) authorized(request *http.Request) bool {
	if request == nil {
		return false
	}
	const prefix = "Bearer "
	value := request.Header.Get("Authorization")
	if !strings.HasPrefix(value, prefix) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(strings.TrimPrefix(value, prefix)), r.token) == 1
}

func (r *AuditReceiver) createSpool(w http.ResponseWriter, request *http.Request) {
	var payload receiverCreateRequest
	if err := decodeReceiverJSON(w, request, &payload); err != nil {
		http.Error(w, "invalid spool creation request", http.StatusBadRequest)
		return
	}
	sessionID, err := uuid.Parse(strings.TrimSpace(payload.SessionID))
	if err != nil || strings.TrimSpace(payload.RequestID) == "" || len(payload.RequestID) > 256 {
		http.Error(w, "invalid spool creation request", http.StatusBadRequest)
		return
	}
	key := sessionID.String()
	r.mu.Lock()
	if current := r.sessions[key]; current != nil {
		r.mu.Unlock()
		if current.requestID != payload.RequestID {
			http.Error(w, "session ID is already bound to another request", http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusOK)
		return
	}
	r.pruneCompletedSessionsLocked()
	active := 0
	for _, session := range r.sessions {
		if !session.committed && !session.discarded {
			active++
		}
	}
	if active >= r.maxSessions {
		r.mu.Unlock()
		http.Error(w, "request audit receiver is at capacity", http.StatusTooManyRequests)
		return
	}
	r.mu.Unlock()
	if r.storageRouter == nil {
		http.Error(w, "request audit receiver has no available storage volumes", http.StatusInsufficientStorage)
		return
	}
	spoolValue, nodeID, volumeID, remote, err := r.storageRouter.OpenSpoolWithVolume(request.Context(), key)
	if err != nil || remote || nodeID != r.nodeID {
		if err == nil {
			err = errors.New("receiver spool was routed away from this node")
		}
		http.Error(w, "could not create request audit spool", http.StatusInsufficientStorage)
		return
	}
	spool, ok := spoolValue.(*spoolWriter)
	if !ok {
		http.Error(w, "could not create request audit spool", http.StatusInsufficientStorage)
		return
	}
	root := r.volumeRoots[volumeID]
	if root == "" {
		_, _ = spool.Discard()
		http.Error(w, "selected request audit volume is unavailable", http.StatusInsufficientStorage)
		return
	}
	session := &auditReceiverSession{
		requestID: payload.RequestID, spool: spool, rootDir: root, storageVolumeID: volumeID,
		finalizer: r.finalizers[volumeID], expectedSeq: 1, frameDigests: make(map[uint64]string), updatedAt: time.Now().UTC(),
	}
	if session.finalizer == nil && volumeID == "default" {
		session.finalizer = r.finalizer
	}
	r.mu.Lock()
	if existing := r.sessions[key]; existing != nil {
		r.mu.Unlock()
		_, _ = spool.Discard()
		if existing.requestID != payload.RequestID {
			http.Error(w, "session ID is already bound to another request", http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusOK)
		return
	}
	r.sessions[key] = session
	r.mu.Unlock()
	w.WriteHeader(http.StatusCreated)
}

func (r *AuditReceiver) pruneCompletedSessionsLocked() {
	cutoff := time.Now().Add(-24 * time.Hour)
	for id, session := range r.sessions {
		session.mu.Lock()
		remove := (session.committed || session.discarded) && session.updatedAt.Before(cutoff)
		session.mu.Unlock()
		if remove {
			delete(r.sessions, id)
		}
	}
	if len(r.sessions) <= r.maxSessions*2 {
		return
	}
	type candidate struct {
		id string
		at time.Time
	}
	candidates := make([]candidate, 0, len(r.sessions))
	for id, session := range r.sessions {
		session.mu.Lock()
		if session.committed || session.discarded {
			candidates = append(candidates, candidate{id: id, at: session.updatedAt})
		}
		session.mu.Unlock()
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].at.Before(candidates[j].at) })
	for _, item := range candidates {
		if len(r.sessions) <= r.maxSessions*2 {
			break
		}
		delete(r.sessions, item.id)
	}
}

func (r *AuditReceiver) getSession(id string) (*auditReceiverSession, bool) {
	parsed, err := uuid.Parse(id)
	if err != nil {
		return nil, false
	}
	r.mu.Lock()
	session := r.sessions[parsed.String()]
	r.mu.Unlock()
	return session, session != nil
}

func (r *AuditReceiver) appendFrame(w http.ResponseWriter, request *http.Request, sessionID string, session *auditReceiverSession, sequenceText string) {
	sequence, err := strconv.ParseUint(sequenceText, 10, 64)
	if err != nil || sequence == 0 {
		http.Error(w, "invalid frame sequence", http.StatusBadRequest)
		return
	}
	if request.ContentLength > r.maxFrameBytes+spoolFrameHeaderSize {
		http.Error(w, "request audit frame exceeds size limit", http.StatusRequestEntityTooLarge)
		return
	}
	digestText := strings.ToLower(strings.TrimSpace(request.Header.Get("X-Request-Audit-SHA256")))
	digestBytes, err := hex.DecodeString(digestText)
	if err != nil || len(digestBytes) != sha256.Size || request.Header.Get("X-Request-Audit-Sequence") != sequenceText {
		http.Error(w, "invalid frame digest or sequence", http.StatusBadRequest)
		return
	}
	sequenceDigest := string(digestBytes)
	session.mu.Lock()
	defer session.mu.Unlock()
	if session.committed || session.discarded {
		http.Error(w, "request audit spool is closed", http.StatusConflict)
		return
	}
	if sequence < session.expectedSeq {
		if prior, ok := session.frameDigests[sequence]; ok && subtle.ConstantTimeCompare([]byte(prior), digestBytes) == 1 {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.Error(w, "frame sequence was already used with different content", http.StatusConflict)
		return
	}
	if sequence != session.expectedSeq {
		http.Error(w, "request audit frames must be appended in order", http.StatusConflict)
		return
	}
	if err := spoolEnsurePrivateDir(session.rootDir, filepath.Join(session.rootDir, ".spool")); err != nil {
		http.Error(w, "request audit storage unavailable", http.StatusInsufficientStorage)
		return
	}
	temp, err := os.CreateTemp(filepath.Join(session.rootDir, ".spool"), ".receiver-frame-*.tmp")
	if err != nil {
		http.Error(w, "request audit storage unavailable", http.StatusInsufficientStorage)
		return
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	hasher := sha256.New()
	limited := http.MaxBytesReader(w, request.Body, r.maxFrameBytes+spoolFrameHeaderSize)
	if _, err := io.Copy(io.MultiWriter(temp, hasher), limited); err != nil {
		_ = temp.Close()
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "request audit frame exceeds size limit", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "could not receive request audit frame", http.StatusBadRequest)
		}
		return
	}
	if subtle.ConstantTimeCompare(hasher.Sum(nil), digestBytes) != 1 {
		_ = temp.Close()
		http.Error(w, "request audit frame digest mismatch", http.StatusBadRequest)
		return
	}
	info, err := temp.Stat()
	if err != nil || info.Size() < spoolFrameHeaderSize {
		_ = temp.Close()
		http.Error(w, "request audit frame is invalid", http.StatusBadRequest)
		return
	}
	var header [spoolFrameHeaderSize]byte
	if _, err := temp.ReadAt(header[:], 0); err != nil {
		_ = temp.Close()
		http.Error(w, "request audit frame is invalid", http.StatusBadRequest)
		return
	}
	frameType := spoolFrameType(header[0])
	frameSize := binary.BigEndian.Uint64(header[1:])
	if !validSpoolFrameType(frameType) || int64(frameSize) > r.maxFrameBytes || info.Size() != spoolFrameHeaderSize+int64(frameSize) {
		_ = temp.Close()
		http.Error(w, "request audit frame is invalid", http.StatusBadRequest)
		return
	}
	if frameType == spoolFrameMetadata {
		if frameSize > maxReceiverJSONBody*16 {
			_ = temp.Close()
			http.Error(w, "request audit metadata exceeds size limit", http.StatusRequestEntityTooLarge)
			return
		}
		payload := make([]byte, int(frameSize))
		if _, err := temp.ReadAt(payload, spoolFrameHeaderSize); err != nil {
			_ = temp.Close()
			http.Error(w, "request audit metadata is invalid", http.StatusBadRequest)
			return
		}
		var metadata spoolMetadataRecord
		if err := json.Unmarshal(payload, &metadata); err != nil || metadata.RequestID != session.requestID {
			_ = temp.Close()
			http.Error(w, "request audit metadata does not match session", http.StatusBadRequest)
			return
		}
		metadata.StorageNodeID = r.nodeID
		metadata.StorageVolumeID = session.storageVolumeID
		payload, err = json.Marshal(metadata)
		if err != nil {
			_ = temp.Close()
			http.Error(w, "could not encode request audit metadata", http.StatusInternalServerError)
			return
		}
		if err := session.spool.Append(frameType, payload); err != nil {
			http.Error(w, "could not persist request audit frame", http.StatusInsufficientStorage)
			return
		}
		session.metadataSeen = true
	} else {
		if _, err := temp.Seek(spoolFrameHeaderSize, io.SeekStart); err != nil {
			http.Error(w, "could not read request audit frame", http.StatusInternalServerError)
			return
		}
		if err := session.spool.AppendReader(frameType, temp, int64(frameSize)); err != nil {
			http.Error(w, "could not persist request audit frame", http.StatusInsufficientStorage)
			return
		}
	}
	if err := temp.Close(); err != nil {
		http.Error(w, "could not close request audit frame", http.StatusInsufficientStorage)
		return
	}
	session.frameDigests[sequence] = sequenceDigest
	session.expectedSeq++
	session.updatedAt = time.Now().UTC()
	_ = sessionID
	w.WriteHeader(http.StatusNoContent)
}

func (r *AuditReceiver) checkpoint(w http.ResponseWriter, session *auditReceiverSession) {
	session.mu.Lock()
	defer session.mu.Unlock()
	if session.committed || session.discarded {
		http.Error(w, "request audit spool is closed", http.StatusConflict)
		return
	}
	if err := session.spool.Checkpoint(); err != nil {
		http.Error(w, "could not persist request audit checkpoint", http.StatusInsufficientStorage)
		return
	}
	session.updatedAt = time.Now().UTC()
	w.WriteHeader(http.StatusNoContent)
}

func (r *AuditReceiver) commit(w http.ResponseWriter, request *http.Request, session *auditReceiverSession) {
	session.mu.Lock()
	defer session.mu.Unlock()
	if session.discarded {
		http.Error(w, "request audit spool was discarded", http.StatusConflict)
		return
	}
	if !session.committed {
		readyPath, err := session.spool.Commit()
		if err != nil {
			http.Error(w, "could not commit request audit spool", http.StatusInsufficientStorage)
			return
		}
		session.readyPath = readyPath
		session.committed = true
	}
	if session.finalized || session.commitAccepted {
		session.updatedAt = time.Now().UTC()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"ready_path": session.readyPath, "storage_volume_id": session.storageVolumeID})
		return
	}
	if session.finalizer != nil {
		if err := session.finalizer.Process(request.Context(), session.readyPath, false); err != nil {
			http.Error(w, "request audit finalization is temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		session.finalized = true
	} else if r.onCommit != nil {
		if !r.onCommit(session.readyPath) {
			http.Error(w, "request audit receiver queue is full", http.StatusServiceUnavailable)
			return
		}
		session.commitAccepted = true
	}
	session.updatedAt = time.Now().UTC()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"ready_path": session.readyPath, "storage_volume_id": session.storageVolumeID})
}

func (r *AuditReceiver) discard(w http.ResponseWriter, session *auditReceiverSession) {
	session.mu.Lock()
	defer session.mu.Unlock()
	if session.committed {
		http.Error(w, "request audit spool is already committed", http.StatusConflict)
		return
	}
	if !session.discarded {
		if _, err := session.spool.Discard(); err != nil {
			http.Error(w, "could not discard request audit spool", http.StatusInsufficientStorage)
			return
		}
		session.discarded = true
	}
	session.updatedAt = time.Now().UTC()
	w.WriteHeader(http.StatusNoContent)
}

func decodeReceiverJSON(w http.ResponseWriter, request *http.Request, target any) error {
	request.Body = http.MaxBytesReader(w, request.Body, maxReceiverJSONBody)
	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("trailing request JSON")
		}
		return err
	}
	return nil
}

func (r *AuditReceiver) readFile(w http.ResponseWriter, request *http.Request) {
	relative := request.URL.Query().Get("path")
	volumeID := request.URL.Query().Get("volume_id")
	path, err := r.safeFilePath(volumeID, relative)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, os.ErrNotExist) {
			status = http.StatusNotFound
		}
		http.Error(w, "invalid request audit file path", status)
		return
	}
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			http.NotFound(w, request)
		} else {
			http.Error(w, "request audit file unavailable", http.StatusInternalServerError)
		}
		return
	}
	if !info.Mode().IsRegular() || info.Size() < 0 || info.Size() > maxSpoolFrameSize {
		http.Error(w, "request audit file is invalid", http.StatusBadRequest)
		return
	}
	file, err := os.Open(path)
	if err != nil {
		http.Error(w, "request audit file unavailable", http.StatusInternalServerError)
		return
	}
	defer file.Close()
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size(), 10))
	_, _ = io.Copy(w, io.LimitReader(file, maxSpoolFrameSize))
}

func (r *AuditReceiver) rootForVolume(volumeID string) (string, error) {
	volumeID = strings.TrimSpace(volumeID)
	if volumeID == "" {
		volumeID = "default"
	}
	root, ok := r.volumeRoots[volumeID]
	if !ok {
		return "", fmt.Errorf("request audit storage volume %q is unavailable", volumeID)
	}
	return filepath.Abs(root)
}

func (r *AuditReceiver) safeFilePath(volumeID, relativePath string) (string, error) {
	if err := ValidateRelativeFilePath(relativePath); err != nil {
		return "", err
	}
	root, err := r.rootForVolume(volumeID)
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

func (r *AuditReceiver) stageDelete(w http.ResponseWriter, request *http.Request) {
	var payload struct {
		OperationID string   `json:"operation_id"`
		VolumeID    string   `json:"volume_id"`
		Paths       []string `json:"paths"`
	}
	if err := decodeReceiverJSON(w, request, &payload); err != nil {
		http.Error(w, "invalid delete staging request", http.StatusBadRequest)
		return
	}
	operationID, err := uuid.Parse(strings.TrimSpace(payload.OperationID))
	if err != nil || len(payload.Paths) > 5000 {
		http.Error(w, "invalid delete staging request", http.StatusBadRequest)
		return
	}
	paths := make([]string, 0, len(payload.Paths))
	seen := make(map[string]struct{}, len(payload.Paths))
	for _, path := range payload.Paths {
		if err := ValidateRelativeFilePath(path); err != nil {
			http.Error(w, "invalid request audit file path", http.StatusBadRequest)
			return
		}
		path = filepath.ToSlash(filepath.Clean(filepath.FromSlash(path)))
		if _, exists := seen[path]; exists {
			continue
		}
		seen[path] = struct{}{}
		paths = append(paths, path)
	}
	r.deleteMu.Lock()
	err = r.stageDeleteOperation(payload.VolumeID, operationID.String(), paths)
	r.deleteMu.Unlock()
	if err != nil {
		http.Error(w, "could not stage request audit deletion", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (r *AuditReceiver) stageDeleteOperation(volumeID, operationID string, paths []string) error {
	root, err := r.rootForVolume(volumeID)
	if err != nil {
		return err
	}
	trashRoot := filepath.Join(root, ".trash")
	opDir := filepath.Join(trashRoot, "remote-"+operationID)
	if err := spoolEnsurePrivateDir(root, trashRoot); err != nil {
		return err
	}
	if err := spoolEnsurePrivateDir(trashRoot, opDir); err != nil {
		return err
	}
	manifestPath := filepath.Join(opDir, "manifest.json")
	manifest := receiverDeleteManifest{OperationID: operationID, Files: make([]receiverDeleteEntry, 0, len(paths))}
	if body, err := os.ReadFile(manifestPath); err == nil {
		if json.Unmarshal(body, &manifest) != nil || manifest.OperationID != operationID {
			return ErrUnsafeFilePath
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	} else {
		for i, relative := range paths {
			manifest.Files = append(manifest.Files, receiverDeleteEntry{Original: relative, Trash: fmt.Sprintf("file-%06d.body", i)})
		}
		if err := writeAtomicJSON(manifestPath, manifest, syncDirectory); err != nil {
			return err
		}
	}
	for _, item := range manifest.Files {
		if err := ValidateRelativeFilePath(item.Original); err != nil || filepath.Base(item.Trash) != item.Trash {
			return ErrUnsafeFilePath
		}
		original, err := r.safeFilePath(volumeID, item.Original)
		if err != nil {
			return err
		}
		trash := filepath.Join(opDir, item.Trash)
		if _, err := os.Lstat(trash); err == nil {
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		info, err := os.Lstat(original)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return ErrUnsafeFilePath
		}
		if err := os.Rename(original, trash); err != nil {
			return err
		}
		if err := errors.Join(syncDirectory(filepath.Dir(original)), syncDirectory(opDir)); err != nil {
			return err
		}
	}
	return nil
}

func (r *AuditReceiver) restoreDelete(w http.ResponseWriter, request *http.Request) {
	var payload struct {
		OperationID string   `json:"operation_id"`
		VolumeIDs   []string `json:"volume_ids"`
	}
	if err := decodeReceiverJSON(w, request, &payload); err != nil {
		http.Error(w, "invalid delete restoration request", http.StatusBadRequest)
		return
	}
	operationID, err := uuid.Parse(strings.TrimSpace(payload.OperationID))
	if err != nil {
		http.Error(w, "invalid delete operation ID", http.StatusBadRequest)
		return
	}
	r.deleteMu.Lock()
	for _, volumeID := range receiverVolumeIDs(payload.VolumeIDs) {
		err = errors.Join(err, r.restoreDeleteOperation(volumeID, operationID.String()))
	}
	r.deleteMu.Unlock()
	if err != nil {
		http.Error(w, "could not restore request audit files", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (r *AuditReceiver) restoreDeleteOperation(volumeID, operationID string) error {
	root, err := r.rootForVolume(volumeID)
	if err != nil {
		return err
	}
	opDir := filepath.Join(root, ".trash", "remote-"+operationID)
	manifest, err := r.readDeleteManifest(opDir, operationID)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if manifest.PurgeRequested {
		return errors.New("request audit delete operation is already marked for purge")
	}
	if !manifest.RestoreRequested {
		manifest.RestoreRequested = true
		if err := writeAtomicJSON(filepath.Join(opDir, "manifest.json"), manifest, syncDirectory); err != nil {
			return err
		}
	}
	for _, item := range manifest.Files {
		original, err := r.safeFilePath(volumeID, item.Original)
		if err != nil {
			return err
		}
		trash := filepath.Join(opDir, filepath.Base(item.Trash))
		if _, err := os.Lstat(trash); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return err
		}
		if _, err := os.Lstat(original); err == nil {
			return fmt.Errorf("restore conflict for request audit path %s", item.Original)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(original), 0o750); err != nil {
			return err
		}
		if err := os.Rename(trash, original); err != nil {
			return err
		}
		if err := errors.Join(syncDirectory(filepath.Dir(original)), syncDirectory(opDir)); err != nil {
			return err
		}
	}
	return errors.Join(os.RemoveAll(opDir), syncDirectory(filepath.Dir(opDir)))
}

func (r *AuditReceiver) purgeDelete(w http.ResponseWriter, request *http.Request) {
	var payload struct {
		OperationID string   `json:"operation_id"`
		VolumeIDs   []string `json:"volume_ids"`
	}
	if err := decodeReceiverJSON(w, request, &payload); err != nil {
		http.Error(w, "invalid delete purge request", http.StatusBadRequest)
		return
	}
	operationID, err := uuid.Parse(strings.TrimSpace(payload.OperationID))
	if err != nil {
		http.Error(w, "invalid delete operation ID", http.StatusBadRequest)
		return
	}
	r.deleteMu.Lock()
	for _, volumeID := range receiverVolumeIDs(payload.VolumeIDs) {
		err = errors.Join(err, r.purgeDeleteOperation(volumeID, operationID.String()))
	}
	r.deleteMu.Unlock()
	if err != nil {
		http.Error(w, "could not purge request audit files", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (r *AuditReceiver) purgeDeleteOperation(volumeID, operationID string) error {
	root, err := r.rootForVolume(volumeID)
	if err != nil {
		return err
	}
	opDir := filepath.Join(root, ".trash", "remote-"+operationID)
	manifest, err := r.readDeleteManifest(opDir, operationID)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if manifest.RestoreRequested {
		return errors.New("request audit delete operation is already marked for restore")
	}
	if !manifest.PurgeRequested {
		manifest.PurgeRequested = true
		if err := writeAtomicJSON(filepath.Join(opDir, "manifest.json"), manifest, syncDirectory); err != nil {
			return err
		}
	}
	if err := os.RemoveAll(opDir); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(opDir))
}

func receiverVolumeIDs(ids []string) []string {
	if len(ids) == 0 {
		return []string{"default"}
	}
	seen := make(map[string]struct{}, len(ids))
	volumes := make([]string, 0, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			id = "default"
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		volumes = append(volumes, id)
	}
	sort.Strings(volumes)
	return volumes
}

func (r *AuditReceiver) readDeleteManifest(opDir, operationID string) (receiverDeleteManifest, error) {
	info, err := os.Lstat(opDir)
	if err != nil {
		return receiverDeleteManifest{}, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return receiverDeleteManifest{}, ErrUnsafeFilePath
	}
	body, err := os.ReadFile(filepath.Join(opDir, "manifest.json"))
	if err != nil {
		return receiverDeleteManifest{}, err
	}
	var manifest receiverDeleteManifest
	if err := json.Unmarshal(body, &manifest); err != nil || manifest.OperationID != operationID || len(manifest.Files) > 5000 {
		return receiverDeleteManifest{}, ErrUnsafeFilePath
	}
	return manifest, nil
}

func (r *AuditReceiver) Recover(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	result := r.RecoverDeleteOperations(ctx)
	if len(r.finalizers) == 0 {
		return result
	}
	for volumeID, finalizer := range r.finalizers {
		if finalizer == nil {
			continue
		}
		root := r.volumeRoots[volumeID]
		recovery := NewRecovery(RecoveryOptions{RootDir: root, StaleOpenAfter: time.Minute})
		paths, err := recovery.Scan(ctx)
		if err != nil {
			result = errors.Join(result, err)
			continue
		}
		for _, path := range paths {
			if err := ctx.Err(); err != nil {
				return errors.Join(result, err)
			}
			result = errors.Join(result, finalizer.Process(ctx, path, filepath.Ext(path) == ".open"))
		}
	}
	return result
}

func (r *AuditReceiver) RecoverDeleteOperations(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	r.deleteMu.Lock()
	defer r.deleteMu.Unlock()
	var result error
	for _, volumeID := range sortedReceiverVolumeIDs(r.volumeRoots) {
		if err := ctx.Err(); err != nil {
			return errors.Join(result, err)
		}
		root, err := r.rootForVolume(volumeID)
		if err != nil {
			result = errors.Join(result, err)
			continue
		}
		trashRoot := filepath.Join(root, ".trash")
		info, err := os.Lstat(trashRoot)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			result = errors.Join(result, err)
			continue
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			result = errors.Join(result, ErrUnsafeFilePath)
			continue
		}
		entries, err := os.ReadDir(trashRoot)
		if err != nil {
			result = errors.Join(result, err)
			continue
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return errors.Join(result, err)
			}
			if !strings.HasPrefix(entry.Name(), "remote-") {
				continue
			}
			operationID := strings.TrimPrefix(entry.Name(), "remote-")
			if _, err := uuid.Parse(operationID); err != nil {
				continue
			}
			opDir := filepath.Join(trashRoot, entry.Name())
			manifest, err := r.readDeleteManifest(opDir, operationID)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				result = errors.Join(result, err)
				continue
			}
			switch {
			case manifest.RestoreRequested && manifest.PurgeRequested:
				result = errors.Join(result, fmt.Errorf("request audit delete operation %s has conflicting recovery intents", operationID))
			case manifest.RestoreRequested:
				result = errors.Join(result, r.restoreDeleteOperation(volumeID, operationID))
			case manifest.PurgeRequested:
				result = errors.Join(result, r.purgeDeleteOperation(volumeID, operationID))
			}
		}
	}
	return result
}

func sortedReceiverVolumeIDs(volumes map[string]string) []string {
	ids := make([]string, 0, len(volumes))
	for id := range volumes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

var _ hash.Hash
