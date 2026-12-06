package requestaudit

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	auditReceiverPrefix = "/internal/request-audit"
	maxReceiverJSONBody = 1 << 20
	maxReceiverSessions = 4096
)

type remoteSpool struct {
	mu        sync.Mutex
	ctx       context.Context
	baseURL   string
	token     string
	session   string
	client    *http.Client
	nextSeq   uint64
	closed    bool
	committed bool
	readyPath string
	writeErr  error
}

func newRemoteSpool(ctx context.Context, endpoint, token, requestID string, client *http.Client) (*remoteSpool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	baseURL, err := normalizeAuditReceiverURL(endpoint)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("request audit receiver token is required")
	}
	if strings.TrimSpace(requestID) == "" {
		return nil, errors.New("request audit request ID is required")
	}
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	clientCopy := *client
	clientCopy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	spool := &remoteSpool{
		ctx: ctx, baseURL: baseURL, token: token, session: uuid.NewString(), client: &clientCopy, nextSeq: 1,
	}
	body, _ := json.Marshal(struct {
		SessionID string `json:"session_id"`
		RequestID string `json:"request_id"`
	}{SessionID: spool.session, RequestID: requestID})
	if err := spool.doJSON(http.MethodPost, "/spools", body, nil); err != nil {
		return nil, fmt.Errorf("create remote audit spool: %w", err)
	}
	return spool, nil
}

func normalizeAuditReceiverURL(endpoint string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(endpoint))
	if err != nil || parsed == nil || parsed.Host == "" || (parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", errors.New("request audit receiver URL is invalid")
	}
	// Configuration may use either the receiver service origin or the full
	// internal receiver path. The client appends the fixed path below, so strip
	// that suffix before composing requests and avoid duplicating it.
	if strings.TrimRight(parsed.Path, "/") == auditReceiverPrefix {
		parsed.Path = ""
		parsed.RawPath = ""
	}
	return strings.TrimRight(parsed.String(), "/"), nil
}

func (s *remoteSpool) Append(frameType spoolFrameType, payload []byte) error {
	if s == nil {
		return errors.New("remote request audit spool is nil")
	}
	if int64(len(payload)) > maxSpoolFrameSize {
		return fmt.Errorf("%w: %d exceeds %d bytes", errSpoolFrameTooLarge, len(payload), maxSpoolFrameSize)
	}
	if !validSpoolFrameType(frameType) {
		return fmt.Errorf("invalid request audit frame type %d", frameType)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.writeErr != nil {
		return s.writeErr
	}
	if s.closed || s.committed {
		return errSpoolWriterClosed
	}
	header := encodeSpoolFrameHeader(frameType, int64(len(payload)))
	hasher := sha256.New()
	_, _ = hasher.Write(header[:])
	_, _ = hasher.Write(payload)
	digest := hex.EncodeToString(hasher.Sum(nil))
	sequence := s.nextSeq
	path := fmt.Sprintf("/spools/%s/frames/%d", s.session, sequence)
	requestURL := s.baseURL + auditReceiverPrefix + path
	request, err := http.NewRequestWithContext(s.ctx, http.MethodPost, requestURL, io.MultiReader(bytes.NewReader(header[:]), bytes.NewReader(payload)))
	if err != nil {
		return s.rememberError(err)
	}
	request.ContentLength = int64(len(header)) + int64(len(payload))
	request.Header.Set("Authorization", "Bearer "+s.token)
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("X-Request-Audit-Sequence", strconv.FormatUint(sequence, 10))
	request.Header.Set("X-Request-Audit-SHA256", digest)
	request.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(io.MultiReader(bytes.NewReader(header[:]), bytes.NewReader(payload))), nil
	}
	if err := s.do(request); err != nil {
		return s.rememberError(fmt.Errorf("append remote audit frame %d: %w", sequence, err))
	}
	s.nextSeq++
	return nil
}

func validSpoolFrameType(frameType spoolFrameType) bool {
	return frameType >= spoolFrameMetadata && frameType <= spoolFrameDiscard
}

func (s *remoteSpool) Checkpoint() error {
	if s == nil {
		return errors.New("remote request audit spool is nil")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.writeErr != nil {
		return s.writeErr
	}
	if s.closed || s.committed {
		return errSpoolWriterClosed
	}
	return s.doJSON(http.MethodPost, "/spools/"+s.session+"/checkpoint", []byte("{}"), nil)
}

func (s *remoteSpool) Commit() (string, error) {
	if s == nil {
		return "", errors.New("remote request audit spool is nil")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.writeErr != nil {
		return "", s.writeErr
	}
	if s.closed {
		return "", errSpoolWriterClosed
	}
	if s.committed {
		return s.readyPath, nil
	}
	var response struct {
		ReadyPath string `json:"ready_path"`
	}
	if err := s.doJSON(http.MethodPost, "/spools/"+s.session+"/commit", []byte("{}"), &response); err != nil {
		return "", s.rememberError(fmt.Errorf("commit remote audit spool: %w", err))
	}
	if strings.TrimSpace(response.ReadyPath) == "" {
		return "", s.rememberError(errors.New("receiver returned an empty ready path"))
	}
	s.readyPath = response.ReadyPath
	s.committed = true
	return s.readyPath, nil
}

func (s *remoteSpool) Discard() (string, error) {
	if s == nil {
		return "", nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.committed {
		return "", errSpoolWriterClosed
	}
	if s.closed {
		return "", nil
	}
	err := s.doJSON(http.MethodPost, "/spools/"+s.session+"/discard", []byte("{}"), nil)
	if err == nil {
		s.closed = true
	}
	return "", err
}

func (s *remoteSpool) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

func (s *remoteSpool) rememberError(err error) error {
	if s.writeErr == nil {
		s.writeErr = err
	}
	return s.writeErr
}

func (s *remoteSpool) doJSON(method, path string, body []byte, output any) error {
	request, err := http.NewRequestWithContext(s.ctx, method, s.baseURL+auditReceiverPrefix+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+s.token)
	if output == nil {
		return s.do(request)
	}
	response, err := s.client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		message, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		return fmt.Errorf("receiver returned HTTP %d: %s", response.StatusCode, strings.TrimSpace(string(message)))
	}
	decoder := json.NewDecoder(io.LimitReader(response.Body, maxReceiverJSONBody))
	if err := decoder.Decode(output); err != nil {
		return fmt.Errorf("decode request audit receiver response: %w", err)
	}
	return nil
}

func (s *remoteSpool) do(request *http.Request) error {
	const attempts = 3
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if err := request.Context().Err(); err != nil {
			return err
		}
		if attempt > 0 {
			timer := time.NewTimer(time.Duration(attempt) * 50 * time.Millisecond)
			select {
			case <-request.Context().Done():
				timer.Stop()
				return request.Context().Err()
			case <-timer.C:
			}
		}
		current := request
		if attempt > 0 && request.GetBody != nil {
			body, err := request.GetBody()
			if err != nil {
				return err
			}
			current = request.Clone(request.Context())
			current.Body = body
		}
		response, err := s.client.Do(current)
		if err != nil {
			lastErr = err
			continue
		}
		responseBody, readErr := io.ReadAll(io.LimitReader(response.Body, 4096))
		_ = response.Body.Close()
		if readErr != nil {
			lastErr = readErr
			continue
		}
		if response.StatusCode >= 200 && response.StatusCode < 300 {
			return nil
		}
		lastErr = fmt.Errorf("receiver returned HTTP %d: %s", response.StatusCode, strings.TrimSpace(string(responseBody)))
		if response.StatusCode < 500 && response.StatusCode != http.StatusTooManyRequests {
			return lastErr
		}
	}
	return lastErr
}

type RemoteAuditStorage struct {
	baseURL string
	token   string
	client  *http.Client
}

func NewRemoteAuditStorage(endpoint, token string, client *http.Client) (*RemoteAuditStorage, error) {
	baseURL, err := normalizeAuditReceiverURL(endpoint)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("request audit receiver token is required")
	}
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	copyClient := *client
	copyClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &RemoteAuditStorage{baseURL: baseURL, token: token, client: &copyClient}, nil
}

func (s *RemoteAuditStorage) OpenSpool(ctx context.Context, requestID string) (recorderSpool, error) {
	return newRemoteSpool(ctx, s.baseURL, s.token, requestID, s.client)
}

func (s *RemoteAuditStorage) ReadFile(ctx context.Context, volumeID, relativePath string) ([]byte, error) {
	if err := ValidateRelativeFilePath(relativePath); err != nil {
		return nil, err
	}
	query := url.Values{}
	query.Set("path", filepathToSlash(relativePath))
	if strings.TrimSpace(volumeID) != "" {
		query.Set("volume_id", strings.TrimSpace(volumeID))
	}
	requestURL := s.baseURL + auditReceiverPrefix + "/files?" + query.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL, nil)
	if err != nil {
		return nil, err
	}
	response, err := s.doAuthorized(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNotFound {
		return nil, os.ErrNotExist
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, remoteResponseError(response)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxSpoolFrameSize+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > maxSpoolFrameSize {
		return nil, errors.New("remote request audit file exceeds size limit")
	}
	return body, nil
}

func filepathToSlash(value string) string { return filepath.ToSlash(value) }

func (s *RemoteAuditStorage) StageDelete(ctx context.Context, operationID string, items []FileIndex) error {
	pathsByVolume := make(map[string][]string)
	for _, item := range items {
		if err := ValidateRelativeFilePath(item.FilePath); err != nil {
			return err
		}
		volumeID := strings.TrimSpace(item.StorageVolumeID)
		if volumeID == "" {
			volumeID = "default"
		}
		pathsByVolume[volumeID] = append(pathsByVolume[volumeID], filepathToSlash(item.FilePath))
	}
	volumeIDs := make([]string, 0, len(pathsByVolume))
	for volumeID := range pathsByVolume {
		volumeIDs = append(volumeIDs, volumeID)
	}
	sort.Strings(volumeIDs)
	for _, volumeID := range volumeIDs {
		if err := s.postJSON(ctx, "/files/delete/stage", map[string]any{"operation_id": operationID, "volume_id": volumeID, "paths": pathsByVolume[volumeID]}); err != nil {
			// The sender owns the durable delete journal and will persist a restore
			// intent before asking the receiver to roll back partial staging.
			return err
		}
	}
	return nil
}

func (s *RemoteAuditStorage) RestoreDelete(ctx context.Context, operationID string, volumeIDs ...string) error {
	return s.postJSON(ctx, "/files/delete/restore", map[string]any{"operation_id": operationID, "volume_ids": normalizeVolumeIDs(volumeIDs)})
}

func (s *RemoteAuditStorage) PurgeDelete(ctx context.Context, operationID string, volumeIDs ...string) error {
	return s.postJSON(ctx, "/files/delete/purge", map[string]any{"operation_id": operationID, "volume_ids": normalizeVolumeIDs(volumeIDs)})
}

func normalizeVolumeIDs(ids []string) []string {
	if len(ids) == 0 {
		return []string{"default"}
	}
	seen := make(map[string]struct{}, len(ids))
	result := make([]string, 0, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			id = "default"
		}
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		result = append(result, id)
	}
	sort.Strings(result)
	return result
}

func (s *RemoteAuditStorage) postJSON(ctx context.Context, path string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.baseURL+auditReceiverPrefix+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := s.doAuthorized(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return remoteResponseError(response)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	return nil
}

func (s *RemoteAuditStorage) doAuthorized(request *http.Request) (*http.Response, error) {
	request.Header.Set("Authorization", "Bearer "+s.token)
	return s.client.Do(request)
}

func remoteResponseError(response *http.Response) error {
	message, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
	return fmt.Errorf("request audit receiver returned HTTP %d: %s", response.StatusCode, strings.TrimSpace(string(message)))
}
