package requestaudit

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

type FailureMode string

const (
	FailureModeFailOpen   FailureMode = "fail_open"
	FailureModeFailClosed FailureMode = "fail_closed"
)

var (
	errRecorderFinalized = errors.New("request audit recorder is finalized")
	errRecorderDiscarded = errors.New("request audit recorder is discarded")
	ErrAuditUnavailable  = errors.New("request audit unavailable")
)

type recorderSpool interface {
	Append(spoolFrameType, []byte) error
	Checkpoint() error
	Commit() (string, error)
	Discard() (string, error)
	Close() error
}

type RecorderOptions struct {
	RootDir        string
	RequestID      string
	MaxRecordBytes int64
	Metadata       MetadataV2
	Spool          recorderSpool
	Snapshot       *Snapshot
	FailureMode    FailureMode
	OnCommit       func(string) bool
	OnTruncated    func()
}

type Recorder struct {
	mu sync.Mutex

	spool                  recorderSpool
	maxRecordBytes         int64
	capturedBytes          int64
	truncated              bool
	writeErr               error
	streamWritePrepared    bool
	upstreamStarted        bool
	finalized              bool
	discarded              bool
	discardPending         bool
	removeDiscardMarker    bool
	discardBaseErr         error
	finalizeErr            error
	metadata               spoolMetadataRecord
	allowedModel           bool
	upstreamAttempt        int
	streamEndAttempt       int
	streamEndReason        StreamEndReason
	captureSuppressed      bool
	failureMode            FailureMode
	rejectedBeforeUpstream bool
	onCommit               func(string) bool
	onTruncated            func()
}

func NewRecorder(options RecorderOptions) (*Recorder, error) {
	if options.RequestID == "" {
		options.RequestID = options.Metadata.RequestID
	}
	if options.RequestID == "" {
		return nil, errors.New("request audit request ID is required")
	}
	if options.MaxRecordBytes <= 0 {
		options.MaxRecordBytes = 64 << 20
	}
	if options.FailureMode == "" {
		options.FailureMode = FailureModeFailOpen
	}
	if options.Metadata.RequestID == "" {
		options.Metadata.RequestID = options.RequestID
	}
	if options.Metadata.CreatedAt.IsZero() {
		options.Metadata.CreatedAt = time.Now().UTC()
	}
	if options.Spool == nil {
		if options.RootDir == "" {
			return nil, errors.New("request audit spool root directory is required")
		}
		spool, err := newSpoolWriter(options.RootDir, options.RequestID)
		if err != nil {
			return nil, err
		}
		options.Spool = spool
	}
	policy := capturePolicyFromSnapshot(options.Snapshot)
	recorder := &Recorder{
		spool:          options.Spool,
		maxRecordBytes: options.MaxRecordBytes,
		metadata:       spoolMetadataRecord{MetadataV2: options.Metadata, CapturePolicy: policy},
		allowedModel:   policy == nil || len(policy.ModelAllowlist) == 0,
		failureMode:    options.FailureMode,
		onCommit:       options.OnCommit,
		onTruncated:    options.OnTruncated,
	}
	if err := recorder.appendMetadata(recorder.metadata); err != nil {
		_, discardErr := recorder.spool.Discard()
		if discardErr != nil {
			discardErr = errors.Join(discardErr, recorder.spool.Close())
		}
		return nil, errors.Join(err, discardErr)
	}
	return recorder, nil
}

func newRecorder(options RecorderOptions) (*Recorder, error) { return NewRecorder(options) }

func (r *Recorder) WrapRequestBody(body io.ReadCloser) io.ReadCloser {
	if r == nil || body == nil {
		return body
	}
	return &requestBodyTee{ReadCloser: body, recorder: r}
}

func (r *Recorder) WrapResponseWriter(writer gin.ResponseWriter) gin.ResponseWriter {
	if r == nil || writer == nil {
		return writer
	}
	return &responseCaptureWriter{ResponseWriter: writer, recorder: r}
}

func (r *Recorder) AppendResponseChunk(payload []byte) error {
	return r.appendCaptured(spoolFrameResponseChunk, payload)
}

func (r *Recorder) MarkUpstreamStarted() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.upstreamStarted = true
	r.mu.Unlock()
}

// PrepareStreamingWrite makes the current audit state durable before a
// downstream keepalive is emitted. It intentionally does not authorize the
// later upstream dispatch, which must checkpoint again after attempt metadata
// has been appended.
func (r *Recorder) PrepareStreamingWrite() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.streamWritePrepared {
		return nil
	}
	if r.failureMode != FailureModeFailClosed || r.captureBypassedLocked() {
		r.streamWritePrepared = true
		return nil
	}
	if err := r.checkpointBeforeUpstreamLocked(); err != nil {
		return err
	}
	r.streamWritePrepared = true
	return nil
}

// PrepareUpstreamDispatch enforces fail-closed durability exactly once, before
// the first external dispatch. Later recorder failures cannot interrupt an
// upstream response that has already started.
func (r *Recorder) PrepareUpstreamDispatch() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.upstreamStarted {
		return nil
	}
	if r.failureMode != FailureModeFailClosed {
		r.upstreamStarted = true
		return nil
	}
	if r.captureBypassedLocked() {
		r.upstreamStarted = true
		return nil
	}
	if err := r.checkpointBeforeUpstreamLocked(); err != nil {
		return err
	}
	r.upstreamStarted = true
	return nil
}

func (r *Recorder) captureBypassedLocked() bool {
	policy := r.metadata.CapturePolicy
	modelObserved := strings.TrimSpace(r.metadata.Route.RequestedModel) != "" || strings.TrimSpace(r.metadata.Route.UpstreamModel) != ""
	return r.captureSuppressed || (policy != nil && len(policy.ModelAllowlist) > 0 && modelObserved && !r.allowedModel)
}

func (r *Recorder) checkpointBeforeUpstreamLocked() error {
	if r.finalized || r.discarded || r.writeErr != nil {
		r.rejectedBeforeUpstream = true
		return errors.Join(ErrAuditUnavailable, r.writeErr)
	}
	if err := r.spool.Checkpoint(); err != nil {
		r.writeErr = errors.Join(r.writeErr, err)
		r.rejectedBeforeUpstream = true
		return errors.Join(ErrAuditUnavailable, err)
	}
	return nil
}

func (r *Recorder) RejectedBeforeUpstream() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rejectedBeforeUpstream
}

func (r *Recorder) nextUpstreamAttempt() int {
	if r == nil {
		return 1
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.upstreamAttempt++
	return r.upstreamAttempt
}

func (r *Recorder) UpstreamStarted() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.upstreamStarted
}

func (r *Recorder) HasWriteError() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.writeErr != nil
}

func (r *Recorder) WriteError() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.writeErr
}

func (r *Recorder) Truncated() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.truncated
}

// MetadataSnapshot returns the latest metadata that will be used by the
// finalizer. It is a copy so callers cannot mutate recorder state.
func (r *Recorder) MetadataSnapshot() GatewayMetadata {
	if r == nil {
		return GatewayMetadata{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return GatewayMetadata{
		Metadata: r.metadata.MetadataV2,
		Identity: r.metadata.Identity,
		Route:    r.metadata.Route,
	}
}

// SetMetadata publishes a complete metadata snapshot. Subsequent metadata
// frames intentionally supersede earlier ones, which keeps frame writes
// append-only while allowing handlers to enrich identity and route fields
// after authentication and request parsing.
func (r *Recorder) SetMetadata(metadata MetadataV2, identity IdentityV2, route RouteV2) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if metadata.RequestID == "" {
		metadata.RequestID = r.metadata.RequestID
	}
	if metadata.CreatedAt.IsZero() {
		metadata.CreatedAt = r.metadata.CreatedAt
	}
	return r.appendMetadataLocked(spoolMetadataRecord{
		MetadataV2:    metadata,
		Identity:      identity,
		Route:         route,
		CapturePolicy: r.metadata.CapturePolicy,
	})
}

// SetRouteMetadata updates only route fields while retaining identity and
// request metadata already captured for the request.
func (r *Recorder) SetRouteMetadata(route RouteV2) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	metadata := r.metadata
	if route.UpstreamModel == "" {
		route.UpstreamModel = metadata.Route.UpstreamModel
	}
	metadata.Route = route
	return r.appendMetadataLocked(metadata)
}

func (r *Recorder) SetUpstreamModel(model string) error {
	if r == nil || strings.TrimSpace(model) == "" {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	metadata := r.metadata
	metadata.Route.UpstreamModel = strings.TrimSpace(model)
	return r.appendMetadataLocked(metadata)
}

// SetIdentity updates only authenticated identity fields.
func (r *Recorder) SetIdentity(identity IdentityV2) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	metadata := r.metadata
	metadata.Identity = identity
	return r.appendMetadataLocked(metadata)
}

// SetSessionID updates the metadata session identifier without exposing the
// session value through any request header or other durable frame.
func (r *Recorder) SetSessionID(sessionID string) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	metadata := r.metadata
	metadata.SessionID = sessionID
	return r.appendMetadataLocked(metadata)
}

// SetUsage appends the latest usage snapshot. A later usage frame supersedes
// earlier ones during finalization, matching the asynchronous billing hooks.
func (r *Recorder) SetUsage(usage UsageV2) error {
	if r == nil {
		return nil
	}
	payload, err := json.Marshal(usage)
	if err != nil {
		return err
	}
	return r.appendControl(spoolFrameUsage, payload)
}

// SetAccount records an account-selection marker for compatibility with
// handlers that only know the selected account at the routing boundary. The
// richer upstream attempt API can append additional fields later.
func (r *Recorder) SetAccount(accountID int64) error {
	if r == nil || accountID <= 0 {
		return nil
	}
	payload, err := json.Marshal(UpstreamAttemptV2{Attempt: 1, AccountID: accountID})
	if err != nil {
		return err
	}
	return r.appendControl(spoolFrameUpstreamAttemptStart, payload)
}

func (r *Recorder) appendMetadata(metadata spoolMetadataRecord) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.appendMetadataLocked(metadata)
}

func (r *Recorder) appendMetadataLocked(metadata spoolMetadataRecord) error {
	if r.captureSuppressed {
		return nil
	}
	payload, err := json.Marshal(metadata)
	if err != nil {
		return err
	}
	if err := r.appendLocked(spoolFrameMetadata, payload, false); err != nil {
		return err
	}
	r.metadata = metadata
	if metadata.CapturePolicy != nil && metadata.CapturePolicy.excludesUser(metadata.Identity.UserID) {
		r.captureSuppressed = true
	}
	if metadata.CapturePolicy == nil || metadata.CapturePolicy.allowsModel(metadata.Route.RequestedModel, metadata.Route.UpstreamModel) {
		r.allowedModel = true
	}
	return nil
}

func (r *Recorder) Finalize(runtime RuntimeV2) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finalized {
		return r.finalizeErr
	}
	if r.discarded {
		return errRecorderDiscarded
	}
	if r.discardPending {
		return r.retryDiscardLocked()
	}
	if r.rejectedBeforeUpstream {
		return r.discardAndRemoveLocked(errors.Join(ErrAuditUnavailable, r.writeErr))
	}
	if r.metadata.CapturePolicy != nil && (r.metadata.CapturePolicy.excludesUser(r.metadata.Identity.UserID) || !r.allowedModel) {
		return r.discardAndRemoveLocked(nil)
	}
	applyStreamEndReason(&runtime, r.streamEndReason)
	payload, err := json.Marshal(runtime)
	if err != nil {
		r.finalizeErr = err
		r.finalized = true
		return err
	}
	if appendErr := r.appendLocked(spoolFrameCompletion, payload, false); appendErr != nil && r.writeErr == nil {
		r.writeErr = appendErr
	}
	readyPath, commitErr := r.spool.Commit()
	if commitErr != nil {
		r.writeErr = errors.Join(r.writeErr, commitErr)
	} else if readyPath != "" && r.onCommit != nil {
		r.onCommit(readyPath)
	}
	r.finalizeErr = r.writeErr
	r.finalized = true
	return r.finalizeErr
}

func (r *Recorder) discardAndRemoveLocked(baseErr error) error {
	r.beginDiscardLocked(baseErr, true)
	return r.retryDiscardLocked()
}

func (r *Recorder) beginDiscardLocked(baseErr error, removeMarker bool) {
	if !r.discardPending {
		r.discardPending = true
		r.discardBaseErr = baseErr
	}
	if removeMarker {
		r.removeDiscardMarker = true
	}
	r.captureSuppressed = true
}

func (r *Recorder) retryDiscardLocked() error {
	discardPath, discardErr := r.spool.Discard()
	if discardErr == nil && r.removeDiscardMarker && discardPath != "" {
		if removeErr := os.Remove(discardPath); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			discardErr = removeErr
		}
	}
	r.finalizeErr = errors.Join(r.discardBaseErr, discardErr)
	if discardErr != nil {
		return r.finalizeErr
	}
	r.discardPending = false
	r.discarded = true
	r.finalized = true
	return r.finalizeErr
}

func (r *Recorder) Discard() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.discarded {
		return nil
	}
	if r.finalized {
		return r.finalizeErr
	}
	r.beginDiscardLocked(nil, false)
	return r.retryDiscardLocked()
}

func (r *Recorder) appendCaptured(frameType spoolFrameType, payload []byte) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finalized {
		return errRecorderFinalized
	}
	if r.discarded {
		return errRecorderDiscarded
	}
	if r.captureSuppressed {
		return nil
	}
	return r.appendLocked(frameType, payload, true)
}

func (r *Recorder) appendControl(frameType spoolFrameType, payload []byte) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finalized {
		return errRecorderFinalized
	}
	if r.discarded {
		return errRecorderDiscarded
	}
	if r.captureSuppressed {
		return nil
	}
	return r.appendLocked(frameType, payload, false)
}

func (r *Recorder) CaptureUpstreamRequests() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return !r.captureSuppressed && r.metadata.CapturePolicy.capturesUpstreamRequests()
}

func (r *Recorder) appendLocked(frameType spoolFrameType, payload []byte, countLimit bool) error {
	if r.writeErr != nil && frameType != spoolFrameCompletion {
		return r.writeErr
	}
	if countLimit {
		remaining := r.maxRecordBytes - r.capturedBytes
		if remaining <= 0 {
			r.markTruncatedLocked()
			return nil
		}
		if int64(len(payload)) > remaining {
			payload = payload[:remaining]
			r.markTruncatedLocked()
		}
		r.capturedBytes += int64(len(payload))
	}
	if err := r.spool.Append(frameType, payload); err != nil {
		r.writeErr = errors.Join(r.writeErr, err)
		return err
	}
	return nil
}

func (r *Recorder) markTruncatedLocked() {
	if r.truncated {
		return
	}
	r.truncated = true
	if r.onTruncated != nil {
		r.onTruncated()
	}
}

type requestBodyTee struct {
	io.ReadCloser
	recorder *Recorder
}

func (r *requestBodyTee) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if n > 0 {
		_ = r.recorder.appendCaptured(spoolFrameRawRequest, p[:n])
	}
	return n, err
}

type responseCaptureWriter struct {
	gin.ResponseWriter
	recorder                 *Recorder
	auditUnavailableOnce     sync.Once
	auditUnavailableWriteErr error
}

func (w *responseCaptureWriter) Write(data []byte) (int, error) {
	if w.recorder.RejectedBeforeUpstream() {
		err := w.writeAuditUnavailable()
		return len(data), err
	}
	n, err := w.ResponseWriter.Write(data)
	if n > 0 {
		_ = w.recorder.AppendResponseChunk(data[:n])
	}
	return n, err
}

func (w *responseCaptureWriter) WriteString(data string) (int, error) {
	if w.recorder.RejectedBeforeUpstream() {
		err := w.writeAuditUnavailable()
		return len(data), err
	}
	n, err := w.ResponseWriter.WriteString(data)
	if n > 0 {
		_ = w.recorder.AppendResponseChunk([]byte(data[:n]))
	}
	return n, err
}

func (w *responseCaptureWriter) WriteHeader(code int) {
	if w.recorder.RejectedBeforeUpstream() {
		_ = w.writeAuditUnavailable()
		return
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *responseCaptureWriter) WriteHeaderNow() {
	if w.recorder.RejectedBeforeUpstream() {
		_ = w.writeAuditUnavailable()
		return
	}
	w.ResponseWriter.WriteHeaderNow()
}

func (w *responseCaptureWriter) Flush() {
	if w.recorder.RejectedBeforeUpstream() {
		_ = w.writeAuditUnavailable()
	}
	w.ResponseWriter.Flush()
}

func (w *responseCaptureWriter) writeAuditUnavailable() error {
	w.auditUnavailableOnce.Do(func() {
		header := w.ResponseWriter.Header()
		header.Del("Content-Length")
		header.Set("Content-Type", "application/json; charset=utf-8")
		w.ResponseWriter.WriteHeader(http.StatusServiceUnavailable)
		_, w.auditUnavailableWriteErr = w.ResponseWriter.Write([]byte(`{"error":"request audit unavailable"}`))
	})
	return w.auditUnavailableWriteErr
}

func (w *responseCaptureWriter) Hijack() (netConn net.Conn, buf *bufio.ReadWriter, err error) {
	return w.ResponseWriter.Hijack()
}

func (w *responseCaptureWriter) CloseNotify() <-chan bool { return w.ResponseWriter.CloseNotify() }

func (w *responseCaptureWriter) Pusher() http.Pusher { return w.ResponseWriter.Pusher() }

func (w *responseCaptureWriter) Unwrap() http.ResponseWriter {
	if unwrapper, ok := w.ResponseWriter.(interface{ Unwrap() http.ResponseWriter }); ok {
		return unwrapper.Unwrap()
	}
	return w.ResponseWriter
}

type requestAuditContextKey struct{}

func withRecorder(ctx context.Context, recorder *Recorder) context.Context {
	return context.WithValue(ctx, requestAuditContextKey{}, recorder)
}

func FromRequestContext(ctx context.Context) *Recorder {
	if ctx == nil {
		return nil
	}
	recorder, _ := ctx.Value(requestAuditContextKey{}).(*Recorder)
	return recorder
}
