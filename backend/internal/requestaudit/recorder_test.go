package requestaudit

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestRecorderTeeAndFinalizeCapturesLifecycle(t *testing.T) {
	fake := &recordingSpool{}
	recorder, err := newRecorder(RecorderOptions{
		RequestID:      "request-1",
		MaxRecordBytes: 1024,
		Spool:          fake,
	})
	require.NoError(t, err)

	body := recorder.WrapRequestBody(io.NopCloser(strings.NewReader(`{"model":"gpt-4o"}`)))
	got, err := io.ReadAll(body)
	require.NoError(t, err)
	require.NoError(t, body.Close())
	require.Equal(t, `{"model":"gpt-4o"}`, string(got))
	require.NoError(t, recorder.AppendResponseChunk([]byte(`{"id":"resp-1"}`)))
	require.NoError(t, recorder.Finalize(RuntimeV2{Complete: true, CompletionReason: "success", StatusCode: 200}))
	require.NoError(t, recorder.Finalize(RuntimeV2{Complete: true, CompletionReason: "duplicate"}))

	require.Equal(t, 1, fake.commitCalls)
	require.Equal(t, 0, fake.discardCalls)
	require.Equal(t, []spoolFrameType{spoolFrameMetadata, spoolFrameRawRequest, spoolFrameResponseChunk, spoolFrameCompletion}, fake.types())
}

func TestRecorderFinalizeNotifiesCommitCallback(t *testing.T) {
	fake := &recordingSpool{}
	var committedPath string
	recorder, err := newRecorder(RecorderOptions{
		RequestID: "request-commit-callback",
		Spool:     fake,
		OnCommit: func(path string) bool {
			committedPath = path
			return true
		},
	})
	require.NoError(t, err)

	require.NoError(t, recorder.Finalize(RuntimeV2{Complete: true, StatusCode: 200}))

	require.Equal(t, "ready", committedPath)
}

func TestNewRecorderClosesSpoolWhenInitialMetadataDiscardFails(t *testing.T) {
	appendErr := errors.New("metadata append unavailable")
	discardErr := errors.New("discard unavailable")
	closeErr := errors.New("close unavailable")
	fake := &recordingSpool{
		appendErr:   appendErr,
		discardErrs: []error{discardErr},
		closeErr:    closeErr,
	}

	recorder, err := newRecorder(RecorderOptions{RequestID: "initial-metadata-cleanup", Spool: fake})

	require.Nil(t, recorder)
	require.ErrorIs(t, err, appendErr)
	require.ErrorIs(t, err, discardErr)
	require.ErrorIs(t, err, closeErr)
	require.Equal(t, 1, fake.discardCalls)
	require.Equal(t, 1, fake.closeCalls)
}

func TestNewRecorderDoesNotCloseSpoolAfterSuccessfulInitialMetadataDiscard(t *testing.T) {
	appendErr := errors.New("metadata append unavailable")
	fake := &recordingSpool{appendErr: appendErr}

	recorder, err := newRecorder(RecorderOptions{RequestID: "initial-metadata-discarded", Spool: fake})

	require.Nil(t, recorder)
	require.ErrorIs(t, err, appendErr)
	require.Equal(t, 1, fake.discardCalls)
	require.Zero(t, fake.closeCalls)
}

func TestRecorderDiscardIsIdempotentAndDoesNotCommit(t *testing.T) {
	fake := &recordingSpool{}
	recorder, err := newRecorder(RecorderOptions{RequestID: "request-2", Spool: fake})
	require.NoError(t, err)
	require.NoError(t, recorder.Discard())
	require.NoError(t, recorder.Discard())
	require.Equal(t, 0, fake.commitCalls)
	require.Equal(t, 1, fake.discardCalls)
}

func TestRecorderDiscardRetriesAfterFailureAndSuppressesCapture(t *testing.T) {
	discardErr := errors.New("discard unavailable")
	fake := &recordingSpool{discardErrs: []error{discardErr, nil}}
	recorder, err := newRecorder(RecorderOptions{RequestID: "request-discard-retry", Spool: fake})
	require.NoError(t, err)
	framesBeforeDiscard := len(fake.types())

	err = recorder.Discard()

	require.ErrorIs(t, err, discardErr)
	require.False(t, recorder.discarded)
	require.False(t, recorder.finalized)
	require.NoError(t, recorder.AppendResponseChunk([]byte("must-not-be-recorded")))
	require.Len(t, fake.types(), framesBeforeDiscard)
	require.NoError(t, recorder.Discard())
	require.True(t, recorder.discarded)
	require.True(t, recorder.finalized)
	require.Equal(t, 2, fake.discardCalls)
}

func TestRecorderDiscardRetrySuppressesMetadataUpdates(t *testing.T) {
	tests := []struct {
		name   string
		update func(*Recorder) error
	}{
		{
			name:   "identity",
			update: func(recorder *Recorder) error { return recorder.SetIdentity(IdentityV2{UserID: 42}) },
		},
		{
			name: "route",
			update: func(recorder *Recorder) error {
				return recorder.SetRouteMetadata(RouteV2{RequestedModel: "discarded-route"})
			},
		},
		{
			name:   "session",
			update: func(recorder *Recorder) error { return recorder.SetSessionID("discarded-session") },
		},
		{
			name: "metadata",
			update: func(recorder *Recorder) error {
				return recorder.SetMetadata(
					MetadataV2{RequestID: "discarded-metadata"},
					IdentityV2{UserID: 42},
					RouteV2{RequestedModel: "discarded-model"},
				)
			},
		},
		{
			name:   "upstream model",
			update: func(recorder *Recorder) error { return recorder.SetUpstreamModel("discarded-upstream") },
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			discardErr := errors.New("discard unavailable")
			fake := &recordingSpool{discardErrs: []error{discardErr, nil}}
			recorder, err := newRecorder(RecorderOptions{RequestID: "metadata-discard-retry", Spool: fake})
			require.NoError(t, err)
			beforeSnapshot := recorder.MetadataSnapshot()
			require.ErrorIs(t, recorder.Discard(), discardErr)
			framesBeforeUpdate := len(fake.types())

			require.NoError(t, test.update(recorder))

			require.Len(t, fake.types(), framesBeforeUpdate)
			require.Equal(t, beforeSnapshot, recorder.MetadataSnapshot())
		})
	}
}

func TestRecorderFilteredFinalizeRetriesDiscardFailure(t *testing.T) {
	discardErr := errors.New("discard unavailable")
	store := NewSnapshotStore(true)
	snapshot, err := store.Publish(RuntimeConfig{CaptureEnabled: true, ExcludedUserIDs: []int64{42}})
	require.NoError(t, err)
	fake := &recordingSpool{discardErrs: []error{discardErr, nil}}
	recorder, err := newRecorder(RecorderOptions{RequestID: "filtered-discard-retry", Snapshot: snapshot, Spool: fake})
	require.NoError(t, err)
	require.NoError(t, recorder.SetIdentity(IdentityV2{UserID: 42}))

	err = recorder.Finalize(RuntimeV2{Complete: true})

	require.ErrorIs(t, err, discardErr)
	require.False(t, recorder.discarded)
	require.False(t, recorder.finalized)
	require.NoError(t, recorder.Finalize(RuntimeV2{Complete: true}))
	require.True(t, recorder.discarded)
	require.True(t, recorder.finalized)
	require.Equal(t, 2, fake.discardCalls)
}

func TestRecorderFilteredFinalizeRetriesDiscardMarkerRemoval(t *testing.T) {
	markerDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(markerDir, "still-present"), []byte("marker"), 0o600))
	store := NewSnapshotStore(true)
	snapshot, err := store.Publish(RuntimeConfig{CaptureEnabled: true, ExcludedUserIDs: []int64{42}})
	require.NoError(t, err)
	fake := &recordingSpool{discardPath: markerDir}
	recorder, err := newRecorder(RecorderOptions{RequestID: "filtered-marker-remove-retry", Snapshot: snapshot, Spool: fake})
	require.NoError(t, err)
	require.NoError(t, recorder.SetIdentity(IdentityV2{UserID: 42}))

	err = recorder.Finalize(RuntimeV2{Complete: true})

	require.Error(t, err)
	require.False(t, recorder.discarded)
	require.False(t, recorder.finalized)
	require.NoError(t, os.Remove(filepath.Join(markerDir, "still-present")))
	require.NoError(t, recorder.Finalize(RuntimeV2{Complete: true}))
	require.True(t, recorder.discarded)
	require.True(t, recorder.finalized)
	require.Equal(t, 2, fake.discardCalls)
}

func TestRecorderTruncatesCapturedFramesButKeepsCompletion(t *testing.T) {
	fake := &recordingSpool{}
	truncations := 0
	recorder, err := newRecorder(RecorderOptions{
		RequestID:      "request-3",
		MaxRecordBytes: 4,
		Spool:          fake,
		OnTruncated:    func() { truncations++ },
	})
	require.NoError(t, err)
	require.NoError(t, recorder.AppendResponseChunk([]byte("123456")))
	require.NoError(t, recorder.AppendResponseChunk([]byte("more")))
	require.NoError(t, recorder.Finalize(RuntimeV2{Complete: true, CompletionReason: "success"}))
	require.True(t, recorder.Truncated())
	require.Equal(t, 1, truncations)
	require.Equal(t, []byte("1234"), fake.payloadFor(spoolFrameResponseChunk))
	require.NotNil(t, fake.payloadFor(spoolFrameCompletion))
}

func TestRecorderWriteFailureAfterUpstreamIsIncompleteOnly(t *testing.T) {
	fake := &recordingSpool{}
	recorder, err := newRecorder(RecorderOptions{RequestID: "request-4", Spool: fake})
	require.NoError(t, err)
	recorder.MarkUpstreamStarted()
	fake.appendErr = errors.New("disk full")
	require.Error(t, recorder.AppendResponseChunk([]byte("response")))
	require.True(t, recorder.HasWriteError())
	// Finalize still attempts the durable transition but does not rewrite a response.
	require.Error(t, recorder.Finalize(RuntimeV2{Complete: false, CompletionReason: "incomplete"}))
	require.Equal(t, 1, fake.commitCalls)
}

func TestRecorderFailClosedCheckpointFailureRejectsBeforeUpstream(t *testing.T) {
	checkpointErr := errors.New("sync unavailable")
	fake := &recordingSpool{checkpointErr: checkpointErr}
	recorder, err := newRecorder(RecorderOptions{
		RequestID:   "request-fail-closed",
		FailureMode: FailureModeFailClosed,
		Spool:       fake,
	})
	require.NoError(t, err)

	err = recorder.PrepareUpstreamDispatch()

	require.ErrorIs(t, err, ErrAuditUnavailable)
	require.ErrorIs(t, recorder.WriteError(), checkpointErr)
	require.False(t, recorder.UpstreamStarted())
	require.True(t, recorder.RejectedBeforeUpstream())
	require.Equal(t, 1, fake.checkpointCalls)
}

func TestRecorderFailOpenDoesNotCheckpointBeforeUpstream(t *testing.T) {
	fake := &recordingSpool{checkpointErr: errors.New("must not be called")}
	recorder, err := newRecorder(RecorderOptions{
		RequestID:   "request-fail-open",
		FailureMode: FailureModeFailOpen,
		Spool:       fake,
	})
	require.NoError(t, err)

	require.NoError(t, recorder.PrepareUpstreamDispatch())
	require.True(t, recorder.UpstreamStarted())
	require.Zero(t, fake.checkpointCalls)
}

func TestRecorderFailClosedSkipsCheckpointForExcludedUser(t *testing.T) {
	store := NewSnapshotStore(true)
	snapshot, err := store.Publish(RuntimeConfig{CaptureEnabled: true, ExcludedUserIDs: []int64{42}})
	require.NoError(t, err)
	fake := &recordingSpool{checkpointErr: errors.New("must not be called")}
	recorder, err := newRecorder(RecorderOptions{
		RequestID: "excluded-user", FailureMode: FailureModeFailClosed, Snapshot: snapshot, Spool: fake,
	})
	require.NoError(t, err)
	require.NoError(t, recorder.SetIdentity(IdentityV2{UserID: 42}))

	require.NoError(t, recorder.PrepareUpstreamDispatch())
	require.True(t, recorder.UpstreamStarted())
	require.Zero(t, fake.checkpointCalls)
}

func TestRecorderFailClosedSkipsCheckpointForModelsOutsideAllowlist(t *testing.T) {
	store := NewSnapshotStore(true)
	snapshot, err := store.Publish(RuntimeConfig{CaptureEnabled: true, ModelAllowlist: []string{"gpt-allowed"}})
	require.NoError(t, err)
	fake := &recordingSpool{checkpointErr: errors.New("must not be called")}
	recorder, err := newRecorder(RecorderOptions{
		RequestID: "model-not-allowed", FailureMode: FailureModeFailClosed, Snapshot: snapshot, Spool: fake,
	})
	require.NoError(t, err)
	require.NoError(t, recorder.SetRouteMetadata(RouteV2{RequestedModel: "gpt-other"}))
	require.NoError(t, recorder.SetUpstreamModel("gpt-upstream-other"))

	require.NoError(t, recorder.PrepareUpstreamDispatch())
	require.True(t, recorder.UpstreamStarted())
	require.Zero(t, fake.checkpointCalls)
}

func TestRecorderFailClosedCheckpointsWhenUpstreamModelMatchesAllowlist(t *testing.T) {
	store := NewSnapshotStore(true)
	snapshot, err := store.Publish(RuntimeConfig{CaptureEnabled: true, ModelAllowlist: []string{"gpt-allowed"}})
	require.NoError(t, err)
	fake := &recordingSpool{}
	recorder, err := newRecorder(RecorderOptions{
		RequestID: "upstream-model-allowed", FailureMode: FailureModeFailClosed, Snapshot: snapshot, Spool: fake,
	})
	require.NoError(t, err)
	require.NoError(t, recorder.SetRouteMetadata(RouteV2{RequestedModel: "public-alias"}))
	require.NoError(t, recorder.SetUpstreamModel("gpt-allowed"))

	require.NoError(t, recorder.PrepareUpstreamDispatch())
	require.Equal(t, 1, fake.checkpointCalls)
}

func TestRecorderWrapsResponseWriterInterfaces(t *testing.T) {
	gin.SetMode(gin.TestMode)
	context, _ := gin.CreateTestContext(httptest.NewRecorder())
	base := context.Writer
	recorder, err := newRecorder(RecorderOptions{RequestID: "request-5", Spool: &recordingSpool{}})
	require.NoError(t, err)
	writer := recorder.WrapResponseWriter(base)
	require.Implements(t, (*http.Hijacker)(nil), writer)
	require.Implements(t, (*http.Flusher)(nil), writer)
	require.Implements(t, (*http.CloseNotifier)(nil), writer)
	require.NotNil(t, writer.(interface{ Unwrap() http.ResponseWriter }).Unwrap())
	_, err = writer.WriteString("ok")
	require.NoError(t, err)
}

type recordingSpool struct {
	mu              sync.Mutex
	frames          []spoolFrame
	appendErr       error
	commitCalls     int
	discardCalls    int
	checkpointCalls int
	checkpointErr   error
	discardErrs     []error
	discardPath     string
	closeCalls      int
	closeErr        error
}

func (s *recordingSpool) Append(frameType spoolFrameType, payload []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.appendErr != nil {
		return s.appendErr
	}
	s.frames = append(s.frames, spoolFrame{Type: frameType, Payload: append([]byte(nil), payload...)})
	return nil
}

func (s *recordingSpool) Commit() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.commitCalls++
	if s.appendErr != nil {
		return "", s.appendErr
	}
	return "ready", nil
}

func (s *recordingSpool) Checkpoint() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checkpointCalls++
	return s.checkpointErr
}

func (s *recordingSpool) Discard() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	call := s.discardCalls
	s.discardCalls++
	if call < len(s.discardErrs) && s.discardErrs[call] != nil {
		return "", s.discardErrs[call]
	}
	return s.discardPath, nil
}

func (s *recordingSpool) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeCalls++
	return s.closeErr
}

func (s *recordingSpool) types() []spoolFrameType {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]spoolFrameType, 0, len(s.frames))
	for _, frame := range s.frames {
		result = append(result, frame.Type)
	}
	return result
}

func (s *recordingSpool) payloadFor(frameType spoolFrameType) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, frame := range s.frames {
		if frame.Type == frameType {
			return append([]byte(nil), frame.Payload...)
		}
	}
	return nil
}
