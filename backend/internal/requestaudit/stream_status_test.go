package requestaudit

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestClassifyStreamReadEndTreatsBareEOFAsCompleted(t *testing.T) {
	require.Equal(t, StreamEndReasonCompleted, classifyStreamReadEnd(context.Background(), io.EOF))
}

func TestStreamStatusSSEEOFRequiresProtocolTerminalEvent(t *testing.T) {
	tests := []struct {
		name           string
		body           string
		expectedReason StreamEndReason
		expectedDone   bool
	}{
		{
			name:           "empty stream EOF",
			expectedReason: StreamEndReasonClosedBeforeEOF,
		},
		{
			name:           "missing terminal event",
			body:           "data: {\"id\":\"chatcmpl_1\",\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n",
			expectedReason: StreamEndReasonClosedBeforeEOF,
		},
		{
			name:           "openai chat done",
			body:           "data: {\"id\":\"chatcmpl_1\",\"choices\":[{\"delta\":{\"content\":\"complete\"}}]}\n\ndata: [DONE]\n\n",
			expectedReason: StreamEndReasonCompleted,
			expectedDone:   true,
		},
		{
			name:           "responses completed",
			body:           "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n",
			expectedReason: StreamEndReasonCompleted,
			expectedDone:   true,
		},
		{
			name:           "anthropic message stop",
			body:           "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
			expectedReason: StreamEndReasonCompleted,
			expectedDone:   true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			spool := &recordingSpool{}
			recorder, err := newRecorder(RecorderOptions{RequestID: "stream-terminal-" + strings.ReplaceAll(test.name, " ", "-"), Spool: spool})
			require.NoError(t, err)
			require.NoError(t, recorder.SetRouteMetadata(RouteV2{IsStream: true}))
			ctx := withRecorder(context.Background(), recorder)

			body := WrapUpstreamResponseBodyForAttemptContentType(ctx, io.NopCloser(strings.NewReader(test.body)), 1, "text/event-stream; charset=utf-8")
			_, err = io.ReadAll(body)
			require.NoError(t, err)
			require.NoError(t, body.Close())
			require.NoError(t, recorder.Finalize(RuntimeV2{Complete: true, CompletionReason: "success", StatusCode: http.StatusOK}))

			var runtime RuntimeV2
			require.NoError(t, json.Unmarshal(spool.payloadFor(spoolFrameCompletion), &runtime))
			require.Equal(t, string(test.expectedReason), runtime.StreamEndReason)
			require.Equal(t, test.expectedDone, runtime.Complete)
			require.Equal(t, !test.expectedDone, runtime.Interrupted)
		})
	}
}

func TestStreamStatusNonStreamJSONKeepsSuccessfulCompletion(t *testing.T) {
	spool := &recordingSpool{}
	recorder, err := newRecorder(RecorderOptions{RequestID: "non-stream-json", Spool: spool})
	require.NoError(t, err)
	require.NoError(t, recorder.SetRouteMetadata(RouteV2{IsStream: false}))
	ctx := withRecorder(context.Background(), recorder)

	original := io.NopCloser(strings.NewReader(`{"id":"chatcmpl_1","choices":[{"message":{"content":"complete"}}]}`))
	body := WrapUpstreamResponseBodyForAttemptContentType(ctx, original, 1, "application/json")
	require.True(t, body == original)
	_, err = io.ReadAll(body)
	require.NoError(t, err)
	require.NoError(t, body.Close())
	require.NoError(t, recorder.Finalize(RuntimeV2{Complete: true, CompletionReason: "success", StatusCode: http.StatusOK}))

	var runtime RuntimeV2
	require.NoError(t, json.Unmarshal(spool.payloadFor(spoolFrameCompletion), &runtime))
	require.True(t, runtime.Complete)
	require.False(t, runtime.Interrupted)
	require.Empty(t, runtime.StreamEndReason)
}

func TestRecorderInterruptedStreamStatusOverridesSuccessfulCompletion(t *testing.T) {
	for _, reason := range []StreamEndReason{
		StreamEndReasonClientDisconnect,
		StreamEndReasonTimeout,
		StreamEndReasonUpstreamError,
		StreamEndReasonClosedBeforeEOF,
	} {
		t.Run(string(reason), func(t *testing.T) {
			spool := &recordingSpool{}
			recorder, err := newRecorder(RecorderOptions{RequestID: "stream-" + string(reason), Spool: spool})
			require.NoError(t, err)

			require.NoError(t, recorder.SetStreamStatus(reason))
			require.NoError(t, recorder.Finalize(RuntimeV2{
				Complete:         true,
				CompletionReason: "success",
				StatusCode:       http.StatusOK,
			}))

			var runtime RuntimeV2
			require.NoError(t, json.Unmarshal(spool.payloadFor(spoolFrameCompletion), &runtime))
			require.False(t, runtime.Complete)
			require.True(t, runtime.Interrupted)
			require.Equal(t, "interrupted", runtime.CompletionReason)
			require.Equal(t, string(reason), runtime.InterruptionReason)
			require.Equal(t, string(reason), runtime.StreamEndReason)
			require.Empty(t, runtime.StreamEndError)
		})
	}
}

func TestRecorderCompletedStreamStatusPreservesSuccessfulCompletion(t *testing.T) {
	spool := &recordingSpool{}
	recorder, err := newRecorder(RecorderOptions{RequestID: "stream-completed", Spool: spool})
	require.NoError(t, err)
	require.NoError(t, recorder.SetStreamStatus(StreamEndReasonCompleted))

	require.NoError(t, recorder.Finalize(RuntimeV2{
		Complete:         true,
		CompletionReason: "success",
		StatusCode:       http.StatusOK,
	}))

	var runtime RuntimeV2
	require.NoError(t, json.Unmarshal(spool.payloadFor(spoolFrameCompletion), &runtime))
	require.True(t, runtime.Complete)
	require.False(t, runtime.Interrupted)
	require.Equal(t, "success", runtime.CompletionReason)
	require.Equal(t, string(StreamEndReasonCompleted), runtime.StreamEndReason)
}

func TestRecorderStreamStatusUsesFirstStableCategory(t *testing.T) {
	spool := &recordingSpool{}
	recorder, err := newRecorder(RecorderOptions{RequestID: "stream-stable-category", Spool: spool})
	require.NoError(t, err)

	require.NoError(t, recorder.SetStreamStatus(StreamEndReason("credential=secret")))
	require.NoError(t, recorder.SetStreamStatus(StreamEndReasonCompleted))

	var status RuntimeV2
	require.NoError(t, json.Unmarshal(spool.payloadFor(spoolFrameStreamStatus), &status))
	require.Equal(t, string(StreamEndReasonUpstreamError), status.StreamEndReason)
	require.Empty(t, status.StreamEndError)
	require.NotContains(t, string(spool.payloadFor(spoolFrameStreamStatus)), "credential=secret")
}

func TestRecorderFinalizeDropsRawStreamError(t *testing.T) {
	spool := &recordingSpool{}
	recorder, err := newRecorder(RecorderOptions{RequestID: "stream-raw-error", Spool: spool})
	require.NoError(t, err)

	require.NoError(t, recorder.Finalize(RuntimeV2{
		Complete:        false,
		StreamEndReason: "credential=secret",
		StreamEndError:  "upstream failed Authorization=secret",
	}))

	var runtime RuntimeV2
	require.NoError(t, json.Unmarshal(spool.payloadFor(spoolFrameCompletion), &runtime))
	require.Empty(t, runtime.StreamEndError)
	require.Empty(t, runtime.StreamEndReason)
	require.NotContains(t, string(spool.payloadFor(spoolFrameCompletion)), "Authorization=secret")
	require.NotContains(t, string(spool.payloadFor(spoolFrameCompletion)), "credential=secret")
}

func TestFinalizerUsesHighestAttemptStreamStatus(t *testing.T) {
	root := t.TempDir()
	writer, err := newSpoolWriter(root, "highest-attempt-stream-status")
	require.NoError(t, err)
	metadata, err := json.Marshal(spoolMetadataRecord{
		MetadataV2: MetadataV2{RequestID: "highest-attempt-stream-status", CreatedAt: time.Now().UTC()},
		Route:      RouteV2{IsStream: true},
	})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameMetadata, metadata))
	secondAttempt, err := json.Marshal(map[string]any{
		"attempt": 2, "stream_end_reason": string(StreamEndReasonUpstreamError),
	})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameStreamStatus, secondAttempt))
	lateFirstAttempt, err := json.Marshal(map[string]any{
		"attempt": 1, "stream_end_reason": string(StreamEndReasonCompleted),
	})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameStreamStatus, lateFirstAttempt))
	completion, err := json.Marshal(RuntimeV2{Complete: true, CompletionReason: "success", StatusCode: http.StatusOK})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameCompletion, completion))
	ready, err := writer.Commit()
	require.NoError(t, err)

	facts, err := NewFinalizer(FinalizerOptions{RootDir: root, Repository: &memoryFileRepository{}}).loadFacts(ready, false)
	require.NoError(t, err)
	require.Equal(t, string(StreamEndReasonUpstreamError), facts.runtime.StreamEndReason)
	require.False(t, facts.runtime.Complete)
}

func TestFinalizerStreamStatusSurvivesLaterCompletionFrame(t *testing.T) {
	root := t.TempDir()
	writer, err := newSpoolWriter(root, "stream-status-before-completion")
	require.NoError(t, err)
	metadata, err := json.Marshal(spoolMetadataRecord{
		MetadataV2: MetadataV2{
			RequestID: "stream-status-before-completion",
			CreatedAt: time.Date(2026, 8, 15, 12, 0, 0, 0, time.UTC),
		},
		Route: RouteV2{IsStream: true},
	})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameMetadata, metadata))
	status, err := json.Marshal(RuntimeV2{StreamEndReason: string(StreamEndReasonUpstreamError)})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameStreamStatus, status))
	completion, err := json.Marshal(RuntimeV2{
		Complete:         true,
		CompletionReason: "success",
		StatusCode:       http.StatusOK,
	})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameCompletion, completion))
	ready, err := writer.Commit()
	require.NoError(t, err)

	facts, err := NewFinalizer(FinalizerOptions{RootDir: root, Repository: &memoryFileRepository{}}).loadFacts(ready, false)
	require.NoError(t, err)
	require.Equal(t, string(StreamEndReasonUpstreamError), facts.runtime.StreamEndReason)
	require.False(t, facts.runtime.Complete)
	require.True(t, facts.runtime.Interrupted)
	require.Equal(t, "interrupted", facts.runtime.CompletionReason)
	require.Equal(t, string(StreamEndReasonUpstreamError), facts.runtime.InterruptionReason)
}
