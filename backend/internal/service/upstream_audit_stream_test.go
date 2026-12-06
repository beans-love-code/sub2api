package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/stretchr/testify/require"
)

func TestDoAuditedUpstreamCapturesStreamTermination(t *testing.T) {
	secretReadErr := errors.New("upstream read failed api_key=do-not-persist")
	tests := []struct {
		name               string
		reason             requestaudit.StreamEndReason
		context            func() (context.Context, context.CancelFunc)
		body               func() io.ReadCloser
		consume            func(io.ReadCloser) error
		complete           bool
		expectConsumeError bool
	}{
		{
			name: "completed on EOF", reason: requestaudit.StreamEndReasonCompleted,
			context:  backgroundAuditStreamContext,
			body:     func() io.ReadCloser { return io.NopCloser(strings.NewReader("data: [DONE]\n\n")) },
			consume:  func(body io.ReadCloser) error { _, err := io.Copy(io.Discard, body); return err },
			complete: true,
		},
		{
			name: "premature SSE EOF", reason: requestaudit.StreamEndReasonClosedBeforeEOF,
			context: backgroundAuditStreamContext,
			body:    func() io.ReadCloser { return io.NopCloser(strings.NewReader("data: partial\n\n")) },
			consume: func(body io.ReadCloser) error { _, err := io.Copy(io.Discard, body); return err },
		},
		{
			name: "terminal text inside model output", reason: requestaudit.StreamEndReasonClosedBeforeEOF,
			context: backgroundAuditStreamContext,
			body: func() io.ReadCloser {
				return io.NopCloser(strings.NewReader("data: {\"type\":\"response.output_text.delta\",\"delta\":\"literal [DONE]\"}\n\n"))
			},
			consume: func(body io.ReadCloser) error { _, err := io.Copy(io.Discard, body); return err },
		},
		{
			name: "failed terminal event", reason: requestaudit.StreamEndReasonUpstreamError,
			context: backgroundAuditStreamContext,
			body: func() io.ReadCloser {
				return io.NopCloser(strings.NewReader("event: response.failed\ndata: {\"type\":\"response.failed\"}\n\n"))
			},
			consume: func(body io.ReadCloser) error { _, err := io.Copy(io.Discard, body); return err },
		},
		{
			name: "client disconnect", reason: requestaudit.StreamEndReasonClientDisconnect,
			context:            canceledAuditStreamContext,
			body:               func() io.ReadCloser { return &auditErrorReadCloser{err: secretReadErr} },
			consume:            func(body io.ReadCloser) error { _, err := body.Read(make([]byte, 1)); return err },
			expectConsumeError: true,
		},
		{
			name: "deadline", reason: requestaudit.StreamEndReasonTimeout,
			context:            expiredAuditStreamContext,
			body:               func() io.ReadCloser { return &auditErrorReadCloser{err: secretReadErr} },
			consume:            func(body io.ReadCloser) error { _, err := body.Read(make([]byte, 1)); return err },
			expectConsumeError: true,
		},
		{
			name: "upstream read error", reason: requestaudit.StreamEndReasonUpstreamError,
			context:            backgroundAuditStreamContext,
			body:               func() io.ReadCloser { return &auditErrorReadCloser{err: secretReadErr} },
			consume:            func(body io.ReadCloser) error { _, err := body.Read(make([]byte, 1)); return err },
			expectConsumeError: true,
		},
		{
			name: "closed before EOF", reason: requestaudit.StreamEndReasonClosedBeforeEOF,
			context: backgroundAuditStreamContext,
			body:    func() io.ReadCloser { return io.NopCloser(strings.NewReader("data: partial\n\n")) },
			consume: func(body io.ReadCloser) error { return body.Close() },
		},
		{
			name: "client disconnect before close", reason: requestaudit.StreamEndReasonClientDisconnect,
			context: canceledAuditStreamContext,
			body:    func() io.ReadCloser { return io.NopCloser(strings.NewReader("data: partial\n\n")) },
			consume: func(body io.ReadCloser) error { return body.Close() },
		},
		{
			name: "deadline before close", reason: requestaudit.StreamEndReasonTimeout,
			context: expiredAuditStreamContext,
			body:    func() io.ReadCloser { return io.NopCloser(strings.NewReader("data: partial\n\n")) },
			consume: func(body io.ReadCloser) error { return body.Close() },
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			recorder, err := requestaudit.NewRecorder(requestaudit.RecorderOptions{
				RootDir:   root,
				RequestID: "stream-termination",
				Metadata:  requestaudit.MetadataV2{RequestID: "stream-termination"},
			})
			require.NoError(t, err)
			require.NoError(t, recorder.SetRouteMetadata(requestaudit.RouteV2{
				Protocol: "openai", Endpoint: "/v1/responses", RequestedModel: "gpt-test", IsStream: true,
			}))
			baseCtx, cancel := test.context()
			defer cancel()
			auditCtx := requestaudit.WithRecorderContext(baseCtx, recorder)
			req, err := http.NewRequestWithContext(auditCtx, http.MethodPost, "https://upstream.example/v1/responses", nil)
			require.NoError(t, err)

			resp, err := doAuditedUpstream(auditCtx, req, 1, 7, "gpt-upstream", func() (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
					Body:       test.body(),
				}, nil
			}, "")
			require.NoError(t, err)
			consumeErr := test.consume(resp.Body)
			if test.expectConsumeError {
				require.ErrorIs(t, consumeErr, secretReadErr)
			} else {
				require.NoError(t, consumeErr)
			}
			require.NoError(t, recorder.Finalize(requestaudit.RuntimeV2{
				Complete: true, CompletionReason: "success", StatusCode: http.StatusOK,
			}))

			record := finalizeAuditedStreamRecord(t, root)
			require.Equal(t, string(test.reason), record.Runtime.StreamEndReason)
			require.Equal(t, test.complete, record.Runtime.Complete)
			require.Empty(t, record.Runtime.StreamEndError)
			serialized, err := json.Marshal(record)
			require.NoError(t, err)
			require.NotContains(t, string(serialized), secretReadErr.Error())
		})
	}
}

func TestDoAuditedUpstreamUsesTerminalStatusFromLatestAttempt(t *testing.T) {
	tests := []struct {
		name           string
		consumeFirst   func(io.ReadCloser) error
		secondBody     func() io.ReadCloser
		consumeSecond  func(io.ReadCloser) error
		expectedReason requestaudit.StreamEndReason
		complete       bool
	}{
		{
			name:         "later attempt failure overrides earlier EOF",
			consumeFirst: func(body io.ReadCloser) error { _, err := io.Copy(io.Discard, body); return err },
			secondBody:   func() io.ReadCloser { return &auditErrorReadCloser{err: errors.New("second attempt failed")} },
			consumeSecond: func(body io.ReadCloser) error {
				_, err := body.Read(make([]byte, 1))
				return err
			},
			expectedReason: requestaudit.StreamEndReasonUpstreamError,
		},
		{
			name:           "later attempt success overrides earlier close",
			consumeFirst:   func(body io.ReadCloser) error { return body.Close() },
			secondBody:     func() io.ReadCloser { return io.NopCloser(strings.NewReader("data: done\n\n")) },
			consumeSecond:  func(body io.ReadCloser) error { _, err := io.Copy(io.Discard, body); return err },
			expectedReason: requestaudit.StreamEndReasonCompleted,
			complete:       true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			recorder, err := requestaudit.NewRecorder(requestaudit.RecorderOptions{
				RootDir: root, RequestID: "attempt-status", Metadata: requestaudit.MetadataV2{RequestID: "attempt-status"},
			})
			require.NoError(t, err)
			require.NoError(t, recorder.SetRouteMetadata(requestaudit.RouteV2{Protocol: "openai", IsStream: true}))
			ctx := requestaudit.WithRecorderContext(context.Background(), recorder)

			firstRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://upstream.example/first", nil)
			require.NoError(t, err)
			first, err := doAuditedUpstream(ctx, firstRequest, 1, 1, "first", func() (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusTooManyRequests, Body: io.NopCloser(strings.NewReader("retry"))}, nil
			}, "")
			require.NoError(t, err)
			require.NoError(t, test.consumeFirst(first.Body))

			secondRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://upstream.example/second", nil)
			require.NoError(t, err)
			second, err := doAuditedUpstream(ctx, secondRequest, 1, 2, "second", func() (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Body: test.secondBody()}, nil
			}, "")
			require.NoError(t, err)
			_ = test.consumeSecond(second.Body)
			require.NoError(t, recorder.Finalize(requestaudit.RuntimeV2{Complete: true, CompletionReason: "success", StatusCode: http.StatusOK}))

			record := finalizeAuditedStreamRecord(t, root)
			require.Equal(t, string(test.expectedReason), record.Runtime.StreamEndReason)
			require.Equal(t, test.complete, record.Runtime.Complete)
		})
	}
}

func backgroundAuditStreamContext() (context.Context, context.CancelFunc) {
	return context.Background(), func() {}
}

func canceledAuditStreamContext() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx, func() {}
}

func expiredAuditStreamContext() (context.Context, context.CancelFunc) {
	return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
}

type auditErrorReadCloser struct {
	err error
}

func (r *auditErrorReadCloser) Read([]byte) (int, error) { return 0, r.err }
func (r *auditErrorReadCloser) Close() error             { return nil }

type auditedStreamIndexWriter struct {
	index requestaudit.FileIndex
}

func (w *auditedStreamIndexWriter) Upsert(_ context.Context, index requestaudit.FileIndex) (int64, error) {
	w.index = index
	return 1, nil
}

func finalizeAuditedStreamRecord(t *testing.T, root string) requestaudit.RecordV2 {
	t.Helper()
	ready, err := filepath.Glob(filepath.Join(root, ".spool", "*", "*.ready"))
	require.NoError(t, err)
	require.Len(t, ready, 1)
	repository := &auditedStreamIndexWriter{}
	finalizer := requestaudit.NewFinalizer(requestaudit.FinalizerOptions{
		RootDir: root, Repository: repository, MaxRecordBytes: 1 << 20,
	})
	require.NoError(t, finalizer.Process(context.Background(), ready[0], false))
	body, err := os.ReadFile(filepath.Join(root, repository.index.FilePath))
	require.NoError(t, err)
	var record requestaudit.RecordV2
	require.NoError(t, json.Unmarshal(body, &record))
	return record
}
