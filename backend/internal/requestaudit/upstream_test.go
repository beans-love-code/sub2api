package requestaudit

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAuditUpstreamSuccessfulAttemptUsesGetBodyAndRecordsSafeResult(t *testing.T) {
	fake := &recordingSpool{}
	recorder, err := NewRecorder(RecorderOptions{RequestID: "upstream-success", Spool: fake})
	require.NoError(t, err)
	ctx := withRecorder(context.Background(), recorder)

	originalBody := &trackedReadCloser{Reader: strings.NewReader(`{"model":"gpt-5","input":"hello"}`)}
	clonedBody := &trackedReadCloser{Reader: strings.NewReader(`{"model":"gpt-5","input":"hello"}`)}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://upstream.example/v1/responses", originalBody)
	require.NoError(t, err)
	request.GetBody = func() (io.ReadCloser, error) { return clonedBody, nil }
	request.Header.Set("Authorization", "Bearer secret-oauth-token")
	request.Header.Set("Cookie", "session=secret-cookie")
	request.Header.Set("X-API-Key", "secret-api-key")
	request.Header.Set("Proxy-Authorization", "Basic secret-proxy")

	attempt := BeginUpstreamAttempt(ctx, UpstreamAttemptOptions{
		Attempt:       1,
		AccountID:     42,
		UpstreamModel: "gpt-5-2026-08-07",
	})
	RecordUpstreamRequest(ctx, attempt, request)
	require.Zero(t, originalBody.reads, "GetBody must be preferred over consuming the live request body")
	require.True(t, clonedBody.closed, "the cloned body must be closed")

	response := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header)}
	response.Header.Set("X-Request-ID", "upstream-request-1")
	response.Header.Set("Set-Cookie", "upstream-secret-cookie")
	response.Header.Set("Authorization", "Bearer response-secret")
	FinishUpstreamAttempt(ctx, attempt, response, nil, "")
	RecordUsage(ctx, UsageV2{InputTokens: 12, OutputTokens: 5, TotalTokens: 17})

	require.Equal(t, `{"model":"gpt-5","input":"hello"}`, string(fake.payloadFor(spoolFrameUpstreamRequest)))
	require.Equal(t, `{"model":"gpt-5","input":"hello"}`, readRequestBody(t, request))

	var start UpstreamAttemptV2
	require.NoError(t, json.Unmarshal(fake.payloadFor(spoolFrameUpstreamAttemptStart), &start))
	require.Equal(t, 1, start.Attempt)
	require.Equal(t, int64(42), start.AccountID)
	require.Equal(t, "gpt-5-2026-08-07", start.UpstreamModel)
	require.NotNil(t, start.StartedAt)

	var result UpstreamAttemptV2
	require.NoError(t, json.Unmarshal(fake.payloadFor(spoolFrameUpstreamAttemptResult), &result))
	require.Equal(t, http.StatusOK, result.StatusCode)
	require.Equal(t, "upstream-request-1", result.UpstreamRequestID)
	require.Equal(t, UpstreamOutcomeSuccess, result.Outcome)
	require.Empty(t, result.ErrorCategory)
	require.NotNil(t, result.FinishedAt)

	var usage UsageV2
	require.NoError(t, json.Unmarshal(fake.payloadFor(spoolFrameUsage), &usage))
	require.Equal(t, UsageV2{InputTokens: 12, OutputTokens: 5, TotalTokens: 17}, usage)

	serializedFrames, err := json.Marshal(fake.frames)
	require.NoError(t, err)
	for _, secret := range []string{"secret-oauth-token", "secret-cookie", "secret-api-key", "secret-proxy", "response-secret"} {
		require.NotContains(t, string(serializedFrames), secret)
	}
}

func TestAuditUpstreamFallsBackToReadingAndRestoringBody(t *testing.T) {
	fake := &recordingSpool{}
	recorder, err := NewRecorder(RecorderOptions{RequestID: "upstream-body-fallback", Spool: fake})
	require.NoError(t, err)
	ctx := withRecorder(context.Background(), recorder)
	original := &trackedReadCloser{Reader: strings.NewReader("fallback-body")}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://upstream.example", original)
	require.NoError(t, err)
	request.GetBody = nil

	attempt := BeginUpstreamAttempt(ctx, UpstreamAttemptOptions{Attempt: 1})
	RecordUpstreamRequest(ctx, attempt, request)

	require.Equal(t, "fallback-body", string(fake.payloadFor(spoolFrameUpstreamRequest)))
	require.Equal(t, "fallback-body", readRequestBody(t, request))
	require.False(t, original.closed, "capturing must not close the live request body early")
	require.NoError(t, request.Body.Close())
	require.True(t, original.closed, "the restored body must preserve the original Close")
}

func TestAuditUpstreamRetryAttemptsRemainIndependent(t *testing.T) {
	fake := &recordingSpool{}
	recorder, err := NewRecorder(RecorderOptions{RequestID: "upstream-retry", Spool: fake})
	require.NoError(t, err)
	ctx := withRecorder(context.Background(), recorder)

	first := BeginUpstreamAttempt(ctx, UpstreamAttemptOptions{Attempt: 1, AccountID: 10, UpstreamModel: "model-a"})
	firstRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://first.example", strings.NewReader("first-body"))
	require.NoError(t, err)
	RecordUpstreamRequest(ctx, first, firstRequest)
	firstResponse := &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{"Request-Id": []string{"retry-request-1"}}}
	FinishUpstreamAttempt(ctx, first, firstResponse, errors.New("rate limited"), "rate_limit")

	// A different handler/account failover can restart its local counter at 1;
	// the Recorder still owns the request-wide durable sequence.
	second := BeginUpstreamAttempt(ctx, UpstreamAttemptOptions{Attempt: 1, AccountID: 20, UpstreamModel: "model-b"})
	secondRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://second.example", strings.NewReader("second-body"))
	require.NoError(t, err)
	RecordUpstreamRequest(ctx, second, secondRequest)
	FinishUpstreamAttempt(ctx, second, &http.Response{StatusCode: http.StatusOK}, nil, "")

	starts := fake.framesOf(spoolFrameUpstreamAttemptStart)
	requests := fake.framesOf(spoolFrameUpstreamRequest)
	results := fake.framesOf(spoolFrameUpstreamAttemptResult)
	require.Len(t, starts, 2)
	require.Len(t, requests, 2)
	require.Len(t, results, 2)
	require.Equal(t, "first-body", string(requests[0].Payload))
	require.Equal(t, "second-body", string(requests[1].Payload))

	var firstStart, secondStart, firstResult, secondResult UpstreamAttemptV2
	require.NoError(t, json.Unmarshal(starts[0].Payload, &firstStart))
	require.NoError(t, json.Unmarshal(starts[1].Payload, &secondStart))
	require.NoError(t, json.Unmarshal(results[0].Payload, &firstResult))
	require.NoError(t, json.Unmarshal(results[1].Payload, &secondResult))
	require.Equal(t, UpstreamAttemptV2{Attempt: 1, AccountID: 10, UpstreamModel: "model-a", StartedAt: firstStart.StartedAt}, firstStart)
	require.Equal(t, UpstreamAttemptV2{Attempt: 2, AccountID: 20, UpstreamModel: "model-b", StartedAt: secondStart.StartedAt}, secondStart)
	require.Equal(t, 1, firstResult.Attempt)
	require.Equal(t, int64(10), firstResult.AccountID)
	require.Equal(t, "model-a", firstResult.UpstreamModel)
	require.Equal(t, http.StatusTooManyRequests, firstResult.StatusCode)
	require.Equal(t, "retry-request-1", firstResult.UpstreamRequestID)
	require.Equal(t, UpstreamOutcomeError, firstResult.Outcome)
	require.Equal(t, "rate_limit", firstResult.ErrorCategory)
	require.Equal(t, 2, secondResult.Attempt)
	require.Equal(t, int64(20), secondResult.AccountID)
	require.Equal(t, "model-b", secondResult.UpstreamModel)
	require.Equal(t, UpstreamOutcomeSuccess, secondResult.Outcome)
}

func TestAuditUpstreamClientCancellationIsClassified(t *testing.T) {
	fake := &recordingSpool{}
	recorder, err := NewRecorder(RecorderOptions{RequestID: "upstream-cancelled", Spool: fake})
	require.NoError(t, err)
	ctx := withRecorder(context.Background(), recorder)

	attempt := BeginUpstreamAttempt(ctx, UpstreamAttemptOptions{Attempt: 1})
	FinishUpstreamAttempt(ctx, attempt, nil, context.Canceled, "")

	var result UpstreamAttemptV2
	require.NoError(t, json.Unmarshal(fake.payloadFor(spoolFrameUpstreamAttemptResult), &result))
	require.Equal(t, UpstreamOutcomeCancelled, result.Outcome)
	require.Equal(t, UpstreamErrorCategoryClientCancelled, result.ErrorCategory)
}

func TestAuditUpstreamFailuresAreBestEffort(t *testing.T) {
	fake := &recordingSpool{}
	recorder, err := NewRecorder(RecorderOptions{RequestID: "upstream-best-effort", Spool: fake})
	require.NoError(t, err)
	ctx := withRecorder(context.Background(), recorder)
	fake.appendErr = errors.New("disk full")
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://upstream.example", strings.NewReader("still-forwarded"))
	require.NoError(t, err)

	require.NotPanics(t, func() {
		attempt := BeginUpstreamAttempt(ctx, UpstreamAttemptOptions{Attempt: 1})
		RecordUpstreamRequest(ctx, attempt, request)
		FinishUpstreamAttempt(ctx, attempt, nil, errors.New("upstream error"), "network")
		RecordUsage(ctx, UsageV2{InputTokens: 1})
	})
	require.Equal(t, "still-forwarded", readRequestBody(t, request))

	require.NotPanics(t, func() {
		attempt := BeginUpstreamAttempt(context.Background(), UpstreamAttemptOptions{})
		RecordUpstreamRequest(context.Background(), attempt, request)
		FinishUpstreamAttempt(context.Background(), attempt, nil, nil, "")
		RecordUsage(context.Background(), UsageV2{})
	})
}

func readRequestBody(t *testing.T, request *http.Request) string {
	t.Helper()
	body, err := io.ReadAll(request.Body)
	require.NoError(t, err)
	return string(body)
}

type trackedReadCloser struct {
	io.Reader
	reads  int
	closed bool
}

func (r *trackedReadCloser) Read(buffer []byte) (int, error) {
	r.reads++
	return r.Reader.Read(buffer)
}

func (r *trackedReadCloser) Close() error {
	r.closed = true
	return nil
}
