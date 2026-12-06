package handler

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestConcurrencyWaitPingChecksAuditBeforeWritingResponse(t *testing.T) {
	c, response, recorder := newRejectedStreamingAuditContext(t, "concurrency-wait-ping")
	helper := NewConcurrencyHelper(
		service.NewConcurrencyService(&concurrencyCacheMock{}),
		SSEPingFormatClaude,
		time.Millisecond,
	)
	streamStarted := false

	_, err := helper.waitForSlotWithPingTimeout(c, "user", 42, 1, 50*time.Millisecond, true, &streamStarted, false)

	require.ErrorIs(t, err, requestaudit.ErrAuditUnavailable)
	require.False(t, recorder.UpstreamStarted())
	require.False(t, streamStarted)
	require.False(t, c.Writer.Written())
	require.Empty(t, response.Body.String())
}

func TestUserMessageQueueLockWaitPingChecksAuditBeforeWritingResponse(t *testing.T) {
	c, response, recorder := newRejectedStreamingAuditContext(t, "umq-lock-wait-ping")
	helper := newAuditGateUserMessageQueueHelper(time.Millisecond, 50*time.Millisecond)
	streamStarted := false

	_, err := helper.AcquireWithWait(c, 42, 60, true, &streamStarted, 50*time.Millisecond, zap.NewNop())

	require.ErrorIs(t, err, requestaudit.ErrAuditUnavailable)
	require.False(t, recorder.UpstreamStarted())
	require.False(t, streamStarted)
	require.False(t, c.Writer.Written())
	require.Empty(t, response.Body.String())
}

func TestUserMessageQueueThrottlePingChecksAuditBeforeWritingResponse(t *testing.T) {
	c, response, recorder := newRejectedStreamingAuditContext(t, "umq-throttle-ping")
	helper := newAuditGateUserMessageQueueHelper(time.Millisecond, 50*time.Millisecond)
	streamStarted := false

	err := helper.ThrottleWithPing(c, 42, 60, true, &streamStarted, 100*time.Millisecond, zap.NewNop())

	require.ErrorIs(t, err, requestaudit.ErrAuditUnavailable)
	require.False(t, recorder.UpstreamStarted())
	require.False(t, streamStarted)
	require.False(t, c.Writer.Written())
	require.Empty(t, response.Body.String())
}

func TestPrepareRequestAuditBeforeStreamingWritePreservesOptionalAndFailOpenBehavior(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	require.NoError(t, prepareRequestAuditBeforeStreamingWrite(c))

	recorder, err := requestaudit.NewRecorder(requestaudit.RecorderOptions{
		RootDir:     t.TempDir(),
		RequestID:   "stream-ping-fail-open",
		FailureMode: requestaudit.FailureModeFailOpen,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, recorder.Discard()) })
	c.Request = c.Request.WithContext(requestaudit.WithRecorderContext(c.Request.Context(), recorder))

	require.NoError(t, prepareRequestAuditBeforeStreamingWrite(c))
	require.False(t, recorder.UpstreamStarted())
}

func TestStopForRequestAuditFailureReleasesAccountSlot(t *testing.T) {
	releaseCalls := 0
	err := errors.Join(errors.New("umq wait failed"), requestaudit.ErrAuditUnavailable)

	stop := stopForRequestAuditFailure(err, func() { releaseCalls++ })

	require.True(t, stop)
	require.Equal(t, 1, releaseCalls)
}

func TestStopForRequestAuditFailureKeepsOrdinaryQueueErrorsFailOpen(t *testing.T) {
	releaseCalls := 0

	stop := stopForRequestAuditFailure(errors.New("redis unavailable"), func() { releaseCalls++ })

	require.False(t, stop)
	require.Zero(t, releaseCalls)
}

func newRejectedStreamingAuditContext(t *testing.T, requestID string) (*gin.Context, *httptest.ResponseRecorder, *requestaudit.Recorder) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	response := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(response)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	recorder, err := requestaudit.NewRecorder(requestaudit.RecorderOptions{
		RootDir:     t.TempDir(),
		RequestID:   requestID,
		FailureMode: requestaudit.FailureModeFailClosed,
	})
	require.NoError(t, err)
	// Finalizing seals the spool without opting the request out of capture.
	// Discard suppresses capture intentionally and is therefore fail-open.
	require.NoError(t, recorder.Finalize(requestaudit.RuntimeV2{}))
	c.Request = c.Request.WithContext(requestaudit.WithRecorderContext(c.Request.Context(), recorder))
	return c, response, recorder
}

func newAuditGateUserMessageQueueHelper(pingInterval, delay time.Duration) *UserMsgQueueHelper {
	queueService := service.NewUserMessageQueueService(
		auditGateUserMessageQueueCache{},
		nil,
		&config.UserMessageQueueConfig{
			LockTTLMs:  1000,
			MinDelayMs: int(delay / time.Millisecond),
			MaxDelayMs: int(delay / time.Millisecond),
		},
	)
	return NewUserMsgQueueHelper(queueService, SSEPingFormatClaude, pingInterval)
}

type auditGateUserMessageQueueCache struct{}

func (auditGateUserMessageQueueCache) AcquireLock(context.Context, int64, string, int) (bool, error) {
	return false, nil
}

func (auditGateUserMessageQueueCache) ReleaseLock(context.Context, int64, string) (bool, error) {
	return true, nil
}

func (auditGateUserMessageQueueCache) GetLastCompletedMs(context.Context, int64) (int64, error) {
	return time.Now().UnixMilli(), nil
}

func (auditGateUserMessageQueueCache) GetCurrentTimeMs(context.Context) (int64, error) {
	return time.Now().UnixMilli(), nil
}

func (auditGateUserMessageQueueCache) ReconcileExpiredLockCandidates(context.Context, int) (int, error) {
	return 0, nil
}
