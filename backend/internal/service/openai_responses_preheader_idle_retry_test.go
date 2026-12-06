package service

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// Pre-header heartbeats commit HTTP 200 but must not turn an idle, metadata-only
// upstream attempt into model output that prevents the new idle-timeout retry.
func TestResponsesPreHeaderKeepalive_IdleFailoverThenSuccessfulRetry(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &OpenAIGatewayService{cfg: &config.Config{Gateway: config.GatewayConfig{
		MaxLineSize: defaultMaxLineSize, StreamDataIntervalTimeout: 1,
	}}}
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	account := &Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeOAuth}
	stop := StartOpenAIResponsesSSEKeepalive(c, true, time.Hour)
	defer stop()
	value, exists := c.Get(openAICompactSSEKeepaliveKey)
	require.True(t, exists)
	require.True(t, value.(*openAICompactSSEKeepalive).beat())
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, -1, OpenAICompactKeepaliveAdjustedWrittenSize(c))

	pr, pw := io.Pipe()
	defer pr.Close()
	defer pw.Close()
	go func() {
		_, _ = io.WriteString(pw, "data: {\"type\":\"response.created\",\"response\":{\"id\":\"idle_attempt\"}}\n\n")
	}()
	resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: pr}
	_, err := svc.handleStreamingResponse(c.Request.Context(), resp, c, account, time.Now(), "model", "model")
	var failover *UpstreamFailoverError
	require.ErrorAs(t, err, &failover)
	require.False(t, openAIStreamClientOutputStarted(c, false))
	require.Equal(t, -1, OpenAICompactKeepaliveAdjustedWrittenSize(c))
	require.Contains(t, rec.Body.String(), ": keepalive\n\n")
	require.NotContains(t, rec.Body.String(), "idle_attempt")
	require.NotContains(t, rec.Body.String(), "response.failed")
	stop()

	stopRetry := StartOpenAIResponsesSSEKeepalive(c, true, time.Hour)
	defer stopRetry()
	value, exists = c.Get(openAICompactSSEKeepaliveKey)
	require.True(t, exists)
	require.True(t, value.(*openAICompactSSEKeepalive).beat())
	require.Equal(t, -1, OpenAICompactKeepaliveAdjustedWrittenSize(c))
	resp = &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(
		"data: {\"type\":\"response.created\",\"response\":{\"id\":\"successful_attempt\"}}\n\n" +
			"data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n" +
			"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"successful_attempt\",\"usage\":{\"input_tokens\":3,\"output_tokens\":2}}}\n\n",
	))}
	result, err := svc.handleStreamingResponse(c.Request.Context(), resp, c, account, time.Now(), "model", "model")
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, 3, result.usage.InputTokens)
	require.Equal(t, 2, result.usage.OutputTokens)
	require.True(t, openAIStreamClientOutputStarted(c, false))
	require.Contains(t, rec.Body.String(), "hello")
	require.Equal(t, 1, strings.Count(rec.Body.String(), `"type":"response.completed"`))
	require.NotContains(t, rec.Body.String(), "idle_attempt")
	require.NotContains(t, rec.Body.String(), "response.failed")
}
