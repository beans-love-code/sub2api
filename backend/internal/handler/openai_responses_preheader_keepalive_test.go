package handler

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestResponsesPreHeaderKeepalive_HandlerFailoverAndError(t *testing.T) {
	c, rec := newGinContextForEndpoint(t, EndpointResponses)
	before := service.OpenAICompactKeepaliveAdjustedWrittenSize(c)
	stop := service.StartOpenAIResponsesSSEKeepalive(c, true, time.Millisecond)
	require.Eventually(t, func() bool { return c.Writer.Written() }, 500*time.Millisecond, time.Millisecond)
	stop()
	require.NotEmpty(t, rec.Body.String())
	require.True(t, openAIForwardMayFailover(c, before, &service.UpstreamFailoverError{StatusCode: http.StatusTooManyRequests}), "heartbeat alone must not suppress account failover")
	// A second attempt may fail before its first new ping. Historical HTTP
	// commitment still requires one SSE terminal event, not a JSON body.
	stopRetry := service.StartOpenAIResponsesSSEKeepalive(c, true, time.Hour)
	defer stopRetry()
	require.True(t, openAIForwardMayFailover(c, before, &service.UpstreamFailoverError{StatusCode: http.StatusBadGateway}))
	(&OpenAIGatewayHandler{}).errorResponse(c, http.StatusServiceUnavailable, "upstream_error", "No available accounts")
	require.Equal(t, http.StatusOK, rec.Code)
	var semantic []string
	for _, block := range strings.Split(rec.Body.String(), "\n\n") {
		if strings.TrimSpace(block) != "" && !strings.HasPrefix(block, ":") {
			semantic = append(semantic, block)
		}
	}
	require.Len(t, semantic, 1)
	require.Contains(t, semantic[0], "event: response.failed")
	require.Contains(t, semantic[0], "No available accounts")
	require.NotContains(t, rec.Body.String(), "response.completed")
}
