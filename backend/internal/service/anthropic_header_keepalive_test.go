package service

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestAnthropicHeaderKeepaliveFlushesBeforeUpstreamHeaders(t *testing.T) {
	s := &GatewayService{cfg: &config.Config{}}
	s.cfg.Gateway.StreamKeepaliveInterval = 5
	releaseSlowResponse := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseSlowResponse) }) }
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/slow" {
			select {
			case <-releaseSlowResponse:
			case <-req.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, "{\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"invalid input\"}}")
	}))
	defer upstream.Close()
	defer release()

	opsStatus := make(chan int, 2)
	gateway := gin.New()
	gateway.POST("/v1/messages", func(c *gin.Context) {
		ctx := c.Request.Context()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, upstream.URL+"/"+c.Query("case"), nil)
		if err != nil {
			c.Status(http.StatusInternalServerError)
			return
		}
		resp, err := doAuditedUpstream(ctx, req, 1, 1, "claude-test", func() (*http.Response, error) {
			stop := s.startAnthropicHeaderKeepalive(c, true)
			defer stop()
			return upstream.Client().Do(req)
		}, "")
		if err != nil {
			c.Status(http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		_, _ = s.handleErrorResponse(ctx, resp, c, &Account{ID: 1, Platform: PlatformAnthropic, Type: AccountTypeAPIKey})
		if streamError, ok := GetOpsStreamError(c); ok {
			opsStatus <- streamError.IntendedStatus
		}
	})
	downstream := httptest.NewServer(gateway)
	defer downstream.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	send := func(mode string) *http.Response {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, downstream.URL+"/v1/messages?case="+mode, nil)
		require.NoError(t, err)
		resp, err := downstream.Client().Do(req)
		require.NoError(t, err)
		return resp
	}
	fast := send("fast")
	body, err := io.ReadAll(fast.Body)
	fast.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, fast.StatusCode)
	require.JSONEq(t, "{\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"invalid input\"}}", string(body))

	slow := send("slow")
	defer slow.Body.Close()
	require.Equal(t, http.StatusOK, slow.StatusCode)
	require.Equal(t, "text/event-stream", slow.Header.Get("Content-Type"))
	require.Equal(t, "no", slow.Header.Get("X-Accel-Buffering"))
	reader := bufio.NewReader(slow.Body)
	var ping strings.Builder
	for range 3 {
		line, err := reader.ReadString('\n')
		require.NoError(t, err)
		ping.WriteString(line)
	}
	require.Equal(t, anthropicKeepaliveFrame, ping.String())
	release()
	body, err = io.ReadAll(reader)
	require.NoError(t, err)
	require.Contains(t, strings.ReplaceAll(string(body), " ", ""), "event:error\n")
	require.Contains(t, string(body), "invalid input")
	require.NotContains(t, string(body), "message_start")
	select {
	case status := <-opsStatus:
		require.Equal(t, http.StatusBadRequest, status)
	case <-ctx.Done():
		t.Fatal("expected audit record for the 400 represented inside SSE")
	}
}

func TestAnthropicHeaderKeepalivePreservesFailoverAcrossAttempts(t *testing.T) {
	gateway := &GatewayService{cfg: &config.Config{}}
	gateway.cfg.Gateway.StreamKeepaliveInterval = 5
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	for attempt := range 2 {
		before := AnthropicKeepaliveAdjustedWrittenSize(c)
		stop := gateway.startAnthropicHeaderKeepalive(c, true)
		value, ok := c.Get(openAICompactSSEKeepaliveKey)
		require.True(t, ok)
		require.True(t, value.(*openAICompactSSEKeepalive).beat())
		stop()
		require.True(t, AnthropicHeaderKeepaliveCommitted(c))
		require.Equal(t, before, AnthropicKeepaliveAdjustedWrittenSize(c), "attempt %d must still permit failover", attempt+1)
	}
	require.Equal(t, 2, strings.Count(rec.Body.String(), anthropicKeepaliveFrame))
	n, err := fmt.Fprint(c.Writer, "event: message_start\ndata: {\"type\":\"message_start\"}\n\n")
	require.NoError(t, err)
	require.Equal(t, n, AnthropicKeepaliveAdjustedWrittenSize(c), "message_start prevents stitching a second stream")
}
