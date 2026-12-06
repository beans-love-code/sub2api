package service

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestResponsesPreHeaderKeepalive_RearmPreservesFailoverLedger(t *testing.T) {
	c, rec := newPassthroughKeepaliveTestContext(t)
	original := c.Writer
	stopFirst := StartOpenAIResponsesSSEKeepalive(c, true, time.Hour)
	defer stopFirst()
	value, _ := c.Get(openAICompactSSEKeepaliveKey)
	first := value.(*openAICompactSSEKeepalive)
	require.True(t, first.beat())
	require.Equal(t, -1, OpenAICompactKeepaliveAdjustedWrittenSize(c))
	// Starting twice must not restart the grace timer or stack wrappers.
	StartOpenAIResponsesSSEKeepalive(c, true, time.Hour)()
	current, _ := c.Get(openAICompactSSEKeepaliveKey)
	require.Same(t, first, current)
	stopFirst()
	require.Same(t, original, c.Writer)

	stopRetry := StartOpenAIResponsesSSEKeepalive(c, true, time.Hour)
	defer stopRetry()
	value, _ = c.Get(openAICompactSSEKeepaliveKey)
	retry := value.(*openAICompactSSEKeepalive)
	require.NotSame(t, first, retry)
	require.True(t, retry.started, "HTTP commitment survives a fast next attempt")
	require.True(t, retry.beat())
	require.Equal(t, -1, OpenAICompactKeepaliveAdjustedWrittenSize(c))
	// Response headers hand control to the streaming parser; its own
	// keepalive can resume without forgetting either previous attempt.
	c.Header("Content-Type", "text/event-stream")
	stopStream := startOpenAISSEKeepalive(c, time.Hour)
	defer stopStream()
	value, _ = c.Get(openAICompactSSEKeepaliveKey)
	stream := value.(*openAICompactSSEKeepalive)
	require.Same(t, original, stream.writer, "resume must unwrap stale keepalive writers")
	require.True(t, stream.beat())
	require.True(t, StopOpenAICompactSSEKeepaliveCommitted(c))
	require.Equal(t, -1, OpenAICompactKeepaliveAdjustedWrittenSize(c))
	require.Equal(t, 3, strings.Count(rec.Body.String(), ": keepalive\n\n"))
	semantic := "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}\n\n"
	_, err := c.Writer.Write([]byte(semantic))
	require.NoError(t, err)
	require.Equal(t, len(semantic), OpenAICompactKeepaliveAdjustedWrittenSize(c))
	stopStream()
	stopRetry()
	require.Same(t, original, c.Writer)
}

func TestResponsesPreHeaderKeepalive_EarlyAndLateErrors(t *testing.T) {
	for _, committed := range []bool{false, true} {
		for _, writer := range []string{"local", "passthrough", "deterministic400", "anthropic_retry", "chat_retry", "opencode_retry"} {
			t.Run(writer+map[bool]string{false: "/before_ping", true: "/after_ping"}[committed], func(t *testing.T) {
				c, rec := newPassthroughKeepaliveTestContext(t)
				stop := StartOpenAIResponsesSSEKeepalive(c, true, time.Hour)
				defer stop()
				if committed {
					value, _ := c.Get(openAICompactSSEKeepaliveKey)
					require.True(t, value.(*openAICompactSSEKeepalive).beat())
				}
				expectedMessage := "invalid input"
				switch writer {
				case "anthropic_retry":
					writeResponsesError(c, http.StatusBadRequest, "invalid_request_error", "invalid input")
				case "chat_retry":
					writeOpenAIResponsesFallbackError(c, http.StatusBadRequest, "invalid_request_error", "invalid input")
				case "opencode_retry":
					expectedMessage = "gemini-test"
					_ = writeOpenCodeUnsupportedModelError(c, false, "gemini-test")
				case "local":
					writeOpenAIJSONError(c, http.StatusBadRequest, gin.H{"error": gin.H{"type": "invalid_request_error", "message": "invalid input"}})
				case "passthrough":
					writeOpenAIPassthroughErrorEnvelope(c, http.StatusBadRequest, nil, "invalid input")
				case "deterministic400":
					writeOpenAIUpstreamClientError(c, http.StatusBadRequest, []byte(`{"error":{"code":"invalid_input","param":"input"}}`), "invalid input")
				}
				if !committed {
					require.Equal(t, http.StatusBadRequest, rec.Code)
					require.Contains(t, gjson.GetBytes(rec.Body.Bytes(), "error.message").String(), expectedMessage)
					require.NotContains(t, rec.Body.String(), "response.failed")
					return
				}
				require.Equal(t, http.StatusOK, rec.Code)
				require.Equal(t, "text/event-stream", rec.Result().Header.Get("Content-Type"))
				events := parseCompactBridgeSSE(t, stripKeepaliveComments(rec.Body.String()))
				require.Len(t, events, 1)
				require.Equal(t, "response.failed", events[0][0])
				require.Contains(t, gjson.Get(events[0][1], "response.error.message").String(), expectedMessage)
				require.False(t, gjson.Get(events[0][1], "response.usage").Exists(), "heartbeats and failures do not invent usage")
				require.NotContains(t, rec.Body.String(), "response.completed")
				streamErr, ok := GetOpsStreamError(c)
				require.True(t, ok)
				require.Equal(t, http.StatusBadRequest, streamErr.IntendedStatus)
			})
		}
	}
}

func TestResponsesPreHeaderKeepalive_NonstreamAndDisabledUntouched(t *testing.T) {
	for _, stream := range []bool{false, true} {
		c, rec := newPassthroughKeepaliveTestContext(t)
		original := c.Writer
		interval := time.Duration(0)
		if !stream {
			interval = keepaliveTestInterval
		}
		stop := StartOpenAIResponsesSSEKeepalive(c, stream, interval)
		stop()
		require.Same(t, original, c.Writer)
		require.False(t, c.Writer.Written())
		require.Empty(t, rec.Body.String())
		require.False(t, StopOpenAICompactSSEKeepaliveCommitted(c))
	}
}

// A real downstream http.Client must receive headers while the real upstream
// server is still withholding every header. The control has the exact timeout
// reported by the user; the streaming path then uses the actual Responses
// parser after the delayed upstream is released.
func TestResponsesPreHeaderKeepalive_HTTPResponseHeaderTimeout(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(map[bool]string{false: "nonstream_original_timeout", true: "stream_survives"}[stream], func(t *testing.T) {
			gate := make(chan struct{})
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case <-gate:
				case <-r.Context().Done():
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_upstream\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":3,\"output_tokens\":2,\"total_tokens\":5}}}\n\n")
			}))
			defer upstream.Close()
			forwardDone := make(chan error, 1)
			router := gin.New()
			router.POST("/v1/responses", func(c *gin.Context) {
				cfg := rawChatCompletionsTestConfig()
				cfg.Gateway.StreamKeepaliveInterval = 1
				svc := &OpenAIGatewayService{cfg: cfg, httpUpstream: &responsesKeepaliveHTTPUpstream{client: upstream.Client()}}
				account := &Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Credentials: map[string]any{
					"api_key": "test-key", "base_url": upstream.URL, "api_protocol": APIProtocolResponses,
				}}
				body := []byte(`{"model":"gpt-5.4","input":"hello","stream":` + map[bool]string{false: "false", true: "true"}[stream] + `}`)
				_, err := svc.Forward(c.Request.Context(), c, account, body)
				forwardDone <- err
			})
			downstream := httptest.NewServer(router)
			defer downstream.Close()
			transport := &http.Transport{ResponseHeaderTimeout: 2 * time.Second}
			defer transport.CloseIdleConnections()
			client := &http.Client{Transport: transport}
			resp, err := client.Post(downstream.URL+"/v1/responses", "application/json", strings.NewReader(`{"stream":true}`))
			if !stream {
				require.ErrorContains(t, err, "timeout awaiting response headers")
				close(gate)
				return
			}
			require.NoError(t, err, "keepalive must deliver headers before the still-blocked upstream")
			require.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))
			close(gate)
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			require.NoError(t, <-forwardDone)
			require.Contains(t, string(body), ": keepalive\n\n")
			require.Contains(t, string(body), "response.output_text.delta")
			require.Contains(t, string(body), "resp_upstream")
			require.Contains(t, string(body), `"input_tokens":3`)
			require.NotContains(t, string(body), "compaction")
		})
	}
}

// Keep the real network RoundTrip while using the gateway's normal interface.
type responsesKeepaliveHTTPUpstream struct {
	HTTPUpstream
	client *http.Client
}

func (u *responsesKeepaliveHTTPUpstream) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	return u.client.Do(req)
}
