package service

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

// StartOpenAIResponsesSSEKeepalive covers the otherwise silent wait before
// ordinary Responses upstream headers arrive. Call only after local admission;
// non-streaming requests must retain their HTTP status and JSON wire format.
func StartOpenAIResponsesSSEKeepalive(c *gin.Context, stream bool, interval time.Duration) func() {
	if !stream {
		return func() {}
	}
	return startOpenAISSEKeepalive(c, interval)
}

// writeOpenAICommittedSSEError never commits a successful response on its own.
// After a heartbeat has committed SSE, a late HTTP error must instead terminate
// that stream. Before the first heartbeat the original JSON/status path wins.
func writeOpenAICommittedSSEError(c *gin.Context, status int, body []byte) bool {
	if c == nil || c.Writer == nil || status < 400 {
		return false
	}
	committed := StopOpenAICompactSSEKeepaliveCommitted(c)
	if !committed && c.Writer.Written() {
		committed = strings.HasPrefix(c.Writer.Header().Get("Content-Type"), "text/event-stream")
	}
	if !committed {
		return false
	}
	errType := strings.TrimSpace(gjson.GetBytes(body, "error.code").String())
	if errType == "" {
		errType = strings.TrimSpace(gjson.GetBytes(body, "error.type").String())
	}
	if errType == "" {
		errType = "upstream_error"
	}
	message := strings.TrimSpace(extractUpstreamErrorMessage(body))
	if message == "" {
		message = "Upstream request failed"
	}
	MarkResponseCommitted(c)
	writeOpenAICompactSSEFailureMessage(c, status, errType, message)
	return true
}

func writeOpenAIJSONError(c *gin.Context, status int, payload any) {
	body, err := json.Marshal(payload)
	if err == nil && writeOpenAICommittedSSEError(c, status, body) {
		return
	}
	// A streaming parser may have staged SSE headers without flushing them.
	// Fast failures still need a real JSON response with their original status.
	if !c.Writer.Written() && strings.HasPrefix(c.Writer.Header().Get("Content-Type"), "text/event-stream") {
		c.Writer.Header().Del("Content-Type")
	}
	c.JSON(status, payload)
}
