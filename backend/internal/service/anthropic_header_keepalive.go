package service

import (
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

const (
	anthropicHeaderKeepaliveKey        = "anthropic_header_keepalive"
	anthropicHeaderKeepaliveFirstDelay = 2 * time.Second
	anthropicKeepaliveFrame            = "event: ping\ndata: {\"type\":\"ping\"}\n\n"
)

// startAnthropicHeaderKeepalive gives a streaming Messages client a first
// HTTP response while the upstream transport is still waiting for headers.
// A short grace period preserves normal HTTP error statuses for fast failures.
func (s *GatewayService) startAnthropicHeaderKeepalive(c *gin.Context, stream bool) func() {
	if !stream || s.cfg == nil || s.cfg.Gateway.StreamKeepaliveInterval <= 0 || c == nil || c.Request == nil ||
		!strings.HasSuffix(strings.TrimRight(c.Request.URL.Path, "/"), "/messages") {
		return func() {}
	}
	interval := time.Duration(s.cfg.Gateway.StreamKeepaliveInterval) * time.Second
	c.Set(anthropicHeaderKeepaliveKey, true)
	return startSSEKeepalive(c, interval, min(interval, anthropicHeaderKeepaliveFirstDelay), anthropicKeepaliveFrame)
}

// AnthropicHeaderKeepaliveCommitted reports whether the Messages response has
// already been committed by the upstream-header heartbeat. This is used when
// a later failure must be encoded as an Anthropic SSE error.
func AnthropicHeaderKeepaliveCommitted(c *gin.Context) bool {
	return c != nil && c.GetBool(anthropicHeaderKeepaliveKey) && StopOpenAICompactSSEKeepaliveCommitted(c)
}

// AnthropicKeepaliveAdjustedWrittenSize returns the writer size excluding
// the upstream-header heartbeat, which does not prevent account failover.
func AnthropicKeepaliveAdjustedWrittenSize(c *gin.Context) int {
	if c.GetBool(anthropicHeaderKeepaliveKey) {
		return OpenAICompactKeepaliveAdjustedWrittenSize(c)
	}
	return c.Writer.Size()
}
