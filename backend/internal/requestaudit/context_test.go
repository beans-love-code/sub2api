package requestaudit

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestAuditContextSetsIdentityAndRouteMetadataFrames(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(nil)
	c.Request = httptest.NewRequest("POST", "/antigravity/v1/messages?unused=1", nil)
	c.Request.Header.Set("session-id", "client-session-1")
	c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), ctxkey.RequestID, "request-ctx-1"))
	c.Set("_gateway_inbound_endpoint", "/v1/messages")
	fake := &recordingSpool{}
	recorder, err := NewRecorder(RecorderOptions{RequestID: "request-ctx-1", Spool: fake})
	require.NoError(t, err)
	c.Set(recorderGinContextKey, recorder)

	require.NoError(t, SetIdentity(c, IdentityV2{UserID: 7, APIKeyID: 9, GroupID: 11}))
	require.NoError(t, SetRouteMetadata(c, RouteMetadata{
		Protocol:       "anthropic",
		RequestedModel: "claude-sonnet-4",
		IsStream:       true,
	}))

	var identity IdentityV2
	var route RouteV2
	var session string
	var sessionSource string
	for _, frame := range fake.framesOf(spoolFrameMetadata) {
		var patch struct {
			Identity      *IdentityV2 `json:"identity"`
			Route         *RouteV2    `json:"route"`
			SessionID     string      `json:"session_id"`
			SessionSource string      `json:"session_source"`
		}
		require.NoError(t, json.Unmarshal(frame.Payload, &patch))
		if patch.Identity != nil {
			identity = *patch.Identity
		}
		if patch.Route != nil {
			route = *patch.Route
		}
		if patch.SessionID != "" {
			session = patch.SessionID
			sessionSource = patch.SessionSource
		}
	}
	require.Equal(t, IdentityV2{UserID: 7, APIKeyID: 9, GroupID: 11}, identity)
	require.Equal(t, RouteV2{
		Protocol:       "anthropic",
		Endpoint:       "/v1/messages",
		RequestedModel: "claude-sonnet-4",
		IsStream:       true,
	}, route)
	require.Equal(t, "client-session-1", session)
	require.Equal(t, "header:session-id", sessionSource)
}

func TestAuditContextSetRouteMetadataUsesResolvedUpstreamModel(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(nil)
	c.Request = httptest.NewRequest("POST", "/v1/responses", nil)
	c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), ctxkey.ResolvedUpstreamModel, "gpt-5-mini"))
	fake := &recordingSpool{}
	recorder, err := NewRecorder(RecorderOptions{RequestID: "route-1", Spool: fake})
	require.NoError(t, err)
	c.Set(recorderGinContextKey, recorder)

	require.NoError(t, SetRouteMetadata(c, RouteMetadata{
		Protocol:       "openai",
		RequestedModel: "gpt-5",
	}))

	var patch struct {
		Route RouteV2 `json:"route"`
	}
	frames := fake.framesOf(spoolFrameMetadata)
	require.NotEmpty(t, frames)
	require.NoError(t, json.Unmarshal(frames[len(frames)-1].Payload, &patch))
	require.Equal(t, "gpt-5-mini", patch.Route.UpstreamModel)
	require.Equal(t, "/v1/responses", patch.Route.Endpoint)
}

func TestGatewayMetadataFromContextPreservesCompositePublicAndResolvedModels(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(nil)
	c.Request = httptest.NewRequest("POST", "/responses", nil)
	ctx := context.WithValue(c.Request.Context(), ctxkey.RequestedPublicModel, "public-gpt")
	ctx = context.WithValue(ctx, ctxkey.ResolvedUpstreamModel, "upstream-gpt")
	c.Request = c.Request.WithContext(ctx)

	metadata := GatewayMetadataFromContext(c, RouteMetadata{
		Protocol:       ProtocolOpenAI,
		RequestedModel: "rewritten-upstream-model",
		UpstreamModel:  "handler-upstream-model",
	})

	require.Equal(t, "public-gpt", metadata.Route.RequestedModel)
	require.Equal(t, "upstream-gpt", metadata.Route.UpstreamModel)
}

func TestAuditContextExtractsAuthenticatedContextKeysWithoutPanic(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(nil)
	c.Request = httptest.NewRequest("POST", "/openai/v1/responses/compact/", nil)
	c.Request.Header.Set("x-session-id", "safe-session")
	ctx := c.Request.Context()
	ctx = context.WithValue(ctx, ctxkey.RequestID, "request-key-1")
	ctx = context.WithValue(ctx, ctxkey.UserID, int64(7))
	ctx = context.WithValue(ctx, ctxkey.APIKeyID, int64(9))
	ctx = context.WithValue(ctx, ctxkey.GroupID, int64(11))
	c.Request = c.Request.WithContext(ctx)

	metadata := GatewayMetadataFromContext(c, RouteMetadata{
		Protocol:       ProtocolOpenAI,
		RequestedModel: "gpt-5",
		IsStream:       false,
	})
	require.Equal(t, "request-key-1", metadata.Metadata.RequestID)
	require.Equal(t, "safe-session", metadata.Metadata.SessionID)
	require.Equal(t, "header:x-session-id", metadata.Metadata.SessionSource)
	require.Equal(t, IdentityV2{UserID: 7, APIKeyID: 9, GroupID: 11}, metadata.Identity)
	require.Equal(t, RouteV2{
		Protocol:       ProtocolOpenAI,
		Endpoint:       "/v1/responses/compact",
		RequestedModel: "gpt-5",
	}, metadata.Route)
}

func TestAuditContextSetUsageAndAccountFrames(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(nil)
	c.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
	fake := &recordingSpool{}
	recorder, err := NewRecorder(RecorderOptions{RequestID: "usage-1", Spool: fake})
	require.NoError(t, err)
	c.Set(recorderGinContextKey, recorder)

	require.NoError(t, SetUsage(c, UsageV2{InputTokens: 12, OutputTokens: 5, TotalTokens: 17}))
	require.NoError(t, SetAccount(c, 42))

	var usage UsageV2
	require.NoError(t, json.Unmarshal(fake.payloadFor(spoolFrameUsage), &usage))
	require.Equal(t, UsageV2{InputTokens: 12, OutputTokens: 5, TotalTokens: 17}, usage)
	var attempt UpstreamAttemptV2
	require.NoError(t, json.Unmarshal(fake.payloadFor(spoolFrameUpstreamAttemptStart), &attempt))
	require.Equal(t, 1, attempt.Attempt)
	require.Equal(t, int64(42), attempt.AccountID)
}

func TestAuditContextOptionalValuesNeverPanic(t *testing.T) {
	gin.SetMode(gin.TestMode)
	require.NotPanics(t, func() {
		_ = SetIdentity(nil, IdentityV2{})
		_ = SetRouteMetadata(nil, RouteMetadata{})
		_ = SetUsage(nil, UsageV2{})
		_ = SetAccount(nil, 0)
	})

	c, _ := gin.CreateTestContext(nil)
	c.Request = httptest.NewRequest("POST", "/v1/messages", nil)
	require.NotPanics(t, func() {
		require.NoError(t, SetIdentity(c, IdentityV2{}))
		require.NoError(t, SetRouteMetadata(c, RouteMetadata{Protocol: "anthropic"}))
		require.NoError(t, SetUsage(c, UsageV2{}))
		require.NoError(t, SetAccount(c, 0))
	})
}

func TestAuditContextRejectsInvalidSessionMetadata(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for name, value := range map[string]string{
		"invalid UTF-8":   string([]byte{0xff, 'x'}),
		"ASCII control":   "session\x00value",
		"leading control": "\tvalid-session",
		"Unicode control": "session\u0085value",
		"too long":        strings.Repeat("界", maxSessionIdentifierRunes+1),
	} {
		t.Run(name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(nil)
			c.Request = httptest.NewRequest("POST", "/v1/responses", nil)
			c.Request.Header["Session-Id"] = []string{value}

			metadata := GatewayMetadataFromContext(c, RouteMetadata{Protocol: ProtocolOpenAI})
			require.Empty(t, metadata.Metadata.SessionID)
			require.Empty(t, metadata.Metadata.SessionSource)
		})
	}
}

func TestAuditContextSetRouteMetadataPreservesResolvedUpstreamModel(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(nil)
	c.Request = httptest.NewRequest("POST", "/v1/responses", nil)
	fake := &recordingSpool{}
	recorder, err := NewRecorder(RecorderOptions{RequestID: "req-preserve-upstream", Spool: fake})
	require.NoError(t, err)
	c.Set(recorderGinContextKey, recorder)
	require.NoError(t, recorder.SetUpstreamModel("gpt-5-mini"))

	require.NoError(t, SetRouteMetadata(c, RouteMetadata{
		Protocol:       ProtocolOpenAI,
		Endpoint:       "/v1/responses",
		RequestedModel: "gpt-5",
	}))

	snapshot := recorder.MetadataSnapshot()
	require.Equal(t, "gpt-5-mini", snapshot.Route.UpstreamModel)
}

func (s *recordingSpool) framesOf(frameType spoolFrameType) []spoolFrame {
	s.mu.Lock()
	defer s.mu.Unlock()
	frames := make([]spoolFrame, 0)
	for _, frame := range s.frames {
		if frame.Type == frameType {
			frames = append(frames, spoolFrame{Type: frame.Type, Payload: append([]byte(nil), frame.Payload...)})
		}
	}
	return frames
}
