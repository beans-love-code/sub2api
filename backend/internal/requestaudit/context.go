package requestaudit

import (
	"context"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/gin-gonic/gin"
)

const (
	ProtocolOpenAI    = "openai"
	ProtocolAnthropic = "anthropic"
	ProtocolGemini    = "gemini"
)

// RouteMetadata is the handler-facing portion of an audit route snapshot.
// Endpoint may be left empty to derive it from the concrete request path.
type RouteMetadata struct {
	Protocol       string
	Endpoint       string
	RequestedModel string
	UpstreamModel  string
	IsStream       bool
}

// GatewayMetadata combines durable request metadata, authenticated identity
// and normalized route information.
type GatewayMetadata struct {
	Metadata MetadataV2
	Identity IdentityV2
	Route    RouteV2
}

// GatewayMetadataFromContext reads only trusted server-side context values.
// Missing authentication or optional request values produce zero values and
// never panic, which is important for error responses and unit-test contexts.
func GatewayMetadataFromContext(c *gin.Context, route RouteMetadata) GatewayMetadata {
	result := GatewayMetadata{}
	if c == nil {
		return result
	}

	if c.Request != nil {
		if requestID, ok := c.Request.Context().Value(ctxkey.RequestID).(string); ok {
			result.Metadata.RequestID = strings.TrimSpace(requestID)
		}
		if result.Metadata.RequestID == "" {
			result.Metadata.RequestID = strings.TrimSpace(c.GetHeader("X-Request-ID"))
		}
	}
	result.Metadata.SessionID, result.Metadata.SessionSource = sessionMetadataFromContext(c)
	if c.Request != nil {
		if userID, ok := c.Request.Context().Value(ctxkey.UserID).(int64); ok {
			result.Identity.UserID = userID
		}
		if apiKeyID, ok := c.Request.Context().Value(ctxkey.APIKeyID).(int64); ok {
			result.Identity.APIKeyID = apiKeyID
		}
		if groupID, ok := c.Request.Context().Value(ctxkey.GroupID).(int64); ok {
			result.Identity.GroupID = groupID
		}
	}

	endpoint := strings.TrimSpace(route.Endpoint)
	if endpoint == "" && c.Request != nil && c.Request.URL != nil {
		endpoint = normalizeAuditEndpoint(c.Request.URL.Path)
	} else {
		endpoint = normalizeAuditEndpoint(endpoint)
	}
	protocol := strings.ToLower(strings.TrimSpace(route.Protocol))
	if protocol == "" {
		switch endpoint {
		case "/v1/messages":
			protocol = ProtocolAnthropic
		case "/v1beta/models":
			protocol = ProtocolGemini
		default:
			protocol = ProtocolOpenAI
		}
	}
	requestedModel := strings.TrimSpace(route.RequestedModel)
	upstreamModel := strings.TrimSpace(route.UpstreamModel)
	if c.Request != nil {
		if publicModel, ok := c.Request.Context().Value(ctxkey.RequestedPublicModel).(string); ok && strings.TrimSpace(publicModel) != "" {
			requestedModel = publicModel
		}
		if resolvedModel, ok := c.Request.Context().Value(ctxkey.ResolvedUpstreamModel).(string); ok && strings.TrimSpace(resolvedModel) != "" {
			upstreamModel = resolvedModel
		}
	}
	result.Route = RouteV2{
		Protocol:       protocol,
		Endpoint:       endpoint,
		RequestedModel: strings.TrimSpace(requestedModel),
		UpstreamModel:  strings.TrimSpace(upstreamModel),
		IsStream:       route.IsStream,
	}
	return result
}

// SetRouteMetadata writes a complete route snapshot while retaining the
// recorder's previously captured request ID and created-at timestamp.
func SetRouteMetadata(c *gin.Context, route RouteMetadata) error {
	recorder := FromContext(c)
	if recorder == nil {
		return nil
	}
	metadata := GatewayMetadataFromContext(c, route)
	snapshot := recorder.MetadataSnapshot()
	if metadata.Metadata.RequestID == "" {
		metadata.Metadata.RequestID = snapshot.Metadata.RequestID
	}
	if metadata.Metadata.CreatedAt.IsZero() {
		metadata.Metadata.CreatedAt = snapshot.Metadata.CreatedAt
	}
	metadata.Metadata.NodeID = snapshot.Metadata.NodeID
	metadata.Metadata.NodeName = snapshot.Metadata.NodeName
	metadata.Metadata.NodeIP = snapshot.Metadata.NodeIP
	if metadata.Metadata.SessionID == "" {
		metadata.Metadata.SessionID = snapshot.Metadata.SessionID
		metadata.Metadata.SessionSource = snapshot.Metadata.SessionSource
	}
	if identityIsZero(metadata.Identity) && !identityIsZero(snapshot.Identity) {
		metadata.Identity = snapshot.Identity
	}
	if metadata.Route.UpstreamModel == "" {
		metadata.Route.UpstreamModel = snapshot.Route.UpstreamModel
	}
	return recorder.SetMetadata(metadata.Metadata, metadata.Identity, metadata.Route)
}

// SetIdentity updates the authenticated identity associated with the current
// recorder without requiring handlers to know the spool frame format.
func SetIdentity(c *gin.Context, value interface{}, values ...int64) error {
	identity := IdentityV2{}
	switch typed := value.(type) {
	case IdentityV2:
		identity = typed
	case int:
		if len(values) >= 2 {
			identity = IdentityV2{UserID: int64(typed), APIKeyID: values[0], GroupID: values[1]}
		}
	case int64:
		if len(values) >= 2 {
			identity = IdentityV2{UserID: typed, APIKeyID: values[0], GroupID: values[1]}
		}
	}
	if recorder := FromContext(c); recorder != nil {
		return recorder.SetIdentity(identity)
	}
	return nil
}

// SetUsage appends usage information to the current recorder.
func SetUsage(c *gin.Context, usage UsageV2) error {
	if recorder := FromContext(c); recorder != nil {
		return recorder.SetUsage(usage)
	}
	return nil
}

// SetAccount appends a selected-account marker to the current recorder.
func SetAccount(c *gin.Context, accountID int64) error {
	if recorder := FromContext(c); recorder != nil {
		return recorder.SetAccount(accountID)
	}
	return nil
}

// SetSessionID records an explicitly resolved client session identifier.
func SetSessionID(c *gin.Context, sessionID string) error {
	if recorder := FromContext(c); recorder != nil {
		sessionID = normalizeAuditIdentifier(sessionID)
		if sessionID == "" {
			return nil
		}
		snapshot := recorder.MetadataSnapshot()
		snapshot.Metadata.SessionID = sessionID
		snapshot.Metadata.SessionSource = "explicit"
		return recorder.SetMetadata(snapshot.Metadata, snapshot.Identity, snapshot.Route)
	}
	return nil
}

// RequestIDFromContext exposes the server-generated request ID for service
// hooks that receive context.Context rather than gin.Context.
func RequestIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	value, _ := ctx.Value(ctxkey.RequestID).(string)
	return strings.TrimSpace(value)
}

func normalizeAuditEndpoint(path string) string {
	path = strings.TrimSpace(path)
	path = strings.TrimRight(path, "/")
	if path == "" {
		return ""
	}
	if strings.Contains(path, "/v1beta/models/") {
		return "/v1beta/models"
	}
	for _, endpoint := range []string{"/v1/messages", "/v1/chat/completions"} {
		if strings.Contains(path, endpoint) {
			return endpoint
		}
	}
	if strings.Contains(path, "/v1/responses/compact") || strings.HasSuffix(path, "/responses/compact") {
		return "/v1/responses/compact"
	}
	if strings.Contains(path, "/v1/responses") || strings.HasSuffix(path, "/responses") {
		return "/v1/responses"
	}
	return path
}

func sessionMetadataFromContext(c *gin.Context) (string, string) {
	if c == nil {
		return "", ""
	}
	for _, header := range []string{
		"session_id", "conversation_id", "x-session-affinity", "x-session-id",
		"x-opencode-session", "x-conversation-id", "x-thread-id", "x-claude-code-session-id",
		"session-id",
	} {
		if value := normalizeAuditIdentifier(c.GetHeader(header)); value != "" {
			return value, "header:" + strings.ToLower(header)
		}
	}
	return "", ""
}

func identityIsZero(identity IdentityV2) bool {
	return identity.UserID == 0 && identity.APIKeyID == 0 && identity.GroupID == 0
}
