package routes

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/handler"
	adminhandler "github.com/Wei-Shaw/sub2api/internal/handler/admin"
	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type requestAuditRouteSettingRepository struct {
	service.SettingRepository
	adminAPIKey string
}

func (r *requestAuditRouteSettingRepository) GetValue(_ context.Context, key string) (string, error) {
	if key == service.SettingKeyAdminAPIKey {
		return r.adminAPIKey, nil
	}
	return "", service.ErrSettingNotFound
}

type requestAuditRouteUserRepository struct {
	service.UserRepository
	admin *service.User
}

func (r *requestAuditRouteUserRepository) GetByID(_ context.Context, id int64) (*service.User, error) {
	if r.admin == nil || id != r.admin.ID {
		return nil, service.ErrUserNotFound
	}
	clone := *r.admin
	return &clone, nil
}

func (r *requestAuditRouteUserRepository) GetFirstAdmin(context.Context) (*service.User, error) {
	if r.admin == nil {
		return nil, service.ErrUserNotFound
	}
	clone := *r.admin
	return &clone, nil
}

func (r *requestAuditRouteUserRepository) GetUserAvatar(context.Context, int64) (*service.UserAvatar, error) {
	return nil, nil
}

type requestAuditRouteModelCatalog struct {
	calls int
}

func (c *requestAuditRouteModelCatalog) List(context.Context, []string) ([]service.RequestAuditModelGroup, error) {
	c.calls++
	return []service.RequestAuditModelGroup{}, nil
}

func TestRequestAuditRouteCoverage(t *testing.T) {
	for _, route := range []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/v1/messages"},
		{http.MethodPost, "/v1/chat/completions"},
		{http.MethodPost, "/v1/responses"},
		{http.MethodPost, "/responses/compact"},
		{http.MethodPost, "/backend-api/codex/responses"},
		{http.MethodPost, "/backend-api/codex/responses/compact"},
		{http.MethodPost, "/v1beta/models/gemini-2.5-pro:generateContent"},
		{http.MethodPost, "/v1beta/models/gemini-2.5-pro:streamGenerateContent"},
		{http.MethodPost, "/antigravity/v1/messages"},
		{http.MethodPost, "/antigravity/v1beta/models/gemini-2.5-pro:generateContent"},
	} {
		require.True(t, requestaudit.IsGenerationEndpoint(route.method, route.path), "%s %s should be audited", route.method, route.path)
	}

	for _, route := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/v1/responses"},
		{http.MethodGet, "/responses"},
		{http.MethodGet, "/backend-api/codex/responses"},
		{http.MethodPost, "/v1/messages/count_tokens"},
		{http.MethodPost, "/messages/count_tokens"},
		{http.MethodPost, "/antigravity/v1/messages/count_tokens"},
		{http.MethodGet, "/v1/models"},
		{http.MethodGet, "/v1/usage"},
		{http.MethodPost, "/v1/live"},
		{http.MethodPost, "/backend-api/codex/realtime/calls"},
		{http.MethodGet, "/realtime"},
		{http.MethodPost, "/v1/tts"},
		{http.MethodPost, "/stt"},
		{http.MethodPost, "/v1/custom-voices"},
		{http.MethodPost, "/v1/images/generations"},
		{http.MethodPost, "/images/edits"},
		{http.MethodPost, "/v1/images/generations/async"},
		{http.MethodPost, "/v1/images/batches"},
		{http.MethodPost, "/v1/videos"},
		{http.MethodPost, "/videos/extensions"},
		{http.MethodPost, "/v1/embeddings"},
		{http.MethodPost, "/embeddings"},
		{http.MethodPost, "/v1/alpha/search"},
		{http.MethodPost, "/web_search"},
		{http.MethodPost, "/x_search"},
		{http.MethodGet, "/v1beta/models"},
		{http.MethodPost, "/v1beta/models/gemini-2.5-pro:countTokens"},
		{http.MethodPost, "/v1beta/models/gemini-2.5-pro:batchGenerateContent"},
		{http.MethodGet, "/api/v1/admin/request-audit"},
	} {
		require.False(t, requestaudit.IsGenerationEndpoint(route.method, route.path), "%s %s should be excluded", route.method, route.path)
	}
}

func TestRequestAuditAdminRoutesAreRegistered(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	handlers := &handler.Handlers{Admin: &handler.AdminHandlers{
		RequestAudit: adminhandler.NewRequestAuditHandler(nil, nil, nil),
	}}
	stepUp := middleware.StepUpAuthMiddleware(func(c *gin.Context) { c.Next() })
	registerRequestAuditRoutes(router.Group("/api/v1/admin"), handlers, stepUp)

	actual := make(map[string]struct{})
	for _, route := range router.Routes() {
		actual[route.Method+" "+route.Path] = struct{}{}
	}
	for _, route := range []string{
		"GET /api/v1/admin/request-audit/config",
		"PUT /api/v1/admin/request-audit/config",
		"GET /api/v1/admin/request-audit/status",
		"GET /api/v1/admin/request-audit/processing-status",
		"GET /api/v1/admin/request-audit/models",
		"GET /api/v1/admin/request-audit/summary",
		"GET /api/v1/admin/request-audit/tree",
		"GET /api/v1/admin/request-audit/nodes",
		"GET /api/v1/admin/request-audit/files",
		"GET /api/v1/admin/request-audit/files/:id",
		"DELETE /api/v1/admin/request-audit/files/:id",
		"POST /api/v1/admin/request-audit/delete",
		"POST /api/v1/admin/request-audit/files/delete-by-filter",
		"POST /api/v1/admin/request-audit/delete-by-filter",
		"POST /api/v1/admin/request-audit/reindex-local",
		"POST /api/v1/admin/request-audit/exports",
		"GET /api/v1/admin/request-audit/exports/:id",
		"POST /api/v1/admin/request-audit/exports/:id/cancel",
		"POST /api/v1/admin/request-audit/exports/:id/retry",
		"GET /api/v1/admin/request-audit/exports/:id/chunks",
		"GET /api/v1/admin/request-audit/exports/:id/chunks/:chunk/download",
	} {
		_, ok := actual[route]
		require.True(t, ok, "%s should be registered", route)
	}
}

func TestRequestAuditAdminModelsUsesRealAdminAuthentication(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const adminAPIKey = "admin-route-test-key"
	admin := &service.User{
		ID:           2,
		Email:        "admin@example.com",
		Role:         service.RoleAdmin,
		Status:       service.StatusActive,
		TokenVersion: 3,
		Concurrency:  1,
	}
	cfg := &config.Config{JWT: config.JWTConfig{Secret: "request-audit-route-secret", ExpireHour: 1}}
	settingService := service.NewSettingService(&requestAuditRouteSettingRepository{adminAPIKey: adminAPIKey}, cfg)
	userService := service.NewUserService(&requestAuditRouteUserRepository{admin: admin}, nil, nil, nil)
	authService := service.NewAuthService(nil, nil, nil, nil, cfg, nil, nil, nil, nil, nil, nil, nil, nil)
	adminAuth := middleware.NewAdminAuthMiddleware(authService, userService, settingService, nil)
	auditLog := middleware.AuditLogMiddleware(func(c *gin.Context) { c.Next() })
	stepUp := middleware.StepUpAuthMiddleware(func(c *gin.Context) { c.Next() })

	catalog := &requestAuditRouteModelCatalog{}
	manager := requestaudit.NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		RootDir: t.TempDir(),
	}}, nil, nil)
	router := gin.New()
	handlers := &handler.Handlers{Admin: &handler.AdminHandlers{
		RequestAudit: adminhandler.NewRequestAuditHandler(manager, nil, catalog),
	}}
	RegisterAdminRoutes(router.Group("/api/v1"), handlers, adminAuth, auditLog, stepUp, nil, nil)

	t.Run("admin API key is rejected before catalog access", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "/api/v1/admin/request-audit/models", nil)
		request.Header.Set("x-api-key", adminAPIKey)

		router.ServeHTTP(recorder, request)

		require.Equal(t, http.StatusForbidden, recorder.Code)
		require.Zero(t, catalog.calls)
	})

	t.Run("non-root administrator JWT is allowed", func(t *testing.T) {
		token, err := authService.GenerateToken(context.Background(), admin)
		require.NoError(t, err)
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "/api/v1/admin/request-audit/models", nil)
		request.Header.Set("Authorization", "Bearer "+token)

		router.ServeHTTP(recorder, request)

		require.Equal(t, http.StatusOK, recorder.Code)
		require.Equal(t, 1, catalog.calls)
	})
}
