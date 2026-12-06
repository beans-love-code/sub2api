package routes

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/handler"
	adminhandler "github.com/Wei-Shaw/sub2api/internal/handler/admin"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestBaiduNetdiskAdminRoutesAreRegistered(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	handlers := &handler.Handlers{Admin: &handler.AdminHandlers{
		BaiduNetdisk: adminhandler.NewBaiduNetdiskHandler(nil, nil, nil, nil),
	}}
	stepUp := middleware.StepUpAuthMiddleware(func(c *gin.Context) { c.Next() })
	registerBaiduNetdiskRoutes(router.Group("/api/v1/admin"), handlers, stepUp)

	actual := make(map[string]struct{})
	for _, route := range router.Routes() {
		actual[route.Method+" "+route.Path] = struct{}{}
	}
	for _, route := range []string{
		"GET /api/v1/admin/baidu-netdisk/accounts",
		"POST /api/v1/admin/baidu-netdisk/accounts",
		"GET /api/v1/admin/baidu-netdisk/accounts/:id",
		"PUT /api/v1/admin/baidu-netdisk/accounts/:id",
		"PUT /api/v1/admin/baidu-netdisk/accounts/:id/config",
		"POST /api/v1/admin/baidu-netdisk/auth/start",
		"POST /api/v1/admin/baidu-netdisk/auth/complete",
		"PUT /api/v1/admin/baidu-netdisk/accounts/:id/enabled",
		"PUT /api/v1/admin/baidu-netdisk/accounts/:id/remote-root",
		"GET /api/v1/admin/baidu-netdisk/model-groups",
		"POST /api/v1/admin/baidu-netdisk/model-groups",
		"PUT /api/v1/admin/baidu-netdisk/model-groups/:id",
		"DELETE /api/v1/admin/baidu-netdisk/model-groups/:id",
		"POST /api/v1/admin/baidu-netdisk/scan",
		"GET /api/v1/admin/baidu-netdisk/routing/unmatched",
		"POST /api/v1/admin/baidu-netdisk/routing/retry",
		"GET /api/v1/admin/baidu-netdisk/summary",
		"GET /api/v1/admin/baidu-netdisk/jobs",
		"POST /api/v1/admin/baidu-netdisk/jobs/:id/retry",
		"GET /api/v1/admin/baidu-netdisk/runtime-settings",
		"PUT /api/v1/admin/baidu-netdisk/runtime-settings",
		"POST /api/v1/admin/baidu-netdisk/upload-rounds",
		"GET /api/v1/admin/baidu-netdisk/upload-rounds/active",
		"GET /api/v1/admin/baidu-netdisk/upload-rounds/:id",
		"GET /api/v1/admin/baidu-netdisk/upload-status",
	} {
		_, ok := actual[route]
		require.True(t, ok, "%s should be registered", route)
	}
}

func TestBaiduNetdiskRoutingRetryPassesThroughStepUp(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	handlers := &handler.Handlers{Admin: &handler.AdminHandlers{
		BaiduNetdisk: adminhandler.NewBaiduNetdiskHandler(nil, nil, nil, nil),
	}}
	stepUpCalls := 0
	stepUp := middleware.StepUpAuthMiddleware(func(c *gin.Context) {
		stepUpCalls++
		c.AbortWithStatus(http.StatusTeapot)
	})
	registerBaiduNetdiskRoutes(router.Group("/api/v1/admin"), handlers, stepUp)

	getRecorder := httptest.NewRecorder()
	getRequest := httptest.NewRequest(http.MethodGet, "/api/v1/admin/baidu-netdisk/routing/unmatched", nil)
	router.ServeHTTP(getRecorder, getRequest)
	require.Equal(t, http.StatusInternalServerError, getRecorder.Code)
	require.Equal(t, 0, stepUpCalls, "GET unmatched counts must not require step-up")

	postRecorder := httptest.NewRecorder()
	postRequest := httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/routing/retry", strings.NewReader(`{"models":[],"limit":10}`))
	postRequest.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(postRecorder, postRequest)
	require.Equal(t, http.StatusTeapot, postRecorder.Code)
	require.Equal(t, 1, stepUpCalls, "POST retry must pass through step-up")
}

func TestBaiduNetdiskConfigAndRoundWritesPassThroughStepUp(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	handlers := &handler.Handlers{Admin: &handler.AdminHandlers{BaiduNetdisk: adminhandler.NewBaiduNetdiskHandler(nil, nil, nil, nil)}}
	stepUpCalls := 0
	stepUp := middleware.StepUpAuthMiddleware(func(c *gin.Context) {
		stepUpCalls++
		c.AbortWithStatus(http.StatusTeapot)
	})
	registerBaiduNetdiskRoutes(router.Group("/api/v1/admin"), handlers, stepUp)

	for _, request := range []struct{ method, path string }{
		{http.MethodPost, "/api/v1/admin/baidu-netdisk/accounts"},
		{http.MethodPut, "/api/v1/admin/baidu-netdisk/runtime-settings"},
		{http.MethodPost, "/api/v1/admin/baidu-netdisk/upload-rounds"},
	} {
		recorder := httptest.NewRecorder()
		req := httptest.NewRequest(request.method, request.path, strings.NewReader(`{}`))
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(recorder, req)
		require.Equal(t, http.StatusTeapot, recorder.Code, request.path)
	}
	require.Equal(t, 3, stepUpCalls)
}
