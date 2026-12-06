package middleware

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestDeriveAuditAction(t *testing.T) {
	cases := []struct {
		method string
		path   string
		want   string
	}{
		{"PUT", "/api/v1/admin/accounts/:id", "admin.accounts.update"},
		{"POST", "/api/v1/admin/accounts", "admin.accounts.create"},
		{"DELETE", "/api/v1/admin/backups/:id", "admin.backups.delete"},
		{"GET", "/api/v1/admin/users/:id/api-keys", "admin.users.api_keys.read"},
		{"POST", "/api/v1/admin/redeem-codes/batch", "admin.redeem_codes.batch.create"},
	}
	for _, tc := range cases {
		if got := deriveAuditAction(tc.method, tc.path); got != tc.want {
			t.Fatalf("deriveAuditAction(%q, %q) = %q, want %q", tc.method, tc.path, got, tc.want)
		}
	}
}

type auditCaptureRepository struct {
	mu   sync.Mutex
	logs []*service.AuditLog
}

func (r *auditCaptureRepository) BatchInsert(_ context.Context, logs []*service.AuditLog) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logs = append(r.logs, logs...)
	return int64(len(logs)), nil
}
func (r *auditCaptureRepository) Insert(_ context.Context, log *service.AuditLog) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logs = append(r.logs, log)
	return nil
}
func (r *auditCaptureRepository) List(context.Context, *service.AuditLogFilter) (*service.AuditLogList, error) {
	return &service.AuditLogList{}, nil
}
func (r *auditCaptureRepository) GetByID(context.Context, int64) (*service.AuditLog, error) {
	return nil, service.ErrAuditLogNotFound
}
func (r *auditCaptureRepository) Count(context.Context) (int64, error) { return 0, nil }
func (r *auditCaptureRepository) TruncateAll(context.Context) error    { return nil }
func (r *auditCaptureRepository) DeleteBefore(context.Context, time.Time, int) (int64, error) {
	return 0, nil
}

func TestPromptAuditAdminOperationsUseOmittedBodiesAndAllowlistedDetails(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repository := &auditCaptureRepository{}
	auditService := service.NewAuditLogService(repository, nil)
	auditService.Start()

	router := gin.New()
	router.Use(func(c *gin.Context) {
		c.Set(string(ContextKeyUser), AuthSubject{UserID: 77})
		c.Set(string(ContextKeyUserRole), "admin")
		c.Next()
	})
	router.Use(gin.HandlerFunc(NewAuditLogMiddleware(auditService)))
	router.PUT("/api/v1/admin/prompt-audit/config", func(c *gin.Context) {
		SetAuditExtra(c, map[string]any{
			"result": "failed", "error_code": "prompt_audit_config_conflict", "config_version": int64(9),
			"token": "audit-canary-secret", "raw_prompt": "audit-canary-prompt", "nested": map[string]any{"unsafe": true},
		})
		c.JSON(http.StatusConflict, gin.H{"ok": false})
	})
	router.POST("/api/v1/admin/prompt-audit/endpoints/probe", func(c *gin.Context) {
		SetAuditExtra(c, map[string]any{
			"result": "success", "guard_endpoint_id": "guard-1", "http_status": 200,
			"latency_ms": 12, "token_applied": true,
		})
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	for _, request := range []*http.Request{
		httptest.NewRequest(http.MethodPut, "/api/v1/admin/prompt-audit/config", bytes.NewBufferString(`{"expected_config_version":8,"token":"audit-canary-secret"}`)),
		httptest.NewRequest(http.MethodPost, "/api/v1/admin/prompt-audit/endpoints/probe", bytes.NewBufferString(`{"endpoint":{"token":"audit-canary-secret"}}`)),
	} {
		request.Header.Set("Content-Type", "application/json")
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, request)
	}
	auditService.Stop()

	repository.mu.Lock()
	logs := append([]*service.AuditLog(nil), repository.logs...)
	repository.mu.Unlock()
	require.Len(t, logs, 2)

	byAction := make(map[string]*service.AuditLog, len(logs))
	for _, entry := range logs {
		byAction[entry.Action] = entry
		require.Equal(t, "<credential-bearing body omitted>", entry.RequestBody)
		require.NotContains(t, entry.RequestBody, "audit-canary")
		require.NotContains(t, entry.Extra, "token")
		require.NotContains(t, entry.Extra, "raw_prompt")
		require.NotContains(t, entry.Extra, "nested")
	}

	config := byAction["admin.prompt_audit.config.update"]
	require.NotNil(t, config)
	require.Equal(t, http.StatusConflict, config.StatusCode)
	require.Equal(t, "failed", config.Extra["result"])
	require.Equal(t, "prompt_audit_config_conflict", config.Extra["error_code"])
	require.EqualValues(t, 9, config.Extra["config_version"])

	probe := byAction["admin.prompt_audit.endpoint.probe"]
	require.NotNil(t, probe)
	require.Equal(t, http.StatusOK, probe.StatusCode)
	require.Equal(t, "success", probe.Extra["result"])
	require.Equal(t, "guard-1", probe.Extra["guard_endpoint_id"])
	require.Equal(t, true, probe.Extra["token_applied"])
}

func TestPromptAuditMutationAuditRoutesHaveStableActionsAndOmitBodies(t *testing.T) {
	expected := map[string]string{
		"PUT /api/v1/admin/prompt-audit/config":                   "admin.prompt_audit.config.update",
		"POST /api/v1/admin/prompt-audit/endpoints/probe":         "admin.prompt_audit.endpoint.probe",
		"DELETE /api/v1/admin/prompt-audit/events/:id":            "admin.prompt_audit.event.delete",
		"POST /api/v1/admin/prompt-audit/events/batch-delete":     "admin.prompt_audit.events.batch_delete",
		"POST /api/v1/admin/prompt-audit/events/delete-preview":   "admin.prompt_audit.events.delete_preview",
		"POST /api/v1/admin/prompt-audit/events/delete-by-filter": "admin.prompt_audit.events.filter_delete",
	}
	for route, action := range expected {
		require.Equal(t, action, auditActionOverrides[route])
		_, omitted := auditBodyOmittedRoutes[route]
		require.Truef(t, omitted, "%s must not persist its credential or confirmation-bearing body", route)
	}
}

func TestRequestAuditSensitiveRoutesHaveStableActionsAndOmitBodies(t *testing.T) {
	expected := map[string]string{
		"PUT /api/v1/admin/request-audit/config":                  "admin.request_audit.config.update",
		"DELETE /api/v1/admin/request-audit/files/:id":            "admin.request_audit.file.delete",
		"POST /api/v1/admin/request-audit/delete":                 "admin.request_audit.files.delete",
		"POST /api/v1/admin/request-audit/files/delete-by-filter": "admin.request_audit.files.filter_delete",
		"POST /api/v1/admin/request-audit/reindex-local":          "admin.request_audit.reindex",
		"POST /api/v1/admin/request-audit/exports":                "admin.request_audit.export.create",
		"POST /api/v1/admin/request-audit/exports/:id/cancel":     "admin.request_audit.export.cancel",
		"POST /api/v1/admin/request-audit/exports/:id/retry":      "admin.request_audit.export.retry",
	}
	for route, action := range expected {
		require.Equal(t, action, auditActionOverrides[route])
		require.Contains(t, auditBodyOmittedRoutes, route)
	}
	require.Equal(t, "admin.request_audit.file.read", auditSensitiveReads["GET /api/v1/admin/request-audit/files/:id"])
	require.Equal(t, "admin.request_audit.export.download", auditSensitiveReads["GET /api/v1/admin/request-audit/exports/:id/chunks/:chunk/download"])
}

func TestBaiduNetdiskAuthorizationAuditOmitsCallbackBody(t *testing.T) {
	route := "POST /api/v1/admin/baidu-netdisk/auth/complete"
	require.Equal(t, "admin.baidu_netdisk.auth.complete", auditActionOverrides[route])
	require.Contains(t, auditBodyOmittedRoutes, route)
	for _, key := range []string{"account_id", "authorized", "model_group_id", "upload_job_id", "retired_job_id", "requeued_item_ids", "disposition", "allocated", "status"} {
		_, ok := auditExtraAllowedKeys[key]
		require.Truef(t, ok, "audit extra key %q should be allowlisted", key)
	}
}

func TestBaiduNetdiskConfigurationAndUploadRoundAuditContract(t *testing.T) {
	expected := map[string]string{
		"POST /api/v1/admin/baidu-netdisk/accounts":           "admin.baidu_netdisk.account.create",
		"PUT /api/v1/admin/baidu-netdisk/accounts/:id":        "admin.baidu_netdisk.account.config.update",
		"PUT /api/v1/admin/baidu-netdisk/accounts/:id/config": "admin.baidu_netdisk.account.config.update",
		"PUT /api/v1/admin/baidu-netdisk/runtime-settings":    "admin.baidu_netdisk.runtime_settings.update",
		"POST /api/v1/admin/baidu-netdisk/upload-rounds":      "admin.baidu_netdisk.upload_round.create",
	}
	for route, action := range expected {
		require.Equal(t, action, auditActionOverrides[route])
	}
	for _, key := range []string{"account_id", "config_version", "enabled", "round_id", "created"} {
		_, ok := auditExtraAllowedKeys[key]
		require.Truef(t, ok, "audit extra key %q should be allowlisted", key)
	}

	redacted := service.RedactAuditBody([]byte(`{"name":"primary","app_key":"app-key-canary","secret_key":"secret-key-canary","remote_root":"/apps/sub2api"}`), "application/json")
	require.NotContains(t, redacted, "app-key-canary")
	require.NotContains(t, redacted, "secret-key-canary")
	require.Contains(t, redacted, `"app_key":"***"`)
	require.Contains(t, redacted, `"secret_key":"***"`)
}

func TestBaiduNetdiskRoutingRetryAuditContract(t *testing.T) {
	route := "POST /api/v1/admin/baidu-netdisk/routing/retry"
	require.Equal(t, "admin.baidu_netdisk.routing.retry", auditActionOverrides[route])
	for _, key := range []string{"models", "requested_count", "filter_count", "filter_hash", "limit", "routed", "paused"} {
		_, ok := auditExtraAllowedKeys[key]
		require.Truef(t, ok, "audit extra key %q should be allowlisted", key)
	}
}

func TestBaiduNetdiskRoutingWarningAuditExtraKeepsSafeFlagAndDropsFailureDetail(t *testing.T) {
	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)

	SetAuditExtra(ctx, map[string]any{
		"routing_warning": true,
		"routing_error":   "postgres password=secret",
	})

	value, ok := ctx.Get(auditCtxKeyExtra)
	require.True(t, ok)
	extra, ok := value.(map[string]any)
	require.True(t, ok)
	require.Equal(t, true, extra["routing_warning"])
	require.NotContains(t, extra, "routing_error")
	require.NotContains(t, fmt.Sprint(extra), "password=secret")
}

func TestBaiduNetdiskRoutingRetryAuditRecordsActionAndExtras(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repository := &auditCaptureRepository{}
	auditService := service.NewAuditLogService(repository, nil)
	auditService.Start()

	router := gin.New()
	router.Use(func(c *gin.Context) {
		c.Set(string(ContextKeyUser), AuthSubject{UserID: 77})
		c.Set(string(ContextKeyUserRole), "admin")
		c.Next()
	})
	router.Use(gin.HandlerFunc(NewAuditLogMiddleware(auditService)))
	router.POST("/api/v1/admin/baidu-netdisk/routing/retry", func(c *gin.Context) {
		SetAuditExtra(c, map[string]any{
			"models":          "alpha,beta",
			"requested_count": 5,
			"filter_count":    2,
			"filter_hash":     "138bf4722f7ae17122c7282d0eb156499d349940e129bd4cdf27c8ffdcbb3d25",
			"limit":           25,
			"routed":          4,
			"paused":          2,
		})
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	request := httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/routing/retry",
		bytes.NewBufferString(`{"models":[" beta ","alpha","beta",""," alpha "],"limit":25}`))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code)
	auditService.Stop()

	repository.mu.Lock()
	logs := append([]*service.AuditLog(nil), repository.logs...)
	repository.mu.Unlock()
	require.Len(t, logs, 1)
	require.Equal(t, "admin.baidu_netdisk.routing.retry", logs[0].Action)
	require.Equal(t, "alpha,beta", logs[0].Extra["models"])
	require.EqualValues(t, 5, logs[0].Extra["requested_count"])
	require.EqualValues(t, 2, logs[0].Extra["filter_count"])
	require.Equal(t, "138bf4722f7ae17122c7282d0eb156499d349940e129bd4cdf27c8ffdcbb3d25", logs[0].Extra["filter_hash"])
	require.EqualValues(t, 25, logs[0].Extra["limit"])
	require.EqualValues(t, 4, logs[0].Extra["routed"])
	require.EqualValues(t, 2, logs[0].Extra["paused"])
}

func TestPasskeyLoginAuditUsesCanonicalLoginActionAndOmitsCredentialBody(t *testing.T) {
	route := "POST /api/v1/auth/passkey/login/finish"
	require.Equal(t, service.AuditActionLogin, auditActionOverrides[route])
	require.Contains(t, auditBodyOmittedRoutes, route)
}

// Ollama 会话保存的请求体整体就是浏览器 Cookie 明文，键级脱敏清单曾漏掉裸键
// "session"，必须走整体不入库路径，防止会话凭证长期留存在 audit_logs。
func TestOllamaCloudUsageSessionRouteOmitsAuditBody(t *testing.T) {
	gin.SetMode(gin.TestMode)
	require.Contains(t, auditBodyOmittedRoutes, "PUT /api/v1/admin/accounts/:id/ollama-cloud-usage/session")

	repository := &auditCaptureRepository{}
	auditService := service.NewAuditLogService(repository, nil)
	auditService.Start()

	router := gin.New()
	router.Use(func(c *gin.Context) {
		c.Set(string(ContextKeyUser), AuthSubject{UserID: 77})
		c.Set(string(ContextKeyUserRole), "admin")
		c.Next()
	})
	router.Use(gin.HandlerFunc(NewAuditLogMiddleware(auditService)))
	router.PUT("/api/v1/admin/accounts/:id/ollama-cloud-usage/session", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	request := httptest.NewRequest(http.MethodPut, "/api/v1/admin/accounts/7/ollama-cloud-usage/session",
		bytes.NewBufferString(`{"session":"wos-session=audit-canary-cookie; __Secure-authjs.session-token.0=audit-canary-shard"}`))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code)
	auditService.Stop()

	repository.mu.Lock()
	logs := append([]*service.AuditLog(nil), repository.logs...)
	repository.mu.Unlock()
	require.Len(t, logs, 1)
	require.Equal(t, "<credential-bearing body omitted>", logs[0].RequestBody)
	require.NotContains(t, logs[0].RequestBody, "audit-canary")
}

// MCP OAuth 是机器凭证：只读工具同样可以批量读取邮箱等数据，必须全部入审计并带上 grant。
func TestAuditRecordsEveryMCPOAuthReadWithGrant(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repository := &auditCaptureRepository{}
	auditService := service.NewAuditLogService(repository, nil)
	auditService.Start()

	for _, authMethod := range []string{service.AuditAuthMethodMCPOAuth, ""} {
		router := gin.New()
		router.Use(func(c *gin.Context) {
			c.Set(string(ContextKeyUser), AuthSubject{UserID: 77})
			c.Set(string(ContextKeyUserRole), service.RoleAdmin)
			if authMethod != "" {
				c.Set("auth_method", authMethod)
				SetAuditExtra(c, map[string]any{"mcp_grant_id": "grant-1", "mcp_tool": "admin_list_users"})
			}
			c.Next()
		})
		router.Use(gin.HandlerFunc(NewAuditLogMiddleware(auditService)))
		router.GET("/api/v1/admin/users", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"items": []any{}}) })
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/v1/admin/users?search=a", nil))
		require.Equal(t, http.StatusOK, recorder.Code)
	}
	auditService.Stop()

	repository.mu.Lock()
	logs := append([]*service.AuditLog(nil), repository.logs...)
	repository.mu.Unlock()
	require.Len(t, logs, 1, "browser reads stay outside the audit log")
	require.Equal(t, service.AuditAuthMethodMCPOAuth, logs[0].AuthMethod)
	require.Equal(t, "admin.users.read", logs[0].Action)
	require.Equal(t, "grant-1", logs[0].Extra["mcp_grant_id"])
	require.Equal(t, "admin_list_users", logs[0].Extra["mcp_tool"])
}
