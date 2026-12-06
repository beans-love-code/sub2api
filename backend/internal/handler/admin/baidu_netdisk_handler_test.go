package admin

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

func TestBaiduNetdiskHandlerUnmatchedRoutingMethodsExist(t *testing.T) {
	handlerType := reflect.TypeOf((*BaiduNetdiskHandler)(nil))
	for _, name := range []string{"ListUnmatchedRouting", "RetryUnmatchedRouting", "CreateAccountConfig", "GetAccountConfig", "UpdateAccountConfig", "GetRuntimeSettings", "UpdateRuntimeSettings", "CreateUploadRound", "GetUploadRound", "GetUploadStatus"} {
		if _, ok := handlerType.MethodByName(name); !ok {
			t.Fatalf("BaiduNetdiskHandler.%s is missing", name)
		}
	}
}

type baiduHandlerConfigCipher struct{}

func (baiduHandlerConfigCipher) Encrypt(value string) (string, error) { return "cipher:" + value, nil }
func (baiduHandlerConfigCipher) Decrypt(value string) (string, error) {
	return strings.TrimPrefix(value, "cipher:"), nil
}

type baiduHandlerConfigAccountRepository struct {
	service.BaiduNetdiskAccountRepository
	nextID                  int64
	account                 service.BaiduNetdiskAccount
	lastSecretKeyCiphertext string
}

func (r *baiduHandlerConfigAccountRepository) Create(_ context.Context, name string) (service.BaiduNetdiskAccount, error) {
	r.account.ID = r.nextID
	r.account.Name = name
	r.account.Version = 1
	return r.account, nil
}
func (r *baiduHandlerConfigAccountRepository) Get(context.Context, int64) (service.BaiduNetdiskAccount, error) {
	return r.account, nil
}
func (r *baiduHandlerConfigAccountRepository) UpdateAccountConfig(_ context.Context, _ int64, input service.BaiduNetdiskAccountConfigUpdate, secret *string) (bool, error) {
	if input.Version != r.account.Version {
		return false, nil
	}
	r.account.Name = input.Name
	r.account.RedirectURI = input.RedirectURI
	r.account.RemoteRoot = input.RemoteRoot
	r.account.UploadConcurrency = input.UploadConcurrency
	r.account.PartSizeBytes = input.PartSizeBytes
	r.account.Version++
	if secret != nil {
		r.lastSecretKeyCiphertext = *secret
	}
	return true, nil
}

type baiduHandlerRuntimeSettings struct {
	settings service.BaiduNetdiskRuntimeSettings
	updated  bool
}

func (s *baiduHandlerRuntimeSettings) Snapshot(context.Context) (service.BaiduNetdiskRuntimeSettings, error) {
	return s.settings, nil
}
func (s *baiduHandlerRuntimeSettings) Update(_ context.Context, update service.BaiduNetdiskRuntimeSettingsUpdate) (service.BaiduNetdiskRuntimeSettings, error) {
	s.updated = true
	if update.AutoUploadEnabled != nil {
		s.settings.AutoUploadEnabled = *update.AutoUploadEnabled
	}
	return s.settings, nil
}

type baiduHandlerRoundReader struct {
	round service.BaiduNetdiskUploadRound
}

func (r *baiduHandlerRoundReader) Get(context.Context, int64) (service.BaiduNetdiskUploadRound, error) {
	return r.round, nil
}

type baiduHandlerController struct {
	round  service.BaiduNetdiskUploadRound
	status service.BaiduNetdiskUploadControllerStatus
	called bool
}

func (c *baiduHandlerController) StartManualRound(context.Context, int64) (service.BaiduNetdiskUploadRound, bool, error) {
	c.called = true
	return c.round, true, nil
}
func (c *baiduHandlerController) Status(context.Context) (service.BaiduNetdiskUploadControllerStatus, error) {
	return c.status, nil
}

func TestBaiduNetdiskHandlerAccountConfigRedactsSecretKeyAndSupportsUpdate(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repository := &baiduHandlerConfigAccountRepository{nextID: 10, account: service.BaiduNetdiskAccount{ID: 10, Name: "旧账号", RedirectURI: "oob", RemoteRoot: "/apps/sub2api", Version: 1}}
	cipher := baiduHandlerConfigCipher{}
	accounts := service.NewBaiduNetdiskService(repository, nil, cipher)
	handler := NewBaiduNetdiskHandler(accounts, nil, nil, nil)

	createRecorder := httptest.NewRecorder()
	createCtx, _ := gin.CreateTestContext(createRecorder)
	createCtx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/accounts", strings.NewReader(`{"name":"主账号","app_key":"app-key","secret_key":"secret-key","redirect_uri":"oob","remote_root":"/apps/sub2api","upload_concurrency":4,"part_size_bytes":4194304}`))
	createCtx.Request.Header.Set("Content-Type", "application/json")
	handler.CreateAccountConfig(createCtx)
	if createRecorder.Code != http.StatusOK || strings.Contains(createRecorder.Body.String(), "secret-key") || strings.Contains(createRecorder.Body.String(), "app-key") {
		t.Fatalf("CreateAccountConfig() status=%d body=%s", createRecorder.Code, createRecorder.Body.String())
	}
	createdSecretKeyCiphertext := repository.lastSecretKeyCiphertext

	updateRecorder := httptest.NewRecorder()
	updateCtx, _ := gin.CreateTestContext(updateRecorder)
	updateCtx.Params = gin.Params{{Key: "id", Value: "10"}}
	updateBody := fmt.Sprintf(`{"name":"更新账号","app_key":"new-app-key","secret_key":"","redirect_uri":"oob","remote_root":"/apps/sub2api","upload_concurrency":6,"part_size_bytes":8388608,"version":%d}`, repository.account.Version)
	updateCtx.Request = httptest.NewRequest(http.MethodPut, "/api/v1/admin/baidu-netdisk/accounts/10", strings.NewReader(updateBody))
	updateCtx.Request.Header.Set("Content-Type", "application/json")
	handler.UpdateAccountConfig(updateCtx)
	if updateRecorder.Code != http.StatusOK || strings.Contains(updateRecorder.Body.String(), "secret-key") || strings.Contains(updateRecorder.Body.String(), "new-app-key") {
		t.Fatalf("UpdateAccountConfig() status=%d body=%s", updateRecorder.Code, updateRecorder.Body.String())
	}
	if repository.lastSecretKeyCiphertext != createdSecretKeyCiphertext {
		t.Fatalf("empty secret key replaced ciphertext: before=%q after=%q", createdSecretKeyCiphertext, repository.lastSecretKeyCiphertext)
	}
}

func TestBaiduNetdiskHandlerRuntimeRoundAndStatusEndpoints(t *testing.T) {
	gin.SetMode(gin.TestMode)
	settings := &baiduHandlerRuntimeSettings{settings: service.BaiduNetdiskRuntimeSettings{}}
	rounds := &baiduHandlerRoundReader{round: service.BaiduNetdiskUploadRound{ID: 8, Status: service.BaiduUploadRoundRunning}}
	controller := &baiduHandlerController{round: rounds.round, status: service.BaiduNetdiskUploadControllerStatus{State: service.BaiduUploadControllerRunning, ActiveRoundID: 8}}
	handler := NewBaiduNetdiskHandlerWithAutomation(nil, nil, nil, nil, settings, rounds, controller)

	getRecorder := httptest.NewRecorder()
	getCtx, _ := gin.CreateTestContext(getRecorder)
	getCtx.Request = httptest.NewRequest(http.MethodGet, "/api/v1/admin/baidu-netdisk/runtime-settings", nil)
	handler.GetRuntimeSettings(getCtx)
	if getRecorder.Code != http.StatusOK {
		t.Fatalf("GetRuntimeSettings() status=%d body=%s", getRecorder.Code, getRecorder.Body.String())
	}

	updateRecorder := httptest.NewRecorder()
	updateCtx, _ := gin.CreateTestContext(updateRecorder)
	updateCtx.Request = httptest.NewRequest(http.MethodPut, "/api/v1/admin/baidu-netdisk/runtime-settings", strings.NewReader(`{"auto_upload_enabled":true}`))
	updateCtx.Request.Header.Set("Content-Type", "application/json")
	handler.UpdateRuntimeSettings(updateCtx)
	if updateRecorder.Code != http.StatusOK || !settings.updated {
		t.Fatalf("UpdateRuntimeSettings() status=%d updated=%v body=%s", updateRecorder.Code, settings.updated, updateRecorder.Body.String())
	}

	statusRecorder := httptest.NewRecorder()
	statusCtx, _ := gin.CreateTestContext(statusRecorder)
	statusCtx.Request = httptest.NewRequest(http.MethodGet, "/api/v1/admin/baidu-netdisk/upload-status", nil)
	handler.GetUploadStatus(statusCtx)
	if statusRecorder.Code != http.StatusOK || !strings.Contains(statusRecorder.Body.String(), "running") {
		t.Fatalf("GetUploadStatus() status=%d body=%s", statusRecorder.Code, statusRecorder.Body.String())
	}

	roundRecorder := httptest.NewRecorder()
	roundCtx, _ := gin.CreateTestContext(roundRecorder)
	roundCtx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/upload-rounds", nil)
	roundCtx.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: 42})
	handler.CreateUploadRound(roundCtx)
	if roundRecorder.Code != http.StatusOK || !strings.Contains(roundRecorder.Body.String(), `"round_id":8`) || !controller.called {
		t.Fatalf("CreateUploadRound() status=%d called=%v body=%s", roundRecorder.Code, controller.called, roundRecorder.Body.String())
	}
}

func TestBaiduNetdiskHandlerSetRemoteRoot(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repository := &baiduHandlerRemoteRootRepository{}
	accounts := service.NewBaiduNetdiskService(repository, nil, nil)
	handler := NewBaiduNetdiskHandler(accounts, nil, nil, nil)
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Params = gin.Params{{Key: "id", Value: "7"}}
	ctx.Request = httptest.NewRequest(http.MethodPut, "/api/v1/admin/baidu-netdisk/accounts/7/remote-root", strings.NewReader(`{"remote_root":"\\apps\\sub2api\\new"}`))
	ctx.Request.Header.Set("Content-Type", "application/json")

	handler.SetRemoteRoot(ctx)

	if recorder.Code != http.StatusOK {
		t.Fatalf("SetRemoteRoot() status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	if repository.remoteRoot != "/apps/sub2api/new" {
		t.Fatalf("SetRemoteRoot() root = %q, want normalized root", repository.remoteRoot)
	}
}

func TestBaiduNetdiskHandlerSetRemoteRootRejectsInvalidPath(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repository := &baiduHandlerRemoteRootRepository{}
	accounts := service.NewBaiduNetdiskService(repository, nil, nil)
	handler := NewBaiduNetdiskHandler(accounts, nil, nil, nil)
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Params = gin.Params{{Key: "id", Value: "7"}}
	ctx.Request = httptest.NewRequest(http.MethodPut, "/api/v1/admin/baidu-netdisk/accounts/7/remote-root", strings.NewReader(`{"remote_root":"/apps/../outside"}`))
	ctx.Request.Header.Set("Content-Type", "application/json")

	handler.SetRemoteRoot(ctx)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("SetRemoteRoot() status = %d, want 400: %s", recorder.Code, recorder.Body.String())
	}
	if repository.remoteRoot != "" {
		t.Fatalf("SetRemoteRoot() persisted invalid root %q", repository.remoteRoot)
	}
}

type baiduRoutingContextKey struct{}

func TestBaiduNetdiskHandlerListUnmatchedRoutingReturnsCounts(t *testing.T) {
	gin.SetMode(gin.TestMode)
	allocator := &baiduHandlerRoutingAllocator{counts: map[string]int64{"alpha": 3, "beta": 1}}
	handler := &BaiduNetdiskHandler{allocator: allocator}
	requestContext := context.WithValue(context.Background(), baiduRoutingContextKey{}, "get")
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodGet, "/api/v1/admin/baidu-netdisk/routing/unmatched", nil).WithContext(requestContext)

	handler.ListUnmatchedRouting(ctx)

	if recorder.Code != http.StatusOK {
		t.Fatalf("ListUnmatchedRouting() status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	var payload struct {
		Data struct {
			UnmatchedModels map[string]int64 `json:"unmatched_models"`
		} `json:"data"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if !reflect.DeepEqual(payload.Data.UnmatchedModels, allocator.counts) {
		t.Fatalf("ListUnmatchedRouting() counts = %v, want %v", payload.Data.UnmatchedModels, allocator.counts)
	}
	_, countCalls, _, countCtx, _, _ := allocator.snapshot()
	if countCalls != 1 || countCtx.Value(baiduRoutingContextKey{}) != "get" {
		t.Fatalf("UnmatchedCounts() calls=%d context=%v, want one call with request context", countCalls, countCtx.Value(baiduRoutingContextKey{}))
	}
}

func TestBaiduNetdiskHandlerListUnmatchedRoutingMapsFailures(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("nil allocator", func(t *testing.T) {
		handler := NewBaiduNetdiskHandler(nil, nil, nil, nil)
		recorder := httptest.NewRecorder()
		ctx, _ := gin.CreateTestContext(recorder)
		ctx.Request = httptest.NewRequest(http.MethodGet, "/api/v1/admin/baidu-netdisk/routing/unmatched", nil)

		handler.ListUnmatchedRouting(ctx)

		if recorder.Code != http.StatusInternalServerError || strings.Contains(recorder.Body.String(), "unmatched_models") {
			t.Fatalf("ListUnmatchedRouting() status=%d body=%s, want mapped error without success data", recorder.Code, recorder.Body.String())
		}
	})

	t.Run("count error", func(t *testing.T) {
		allocator := &baiduHandlerRoutingAllocator{countErr: errors.New("count failed")}
		handler := &BaiduNetdiskHandler{allocator: allocator}
		recorder := httptest.NewRecorder()
		ctx, _ := gin.CreateTestContext(recorder)
		ctx.Request = httptest.NewRequest(http.MethodGet, "/api/v1/admin/baidu-netdisk/routing/unmatched", nil)

		handler.ListUnmatchedRouting(ctx)

		if recorder.Code != http.StatusInternalServerError || strings.Contains(recorder.Body.String(), "unmatched_models") {
			t.Fatalf("ListUnmatchedRouting() status=%d body=%s, want mapped error without success data", recorder.Code, recorder.Body.String())
		}
	})
}

func TestBaiduNetdiskHandlerRetryUnmatchedRoutingUsesExplicitModelsAndLimit(t *testing.T) {
	gin.SetMode(gin.TestMode)
	allocator := &baiduHandlerRoutingAllocator{
		routeResult: service.BaiduNetdiskUploadRoutingResult{Routed: 4, Paused: 2},
		counts:      map[string]int64{"still-unmatched": 5},
	}
	handler := &BaiduNetdiskHandler{allocator: allocator}
	requestContext := context.WithValue(context.Background(), baiduRoutingContextKey{}, "post")
	body := `{"models":[" beta ","alpha","beta",""," alpha "],"limit":25}`
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/routing/retry", strings.NewReader(body)).WithContext(requestContext)
	ctx.Request.Header.Set("Content-Type", "application/json")

	handler.RetryUnmatchedRouting(ctx)

	if recorder.Code != http.StatusOK {
		t.Fatalf("RetryUnmatchedRouting() status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	var payload struct {
		Data struct {
			Routed          int              `json:"routed"`
			Paused          int              `json:"paused"`
			UnmatchedModels map[string]int64 `json:"unmatched_models"`
		} `json:"data"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if payload.Data.Routed != 4 || payload.Data.Paused != 2 || !reflect.DeepEqual(payload.Data.UnmatchedModels, allocator.counts) {
		t.Fatalf("RetryUnmatchedRouting() data = %+v, want routed=4 paused=2 latest counts", payload.Data)
	}
	routeCalls, countCalls, routeCtx, countCtx, models, limit := allocator.snapshot()
	wantModels := []string{"alpha", "beta"}
	if routeCalls != 1 || countCalls != 1 || !reflect.DeepEqual(models, wantModels) || limit != 25 {
		t.Fatalf("allocator calls route=%d count=%d models=%v limit=%d, want one each with normalized models and limit", routeCalls, countCalls, models, limit)
	}
	if routeCtx.Value(baiduRoutingContextKey{}) != "post" || countCtx.Value(baiduRoutingContextKey{}) != "post" {
		t.Fatalf("allocator contexts route=%v count=%v, want request context", routeCtx.Value(baiduRoutingContextKey{}), countCtx.Value(baiduRoutingContextKey{}))
	}
}

func TestSummarizeBaiduUnmatchedRoutingModelsHashesCanonicalModelList(t *testing.T) {
	leftSummary, leftRequestedCount, leftFilterCount, leftHash := summarizeBaiduUnmatchedRoutingModels([]string{"c", "a,b"})
	rightSummary, rightRequestedCount, rightFilterCount, rightHash := summarizeBaiduUnmatchedRoutingModels([]string{"b,c", "a"})

	if leftSummary != "a,b,c" || rightSummary != "a,b,c" || leftRequestedCount != 2 || rightRequestedCount != 2 || leftFilterCount != 2 || rightFilterCount != 2 {
		t.Fatalf("summaries=(%q,%q) requested=(%d,%d) filter=(%d,%d), want matching display summaries with two models", leftSummary, rightSummary, leftRequestedCount, rightRequestedCount, leftFilterCount, rightFilterCount)
	}
	if leftHash == rightHash {
		t.Fatalf("filter hashes both %q, want distinct canonical model-list hashes", leftHash)
	}
}

func TestSummarizeBaiduUnmatchedRoutingModelsReturnsAuditMetadata(t *testing.T) {
	tests := []struct {
		name               string
		models             []string
		wantSummary        string
		wantRequestedCount int
		wantFilterCount    int
		wantFilterHash     string
	}{
		{
			name:               "raw entries normalize to two filters",
			models:             []string{" beta ", "alpha", "beta", "", " alpha "},
			wantSummary:        "alpha,beta",
			wantRequestedCount: 5,
			wantFilterCount:    2,
			wantFilterHash:     "138bf4722f7ae17122c7282d0eb156499d349940e129bd4cdf27c8ffdcbb3d25",
		},
		{
			name:           "empty filter hashes canonical empty array",
			models:         []string{},
			wantFilterHash: "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			summary, requestedCount, filterCount, filterHash := summarizeBaiduUnmatchedRoutingModels(test.models)
			if summary != test.wantSummary || requestedCount != test.wantRequestedCount || filterCount != test.wantFilterCount || filterHash != test.wantFilterHash {
				t.Fatalf("summary=%q requested=%d filter=%d hash=%q, want %q/%d/%d/%q", summary, requestedCount, filterCount, filterHash, test.wantSummary, test.wantRequestedCount, test.wantFilterCount, test.wantFilterHash)
			}
		})
	}
}

func TestBaiduNetdiskHandlerRetryUnmatchedRoutingNormalizesLimitForEmptyModels(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, limit := range []int{0, -1, 1001} {
		t.Run(strconv.Itoa(limit), func(t *testing.T) {
			allocator := &baiduHandlerRoutingAllocator{counts: map[string]int64{}}
			handler := &BaiduNetdiskHandler{allocator: allocator}
			body, err := json.Marshal(map[string]any{"models": []string{}, "limit": limit})
			if err != nil {
				t.Fatalf("marshal request: %v", err)
			}
			recorder := httptest.NewRecorder()
			ctx, _ := gin.CreateTestContext(recorder)
			ctx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/routing/retry", bytes.NewReader(body))
			ctx.Request.Header.Set("Content-Type", "application/json")

			handler.RetryUnmatchedRouting(ctx)

			if recorder.Code != http.StatusOK {
				t.Fatalf("RetryUnmatchedRouting() status = %d, want 200: %s", recorder.Code, recorder.Body.String())
			}
			routeCalls, countCalls, _, _, models, gotLimit := allocator.snapshot()
			if routeCalls != 1 || countCalls != 1 || len(models) != 0 || gotLimit != 100 {
				t.Fatalf("allocator calls route=%d count=%d models=%v limit=%d, want empty filter and default 100", routeCalls, countCalls, models, gotLimit)
			}
		})
	}
}

func TestBaiduNetdiskHandlerRetryUnmatchedRoutingAcceptsRawModelLimit(t *testing.T) {
	gin.SetMode(gin.TestMode)
	models := make([]string, baiduUnmatchedRoutingMaxModels)
	for index := range models {
		if index%2 == 0 {
			models[index] = " beta "
		} else {
			models[index] = "alpha"
		}
	}
	body, err := json.Marshal(map[string]any{"models": models, "limit": 10})
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	allocator := &baiduHandlerRoutingAllocator{counts: map[string]int64{}}
	handler := &BaiduNetdiskHandler{allocator: allocator}
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/routing/retry", bytes.NewReader(body))
	ctx.Request.Header.Set("Content-Type", "application/json")

	handler.RetryUnmatchedRouting(ctx)

	routeCalls, countCalls, _, _, routedModels, _ := allocator.snapshot()
	if recorder.Code != http.StatusOK || routeCalls != 1 || countCalls != 1 {
		t.Fatalf("RetryUnmatchedRouting() status=%d route=%d count=%d body=%s, want 200 with one allocator call each", recorder.Code, routeCalls, countCalls, recorder.Body.String())
	}
	if !reflect.DeepEqual(routedModels, []string{"alpha", "beta"}) {
		t.Fatalf("RouteUnmatched() models=%v, want trimmed deduplicated filters", routedModels)
	}
	_, requestedCount, filterCount, _ := summarizeBaiduUnmatchedRoutingModels(models)
	if requestedCount != 200 || filterCount != 2 {
		t.Fatalf("audit counts requested=%d filter=%d, want 200 raw and 2 normalized models", requestedCount, filterCount)
	}
}

func TestBaiduNetdiskHandlerRetryUnmatchedRoutingRejectsInvalidRequestsBeforeAllocator(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("non-empty whitespace-only model filter", func(t *testing.T) {
		allocator := &baiduHandlerRoutingAllocator{}
		handler := &BaiduNetdiskHandler{allocator: allocator}
		recorder := httptest.NewRecorder()
		ctx, _ := gin.CreateTestContext(recorder)
		ctx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/routing/retry", strings.NewReader(`{"models":[" ","\t"],"limit":10}`))
		ctx.Request.Header.Set("Content-Type", "application/json")

		handler.RetryUnmatchedRouting(ctx)

		routeCalls, countCalls, _, _, _, _ := allocator.snapshot()
		if recorder.Code != http.StatusBadRequest || routeCalls != 0 || countCalls != 0 {
			t.Fatalf("RetryUnmatchedRouting() status=%d route=%d count=%d, want 400 before allocator", recorder.Code, routeCalls, countCalls)
		}
	})

	t.Run("more than 200 raw models", func(t *testing.T) {
		models := make([]string, 201)
		body, err := json.Marshal(map[string]any{"models": models, "limit": 10})
		if err != nil {
			t.Fatalf("marshal request: %v", err)
		}
		allocator := &baiduHandlerRoutingAllocator{}
		handler := &BaiduNetdiskHandler{allocator: allocator}
		recorder := httptest.NewRecorder()
		ctx, _ := gin.CreateTestContext(recorder)
		ctx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/routing/retry", bytes.NewReader(body))
		ctx.Request.Header.Set("Content-Type", "application/json")

		handler.RetryUnmatchedRouting(ctx)

		routeCalls, countCalls, _, _, _, _ := allocator.snapshot()
		if recorder.Code != http.StatusBadRequest || routeCalls != 0 || countCalls != 0 {
			t.Fatalf("RetryUnmatchedRouting() status=%d route=%d count=%d, want 400 before allocator", recorder.Code, routeCalls, countCalls)
		}
	})

	t.Run("invalid json", func(t *testing.T) {
		allocator := &baiduHandlerRoutingAllocator{}
		handler := &BaiduNetdiskHandler{allocator: allocator}
		recorder := httptest.NewRecorder()
		ctx, _ := gin.CreateTestContext(recorder)
		ctx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/routing/retry", strings.NewReader(`{"models":`))
		ctx.Request.Header.Set("Content-Type", "application/json")

		handler.RetryUnmatchedRouting(ctx)

		routeCalls, countCalls, _, _, _, _ := allocator.snapshot()
		if recorder.Code != http.StatusBadRequest || routeCalls != 0 || countCalls != 0 {
			t.Fatalf("RetryUnmatchedRouting() status=%d route=%d count=%d, want 400 before allocator", recorder.Code, routeCalls, countCalls)
		}
	})
}

func TestBaiduNetdiskHandlerRetryUnmatchedRoutingMapsDependencyErrors(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("route error", func(t *testing.T) {
		allocator := &baiduHandlerRoutingAllocator{routeErr: errors.New("route failed")}
		handler := &BaiduNetdiskHandler{allocator: allocator}
		recorder := httptest.NewRecorder()
		ctx, _ := gin.CreateTestContext(recorder)
		ctx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/routing/retry", strings.NewReader(`{"models":["alpha"],"limit":10}`))
		ctx.Request.Header.Set("Content-Type", "application/json")

		handler.RetryUnmatchedRouting(ctx)

		routeCalls, countCalls, _, _, _, _ := allocator.snapshot()
		if recorder.Code != http.StatusInternalServerError || routeCalls != 1 || countCalls != 0 || strings.Contains(recorder.Body.String(), `"routed"`) {
			t.Fatalf("RetryUnmatchedRouting() status=%d route=%d count=%d body=%s, want mapped route error", recorder.Code, routeCalls, countCalls, recorder.Body.String())
		}
	})

	t.Run("count error preserves route result", func(t *testing.T) {
		allocator := &baiduHandlerRoutingAllocator{
			routeResult: service.BaiduNetdiskUploadRoutingResult{Routed: 7, Paused: 3},
			countErr:    errors.New("count failed"),
		}
		handler := &BaiduNetdiskHandler{allocator: allocator}
		recorder := httptest.NewRecorder()
		ctx, _ := gin.CreateTestContext(recorder)
		ctx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/routing/retry", strings.NewReader(`{"models":[" beta ","alpha","beta"],"limit":10}`))
		ctx.Request.Header.Set("Content-Type", "application/json")

		handler.RetryUnmatchedRouting(ctx)

		routeCalls, countCalls, _, _, _, _ := allocator.snapshot()
		if recorder.Code != http.StatusOK || routeCalls != 1 || countCalls != 1 {
			t.Fatalf("RetryUnmatchedRouting() status=%d route=%d count=%d body=%s, want 200 after completed route", recorder.Code, routeCalls, countCalls, recorder.Body.String())
		}
		var payload struct {
			Data map[string]any `json:"data"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if payload.Data["routed"] != float64(7) || payload.Data["paused"] != float64(3) {
			t.Fatalf("RetryUnmatchedRouting() data=%#v, want completed route counts", payload.Data)
		}
		if _, ok := payload.Data["unmatched_models"]; ok {
			t.Fatalf("RetryUnmatchedRouting() data=%#v, want unavailable counts omitted", payload.Data)
		}
		if payload.Data["warning"] != "unmatched model statistics are temporarily unavailable" || strings.Contains(recorder.Body.String(), "count failed") {
			t.Fatalf("RetryUnmatchedRouting() body=%s, want non-sensitive statistics warning", recorder.Body.String())
		}
	})

	t.Run("nil allocator", func(t *testing.T) {
		handler := NewBaiduNetdiskHandler(nil, nil, nil, nil)
		recorder := httptest.NewRecorder()
		ctx, _ := gin.CreateTestContext(recorder)
		ctx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/routing/retry", strings.NewReader(`{"models":[],"limit":10}`))
		ctx.Request.Header.Set("Content-Type", "application/json")

		handler.RetryUnmatchedRouting(ctx)

		if recorder.Code != http.StatusInternalServerError || strings.Contains(recorder.Body.String(), `"routed"`) {
			t.Fatalf("RetryUnmatchedRouting() status=%d body=%s, want mapped nil allocator error", recorder.Code, recorder.Body.String())
		}
	})
}

type baiduHandlerRoutingAllocator struct {
	mu          sync.Mutex
	routeCalls  int
	countCalls  int
	routeCtx    context.Context
	countCtx    context.Context
	routeModels []string
	routeLimit  int
	routeResult service.BaiduNetdiskUploadRoutingResult
	counts      map[string]int64
	routeErr    error
	countErr    error
}

func (a *baiduHandlerRoutingAllocator) RunOnce(context.Context, int) (int, error) {
	return 0, nil
}

func (a *baiduHandlerRoutingAllocator) UnmatchedCounts(ctx context.Context) (map[string]int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.countCalls++
	a.countCtx = ctx
	if a.countErr != nil {
		return nil, a.countErr
	}
	counts := make(map[string]int64, len(a.counts))
	for model, count := range a.counts {
		counts[model] = count
	}
	return counts, nil
}

func (a *baiduHandlerRoutingAllocator) RouteUnmatched(ctx context.Context, models []string, limit int) (service.BaiduNetdiskUploadRoutingResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.routeCalls++
	a.routeCtx = ctx
	a.routeModels = append([]string(nil), models...)
	a.routeLimit = limit
	return a.routeResult, a.routeErr
}

func (a *baiduHandlerRoutingAllocator) snapshot() (int, int, context.Context, context.Context, []string, int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.routeCalls, a.countCalls, a.routeCtx, a.countCtx, append([]string(nil), a.routeModels...), a.routeLimit
}

func TestBaiduNetdiskHandlerListJobsDoesNotExposeArchiveSecrets(t *testing.T) {
	gin.SetMode(gin.TestMode)
	handler := NewBaiduNetdiskHandler(nil, nil, nil, &baiduHandlerUploadRepository{jobs: []service.BaiduNetdiskUploadJob{{
		ID: 7, AccountID: 9, LocalPath: "/private/request-audit-upload/audit.tar.gz", UploadID: "upload-secret", RemotePath: "/apps/sub2api/audit.tar.gz", Status: service.BaiduUploadJobReady,
	}}})
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodGet, "/api/v1/admin/baidu-netdisk/jobs", nil)
	handler.ListJobs(ctx)

	if recorder.Code != http.StatusOK {
		t.Fatalf("ListJobs() status = %d, want 200", recorder.Code)
	}
	if strings.Contains(recorder.Body.String(), "/private/request-audit-upload") || strings.Contains(recorder.Body.String(), "upload-secret") {
		t.Fatalf("ListJobs() response exposed hidden upload secret: %s", recorder.Body.String())
	}
}

func TestBaiduNetdiskHandlerSummaryReturnsExactCleanupCounts(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repo := &baiduHandlerUploadRepository{summary: service.BaiduNetdiskUploadSummary{
		ActiveUploadJobs: 12,
		CleanupPending:   7,
		CleanupCompleted: 91,
	}}
	handler := NewBaiduNetdiskHandler(nil, nil, nil, repo)
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodGet, "/api/v1/admin/baidu-netdisk/summary", nil)

	handler.Summary(ctx)

	if recorder.Code != http.StatusOK {
		t.Fatalf("Summary() status = %d, want 200", recorder.Code)
	}
	for _, fragment := range []string{`"active_upload_jobs":12`, `"cleanup_pending":7`, `"cleanup_completed":91`} {
		if !strings.Contains(recorder.Body.String(), fragment) {
			t.Fatalf("Summary() response missing %s: %s", fragment, recorder.Body.String())
		}
	}
}

func TestBaiduNetdiskHandlerRetryJobReturnsLiveJobAndAuditDisposition(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repo := &baiduHandlerRetryUploadRepository{result: service.BaiduNetdiskUploadRetryResult{
		Disposition: service.BaiduNetdiskUploadRetryJobRequeued,
		Job: &service.BaiduNetdiskUploadJob{
			ID: 42, Status: service.BaiduUploadJobReady,
		},
	}}
	handler := NewBaiduNetdiskHandler(nil, nil, nil, repo)
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Params = gin.Params{{Key: "id", Value: "42"}}
	ctx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/jobs/42/retry", nil)

	handler.RetryJob(ctx)

	if recorder.Code != http.StatusOK {
		t.Fatalf("RetryJob() status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	var payload struct {
		Data service.BaiduNetdiskUploadRetryResult `json:"data"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode retry response: %v", err)
	}
	if payload.Data.Disposition != service.BaiduNetdiskUploadRetryJobRequeued || payload.Data.Job == nil || payload.Data.Job.ID != 42 {
		t.Fatalf("RetryJob() data = %+v, want live requeued job", payload.Data)
	}
	auditExtra, _ := ctx.Get("audit_extra")
	wantExtra := map[string]any{
		"upload_job_id": int64(42),
		"status":        string(service.BaiduUploadJobReady),
		"disposition":   string(service.BaiduNetdiskUploadRetryJobRequeued),
	}
	if !reflect.DeepEqual(auditExtra, wantExtra) {
		t.Fatalf("RetryJob() audit extra = %#v, want %#v", auditExtra, wantExtra)
	}
}

func TestBaiduNetdiskHandlerRetryJobReturnsAcceptedReplanningWithoutGhostStatus(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repo := &baiduHandlerRetryUploadRepository{result: service.BaiduNetdiskUploadRetryResult{
		Disposition:     service.BaiduNetdiskUploadRetryRequeuedForReplanning,
		RetiredJobID:    42,
		RequeuedItemIDs: []int64{33},
	}}
	handler := NewBaiduNetdiskHandler(nil, nil, nil, repo)
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Params = gin.Params{{Key: "id", Value: "42"}}
	ctx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/jobs/42/retry", nil)

	handler.RetryJob(ctx)

	if recorder.Code != http.StatusAccepted {
		t.Fatalf("RetryJob() status = %d, want 202: %s", recorder.Code, recorder.Body.String())
	}
	var payload struct {
		Data service.BaiduNetdiskUploadRetryResult `json:"data"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode retry response: %v", err)
	}
	if payload.Data.Disposition != service.BaiduNetdiskUploadRetryRequeuedForReplanning || payload.Data.Job != nil || payload.Data.RetiredJobID != 42 || !reflect.DeepEqual(payload.Data.RequeuedItemIDs, []int64{33}) {
		t.Fatalf("RetryJob() data = %+v, want retired job and replanning item IDs", payload.Data)
	}
	if strings.Contains(recorder.Body.String(), `"status"`) {
		t.Fatalf("RetryJob() returned ghost job status: %s", recorder.Body.String())
	}
	auditExtra, _ := ctx.Get("audit_extra")
	wantExtra := map[string]any{
		"retired_job_id":    int64(42),
		"requeued_item_ids": "33",
		"disposition":       string(service.BaiduNetdiskUploadRetryRequeuedForReplanning),
	}
	if !reflect.DeepEqual(auditExtra, wantExtra) {
		t.Fatalf("RetryJob() audit extra = %#v, want %#v", auditExtra, wantExtra)
	}
}

func TestBaiduNetdiskHandlerRetryJobRejectsMalformedRepositoryResults(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, test := range []struct {
		name   string
		result service.BaiduNetdiskUploadRetryResult
	}{
		{
			name: "unknown disposition with ghost job",
			result: service.BaiduNetdiskUploadRetryResult{
				Disposition: "unknown",
				Job:         &service.BaiduNetdiskUploadJob{ID: 42, Status: service.BaiduUploadJobReady},
			},
		},
		{
			name: "requeued job is missing",
			result: service.BaiduNetdiskUploadRetryResult{
				Disposition: service.BaiduNetdiskUploadRetryJobRequeued,
			},
		},
		{
			name: "requeued job belongs to another request",
			result: service.BaiduNetdiskUploadRetryResult{
				Disposition: service.BaiduNetdiskUploadRetryJobRequeued,
				Job:         &service.BaiduNetdiskUploadJob{ID: 99, Status: service.BaiduUploadJobReady},
			},
		},
		{
			name: "requeued job has an impossible status",
			result: service.BaiduNetdiskUploadRetryResult{
				Disposition: service.BaiduNetdiskUploadRetryJobRequeued,
				Job:         &service.BaiduNetdiskUploadJob{ID: 42, Status: service.BaiduUploadJobCompleted},
			},
		},
		{
			name: "requeued job includes replanning metadata",
			result: service.BaiduNetdiskUploadRetryResult{
				Disposition:     service.BaiduNetdiskUploadRetryJobRequeued,
				Job:             &service.BaiduNetdiskUploadJob{ID: 42, Status: service.BaiduUploadJobReady},
				RetiredJobID:    42,
				RequeuedItemIDs: []int64{33},
			},
		},
		{
			name: "replanning includes ghost job",
			result: service.BaiduNetdiskUploadRetryResult{
				Disposition:     service.BaiduNetdiskUploadRetryRequeuedForReplanning,
				Job:             &service.BaiduNetdiskUploadJob{ID: 42, Status: service.BaiduUploadJobPending},
				RetiredJobID:    42,
				RequeuedItemIDs: []int64{33},
			},
		},
		{
			name: "replanning omits retired job",
			result: service.BaiduNetdiskUploadRetryResult{
				Disposition:     service.BaiduNetdiskUploadRetryRequeuedForReplanning,
				RequeuedItemIDs: []int64{33},
			},
		},
		{
			name: "replanning retires another job",
			result: service.BaiduNetdiskUploadRetryResult{
				Disposition:     service.BaiduNetdiskUploadRetryRequeuedForReplanning,
				RetiredJobID:    99,
				RequeuedItemIDs: []int64{33},
			},
		},
		{
			name: "replanning omits item ids",
			result: service.BaiduNetdiskUploadRetryResult{
				Disposition:  service.BaiduNetdiskUploadRetryRequeuedForReplanning,
				RetiredJobID: 42,
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			repo := &baiduHandlerRetryUploadRepository{result: test.result}
			handler := NewBaiduNetdiskHandler(nil, nil, nil, repo)
			recorder := httptest.NewRecorder()
			ctx, _ := gin.CreateTestContext(recorder)
			ctx.Params = gin.Params{{Key: "id", Value: "42"}}
			ctx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/jobs/42/retry", nil)

			handler.RetryJob(ctx)

			if recorder.Code != http.StatusInternalServerError {
				t.Fatalf("RetryJob() status = %d, want 500: %s", recorder.Code, recorder.Body.String())
			}
			for _, forbidden := range []string{`"job"`, `"status"`, `"retired_job_id"`, `"requeued_item_ids"`} {
				if strings.Contains(recorder.Body.String(), forbidden) {
					t.Fatalf("RetryJob() leaked malformed repository field %s: %s", forbidden, recorder.Body.String())
				}
			}
			if _, ok := ctx.Get("audit_extra"); ok {
				t.Fatal("RetryJob() recorded success audit metadata for malformed result")
			}
		})
	}
}

func TestBaiduNetdiskHandlerScanMapsUnmatchedCountError(t *testing.T) {
	gin.SetMode(gin.TestMode)
	countErr := errors.New("count unmatched models")
	uploads := &baiduHandlerScanUploadRepository{countErr: countErr}
	allocator := service.NewRequestAuditUploadAllocator(
		&baiduHandlerAuditRepository{},
		&baiduHandlerModelGroupRepository{},
		&baiduHandlerAccountRepository{},
		uploads,
	)
	handler := NewBaiduNetdiskHandler(nil, nil, allocator, uploads)
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/scan", nil)

	handler.Scan(ctx)

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("Scan() status = %d, want 500: %s", recorder.Code, recorder.Body.String())
	}
	if strings.Contains(recorder.Body.String(), `"unmatched_models":null`) {
		t.Fatalf("Scan() returned a success-shaped unmatched count after count failure: %s", recorder.Body.String())
	}
}

func TestBaiduNetdiskHandlerCreateGroupReturnsSavedGroupWithSafeRoutingWarning(t *testing.T) {
	gin.SetMode(gin.TestMode)
	saved := service.BaiduNetdiskModelGroup{
		ID: 51, Name: "OpenAI 主盘", AccountID: 7, RemoteDir: "models/openai", Enabled: true, Models: []string{"gpt-5"},
	}
	groups := &baiduHandlerWritableModelGroupRepository{saved: saved}
	accounts := &baiduHandlerReadableAccountRepository{account: service.BaiduNetdiskAccount{ID: 7}}
	router := &baiduHandlerRoutingAllocator{routeErr: errors.New("postgres password=secret")}
	groupService := service.NewBaiduNetdiskModelGroupService(groups, accounts, router)
	handler := NewBaiduNetdiskHandler(nil, groupService, nil, nil)
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk/model-groups", strings.NewReader(`{"name":"OpenAI 主盘","account_id":7,"remote_dir":"models/openai","enabled":true,"models":["gpt-5"]}`))
	ctx.Request.Header.Set("Content-Type", "application/json")

	handler.CreateGroup(ctx)

	if recorder.Code != http.StatusOK {
		t.Fatalf("CreateGroup() status = %d, want 200 partial success: %s", recorder.Code, recorder.Body.String())
	}
	var payload struct {
		Data struct {
			service.BaiduNetdiskModelGroup
			RoutingWarning string `json:"routing_warning"`
		} `json:"data"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if payload.Data.ID != saved.ID || payload.Data.RoutingWarning == "" {
		t.Fatalf("CreateGroup() data = %+v, want saved group and routing warning", payload.Data)
	}
	if strings.Contains(recorder.Body.String(), "password=secret") {
		t.Fatalf("CreateGroup() leaked routing error detail: %s", recorder.Body.String())
	}
	auditExtra, ok := ctx.Get("audit_extra")
	if !ok {
		t.Fatal("CreateGroup() did not retain partial-success audit metadata")
	}
	extra, ok := auditExtra.(map[string]any)
	if !ok || extra["routing_warning"] != true {
		t.Fatalf("CreateGroup() audit extra = %#v, want routing_warning=true", auditExtra)
	}
	if strings.Contains(fmt.Sprint(auditExtra), "password=secret") {
		t.Fatalf("CreateGroup() audit extra leaked routing error detail: %#v", auditExtra)
	}
}

func TestBaiduNetdiskHandlerMapsExpectedErrorsToClientStatuses(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, test := range []struct {
		name string
		err  error
		want int
	}{
		{name: "validation", err: errors.New("authorization code is required"), want: http.StatusBadRequest},
		{name: "not found", err: sql.ErrNoRows, want: http.StatusNotFound},
		{name: "conflict", err: errors.New("baidu uid is already bound to another account"), want: http.StatusConflict},
		{name: "historical references", err: errors.New("violates foreign key constraint request_audit_upload_items_model_group_id_fkey"), want: http.StatusConflict},
	} {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			ctx, _ := gin.CreateTestContext(recorder)
			ctx.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/baidu-netdisk", nil)
			baiduNetdiskError(ctx, test.err)
			if recorder.Code != test.want {
				t.Fatalf("baiduNetdiskError() status = %d, want %d", recorder.Code, test.want)
			}
		})
	}
}

type baiduHandlerUploadRepository struct {
	jobs    []service.BaiduNetdiskUploadJob
	summary service.BaiduNetdiskUploadSummary
}

type baiduHandlerRemoteRootRepository struct {
	service.BaiduNetdiskAccountRepository
	remoteRoot string
}

func (r *baiduHandlerRemoteRootRepository) SetRemoteRoot(_ context.Context, _ int64, remoteRoot string) error {
	r.remoteRoot = remoteRoot
	return nil
}

type baiduHandlerRetryUploadRepository struct {
	baiduHandlerUploadRepository
	result service.BaiduNetdiskUploadRetryResult
	err    error
}

func (r *baiduHandlerRetryUploadRepository) RetryJob(context.Context, int64) (service.BaiduNetdiskUploadRetryResult, error) {
	return r.result, r.err
}

type baiduHandlerAuditRepository struct {
	requestaudit.Repository
}

func (r *baiduHandlerAuditRepository) ListAfterID(context.Context, requestaudit.FileFilter, int64, int64, int) ([]requestaudit.FileIndex, error) {
	return nil, nil
}

type baiduHandlerModelGroupRepository struct {
	service.BaiduNetdiskModelGroupRepository
}

type baiduHandlerWritableModelGroupRepository struct {
	service.BaiduNetdiskModelGroupRepository
	saved service.BaiduNetdiskModelGroup
}

func (r *baiduHandlerWritableModelGroupRepository) Create(context.Context, service.BaiduNetdiskModelGroup) (service.BaiduNetdiskModelGroup, error) {
	return r.saved, nil
}

func (r *baiduHandlerWritableModelGroupRepository) FindByModel(context.Context, string) (service.BaiduNetdiskModelGroup, error) {
	return service.BaiduNetdiskModelGroup{}, sql.ErrNoRows
}

type baiduHandlerReadableAccountRepository struct {
	service.BaiduNetdiskAccountRepository
	account service.BaiduNetdiskAccount
}

func (r *baiduHandlerReadableAccountRepository) Get(context.Context, int64) (service.BaiduNetdiskAccount, error) {
	return r.account, nil
}

type baiduHandlerAccountRepository struct {
	service.BaiduNetdiskAccountRepository
}

type baiduHandlerScanUploadRepository struct {
	baiduHandlerUploadRepository
	countErr error
}

func (r *baiduHandlerScanUploadRepository) LoadAllocationCursor(context.Context) (int64, error) {
	return 0, nil
}

func (r *baiduHandlerScanUploadRepository) AllocateAndAdvance(context.Context, int64, requestaudit.FileIndex, service.BaiduNetdiskUploadRoute) (service.BaiduNetdiskUploadItem, error) {
	return service.BaiduNetdiskUploadItem{}, nil
}

func (r *baiduHandlerScanUploadRepository) CountUnmatchedByModel(context.Context) (map[string]int64, error) {
	return nil, r.countErr
}

func (r *baiduHandlerUploadRepository) EnsureItem(context.Context, service.BaiduNetdiskUploadItem) (service.BaiduNetdiskUploadItem, error) {
	return service.BaiduNetdiskUploadItem{}, nil
}
func (r *baiduHandlerUploadRepository) ListItems(context.Context, int64, []service.BaiduNetdiskUploadItemStatus, int) ([]service.BaiduNetdiskUploadItem, error) {
	return nil, nil
}
func (r *baiduHandlerUploadRepository) UpdateItem(context.Context, service.BaiduNetdiskUploadItem, service.BaiduNetdiskUploadItemStatus) (bool, error) {
	return true, nil
}
func (r *baiduHandlerUploadRepository) CreateJob(context.Context, service.BaiduNetdiskUploadJob) (service.BaiduNetdiskUploadJob, error) {
	return service.BaiduNetdiskUploadJob{}, nil
}
func (r *baiduHandlerUploadRepository) ListJobs(context.Context, int64, []service.BaiduNetdiskUploadJobStatus, int) ([]service.BaiduNetdiskUploadJob, error) {
	return r.jobs, nil
}
func (r *baiduHandlerUploadRepository) UpdateJob(context.Context, service.BaiduNetdiskUploadJob, service.BaiduNetdiskUploadJobStatus) (bool, error) {
	return true, nil
}
func (r *baiduHandlerUploadRepository) ListJobsForItems(context.Context, []int64) ([]service.BaiduNetdiskUploadJob, error) {
	return nil, nil
}
func (r *baiduHandlerUploadRepository) ListParts(context.Context, int64) ([]service.BaiduNetdiskUploadPart, error) {
	return nil, nil
}
func (r *baiduHandlerUploadRepository) UpsertPart(context.Context, service.BaiduNetdiskUploadPart) error {
	return nil
}
func (r *baiduHandlerUploadRepository) GetUploadSummary(context.Context) (service.BaiduNetdiskUploadSummary, error) {
	return r.summary, nil
}
