package admin

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type handlerAutoTransferRepositoryStub struct {
	config            *service.GroupAutoTransferConfig
	lastStandbys      []int64
	lastPolicy        service.GroupAutoTransferPolicy
	roles             map[int64]service.GroupAutoTransferGroupStatus
	overview          *service.GroupAutoTransferOperationsOverview
	batches           []service.GroupAutoTransferOperationBatchSummary
	batchDetail       *service.GroupAutoTransferOperationBatchDetail
	lastWindow        service.GroupAutoTransferOperationWindow
	lastSourceGroupID *int64
	lastPage          int
	lastPageSize      int
	lastBatchID       int64
}

func (s *handlerAutoTransferRepositoryStub) GetConfig(context.Context, int64) (*service.GroupAutoTransferConfig, error) {
	return s.config, nil
}

func (s *handlerAutoTransferRepositoryStub) ReplaceConfig(_ context.Context, useGroupID int64, enabled bool, standbyGroupIDs []int64, policy service.GroupAutoTransferPolicy) error {
	s.lastStandbys = append([]int64(nil), standbyGroupIDs...)
	s.lastPolicy = policy
	s.config = &service.GroupAutoTransferConfig{
		UseGroupID:       useGroupID,
		ArchiveGroupID:   s.lastPolicy.ArchiveGroupID,
		Enabled:          enabled,
		EndConditions:    append([]service.GroupAutoTransferEndCondition(nil), s.lastPolicy.EndConditions...),
		TieWindowSeconds: s.lastPolicy.TieWindowSeconds,
	}
	for _, id := range standbyGroupIDs {
		s.config.StandbyGroups = append(s.config.StandbyGroups, service.GroupAutoTransferStandby{GroupID: id, Enabled: enabled})
	}
	return nil
}

func (s *handlerAutoTransferRepositoryStub) ListGroupRoles(context.Context, []int64) (map[int64]service.GroupAutoTransferGroupStatus, error) {
	return s.roles, nil
}

func (s *handlerAutoTransferRepositoryStub) ListGroupAccounts(context.Context, int64) ([]service.Account, error) {
	return nil, nil
}

func (s *handlerAutoTransferRepositoryStub) TryTransfer(context.Context, service.GroupAutoTransferAttempt, service.InventorySchedulabilityEvaluator) (*service.GroupAutoTransferOutcome, error) {
	return nil, nil
}

func (s *handlerAutoTransferRepositoryStub) ListHistory(context.Context, int64, int, int) ([]service.GroupAccountTransferBatch, int64, error) {
	return []service.GroupAccountTransferBatch{{ID: 1, SourceGroupID: 2, TargetGroupID: 1, AccountCount: 2}}, 1, nil
}

func (s *handlerAutoTransferRepositoryStub) GetOperationsOverview(_ context.Context, _ int64, window service.GroupAutoTransferOperationWindow, sourceGroupID *int64) (*service.GroupAutoTransferOperationsOverview, error) {
	s.lastWindow = window
	s.lastSourceGroupID = sourceGroupID
	if s.overview != nil {
		return s.overview, nil
	}
	return &service.GroupAutoTransferOperationsOverview{}, nil
}

func (s *handlerAutoTransferRepositoryStub) ListOperationBatches(_ context.Context, _ int64, window service.GroupAutoTransferOperationWindow, sourceGroupID *int64, page, pageSize int) ([]service.GroupAutoTransferOperationBatchSummary, int64, error) {
	s.lastWindow = window
	s.lastSourceGroupID = sourceGroupID
	s.lastPage = page
	s.lastPageSize = pageSize
	return s.batches, int64(len(s.batches)), nil
}

func (s *handlerAutoTransferRepositoryStub) GetOperationBatchDetail(_ context.Context, _ int64, batchID int64, window service.GroupAutoTransferOperationWindow) (*service.GroupAutoTransferOperationBatchDetail, error) {
	s.lastWindow = window
	s.lastBatchID = batchID
	if s.batchDetail != nil {
		return s.batchDetail, nil
	}
	return &service.GroupAutoTransferOperationBatchDetail{}, nil
}

func (s *handlerAutoTransferRepositoryStub) AssertGroupDeletable(context.Context, int64) error {
	return nil
}

func TestGroupAutoTransferHandlerConfigEndpoints(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repo := &handlerAutoTransferRepositoryStub{config: &service.GroupAutoTransferConfig{UseGroupID: 1}}
	h := NewGroupHandler(newStubAdminService(), nil, nil)
	h.SetGroupAutoTransferService(service.NewGroupAutoTransferService(repo))
	router := gin.New()
	router.GET("/groups/:id/auto-transfer", h.GetAutoTransferConfig)
	router.PUT("/groups/:id/auto-transfer", h.UpdateAutoTransferConfig)
	router.GET("/groups/:id/auto-transfer/history", h.ListAutoTransferHistory)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPut, "/groups/1/auto-transfer", strings.NewReader(`{"enabled":true,"standby_group_ids":[]}`))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Contains(t, rec.Body.String(), "GROUP_AUTO_TRANSFER_STANDBY_REQUIRED")

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPut, "/groups/1/auto-transfer", strings.NewReader(`{"enabled":true,"standby_group_ids":[2,2,3],"archive_group_id":4}`))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, []int64{2, 3}, repo.lastStandbys)
	require.NotNil(t, repo.lastPolicy.ArchiveGroupID)
	require.Equal(t, int64(4), *repo.lastPolicy.ArchiveGroupID)

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/groups/1/auto-transfer", nil)
	router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &payload))
	require.Equal(t, float64(1), payload["data"].(map[string]any)["use_group_id"])

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/groups/1/auto-transfer/history?page=1&page_size=20", nil)
	router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), `"source_group_id":2`)
}

func TestGroupAutoTransferHandlerPolicyConfig(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repo := &handlerAutoTransferRepositoryStub{config: &service.GroupAutoTransferConfig{UseGroupID: 1}}
	h := NewGroupHandler(newStubAdminService(), nil, nil)
	h.SetGroupAutoTransferService(service.NewGroupAutoTransferService(repo))
	router := gin.New()
	router.PUT("/groups/:id/auto-transfer", h.UpdateAutoTransferConfig)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPut, "/groups/1/auto-transfer", strings.NewReader(`{
		"enabled": true,
		"standby_group_ids": [2],
		"archive_group_id": 4,
		"end_conditions": ["all_rate_limited", "all_overloaded"],
		"tie_window_seconds": 3600
	}`))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, []service.GroupAutoTransferEndCondition{
		service.GroupAutoTransferEndConditionAllRateLimited,
		service.GroupAutoTransferEndConditionAllOverloaded,
	}, repo.lastPolicy.EndConditions)
	require.Equal(t, 3600, repo.lastPolicy.TieWindowSeconds)
	require.NotNil(t, repo.lastPolicy.ArchiveGroupID)
	require.Equal(t, int64(4), *repo.lastPolicy.ArchiveGroupID)
	require.Contains(t, rec.Body.String(), `"end_conditions":["all_rate_limited","all_overloaded"]`)
	require.Contains(t, rec.Body.String(), `"tie_window_seconds":3600`)
	require.Contains(t, rec.Body.String(), `"archive_group_id":4`)
}

func TestGroupAutoTransferHandlerPolicyValidation(t *testing.T) {
	gin.SetMode(gin.TestMode)

	tests := []struct {
		name   string
		body   string
		reason string
	}{
		{
			name:   "negative tie window",
			body:   `{"enabled":true,"standby_group_ids":[2],"archive_group_id":4,"tie_window_seconds":-1}`,
			reason: "GROUP_AUTO_TRANSFER_TIE_WINDOW_INVALID",
		},
		{
			name:   "unknown end condition",
			body:   `{"enabled":true,"standby_group_ids":[2],"archive_group_id":4,"end_conditions":["unknown"]}`,
			reason: "GROUP_AUTO_TRANSFER_END_CONDITION_INVALID",
		},
		{
			name:   "missing archive group",
			body:   `{"enabled":true,"standby_group_ids":[2]}`,
			reason: "GROUP_AUTO_TRANSFER_ARCHIVE_REQUIRED",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := &handlerAutoTransferRepositoryStub{config: &service.GroupAutoTransferConfig{UseGroupID: 1}}
			h := NewGroupHandler(newStubAdminService(), nil, nil)
			h.SetGroupAutoTransferService(service.NewGroupAutoTransferService(repo))
			router := gin.New()
			router.PUT("/groups/:id/auto-transfer", h.UpdateAutoTransferConfig)

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPut, "/groups/1/auto-transfer", strings.NewReader(tt.body))
			req.Header.Set("Content-Type", "application/json")
			router.ServeHTTP(rec, req)

			require.Equal(t, http.StatusBadRequest, rec.Code)
			require.Contains(t, rec.Body.String(), tt.reason)
		})
	}
}

func TestGroupAutoTransferHandlerOperationsEndpoints(t *testing.T) {
	gin.SetMode(gin.TestMode)
	startedAt := time.Date(2026, 8, 7, 1, 0, 0, 0, time.UTC)
	repo := &handlerAutoTransferRepositoryStub{
		config: &service.GroupAutoTransferConfig{
			UseGroupID:       10,
			Enabled:          true,
			EndConditions:    []service.GroupAutoTransferEndCondition{service.GroupAutoTransferEndConditionAllRateLimited},
			TieWindowSeconds: 3600,
		},
		overview: &service.GroupAutoTransferOperationsOverview{
			Daily: service.GroupAutoTransferOperationDailyMetrics{
				RequestCount:            3,
				TotalTokens:             111,
				ActualCost:              1.23,
				TransferCount:           1,
				TransferredAccountCount: 2,
			},
			CurrentBatch: &service.GroupAutoTransferOperationBatchSummary{ID: 99, SourceGroupID: 20, TargetGroupID: 10, AccountCount: 2, StartedAt: startedAt},
		},
		batches: []service.GroupAutoTransferOperationBatchSummary{{
			ID:              99,
			SourceGroupID:   20,
			SourceGroupName: "standby-b",
			TargetGroupID:   10,
			TargetGroupName: "use-a",
			AccountCount:    2,
			StartedAt:       startedAt,
			RequestCount:    3,
			TotalTokens:     111,
			ActualCost:      1.23,
		}},
		batchDetail: &service.GroupAutoTransferOperationBatchDetail{
			Batch: service.GroupAutoTransferOperationBatchSummary{ID: 99, SourceGroupID: 20, TargetGroupID: 10, StartedAt: startedAt},
			Accounts: []service.GroupAutoTransferOperationBatchAccount{{
				AccountID:     1001,
				AccountName:   "acct-1",
				SourceGroupID: 20,
				RequestCount:  3,
				TotalTokens:   111,
				ActualCost:    1.23,
			}},
		},
	}
	h := NewGroupHandler(newStubAdminService(), nil, nil)
	h.SetGroupAutoTransferService(service.NewGroupAutoTransferService(repo))
	router := gin.New()
	router.GET("/groups/:id/auto-transfer/overview", h.GetAutoTransferOverview)
	router.GET("/groups/:id/auto-transfer/batches", h.ListAutoTransferBatches)
	router.GET("/groups/:id/auto-transfer/batches/:batch_id", h.GetAutoTransferBatchDetail)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/groups/10/auto-transfer/overview?date=2026-08-07&timezone=Asia%2FShanghai&source_group_id=20", nil)
	router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), `"request_count":3`)
	require.Contains(t, rec.Body.String(), `"actual_cost":1.23`)
	require.Contains(t, rec.Body.String(), `"config"`)
	require.Equal(t, time.Date(2026, 8, 6, 16, 0, 0, 0, time.UTC), repo.lastWindow.StartAt)
	require.Equal(t, time.Date(2026, 8, 7, 16, 0, 0, 0, time.UTC), repo.lastWindow.EndAt)
	require.NotNil(t, repo.lastSourceGroupID)
	require.Equal(t, int64(20), *repo.lastSourceGroupID)

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/groups/10/auto-transfer/batches?date=2026-08-07&timezone=UTC&source_group_id=20&page=2&page_size=5", nil)
	router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, 2, repo.lastPage)
	require.Equal(t, 5, repo.lastPageSize)
	require.NotNil(t, repo.lastSourceGroupID)
	require.Equal(t, int64(20), *repo.lastSourceGroupID)
	require.Contains(t, rec.Body.String(), `"items":[`)
	require.Contains(t, rec.Body.String(), `"source_group_name":"standby-b"`)

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/groups/10/auto-transfer/batches/99?date=2026-08-07&timezone=UTC", nil)
	router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, int64(99), repo.lastBatchID)
	require.Contains(t, rec.Body.String(), `"account_id":1001`)
}

func TestGroupAutoTransferHandlerOperationsRejectsInvalidTimezone(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repo := &handlerAutoTransferRepositoryStub{config: &service.GroupAutoTransferConfig{UseGroupID: 10}}
	h := NewGroupHandler(newStubAdminService(), nil, nil)
	h.SetGroupAutoTransferService(service.NewGroupAutoTransferService(repo))
	router := gin.New()
	router.GET("/groups/:id/auto-transfer/overview", h.GetAutoTransferOverview)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/groups/10/auto-transfer/overview?date=2026-08-07&timezone=Mars%2FOlympus", nil)
	router.ServeHTTP(rec, req)

	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Contains(t, rec.Body.String(), "GROUP_AUTO_TRANSFER_OPERATION_TIMEZONE_INVALID")
}

func TestGroupAutoTransferHandlerOperationsRejectsInvalidSourceGroupID(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repo := &handlerAutoTransferRepositoryStub{config: &service.GroupAutoTransferConfig{UseGroupID: 10}}
	h := NewGroupHandler(newStubAdminService(), nil, nil)
	h.SetGroupAutoTransferService(service.NewGroupAutoTransferService(repo))
	router := gin.New()
	router.GET("/groups/:id/auto-transfer/overview", h.GetAutoTransferOverview)

	for _, raw := range []string{"abc", "0", "-1"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/groups/10/auto-transfer/overview?source_group_id="+raw, nil)
		router.ServeHTTP(rec, req)

		require.Equal(t, http.StatusBadRequest, rec.Code)
		require.Contains(t, rec.Body.String(), "GROUP_AUTO_TRANSFER_OPERATION_SOURCE_GROUP_INVALID")
	}
}

func TestGroupAutoTransferHandlerEnrichesGroupRoleFields(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repo := &handlerAutoTransferRepositoryStub{
		roles: map[int64]service.GroupAutoTransferGroupStatus{
			2: {GroupID: 2, Role: service.GroupAutoTransferRoleStandby, UseGroupID: int64PtrForHandlerTest(1), NeedsReplenishment: true},
		},
	}
	h := NewGroupHandler(newStubAdminService(), nil, nil)
	h.SetGroupAutoTransferService(service.NewGroupAutoTransferService(repo))
	router := gin.New()
	router.GET("/groups", h.List)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/groups", nil)
	router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), `"auto_transfer_role":"standby"`)
}

func int64PtrForHandlerTest(value int64) *int64 { return &value }
