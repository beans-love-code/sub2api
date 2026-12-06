package admin

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

// BaiduNetdiskHandler exposes the operator-only configuration surface. OAuth
// credentials never cross this boundary: list DTOs are redacted and complete
// accepts only an OOB authorization code or callback URL.
type BaiduNetdiskHandler struct {
	accounts         *service.BaiduNetdiskService
	groups           *service.BaiduNetdiskModelGroupService
	allocator        baiduNetdiskUploadAllocator
	uploads          service.BaiduNetdiskUploadRepository
	runtimeSettings  baiduNetdiskRuntimeSettings
	uploadRounds     baiduNetdiskUploadRoundReader
	uploadController baiduNetdiskUploadController
}

type baiduNetdiskUploadAllocator interface {
	RunOnce(context.Context, int) (int, error)
	UnmatchedCounts(context.Context) (map[string]int64, error)
	RouteUnmatched(context.Context, []string, int) (service.BaiduNetdiskUploadRoutingResult, error)
}

type baiduNetdiskJobRetryer interface {
	RetryJob(context.Context, int64) (service.BaiduNetdiskUploadRetryResult, error)
}

type baiduNetdiskRuntimeSettings interface {
	Snapshot(context.Context) (service.BaiduNetdiskRuntimeSettings, error)
	Update(context.Context, service.BaiduNetdiskRuntimeSettingsUpdate) (service.BaiduNetdiskRuntimeSettings, error)
}

type baiduNetdiskUploadRoundReader interface {
	Get(context.Context, int64) (service.BaiduNetdiskUploadRound, error)
}

type baiduNetdiskActiveUploadRoundReader interface {
	Active(context.Context) (service.BaiduNetdiskUploadRound, bool, error)
}

type baiduNetdiskUploadController interface {
	StartManualRound(context.Context, int64) (service.BaiduNetdiskUploadRound, bool, error)
	Status(context.Context) (service.BaiduNetdiskUploadControllerStatus, error)
}

type baiduNetdiskJobRequeuedResponse struct {
	Disposition service.BaiduNetdiskUploadRetryDisposition `json:"disposition"`
	Job         service.BaiduNetdiskUploadJob              `json:"job"`
}

type baiduNetdiskReplanningResponse struct {
	Disposition     service.BaiduNetdiskUploadRetryDisposition `json:"disposition"`
	RetiredJobID    int64                                      `json:"retired_job_id"`
	RequeuedItemIDs []int64                                    `json:"requeued_item_ids"`
}

type baiduNetdiskModelGroupWriteResponse struct {
	service.BaiduNetdiskModelGroup
	RoutingWarning string `json:"routing_warning"`
}

func NewBaiduNetdiskHandler(accounts *service.BaiduNetdiskService, groups *service.BaiduNetdiskModelGroupService, allocator *service.RequestAuditUploadAllocator, uploads service.BaiduNetdiskUploadRepository) *BaiduNetdiskHandler {
	return NewBaiduNetdiskHandlerWithAutomation(accounts, groups, allocator, uploads, nil, nil, nil)
}

func NewBaiduNetdiskHandlerWithAutomation(
	accounts *service.BaiduNetdiskService,
	groups *service.BaiduNetdiskModelGroupService,
	allocator *service.RequestAuditUploadAllocator,
	uploads service.BaiduNetdiskUploadRepository,
	runtimeSettings baiduNetdiskRuntimeSettings,
	uploadRounds baiduNetdiskUploadRoundReader,
	uploadController baiduNetdiskUploadController,
) *BaiduNetdiskHandler {
	var uploadAllocator baiduNetdiskUploadAllocator
	if allocator != nil {
		uploadAllocator = allocator
	}
	return &BaiduNetdiskHandler{
		accounts:         accounts,
		groups:           groups,
		allocator:        uploadAllocator,
		uploads:          uploads,
		runtimeSettings:  runtimeSettings,
		uploadRounds:     uploadRounds,
		uploadController: uploadController,
	}
}

type baiduAccountConfigRequest struct {
	Name                  string                              `json:"name"`
	AppKey                string                              `json:"app_key"`
	SecretKey             string                              `json:"secret_key"`
	RedirectURI           string                              `json:"redirect_uri"`
	AccountTypeMode       service.BaiduNetdiskAccountTypeMode `json:"account_type_mode"`
	ConfiguredAccountType string                              `json:"configured_account_type"`
	RemoteRoot            string                              `json:"remote_root"`
	UploadConcurrency     int                                 `json:"upload_concurrency"`
	PartSizeBytes         int64                               `json:"part_size_bytes"`
	Version               int64                               `json:"version"`
}

func (r baiduAccountConfigRequest) serviceInput() service.BaiduNetdiskAccountConfigInput {
	return service.BaiduNetdiskAccountConfigInput{
		Name:                  r.Name,
		AppKey:                r.AppKey,
		SecretKey:             r.SecretKey,
		RedirectURI:           r.RedirectURI,
		AccountTypeMode:       r.AccountTypeMode,
		ConfiguredAccountType: r.ConfiguredAccountType,
		RemoteRoot:            r.RemoteRoot,
		UploadConcurrency:     r.UploadConcurrency,
		PartSizeBytes:         r.PartSizeBytes,
		Version:               r.Version,
	}
}

type baiduAuthorizationRequest struct {
	AccountID int64 `json:"account_id"`
}

type baiduAuthorizationCompleteRequest struct {
	State string `json:"state" binding:"required"`
	Code  string `json:"code" binding:"required"`
}

type baiduEnabledRequest struct {
	Enabled bool `json:"enabled"`
}

type baiduRemoteRootRequest struct {
	RemoteRoot string `json:"remote_root" binding:"required"`
}

type baiduModelGroupRequest struct {
	Name      string   `json:"name" binding:"required"`
	AccountID int64    `json:"account_id" binding:"required"`
	RemoteDir string   `json:"remote_dir"`
	Enabled   *bool    `json:"enabled"`
	Models    []string `json:"models" binding:"required"`
}

type baiduUnmatchedRoutingRetryRequest struct {
	Models []string `json:"models"`
	Limit  int      `json:"limit"`
}

const (
	baiduUnmatchedRoutingMaxModels    = 200
	baiduUnmatchedRoutingDefaultLimit = 100
	baiduUnmatchedRoutingMaxLimit     = 1000
)

func (h *BaiduNetdiskHandler) ListAccounts(c *gin.Context) {
	if h == nil || h.accounts == nil {
		response.InternalError(c, "Baidu Netdisk service is unavailable")
		return
	}
	items, err := h.accounts.ListAccounts(c.Request.Context())
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	response.Success(c, items)
}

func (h *BaiduNetdiskHandler) CreateAccountConfig(c *gin.Context) {
	if h == nil || h.accounts == nil {
		response.InternalError(c, "Baidu Netdisk service is unavailable")
		return
	}
	var request baiduAccountConfigRequest
	if err := c.ShouldBindJSON(&request); err != nil {
		response.BadRequest(c, "Invalid account configuration")
		return
	}
	account, err := h.accounts.CreateAccountConfig(c.Request.Context(), request.serviceInput())
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	middleware.SetAuditExtra(c, map[string]any{"account_id": account.ID})
	response.Success(c, account)
}

func (h *BaiduNetdiskHandler) GetAccountConfig(c *gin.Context) {
	if h == nil || h.accounts == nil {
		response.InternalError(c, "Baidu Netdisk service is unavailable")
		return
	}
	id, ok := baiduIDParam(c)
	if !ok {
		return
	}
	account, err := h.accounts.GetAccountConfig(c.Request.Context(), id)
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	response.Success(c, account)
}

func (h *BaiduNetdiskHandler) UpdateAccountConfig(c *gin.Context) {
	if h == nil || h.accounts == nil {
		response.InternalError(c, "Baidu Netdisk service is unavailable")
		return
	}
	id, ok := baiduIDParam(c)
	if !ok {
		return
	}
	var request baiduAccountConfigRequest
	if err := c.ShouldBindJSON(&request); err != nil {
		response.BadRequest(c, "Invalid account configuration")
		return
	}
	account, err := h.accounts.UpdateAccountConfig(c.Request.Context(), id, request.serviceInput())
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	middleware.SetAuditExtra(c, map[string]any{"account_id": account.ID, "config_version": account.Version})
	response.Success(c, account)
}

func (h *BaiduNetdiskHandler) GetRuntimeSettings(c *gin.Context) {
	if h == nil || h.runtimeSettings == nil {
		response.InternalError(c, "Baidu Netdisk runtime settings are unavailable")
		return
	}
	settings, err := h.runtimeSettings.Snapshot(c.Request.Context())
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	response.Success(c, settings)
}

func (h *BaiduNetdiskHandler) UpdateRuntimeSettings(c *gin.Context) {
	if h == nil || h.runtimeSettings == nil {
		response.InternalError(c, "Baidu Netdisk runtime settings are unavailable")
		return
	}
	var request service.BaiduNetdiskRuntimeSettingsUpdate
	if err := c.ShouldBindJSON(&request); err != nil {
		response.BadRequest(c, "Invalid runtime settings")
		return
	}
	settings, err := h.runtimeSettings.Update(c.Request.Context(), request)
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	middleware.SetAuditExtra(c, map[string]any{"enabled": settings.AutoUploadEnabled})
	response.Success(c, settings)
}

func (h *BaiduNetdiskHandler) CreateUploadRound(c *gin.Context) {
	if h == nil || h.uploadController == nil {
		response.InternalError(c, "Baidu Netdisk upload controller is unavailable")
		return
	}
	subject, ok := middleware.GetAuthSubjectFromContext(c)
	if !ok || subject.UserID <= 0 {
		response.Unauthorized(c, "Unauthorized")
		return
	}
	round, created, err := h.uploadController.StartManualRound(c.Request.Context(), subject.UserID)
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	middleware.SetAuditExtra(c, map[string]any{"round_id": round.ID, "created": created})
	response.Success(c, gin.H{"round_id": round.ID, "created": created, "round": round})
}

func (h *BaiduNetdiskHandler) GetActiveUploadRound(c *gin.Context) {
	if h == nil {
		response.InternalError(c, "Baidu Netdisk upload round service is unavailable")
		return
	}
	reader, ok := h.uploadRounds.(baiduNetdiskActiveUploadRoundReader)
	if !ok || reader == nil {
		response.InternalError(c, "Baidu Netdisk upload round service is unavailable")
		return
	}
	round, active, err := reader.Active(c.Request.Context())
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	if !active {
		response.Success(c, gin.H{"active": false})
		return
	}
	response.Success(c, gin.H{"active": true, "round": round})
}

func (h *BaiduNetdiskHandler) GetUploadRound(c *gin.Context) {
	if h == nil || h.uploadRounds == nil {
		response.InternalError(c, "Baidu Netdisk upload round service is unavailable")
		return
	}
	id, ok := baiduIDParam(c)
	if !ok {
		return
	}
	round, err := h.uploadRounds.Get(c.Request.Context(), id)
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	response.Success(c, round)
}

func (h *BaiduNetdiskHandler) GetUploadStatus(c *gin.Context) {
	if h == nil || h.uploadController == nil {
		response.InternalError(c, "Baidu Netdisk upload controller is unavailable")
		return
	}
	status, err := h.uploadController.Status(c.Request.Context())
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	response.Success(c, status)
}

func (h *BaiduNetdiskHandler) BeginAuthorization(c *gin.Context) {
	if h == nil || h.accounts == nil {
		response.InternalError(c, "Baidu Netdisk service is unavailable")
		return
	}
	var request baiduAuthorizationRequest
	if err := c.ShouldBindJSON(&request); err != nil {
		response.BadRequest(c, "Invalid authorization request")
		return
	}
	subject, ok := middleware.GetAuthSubjectFromContext(c)
	if !ok || subject.UserID <= 0 {
		response.Unauthorized(c, "Unauthorized")
		return
	}
	result, err := h.accounts.BeginAuthorization(c.Request.Context(), subject.UserID, request.AccountID)
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	response.Success(c, result)
}

func (h *BaiduNetdiskHandler) CompleteAuthorization(c *gin.Context) {
	if h == nil || h.accounts == nil {
		response.InternalError(c, "Baidu Netdisk service is unavailable")
		return
	}
	var request baiduAuthorizationCompleteRequest
	if err := c.ShouldBindJSON(&request); err != nil {
		response.BadRequest(c, "Invalid authorization completion")
		return
	}
	subject, ok := middleware.GetAuthSubjectFromContext(c)
	if !ok || subject.UserID <= 0 {
		response.Unauthorized(c, "Unauthorized")
		return
	}
	account, err := h.accounts.CompleteAuthorizationForAdmin(c.Request.Context(), subject.UserID, request.State, request.Code)
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	middleware.SetAuditExtra(c, map[string]any{"account_id": account.ID, "authorized": true})
	response.Success(c, account)
}

func (h *BaiduNetdiskHandler) SetEnabled(c *gin.Context) {
	if h == nil || h.accounts == nil {
		response.InternalError(c, "Baidu Netdisk service is unavailable")
		return
	}
	id, ok := baiduIDParam(c)
	if !ok {
		return
	}
	var request baiduEnabledRequest
	if err := c.ShouldBindJSON(&request); err != nil {
		response.BadRequest(c, "Invalid enable setting")
		return
	}
	if err := h.accounts.SetEnabled(c.Request.Context(), id, request.Enabled); err != nil {
		baiduNetdiskError(c, err)
		return
	}
	middleware.SetAuditExtra(c, map[string]any{"account_id": id, "enabled": request.Enabled})
	response.Success(c, gin.H{"id": id, "enabled": request.Enabled})
}

func (h *BaiduNetdiskHandler) SetRemoteRoot(c *gin.Context) {
	if h == nil || h.accounts == nil {
		response.InternalError(c, "Baidu Netdisk service is unavailable")
		return
	}
	id, ok := baiduIDParam(c)
	if !ok {
		return
	}
	var request baiduRemoteRootRequest
	if err := c.ShouldBindJSON(&request); err != nil {
		response.BadRequest(c, "Invalid remote root")
		return
	}
	if err := h.accounts.SetRemoteRoot(c.Request.Context(), id, request.RemoteRoot); err != nil {
		baiduNetdiskError(c, err)
		return
	}
	clean, _ := service.NormalizeBaiduNetdiskRemoteRoot(request.RemoteRoot)
	middleware.SetAuditExtra(c, map[string]any{"account_id": id, "remote_root": clean})
	response.Success(c, gin.H{"id": id, "remote_root": clean})
}

func (h *BaiduNetdiskHandler) ListGroups(c *gin.Context) {
	if h == nil || h.groups == nil {
		response.InternalError(c, "Baidu Netdisk model group service is unavailable")
		return
	}
	items, err := h.groups.List(c.Request.Context())
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	response.Success(c, items)
}

func (h *BaiduNetdiskHandler) CreateGroup(c *gin.Context) { h.writeGroup(c, 0) }
func (h *BaiduNetdiskHandler) UpdateGroup(c *gin.Context) {
	id, ok := baiduIDParam(c)
	if !ok {
		return
	}
	h.writeGroup(c, id)
}

func (h *BaiduNetdiskHandler) writeGroup(c *gin.Context, id int64) {
	if h == nil || h.groups == nil {
		response.InternalError(c, "Baidu Netdisk model group service is unavailable")
		return
	}
	var request baiduModelGroupRequest
	if err := c.ShouldBindJSON(&request); err != nil {
		response.BadRequest(c, "Invalid model group")
		return
	}
	enabled := true
	if request.Enabled != nil {
		enabled = *request.Enabled
	}
	group := service.BaiduNetdiskModelGroup{ID: id, Name: strings.TrimSpace(request.Name), AccountID: request.AccountID, RemoteDir: strings.TrimSpace(request.RemoteDir), Enabled: enabled, Models: request.Models}
	var result service.BaiduNetdiskModelGroup
	var err error
	if id == 0 {
		result, err = h.groups.Create(c.Request.Context(), group)
	} else {
		result, err = h.groups.Update(c.Request.Context(), group)
	}
	if err != nil {
		var routingWarning *service.BaiduNetdiskModelGroupRoutingWarning
		if result.ID > 0 && errors.As(err, &routingWarning) {
			middleware.SetAuditExtra(c, map[string]any{
				"model_group_id":  result.ID,
				"account_id":      result.AccountID,
				"routing_warning": true,
			})
			response.Success(c, baiduNetdiskModelGroupWriteResponse{
				BaiduNetdiskModelGroup: result,
				RoutingWarning:         routingWarning.UserMessage(),
			})
			return
		}
		baiduNetdiskError(c, err)
		return
	}
	middleware.SetAuditExtra(c, map[string]any{"model_group_id": result.ID, "account_id": result.AccountID})
	response.Success(c, result)
}

func (h *BaiduNetdiskHandler) DeleteGroup(c *gin.Context) {
	if h == nil || h.groups == nil {
		response.InternalError(c, "Baidu Netdisk model group service is unavailable")
		return
	}
	id, ok := baiduIDParam(c)
	if !ok {
		return
	}
	if err := h.groups.Delete(c.Request.Context(), id); err != nil {
		baiduNetdiskError(c, err)
		return
	}
	middleware.SetAuditExtra(c, map[string]any{"model_group_id": id})
	response.Success(c, gin.H{"id": id})
}

func (h *BaiduNetdiskHandler) Scan(c *gin.Context) {
	if h == nil || h.allocator == nil {
		response.InternalError(c, "Baidu Netdisk upload allocator is unavailable")
		return
	}
	count, err := h.allocator.RunOnce(c.Request.Context(), 500)
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	unmatched, err := h.allocator.UnmatchedCounts(c.Request.Context())
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	middleware.SetAuditExtra(c, map[string]any{"allocated": count})
	response.Success(c, gin.H{"allocated": count, "unmatched_models": unmatched})
}

func (h *BaiduNetdiskHandler) ListUnmatchedRouting(c *gin.Context) {
	if h == nil || h.allocator == nil {
		response.InternalError(c, "Baidu Netdisk upload allocator is unavailable")
		return
	}
	unmatched, err := h.allocator.UnmatchedCounts(c.Request.Context())
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	response.Success(c, gin.H{"unmatched_models": unmatched})
}

func (h *BaiduNetdiskHandler) RetryUnmatchedRouting(c *gin.Context) {
	var request baiduUnmatchedRoutingRetryRequest
	if err := c.ShouldBindJSON(&request); err != nil {
		response.BadRequest(c, "Invalid unmatched routing request")
		return
	}
	if len(request.Models) > baiduUnmatchedRoutingMaxModels {
		response.BadRequest(c, "Too many models")
		return
	}
	normalizedModels, err := normalizeBaiduUnmatchedRoutingModels(request.Models)
	if err != nil {
		response.BadRequest(c, "Invalid unmatched routing request")
		return
	}
	if h == nil || h.allocator == nil {
		response.InternalError(c, "Baidu Netdisk upload allocator is unavailable")
		return
	}
	limit := request.Limit
	if limit <= 0 || limit > baiduUnmatchedRoutingMaxLimit {
		limit = baiduUnmatchedRoutingDefaultLimit
	}
	result, err := h.allocator.RouteUnmatched(c.Request.Context(), normalizedModels, limit)
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	models, requestedCount, filterCount, filterHash := summarizeBaiduUnmatchedRoutingModels(request.Models)
	middleware.SetAuditExtra(c, map[string]any{
		"models":          models,
		"requested_count": requestedCount,
		"filter_count":    filterCount,
		"filter_hash":     filterHash,
		"limit":           limit,
		"routed":          result.Routed,
		"paused":          result.Paused,
	})
	data := gin.H{
		"routed": result.Routed,
		"paused": result.Paused,
	}
	unmatched, err := h.allocator.UnmatchedCounts(c.Request.Context())
	if err != nil {
		data["warning"] = "unmatched model statistics are temporarily unavailable"
	} else {
		data["unmatched_models"] = unmatched
	}
	response.Success(c, data)
}

func normalizeBaiduUnmatchedRoutingModels(models []string) ([]string, error) {
	if len(models) == 0 {
		return nil, nil
	}
	set := make(map[string]struct{}, len(models))
	for _, model := range models {
		if model = strings.TrimSpace(model); model != "" {
			set[model] = struct{}{}
		}
	}
	if len(set) == 0 {
		return nil, errors.New("non-empty model filter must contain a model")
	}
	normalized := make([]string, 0, len(set))
	for model := range set {
		normalized = append(normalized, model)
	}
	sort.Strings(normalized)
	return normalized, nil
}

func summarizeBaiduUnmatchedRoutingModels(models []string) (string, int, int, string) {
	set := make(map[string]struct{}, len(models))
	for _, model := range models {
		if model = strings.TrimSpace(model); model != "" {
			set[model] = struct{}{}
		}
	}
	normalized := make([]string, 0, len(set))
	for model := range set {
		normalized = append(normalized, model)
	}
	sort.Strings(normalized)
	summary := strings.Join(normalized, ",")
	canonical, _ := json.Marshal(normalized) // []string contains no unsupported JSON values.
	digest := sha256.Sum256(canonical)
	return summary, len(models), len(normalized), hex.EncodeToString(digest[:])
}

func (h *BaiduNetdiskHandler) ListJobs(c *gin.Context) {
	if h == nil || h.uploads == nil {
		response.InternalError(c, "Baidu Netdisk upload repository is unavailable")
		return
	}
	accountID, _ := strconv.ParseInt(strings.TrimSpace(c.Query("account_id")), 10, 64)
	statuses := make([]service.BaiduNetdiskUploadJobStatus, 0)
	for _, value := range strings.Split(c.Query("status"), ",") {
		if value = strings.TrimSpace(value); value != "" {
			statuses = append(statuses, service.BaiduNetdiskUploadJobStatus(value))
		}
	}
	items, err := h.uploads.ListJobs(c.Request.Context(), accountID, statuses, 200)
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	response.Success(c, items)
}

func (h *BaiduNetdiskHandler) Summary(c *gin.Context) {
	if h == nil || h.uploads == nil {
		response.InternalError(c, "Baidu Netdisk upload repository is unavailable")
		return
	}
	repository, ok := h.uploads.(service.BaiduNetdiskUploadSummaryRepository)
	if !ok {
		response.InternalError(c, "Baidu Netdisk upload summary is unavailable")
		return
	}
	summary, err := repository.GetUploadSummary(c.Request.Context())
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	response.Success(c, summary)
}

func (h *BaiduNetdiskHandler) RetryJob(c *gin.Context) {
	if h == nil || h.uploads == nil {
		response.InternalError(c, "Baidu Netdisk upload repository is unavailable")
		return
	}
	id, ok := baiduIDParam(c)
	if !ok {
		return
	}
	retryer, ok := h.uploads.(baiduNetdiskJobRetryer)
	if !ok {
		response.InternalError(c, "Baidu Netdisk upload retry is unavailable")
		return
	}
	result, err := retryer.RetryJob(c.Request.Context(), id)
	if err != nil {
		baiduNetdiskError(c, err)
		return
	}
	switch result.Disposition {
	case service.BaiduNetdiskUploadRetryJobRequeued:
		if result.Job == nil || result.Job.ID != id ||
			(result.Job.Status != service.BaiduUploadJobReady && result.Job.Status != service.BaiduUploadJobPackaging) ||
			result.RetiredJobID != 0 || len(result.RequeuedItemIDs) != 0 {
			response.InternalError(c, "Baidu Netdisk upload retry returned an invalid result")
			return
		}
		middleware.SetAuditExtra(c, map[string]any{
			"upload_job_id": result.Job.ID,
			"status":        string(result.Job.Status),
			"disposition":   string(result.Disposition),
		})
		response.Success(c, baiduNetdiskJobRequeuedResponse{
			Disposition: result.Disposition,
			Job:         *result.Job,
		})
	case service.BaiduNetdiskUploadRetryRequeuedForReplanning:
		if result.Job != nil || result.RetiredJobID != id || len(result.RequeuedItemIDs) == 0 {
			response.InternalError(c, "Baidu Netdisk upload retry returned an invalid result")
			return
		}
		middleware.SetAuditExtra(c, map[string]any{
			"retired_job_id":    result.RetiredJobID,
			"requeued_item_ids": baiduNetdiskAuditItemIDs(result.RequeuedItemIDs),
			"disposition":       string(result.Disposition),
		})
		response.Accepted(c, baiduNetdiskReplanningResponse{
			Disposition:     result.Disposition,
			RetiredJobID:    result.RetiredJobID,
			RequeuedItemIDs: append([]int64(nil), result.RequeuedItemIDs...),
		})
	default:
		response.InternalError(c, "Baidu Netdisk upload retry returned an invalid result")
	}
}

func baiduNetdiskAuditItemIDs(itemIDs []int64) string {
	values := make([]string, 0, len(itemIDs))
	for _, itemID := range itemIDs {
		values = append(values, strconv.FormatInt(itemID, 10))
	}
	return strings.Join(values, ",")
}

func baiduIDParam(c *gin.Context) (int64, bool) {
	id, err := strconv.ParseInt(strings.TrimSpace(c.Param("id")), 10, 64)
	if err != nil || id <= 0 {
		response.Error(c, http.StatusBadRequest, "Invalid id")
		return 0, false
	}
	return id, true
}

func baiduNetdiskError(c *gin.Context, err error) {
	if err == nil {
		return
	}
	if errors.Is(err, sql.ErrNoRows) {
		response.NotFound(c, "百度网盘资源不存在")
		return
	}
	message := strings.ToLower(err.Error())
	if strings.Contains(message, "already belongs") || strings.Contains(message, "already bound") || strings.Contains(message, "conflict") || strings.Contains(message, "unique") || strings.Contains(message, "foreign key") {
		response.Error(c, http.StatusConflict, "百度网盘配置冲突")
		return
	}
	for _, marker := range []string{"required", "invalid", "must be", "does not contain", "format", "expired", "state", "authorization code", "not authorized", "escapes root", "under /apps/"} {
		if strings.Contains(message, marker) {
			response.BadRequest(c, "百度网盘请求参数无效")
			return
		}
	}
	response.ErrorFrom(c, err)
}
