package admin

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

type RequestAuditHandler struct {
	manager      *requestaudit.Manager
	repository   requestaudit.Repository
	modelCatalog requestAuditModelCatalog
}

type requestAuditModelCatalog interface {
	List(context.Context, []string) ([]service.RequestAuditModelGroup, error)
}

type requestAuditDeleteResult struct {
	DeletedIndexes int      `json:"deleted_indexes"`
	DeletedFiles   int      `json:"deleted_files"`
	Warnings       []string `json:"warnings,omitempty"`
}

type requestAuditExportRequest struct {
	Filter      requestaudit.FileFilter `json:"filter"`
	TargetBytes int64                   `json:"target_bytes"`
}

type requestAuditDeleteRequest struct {
	IDs []int64 `json:"ids"`
}

const maxRequestAuditJSONBytes int64 = 1 << 20

type requestAuditStaticConfigView struct {
	Enabled               bool   `json:"enabled"`
	FailureMode           string `json:"failure_mode"`
	WorkerCount           int    `json:"worker_count"`
	QueueSize             int    `json:"queue_size"`
	MaxRecordBytes        int64  `json:"max_record_bytes"`
	StaleOpenAfterSeconds int    `json:"stale_open_after_seconds"`
	ScanIntervalSeconds   int    `json:"scan_interval_seconds"`
}

func NewRequestAuditHandler(manager *requestaudit.Manager, repository requestaudit.Repository, modelCatalog requestAuditModelCatalog) *RequestAuditHandler {
	return &RequestAuditHandler{manager: manager, repository: repository, modelCatalog: modelCatalog}
}

func (h *RequestAuditHandler) adminSessionOnly(c *gin.Context) bool {
	if c.GetString("auth_method") == service.AuditAuthMethodAdminAPIKey {
		response.Forbidden(c, "Request audit requires an administrator session")
		return false
	}
	subject, ok := middleware.GetAuthSubjectFromContext(c)
	role, roleOK := middleware.GetUserRoleFromContext(c)
	if !ok || subject.UserID <= 0 || !roleOK || role != service.RoleAdmin {
		response.Forbidden(c, "Only administrators can access request audit")
		return false
	}
	return true
}

func (h *RequestAuditHandler) repositoryAvailable(c *gin.Context) bool {
	if h.repository != nil {
		return true
	}
	response.InternalError(c, "Request audit repository is unavailable")
	return false
}

func (h *RequestAuditHandler) Config(c *gin.Context) {
	if !h.adminSessionOnly(c) {
		return
	}
	if h.manager == nil {
		response.InternalError(c, "Request audit manager is unavailable")
		return
	}
	var runtime requestaudit.RuntimeConfig
	if h.manager != nil && h.manager.Snapshot() != nil {
		runtime = h.manager.Snapshot().RuntimeConfig()
	} else {
		runtime = requestaudit.DefaultRuntimeConfig()
	}
	static := h.manager.StaticConfig()
	response.Success(c, gin.H{"static": requestAuditStaticConfigView{
		Enabled: static.Enabled, FailureMode: static.FailureMode, WorkerCount: static.WorkerCount,
		QueueSize: static.QueueSize, MaxRecordBytes: static.MaxRecordBytes,
		StaleOpenAfterSeconds: static.StaleOpenAfterSeconds, ScanIntervalSeconds: static.ScanIntervalSeconds,
	}, "runtime": runtime})
}

func (h *RequestAuditHandler) UpdateConfig(c *gin.Context) {
	if !h.adminSessionOnly(c) {
		return
	}
	if h.manager == nil {
		response.InternalError(c, "Request audit manager is unavailable")
		return
	}
	const maxRuntimeConfigBytes = 1 << 20
	payload, err := io.ReadAll(io.LimitReader(c.Request.Body, maxRuntimeConfigBytes+1))
	if err != nil || len(payload) > maxRuntimeConfigBytes {
		response.BadRequest(c, "Invalid request audit runtime config")
		return
	}
	runtime, err := requestaudit.DecodeRuntimeConfig(string(payload))
	if err != nil {
		response.BadRequest(c, "Invalid request audit runtime config")
		return
	}
	updated, err := h.manager.UpdateRuntimeConfig(c.Request.Context(), runtime)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	middleware.SetAuditExtra(c, map[string]any{
		"enabled": updated.CaptureEnabled(), "retention_days": updated.RetentionDays(),
	})
	response.Success(c, updated.RuntimeConfig())
}

func (h *RequestAuditHandler) Status(c *gin.Context) {
	if !h.adminSessionOnly(c) {
		return
	}
	if h.manager == nil {
		response.InternalError(c, "Request audit manager is unavailable")
		return
	}
	response.Success(c, h.manager.ProcessingStatus())
}

func (h *RequestAuditHandler) Models(c *gin.Context) {
	if !h.adminSessionOnly(c) {
		return
	}
	if h.manager == nil {
		response.InternalError(c, "Request audit manager is unavailable")
		return
	}
	if h.modelCatalog == nil {
		response.InternalError(c, "Request audit model catalog is unavailable")
		return
	}
	runtimeModels := h.manager.Snapshot().RuntimeConfig().ModelAllowlist
	groups, err := h.modelCatalog.List(c.Request.Context(), runtimeModels)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, groups)
}

func (h *RequestAuditHandler) Summary(c *gin.Context) {
	if !h.adminSessionOnly(c) || !h.repositoryAvailable(c) {
		return
	}
	filter, ok := parseFileFilter(c)
	if !ok {
		return
	}
	summary, err := h.repository.Summary(c.Request.Context(), filter)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, summary)
}

func (h *RequestAuditHandler) Tree(c *gin.Context) {
	if !h.adminSessionOnly(c) || !h.repositoryAvailable(c) {
		return
	}
	filter, ok := parseFileFilter(c)
	if !ok {
		return
	}
	items, err := h.repository.Tree(c.Request.Context(), filter)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, items)
}

func (h *RequestAuditHandler) Nodes(c *gin.Context) {
	if !h.adminSessionOnly(c) || !h.repositoryAvailable(c) {
		return
	}
	filter, ok := parseFileFilter(c)
	if !ok {
		return
	}
	items, err := h.repository.Nodes(c.Request.Context(), filter)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, items)
}

func (h *RequestAuditHandler) Files(c *gin.Context) {
	if !h.adminSessionOnly(c) || !h.repositoryAvailable(c) {
		return
	}
	filter, ok := parseFileFilter(c)
	if !ok {
		return
	}
	page, pageSize, valid := parsePagination(c)
	if !valid {
		return
	}
	filter.Limit = pageSize
	filter.Offset = (page - 1) * pageSize
	items, err := h.repository.List(c.Request.Context(), filter)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Paginated(c, items.Items, items.Total, page, pageSize)
}

func (h *RequestAuditHandler) FileDetail(c *gin.Context) {
	if !h.adminSessionOnly(c) || !h.repositoryAvailable(c) {
		return
	}
	id, err := strconv.ParseInt(strings.TrimSpace(c.Param("id")), 10, 64)
	if err != nil || id <= 0 {
		response.BadRequest(c, "Invalid file id")
		return
	}
	index, err := h.repository.GetByID(c.Request.Context(), id)
	if errors.Is(err, sql.ErrNoRows) {
		response.NotFound(c, "Request audit file not found")
		return
	}
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	if h.manager == nil {
		response.InternalError(c, "Request audit manager is unavailable")
		return
	}
	payload, err := h.manager.ReadIndexedFile(c.Request.Context(), index)
	if err != nil {
		if errors.Is(err, requestaudit.ErrUnsafeFilePath) {
			response.BadRequest(c, "Invalid request audit file path")
			return
		}
		if errors.Is(err, os.ErrNotExist) {
			response.NotFound(c, "Request audit file is missing")
			return
		}
		response.ErrorFrom(c, err)
		return
	}
	record, err := requestaudit.ValidateRecordFile(payload, index)
	if err != nil {
		response.Error(c, http.StatusConflict, "Request audit file failed integrity validation")
		return
	}
	middleware.SetAuditExtra(c, map[string]any{"file_id": index.ID})
	response.Success(c, gin.H{"index": index, "record": record})
}

func (h *RequestAuditHandler) Delete(c *gin.Context) {
	if !h.adminSessionOnly(c) || !h.repositoryAvailable(c) {
		return
	}
	id, err := strconv.ParseInt(strings.TrimSpace(c.Param("id")), 10, 64)
	if err != nil || id <= 0 {
		response.BadRequest(c, "Invalid file id")
		return
	}
	if h.manager == nil {
		response.InternalError(c, "Request audit manager is unavailable")
		return
	}
	index, err := h.repository.GetByID(c.Request.Context(), id)
	if errors.Is(err, sql.ErrNoRows) {
		response.NotFound(c, "Request audit file not found")
		return
	}
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	result, err := h.deleteIndexes(c, []requestaudit.FileIndex{index})
	if err != nil {
		h.writeDeleteError(c, err)
		return
	}
	middleware.SetAuditExtra(c, map[string]any{
		"file_id": id, "deleted_files": result.DeletedFiles, "deleted_indexes": result.DeletedIndexes,
	})
	response.Success(c, result)
}

func (h *RequestAuditHandler) DeleteMany(c *gin.Context) {
	if !h.adminSessionOnly(c) || !h.repositoryAvailable(c) {
		return
	}
	if h.manager == nil {
		response.InternalError(c, "Request audit manager is unavailable")
		return
	}
	var payload requestAuditDeleteRequest
	if err := decodeRequestAuditJSON(c.Request.Body, &payload); err != nil {
		response.BadRequest(c, "Invalid request audit file ids")
		return
	}
	if len(payload.IDs) == 0 || len(payload.IDs) > 500 {
		response.BadRequest(c, "Invalid request audit file ids")
		return
	}
	seen := make(map[int64]struct{}, len(payload.IDs))
	items := make([]requestaudit.FileIndex, 0, len(payload.IDs))
	for _, id := range payload.IDs {
		if id <= 0 {
			response.BadRequest(c, "Invalid request audit file ids")
			return
		}
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		item, err := h.repository.GetByID(c.Request.Context(), id)
		if errors.Is(err, sql.ErrNoRows) {
			response.NotFound(c, "Request audit file not found")
			return
		}
		if err != nil {
			response.ErrorFrom(c, err)
			return
		}
		items = append(items, item)
	}
	result, err := h.deleteIndexes(c, items)
	if err != nil {
		h.writeDeleteError(c, err)
		return
	}
	middleware.SetAuditExtra(c, map[string]any{
		"requested_count": len(items), "deleted_files": result.DeletedFiles, "deleted_indexes": result.DeletedIndexes,
	})
	response.Success(c, result)
}

func (h *RequestAuditHandler) DeleteByFilter(c *gin.Context) {
	if !h.adminSessionOnly(c) || !h.repositoryAvailable(c) {
		return
	}
	filter, ok := parseFileFilter(c)
	if !ok {
		return
	}
	if !hasFileFilter(filter) && !strings.EqualFold(strings.TrimSpace(c.Query("all")), "true") {
		response.BadRequest(c, "A filter or all=true confirmation is required")
		return
	}
	if h.manager == nil {
		response.InternalError(c, "Request audit manager is unavailable")
		return
	}
	filter.Limit = 500
	filter.Offset = 0
	result := requestAuditDeleteResult{}
	for {
		page, err := h.repository.List(c.Request.Context(), filter)
		if err != nil {
			response.ErrorFrom(c, err)
			return
		}
		if len(page.Items) == 0 {
			break
		}
		batch, err := h.deleteIndexes(c, page.Items)
		if err != nil {
			h.writeDeleteError(c, err)
			return
		}
		result.DeletedIndexes += batch.DeletedIndexes
		result.DeletedFiles += batch.DeletedFiles
		result.Warnings = append(result.Warnings, batch.Warnings...)
		if len(page.Items) < filter.Limit {
			break
		}
	}
	middleware.SetAuditExtra(c, map[string]any{
		"deleted_files": result.DeletedFiles, "deleted_indexes": result.DeletedIndexes,
	})
	response.Success(c, result)
}

func (h *RequestAuditHandler) deleteIndexes(c *gin.Context, items []requestaudit.FileIndex) (requestAuditDeleteResult, error) {
	deleted, err := h.manager.DeleteFiles(c.Request.Context(), items)
	return requestAuditDeleteResult{
		DeletedIndexes: deleted.DeletedIndexes,
		DeletedFiles:   deleted.DeletedFiles,
		Warnings:       deleted.Warnings,
	}, err
}

func (h *RequestAuditHandler) writeDeleteError(c *gin.Context, err error) {
	if errors.Is(err, requestaudit.ErrUnsafeFilePath) {
		response.BadRequest(c, "Invalid request audit file path")
		return
	}
	response.ErrorFrom(c, err)
}

func (h *RequestAuditHandler) ReindexLocal(c *gin.Context) {
	if !h.adminSessionOnly(c) {
		return
	}
	if h.manager == nil {
		response.InternalError(c, "Request audit manager is unavailable")
		return
	}
	result, err := h.manager.ReindexLocal(c.Request.Context())
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	middleware.SetAuditExtra(c, map[string]any{"reindexed_files": result.Indexed})
	response.Success(c, result)
}

func (h *RequestAuditHandler) CreateExport(c *gin.Context) {
	if !h.adminSessionOnly(c) {
		return
	}
	if h.manager == nil {
		response.InternalError(c, "Request audit manager is unavailable")
		return
	}
	var payload requestAuditExportRequest
	if err := decodeRequestAuditJSON(c.Request.Body, &payload); err != nil {
		response.BadRequest(c, "Invalid request audit export request")
		return
	}
	payload.Filter.Protocol = strings.TrimSpace(payload.Filter.Protocol)
	payload.Filter.RequestedModel = strings.TrimSpace(payload.Filter.RequestedModel)
	payload.Filter.RequestID = strings.TrimSpace(payload.Filter.RequestID)
	payload.Filter.SessionID = strings.TrimSpace(payload.Filter.SessionID)
	payload.Filter.NodeID = strings.TrimSpace(payload.Filter.NodeID)
	if payload.Filter.UserID < 0 || payload.Filter.APIKeyID < 0 || payload.Filter.GroupID < 0 ||
		(payload.Filter.CreatedFrom != nil && payload.Filter.CreatedTo != nil && payload.Filter.CreatedFrom.After(*payload.Filter.CreatedTo)) {
		response.BadRequest(c, "Invalid request audit export filter")
		return
	}
	task, err := h.manager.CreateExport(c.Request.Context(), requestaudit.ExportCreateOptions{Filter: payload.Filter, TargetBytes: payload.TargetBytes})
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	middleware.SetAuditExtra(c, map[string]any{
		"export_id": task.ID, "matched_count": task.TotalFiles, "snapshot_max_id": task.MaxFileID,
	})
	response.Success(c, task)
}

func decodeRequestAuditJSON(body io.Reader, target any) error {
	limited := &io.LimitedReader{R: body, N: maxRequestAuditJSONBytes + 1}
	decoder := json.NewDecoder(limited)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("request audit JSON contains trailing data")
	}
	if limited.N <= 0 {
		return errors.New("request audit JSON exceeds size limit")
	}
	return nil
}

func (h *RequestAuditHandler) GetExport(c *gin.Context) {
	if !h.adminSessionOnly(c) {
		return
	}
	if h.manager == nil {
		response.InternalError(c, "Request audit manager is unavailable")
		return
	}
	id, ok := parsePositiveID(c, "export")
	if !ok {
		return
	}
	task, err := h.manager.GetExport(c.Request.Context(), id)
	if errors.Is(err, sql.ErrNoRows) {
		response.NotFound(c, "Request audit export not found")
		return
	}
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	middleware.SetAuditExtra(c, map[string]any{"export_id": task.ID, "result": string(task.Status)})
	response.Success(c, task)
}

func (h *RequestAuditHandler) CancelExport(c *gin.Context) {
	if !h.adminSessionOnly(c) {
		return
	}
	if h.manager == nil {
		response.InternalError(c, "Request audit manager is unavailable")
		return
	}
	id, ok := parsePositiveID(c, "export")
	if !ok {
		return
	}
	task, err := h.manager.CancelExport(c.Request.Context(), id)
	if errors.Is(err, sql.ErrNoRows) {
		response.NotFound(c, "Request audit export not found")
		return
	}
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	middleware.SetAuditExtra(c, map[string]any{"export_id": task.ID, "result": string(task.Status)})
	response.Success(c, task)
}

func (h *RequestAuditHandler) RetryExport(c *gin.Context) {
	if !h.adminSessionOnly(c) {
		return
	}
	if h.manager == nil {
		response.InternalError(c, "Request audit manager is unavailable")
		return
	}
	id, ok := parsePositiveID(c, "export")
	if !ok {
		return
	}
	task, err := h.manager.RetryExport(c.Request.Context(), id)
	if errors.Is(err, sql.ErrNoRows) {
		response.NotFound(c, "Request audit export not found")
		return
	}
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, task)
}

func (h *RequestAuditHandler) ListExportChunks(c *gin.Context) {
	if !h.adminSessionOnly(c) {
		return
	}
	if h.manager == nil {
		response.InternalError(c, "Request audit manager is unavailable")
		return
	}
	id, ok := parsePositiveID(c, "export")
	if !ok {
		return
	}
	chunks, err := h.manager.ListExportChunks(c.Request.Context(), id)
	if errors.Is(err, sql.ErrNoRows) {
		response.NotFound(c, "Request audit export not found")
		return
	}
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, chunks)
}

func (h *RequestAuditHandler) DownloadExportChunk(c *gin.Context) {
	if !h.adminSessionOnly(c) {
		return
	}
	if h.manager == nil {
		response.InternalError(c, "Request audit manager is unavailable")
		return
	}
	exportID, ok := parsePositiveID(c, "export")
	if !ok {
		return
	}
	chunkNo, err := strconv.Atoi(strings.TrimSpace(c.Param("chunk")))
	if err != nil || chunkNo <= 0 {
		response.BadRequest(c, "Invalid export chunk")
		return
	}
	chunk, file, err := h.manager.OpenExportChunk(c.Request.Context(), exportID, chunkNo)
	if errors.Is(err, sql.ErrNoRows) || errors.Is(err, os.ErrNotExist) {
		response.NotFound(c, "Request audit export chunk not found")
		return
	}
	if errors.Is(err, requestaudit.ErrUnsafeFilePath) {
		response.BadRequest(c, "Invalid request audit export chunk path")
		return
	}
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	defer file.Close()
	middleware.SetAuditExtra(c, map[string]any{"export_id": exportID, "chunk_no": chunkNo})
	c.Header("Content-Type", "application/gzip")
	c.Header("Content-Disposition", fmt.Sprintf("attachment; filename=\"request-audit-%d-%06d.tar.gz\"", exportID, chunkNo))
	if chunk.FileSize > 0 {
		c.Header("Content-Length", strconv.FormatInt(chunk.FileSize, 10))
	}
	if _, err := io.Copy(c.Writer, file); err != nil {
		return
	}
}

func parsePositiveID(c *gin.Context, resource string) (int64, bool) {
	id, err := strconv.ParseInt(strings.TrimSpace(c.Param("id")), 10, 64)
	if err != nil || id <= 0 {
		response.BadRequest(c, "Invalid "+resource+" id")
		return 0, false
	}
	return id, true
}

func parseFileFilter(c *gin.Context) (requestaudit.FileFilter, bool) {
	filter := requestaudit.FileFilter{
		Protocol:       strings.TrimSpace(c.Query("protocol")),
		RequestedModel: strings.TrimSpace(c.Query("model")),
		RequestID:      strings.TrimSpace(c.Query("request_id")),
		SessionID:      strings.TrimSpace(c.Query("session_id")),
		NodeID:         strings.TrimSpace(c.Query("node_id")),
	}
	for key, target := range map[string]*int64{"user_id": &filter.UserID, "api_key_id": &filter.APIKeyID, "group_id": &filter.GroupID} {
		if raw := strings.TrimSpace(c.Query(key)); raw != "" {
			value, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || value <= 0 {
				response.BadRequest(c, "Invalid "+key)
				return requestaudit.FileFilter{}, false
			}
			*target = value
		}
	}
	for key, target := range map[string]**time.Time{"created_from": &filter.CreatedFrom, "created_to": &filter.CreatedTo} {
		if raw := strings.TrimSpace(c.Query(key)); raw != "" {
			value, err := time.Parse(time.RFC3339, raw)
			if err != nil {
				response.BadRequest(c, "Invalid "+key)
				return requestaudit.FileFilter{}, false
			}
			*target = &value
		}
	}
	if filter.CreatedFrom != nil && filter.CreatedTo != nil && filter.CreatedFrom.After(*filter.CreatedTo) {
		response.BadRequest(c, "created_from must not be after created_to")
		return requestaudit.FileFilter{}, false
	}
	return filter, true
}

func hasFileFilter(filter requestaudit.FileFilter) bool {
	return filter.Protocol != "" || filter.RequestedModel != "" || filter.UserID != 0 ||
		filter.APIKeyID != 0 || filter.GroupID != 0 || filter.RequestID != "" ||
		filter.SessionID != "" || filter.NodeID != "" || filter.CreatedFrom != nil || filter.CreatedTo != nil
}

func parsePagination(c *gin.Context) (page, pageSize int, ok bool) {
	page, pageSize = 1, 20
	rawPage := strings.TrimSpace(c.Query("page"))
	if rawPage == "" {
		rawPage = strings.TrimSpace(c.Query("p"))
	}
	if raw := rawPage; raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value <= 0 {
			response.BadRequest(c, "Invalid page")
			return 0, 0, false
		}
		page = value
	}
	raw := strings.TrimSpace(c.Query("page_size"))
	if raw == "" {
		raw = strings.TrimSpace(c.Query("limit"))
	}
	if raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value <= 0 || value > 500 {
			response.BadRequest(c, "Invalid page_size")
			return 0, 0, false
		}
		pageSize = value
	}
	maxInt := int(^uint(0) >> 1)
	if page-1 > maxInt/pageSize {
		response.BadRequest(c, "Pagination offset is too large")
		return 0, 0, false
	}
	return page, pageSize, true
}
