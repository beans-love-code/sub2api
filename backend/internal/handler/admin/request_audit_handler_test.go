package admin

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type requestAuditHandlerRepositoryStub struct {
	item       requestaudit.FileIndex
	deletedIDs []int64
	deleteErr  error
}

type requestAuditModelCatalogStub struct {
	groups        []service.RequestAuditModelGroup
	err           error
	runtimeModels []string
	calls         int
}

func (s *requestAuditModelCatalogStub) List(_ context.Context, runtimeModels []string) ([]service.RequestAuditModelGroup, error) {
	s.calls++
	s.runtimeModels = append([]string(nil), runtimeModels...)
	return s.groups, s.err
}

type requestAuditExportRepositoryStub struct {
	requestAuditHandlerRepositoryStub
	store *requestaudit.MemoryExportStore
	maxID int64
}

func newRequestAuditExportRepositoryStub() *requestAuditExportRepositoryStub {
	return &requestAuditExportRepositoryStub{store: requestaudit.NewMemoryExportStore()}
}

func (r *requestAuditExportRepositoryStub) MaxID(context.Context) (int64, error) {
	return r.maxID, nil
}

func (r *requestAuditExportRepositoryStub) CreateExport(ctx context.Context, task requestaudit.ExportTask) (requestaudit.ExportTask, error) {
	return r.store.CreateExport(ctx, task)
}
func (r *requestAuditExportRepositoryStub) GetExport(ctx context.Context, id int64) (requestaudit.ExportTask, error) {
	return r.store.GetExport(ctx, id)
}
func (r *requestAuditExportRepositoryStub) UpdateExport(ctx context.Context, task requestaudit.ExportTask) error {
	return r.store.UpdateExport(ctx, task)
}
func (r *requestAuditExportRepositoryStub) UpdateExportIfStatus(ctx context.Context, task requestaudit.ExportTask, expected requestaudit.ExportStatus) (bool, error) {
	return r.store.UpdateExportIfStatus(ctx, task, expected)
}
func (r *requestAuditExportRepositoryStub) UpdateExportIfState(ctx context.Context, task requestaudit.ExportTask, expected requestaudit.ExportStatus, expectedAttempt int64) (bool, error) {
	return r.store.UpdateExportIfState(ctx, task, expected, expectedAttempt)
}
func (r *requestAuditExportRepositoryStub) CreateExportChunk(ctx context.Context, chunk requestaudit.ExportChunk) error {
	return r.store.CreateExportChunk(ctx, chunk)
}
func (r *requestAuditExportRepositoryStub) ListExportChunks(ctx context.Context, id int64) ([]requestaudit.ExportChunk, error) {
	return r.store.ListExportChunks(ctx, id)
}
func (r *requestAuditExportRepositoryStub) GetExportChunk(ctx context.Context, id int64, chunkNo int) (requestaudit.ExportChunk, error) {
	return r.store.GetExportChunk(ctx, id, chunkNo)
}
func (r *requestAuditExportRepositoryStub) DeleteExportChunks(ctx context.Context, id int64) error {
	return r.store.DeleteExportChunks(ctx, id)
}
func (r *requestAuditExportRepositoryStub) MarkRunningExportsInterrupted(ctx context.Context) error {
	return r.store.MarkRunningExportsInterrupted(ctx)
}
func (r *requestAuditExportRepositoryStub) MarkRunningExportsInterruptedForOwner(ctx context.Context, owner string) error {
	return r.store.MarkRunningExportsInterruptedForOwner(ctx, owner)
}
func (r *requestAuditExportRepositoryStub) ListQueuedExports(ctx context.Context, owner string) ([]requestaudit.ExportTask, error) {
	return r.store.ListQueuedExports(ctx, owner)
}

func (r *requestAuditHandlerRepositoryStub) Upsert(context.Context, requestaudit.FileIndex) (int64, error) {
	return 1, nil
}
func (r *requestAuditHandlerRepositoryStub) List(context.Context, requestaudit.FileFilter) (requestaudit.FilePage, error) {
	return requestaudit.FilePage{Items: []requestaudit.FileIndex{r.item}, Total: 1}, nil
}
func (r *requestAuditHandlerRepositoryStub) GetByID(context.Context, int64) (requestaudit.FileIndex, error) {
	return r.item, nil
}
func (r *requestAuditHandlerRepositoryStub) Summary(context.Context, requestaudit.FileFilter) (requestaudit.FileSummary, error) {
	return requestaudit.FileSummary{}, nil
}
func (r *requestAuditHandlerRepositoryStub) Tree(context.Context, requestaudit.FileFilter) ([]requestaudit.TreeEntry, error) {
	return nil, nil
}
func (r *requestAuditHandlerRepositoryStub) Nodes(context.Context, requestaudit.FileFilter) ([]requestaudit.NodeSummary, error) {
	return nil, nil
}
func (r *requestAuditHandlerRepositoryStub) ListAfterID(context.Context, requestaudit.FileFilter, int64, int64, int) ([]requestaudit.FileIndex, error) {
	return nil, nil
}
func (r *requestAuditHandlerRepositoryStub) DeleteByIDs(_ context.Context, ids []int64) error {
	if r.deleteErr != nil {
		return r.deleteErr
	}
	r.deletedIDs = append(r.deletedIDs, ids...)
	return nil
}

func newRequestAuditHandlerTestContext(method, target string) (*gin.Context, *httptest.ResponseRecorder) {
	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(method, target, nil)
	return c, recorder
}

func newRequestAuditHandlerTestHandler(t *testing.T) *RequestAuditHandler {
	t.Helper()
	manager := requestaudit.NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		RootDir: t.TempDir(),
	}}, nil, &requestAuditHandlerRepositoryStub{})
	return NewRequestAuditHandler(manager, &requestAuditHandlerRepositoryStub{}, &requestAuditModelCatalogStub{})
}

func setRequestAuditSubject(c *gin.Context, userID int64) {
	c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: userID})
	c.Set(string(middleware.ContextKeyUserRole), service.RoleAdmin)
	c.Set("auth_method", service.AuditAuthMethodJWT)
}

func TestRequestAuditHandlerAllowsNonRootAdmin(t *testing.T) {
	h := newRequestAuditHandlerTestHandler(t)
	c, recorder := newRequestAuditHandlerTestContext(http.MethodGet, "/request-audit/status")
	setRequestAuditSubject(c, 2)

	h.Status(c)

	require.Equal(t, http.StatusOK, recorder.Code)
}

func TestRequestAuditHandlerRejectsAdminAPIKey(t *testing.T) {
	h := newRequestAuditHandlerTestHandler(t)
	c, recorder := newRequestAuditHandlerTestContext(http.MethodGet, "/request-audit/status")
	c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: 1})
	c.Set("auth_method", service.AuditAuthMethodAdminAPIKey)

	h.Status(c)

	require.Equal(t, http.StatusForbidden, recorder.Code)
}

func TestRequestAuditHandlerAdminUserCanReadStatus(t *testing.T) {
	h := newRequestAuditHandlerTestHandler(t)
	c, recorder := newRequestAuditHandlerTestContext(http.MethodGet, "/request-audit/status")
	setRequestAuditSubject(c, 1)

	h.Status(c)

	require.Equal(t, http.StatusOK, recorder.Code)
}

func TestRequestAuditModelsUsesCatalogAndSavedAllowlist(t *testing.T) {
	manager := requestaudit.NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		RootDir: t.TempDir(),
	}}, nil, &requestAuditHandlerRepositoryStub{})
	runtime := requestaudit.DefaultRuntimeConfig()
	runtime.ModelAllowlist = []string{"saved-model"}
	_, err := manager.UpdateRuntimeConfig(context.Background(), runtime)
	require.NoError(t, err)

	groups := []service.RequestAuditModelGroup{{
		Label: "OpenAI",
		Value: "openai",
		Models: []service.RequestAuditModelOption{{
			Label: "gpt-5.6-sol",
			Value: "gpt-5.6-sol",
		}},
	}}
	catalog := &requestAuditModelCatalogStub{groups: groups}
	h := NewRequestAuditHandler(manager, &requestAuditHandlerRepositoryStub{}, catalog)
	c, recorder := newRequestAuditHandlerTestContext(http.MethodGet, "/request-audit/models")
	setRequestAuditSubject(c, 2)

	h.Models(c)

	require.Equal(t, http.StatusOK, recorder.Code)
	require.Equal(t, []string{"saved-model"}, catalog.runtimeModels)
	var payload struct {
		Data []service.RequestAuditModelGroup `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &payload))
	require.Equal(t, groups, payload.Data)
}

func TestRequestAuditModelsReturnsErrorWhenCatalogFails(t *testing.T) {
	manager := requestaudit.NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		RootDir: t.TempDir(),
	}}, nil, &requestAuditHandlerRepositoryStub{})
	catalog := &requestAuditModelCatalogStub{err: errors.New("catalog unavailable")}
	h := NewRequestAuditHandler(manager, &requestAuditHandlerRepositoryStub{}, catalog)
	c, recorder := newRequestAuditHandlerTestContext(http.MethodGet, "/request-audit/models")
	setRequestAuditSubject(c, 2)

	h.Models(c)

	require.Equal(t, http.StatusInternalServerError, recorder.Code)
}

func TestRequestAuditModelsRejectsAdminAPIKey(t *testing.T) {
	manager := requestaudit.NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		RootDir: t.TempDir(),
	}}, nil, &requestAuditHandlerRepositoryStub{})
	catalog := &requestAuditModelCatalogStub{}
	h := NewRequestAuditHandler(manager, &requestAuditHandlerRepositoryStub{}, catalog)
	c, recorder := newRequestAuditHandlerTestContext(http.MethodGet, "/request-audit/models")
	c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: 1})
	c.Set("auth_method", service.AuditAuthMethodAdminAPIKey)

	h.Models(c)

	require.Equal(t, http.StatusForbidden, recorder.Code)
	require.Zero(t, catalog.calls)
}

func TestRequestAuditHandlerConfigDoesNotExposeRootDirectory(t *testing.T) {
	secretRoot := filepath.Join(t.TempDir(), "private-audit-root")
	manager := requestaudit.NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: secretRoot}}, nil, &requestAuditHandlerRepositoryStub{})
	h := NewRequestAuditHandler(manager, &requestAuditHandlerRepositoryStub{}, nil)
	c, recorder := newRequestAuditHandlerTestContext(http.MethodGet, "/request-audit/config")
	setRequestAuditSubject(c, 1)

	h.Config(c)

	require.Equal(t, http.StatusOK, recorder.Code)
	require.NotContains(t, recorder.Body.String(), secretRoot)
	require.NotContains(t, recorder.Body.String(), "root_dir")
}

func TestRequestAuditHandlerRejectsInvalidPagination(t *testing.T) {
	h := newRequestAuditHandlerTestHandler(t)
	c, recorder := newRequestAuditHandlerTestContext(http.MethodGet, "/request-audit/files?page=zero")
	setRequestAuditSubject(c, 1)

	h.Files(c)

	require.Equal(t, http.StatusBadRequest, recorder.Code)
}

func TestRequestAuditHandlerRejectsUnconfirmedEmptyDeleteFilter(t *testing.T) {
	h := newRequestAuditHandlerTestHandler(t)
	c, recorder := newRequestAuditHandlerTestContext(http.MethodPost, "/request-audit/files/delete-by-filter")
	setRequestAuditSubject(c, 1)

	h.DeleteByFilter(c)

	require.Equal(t, http.StatusBadRequest, recorder.Code)
}

func TestRequestAuditHandlerRejectsUnknownRuntimeConfigField(t *testing.T) {
	h := newRequestAuditHandlerTestHandler(t)
	c, recorder := newRequestAuditHandlerTestContext(http.MethodPut, "/request-audit/config")
	c.Request = httptest.NewRequest(http.MethodPut, "/request-audit/config", strings.NewReader(`{"unknown":true}`))
	setRequestAuditSubject(c, 1)

	h.UpdateConfig(c)

	require.Equal(t, http.StatusBadRequest, recorder.Code)
}

func TestRequestAuditHandlerRejectsUnsafeFilePath(t *testing.T) {
	repo := &requestAuditHandlerRepositoryStub{item: requestaudit.FileIndex{ID: 1, NodeID: "local-node", FilePath: "../outside.json"}}
	manager := requestaudit.NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{NodeID: "local-node", RootDir: t.TempDir()}}, nil, repo)
	h := NewRequestAuditHandler(manager, repo, nil)
	c, recorder := newRequestAuditHandlerTestContext(http.MethodGet, "/request-audit/files/1")
	c.Params = gin.Params{{Key: "id", Value: "1"}}
	setRequestAuditSubject(c, 1)

	h.FileDetail(c)

	require.Equal(t, http.StatusBadRequest, recorder.Code)
}

func TestRequestAuditHandlerDeleteRemovesFileAndIndex(t *testing.T) {
	root := t.TempDir()
	relativePath := "openai/gpt/2026-08-14/request.json"
	absolutePath := filepath.Join(root, filepath.FromSlash(relativePath))
	require.NoError(t, os.MkdirAll(filepath.Dir(absolutePath), 0o750))
	require.NoError(t, os.WriteFile(absolutePath, []byte(`{"schema_version":2}`), 0o640))
	repo := &requestAuditHandlerRepositoryStub{item: requestaudit.FileIndex{ID: 7, NodeID: "local-node", FilePath: relativePath}}
	manager := requestaudit.NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{NodeID: "local-node", RootDir: root}}, nil, repo)
	h := NewRequestAuditHandler(manager, repo, nil)
	c, recorder := newRequestAuditHandlerTestContext(http.MethodDelete, "/request-audit/files/7")
	c.Params = gin.Params{{Key: "id", Value: "7"}}
	setRequestAuditSubject(c, 1)

	h.Delete(c)

	require.Equal(t, http.StatusOK, recorder.Code)
	require.NoFileExists(t, absolutePath)
	require.Equal(t, []int64{7}, repo.deletedIDs)
	require.Contains(t, recorder.Body.String(), `"deleted_files":1`)
	require.Contains(t, recorder.Body.String(), `"deleted_indexes":1`)
}

func TestRequestAuditHandlerDeleteRestoresFileWhenIndexDeleteFails(t *testing.T) {
	root := t.TempDir()
	relativePath := "openai/gpt/2026-08-14/request.json"
	absolutePath := filepath.Join(root, filepath.FromSlash(relativePath))
	require.NoError(t, os.MkdirAll(filepath.Dir(absolutePath), 0o750))
	require.NoError(t, os.WriteFile(absolutePath, []byte(`{"schema_version":2}`), 0o640))
	repo := &requestAuditHandlerRepositoryStub{
		item:      requestaudit.FileIndex{ID: 7, FilePath: relativePath},
		deleteErr: errors.New("database unavailable"),
	}
	manager := requestaudit.NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root}}, nil, repo)
	h := NewRequestAuditHandler(manager, repo, nil)
	c, recorder := newRequestAuditHandlerTestContext(http.MethodDelete, "/request-audit/files/7")
	c.Params = gin.Params{{Key: "id", Value: "7"}}
	setRequestAuditSubject(c, 1)

	h.Delete(c)

	require.Equal(t, http.StatusInternalServerError, recorder.Code)
	require.FileExists(t, absolutePath)
	require.Empty(t, repo.deletedIDs)
}

func TestRequestAuditHandlerCreatesLocalExport(t *testing.T) {
	root := t.TempDir()
	repo := newRequestAuditExportRepositoryStub()
	manager := requestaudit.NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{Enabled: true, RootDir: root}}, nil, repo)
	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { _ = manager.Stop(context.Background()) })
	h := NewRequestAuditHandler(manager, repo, nil)
	c, recorder := newRequestAuditHandlerTestContext(http.MethodPost, "/request-audit/exports")
	c.Request = httptest.NewRequest(http.MethodPost, "/request-audit/exports", strings.NewReader(`{"filter":{"requested_model":"gpt-4o"},"target_bytes":1048576}`))
	setRequestAuditSubject(c, 1)

	h.CreateExport(c)

	require.Equal(t, http.StatusOK, recorder.Code)
	require.Contains(t, recorder.Body.String(), `"requested_model":"gpt-4o"`)
	require.Eventually(t, func() bool {
		task, err := repo.store.GetExport(context.Background(), 1)
		return err == nil && task.Status == requestaudit.ExportStatusCompleted
	}, time.Second, 10*time.Millisecond)
}

func TestRequestAuditHandlerRejectsExportBodyAboveLimit(t *testing.T) {
	root := t.TempDir()
	repo := newRequestAuditExportRepositoryStub()
	manager := requestaudit.NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{Enabled: true, RootDir: root}}, nil, repo)
	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { _ = manager.Stop(context.Background()) })
	h := NewRequestAuditHandler(manager, repo, nil)
	c, recorder := newRequestAuditHandlerTestContext(http.MethodPost, "/request-audit/exports")
	prefix := `{"target_bytes":1048576}`
	body := prefix + strings.Repeat(" ", int(maxRequestAuditJSONBytes)+1-len(prefix))
	c.Request = httptest.NewRequest(http.MethodPost, "/request-audit/exports", strings.NewReader(body))
	setRequestAuditSubject(c, 1)

	h.CreateExport(c)

	require.Equal(t, http.StatusBadRequest, recorder.Code)
}

func TestRequestAuditHandlerStreamsExportChunk(t *testing.T) {
	root := t.TempDir()
	repo := newRequestAuditExportRepositoryStub()
	now := time.Now().UTC()
	task, err := repo.store.CreateExport(context.Background(), requestaudit.ExportTask{Status: requestaudit.ExportStatusCompleted, CreatedAt: now, UpdatedAt: now})
	require.NoError(t, err)
	relative := "exports/1/part-000001.tar.gz"
	absolute := filepath.Join(root, filepath.FromSlash(relative))
	require.NoError(t, os.MkdirAll(filepath.Dir(absolute), 0o750))
	require.NoError(t, os.WriteFile(absolute, []byte("gzip-content"), 0o640))
	require.NoError(t, repo.store.CreateExportChunk(context.Background(), requestaudit.ExportChunk{
		ExportID: task.ID, ChunkNo: 1, Status: "ready", FilePath: relative, FileSize: 12,
	}))
	manager := requestaudit.NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root}}, nil, repo)
	h := NewRequestAuditHandler(manager, repo, nil)
	c, recorder := newRequestAuditHandlerTestContext(http.MethodGet, "/request-audit/exports/1/chunks/1/download")
	c.Params = gin.Params{{Key: "id", Value: "1"}, {Key: "chunk", Value: "1"}}
	setRequestAuditSubject(c, 1)

	h.DownloadExportChunk(c)

	require.Equal(t, http.StatusOK, recorder.Code)
	require.Equal(t, "application/gzip", recorder.Header().Get("Content-Type"))
	require.Contains(t, recorder.Header().Get("Content-Disposition"), "request-audit-1-000001.tar.gz")
	require.Equal(t, "gzip-content", recorder.Body.String())
}
