package service

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestRequestAuditEndToEndFinalizesGatewayExchangeAndIndex(t *testing.T) {
	gin.SetMode(gin.TestMode)
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, ".node-id"), []byte("e2e-node\n"), 0o640))
	runtimeStore := &requestAuditE2ERuntimeStore{config: requestaudit.RuntimeConfig{
		CaptureEnabled:          true,
		CaptureUpstreamRequests: true,
		CaptureStreamEvents:     true,
		RetentionDays:           0,
	}}
	indexWriter := &requestAuditE2EIndexWriter{upserted: make(chan requestaudit.FileIndex, 1)}
	manager := requestaudit.NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: false, RootDir: root, FailureMode: string(requestaudit.FailureModeFailClosed),
		WorkerCount: 1, QueueSize: 8, ScanIntervalSeconds: 1, MaxRecordBytes: 1 << 20,
	}}, runtimeStore, indexWriter)
	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })

	var upstreamCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls.Add(1)
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.JSONEq(t, `{"model":"upstream-gpt","input":"hello"}`, string(body))
		w.Header().Set("X-Request-ID", "upstream-request-1")
		w.Header().Set("Content-Type", "application/json")
		_, err = io.WriteString(w, `{"id":"resp-1","output_text":"hello"}`)
		require.NoError(t, err)
	}))
	t.Cleanup(upstream.Close)

	router := gin.New()
	router.Use(requestaudit.NewMiddleware(manager.MiddlewareOptions()))
	router.POST("/v1/responses", func(c *gin.Context) {
		raw, err := io.ReadAll(c.Request.Body)
		require.NoError(t, err)
		require.JSONEq(t, `{"model":"public-gpt","input":"hello"}`, string(raw))
		require.NoError(t, requestaudit.SetIdentity(c, requestaudit.IdentityV2{UserID: 7, APIKeyID: 9, GroupID: 11}))
		require.NoError(t, requestaudit.SetRouteMetadata(c, requestaudit.RouteMetadata{
			Protocol: requestaudit.ProtocolOpenAI, Endpoint: "/v1/responses", RequestedModel: "public-gpt",
		}))

		upstreamBody := `{"model":"upstream-gpt","input":"hello"}`
		upstreamRequest, err := http.NewRequestWithContext(c.Request.Context(), http.MethodPost, upstream.URL, strings.NewReader(upstreamBody))
		require.NoError(t, err)
		response, err := doAuditedUpstream(c.Request.Context(), upstreamRequest, 1, 77, "upstream-gpt", func() (*http.Response, error) {
			return upstream.Client().Do(upstreamRequest)
		}, "")
		require.NoError(t, err)
		defer response.Body.Close()
		responseBody, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		requestaudit.RecordUsage(c.Request.Context(), requestaudit.UsageV2{InputTokens: 4, OutputTokens: 2, TotalTokens: 6})
		c.Data(response.StatusCode, "application/json", responseBody)
	})

	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"public-gpt","input":"hello"}`)))
	require.Equal(t, http.StatusOK, response.Code)
	require.Equal(t, int32(1), upstreamCalls.Load())

	var index requestaudit.FileIndex
	select {
	case index = <-indexWriter.upserted:
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for request audit finalizer")
	}
	payload, err := manager.ReadFile(index.FilePath)
	require.NoError(t, err)
	record, err := requestaudit.ValidateRecordFile(payload, index)
	require.NoError(t, err)

	require.Equal(t, "e2e-node", record.NodeID)
	require.Equal(t, requestaudit.ProtocolOpenAI, record.Route.Protocol)
	require.Equal(t, "public-gpt", record.Route.RequestedModel)
	require.Equal(t, "upstream-gpt", record.Route.UpstreamModel)
	require.Equal(t, requestaudit.IdentityV2{UserID: 7, APIKeyID: 9, GroupID: 11}, record.Identity)
	require.Equal(t, requestaudit.UsageV2{InputTokens: 4, OutputTokens: 2, TotalTokens: 6}, record.Usage)
	require.True(t, record.Runtime.Complete)
	require.Equal(t, http.StatusOK, record.Runtime.StatusCode)
	require.Len(t, record.Request.UpstreamAttempts, 1)
	require.Equal(t, 1, record.Request.UpstreamAttempts[0].Attempt)
	require.Equal(t, int64(77), record.Request.UpstreamAttempts[0].AccountID)
	require.Equal(t, "upstream-request-1", record.Request.UpstreamAttempts[0].UpstreamRequestID)
	require.Equal(t, requestaudit.UpstreamOutcomeSuccess, record.Request.UpstreamAttempts[0].Outcome)
	materialized, err := requestaudit.MaterializeUpstreamPayload(record.Request.Raw, *record.Request.UpstreamAttempts[0].RequestBody)
	require.NoError(t, err)
	require.JSONEq(t, `{"model":"upstream-gpt","input":"hello"}`, string(materialized.Value))
	require.JSONEq(t, `{"id":"resp-1","output_text":"hello"}`, string(record.Response.Raw.Value))
	require.Equal(t, "e2e-node", index.NodeID)
	require.NotNil(t, index.AccountID)
	require.Equal(t, int64(77), *index.AccountID)
}

func TestRequestAuditEndToEndProtocolMatrix(t *testing.T) {
	tests := []struct {
		name         string
		protocol     string
		path         string
		endpoint     string
		stream       bool
		responseType string
		responseBody string
	}{
		{name: "openai json", protocol: requestaudit.ProtocolOpenAI, path: "/v1/chat/completions", endpoint: "/v1/chat/completions", responseType: "application/json", responseBody: `{"choices":[{"message":{"content":"hello"}}]}`},
		{name: "openai sse", protocol: requestaudit.ProtocolOpenAI, path: "/v1/responses", endpoint: "/v1/responses", stream: true, responseType: "text/event-stream", responseBody: "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\ndata: [DONE]\n\n"},
		{name: "anthropic json", protocol: requestaudit.ProtocolAnthropic, path: "/v1/messages", endpoint: "/v1/messages", responseType: "application/json", responseBody: `{"content":[{"type":"text","text":"hello"}]}`},
		{name: "anthropic sse", protocol: requestaudit.ProtocolAnthropic, path: "/v1/messages", endpoint: "/v1/messages", stream: true, responseType: "text/event-stream", responseBody: "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"hello\"}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"},
		{name: "gemini json", protocol: requestaudit.ProtocolGemini, path: "/v1beta/models/gemini-test:generateContent", endpoint: "/v1beta/models", responseType: "application/json", responseBody: `{"candidates":[{"content":{"parts":[{"text":"hello"}]}}]}`},
		{name: "gemini sse", protocol: requestaudit.ProtocolGemini, path: "/v1beta/models/gemini-test:streamGenerateContent", endpoint: "/v1beta/models", stream: true, responseType: "text/event-stream", responseBody: "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hello\"}]},\"finishReason\":\"STOP\"}]}\n\n"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			gin.SetMode(gin.TestMode)
			root := t.TempDir()
			indexWriter := &requestAuditE2EIndexWriter{upserted: make(chan requestaudit.FileIndex, 1)}
			manager := requestaudit.NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
				Enabled: true, RootDir: root, FailureMode: string(requestaudit.FailureModeFailClosed),
				WorkerCount: 1, QueueSize: 8, ScanIntervalSeconds: 1, MaxRecordBytes: 1 << 20,
			}}, &requestAuditE2ERuntimeStore{config: requestaudit.RuntimeConfig{
				CaptureEnabled: true, CaptureUpstreamRequests: true, CaptureStreamEvents: true,
			}}, indexWriter)
			require.NoError(t, manager.Start(context.Background()))
			t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })

			router := gin.New()
			router.Use(requestaudit.NewMiddleware(manager.MiddlewareOptions()))
			router.POST(test.path, func(c *gin.Context) {
				_, err := io.ReadAll(c.Request.Body)
				require.NoError(t, err)
				require.NoError(t, requestaudit.SetIdentity(c, requestaudit.IdentityV2{UserID: 1, APIKeyID: 2, GroupID: 3}))
				require.NoError(t, requestaudit.SetRouteMetadata(c, requestaudit.RouteMetadata{
					Protocol: test.protocol, Endpoint: test.path, RequestedModel: "public-model", IsStream: test.stream,
				}))

				upstreamRequest, err := http.NewRequestWithContext(c.Request.Context(), http.MethodPost, "https://upstream.example/generate", strings.NewReader(`{"model":"upstream-model"}`))
				require.NoError(t, err)
				response, err := doAuditedUpstream(c.Request.Context(), upstreamRequest, 1, 10, "upstream-model", func() (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": []string{test.responseType}},
						Body:       io.NopCloser(strings.NewReader(test.responseBody)),
					}, nil
				}, "")
				require.NoError(t, err)
				defer response.Body.Close()
				body, err := io.ReadAll(response.Body)
				require.NoError(t, err)
				c.Data(http.StatusOK, test.responseType, body)
			})

			response := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodPost, test.path, strings.NewReader(`{"model":"public-model"}`))
			router.ServeHTTP(response, request)
			require.Equal(t, http.StatusOK, response.Code)

			var index requestaudit.FileIndex
			select {
			case index = <-indexWriter.upserted:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for protocol matrix audit record")
			}
			payload, err := manager.ReadFile(index.FilePath)
			require.NoError(t, err)
			record, err := requestaudit.ValidateRecordFile(payload, index)
			require.NoError(t, err)
			require.Equal(t, test.protocol, record.Route.Protocol)
			require.Equal(t, test.endpoint, record.Route.Endpoint)
			require.Equal(t, test.stream, record.Route.IsStream)
			if test.stream {
				decoded, err := base64.StdEncoding.DecodeString(record.Response.Raw.Data)
				require.NoError(t, err)
				require.Equal(t, test.responseBody, string(decoded))
			} else {
				require.JSONEq(t, test.responseBody, string(record.Response.Raw.Value))
			}
			require.Len(t, record.Request.UpstreamAttempts, 1)
			if test.stream {
				require.Equal(t, string(requestaudit.StreamEndReasonCompleted), record.Runtime.StreamEndReason)
				require.NotEmpty(t, record.Response.StreamEvents)
			}
		})
	}
}

func TestRequestAuditEndToEndCaptureDisabledCreatesNoFileOrIndex(t *testing.T) {
	gin.SetMode(gin.TestMode)
	root := t.TempDir()
	indexWriter := &requestAuditE2EIndexWriter{upserted: make(chan requestaudit.FileIndex, 1)}
	manager := requestaudit.NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{
		Enabled: true, RootDir: root, WorkerCount: 1, QueueSize: 4, ScanIntervalSeconds: 1,
	}}, &requestAuditE2ERuntimeStore{config: requestaudit.RuntimeConfig{CaptureEnabled: false}}, indexWriter)
	require.NoError(t, manager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })

	handlerCalls := 0
	router := gin.New()
	router.Use(requestaudit.NewMiddleware(manager.MiddlewareOptions()))
	router.POST("/v1/responses", func(c *gin.Context) {
		handlerCalls++
		c.JSON(http.StatusOK, gin.H{"output_text": "hello"})
	})

	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-test"}`)))
	require.Equal(t, http.StatusOK, response.Code)
	require.Equal(t, 1, handlerCalls)
	spoolFiles, err := filepath.Glob(filepath.Join(root, ".spool", "*", "*"))
	require.NoError(t, err)
	require.Empty(t, spoolFiles)
	select {
	case index := <-indexWriter.upserted:
		t.Fatalf("capture-disabled request unexpectedly indexed %s", index.FilePath)
	default:
	}
}

func TestRequestAuditE2E_MultiAccountBatchUpload(t *testing.T) {
	fixture := newRequestAuditBatchE2EFixture(t)
	runDone := make(chan error, 1)
	go func() {
		runDone <- fixture.worker.RunOnce(context.Background())
	}()

	startedAccounts := fixture.uploader.waitForStarts(t, 2)
	require.ElementsMatch(t, []int64{1, 2}, startedAccounts)
	require.Equal(t, 2, fixture.uploader.maxActiveUploads())
	for _, sourcePath := range fixture.sourcePaths {
		require.FileExists(t, sourcePath, "source must survive until remote completion")
	}

	fixture.uploader.completeUploads()
	select {
	case err := <-runDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for multi-account batch upload")
	}

	uploads := fixture.uploader.uploadedArchives()
	require.Len(t, uploads, 2)
	for _, upload := range uploads {
		expectedModel := fixture.modelsByAccount[upload.accountID]
		require.NotEmpty(t, expectedModel)
		require.Equal(t, 2, upload.manifest.ArchiveVersion)
		require.Equal(t, upload.accountID, upload.manifest.AccountID)
		require.Equal(t, 2, upload.manifest.FileCount)
		require.Len(t, upload.models, 2)
		for _, model := range upload.models {
			require.Equal(t, expectedModel, model)
		}
	}
	for _, sourcePath := range fixture.sourcePaths {
		require.NoFileExists(t, sourcePath, "source should be cleaned only after remote completion")
	}
	require.Equal(t, map[int64]BaiduNetdiskUploadJobStatus{
		1: BaiduUploadJobCompleted,
		2: BaiduUploadJobCompleted,
	}, fixture.uploads.jobStatusesByAccount())
}

func TestRequestAuditE2E_MultiAccountBatchUploadHonorsGlobalBufferSlot(t *testing.T) {
	fixture := newRequestAuditBatchE2EFixtureWithUploadSlots(t, 1)
	runDone := make(chan error, 1)
	go func() {
		runDone <- fixture.worker.RunOnce(context.Background())
	}()

	claimedAccounts := fixture.uploads.waitForUploadClaims(t, 2)
	require.ElementsMatch(t, []int64{1, 2}, claimedAccounts)
	startedAccounts := fixture.uploader.waitForStarts(t, 1)
	require.Len(t, startedAccounts, 1)
	require.Equal(t, 1, fixture.uploader.maxActiveUploads())
	select {
	case accountID := <-fixture.uploader.started:
		t.Fatalf("account %d bypassed the global upload buffer slot", accountID)
	default:
	}

	fixture.uploader.completeNextUpload()
	startedAccounts = append(startedAccounts, fixture.uploader.waitForStarts(t, 1)...)
	require.ElementsMatch(t, []int64{1, 2}, startedAccounts)
	require.Equal(t, 1, fixture.uploader.maxActiveUploads())
	fixture.uploader.completeUploads()
	select {
	case err := <-runDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for globally limited multi-account upload")
	}
}

type requestAuditBatchE2EFixture struct {
	worker          *RequestAuditUploadWorker
	uploads         *requestAuditE2EUploadRepository
	uploader        *requestAuditE2EUploader
	sourcePaths     []string
	modelsByAccount map[int64]string
}

func newRequestAuditBatchE2EFixture(t *testing.T) requestAuditBatchE2EFixture {
	return newRequestAuditBatchE2EFixtureWithUploadSlots(t, 2)
}

func newRequestAuditBatchE2EFixtureWithUploadSlots(t *testing.T, uploadSlotCount int) requestAuditBatchE2EFixture {
	t.Helper()
	sourceRoot := t.TempDir()
	uploadRoot := t.TempDir()
	createdAt := time.Date(2026, 8, 17, 12, 0, 0, 0, time.UTC)
	specs := []struct {
		id        int64
		requestID string
		model     string
	}{
		{id: 101, requestID: "req-gpt-101", model: "gpt-5"},
		{id: 102, requestID: "req-gpt-102", model: "gpt-5"},
		{id: 201, requestID: "req-claude-201", model: "claude-3-7"},
		{id: 202, requestID: "req-claude-202", model: "claude-3-7"},
	}
	files := make([]requestaudit.FileIndex, 0, len(specs))
	sourcePaths := make([]string, 0, len(specs))
	for _, spec := range specs {
		payload := requestAuditE2ERecordPayload(t, spec.requestID, spec.model, createdAt)
		relative := filepath.ToSlash(filepath.Join("records", spec.model, fmt.Sprintf("%d.json", spec.id)))
		absolute := filepath.Join(sourceRoot, filepath.FromSlash(relative))
		require.NoError(t, os.MkdirAll(filepath.Dir(absolute), 0o700))
		require.NoError(t, os.WriteFile(absolute, payload, 0o600))
		files = append(files, requestaudit.FileIndex{
			ID: spec.id, RequestID: spec.requestID, RequestedModel: spec.model,
			SchemaVersion: requestaudit.RecordSchemaVersionV2, FilePath: relative,
			FileSize: int64(len(payload)), SHA256: requestAuditE2ESHA256(payload), CreatedAt: createdAt,
		})
		sourcePaths = append(sourcePaths, absolute)
	}

	expiresAt := time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)
	accounts := newRequestAuditE2EAccountRepository([]requestAuditE2EAccountFixture{
		{account: BaiduNetdiskAccount{ID: 1, Name: "account-gpt", UID: "uid-gpt", RemoteRoot: "/apps/sub2api", Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt, QuotaTotal: 1 << 30}, accessToken: "token-gpt"},
		{account: BaiduNetdiskAccount{ID: 2, Name: "account-claude", UID: "uid-claude", RemoteRoot: "/apps/sub2api", Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: &expiresAt, QuotaTotal: 1 << 30}, accessToken: "token-claude"},
	})
	groups := &requestAuditE2EModelGroupRepository{groups: []BaiduNetdiskModelGroup{
		{ID: 11, Name: "GPT", AccountID: 1, RemoteDir: "audit/gpt-5", Enabled: true, Models: []string{"gpt-5"}},
		{ID: 22, Name: "Claude", AccountID: 2, RemoteDir: "audit/claude", Enabled: true, Models: []string{"claude-3-7"}},
	}}
	audits := &requestAuditE2EAuditRepository{files: files}
	uploads := newRequestAuditE2EUploadRepository()
	uploader := newRequestAuditE2EUploader(2)
	t.Cleanup(uploader.completeUploads)
	oauth := &requestAuditE2EOAuthClient{profiles: map[string]BaiduUserProfile{
		"token-gpt":    {UID: "uid-gpt", QuotaTotal: 1 << 30},
		"token-claude": {UID: "uid-claude", QuotaTotal: 1 << 30},
	}}
	accountService := NewBaiduNetdiskService(accounts, oauth, requestAuditE2ECipher{})
	allocator := NewRequestAuditUploadAllocator(audits, groups, accounts, uploads)
	_, err := allocator.RunOnce(context.Background(), 100)
	require.NoError(t, err)
	var uploadSlots chan struct{}
	if uploadSlotCount > 0 {
		uploadSlots = make(chan struct{}, uploadSlotCount)
	}
	worker := &RequestAuditUploadWorker{
		accounts: accounts,
		uploads:  uploads,
		packager: NewRequestAuditUploadPackager(audits, uploads, groups, accounts, sourceRoot, uploadRoot),
		client:   uploader,
		service:  accountService,
		cleaner:  &requestAuditE2ESourceCleaner{root: sourceRoot},
		partSize: 4 << 20, maxRetry: 5, leaseDuration: 15 * time.Minute, releaseTimeout: time.Second,
		uploadConcurrency: 1, uploadSlots: uploadSlots,
		batchLimits: NormalizeBaiduNetdiskBatchLimits(BaiduNetdiskUploadBatchLimits{}), owner: "request-audit-e2e",
	}
	return requestAuditBatchE2EFixture{
		worker: worker, uploads: uploads, uploader: uploader, sourcePaths: sourcePaths,
		modelsByAccount: map[int64]string{1: "gpt-5", 2: "claude-3-7"},
	}
}

func requestAuditE2ERecordPayload(t *testing.T, requestID, model string, createdAt time.Time) []byte {
	t.Helper()
	requestBody, err := json.Marshal(map[string]any{
		"model":    model,
		"messages": []map[string]string{{"role": "user", "content": "audit upload e2e request"}},
	})
	require.NoError(t, err)
	responseBody, err := json.Marshal(map[string]any{"id": requestID + "-response", "output_text": "audit upload e2e response"})
	require.NoError(t, err)
	record := requestaudit.NewRecordV2(requestaudit.MetadataV2{RequestID: requestID, CreatedAt: createdAt})
	record.Identity = requestaudit.IdentityV2{UserID: 7, APIKeyID: 9, GroupID: 11}
	record.Route = requestaudit.RouteV2{Protocol: requestaudit.ProtocolOpenAI, Endpoint: "/v1/responses", RequestedModel: model}
	requestPayload := requestaudit.EncodePayload(requestBody, 0)
	responsePayload := requestaudit.EncodePayload(responseBody, 0)
	record.Request.Raw = &requestPayload
	record.Response.Raw = &responsePayload
	record.Usage = requestaudit.UsageV2{InputTokens: 10, OutputTokens: 5, TotalTokens: 15}
	record.Runtime = requestaudit.RuntimeV2{Complete: true, CompletionReason: "completed", StatusCode: http.StatusOK}
	payload, err := json.Marshal(record)
	require.NoError(t, err)
	return payload
}

func requestAuditE2ESHA256(payload []byte) string {
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:])
}

type requestAuditE2EAuditRepository struct {
	files []requestaudit.FileIndex
}

func (r *requestAuditE2EAuditRepository) Upsert(_ context.Context, index requestaudit.FileIndex) (int64, error) {
	return index.ID, nil
}

func (r *requestAuditE2EAuditRepository) List(context.Context, requestaudit.FileFilter) (requestaudit.FilePage, error) {
	return requestaudit.FilePage{Items: append([]requestaudit.FileIndex(nil), r.files...), Total: int64(len(r.files))}, nil
}

func (r *requestAuditE2EAuditRepository) GetByID(_ context.Context, id int64) (requestaudit.FileIndex, error) {
	for _, file := range r.files {
		if file.ID == id {
			return file, nil
		}
	}
	return requestaudit.FileIndex{}, sql.ErrNoRows
}

func (r *requestAuditE2EAuditRepository) Summary(context.Context, requestaudit.FileFilter) (requestaudit.FileSummary, error) {
	return requestaudit.FileSummary{}, nil
}

func (r *requestAuditE2EAuditRepository) Tree(context.Context, requestaudit.FileFilter) ([]requestaudit.TreeEntry, error) {
	return nil, nil
}

func (r *requestAuditE2EAuditRepository) Nodes(context.Context, requestaudit.FileFilter) ([]requestaudit.NodeSummary, error) {
	return nil, nil
}

func (r *requestAuditE2EAuditRepository) ListAfterID(_ context.Context, _ requestaudit.FileFilter, after, through int64, limit int) ([]requestaudit.FileIndex, error) {
	result := make([]requestaudit.FileIndex, 0, len(r.files))
	for _, file := range r.files {
		if file.ID <= after || file.ID > through {
			continue
		}
		result = append(result, file)
		if limit > 0 && len(result) == limit {
			break
		}
	}
	return result, nil
}

func (r *requestAuditE2EAuditRepository) DeleteByIDs(context.Context, []int64) error { return nil }

type requestAuditE2EModelGroupRepository struct {
	groups []BaiduNetdiskModelGroup
}

func (r *requestAuditE2EModelGroupRepository) Create(_ context.Context, group BaiduNetdiskModelGroup) (BaiduNetdiskModelGroup, error) {
	return group, nil
}

func (r *requestAuditE2EModelGroupRepository) Update(_ context.Context, group BaiduNetdiskModelGroup) (BaiduNetdiskModelGroup, error) {
	return group, nil
}

func (r *requestAuditE2EModelGroupRepository) Delete(context.Context, int64) error { return nil }

func (r *requestAuditE2EModelGroupRepository) List(context.Context) ([]BaiduNetdiskModelGroup, error) {
	return append([]BaiduNetdiskModelGroup(nil), r.groups...), nil
}

func (r *requestAuditE2EModelGroupRepository) FindByModel(_ context.Context, model string) (BaiduNetdiskModelGroup, error) {
	for _, group := range r.groups {
		for _, candidate := range group.Models {
			if candidate == model {
				return group, nil
			}
		}
	}
	return BaiduNetdiskModelGroup{}, sql.ErrNoRows
}

type requestAuditE2EAccountFixture struct {
	account     BaiduNetdiskAccount
	accessToken string
}

type requestAuditE2EAccountRepository struct {
	mu          sync.Mutex
	order       []int64
	accounts    map[int64]BaiduNetdiskAccount
	credentials map[int64]BaiduNetdiskAccountCredential
	leases      map[int64]string
}

func newRequestAuditE2EAccountRepository(fixtures []requestAuditE2EAccountFixture) *requestAuditE2EAccountRepository {
	repository := &requestAuditE2EAccountRepository{
		accounts: make(map[int64]BaiduNetdiskAccount, len(fixtures)), credentials: make(map[int64]BaiduNetdiskAccountCredential, len(fixtures)),
		leases: make(map[int64]string, len(fixtures)), order: make([]int64, 0, len(fixtures)),
	}
	for _, fixture := range fixtures {
		repository.order = append(repository.order, fixture.account.ID)
		repository.accounts[fixture.account.ID] = fixture.account
		repository.credentials[fixture.account.ID] = BaiduNetdiskAccountCredential{
			BaiduNetdiskAccount: fixture.account, AccessTokenCiphertext: fixture.accessToken,
			RefreshTokenCiphertext: "refresh-" + fixture.accessToken, TokenVersion: 1,
		}
	}
	return repository
}

func (r *requestAuditE2EAccountRepository) Create(context.Context, string) (BaiduNetdiskAccount, error) {
	return BaiduNetdiskAccount{}, nil
}

func (r *requestAuditE2EAccountRepository) List(context.Context) ([]BaiduNetdiskAccount, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]BaiduNetdiskAccount, 0, len(r.order))
	for _, id := range r.order {
		result = append(result, r.accounts[id])
	}
	return result, nil
}

func (r *requestAuditE2EAccountRepository) Get(_ context.Context, id int64) (BaiduNetdiskAccount, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	account, ok := r.accounts[id]
	if !ok {
		return BaiduNetdiskAccount{}, sql.ErrNoRows
	}
	return account, nil
}

func (r *requestAuditE2EAccountRepository) GetCredential(_ context.Context, id int64) (BaiduNetdiskAccountCredential, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	credential, ok := r.credentials[id]
	if !ok {
		return BaiduNetdiskAccountCredential{}, sql.ErrNoRows
	}
	return credential, nil
}

func (r *requestAuditE2EAccountRepository) FindByUID(_ context.Context, uid string) (BaiduNetdiskAccount, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, account := range r.accounts {
		if account.UID == uid {
			return account, nil
		}
	}
	return BaiduNetdiskAccount{}, sql.ErrNoRows
}

func (r *requestAuditE2EAccountRepository) SaveAuthorization(_ context.Context, id int64, uid, access, refresh string, expiresAt time.Time, quotaTotal, quotaUsed int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	account := r.accounts[id]
	account.UID, account.Status, account.TokenExpiresAt = uid, BaiduNetdiskStatusAuthorized, &expiresAt
	account.QuotaTotal, account.QuotaUsed = quotaTotal, quotaUsed
	r.accounts[id] = account
	credential := r.credentials[id]
	credential.BaiduNetdiskAccount = account
	credential.AccessTokenCiphertext, credential.RefreshTokenCiphertext = access, refresh
	credential.TokenVersion++
	r.credentials[id] = credential
	return nil
}

func (r *requestAuditE2EAccountRepository) SetEnabled(_ context.Context, id int64, enabled bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	account := r.accounts[id]
	account.Enabled = enabled
	r.accounts[id] = account
	credential := r.credentials[id]
	credential.Enabled = enabled
	r.credentials[id] = credential
	return nil
}

func (r *requestAuditE2EAccountRepository) SetStatus(_ context.Context, id int64, status BaiduNetdiskAccountStatus, lastError string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	account := r.accounts[id]
	account.Status, account.LastError = status, lastError
	r.accounts[id] = account
	credential := r.credentials[id]
	credential.Status, credential.LastError = status, lastError
	r.credentials[id] = credential
	return nil
}

func (r *requestAuditE2EAccountRepository) BeginTokenLease(context.Context, int64, string, time.Time) (bool, error) {
	return true, nil
}

func (r *requestAuditE2EAccountRepository) UpdateTokens(_ context.Context, id, expectedVersion int64, access, refresh string, expiresAt time.Time) (bool, error) {
	return r.updateTokens(id, expectedVersion, access, refresh, expiresAt, "")
}

func (r *requestAuditE2EAccountRepository) UpdateTokensForOwner(_ context.Context, id, expectedVersion int64, access, refresh string, expiresAt time.Time, owner string) (bool, error) {
	return r.updateTokens(id, expectedVersion, access, refresh, expiresAt, owner)
}

func (r *requestAuditE2EAccountRepository) updateTokens(id, expectedVersion int64, access, refresh string, expiresAt time.Time, owner string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	credential, ok := r.credentials[id]
	if !ok || credential.TokenVersion != expectedVersion || (owner != "" && r.leases[id] != owner) {
		return false, nil
	}
	credential.AccessTokenCiphertext, credential.RefreshTokenCiphertext = access, refresh
	credential.TokenVersion++
	credential.TokenExpiresAt = &expiresAt
	r.credentials[id] = credential
	account := r.accounts[id]
	account.TokenExpiresAt = &expiresAt
	r.accounts[id] = account
	return true, nil
}

func (r *requestAuditE2EAccountRepository) CreateAuthSession(context.Context, BaiduNetdiskAuthSession) (int64, error) {
	return 1, nil
}

func (r *requestAuditE2EAccountRepository) ConsumeAuthSession(context.Context, string, time.Time) (BaiduNetdiskAuthSession, error) {
	return BaiduNetdiskAuthSession{}, nil
}

func (r *requestAuditE2EAccountRepository) ClaimAccountLease(_ context.Context, id int64, owner string, _ time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if prior := r.leases[id]; prior != "" && prior != owner {
		return false, nil
	}
	r.leases[id] = owner
	return true, nil
}

func (r *requestAuditE2EAccountRepository) ReleaseAccountLease(_ context.Context, id int64, owner string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.leases[id] == owner {
		delete(r.leases, id)
	}
	return nil
}

func (r *requestAuditE2EAccountRepository) UpdateQuotaForOwner(_ context.Context, id int64, owner string, expectedVersion, total, used int64, _ time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	credential, ok := r.credentials[id]
	if !ok || credential.TokenVersion != expectedVersion || r.leases[id] != owner {
		return false, nil
	}
	account := r.accounts[id]
	account.QuotaTotal, account.QuotaUsed = total, used
	account.QuotaRemaining = BaiduNetdiskQuotaRemaining(total, used)
	r.accounts[id] = account
	credential.BaiduNetdiskAccount = account
	r.credentials[id] = credential
	return true, nil
}

type requestAuditE2EOAuthClient struct {
	profiles map[string]BaiduUserProfile
}

func (*requestAuditE2EOAuthClient) AuthorizeURL(string) string { return "" }

func (*requestAuditE2EOAuthClient) ExchangeCode(context.Context, string) (BaiduOAuthToken, error) {
	return BaiduOAuthToken{}, nil
}

func (*requestAuditE2EOAuthClient) Refresh(context.Context, string) (BaiduOAuthToken, error) {
	return BaiduOAuthToken{}, fmt.Errorf("unexpected token refresh")
}

func (c *requestAuditE2EOAuthClient) Profile(_ context.Context, accessToken string) (BaiduUserProfile, error) {
	profile, ok := c.profiles[accessToken]
	if !ok {
		return BaiduUserProfile{}, fmt.Errorf("unknown access token %q", accessToken)
	}
	return profile, nil
}

type requestAuditE2ECipher struct{}

func (requestAuditE2ECipher) Encrypt(value string) (string, error) { return value, nil }
func (requestAuditE2ECipher) Decrypt(value string) (string, error) { return value, nil }

type requestAuditE2EUploadItemState struct {
	item  BaiduNetdiskUploadItem
	jobID int64
}

type requestAuditE2EUploadRepository struct {
	mu           sync.Mutex
	cursor       int64
	nextItemID   int64
	nextJobID    int64
	itemOrder    []int64
	items        map[int64]requestAuditE2EUploadItemState
	jobs         map[int64]BaiduNetdiskUploadJob
	jobItems     map[int64][]int64
	uploadClaims chan int64
}

func newRequestAuditE2EUploadRepository() *requestAuditE2EUploadRepository {
	return &requestAuditE2EUploadRepository{
		nextItemID: 1000, items: make(map[int64]requestAuditE2EUploadItemState),
		jobs: make(map[int64]BaiduNetdiskUploadJob), jobItems: make(map[int64][]int64), uploadClaims: make(chan int64, 16),
	}
}

func TestRequestAuditE2EUploadRepositoryClaimsFailedJobsOnlyAfterBackoff(t *testing.T) {
	now := time.Date(2026, 8, 17, 12, 0, 0, 0, time.UTC)
	repository := newRequestAuditE2EUploadRepository()
	repository.jobs[11] = BaiduNetdiskUploadJob{
		ID: 11, AccountID: 9, Status: BaiduUploadJobFailed,
		FailurePhase: BaiduUploadFailureUploading, Attempts: 1, UpdatedAt: now.Add(-29 * time.Second),
	}

	_, claimed, err := repository.ClaimNextUploadJob(context.Background(), 9, "worker", now, now.Add(time.Minute), 5)
	require.NoError(t, err)
	require.False(t, claimed)

	job := repository.jobs[11]
	job.UpdatedAt = now.Add(-30 * time.Second)
	repository.jobs[11] = job
	claimedJob, claimed, err := repository.ClaimNextUploadJob(context.Background(), 9, "worker", now, now.Add(time.Minute), 5)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, 2, claimedJob.Attempts)
	require.True(t, claimedJob.AttemptCharged)
	require.Empty(t, claimedJob.FailurePhase)
}

func (r *requestAuditE2EUploadRepository) EnsureItem(_ context.Context, item BaiduNetdiskUploadItem) (BaiduNetdiskUploadItem, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if item.ID == 0 {
		r.nextItemID++
		item.ID = r.nextItemID
	}
	r.items[item.ID] = requestAuditE2EUploadItemState{item: item}
	return item, nil
}

func (r *requestAuditE2EUploadRepository) ListItems(_ context.Context, accountID int64, statuses []BaiduNetdiskUploadItemStatus, limit int) ([]BaiduNetdiskUploadItem, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]BaiduNetdiskUploadItem, 0)
	for _, id := range r.itemOrder {
		state := r.items[id]
		if state.item.AccountID != accountID || !requestAuditE2EContainsItemStatus(statuses, state.item.Status) {
			continue
		}
		result = append(result, state.item)
		if limit > 0 && len(result) == limit {
			break
		}
	}
	return result, nil
}

func (r *requestAuditE2EUploadRepository) UpdateItem(_ context.Context, item BaiduNetdiskUploadItem, expected BaiduNetdiskUploadItemStatus) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	state, ok := r.items[item.ID]
	if !ok || state.item.Status != expected {
		return false, nil
	}
	state.item = item
	r.items[item.ID] = state
	return true, nil
}

func (r *requestAuditE2EUploadRepository) CreateJob(_ context.Context, job BaiduNetdiskUploadJob) (BaiduNetdiskUploadJob, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if job.ID == 0 {
		r.nextJobID++
		job.ID = r.nextJobID
	}
	r.jobs[job.ID] = job
	return job, nil
}

func (r *requestAuditE2EUploadRepository) ListJobs(_ context.Context, accountID int64, statuses []BaiduNetdiskUploadJobStatus, limit int) ([]BaiduNetdiskUploadJob, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]BaiduNetdiskUploadJob, 0)
	for _, id := range r.sortedJobIDsLocked() {
		job := r.jobs[id]
		if job.AccountID != accountID || !requestAuditE2EContainsJobStatus(statuses, job.Status) {
			continue
		}
		result = append(result, job)
		if limit > 0 && len(result) == limit {
			break
		}
	}
	return result, nil
}

func (r *requestAuditE2EUploadRepository) UpdateJob(_ context.Context, job BaiduNetdiskUploadJob, expected BaiduNetdiskUploadJobStatus) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	current, ok := r.jobs[job.ID]
	if !ok || current.Status != expected {
		return false, nil
	}
	r.jobs[job.ID] = job
	return true, nil
}

func (r *requestAuditE2EUploadRepository) ListJobsForItems(_ context.Context, itemIDs []int64) ([]BaiduNetdiskUploadJob, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	seen := make(map[int64]struct{})
	result := make([]BaiduNetdiskUploadJob, 0)
	for _, itemID := range itemIDs {
		state, ok := r.items[itemID]
		if !ok || state.jobID == 0 {
			continue
		}
		if _, ok := seen[state.jobID]; ok {
			continue
		}
		seen[state.jobID] = struct{}{}
		result = append(result, r.jobs[state.jobID])
	}
	return result, nil
}

func (*requestAuditE2EUploadRepository) ListParts(context.Context, int64) ([]BaiduNetdiskUploadPart, error) {
	return nil, nil
}

func (*requestAuditE2EUploadRepository) UpsertPart(context.Context, BaiduNetdiskUploadPart) error {
	return nil
}

func (r *requestAuditE2EUploadRepository) LoadAllocationCursor(context.Context) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cursor, nil
}

func (r *requestAuditE2EUploadRepository) AllocateAndAdvance(_ context.Context, expected int64, file requestaudit.FileIndex, route BaiduNetdiskUploadRoute) (BaiduNetdiskUploadItem, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cursor != expected || file.ID <= expected {
		return BaiduNetdiskUploadItem{}, ErrRequestAuditUploadAllocationCursorConflict
	}
	r.nextItemID++
	item := BaiduNetdiskUploadItem{
		ID: r.nextItemID, AuditFileID: file.ID, SourceAuditFileID: file.ID, SourceRequestID: file.RequestID,
		ModelGroupID: route.ModelGroupID, AccountID: route.AccountID, ModelName: file.RequestedModel,
		RemoteDir: route.RemoteDir, SourcePath: file.FilePath, SourceSize: file.FileSize,
		SourceSHA256: file.SHA256, SourceCreatedAt: file.CreatedAt, RoutingStatus: route.RoutingStatus,
		Status: route.Status, CleanupStatus: BaiduCleanupWaiting,
	}
	r.items[item.ID] = requestAuditE2EUploadItemState{item: item}
	r.itemOrder = append(r.itemOrder, item.ID)
	r.cursor = file.ID
	return item, nil
}

func (*requestAuditE2EUploadRepository) CountUnmatchedByModel(context.Context) (map[string]int64, error) {
	return map[string]int64{}, nil
}

func (r *requestAuditE2EUploadRepository) PlanNextBatch(_ context.Context, accountID int64, _ string, _ time.Time, limits BaiduNetdiskUploadBatchLimits) (BaiduNetdiskUploadBatch, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	limits = NormalizeBaiduNetdiskBatchLimits(limits)
	candidateIDs := make([]int64, 0)
	for _, id := range r.itemOrder {
		state := r.items[id]
		if state.jobID == 0 && state.item.AccountID == accountID && state.item.Status == BaiduUploadItemPending && state.item.RoutingStatus == BaiduRoutingRouted {
			candidateIDs = append(candidateIDs, id)
		}
	}
	if len(candidateIDs) == 0 {
		return BaiduNetdiskUploadBatch{}, false, nil
	}
	sort.Slice(candidateIDs, func(i, j int) bool {
		left, right := r.items[candidateIDs[i]].item, r.items[candidateIDs[j]].item
		if left.SourceCreatedAt.Equal(right.SourceCreatedAt) {
			return left.SourceAuditFileID < right.SourceAuditFileID
		}
		return left.SourceCreatedAt.Before(right.SourceCreatedAt)
	})
	seed := r.items[candidateIDs[0]].item
	day := time.Date(seed.SourceCreatedAt.UTC().Year(), seed.SourceCreatedAt.UTC().Month(), seed.SourceCreatedAt.UTC().Day(), 0, 0, 0, 0, time.UTC)
	items := make([]BaiduNetdiskUploadItem, 0, limits.MaxFiles)
	selectedIDs := make([]int64, 0, limits.MaxFiles)
	var sourceBytes int64
	for _, id := range candidateIDs {
		item := r.items[id].item
		itemDay := time.Date(item.SourceCreatedAt.UTC().Year(), item.SourceCreatedAt.UTC().Month(), item.SourceCreatedAt.UTC().Day(), 0, 0, 0, 0, time.UTC)
		if item.ModelGroupID != seed.ModelGroupID || item.RemoteDir != seed.RemoteDir || !itemDay.Equal(day) || len(items) == limits.MaxFiles {
			continue
		}
		if len(items) > 0 && sourceBytes+item.SourceSize > limits.MaxSourceBytes {
			break
		}
		items = append(items, item)
		selectedIDs = append(selectedIDs, id)
		sourceBytes += item.SourceSize
	}
	if len(items) == 0 {
		return BaiduNetdiskUploadBatch{}, false, nil
	}
	sources := make([]BaiduNetdiskUploadPlanSource, len(items))
	for index := range items {
		sources[index] = BaiduNetdiskUploadPlanSource{SourceAuditFileID: items[index].SourceAuditFileID, SHA256: items[index].SourceSHA256}
	}
	planKey, err := BuildBaiduNetdiskUploadPlanKey(BaiduNetdiskUploadPlan{
		ArchiveVersion: limits.ArchiveVersion, AccountID: accountID, ModelGroupID: seed.ModelGroupID,
		RemoteDir: seed.RemoteDir, SourceDate: day, Sources: sources,
	})
	if err != nil {
		return BaiduNetdiskUploadBatch{}, false, err
	}
	r.nextJobID++
	hash := strings.TrimPrefix(planKey, "v2:")
	job := BaiduNetdiskUploadJob{
		ID: r.nextJobID, AccountID: accountID, ModelGroupID: seed.ModelGroupID,
		RemotePath: path.Join("/apps/sub2api", seed.RemoteDir, day.Format("2006/01/02"), fmt.Sprintf("audit-%s-%s.zip", day.Format("2006-01-02"), hash[:12])),
		Status:     BaiduUploadJobPackaging, FileCount: len(items), SourceBytes: sourceBytes,
		SourceDate: day.Format("2006-01-02"), RemoteDirSnapshot: seed.RemoteDir,
		ArchiveVersion: limits.ArchiveVersion, PlanKey: planKey,
	}
	r.jobs[job.ID] = job
	r.jobItems[job.ID] = append([]int64(nil), selectedIDs...)
	for _, id := range selectedIDs {
		state := r.items[id]
		state.jobID = job.ID
		state.item.Status = BaiduUploadItemPackaged
		r.items[id] = state
	}
	return BaiduNetdiskUploadBatch{Job: job, Items: append([]BaiduNetdiskUploadItem(nil), items...)}, true, nil
}

func (r *requestAuditE2EUploadRepository) ClaimNextPackagingJob(_ context.Context, accountID int64, owner string, now, until time.Time, maxAttempts int) (BaiduNetdiskUploadBatch, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, id := range r.sortedJobIDsLocked() {
		job := r.jobs[id]
		claimable, attemptCharged := baiduUploadTestPackagingClaim(job, now, maxAttempts)
		if job.AccountID != accountID || !claimable {
			continue
		}
		job.Status = BaiduUploadJobPackaging
		job.LeaseOwner, job.LeaseUntil = owner, &until
		job.AttemptCharged = attemptCharged
		if job.AttemptCharged {
			job.Attempts++
		}
		job.FailurePhase, job.LastError, job.UpdatedAt = BaiduUploadFailureNone, "", now
		r.jobs[id] = job
		for _, itemID := range r.jobItems[id] {
			state := r.items[itemID]
			state.item.Status, state.item.LastError = BaiduUploadItemPackaged, ""
			r.items[itemID] = state
		}
		return BaiduNetdiskUploadBatch{Job: job, Items: r.jobItemSnapshotsLocked(id)}, true, nil
	}
	return BaiduNetdiskUploadBatch{}, false, nil
}

func (r *requestAuditE2EUploadRepository) CompletePackaging(_ context.Context, jobID int64, owner string, artifact BaiduNetdiskUploadArtifact) (BaiduNetdiskUploadJob, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	job, ok := r.jobs[jobID]
	if !ok || job.Status != BaiduUploadJobPackaging || job.LeaseOwner != owner {
		return BaiduNetdiskUploadJob{}, false, nil
	}
	job.LocalPath, job.RemotePath, job.SHA256, job.Size = artifact.LocalPath, artifact.RemotePath, artifact.SHA256, artifact.Size
	expiredHandoff := time.Unix(0, 0).UTC()
	job.Status, job.LeaseOwner, job.LeaseUntil = BaiduUploadJobReady, "", &expiredHandoff
	r.jobs[jobID] = job
	return job, true, nil
}

func (r *requestAuditE2EUploadRepository) FailPackaging(_ context.Context, jobID int64, owner, lastError string) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	job, ok := r.jobs[jobID]
	if !ok || job.Status != BaiduUploadJobPackaging || job.LeaseOwner != owner {
		return 0, false, nil
	}
	job.Status, job.FailurePhase, job.LastError = BaiduUploadJobFailed, BaiduUploadFailurePackaging, lastError
	job.LeaseOwner, job.LeaseUntil = "", nil
	job.UpdatedAt = time.Now().UTC()
	r.jobs[jobID] = job
	r.failJobItemsLocked(jobID, lastError)
	return job.FileCount, true, nil
}

func (r *requestAuditE2EUploadRepository) RequeuePackaging(_ context.Context, jobID int64, owner, lastError string, refundAttempt bool) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	job, ok := r.jobs[jobID]
	if !ok || job.Status != BaiduUploadJobPackaging || job.LeaseOwner != owner {
		return false, nil
	}
	if refundAttempt && job.Attempts > 0 {
		job.Attempts--
	}
	job.LastError, job.LeaseOwner = lastError, ""
	if refundAttempt {
		job.LeaseUntil = nil
	} else {
		expired := time.Unix(0, 0).UTC()
		job.LeaseUntil = &expired
	}
	r.jobs[jobID] = job
	return true, nil
}

func (r *requestAuditE2EUploadRepository) ClaimNextUploadJob(_ context.Context, accountID int64, owner string, now, until time.Time, maxAttempts int) (BaiduNetdiskUploadJob, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, id := range r.sortedJobIDsLocked() {
		job := r.jobs[id]
		claimable, attemptCharged := baiduUploadTestQueueClaim(job, now, maxAttempts)
		if job.AccountID != accountID || !claimable {
			continue
		}
		job.Status, job.LeaseOwner, job.LeaseUntil = BaiduUploadJobUploading, owner, &until
		job.AttemptCharged = attemptCharged
		if job.AttemptCharged {
			job.Attempts++
		}
		job.FailurePhase, job.LastError, job.UpdatedAt = BaiduUploadFailureNone, "", now
		r.jobs[id] = job
		r.uploadClaims <- accountID
		return job, true, nil
	}
	return BaiduNetdiskUploadJob{}, false, nil
}

func (r *requestAuditE2EUploadRepository) FailLeasedUpload(_ context.Context, jobID int64, owner, lastError string, _ bool) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	job, ok := r.jobs[jobID]
	if !ok || job.Status != BaiduUploadJobUploading || job.LeaseOwner != owner {
		return 0, false, nil
	}
	job.Status, job.FailurePhase, job.LastError = BaiduUploadJobFailed, BaiduUploadFailureUploading, lastError
	job.LeaseOwner, job.LeaseUntil = "", nil
	job.UpdatedAt = time.Now().UTC()
	r.jobs[jobID] = job
	r.failJobItemsLocked(jobID, lastError)
	return job.FileCount, true, nil
}

func (r *requestAuditE2EUploadRepository) RequeueLeasedUpload(_ context.Context, jobID int64, owner, lastError string, refundAttempt bool) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	job, ok := r.jobs[jobID]
	if !ok || job.Status != BaiduUploadJobUploading || job.LeaseOwner != owner {
		return 0, false, nil
	}
	if refundAttempt && job.Attempts > 0 {
		job.Attempts--
	}
	job.LastError, job.LeaseOwner = lastError, ""
	if refundAttempt {
		job.Status, job.LeaseUntil = BaiduUploadJobReady, nil
	} else {
		expired := time.Unix(0, 0).UTC()
		job.Status, job.LeaseUntil = BaiduUploadJobUploading, &expired
	}
	r.jobs[jobID] = job
	return job.FileCount, true, nil
}

func (r *requestAuditE2EUploadRepository) RequeueLeasedUploadForPackaging(_ context.Context, jobID int64, owner, lastError string, refundAttempt bool) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	job, ok := r.jobs[jobID]
	if !ok || job.Status != BaiduUploadJobUploading || job.LeaseOwner != owner {
		return 0, false, nil
	}
	if refundAttempt && job.Attempts > 0 {
		job.Attempts--
	}
	job.Status, job.LastError, job.LeaseOwner = BaiduUploadJobPackaging, lastError, ""
	if refundAttempt {
		job.LeaseUntil = nil
	} else {
		expired := time.Unix(0, 0).UTC()
		job.LeaseUntil = &expired
	}
	job.LocalPath, job.SHA256, job.UploadID, job.Size = "", "", "", 0
	r.jobs[jobID] = job
	return job.FileCount, true, nil
}

func (r *requestAuditE2EUploadRepository) RenewJobLease(_ context.Context, jobID int64, owner string, until time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	job, ok := r.jobs[jobID]
	if !ok || job.LeaseOwner != owner || (job.Status != BaiduUploadJobPackaging && job.Status != BaiduUploadJobUploading) {
		return false, nil
	}
	job.LeaseUntil = &until
	r.jobs[jobID] = job
	return true, nil
}

func (r *requestAuditE2EUploadRepository) CompleteLeasedUpload(_ context.Context, completed BaiduNetdiskUploadJob, owner string) (int, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	job, ok := r.jobs[completed.ID]
	if !ok || job.Status != BaiduUploadJobUploading || job.LeaseOwner != owner {
		return 0, false, nil
	}
	completed.Status, completed.LastError = BaiduUploadJobCompleted, ""
	completed.LeaseOwner, completed.LeaseUntil, completed.CleanupStatus = "", nil, BaiduCleanupPending
	r.jobs[completed.ID] = completed
	for _, itemID := range r.jobItems[completed.ID] {
		state := r.items[itemID]
		state.item.Status, state.item.LastError, state.item.CleanupStatus = BaiduUploadItemUploaded, "", BaiduCleanupPending
		r.items[itemID] = state
	}
	return len(r.jobItems[completed.ID]), true, nil
}

func (*requestAuditE2EUploadRepository) RecoverCompletedUpload(context.Context, int64) (int, bool, error) {
	return 0, false, nil
}

func (*requestAuditE2EUploadRepository) ListCompletedUploadsForRecovery(context.Context, int) ([]BaiduNetdiskUploadJob, error) {
	return nil, nil
}

func (r *requestAuditE2EUploadRepository) ClaimPendingCleanup(_ context.Context, owner string, now, until time.Time, limit int) ([]BaiduNetdiskUploadItem, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]BaiduNetdiskUploadItem, 0)
	for _, id := range r.itemOrder {
		state := r.items[id]
		if state.item.CleanupStatus != BaiduCleanupPending || (state.item.CleanupLeaseUntil != nil && !state.item.CleanupLeaseUntil.Before(now)) {
			continue
		}
		state.item.CleanupLeaseOwner, state.item.CleanupLeaseUntil = owner, &until
		r.items[id] = state
		result = append(result, state.item)
		if limit > 0 && len(result) == limit {
			break
		}
	}
	return result, nil
}

func (r *requestAuditE2EUploadRepository) CompleteCleanup(_ context.Context, itemID int64, owner string, cleanedAt time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	state, ok := r.items[itemID]
	if !ok || state.item.CleanupStatus != BaiduCleanupPending || state.item.CleanupLeaseOwner != owner {
		return false, nil
	}
	state.item.CleanupStatus, state.item.CleanupLeaseOwner, state.item.CleanupLeaseUntil = BaiduCleanupCompleted, "", nil
	state.item.CleanedAt = &cleanedAt
	r.items[itemID] = state
	allClean := true
	for _, relatedID := range r.jobItems[state.jobID] {
		allClean = allClean && r.items[relatedID].item.CleanupStatus == BaiduCleanupCompleted
	}
	if allClean {
		job := r.jobs[state.jobID]
		job.CleanupStatus, job.CleanedAt = BaiduCleanupCompleted, &cleanedAt
		r.jobs[state.jobID] = job
	}
	return true, nil
}

func (r *requestAuditE2EUploadRepository) FailCleanup(_ context.Context, itemID int64, owner, lastError string, nextRetry time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	state, ok := r.items[itemID]
	if !ok || state.item.CleanupStatus != BaiduCleanupPending || state.item.CleanupLeaseOwner != owner {
		return false, nil
	}
	state.item.CleanupAttempts++
	state.item.CleanupLastError, state.item.CleanupNextRetryAt = lastError, &nextRetry
	state.item.CleanupLeaseOwner, state.item.CleanupLeaseUntil = "", nil
	r.items[itemID] = state
	return true, nil
}

func (r *requestAuditE2EUploadRepository) ListCompletedArchives(context.Context, int) ([]BaiduNetdiskUploadJob, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]BaiduNetdiskUploadJob, 0)
	for _, id := range r.sortedJobIDsLocked() {
		job := r.jobs[id]
		if job.Status == BaiduUploadJobCompleted && job.CleanupStatus == BaiduCleanupCompleted && job.LocalPath != "" {
			result = append(result, job)
		}
	}
	return result, nil
}

func (r *requestAuditE2EUploadRepository) ClearCompletedArchive(_ context.Context, jobID int64, localPath string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	job, ok := r.jobs[jobID]
	if !ok || job.Status != BaiduUploadJobCompleted || job.LocalPath != localPath {
		return false, nil
	}
	job.LocalPath = ""
	r.jobs[jobID] = job
	return true, nil
}

func (r *requestAuditE2EUploadRepository) jobStatusesByAccount() map[int64]BaiduNetdiskUploadJobStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make(map[int64]BaiduNetdiskUploadJobStatus, len(r.jobs))
	for _, job := range r.jobs {
		result[job.AccountID] = job.Status
	}
	return result
}

func (r *requestAuditE2EUploadRepository) waitForUploadClaims(t *testing.T, count int) []int64 {
	t.Helper()
	result := make([]int64, 0, count)
	for len(result) < count {
		select {
		case accountID := <-r.uploadClaims:
			result = append(result, accountID)
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for upload claim %d of %d", len(result)+1, count)
		}
	}
	return result
}

func (r *requestAuditE2EUploadRepository) sortedJobIDsLocked() []int64 {
	ids := make([]int64, 0, len(r.jobs))
	for id := range r.jobs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func (r *requestAuditE2EUploadRepository) jobItemSnapshotsLocked(jobID int64) []BaiduNetdiskUploadItem {
	result := make([]BaiduNetdiskUploadItem, 0, len(r.jobItems[jobID]))
	for _, itemID := range r.jobItems[jobID] {
		result = append(result, r.items[itemID].item)
	}
	return result
}

func (r *requestAuditE2EUploadRepository) failJobItemsLocked(jobID int64, lastError string) {
	for _, itemID := range r.jobItems[jobID] {
		state := r.items[itemID]
		state.item.Status, state.item.LastError = BaiduUploadItemFailed, lastError
		r.items[itemID] = state
	}
}

func requestAuditE2EContainsItemStatus(statuses []BaiduNetdiskUploadItemStatus, status BaiduNetdiskUploadItemStatus) bool {
	for _, candidate := range statuses {
		if candidate == status {
			return true
		}
	}
	return false
}

func requestAuditE2EContainsJobStatus(statuses []BaiduNetdiskUploadJobStatus, status BaiduNetdiskUploadJobStatus) bool {
	for _, candidate := range statuses {
		if candidate == status {
			return true
		}
	}
	return false
}

type requestAuditE2EUploadedArchive struct {
	accountID int64
	manifest  BaiduUploadArchiveManifest
	models    []string
}

type requestAuditE2EUploader struct {
	mu        sync.Mutex
	started   chan int64
	release   chan struct{}
	expected  int
	released  int
	active    int
	maxActive int
	uploads   []requestAuditE2EUploadedArchive
}

func newRequestAuditE2EUploader(expected int) *requestAuditE2EUploader {
	return &requestAuditE2EUploader{
		started: make(chan int64, expected), release: make(chan struct{}, expected), expected: expected,
		uploads: make([]requestAuditE2EUploadedArchive, 0, expected),
	}
}

func (u *requestAuditE2EUploader) Upload(ctx context.Context, _ string, job BaiduNetdiskUploadJob, _ int64) (BaiduNetdiskUploadResult, error) {
	upload, err := inspectRequestAuditE2EArchive(job)
	if err != nil {
		return BaiduNetdiskUploadResult{}, err
	}
	u.mu.Lock()
	u.active++
	if u.active > u.maxActive {
		u.maxActive = u.active
	}
	u.uploads = append(u.uploads, upload)
	u.mu.Unlock()
	u.started <- job.AccountID
	select {
	case <-u.release:
	case <-ctx.Done():
		u.mu.Lock()
		u.active--
		u.mu.Unlock()
		return BaiduNetdiskUploadResult{}, ctx.Err()
	}
	u.mu.Lock()
	u.active--
	u.mu.Unlock()
	return BaiduNetdiskUploadResult{RemotePath: job.RemotePath}, nil
}

func (u *requestAuditE2EUploader) waitForStarts(t *testing.T, count int) []int64 {
	t.Helper()
	result := make([]int64, 0, count)
	for len(result) < count {
		select {
		case accountID := <-u.started:
			result = append(result, accountID)
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for upload %d of %d", len(result)+1, count)
		}
	}
	return result
}

func (u *requestAuditE2EUploader) completeUploads() {
	u.releaseUploads(u.expected)
}

func (u *requestAuditE2EUploader) completeNextUpload() {
	u.releaseUploads(1)
}

func (u *requestAuditE2EUploader) releaseUploads(count int) {
	u.mu.Lock()
	remaining := u.expected - u.released
	if count > remaining {
		count = remaining
	}
	u.released += count
	u.mu.Unlock()
	for index := 0; index < count; index++ {
		u.release <- struct{}{}
	}
}

func (u *requestAuditE2EUploader) maxActiveUploads() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.maxActive
}

func (u *requestAuditE2EUploader) uploadedArchives() []requestAuditE2EUploadedArchive {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]requestAuditE2EUploadedArchive(nil), u.uploads...)
}

func inspectRequestAuditE2EArchive(job BaiduNetdiskUploadJob) (requestAuditE2EUploadedArchive, error) {
	reader, err := zip.OpenReader(job.LocalPath)
	if err != nil {
		return requestAuditE2EUploadedArchive{}, err
	}
	defer reader.Close()
	if len(reader.File) != job.FileCount+1 || len(reader.File) == 0 || reader.File[0].Name != "manifest.json" {
		return requestAuditE2EUploadedArchive{}, fmt.Errorf("unexpected v2 zip entries for account %d", job.AccountID)
	}
	manifestBytes, err := readRequestAuditE2EZIPEntry(reader.File[0])
	if err != nil {
		return requestAuditE2EUploadedArchive{}, err
	}
	var manifest BaiduUploadArchiveManifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return requestAuditE2EUploadedArchive{}, err
	}
	models := make([]string, 0, job.FileCount)
	for _, entry := range reader.File[1:] {
		if !strings.HasPrefix(entry.Name, "records/") || !strings.HasSuffix(entry.Name, ".json") {
			return requestAuditE2EUploadedArchive{}, fmt.Errorf("unexpected archive entry %q", entry.Name)
		}
		payload, err := readRequestAuditE2EZIPEntry(entry)
		if err != nil {
			return requestAuditE2EUploadedArchive{}, err
		}
		var record requestaudit.RecordV2
		if err := json.Unmarshal(payload, &record); err != nil {
			return requestAuditE2EUploadedArchive{}, err
		}
		models = append(models, record.Route.RequestedModel)
	}
	return requestAuditE2EUploadedArchive{accountID: job.AccountID, manifest: manifest, models: models}, nil
}

func readRequestAuditE2EZIPEntry(entry *zip.File) ([]byte, error) {
	reader, err := entry.Open()
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	return io.ReadAll(reader)
}

type requestAuditE2ESourceCleaner struct {
	root string
}

func (c *requestAuditE2ESourceCleaner) DeleteFiles(_ context.Context, items []requestaudit.FileIndex) (requestaudit.DeleteResult, error) {
	result := requestaudit.DeleteResult{}
	for _, item := range items {
		if err := requestaudit.ValidateRelativeFilePath(item.FilePath); err != nil {
			return result, err
		}
		if err := os.Remove(filepath.Join(c.root, filepath.FromSlash(item.FilePath))); err != nil && !os.IsNotExist(err) {
			return result, err
		}
		result.DeletedFiles++
		result.DeletedIndexes++
	}
	return result, nil
}

type requestAuditE2ERuntimeStore struct {
	mu     sync.Mutex
	config requestaudit.RuntimeConfig
}

func (s *requestAuditE2ERuntimeStore) Load(context.Context) (requestaudit.RuntimeConfig, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.config, nil
}

func (s *requestAuditE2ERuntimeStore) Save(_ context.Context, value requestaudit.RuntimeConfig) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.config = value
	return nil
}

type requestAuditE2EIndexWriter struct {
	mu       sync.Mutex
	upserted chan requestaudit.FileIndex
	lastID   int64
}

func (w *requestAuditE2EIndexWriter) Upsert(_ context.Context, index requestaudit.FileIndex) (int64, error) {
	w.mu.Lock()
	w.lastID++
	index.ID = w.lastID
	w.mu.Unlock()
	w.upserted <- index
	return index.ID, nil
}
