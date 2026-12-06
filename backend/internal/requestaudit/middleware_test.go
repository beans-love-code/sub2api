package requestaudit

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestRequestAuditMiddlewareFailOpenContinuesWhenRecorderCreationFails(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{
		Enabled:     true,
		FailureMode: FailureModeFailOpen,
		NewRecorder: func(RecorderOptions) (*Recorder, error) {
			return nil, errors.New("spool unavailable")
		},
	}))
	router.POST("/v1/chat/completions", func(c *gin.Context) { c.Status(http.StatusNoContent) })

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, req)
	require.Equal(t, http.StatusNoContent, resp.Code)
}

func TestRequestAuditMiddlewareFailClosedRejectsBeforeHandler(t *testing.T) {
	gin.SetMode(gin.TestMode)
	called := false
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{
		Enabled:     true,
		FailureMode: FailureModeFailClosed,
		NewRecorder: func(RecorderOptions) (*Recorder, error) {
			return nil, errors.New("spool unavailable")
		},
	}))
	router.POST("/v1/messages", func(c *gin.Context) { called = true; c.Status(http.StatusNoContent) })

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, req)
	require.Equal(t, http.StatusServiceUnavailable, resp.Code)
	require.False(t, called)
}

func TestRequestAuditMiddlewareFailClosedRejectsUnreadyManager(t *testing.T) {
	gin.SetMode(gin.TestMode)
	called := false
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{
		Enabled:     true,
		FailureMode: FailureModeFailClosed,
		Readiness: func() error {
			return errors.New("runtime config unavailable")
		},
	}))
	router.POST("/v1/responses", func(c *gin.Context) {
		called = true
		c.Status(http.StatusNoContent)
	})

	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, httptest.NewRequest(http.MethodPost, "/v1/responses", nil))

	require.Equal(t, http.StatusServiceUnavailable, resp.Code)
	require.False(t, called)
}

func TestRequestAuditMiddlewareUsesSelectedOverflowSpool(t *testing.T) {
	gin.SetMode(gin.TestMode)
	remote := &testRoutedSpool{}
	localCalls := 0
	remoteCalls := 0
	var recorderMetadata MetadataV2
	storageRouter := newStorageRouter(StorageRouterOptions{
		RootDir:          t.TempDir(),
		NodeID:           "load-a",
		OverflowNodeID:   "overflow-store",
		ThresholdPercent: 80,
		Usage: func(string) (FilesystemUsage, error) {
			return FilesystemUsage{UsedPercent: 95}, nil
		},
		LocalSpoolFactory: func(string, string) (recorderSpool, error) {
			localCalls++
			return &testRoutedSpool{}, nil
		},
		OverflowSpoolFactory: func(context.Context, string) (recorderSpool, error) {
			remoteCalls++
			return remote, nil
		},
	})
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{
		Enabled:       true,
		StorageRouter: storageRouter,
		Metadata:      func() MetadataV2 { return MetadataV2{NodeID: "load-a"} },
		NewRecorder: func(options RecorderOptions) (*Recorder, error) {
			recorderMetadata = options.Metadata
			return NewRecorder(options)
		},
	}))
	router.POST("/v1/chat/completions", func(c *gin.Context) { c.Status(http.StatusNoContent) })

	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o"}`)))

	require.Equal(t, http.StatusNoContent, response.Code)
	require.Zero(t, localCalls)
	require.Equal(t, 1, remoteCalls)
	require.Equal(t, 1, remote.commits)
	require.Equal(t, "load-a", recorderMetadata.NodeID)
	require.Equal(t, "overflow-store", recorderMetadata.StorageNodeID)
}

func TestRequestAuditMiddlewarePersistsSelectedVolumeID(t *testing.T) {
	gin.SetMode(gin.TestMode)
	root := t.TempDir()
	var got MetadataV2
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{
		Enabled: true,
		StorageRouter: newStorageRouter(StorageRouterOptions{
			Volumes: []StorageVolume{{ID: "volume-b", RootDir: root}}, NodeID: "node-a", ThresholdPercent: 90,
			Usage: func(string) (FilesystemUsage, error) { return FilesystemUsage{UsedPercent: 20}, nil },
		}),
		NewRecorder: func(options RecorderOptions) (*Recorder, error) {
			got = options.Metadata
			return NewRecorder(options)
		},
	}))
	router.POST("/v1/responses", func(c *gin.Context) { c.Status(http.StatusNoContent) })
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-4o"}`)))
	require.Equal(t, http.StatusNoContent, resp.Code)
	require.Equal(t, "volume-b", got.StorageVolumeID)
}

func TestRequestAuditMiddlewareFailClosedRejectsUnreadyManagerBeforeDisabledSnapshotBypass(t *testing.T) {
	gin.SetMode(gin.TestMode)
	called := false
	store := NewSnapshotStore(true)
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{
		Enabled:     true,
		FailureMode: FailureModeFailClosed,
		Store:       store,
		Readiness: func() error {
			return errors.New("runtime config unavailable")
		},
	}))
	router.POST("/v1/responses", func(c *gin.Context) {
		called = true
		c.Status(http.StatusNoContent)
	})

	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, httptest.NewRequest(http.MethodPost, "/v1/responses", nil))

	require.Equal(t, http.StatusServiceUnavailable, resp.Code)
	require.False(t, called)
}

func TestRequestAuditMiddlewareExcludedUserBypassesReadinessAndRecorderCreation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	store := NewSnapshotStore(true)
	_, err := store.Publish(RuntimeConfig{CaptureEnabled: true, ExcludedUserIDs: []int64{42}})
	require.NoError(t, err)

	readinessCalls := 0
	created := 0
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{
		Enabled:     true,
		FailureMode: FailureModeFailClosed,
		Store:       store,
		Readiness: func() error {
			readinessCalls++
			return errors.New("runtime config unavailable")
		},
		NewRecorder: func(RecorderOptions) (*Recorder, error) {
			created++
			return nil, errors.New("recorder must not be created")
		},
	}))
	router.POST("/v1/messages", func(c *gin.Context) { c.Status(http.StatusNoContent) })

	requestContext := context.WithValue(context.Background(), ctxkey.UserID, int64(42))
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil).WithContext(requestContext)
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, req)

	require.Equal(t, http.StatusNoContent, resp.Code)
	require.Zero(t, readinessCalls)
	require.Zero(t, created)
}

func TestRequestAuditMiddlewareFailClosedCheckpointFailureOverridesGatewayError(t *testing.T) {
	gin.SetMode(gin.TestMode)
	spool := &recordingSpool{checkpointErr: errors.New("sync unavailable")}
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{
		Enabled:     true,
		FailureMode: FailureModeFailClosed,
		NewRecorder: func(options RecorderOptions) (*Recorder, error) {
			options.Spool = spool
			return newRecorder(options)
		},
	}))
	router.POST("/v1/responses", func(c *gin.Context) {
		require.ErrorIs(t, FromContext(c).PrepareUpstreamDispatch(), ErrAuditUnavailable)
		c.JSON(http.StatusBadGateway, gin.H{"error": "upstream request failed"})
	})

	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, httptest.NewRequest(http.MethodPost, "/v1/responses", nil))

	require.Equal(t, http.StatusServiceUnavailable, resp.Code)
	require.JSONEq(t, `{"error":"request audit unavailable"}`, resp.Body.String())
	require.Zero(t, spool.commitCalls)
	require.Equal(t, 1, spool.discardCalls)
}

func TestRequestAuditMiddlewareExcludesNonGenerationRoutes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	created := 0
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{
		Enabled: true,
		NewRecorder: func(options RecorderOptions) (*Recorder, error) {
			created++
			return newRecorder(options)
		},
	}))
	router.POST("/v1/models", func(c *gin.Context) { c.Status(http.StatusNoContent) })

	req := httptest.NewRequest(http.MethodPost, "/v1/models", nil)
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, req)
	require.Equal(t, http.StatusNoContent, resp.Code)
	require.Zero(t, created)
}

func TestRequestAuditMiddlewareCapturesBodySSEAndCancellation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	spool := &recordingSpool{}
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{
		Enabled: true,
		NewRecorder: func(options RecorderOptions) (*Recorder, error) {
			options.Spool = spool
			return newRecorder(options)
		},
	}))
	router.POST("/v1/responses", func(c *gin.Context) {
		require.Same(t, FromContext(c), FromRequestContext(c.Request.Context()))
		body, err := io.ReadAll(c.Request.Body)
		require.NoError(t, err)
		require.JSONEq(t, `{"model":"gpt-4o"}`, string(body))
		_, err = c.Writer.WriteString("data: one\n\n")
		require.NoError(t, err)
		c.Writer.Flush()
		_, err = c.Writer.Write([]byte("data: two\n\n"))
		require.NoError(t, err)
	})

	requestContext, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-4o"}`)).WithContext(requestContext)
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, req)

	require.Contains(t, spool.types(), spoolFrameRawRequest)
	require.Equal(t, []byte("data: one\n\n"), spool.payloadFor(spoolFrameResponseChunk))
	var runtime RuntimeV2
	require.NoError(t, json.Unmarshal(spool.payloadFor(spoolFrameCompletion), &runtime))
	require.False(t, runtime.Complete)
	require.True(t, runtime.Interrupted)
	require.Equal(t, "interrupted", runtime.CompletionReason)
}

func TestRequestAuditMiddlewareCapturesWhenStaticSwitchIsDisabled(t *testing.T) {
	gin.SetMode(gin.TestMode)
	store := NewSnapshotStore(false)
	_, err := store.Publish(RuntimeConfig{CaptureEnabled: true})
	require.NoError(t, err)
	spool := &recordingSpool{}
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{
		Enabled: true,
		Store:   store,
		NewRecorder: func(options RecorderOptions) (*Recorder, error) {
			options.Spool = spool
			return newRecorder(options)
		},
	}))
	router.POST("/v1/messages", func(c *gin.Context) {
		_, err := io.ReadAll(c.Request.Body)
		require.NoError(t, err)
		c.Status(http.StatusNoContent)
	})

	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"gpt-4o"}`)))

	require.Equal(t, http.StatusNoContent, resp.Code)
	require.Equal(t, 1, spool.commitCalls)
	require.Zero(t, spool.discardCalls)
}

func TestRequestAuditMiddlewareDiscardsHTTPError(t *testing.T) {
	gin.SetMode(gin.TestMode)
	spool := &recordingSpool{}
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{
		Enabled: true,
		NewRecorder: func(options RecorderOptions) (*Recorder, error) {
			options.Spool = spool
			return newRecorder(options)
		},
	}))
	router.POST("/v1/responses", func(c *gin.Context) {
		c.JSON(http.StatusBadGateway, gin.H{"error": "upstream failed"})
	})

	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, httptest.NewRequest(http.MethodPost, "/v1/responses", nil))

	require.Equal(t, http.StatusBadGateway, resp.Code)
	require.Zero(t, spool.commitCalls)
	require.Equal(t, 1, spool.discardCalls)
	require.NotContains(t, spool.types(), spoolFrameCompletion)
}

func TestRequestAuditMiddlewareDiscardsModelOutsideRequestSnapshotAllowlist(t *testing.T) {
	gin.SetMode(gin.TestMode)
	store := NewSnapshotStore(true)
	_, err := store.Publish(RuntimeConfig{CaptureEnabled: true, ModelAllowlist: []string{"gpt-4o"}})
	require.NoError(t, err)
	spool := &recordingSpool{}
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{
		Enabled: true,
		Store:   store,
		NewRecorder: func(options RecorderOptions) (*Recorder, error) {
			options.Spool = spool
			return newRecorder(options)
		},
	}))
	router.POST("/v1/chat/completions", func(c *gin.Context) {
		require.NoError(t, SetRouteMetadata(c, RouteMetadata{RequestedModel: "claude-sonnet-4"}))
		c.Status(http.StatusNoContent)
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, req)

	require.Equal(t, http.StatusNoContent, resp.Code)
	require.Zero(t, spool.commitCalls)
	require.Equal(t, 1, spool.discardCalls)
}

func TestRequestAuditMiddlewareAllowsActualUpstreamModelAndFillsRouteMetadata(t *testing.T) {
	gin.SetMode(gin.TestMode)
	store := NewSnapshotStore(true)
	_, err := store.Publish(RuntimeConfig{CaptureEnabled: true, ModelAllowlist: []string{"gpt-4o"}})
	require.NoError(t, err)
	spool := &recordingSpool{}
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{
		Enabled: true,
		Store:   store,
		NewRecorder: func(options RecorderOptions) (*Recorder, error) {
			options.Spool = spool
			return newRecorder(options)
		},
	}))
	router.POST("/v1/chat/completions", func(c *gin.Context) {
		require.NoError(t, SetRouteMetadata(c, RouteMetadata{RequestedModel: "public-alias"}))
		attempt := BeginUpstreamAttempt(c.Request.Context(), UpstreamAttemptOptions{UpstreamModel: " GPT-4o "})
		FinishUpstreamAttempt(c.Request.Context(), attempt, &http.Response{StatusCode: http.StatusOK, Header: make(http.Header)}, nil, "")
		c.Status(http.StatusNoContent)
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, req)

	require.Equal(t, http.StatusNoContent, resp.Code)
	require.Equal(t, 1, spool.commitCalls)
	require.Zero(t, spool.discardCalls)
	var latest spoolMetadataRecord
	frames := spool.framesOf(spoolFrameMetadata)
	require.NoError(t, json.Unmarshal(frames[len(frames)-1].Payload, &latest))
	require.Equal(t, "GPT-4o", latest.Route.UpstreamModel)
}

func TestRequestAuditMiddlewareExcludesUserFromRequestSnapshot(t *testing.T) {
	gin.SetMode(gin.TestMode)
	store := NewSnapshotStore(true)
	_, err := store.Publish(RuntimeConfig{CaptureEnabled: true, ExcludedUserIDs: []int64{42}})
	require.NoError(t, err)
	spool := &recordingSpool{}
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{
		Enabled: true,
		Store:   store,
		NewRecorder: func(options RecorderOptions) (*Recorder, error) {
			options.Spool = spool
			return newRecorder(options)
		},
	}))
	router.POST("/v1/messages", func(c *gin.Context) {
		require.NoError(t, SetIdentity(c, IdentityV2{UserID: 42}))
		_, readErr := io.ReadAll(c.Request.Body)
		require.NoError(t, readErr)
		require.NoError(t, SetRouteMetadata(c, RouteMetadata{RequestedModel: "claude-sonnet-4"}))
		c.Status(http.StatusNoContent)
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"secret":"excluded"}`))
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, req)

	require.Equal(t, http.StatusNoContent, resp.Code)
	require.Zero(t, spool.commitCalls)
	require.Equal(t, 1, spool.discardCalls)
	require.NotContains(t, spool.types(), spoolFrameRawRequest)
}

func TestRequestAuditMiddlewareKeepsPerRequestSnapshotAfterConfigUpdate(t *testing.T) {
	gin.SetMode(gin.TestMode)
	store := NewSnapshotStore(true)
	_, err := store.Publish(RuntimeConfig{
		CaptureEnabled:          true,
		ModelAllowlist:          []string{"gpt-4o"},
		CaptureUpstreamRequests: false,
	})
	require.NoError(t, err)
	spool := &recordingSpool{}
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{
		Enabled: true,
		Store:   store,
		NewRecorder: func(options RecorderOptions) (*Recorder, error) {
			options.Spool = spool
			return newRecorder(options)
		},
	}))
	router.POST("/v1/chat/completions", func(c *gin.Context) {
		_, updateErr := store.Publish(RuntimeConfig{
			CaptureEnabled:          true,
			ModelAllowlist:          []string{"claude-sonnet-4"},
			ExcludedUserIDs:         []int64{42},
			CaptureUpstreamRequests: true,
		})
		require.NoError(t, updateErr)
		require.NoError(t, SetIdentity(c, IdentityV2{UserID: 42}))
		require.NoError(t, SetRouteMetadata(c, RouteMetadata{RequestedModel: "gpt-4o"}))
		attempt := BeginUpstreamAttempt(c.Request.Context(), UpstreamAttemptOptions{UpstreamModel: "gpt-4o"})
		upstreamRequest := httptest.NewRequest(http.MethodPost, "https://example.com/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o"}`))
		RecordUpstreamRequest(c.Request.Context(), attempt, upstreamRequest)
		c.Status(http.StatusNoContent)
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, req)

	require.Equal(t, http.StatusNoContent, resp.Code)
	require.Equal(t, 1, spool.commitCalls)
	require.Zero(t, spool.discardCalls)
	require.NotContains(t, spool.types(), spoolFrameUpstreamRequest)
}

func TestRequestAuditMiddlewareRemovesFilteredSpoolContents(t *testing.T) {
	gin.SetMode(gin.TestMode)
	root := t.TempDir()
	store := NewSnapshotStore(true)
	_, err := store.Publish(RuntimeConfig{CaptureEnabled: true, ModelAllowlist: []string{"gpt-4o"}})
	require.NoError(t, err)
	router := gin.New()
	router.Use(NewMiddleware(MiddlewareOptions{Enabled: true, RootDir: root, Store: store}))
	router.POST("/v1/chat/completions", func(c *gin.Context) {
		require.NoError(t, SetRouteMetadata(c, RouteMetadata{RequestedModel: "not-allowed"}))
		_, readErr := io.ReadAll(c.Request.Body)
		require.NoError(t, readErr)
		c.Status(http.StatusNoContent)
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"secret":"must-not-remain"}`))
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, req)

	require.Equal(t, http.StatusNoContent, resp.Code)
	paths, err := filepath.Glob(filepath.Join(root, ".spool", "*", "*"))
	require.NoError(t, err)
	require.Empty(t, paths)
}
