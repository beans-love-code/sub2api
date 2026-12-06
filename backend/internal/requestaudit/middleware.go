package requestaudit

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

const recorderGinContextKey = "request_audit_recorder"

type MiddlewareOptions struct {
	Enabled         bool
	RootDir         string
	FailureMode     FailureMode
	MaxRecordBytes  int64
	Store           *SnapshotStore
	StorageRouter   *storageRouter
	NewRecorder     func(RecorderOptions) (*Recorder, error)
	OnRecorderStart func()
	OnRecorderEnd   func()
	OnCommit        func(string) bool
	OnTruncated     func()
	Readiness       func() error
	Metadata        func() MetadataV2
}

func NewMiddleware(options MiddlewareOptions) gin.HandlerFunc {
	if options.FailureMode == "" {
		options.FailureMode = FailureModeFailOpen
	}
	if options.NewRecorder == nil {
		options.NewRecorder = NewRecorder
	}
	return func(c *gin.Context) {
		if !options.Enabled || c == nil || c.Request == nil || !isGenerationEndpoint(c.Request.Method, c.Request.URL.Path) {
			c.Next()
			return
		}
		snapshot, capture := captureSnapshotForRequest(options, c)
		if excludedAuthenticatedUser(snapshot, c) {
			c.Next()
			return
		}
		if options.FailureMode == FailureModeFailClosed && options.Readiness != nil {
			if err := options.Readiness(); err != nil {
				c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "request audit unavailable"})
				return
			}
		}
		if !capture {
			c.Next()
			return
		}

		requestID := requestIDFor(c)
		metadata := MetadataV2{}
		if options.Metadata != nil {
			metadata = options.Metadata()
		}
		metadata.RequestID = requestID
		metadata.CreatedAt = time.Now().UTC()
		recorderOptions := RecorderOptions{
			RootDir:        options.RootDir,
			RequestID:      requestID,
			MaxRecordBytes: options.MaxRecordBytes,
			Metadata:       metadata,
			Snapshot:       snapshot,
			FailureMode:    options.FailureMode,
			OnCommit:       options.OnCommit,
			OnTruncated:    options.OnTruncated,
		}
		if options.StorageRouter != nil {
			spool, storageNodeID, storageVolumeID, remote, spoolErr := options.StorageRouter.OpenSpoolWithVolume(c.Request.Context(), requestID)
			if spoolErr != nil {
				if options.FailureMode == FailureModeFailClosed {
					c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "request audit unavailable"})
					return
				}
				c.Next()
				return
			}
			recorderOptions.Spool = spool
			recorderOptions.Metadata.StorageNodeID = storageNodeID
			recorderOptions.Metadata.StorageVolumeID = storageVolumeID
			if remote {
				// The receiver finalizes committed remote spools itself.
				recorderOptions.OnCommit = nil
			}
		}
		recorder, err := options.NewRecorder(recorderOptions)
		if err != nil {
			if options.FailureMode == FailureModeFailClosed {
				c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "request audit unavailable"})
				return
			}
			c.Next()
			return
		}
		if options.OnRecorderStart != nil {
			options.OnRecorderStart()
			if options.OnRecorderEnd != nil {
				defer options.OnRecorderEnd()
			}
		}

		c.Set(recorderGinContextKey, recorder)
		if c.Request != nil {
			c.Request = c.Request.WithContext(withRecorder(c.Request.Context(), recorder))
			c.Request.Body = recorder.WrapRequestBody(c.Request.Body)
		}
		c.Writer = recorder.WrapResponseWriter(c.Writer)

		c.Next()
		if recorder.RejectedBeforeUpstream() {
			if writer, ok := c.Writer.(*responseCaptureWriter); ok {
				_ = writer.writeAuditUnavailable()
			}
		}
		truncated := recorder.Truncated()
		statusCode := c.Writer.Status()
		if statusCode >= http.StatusBadRequest {
			_ = recorder.Discard()
			return
		}
		completionReason := "success"
		runtime := RuntimeV2{
			Complete:         !recorder.HasWriteError(),
			CompletionReason: completionReason,
			StatusCode:       statusCode,
			Truncated:        truncated,
		}
		if truncated {
			runtime.TruncationReason = TruncationReasonSizeLimit
		}
		if requestErr := c.Request.Context().Err(); requestErr != nil {
			runtime.Complete = false
			runtime.Interrupted = true
			runtime.CompletionReason = "interrupted"
			runtime.InterruptionReason = requestErr.Error()
		}
		if recorder.HasWriteError() {
			runtime.Complete = false
			runtime.CompletionReason = "incomplete"
		}
		_ = recorder.Finalize(runtime)
	}
}

func shouldCaptureRequest(options MiddlewareOptions, c *gin.Context) bool {
	_, capture := captureSnapshotForRequest(options, c)
	return capture
}

func captureSnapshotForRequest(options MiddlewareOptions, c *gin.Context) (*Snapshot, bool) {
	if !options.Enabled || c == nil || c.Request == nil || !isGenerationEndpoint(c.Request.Method, c.Request.URL.Path) {
		return nil, false
	}
	if options.Store == nil {
		return nil, true
	}
	snapshot := options.Store.Current()
	return snapshot, snapshot != nil && snapshot.CaptureEnabled()
}

func excludedAuthenticatedUser(snapshot *Snapshot, c *gin.Context) bool {
	if snapshot == nil || c == nil || c.Request == nil {
		return false
	}
	userID, ok := c.Request.Context().Value(ctxkey.UserID).(int64)
	return ok && userID > 0 && snapshot.ExcludesUser(userID)
}

func IsGenerationEndpoint(method, path string) bool {
	return isGenerationEndpoint(method, path)
}

func isGenerationEndpoint(method, path string) bool {
	if method != http.MethodPost {
		return false
	}
	path = strings.TrimSuffix(strings.TrimSpace(path), "/")
	for _, suffix := range []string{"/messages", "/chat/completions", "/responses"} {
		if strings.HasSuffix(path, suffix) {
			return true
		}
	}
	if strings.Contains(path, "/responses/") {
		return true
	}
	if strings.Contains(path, "/models/") && (strings.HasSuffix(path, ":generateContent") || strings.HasSuffix(path, ":streamGenerateContent")) {
		return true
	}
	return false
}

func requestIDFor(c *gin.Context) string {
	if c != nil && c.Request != nil {
		if requestID, ok := c.Request.Context().Value(ctxkey.RequestID).(string); ok && strings.TrimSpace(requestID) != "" {
			return strings.TrimSpace(requestID)
		}
		if requestID := strings.TrimSpace(c.GetHeader("X-Request-ID")); requestID != "" {
			return requestID
		}
	}
	return uuid.NewString()
}

func FromContext(c *gin.Context) *Recorder {
	if c == nil {
		return nil
	}
	if value, ok := c.Get(recorderGinContextKey); ok {
		if recorder, ok := value.(*Recorder); ok {
			return recorder
		}
	}
	if c.Request == nil {
		return nil
	}
	return FromRequestContext(c.Request.Context())
}

func RecorderFromGin(c *gin.Context) *Recorder { return FromContext(c) }

func WithRecorderContext(ctx context.Context, recorder *Recorder) context.Context {
	return withRecorder(ctx, recorder)
}
