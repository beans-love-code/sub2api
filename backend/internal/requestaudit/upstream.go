package requestaudit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	UpstreamOutcomeSuccess   = "success"
	UpstreamOutcomeError     = "error"
	UpstreamOutcomeCancelled = "cancelled"

	UpstreamErrorCategoryClientCancelled = "client_cancelled"
	UpstreamErrorCategoryTimeout         = "timeout"
	UpstreamErrorCategoryHTTP            = "http_error"
	UpstreamErrorCategoryMissingResponse = "missing_response"
)

// UpstreamAttemptOptions contains only non-secret upstream metadata. Attempt is
// a caller hint; a Recorder replaces it with the request-wide sequence.
type UpstreamAttemptOptions struct {
	Attempt       int
	AccountID     int64
	UpstreamModel string
}

// UpstreamAttempt is a request-scoped handle. It keeps request and result
// frames for one upstream try independent from all other tries.
type UpstreamAttempt struct {
	recorder *Recorder
	value    UpstreamAttemptV2

	requestOnce sync.Once
	finishOnce  sync.Once
}

func (a *UpstreamAttempt) Number() int {
	if a == nil {
		return 0
	}
	return a.value.Attempt
}

// BeginUpstreamAttempt starts a new upstream-attempt frame. A missing
// recorder, a nil context, and recorder write failures are all intentionally
// treated as no-ops so audit hooks cannot change gateway behavior.
func BeginUpstreamAttempt(ctx context.Context, options UpstreamAttemptOptions) *UpstreamAttempt {
	attemptNumber := options.Attempt
	if attemptNumber <= 0 {
		attemptNumber = 1
	}
	value := UpstreamAttemptV2{
		Attempt:       attemptNumber,
		AccountID:     options.AccountID,
		UpstreamModel: strings.TrimSpace(options.UpstreamModel),
	}
	now := time.Now().UTC()
	value.StartedAt = &now
	handle := &UpstreamAttempt{recorder: FromRequestContext(ctx), value: value}
	if handle.recorder == nil {
		return handle
	}
	handle.value.Attempt = handle.recorder.nextUpstreamAttempt()
	_ = handle.recorder.SetUpstreamModel(handle.value.UpstreamModel)
	payload, err := json.Marshal(handle.value)
	if err != nil {
		return handle
	}
	_ = handle.recorder.appendControl(spoolFrameUpstreamAttemptStart, payload)
	return handle
}

// RecordUpstreamRequest captures only the request body. GetBody is preferred so
// the live transport body is never consumed; the fallback restores Body after
// reading it and preserves its Close behavior.
func RecordUpstreamRequest(ctx context.Context, attempt *UpstreamAttempt, request *http.Request) {
	if attempt == nil || request == nil {
		return
	}
	attempt.requestOnce.Do(func() {
		recorder := attemptRecorder(ctx, attempt)
		if recorder == nil || !recorder.CaptureUpstreamRequests() || recorder.HasWriteError() || request.Body == nil || request.Body == http.NoBody {
			return
		}

		if request.GetBody != nil {
			clone, err := request.GetBody()
			if err == nil && clone != nil {
				body, readErr := io.ReadAll(clone)
				_ = clone.Close()
				if readErr == nil {
					_ = recorder.appendCaptured(spoolFrameUpstreamRequest, body)
					return
				}
			}
		}

		original := request.Body
		body, readErr := io.ReadAll(original)
		// Put the consumed bytes back before the original reader. This also
		// preserves a reader that returned data together with a non-EOF error.
		request.Body = &restoredRequestBody{
			Reader: io.MultiReader(bytes.NewReader(body), original),
			closer: original,
		}
		if readErr == nil {
			_ = recorder.appendCaptured(spoolFrameUpstreamRequest, body)
		}
	})
}

// FinishUpstreamAttempt writes status and a safe request ID for one try. It
// never stores arbitrary response headers or transport error strings.
func FinishUpstreamAttempt(ctx context.Context, attempt *UpstreamAttempt, response *http.Response, requestErr error, errorCategory string) {
	if attempt == nil {
		return
	}
	attempt.finishOnce.Do(func() {
		recorder := attemptRecorder(ctx, attempt)
		if recorder == nil || recorder.HasWriteError() {
			return
		}

		result := attempt.value
		now := time.Now().UTC()
		result.FinishedAt = &now
		if response != nil {
			result.StatusCode = response.StatusCode
			result.UpstreamRequestID = safeUpstreamRequestID(response.Header)
		}
		result.Outcome, result.ErrorCategory = classifyUpstreamResult(ctx, response, requestErr, errorCategory)
		payload, err := json.Marshal(result)
		if err == nil {
			_ = recorder.appendControl(spoolFrameUpstreamAttemptResult, payload)
		}
	})
}

// RecordUsage appends a usage snapshot to the Recorder found in ctx. Usage is
// deliberately the already-parsed, numeric UsageV2 value rather than raw
// upstream JSON, which avoids copying credentials or unrelated response data.
func RecordUsage(ctx context.Context, usage UsageV2) {
	recorder := FromRequestContext(ctx)
	if recorder == nil || recorder.HasWriteError() {
		return
	}
	payload, err := json.Marshal(usage)
	if err == nil {
		_ = recorder.appendControl(spoolFrameUsage, payload)
	}
}

func attemptRecorder(ctx context.Context, attempt *UpstreamAttempt) *Recorder {
	if attempt != nil && attempt.recorder != nil {
		return attempt.recorder
	}
	return FromRequestContext(ctx)
}

func classifyUpstreamResult(ctx context.Context, response *http.Response, requestErr error, explicitCategory string) (string, string) {
	category := strings.TrimSpace(explicitCategory)
	if requestErr != nil {
		if errors.Is(requestErr, context.Canceled) || (ctx != nil && errors.Is(ctx.Err(), context.Canceled)) {
			if category == "" {
				category = UpstreamErrorCategoryClientCancelled
			}
			return UpstreamOutcomeCancelled, category
		}
		if errors.Is(requestErr, context.DeadlineExceeded) || (ctx != nil && errors.Is(ctx.Err(), context.DeadlineExceeded)) {
			if category == "" {
				category = UpstreamErrorCategoryTimeout
			}
			return UpstreamOutcomeError, category
		}
		return UpstreamOutcomeError, category
	}
	if response == nil {
		if category == "" {
			category = UpstreamErrorCategoryMissingResponse
		}
		return UpstreamOutcomeError, category
	}
	if response.StatusCode >= http.StatusBadRequest {
		if category == "" {
			category = UpstreamErrorCategoryHTTP
		}
		return UpstreamOutcomeError, category
	}
	return UpstreamOutcomeSuccess, category
}

// Keep this list deliberately small. None of these headers carry credentials;
// all other response headers are ignored even if a caller adds them later.
var upstreamRequestIDHeaders = [...]string{
	"X-Request-ID",
	"Request-ID",
	"OpenAI-Request-ID",
	"Anthropic-Request-ID",
	"X-Goog-Request-ID",
	"X-Amzn-RequestId",
}

func safeUpstreamRequestID(headers http.Header) string {
	for _, name := range upstreamRequestIDHeaders {
		value := strings.TrimSpace(headers.Get(name))
		if value == "" || len(value) > 255 || !utf8.ValidString(value) || strings.IndexFunc(value, func(r rune) bool { return r < 0x20 || r == 0x7f }) >= 0 {
			continue
		}
		return value
	}
	return ""
}

type restoredRequestBody struct {
	io.Reader
	closer io.Closer
	once   sync.Once
}

func (r *restoredRequestBody) Close() error {
	var err error
	r.once.Do(func() { err = r.closer.Close() })
	return err
}
