package service

import (
	"context"
	"net/http"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
)

// doAuditedUpstream wraps one real model-provider dispatch. The callback keeps
// transport-specific arguments (proxy, account limits and TLS profile) at the
// call site while the audit lifecycle remains identical for every retry.
func doAuditedUpstream(ctx context.Context, req *http.Request, attemptNumber int, accountID int64, upstreamModel string, dispatch func() (*http.Response, error), errorCategory string) (*http.Response, error) {
	auditCtx := ctx
	if auditCtx == nil {
		auditCtx = context.Background()
	}
	if req != nil && requestaudit.FromRequestContext(auditCtx) == nil {
		if requestCtx := req.Context(); requestaudit.FromRequestContext(requestCtx) != nil {
			auditCtx = requestCtx
		}
	}
	attempt := requestaudit.BeginUpstreamAttempt(auditCtx, requestaudit.UpstreamAttemptOptions{
		Attempt:       attemptNumber,
		AccountID:     accountID,
		UpstreamModel: upstreamModel,
	})
	requestaudit.RecordUpstreamRequest(auditCtx, attempt, req)
	if recorder := requestaudit.FromRequestContext(auditCtx); recorder != nil {
		if err := recorder.PrepareUpstreamDispatch(); err != nil {
			return nil, err
		}
	}
	resp, err := dispatch()
	requestaudit.FinishUpstreamAttempt(auditCtx, attempt, resp, err, errorCategory)
	if resp != nil && resp.Body != nil {
		resp.Body = requestaudit.WrapUpstreamResponseBodyForAttemptContentType(
			auditCtx, resp.Body, attempt.Number(), resp.Header.Get("Content-Type"),
		)
	}
	return resp, err
}

func recordForwardAuditUsage(ctx context.Context, result *ForwardResult) {
	if result == nil {
		return
	}
	requestaudit.RecordUsage(ctx, forwardAuditUsage(result))
}

func forwardAuditUsage(result *ForwardResult) requestaudit.UsageV2 {
	if result == nil {
		return requestaudit.UsageV2{}
	}
	return requestaudit.UsageV2{
		InputTokens:         int64(result.Usage.InputTokens),
		OutputTokens:        int64(result.Usage.OutputTokens),
		CacheCreationTokens: int64(result.Usage.CacheCreationInputTokens),
		CacheReadTokens:     int64(result.Usage.CacheReadInputTokens),
		TotalTokens: int64(result.Usage.InputTokens + result.Usage.OutputTokens +
			result.Usage.CacheCreationInputTokens + result.Usage.CacheReadInputTokens),
	}
}

func recordOpenAIForwardAuditUsage(ctx context.Context, result *OpenAIForwardResult) {
	if result == nil {
		return
	}
	requestaudit.RecordUsage(ctx, openAIForwardAuditUsage(result))
}

func openAIForwardAuditUsage(result *OpenAIForwardResult) requestaudit.UsageV2 {
	if result == nil {
		return requestaudit.UsageV2{}
	}
	inputTokens := result.Usage.InputTokens - result.Usage.CacheCreationInputTokens - result.Usage.CacheReadInputTokens
	if inputTokens < 0 {
		inputTokens = 0
	}
	return requestaudit.UsageV2{
		InputTokens:         int64(inputTokens),
		OutputTokens:        int64(result.Usage.OutputTokens),
		CacheCreationTokens: int64(result.Usage.CacheCreationInputTokens),
		CacheReadTokens:     int64(result.Usage.CacheReadInputTokens),
		TotalTokens:         int64(inputTokens + result.Usage.CacheCreationInputTokens + result.Usage.CacheReadInputTokens + result.Usage.OutputTokens),
	}
}
