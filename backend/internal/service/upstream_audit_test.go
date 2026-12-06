package service

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestDoAuditedUpstreamPreservesTransportResult(t *testing.T) {
	ctx := context.Background()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://upstream.example/v1/responses", strings.NewReader(`{"input":"hello"}`))
	require.NoError(t, err)
	wantErr := errors.New("upstream unavailable")
	wantResp := &http.Response{StatusCode: http.StatusBadGateway, Body: io.NopCloser(strings.NewReader("bad gateway"))}
	calls := 0

	gotResp, gotErr := doAuditedUpstream(ctx, req, 2, 41, "mapped-model", func() (*http.Response, error) {
		calls++
		return wantResp, wantErr
	}, "network")

	require.Equal(t, 1, calls)
	require.Same(t, wantResp, gotResp)
	require.ErrorIs(t, gotErr, wantErr)
}

func TestDoAuditedUpstreamRejectsDispatchAfterRecorderFinalized(t *testing.T) {
	root := t.TempDir()
	recorder, err := requestaudit.NewRecorder(requestaudit.RecorderOptions{
		RootDir:     root,
		RequestID:   "fail-closed-dispatch",
		FailureMode: requestaudit.FailureModeFailClosed,
	})
	require.NoError(t, err)
	require.NoError(t, recorder.Finalize(requestaudit.RuntimeV2{Complete: true, CompletionReason: "test"}))
	ctx := requestaudit.WithRecorderContext(context.Background(), recorder)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://upstream.example/v1/responses", strings.NewReader(`{"input":"hello"}`))
	require.NoError(t, err)
	calls := 0

	_, err = doAuditedUpstream(ctx, req, 1, 41, "mapped-model", func() (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: http.StatusOK}, nil
	}, "")

	require.ErrorIs(t, err, requestaudit.ErrAuditUnavailable)
	require.Zero(t, calls)
}

func TestGrokComposerImageDescriptionUsesAuditedUpstream(t *testing.T) {
	gin.SetMode(gin.TestMode)
	recorder, err := requestaudit.NewRecorder(requestaudit.RecorderOptions{
		RootDir:        t.TempDir(),
		RequestID:      "grok-composer-image-audit",
		MaxRecordBytes: 1 << 20,
		FailureMode:    requestaudit.FailureModeFailClosed,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, recorder.Discard()) })
	ctx := requestaudit.WithRecorderContext(context.Background(), recorder)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(ctx)
	cfg := &config.Config{}
	cfg.Security.URLAllowlist.Enabled = false
	cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	account := &Account{
		ID:       41,
		Platform: PlatformGrok,
		Type:     AccountTypeAPIKey,
		Credentials: map[string]any{
			"base_url": "http://grok.example.test/v1",
		},
	}
	service := &OpenAIGatewayService{
		cfg: cfg,
		httpUpstream: &httpUpstreamStub{resp: &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body: io.NopCloser(strings.NewReader(
				`{"id":"resp_vision","object":"response","model":"grok-build-0.1","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"A diagram."}]}],"usage":{"input_tokens":2,"output_tokens":1,"total_tokens":3}}`,
			)),
		}},
	}

	description, _, err := service.describeGrokComposerImage(ctx, c, account, "token", "https://example.test/image.png", 1)

	require.NoError(t, err)
	require.Equal(t, "A diagram.", description)
	require.True(t, recorder.UpstreamStarted())
}

func TestRecordForwardAuditUsageIsBestEffort(t *testing.T) {
	claudeUsage := forwardAuditUsage(&ForwardResult{Usage: ClaudeUsage{
		InputTokens: 3, OutputTokens: 4, CacheCreationInputTokens: 2, CacheReadInputTokens: 1,
	}})
	require.Equal(t, requestaudit.UsageV2{
		InputTokens: 3, OutputTokens: 4, CacheCreationTokens: 2, CacheReadTokens: 1, TotalTokens: 10,
	}, claudeUsage)
	openAIUsage := openAIForwardAuditUsage(&OpenAIForwardResult{Usage: OpenAIUsage{
		InputTokens: 10, OutputTokens: 4, CacheCreationInputTokens: 2, CacheReadInputTokens: 3,
	}})
	require.Equal(t, requestaudit.UsageV2{
		InputTokens: 5, OutputTokens: 4, CacheCreationTokens: 2, CacheReadTokens: 3, TotalTokens: 14,
	}, openAIUsage)
	require.NotPanics(t, func() {
		recordForwardAuditUsage(context.Background(), &ForwardResult{
			Usage: ClaudeUsage{InputTokens: 3, OutputTokens: 4},
		})
		recordOpenAIForwardAuditUsage(context.Background(), &OpenAIForwardResult{
			Usage: OpenAIUsage{InputTokens: 5, OutputTokens: 6},
		})
		recordForwardAuditUsage(context.Background(), nil)
		recordOpenAIForwardAuditUsage(context.Background(), nil)
	})
}
