//go:build unit

package service

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestAnthropicIncompleteUsageBilling(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const start = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":2,\"cache_read_input_tokens\":28617,\"output_tokens\":8}}}\n\n"
	const thinking = "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"working\"}}\n\n"
	const finalZero = "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":0}}\n\n"
	const finalOutput = "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":5}}\n\n"
	const stop = "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
	const overload = "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"Overloaded\"}}\n\n"
	for _, tc := range []struct {
		name       string
		stream     string
		readErr    error
		disconnect bool
		wantErr    bool
		free       bool
	}{
		{"overloaded_after_thinking", start + thinking + overload, nil, false, true, true},
		{"data_only_error", start + `data: {"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}` + "\n\n", nil, false, true, true},
		{"error_with_done_suffix", start + overload + stop, nil, false, true, true},
		{"error_after_final_usage", start + finalOutput + overload, nil, false, true, true},
		{"error_before_read_error", start + finalOutput + strings.TrimSuffix(overload, "\n\n") + "\n", io.ErrUnexpectedEOF, false, true, true},
		{"error_only_event_name", start + "event:error\ndata: upstream overloaded\n\n", nil, false, true, true},
		{"error_after_disconnect", start + overload, nil, true, true, true},
		{"missing_terminal", start + thinking, nil, false, true, true},
		{"read_error", start + thinking, io.ErrUnexpectedEOF, false, true, true},
		{"disconnect_incomplete", start + thinking, nil, true, true, true},
		{"complete_zero_output", start + finalZero + stop, nil, false, false, false},
		{"complete_output", start + finalOutput + stop, nil, false, false, false},
		{"disconnect_complete", start + finalOutput + stop, nil, true, false, false},
		{"final_usage_before_read_error", start + finalOutput, io.ErrUnexpectedEOF, false, true, false},
		{"new_message_invalidates_final_usage", start + finalOutput + start + thinking, nil, false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			if tc.disconnect {
				c.Writer = &failWriteResponseWriter{ResponseWriter: c.Writer}
			}
			var body io.ReadCloser = io.NopCloser(strings.NewReader(tc.stream))
			if tc.readErr != nil {
				body = &streamReadCloser{payload: []byte(tc.stream), err: tc.readErr}
			}
			upstream := &anthropicHTTPUpstreamRecorder{resp: &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}, "X-Request-Id": []string{tc.name}},
				Body:       body,
			}}
			forwarder := newForwardPartialUsageServiceForTest(upstream)
			account := newAnthropicAPIKeyAccountForTest()
			parsed, err := ParseGatewayRequest(NewRequestBodyRef([]byte(`{"model":"claude-sonnet-4","stream":true,"max_tokens":32,"messages":[{"role":"user","content":"hello"}]}`)), PlatformAnthropic)
			require.NoError(t, err)
			result, err := forwarder.Forward(context.Background(), c, account, parsed)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.NotNil(t, result, "retain provisional tokens for audit")
			require.Equal(t, tc.free, result.IncompleteUsage)
			require.Equal(t, 2, result.Usage.InputTokens)
			require.Equal(t, 28617, result.Usage.CacheReadInputTokens)

			for _, subscription := range []bool{false, true} {
				for _, atomicBilling := range []bool{false, true} {
					usageRepo := &openAIRecordUsageLogRepoStub{inserted: true}
					userRepo := &openAIRecordUsageUserRepoStub{}
					subRepo := &openAIRecordUsageSubRepoStub{}
					billingRepo := &openAIRecordUsageBillingRepoStub{}
					quota := &openAIRecordUsageAPIKeyQuotaStub{}
					billing := newGatewayRecordUsageServiceForTest(usageRepo, userRepo, subRepo)
					if atomicBilling {
						billing.usageBillingRepo = billingRepo
					}
					group := &Group{ID: 93, Platform: PlatformAnthropic, RateMultiplier: 2.8}
					input := &RecordUsageInput{
						Result: result, Account: account, User: &User{ID: 414},
						APIKey:        &APIKey{ID: 1666, GroupID: &group.ID, Group: group, Quota: 100, RateLimit5h: 100},
						APIKeyService: quota,
					}
					if subscription {
						group.SubscriptionType = SubscriptionTypeSubscription
						input.Subscription = &UserSubscription{ID: 7}
					}
					require.NoError(t, billing.RecordUsage(context.Background(), input))
					require.Equal(t, 1, usageRepo.calls)
					require.Equal(t, 28617, usageRepo.lastLog.CacheReadTokens)
					if tc.free {
						require.Zero(t, usageRepo.lastLog.TotalCost)
						require.Zero(t, usageRepo.lastLog.ActualCost)
						require.NotNil(t, usageRepo.lastLog.AccountStatsCost)
						require.Zero(t, *usageRepo.lastLog.AccountStatsCost)
						require.Zero(t, userRepo.deductCalls)
						require.Zero(t, subRepo.incrementCalls)
						require.Zero(t, quota.quotaCalls)
						require.Zero(t, quota.rateLimitCalls)
						require.Zero(t, billingRepo.calls)
					} else {
						require.Positive(t, usageRepo.lastLog.ActualCost)
						if atomicBilling {
							require.Equal(t, 1, billingRepo.calls)
						} else if subscription {
							require.Equal(t, 1, subRepo.incrementCalls)
						} else {
							require.Equal(t, 1, userRepo.deductCalls)
						}
					}
				}
			}
		})
	}
}

func TestAnthropicNormalStreamIncompleteUsage(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, final := range []bool{false, true} {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		stream := "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":2,\"cache_read_input_tokens\":28617}}}\n\n"
		if final {
			stream += "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":0}}\n\n"
		}
		resp := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(stream))}
		svc := newForwardPartialUsageServiceForTest(nil)
		r, err := svc.handleStreamingResponse(context.Background(), resp, c, newAnthropicOAuthAccountForPartialUsageTest(), time.Now(), "claude-sonnet-4", "claude-sonnet-4", false)
		require.Error(t, err)
		partial := partialStreamUsageResult(c, resp, r, "claude-sonnet-4", "claude-sonnet-4", time.Now(), err)
		require.NotNil(t, partial)
		require.Equal(t, !final, partial.IncompleteUsage)
		require.Nil(t, partialStreamUsageResult(c, resp, r, "claude-sonnet-4", "claude-sonnet-4", time.Now(), &UpstreamFailoverError{StatusCode: 502}))
	}
}

func TestAnthropicFinalUsageRequiresFinalMetering(t *testing.T) {
	for _, data := range []string{
		`{"type":"message_delta","usage":{"output_tokens":5}}`,
		`{"type":"message_delta","delta":{"stop_reason":null},"usage":{"output_tokens":5}}`,
		`{"type":"message_delta","delta":{"stop_reason":"end_turn"}}`,
		`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":-1}}`,
		`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":"5"}}`,
	} {
		final := false
		observeAnthropicFinalUsage(data, &final)
		require.False(t, final, data)
	}
	final := false
	observeAnthropicFinalUsage(`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":0}}`, &final)
	require.True(t, final)
	observeAnthropicFinalUsage(`{"type":"message_start"}`, &final)
	require.False(t, final)
}
