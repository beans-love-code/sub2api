//go:build unit

package service

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestGatewayIncompleteInputCacheBilling(t *testing.T) {
	for _, tc := range []struct {
		name       string
		enabled    any
		incomplete bool
		output     int
		status     int
		wantBilled bool
	}{
		{"unknown_status_still_waived", nil, true, 0, 0, false},
		{"unknown_status_disabled_still_waived", false, true, 0, 0, false},
		{"unknown_status_string_does_not_enable", "true", true, 0, 0, false},
		{"unknown_status_opt_in_bills", true, true, 0, 0, true},
		{"committed_empty_stream_bills", nil, true, 0, http.StatusOK, true},
		{"committed_stream_provisional_output_is_not_charged", nil, true, 1, http.StatusOK, true},
		{"closed_request_bills_observed_use", false, true, 0, 499, true},
		{"bad_gateway_overrides_opt_in", true, true, 0, http.StatusBadGateway, false},
		{"bad_gateway_also_waives_complete_usage", true, false, 0, http.StatusBadGateway, false},
		{"completed_output_billed_normally", true, false, 99, http.StatusOK, true},
		{"completed_zero_billed_normally", true, false, 0, http.StatusOK, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := &openAIRecordUsageLogRepoStub{}
			billingRepo := &openAIRecordUsageBillingRepoStub{result: &UsageBillingApplyResult{Applied: true}}
			svc := newGatewayRecordUsageServiceWithBillingRepoForTest(logs, billingRepo, &openAIRecordUsageUserRepoStub{}, &openAIRecordUsageSubRepoStub{})
			group := &Group{ID: 9, Platform: PlatformAnthropic, RateMultiplier: 0.04}
			original := &ForwardResult{
				RequestID: tc.name, Model: "claude-sonnet-4", Stream: true,
				IncompleteUsage: tc.incomplete, Duration: time.Second,
				Usage: ClaudeUsage{InputTokens: 4, OutputTokens: tc.output, CacheReadInputTokens: 39739,
					CacheCreationInputTokens: 11209, CacheCreation5mTokens: 11209},
			}
			input := &RecordUsageInput{
				Result: original, ResponseStatusCode: tc.status, User: &User{ID: 12},
				Account:       &Account{ID: 819, Extra: map[string]any{"bill_incomplete_input_cache": tc.enabled}},
				APIKey:        &APIKey{ID: 845, GroupID: &group.ID, Group: group, Quota: 100, RateLimit5h: 100},
				APIKeyService: &openAIRecordUsageAPIKeyQuotaStub{},
			}
			require.NoError(t, svc.RecordUsage(context.Background(), input))
			require.NotNil(t, logs.lastLog)
			require.Equal(t, tc.output, logs.lastLog.OutputTokens)
			require.Equal(t, tc.output, original.Usage.OutputTokens, "billing must preserve original observations")
			if !tc.wantBilled {
				require.Zero(t, billingRepo.calls)
				require.Zero(t, logs.lastLog.TotalCost)
				return
			}
			require.Equal(t, 1, billingRepo.calls)
			require.Positive(t, logs.lastLog.InputCost)
			require.Positive(t, logs.lastLog.CacheReadCost)
			require.Positive(t, logs.lastLog.CacheCreationCost)
			expected := logs.lastLog.InputCost + logs.lastLog.CacheReadCost + logs.lastLog.CacheCreationCost
			if tc.incomplete || tc.output == 0 {
				require.Zero(t, logs.lastLog.OutputCost)
			} else {
				require.Positive(t, logs.lastLog.OutputCost)
				expected += logs.lastLog.OutputCost
			}
			require.InDelta(t, expected, logs.lastLog.TotalCost, 1e-12)
			require.InDelta(t, expected*0.04, logs.lastLog.ActualCost, 1e-12)
			require.InDelta(t, QuantizeUsageBillingAmount(expected*0.04), billingRepo.lastCmd.BalanceCost, 1e-12)
			require.Equal(t, billingRepo.lastCmd.BalanceCost, billingRepo.lastCmd.APIKeyQuotaCost)
			require.Equal(t, billingRepo.lastCmd.BalanceCost, billingRepo.lastCmd.APIKeyRateLimitCost)
		})
	}
}

func TestGatewayIncompleteInputCacheBillingSSEError(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, enabled := range []bool{false, true} {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		stream := "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":4,\"cache_read_input_tokens\":39739,\"cache_creation_input_tokens\":11209,\"output_tokens\":1}}}\n\n" +
			"event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"stream_read_error\",\"message\":\"unexpected EOF\"}}\n\n"
		upstream := &anthropicHTTPUpstreamRecorder{resp: &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(stream))}}
		svc := newForwardPartialUsageServiceForTest(upstream)
		account := newAnthropicOAuthAccountForPartialUsageTest()
		account.Extra = map[string]any{"bill_incomplete_input_cache": enabled}
		parsed, err := ParseGatewayRequest(NewRequestBodyRef([]byte(`{"model":"claude-sonnet-4","stream":true,"max_tokens":32,"messages":[{"role":"user","content":"hello"}]}`)), PlatformAnthropic)
		require.NoError(t, err)
		result, err := svc.Forward(context.Background(), c, account, parsed)
		require.Error(t, err)
		require.NotNil(t, result)
		require.True(t, result.IncompleteUsage)
		require.Equal(t, 4, result.Usage.InputTokens)
		require.Equal(t, 39739, result.Usage.CacheReadInputTokens)
		require.Equal(t, 11209, result.Usage.CacheCreationInputTokens)
		var failoverErr *UpstreamFailoverError
		require.True(t, errors.As(err, &failoverErr))
		require.Equal(t, http.StatusOK, c.Writer.Status())
	}
}

func TestIncompleteInputCacheBillingExcludesUnconfirmedCharges(t *testing.T) {
	result := &ForwardResult{
		IncompleteUsage: true, ImageCount: 2, ImageEndpoint: true, SearchCount: 10,
		AudioUsage: &AudioUsage{Mode: "tts", DurationOrUnits: 20}, CacheStorageTokenHours: 500,
		Usage: ClaudeUsage{OutputTokens: 25, ImageOutputTokens: 15},
	}
	account := &Account{Extra: map[string]any{"bill_incomplete_input_cache": true}}
	priced, enabled := incompleteInputCacheBillingResult(result, account, 0)
	require.True(t, enabled)
	require.Zero(t, priced.Usage.OutputTokens)
	require.Zero(t, priced.Usage.ImageOutputTokens)
	require.Zero(t, priced.ImageCount)
	require.Zero(t, priced.SearchCount)
	require.Zero(t, priced.CacheStorageTokenHours)
	require.Nil(t, priced.AudioUsage)
	require.Equal(t, 25, result.Usage.OutputTokens)
	require.NotNil(t, result.AudioUsage)

	logs := &openAIRecordUsageLogRepoStub{}
	billingRepo := &openAIRecordUsageBillingRepoStub{result: &UsageBillingApplyResult{Applied: true}}
	svc := newGatewayRecordUsageServiceWithBillingRepoForTest(logs, billingRepo, &openAIRecordUsageUserRepoStub{}, &openAIRecordUsageSubRepoStub{})
	result.Model = "claude-sonnet-4"
	require.NoError(t, svc.RecordUsage(context.Background(), &RecordUsageInput{
		Result: result, Account: account, User: &User{ID: 12}, APIKey: &APIKey{ID: 845},
	}))
	require.Zero(t, logs.lastLog.TotalCost, "no observed input/cache must not create a fee")
	require.Zero(t, billingRepo.lastCmd.BalanceCost)
}
