//go:build unit

package service

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestAnthropicRefusalBilling(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name                    string
		input, creation, cached int
		output                  int
		stop                    string
		free                    bool
	}{
		{"awsb_61401592", 27, 73570, 0, 0, "refusal", true},
		{"awsb_61394119", 102, 42440, 28372, 0, "refusal", true},
		{"awsb_61393886", 102, 70745, 0, 0, "refusal", true},
		{"awsb_61387484", 3602, 2159, 21469, 0, "refusal", true},
		{"awsb_61362433", 3802, 0, 0, 0, "refusal", true},
		{"awsb_61360018", 2, 296780, 0, 0, "refusal", true},
		{"successful_zero_output", 2, 100, 28617, 0, "end_turn", false},
		{"refusal_with_generated_output", 2, 100, 28617, 5, "refusal", false},
		{"successful_output", 2, 100, 28617, 5, "end_turn", false},
	} {
		for _, stream := range []bool{false, true} {
			for _, passthrough := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/stream=%t/passthrough=%t", tc.name, stream, passthrough), func(t *testing.T) {
					meter := map[string]any{"input_tokens": tc.input, "cache_creation_input_tokens": tc.creation, "cache_read_input_tokens": tc.cached, "output_tokens": tc.output}
					response := map[string]any{"id": "msg_fixture", "type": "message", "role": "assistant", "model": "claude-sonnet-4", "content": []any{}, "stop_reason": tc.stop, "usage": meter}
					encode := func(value any) string {
						data, err := json.Marshal(value)
						require.NoError(t, err)
						return string(data)
					}
					body := encode(response)
					contentType := "application/json"
					if stream {
						initial := map[string]any{"input_tokens": tc.input, "cache_creation_input_tokens": tc.creation, "cache_read_input_tokens": tc.cached, "output_tokens": 0}
						body = "data: " + encode(map[string]any{"type": "message_start", "message": map[string]any{"id": "msg_fixture", "usage": initial}}) + "\n\n"
						body += "data: " + encode(map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": tc.stop}, "usage": meter}) + "\n\n"
						body += "data: {\"type\":\"message_stop\"}\n\n"
						contentType = "text/event-stream"
					}
					rec := httptest.NewRecorder()
					c, _ := gin.CreateTestContext(rec)
					c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
					resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{contentType}}, Body: io.NopCloser(strings.NewReader(body))}
					svc := newForwardPartialUsageServiceForTest(&anthropicHTTPUpstreamRecorder{resp: resp})
					account := newAnthropicAPIKeyAccountForTest()
					var result *ForwardResult
					if passthrough {
						request := encode(map[string]any{"model": "claude-sonnet-4", "stream": stream, "max_tokens": 32, "messages": []any{map[string]any{"role": "user", "content": "billing fixture"}}})
						parsed, err := ParseGatewayRequest(NewRequestBodyRef([]byte(request)), PlatformAnthropic)
						require.NoError(t, err)
						result, err = svc.Forward(context.Background(), c, account, parsed)
						require.NoError(t, err)
					} else {
						account = newAnthropicOAuthAccountForPartialUsageTest()
						var usage *ClaudeUsage
						var err error
						if stream {
							var r *streamingResult
							r, err = svc.handleStreamingResponse(context.Background(), resp, c, account, time.Now(), "claude-sonnet-4", "claude-sonnet-4", false)
							require.NotNil(t, r)
							usage = r.usage
						} else {
							usage, err = svc.handleNonStreamingResponse(context.Background(), resp, c, account, "claude-sonnet-4", "claude-sonnet-4")
						}
						require.NoError(t, err)
						result = &ForwardResult{Usage: *usage, Model: "claude-sonnet-4", Stream: stream}
					}
					require.NotNil(t, result)
					require.Equal(t, tc.free, result.Usage.ZeroOutputRefusal)
					require.False(t, result.IncompleteUsage, "refusal is a complete upstream response")
					require.Equal(t, tc.input, result.Usage.InputTokens)
					require.Equal(t, tc.creation, result.Usage.CacheCreationInputTokens)
					require.Equal(t, tc.cached, result.Usage.CacheReadInputTokens)
					require.Equal(t, tc.output, result.Usage.OutputTokens)
					require.Contains(t, rec.Body.String(), `"stop_reason":"`+tc.stop+`"`)
					for _, subscription := range []bool{false, true} {
						for _, atomicBilling := range []bool{false, true} {
							logs := &openAIRecordUsageLogRepoStub{inserted: true}
							users := &openAIRecordUsageUserRepoStub{}
							subs := &openAIRecordUsageSubRepoStub{}
							atomic := &openAIRecordUsageBillingRepoStub{}
							quota := &openAIRecordUsageAPIKeyQuotaStub{}
							billing := newGatewayRecordUsageServiceForTest(logs, users, subs)
							if atomicBilling {
								billing.usageBillingRepo = atomic
							}
							group := &Group{ID: 93, Platform: PlatformAnthropic, RateMultiplier: 2.8}
							input := &RecordUsageInput{Result: result, Account: account, User: &User{ID: 414}, APIKey: &APIKey{ID: 1666, GroupID: &group.ID, Group: group, Quota: 100, RateLimit5h: 100}, APIKeyService: quota}
							if subscription {
								group.SubscriptionType = SubscriptionTypeSubscription
								input.Subscription = &UserSubscription{ID: 7}
							}
							require.NoError(t, billing.RecordUsage(context.Background(), input))
							require.Equal(t, 1, logs.calls)
							require.Equal(t, tc.input, logs.lastLog.InputTokens)
							require.Equal(t, tc.creation, logs.lastLog.CacheCreationTokens)
							require.Equal(t, tc.cached, logs.lastLog.CacheReadTokens)
							if tc.free {
								require.Zero(t, logs.lastLog.TotalCost)
								require.Zero(t, logs.lastLog.ActualCost)
								require.NotNil(t, logs.lastLog.AccountStatsCost)
								require.Zero(t, *logs.lastLog.AccountStatsCost)
								require.Zero(t, users.deductCalls)
								require.Zero(t, subs.incrementCalls)
								require.Zero(t, atomic.calls)
								require.Zero(t, quota.quotaCalls)
								require.Zero(t, quota.rateLimitCalls)
							} else {
								require.Positive(t, logs.lastLog.ActualCost)
								if atomicBilling {
									require.Equal(t, 1, atomic.calls)
								} else if subscription {
									require.Equal(t, 1, subs.incrementCalls)
								} else {
									require.Equal(t, 1, users.deductCalls)
								}
							}
						}
					}
				})
			}
		}
	}
}

func TestAnthropicRefusalRequiresExplicitFinalZero(t *testing.T) {
	for _, body := range []string{
		`{"type":"message","stop_reason":"refusal","usage":{}}`,
		`{"type":"message","stop_reason":"refusal","usage":{"output_tokens":"0"}}`,
		`{"type":"message","stop_reason":"refusal","usage":{"output_tokens":-1}}`,
		`{"type":"message","stop_reason":"refusal","usage":{"output_tokens":1}}`,
		`{"type":"message","stop_reason":"end_turn","usage":{"output_tokens":0},"content":[{"text":"refusal"}]}`,
		`{"type":"message","usage":{"output_tokens":0,"ZeroOutputRefusal":true}}`,
	} {
		require.False(t, parseClaudeUsageFromResponseBody([]byte(body)).ZeroOutputRefusal, body)
	}
	usage := &ClaudeUsage{}
	observeAnthropicZeroOutputRefusal(gjson.Parse(`{"type":"message_delta","delta":{"stop_reason":"refusal"},"usage":{"output_tokens":0}}`), usage)
	require.True(t, usage.ZeroOutputRefusal)
	observeAnthropicZeroOutputRefusal(gjson.Parse(`{"type":"message_start"}`), usage)
	require.False(t, usage.ZeroOutputRefusal)
}
