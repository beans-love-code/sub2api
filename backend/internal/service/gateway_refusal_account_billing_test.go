//go:build unit

package service

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGatewayRefusalAccountBilling(t *testing.T) {
	for _, tc := range []struct {
		charge       bool
		status       int
		wantComplete bool
	}{
		{false, 0, false},
		{true, 0, true},
		{false, http.StatusOK, true},
		{true, http.StatusBadGateway, false},
	} {
		for _, incomplete := range []bool{false, true} {
			for _, subscription := range []bool{false, true} {
				for _, atomic := range []bool{false, true} {
					logs := &openAIRecordUsageLogRepoStub{inserted: true}
					users := &openAIRecordUsageUserRepoStub{}
					subs := &openAIRecordUsageSubRepoStub{}
					ledger := &openAIRecordUsageBillingRepoStub{}
					quota := &openAIRecordUsageAPIKeyQuotaStub{}
					svc := newGatewayRecordUsageServiceForTest(logs, users, subs)
					if atomic {
						svc.usageBillingRepo = ledger
					}
					group := &Group{ID: 93, Platform: PlatformAnthropic, RateMultiplier: 2.8}
					account := newAnthropicAPIKeyAccountForTest()
					account.Extra["bill_zero_output_refusal"] = tc.charge
					result := &ForwardResult{Model: "claude-opus-5-5", IncompleteUsage: incomplete, Usage: ClaudeUsage{InputTokens: 2, CacheCreationInputTokens: 14485, CacheCreation5mTokens: 14485, CacheReadInputTokens: 9371, ZeroOutputRefusal: true}}
					input := &RecordUsageInput{Result: result, ResponseStatusCode: tc.status, Account: account, User: &User{ID: 117}, APIKey: &APIKey{ID: 1812, GroupID: &group.ID, Group: group, Quota: 100, RateLimit5h: 100}, APIKeyService: quota}
					if subscription {
						group.SubscriptionType = SubscriptionTypeSubscription
						input.Subscription = &UserSubscription{ID: 7}
					}
					require.NoError(t, svc.RecordUsage(context.Background(), input))
					require.Equal(t, 1, logs.calls)
					if (tc.wantComplete && !incomplete) || (incomplete && tc.status == http.StatusOK) {
						require.Positive(t, logs.lastLog.ActualCost)
						if atomic {
							require.Equal(t, 1, ledger.calls)
						} else if subscription {
							require.Equal(t, 1, subs.incrementCalls)
						} else {
							require.Equal(t, 1, users.deductCalls)
						}
					} else {
						require.Zero(t, logs.lastLog.ActualCost)
						require.Zero(t, ledger.calls)
						require.Zero(t, users.deductCalls)
						require.Zero(t, subs.incrementCalls)
						require.Zero(t, quota.quotaCalls)
						require.Zero(t, quota.rateLimitCalls)
					}
				}
			}
		}
	}
}
