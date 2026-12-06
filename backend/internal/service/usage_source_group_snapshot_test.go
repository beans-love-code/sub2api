package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestGatewayUsageLogCapturesAccountSourceGroupID(t *testing.T) {
	groupID := int64(10)
	sourceGroupID := int64(20)
	svc := &GatewayService{}
	result := &ForwardResult{Model: "claude-sonnet", Duration: time.Second}
	input := &recordUsageCoreInput{}
	apiKey := &APIKey{ID: 2, GroupID: &groupID}
	user := &User{ID: 1}
	account := &Account{ID: 3, SourceGroupID: &sourceGroupID}

	log := svc.buildRecordUsageLog(context.Background(), input, result, apiKey, user, account, nil,
		result.Model, 1, 1, 1, BillingTypeBalance, false, &CostBreakdown{})

	require.NotNil(t, log.SourceGroupID)
	require.Equal(t, sourceGroupID, *log.SourceGroupID)
}

func TestOpenAIUsageLogCapturesAccountSourceGroupID(t *testing.T) {
	groupID := int64(10)
	sourceGroupID := int64(20)
	usageRepo := &openAIRecordUsageLogRepoStub{inserted: true}
	svc := newOpenAIRecordUsageServiceForTest(usageRepo, &openAIRecordUsageUserRepoStub{}, &openAIRecordUsageSubRepoStub{}, nil)

	err := svc.RecordUsage(context.Background(), &OpenAIRecordUsageInput{
		Result: &OpenAIForwardResult{
			RequestID: "source-group-openai",
			Model:     "gpt-5.1",
			Usage:     OpenAIUsage{InputTokens: 1, OutputTokens: 1},
		},
		APIKey:  &APIKey{ID: 2, GroupID: &groupID, Group: &Group{ID: groupID, Platform: PlatformOpenAI, RateMultiplier: 1}},
		User:    &User{ID: 1},
		Account: &Account{ID: 3, Platform: PlatformOpenAI, SourceGroupID: &sourceGroupID},
	})

	require.NoError(t, err)
	require.NotNil(t, usageRepo.lastLog)
	require.NotNil(t, usageRepo.lastLog.SourceGroupID)
	require.Equal(t, sourceGroupID, *usageRepo.lastLog.SourceGroupID)
}
