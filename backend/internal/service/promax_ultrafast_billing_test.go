//go:build unit

package service

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestPromaxUltrafastBillsEightTimesStandard(t *testing.T) {
	service := &BillingService{}
	base := &ModelPricing{
		InputPricePerToken: 1e-6, OutputPricePerToken: 5e-6,
		CacheCreationPricePerToken: 1.25e-6, CacheReadPricePerToken: 0.25e-6,
		UltrafastMultiplier: 6,
	}
	resolved := &ResolvedPricing{Mode: BillingModeToken, Source: PricingSourceGroup, BasePricing: base}
	group := &Group{ID: 70, Name: "promax", Platform: PlatformOpenAI, RateMultiplier: 0.16}
	tokens := UsageTokens{InputTokens: 1000, OutputTokens: 200, CacheCreationTokens: 300, CacheReadTokens: 400}
	standard := 1000*1e-6 + 200*5e-6 + 300*1.25e-6 + 400*0.25e-6

	for _, tt := range []struct {
		name  string
		group *Group
		tier  string
		want  float64
	}{
		{name: "promax ultrafast", group: group, tier: "ultrafast", want: 8},
		{name: "promax tier case normalization", group: group, tier: " UltraFast ", want: 8},
		{name: "promax standard", group: group, tier: "", want: 1},
		{name: "promax priority", group: group, tier: "priority", want: 2},
		{name: "other group same name", group: &Group{ID: 71, Name: "promax", Platform: PlatformOpenAI}, tier: "ultrafast", want: 6},
		{name: "other group same id", group: &Group{ID: 70, Name: "other", Platform: PlatformOpenAI}, tier: "ultrafast", want: 6},
		{name: "other platform", group: &Group{ID: 70, Name: "promax", Platform: PlatformAnthropic}, tier: "ultrafast", want: 6},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cost, err := service.CalculateCostUnified(CostInput{
				Ctx: context.Background(), Model: "custom-tier-model", Group: tt.group,
				Tokens: tokens, RateMultiplier: 0.16, ServiceTier: tt.tier,
				Resolver: &ModelPricingResolver{billingService: service}, Resolved: resolved,
			})
			require.NoError(t, err)
			require.InDelta(t, standard*tt.want, cost.TotalCost, 1e-12)
			require.InDelta(t, standard*tt.want*0.16, cost.ActualCost, 1e-12)
		})
	}
	// A shared model card must not retain the group-specific override.
	require.InDelta(t, 6, base.UltrafastMultiplier, 1e-12)
}

func TestPromaxUltrafastRecordUsageDeductsEightTimes(t *testing.T) {
	for _, tt := range []struct {
		name         string
		groupName    string
		observedTier string
		accountType  string
		wantTier     string
		wantFactor   float64
	}{
		{name: "oauth default echo keeps ultrafast", groupName: "promax", observedTier: "default", accountType: AccountTypeOAuth, wantTier: "ultrafast", wantFactor: 8},
		{name: "api key upstream echo keeps ultrafast", groupName: "promax", observedTier: "default", accountType: AccountTypeAPIKey, wantTier: "ultrafast", wantFactor: 8},
		{name: "different group", groupName: "other", observedTier: "ultrafast", accountType: AccountTypeAPIKey, wantTier: "ultrafast", wantFactor: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			usageRepo := &openAIRecordUsageLogRepoStub{inserted: true}
			userRepo := &openAIRecordUsageUserRepoStub{}
			svc := newOpenAIRecordUsageServiceForTest(usageRepo, userRepo, &openAIRecordUsageSubRepoStub{}, nil)
			svc.resolver = NewModelPricingResolver(nil, svc.billingService)
			inputPrice, outputPrice := 0.001, 0.002
			group := &Group{ID: 70, Name: tt.groupName, Platform: PlatformOpenAI, Status: StatusActive,
				Hydrated: true, RateMultiplier: 0.16, ModelPricing: []ChannelModelPricing{{
					Models: []string{"gpt-5.6-sol"}, BillingMode: BillingModeToken,
					InputPrice: &inputPrice, OutputPrice: &outputPrice,
				}},
			}
			tier := "ultrafast"
			err := svc.RecordUsage(context.Background(), &OpenAIRecordUsageInput{
				Result: &OpenAIForwardResult{RequestID: "resp_promax_ultrafast_" + tt.name,
					ServiceTier: &tier, UpstreamResponseServiceTier: tt.observedTier,
					Usage: OpenAIUsage{InputTokens: 100, OutputTokens: 50},
					Model: "gpt-5.6-sol", Duration: time.Second},
				APIKey:  &APIKey{ID: 1024, GroupID: &group.ID, Group: group},
				User:    &User{ID: 2024},
				Account: &Account{ID: 3024, Platform: PlatformOpenAI, Type: tt.accountType},
			})
			require.NoError(t, err)
			require.NotNil(t, usageRepo.lastLog)
			require.Equal(t, tt.wantTier, *usageRepo.lastLog.ServiceTier)
			base := 100*inputPrice + 50*outputPrice
			require.InDelta(t, base*tt.wantFactor, usageRepo.lastLog.TotalCost, 1e-10)
			require.InDelta(t, base*tt.wantFactor*0.16, usageRepo.lastLog.ActualCost, 1e-10)
			require.Equal(t, 1, userRepo.deductCalls)
			require.InDelta(t, base*tt.wantFactor*0.16, userRepo.lastAmount, 1e-10)
		})
	}
}

func TestPromaxUltrafastWithoutResolver(t *testing.T) {
	svc := NewBillingService(&config.Config{}, nil)
	group := &Group{ID: 70, Name: "promax", Platform: PlatformOpenAI}
	tokens := UsageTokens{InputTokens: 100, OutputTokens: 50}
	cost, err := svc.CalculateCostUnified(CostInput{Model: "gpt-5.6-sol", Group: group,
		Tokens: tokens, RateMultiplier: 0.16, ServiceTier: "ultrafast"})
	require.NoError(t, err)
	baseline, err := svc.CalculateCost("gpt-5.6-sol", tokens, 1)
	require.NoError(t, err)
	require.InDelta(t, baseline.TotalCost*8, cost.TotalCost, 1e-12)
	require.InDelta(t, baseline.TotalCost*8*0.16, cost.ActualCost, 1e-12)

	requestCost, err := svc.CalculateTokenCostForRequest(TokenCostRequest{Model: "gpt-5.6-sol", Group: group,
		Tokens: tokens, RateMultiplier: 0.16, ServiceTier: "ultrafast"})
	require.NoError(t, err)
	require.InDelta(t, cost.ActualCost, requestCost.ActualCost, 1e-12)

	gateway := &OpenAIGatewayService{billingService: svc}
	gatewayCost, err := gateway.calculateOpenAIRecordUsageTokenCost(context.Background(),
		&APIKey{Group: group}, "gpt-5.6-sol", 0.16, time.Time{}, tokens, "ultrafast", "", nil, false)
	require.NoError(t, err)
	require.InDelta(t, cost.ActualCost, gatewayCost.ActualCost, 1e-12)
}
