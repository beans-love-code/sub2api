//go:build unit

package service

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPromaxUltrafastOverridesChannelTierMultiplier(t *testing.T) {
	service := &BillingService{}
	group := &Group{ID: 70, Name: "promax", Platform: PlatformOpenAI, RateMultiplier: 0.17}
	tokens := UsageTokens{InputTokens: 1000, OutputTokens: 200, CacheCreationTokens: 300, CacheReadTokens: 400}
	standard := 1000*1e-6 + 200*5e-6 + 300*1.25e-6 + 400*0.25e-6
	for _, override := range []float64{0, 3, 6, 8, 12} {
		t.Run(fmt.Sprintf("channel_multiplier_%g", override), func(t *testing.T) {
			channelMultiplier := override
			base := &ModelPricing{
				InputPricePerToken: 1e-6, OutputPricePerToken: 5e-6,
				CacheCreationPricePerToken: 1.25e-6, CacheReadPricePerToken: 0.25e-6,
				UltrafastMultiplier: 6, UltrafastMultiplierOverride: &channelMultiplier,
			}
			resolved := &ResolvedPricing{Mode: BillingModeToken, Source: PricingSourceChannel, BasePricing: base}
			cost, err := service.CalculateCostUnified(CostInput{
				Ctx: context.Background(), Model: "custom-tier-model", Group: group,
				Tokens: tokens, RateMultiplier: group.RateMultiplier, ServiceTier: "ultrafast",
				Resolver: &ModelPricingResolver{billingService: service}, Resolved: resolved,
			})
			require.NoError(t, err)
			require.InDelta(t, standard*8, cost.TotalCost, 1e-12)
			require.InDelta(t, standard*8*0.17, cost.ActualCost, 1e-12)
			require.Equal(t, override, channelMultiplier)
			require.Same(t, &channelMultiplier, base.UltrafastMultiplierOverride)
			require.Equal(t, 6.0, base.UltrafastMultiplier)

			// The same resolved card remains usable by other groups at the
			// configured channel price, including an explicit in-memory zero.
			cost, err = service.CalculateCostUnified(CostInput{
				Ctx: context.Background(), Model: "custom-tier-model", Group: &Group{ID: 71, Name: "other", Platform: PlatformOpenAI},
				Tokens: tokens, RateMultiplier: 1, ServiceTier: "ultrafast",
				Resolver: &ModelPricingResolver{billingService: service}, Resolved: resolved,
			})
			require.NoError(t, err)
			require.InDelta(t, standard*override, cost.TotalCost, 1e-12)
		})
	}
}

func TestPromaxUltrafastGroupOverrideDoesNotChangeOtherTiers(t *testing.T) {
	channelMultiplier := 3.0
	base := &ModelPricing{UltrafastMultiplier: 6, UltrafastMultiplierOverride: &channelMultiplier}
	group := &Group{ID: 70, Name: "promax", Platform: PlatformOpenAI}
	for _, tier := range []string{"", "default", "priority", "flex"} {
		require.Same(t, base, pricingForPromaxUltrafast(base, group, tier), tier)
	}
	for _, other := range []*Group{nil, {ID: 71, Name: "promax", Platform: PlatformOpenAI}, {ID: 70, Name: "other", Platform: PlatformOpenAI}, {ID: 70, Name: "promax", Platform: PlatformAnthropic}} {
		require.Same(t, base, pricingForPromaxUltrafast(base, other, "ultrafast"))
	}
	cloned := pricingForPromaxUltrafast(base, group, " UltraFast ")
	require.NotSame(t, base, cloned)
	require.NotSame(t, base.UltrafastMultiplierOverride, cloned.UltrafastMultiplierOverride)
	require.Equal(t, 8.0, configuredServiceTierMultiplier("ultrafast", cloned))
	require.Equal(t, 3.0, configuredServiceTierMultiplier("ultrafast", base))
}
