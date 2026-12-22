//go:build unit

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

// newPlazaService 构造 ListGroups 测试用的 ModelPlazaService（不接计费服务：展示定价原样透传）。
func newPlazaService(channels []Channel, groups []Group, pricing *PricingService) *ModelPlazaService {
	repo := &mockChannelRepository{
		listAllFn: func(ctx context.Context) ([]Channel, error) { return channels, nil },
	}
	return NewModelPlazaService(repo, &stubGroupRepoForAvailable{activeGroups: groups}, pricing, nil, nil, nil, nil)
}

type plazaAccountCatalogRepo struct {
	AccountRepository
	byGroup map[int64][]Account
}

func (r *plazaAccountCatalogRepo) ListByGroup(_ context.Context, groupID int64) ([]Account, error) {
	return r.byGroup[groupID], nil
}

func (r *plazaAccountCatalogRepo) ListSchedulableByGroupID(_ context.Context, groupID int64) ([]Account, error) {
	return r.byGroup[groupID], nil
}

type plazaCompositeRoutesRepo struct {
	CompositeModelRouteRepository
	routes []CompositeModelRoute
}

func (r *plazaCompositeRoutesRepo) ListByGroup(_ context.Context, _ int64, _ bool) ([]CompositeModelRoute, error) {
	return r.routes, nil
}

func TestListPlazaGroups_AccountGroupsWithoutChannels(t *testing.T) {
	groups := []Group{
		{ID: 70, Name: "promax", Platform: PlatformOpenAI},
		{ID: 93, Name: "awsb", Platform: PlatformAnthropic},
		{ID: 62, Name: "kiro", Platform: PlatformAnthropic, ModelAllowlist: GroupModelAllowlist{Enabled: true, Models: []string{"claude-sonnet-5-5"}}},
		{ID: 99, Name: "empty", Platform: PlatformOpenAI},
	}
	accounts := &plazaAccountCatalogRepo{byGroup: map[int64][]Account{
		70: {{Platform: PlatformOpenAI, Credentials: map[string]any{"model_mapping": map[string]any{"custom-gpt": "gpt-5.5"}}}},
		93: {{Platform: PlatformAnthropic, Credentials: map[string]any{"model_mapping": map[string]any{"claude-opus-5-5": "claude-opus-upstream"}}}},
		62: {{Platform: PlatformAnthropic, Credentials: map[string]any{"model_mapping": map[string]any{"claude-sonnet-5-5": "sonnet-upstream", "claude-opus-5-5": "opus-upstream"}}}},
	}}
	svc := newPlazaService(nil, groups, nil)
	svc.gatewayService = &GatewayService{accountRepo: accounts}
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, out, 3)
	byID := make(map[int64]PlazaGroup)
	for _, group := range out {
		byID[group.ID] = group
	}
	require.Contains(t, plazaModelsByName(byID[70].Models), "custom-gpt")
	require.Contains(t, plazaModelsByName(byID[93].Models), "claude-opus-5-5")
	require.Len(t, byID[62].Models, 1)
	require.Equal(t, "claude-sonnet-5-5", byID[62].Models[0].Name)
}

func TestListPlazaGroups_UnmappedAccountDefaultsAndRealPricing(t *testing.T) {
	groups := []Group{{ID: 70, Name: "default-openai", Platform: PlatformOpenAI, RateMultiplier: 1}}
	svc := newPlazaServiceWithBilling(nil, groups, nil, nil)
	svc.gatewayService = &GatewayService{accountRepo: &plazaAccountCatalogRepo{byGroup: map[int64][]Account{
		70: {{Platform: PlatformOpenAI}},
	}}}
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, out, 1)
	require.NotEmpty(t, out[0].Models)
	models := plazaModelsByName(out[0].Models)
	for _, id := range defaultModelsListCandidateIDs(PlatformOpenAI) {
		require.Contains(t, models, id)
	}
	require.NotNil(t, models["gpt-5.4"].Pricing)
	require.NotNil(t, models["gpt-5.4"].Pricing.InputPrice)
	require.Greater(t, *models["gpt-5.4"].Pricing.InputPrice, 0.0)
}

func TestListPlazaGroups_CompositeAccountMappingsAndRoutesWithoutChannels(t *testing.T) {
	groups := []Group{{ID: 80, Name: "composite", Platform: PlatformComposite}}
	svc := newPlazaService(nil, groups, nil)
	svc.gatewayService = &GatewayService{
		accountRepo: &plazaAccountCatalogRepo{byGroup: map[int64][]Account{80: {
			{Platform: PlatformDeepseek, Credentials: map[string]any{"model_mapping": map[string]any{"deepseek-v4-pro": "upstream-ds", "deepseek-*": "wildcard"}}},
			{Platform: PlatformAnthropic, Credentials: map[string]any{"model_mapping": map[string]any{"claude-opus-5-5": "upstream-opus"}}},
			{Platform: PlatformKimi},
		}}},
		compositeResolver: NewCompositeRouteResolver(&plazaCompositeRoutesRepo{routes: []CompositeModelRoute{
			{PublicModel: "my-alias", TargetPlatform: PlatformOpenAI, MatchType: CompositeRouteMatchExact, Enabled: true},
		}}),
	}
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, out, 1)
	models := plazaModelsByName(out[0].Models)
	require.Contains(t, models, "deepseek-v4-pro")
	require.Equal(t, PlatformDeepseek, models["deepseek-v4-pro"].Platform)
	require.Contains(t, models, "claude-opus-5-5")
	require.Contains(t, models, "my-alias")
	require.Equal(t, PlatformOpenAI, models["my-alias"].Platform)
	require.NotContains(t, models, "deepseek-*")
	for _, model := range out[0].Models {
		require.NotEqual(t, PlatformKimi, model.Platform, "unmapped CN account must not expose Claude defaults")
	}
}

func TestListPlazaGroups_AccountAliasUsesBillingFallbackAndPreservesExplicitCards(t *testing.T) {
	const alias = "custom-gpt"
	for _, source := range []string{"upstream", "group", "channel"} {
		t.Run(source, func(t *testing.T) {
			group := Group{ID: 70, Name: "promax", Platform: PlatformOpenAI, RateMultiplier: 1, LongContextPricingEnabled: true}
			card := ChannelModelPricing{Platform: PlatformOpenAI, Models: []string{alias}, BillingMode: BillingModeToken,
				InputPrice: testPtrFloat64(1e-6), OutputPrice: testPtrFloat64(2e-6),
				CacheReadPrice: testPtrFloat64(0.1e-6), CacheWritePrice: testPtrFloat64(1.25e-6)}
			var channels []Channel
			wantModel := "gpt-5.5"
			if source == "group" {
				group.ModelPricing = []ChannelModelPricing{card}
				wantModel = alias
			}
			if source == "channel" {
				card.TimePricing = &ChannelTimePricing{Timezone: "UTC", Periods: []ChannelTimePricingPeriod{{StartTime: "01:00", EndTime: "02:00", Multiplier: 0.5}}}
				channels = []Channel{{ID: 1, Name: "explicit", Status: StatusActive, GroupIDs: []int64{70}, ModelPricing: []ChannelModelPricing{card}}}
				wantModel = alias
			}
			svc := newPlazaServiceWithBilling(channels, []Group{group}, map[int64]string{70: PlatformOpenAI}, nil)
			svc.gatewayService = &GatewayService{accountRepo: &plazaAccountCatalogRepo{byGroup: map[int64][]Account{
				70: {{Platform: PlatformOpenAI, Credentials: map[string]any{"model_mapping": map[string]any{alias: "gpt-5.5"}}}},
			}}}
			out, err := svc.ListGroups(context.Background())
			require.NoError(t, err)
			require.Len(t, out, 1)
			model := plazaModelsByName(out[0].Models)[alias]
			require.Equal(t, alias, model.Name)
			require.Equal(t, wantModel, model.billingModel)
			require.NotNil(t, model.Pricing)
			want, err := svc.billingService.ResolveContextPricingSchedule(context.Background(), svc.resolver, ContextPricingScheduleInput{Model: wantModel, Group: &group, Platform: PlatformOpenAI})
			require.NoError(t, err)
			require.NotNil(t, want)
			require.Equal(t, want.Tiers[0].Input, model.Pricing.InputPrice)
			require.Equal(t, want.Tiers[0].Output, model.Pricing.OutputPrice)
			require.Equal(t, want.Tiers[0].CacheRead, model.Pricing.CacheReadPrice)
			require.Equal(t, want.Tiers[0].CacheWrite, model.Pricing.CacheWritePrice)
			require.Equal(t, want.TimePricing, model.TimePricing)
			if len(want.Tiers) > 1 {
				require.Equal(t, plazaIntervalsFromTiers(want.Tiers), model.Pricing.Intervals)
			}
		})
	}
}

type plazaPinnedCatalogStub struct {
	body    []byte
	err     error
	account *Account
	calls   int
}

func (s *plazaPinnedCatalogStub) FetchPinnedOpenAIModelsList(_ context.Context, _ *Group, _ int, _ string) (*OpenAIModelsResponse, *Account, error) {
	s.calls++
	return &OpenAIModelsResponse{Body: s.body}, s.account, s.err
}

func TestListPlazaGroups_PinnedCatalogueIsAuthoritative(t *testing.T) {
	for _, tc := range []struct {
		name      string
		body      string
		err       error
		wantCount int
	}{
		{name: "custom upstream ID", body: `{"data":[{"id":"pinned-custom"}]}`, wantCount: 1},
		{name: "empty catalogue", body: `{"data":[]}`},
		{name: "discovery failed", err: errors.New("unavailable")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := Group{ID: 70, Name: "pinned", Platform: PlatformOpenAI,
				CodexModelsManifestConfig: GroupCodexModelsManifestConfig{Enabled: true, AccountIDs: []int64{1}}}
			account := Account{ID: 1, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true,
				Credentials: map[string]any{"model_mapping": map[string]any{"pinned-custom": "gpt-5.5"}}}
			svc := newPlazaServiceWithBilling([]Channel{plazaPricedChannel(1, "old-default", []int64{70}, PlatformOpenAI, "gpt-5.4")}, []Group{group}, map[int64]string{70: PlatformOpenAI}, nil)
			svc.gatewayService = &GatewayService{accountRepo: &plazaAccountCatalogRepo{byGroup: map[int64][]Account{70: {account, {ID: 2, Platform: PlatformOpenAI}}}}}
			catalog := &plazaPinnedCatalogStub{body: []byte(tc.body), err: tc.err, account: &account}
			svc.pinnedCatalog = catalog
			out, err := svc.ListGroups(context.Background())
			require.NoError(t, err)
			require.Equal(t, 1, catalog.calls)
			require.Len(t, out, tc.wantCount)
			if tc.wantCount == 0 {
				return
			}
			require.Len(t, out[0].Models, 1)
			model := out[0].Models[0]
			require.Equal(t, "pinned-custom", model.Name)
			require.Equal(t, "gpt-5.5", model.billingModel)
			require.NotNil(t, model.Pricing)
			require.NotNil(t, model.Pricing.InputPrice)
		})
	}
}

func TestListPlazaGroups_ExactCompositeRouteReplacesDefaultPlatformAndPrice(t *testing.T) {
	group := Group{ID: 80, Name: "composite", Platform: PlatformComposite, RateMultiplier: 1}
	svc := newPlazaServiceWithBilling(nil, []Group{group}, nil, nil)
	svc.gatewayService = &GatewayService{
		accountRepo: &plazaAccountCatalogRepo{byGroup: map[int64][]Account{80: {{Platform: PlatformOpenAI}, {Platform: PlatformAnthropic}}}},
		compositeResolver: NewCompositeRouteResolver(&plazaCompositeRoutesRepo{routes: []CompositeModelRoute{
			{PublicModel: "gpt-5.4", TargetPlatform: PlatformAnthropic, UpstreamModel: "claude-opus-4-6", MatchType: CompositeRouteMatchExact, Enabled: true},
		}}),
	}
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, out, 1)
	var matched []PlazaModel
	for _, model := range out[0].Models {
		if model.Name == "gpt-5.4" {
			matched = append(matched, model)
		}
	}
	require.Len(t, matched, 1)
	require.Equal(t, PlatformAnthropic, matched[0].Platform)
	require.Equal(t, "claude-opus-4-6", matched[0].billingModel)
	want, err := svc.billingService.ResolveContextPricingSchedule(context.Background(), svc.resolver, ContextPricingScheduleInput{Model: "claude-opus-4-6", Group: &group, Platform: PlatformAnthropic})
	require.NoError(t, err)
	require.NotNil(t, matched[0].Pricing)
	require.Equal(t, want.Tiers[0].Input, matched[0].Pricing.InputPrice)
}

func plazaPricedChannel(id int64, name string, groupIDs []int64, platform string, models ...string) Channel {
	return Channel{
		ID:       id,
		Name:     name,
		Status:   StatusActive,
		GroupIDs: groupIDs,
		ModelPricing: []ChannelModelPricing{{
			Platform:    platform,
			Models:      models,
			BillingMode: BillingModeToken,
			InputPrice:  testPtrFloat64(3e-6),
			OutputPrice: testPtrFloat64(1.5e-5),
		}},
	}
}

func TestListPlazaGroups_GroupCentricAggregation(t *testing.T) {
	// 两个渠道挂同一分组:模型并入同一 PlazaGroup;无模型的分组不返回。
	channels := []Channel{
		plazaPricedChannel(1, "chA", []int64{10}, "anthropic", "claude-sonnet"),
		plazaPricedChannel(2, "chB", []int64{10}, "anthropic", "claude-opus"),
	}
	groups := []Group{
		{ID: 10, Name: "g-main", Description: "desc", Platform: "anthropic", RateMultiplier: 1},
		{ID: 20, Name: "g-empty", Platform: "anthropic", RateMultiplier: 0.5},
	}
	svc := newPlazaService(channels, groups, nil)
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, out, 1, "无模型的分组不应返回")
	require.Equal(t, int64(10), out[0].ID)
	require.Equal(t, "desc", out[0].Description)
	require.Len(t, out[0].Models, 2)
	// 组内模型按名称排序
	require.Equal(t, "claude-opus", out[0].Models[0].Name)
	require.Equal(t, "claude-sonnet", out[0].Models[1].Name)
}

func TestListPlazaGroups_Fable51HasNoImplicitReasoningMultiplier(t *testing.T) {
	ch := plazaPricedChannel(1, "ch", []int64{10}, "anthropic", "claude-fable-5-1")
	svc := newPlazaService([]Channel{ch}, []Group{{ID: 10, Platform: "anthropic"}}, nil)
	groups, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, groups, 1)
	require.Len(t, groups[0].Models, 1)
	require.Empty(t, groups[0].Models[0].Pricing.ReasoningEffortMultipliers)
}

func TestListPlazaGroups_DedupFirstWinsWithPricingUpgrade(t *testing.T) {
	// 同名模型:先见者胜;仅当已存条目无定价而新条目有定价时升级替换。
	unpriced := Channel{
		ID: 1, Name: "alpha", Status: StatusActive, GroupIDs: []int64{10},
		// mapping-only → SupportedModels 产出无定价条目
		ModelMapping: map[string]map[string]string{
			"anthropic": {"claude-sonnet": "claude-sonnet"},
		},
	}
	priced := plazaPricedChannel(2, "beta", []int64{10}, "anthropic", "claude-sonnet")
	groups := []Group{{ID: 10, Name: "g", Platform: "anthropic", RateMultiplier: 1}}

	// alpha(无价)按名称序先于 beta(有价):先见者无价,应被有价条目升级。
	svc := newPlazaService([]Channel{priced, unpriced}, groups, nil)
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, out, 1)
	require.Len(t, out[0].Models, 1)
	require.NotNil(t, out[0].Models[0].Pricing, "无价条目应被有价条目升级")
	require.NotNil(t, out[0].Models[0].Pricing.InputPrice)
}

func TestListPlazaGroups_PlatformIsolation(t *testing.T) {
	// 渠道同时有 anthropic/openai 定价,anthropic 分组只应看到 anthropic 模型。
	ch := Channel{
		ID: 1, Name: "multi", Status: StatusActive, GroupIDs: []int64{10, 20},
		ModelPricing: []ChannelModelPricing{
			{Platform: "anthropic", Models: []string{"claude-sonnet"}, InputPrice: testPtrFloat64(3e-6)},
			{Platform: "openai", Models: []string{"gpt-5"}, InputPrice: testPtrFloat64(2e-6)},
		},
	}
	groups := []Group{
		{ID: 10, Name: "g-claude", Platform: "anthropic", RateMultiplier: 1},
		{ID: 20, Name: "g-gpt", Platform: "openai", RateMultiplier: 1},
	}
	svc := newPlazaService([]Channel{ch}, groups, nil)
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, out, 2)
	byName := map[string][]PlazaModel{}
	for _, g := range out {
		byName[g.Name] = g.Models
	}
	require.Len(t, byName["g-claude"], 1)
	require.Equal(t, "claude-sonnet", byName["g-claude"][0].Name)
	require.Len(t, byName["g-gpt"], 1)
	require.Equal(t, "gpt-5", byName["g-gpt"][0].Name)
}

func TestListPlazaGroups_AppliesEachGroupsModelAllowlistAndPrice(t *testing.T) {
	sonnetInputPrice := 3e-6
	opusInputPrice := 15e-6
	ch := Channel{
		ID: 1, Name: "shared", Status: StatusActive, GroupIDs: []int64{10, 20, 30},
		ModelPricing: []ChannelModelPricing{
			{Platform: PlatformAnthropic, Models: []string{"claude-sonnet"}, BillingMode: BillingModeToken, InputPrice: &sonnetInputPrice},
			{Platform: PlatformAnthropic, Models: []string{"claude-opus"}, BillingMode: BillingModeToken, InputPrice: &opusInputPrice},
		},
	}
	groups := []Group{
		{ID: 10, Name: "sonnet-only", Platform: PlatformAnthropic, ModelAllowlist: GroupModelAllowlist{Enabled: true, Models: []string{"claude-sonnet"}}},
		{ID: 20, Name: "opus-only", Platform: PlatformAnthropic, ModelAllowlist: GroupModelAllowlist{Enabled: true, Models: []string{"claude-opus"}}},
		{ID: 30, Name: "no-listed-models", Platform: PlatformAnthropic, ModelAllowlist: GroupModelAllowlist{Enabled: true, Models: []string{"not-configured"}}},
	}

	out, err := newPlazaService([]Channel{ch}, groups, nil).ListGroups(context.Background())

	require.NoError(t, err)
	require.Len(t, out, 2, "a group with no callable, allowlisted models must be omitted")
	byID := make(map[int64]PlazaGroup, len(out))
	for _, group := range out {
		byID[group.ID] = group
	}
	require.Len(t, byID[10].Models, 1)
	require.Equal(t, "claude-sonnet", byID[10].Models[0].Name)
	require.InDelta(t, sonnetInputPrice, *byID[10].Models[0].Pricing.InputPrice, 1e-12)
	require.Len(t, byID[20].Models, 1)
	require.Equal(t, "claude-opus", byID[20].Models[0].Name)
	require.InDelta(t, opusInputPrice, *byID[20].Models[0].Pricing.InputPrice, 1e-12)
}

func TestListPlazaGroups_CompositeIncludesConfiguredConcretePlatforms(t *testing.T) {
	anthropicPrice := 3e-6
	openAIPrice := 2e-6
	ch := Channel{
		ID: 1, Name: "multi", Status: StatusActive, GroupIDs: []int64{10},
		ModelPricing: []ChannelModelPricing{
			{Platform: PlatformAnthropic, Models: []string{"shared-model"}, InputPrice: &anthropicPrice},
			{Platform: PlatformOpenAI, Models: []string{"shared-model"}, InputPrice: &openAIPrice},
			{Platform: "", Models: []string{"empty-platform"}},
			{Platform: PlatformComposite, Models: []string{"nested-composite"}},
			{Platform: "unknown-platform", Models: []string{"unknown-platform"}},
		},
	}
	groups := []Group{{ID: 10, Name: "composite", Platform: PlatformComposite, RateMultiplier: 1}}

	out, err := newPlazaService([]Channel{ch}, groups, nil).ListGroups(context.Background())

	require.NoError(t, err)
	require.Len(t, out, 1)
	require.Len(t, out[0].Models, 2, "only concrete platforms are included and same-named models remain distinct")
	require.Equal(t, PlatformAnthropic, out[0].Models[0].Platform)
	require.Equal(t, PlatformOpenAI, out[0].Models[1].Platform)
	require.InDelta(t, anthropicPrice, *out[0].Models[0].Pricing.InputPrice, 1e-12)
	require.InDelta(t, openAIPrice, *out[0].Models[1].Pricing.InputPrice, 1e-12)
}

func TestListPlazaGroups_CompositeAndOrdinaryGroupsDoNotLeakPlatforms(t *testing.T) {
	ch := Channel{
		ID: 1, Name: "multi", Status: StatusActive, GroupIDs: []int64{10, 20},
		ModelPricing: []ChannelModelPricing{
			{Platform: PlatformAnthropic, Models: []string{"claude-sonnet"}, InputPrice: testPtrFloat64(3e-6)},
			{Platform: PlatformOpenAI, Models: []string{"gpt-5"}, InputPrice: testPtrFloat64(2e-6)},
		},
	}
	groups := []Group{
		{ID: 10, Name: "anthropic-only", Platform: PlatformAnthropic, RateMultiplier: 1},
		{ID: 20, Name: "composite", Platform: PlatformComposite, RateMultiplier: 1},
	}

	out, err := newPlazaService([]Channel{ch}, groups, nil).ListGroups(context.Background())

	require.NoError(t, err)
	require.Len(t, out, 2)
	byName := map[string]PlazaGroup{}
	for _, group := range out {
		byName[group.Name] = group
	}
	require.Len(t, byName["anthropic-only"].Models, 1)
	require.Equal(t, []PlazaModel{{
		Name: "claude-sonnet", Platform: PlatformAnthropic, Pricing: byName["anthropic-only"].Models[0].Pricing,
	}}, byName["anthropic-only"].Models)
	require.Len(t, byName["composite"].Models, 2)
	require.Equal(t, []string{"claude-sonnet", "gpt-5"}, []string{
		byName["composite"].Models[0].Name,
		byName["composite"].Models[1].Name,
	})
	require.Equal(t, []string{PlatformAnthropic, PlatformOpenAI}, []string{
		byName["composite"].Models[0].Platform,
		byName["composite"].Models[1].Platform,
	})
}

func TestListPlazaGroups_InactiveChannelSkipped(t *testing.T) {
	inactive := plazaPricedChannel(1, "off", []int64{10}, "anthropic", "claude-sonnet")
	inactive.Status = "inactive"
	groups := []Group{{ID: 10, Name: "g", Platform: "anthropic", RateMultiplier: 1}}
	svc := newPlazaService([]Channel{inactive}, groups, nil)
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Empty(t, out)
}

func TestListPlazaGroups_SortedByRateMultiplierAsc(t *testing.T) {
	channels := []Channel{
		plazaPricedChannel(1, "ch", []int64{10, 20, 30}, "anthropic", "claude-sonnet"),
	}
	groups := []Group{
		{ID: 10, Name: "b-standard", Platform: "anthropic", RateMultiplier: 1},
		{ID: 20, Name: "a-standard", Platform: "anthropic", RateMultiplier: 1},
		{ID: 30, Name: "cheap", Platform: "anthropic", RateMultiplier: 0.5},
	}
	svc := newPlazaService(channels, groups, nil)
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, out, 3)
	require.Equal(t, "cheap", out[0].Name, "倍率低者在前")
	require.Equal(t, "a-standard", out[1].Name, "同倍率按名称")
	require.Equal(t, "b-standard", out[2].Name)
}

func TestListPlazaGroups_CatalogFallbackPricing(t *testing.T) {
	pricingSvc := newStubPricingServiceFromMap(map[string]*LiteLLMModelPricing{
		"claude-sonnet": {
			Mode:                                "chat",
			InputCostPerToken:                   3e-6,
			OutputCostPerToken:                  1.5e-5,
			CacheCreationInputTokenCost:         3.75e-6,
			CacheCreationInputTokenCostAbove1hr: 6e-6,
			CacheReadInputTokenCost:             3e-7,
		},
		"token-absent": {Mode: "image_generation", TokenPricingAbsent: true, OutputCostPerImage: 0.04},
	})
	channels := []Channel{{
		ID: 1, Name: "ch", Status: StatusActive, GroupIDs: []int64{10},
		ModelMapping: map[string]map[string]string{PlatformAnthropic: {
			"claude-sonnet": "claude-sonnet", "unknown-model": "unknown-model", "token-absent": "token-absent",
		}},
	}}
	groups := []Group{{ID: 10, Name: "g", Platform: PlatformAnthropic, RateMultiplier: 0.1}}
	svc := newPlazaServiceWithBilling(channels, groups, map[int64]string{10: PlatformAnthropic}, pricingSvc)
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, out, 1)
	require.Len(t, out[0].Models, 3)

	byName := map[string]PlazaModel{}
	for _, m := range out[0].Models {
		byName[m.Name] = m
	}
	// The displayed base card retains catalogue prices at a discounted group rate.
	price := byName["claude-sonnet"].Pricing
	require.NotNil(t, price)
	require.InDelta(t, 3e-6, *price.InputPrice, 1e-12)
	require.InDelta(t, 6e-6, *price.CacheWrite1hPrice, 1e-12)
	require.InDelta(t, 3e-7, *price.CacheReadPrice, 1e-12)
	require.Nil(t, byName["unknown-model"].Pricing)
	media := byName["token-absent"].Pricing
	require.NotNil(t, media)
	require.Equal(t, BillingModeImage, media.BillingMode)
	require.InDelta(t, 0.04, *media.PerRequestPrice, 1e-12)
}

func TestListPlazaGroups_GroupImagePriceOverridesChannelPricing(t *testing.T) {
	// 图片计费模型:档位价按实收口径合成(分组图片价 > 渠道档位价 > 渠道默认按次价),
	// 分组独立倍率字段透传;未配图片价的分组保持渠道定价原样。
	perReq := 0.2
	tier4K := 0.3
	imgPrice := 0.02
	channels := []Channel{{
		ID: 1, Name: "img-ch", Status: StatusActive, GroupIDs: []int64{10, 20},
		ModelPricing: []ChannelModelPricing{{
			Platform:        "openai",
			Models:          []string{"gpt-image-2"},
			BillingMode:     BillingModeImage,
			PerRequestPrice: &perReq,
			Intervals:       []PricingInterval{{TierLabel: "4K", PerRequestPrice: &tier4K}},
		}},
	}}
	groups := []Group{
		{ID: 10, Name: "g-media", Platform: "openai", RateMultiplier: 1,
			ImagePrice1K: &imgPrice, ImageRateIndependent: true, ImageRateMultiplier: 1,
			VideoRateIndependent: true, VideoRateMultiplier: 0.7},
		{ID: 20, Name: "g-plain", Platform: "openai", RateMultiplier: 0.1},
	}
	svc := newPlazaService(channels, groups, nil)
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, out, 2)
	byName := map[string]PlazaGroup{}
	for _, g := range out {
		byName[g.Name] = g
	}

	media := byName["g-media"]
	require.True(t, media.ImageRateIndependent)
	require.True(t, media.VideoRateIndependent)
	require.InDelta(t, 0.7, media.VideoRateMultiplier, 1e-9)
	require.InDelta(t, 1.0, media.ImageRateMultiplier, 1e-9)
	require.Len(t, media.Models, 1)
	p := media.Models[0].Pricing
	require.NotNil(t, p)
	require.Len(t, p.Intervals, 3)
	tierPrices := map[string]float64{}
	for _, iv := range p.Intervals {
		require.NotNil(t, iv.PerRequestPrice)
		tierPrices[iv.TierLabel] = *iv.PerRequestPrice
	}
	require.InDelta(t, 0.02, tierPrices["1K"], 1e-9, "1K 用分组图片价")
	require.InDelta(t, 0.2, tierPrices["2K"], 1e-9, "2K 分组未配,回落渠道默认按次价")
	require.InDelta(t, 0.3, tierPrices["4K"], 1e-9, "4K 分组未配,回落渠道档位价")

	plain := byName["g-plain"]
	require.False(t, plain.ImageRateIndependent)
	require.False(t, plain.VideoRateIndependent)
	require.Len(t, plain.Models, 1)
	pp := plain.Models[0].Pricing
	require.NotNil(t, pp)
	require.Len(t, pp.Intervals, 1, "未配分组图片价:渠道定价原样")
	require.InDelta(t, 0.2, *pp.PerRequestPrice, 1e-9)

	// 合成为克隆,渠道原始定价不被修改
	require.Len(t, channels[0].ModelPricing[0].Intervals, 1)
}

func TestListPlazaGroups_GroupModelImagePricingWinsOverGroupImageTiers(t *testing.T) {
	groupImage1K, groupImage2K, groupImage4K := 0.05, 0.055, 0.06
	model1K, model2K, model4K := 0.05, 0.075, 0.1
	channels := []Channel{{
		ID: 1, Name: "img-ch", Status: StatusActive, GroupIDs: []int64{10},
		ModelPricing: []ChannelModelPricing{{
			Platform:        "openai",
			Models:          []string{"yeahzi-image"},
			BillingMode:     BillingModeImage,
			PerRequestPrice: testPtrFloat64(0.2),
		}},
	}}
	groups := []Group{{
		ID: 10, Name: "g", Platform: "openai", RateMultiplier: 1,
		ImagePrice1K: &groupImage1K, ImagePrice2K: &groupImage2K, ImagePrice4K: &groupImage4K,
		ModelPricing: []ChannelModelPricing{{
			Platform:        "openai",
			Models:          []string{"yeahzi-image"},
			BillingMode:     BillingModeImage,
			PerRequestPrice: testPtrFloat64(0.1),
			Intervals: []PricingInterval{
				{TierLabel: "1K", PerRequestPrice: &model1K},
				{TierLabel: "2K", PerRequestPrice: &model2K},
				{TierLabel: "4K", PerRequestPrice: &model4K},
			},
		}},
	}}

	out, err := newPlazaService(channels, groups, nil).ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, out, 1)
	require.Len(t, out[0].Models, 1)
	p := out[0].Models[0].Pricing
	require.Equal(t, BillingModeImage, p.BillingMode)
	require.Len(t, p.Intervals, 3)
	tierPrices := map[string]float64{}
	for _, iv := range p.Intervals {
		require.NotNil(t, iv.PerRequestPrice)
		tierPrices[iv.TierLabel] = *iv.PerRequestPrice
	}
	require.InDelta(t, 0.05, tierPrices["1K"], 1e-9)
	require.InDelta(t, 0.075, tierPrices["2K"], 1e-9)
	require.InDelta(t, 0.1, tierPrices["4K"], 1e-9)
}

func TestListPlazaGroups_GroupModelFlatImagePriceWinsOverGroupImageTiers(t *testing.T) {
	groupPrice := 0.2
	channels := []Channel{{
		ID: 1, Name: "img-ch", Status: StatusActive, GroupIDs: []int64{10},
		ModelPricing: []ChannelModelPricing{{
			Platform: "openai", Models: []string{"gemini-3.1-flash-lite-image"},
			BillingMode: BillingModeImage, PerRequestPrice: testPtrFloat64(0.2),
		}},
	}}
	groups := []Group{{
		ID: 10, Name: "g", Platform: "openai", RateMultiplier: 1,
		ImagePrice1K: &groupPrice,
		ModelPricing: []ChannelModelPricing{{
			Platform: "openai", Models: []string{"gemini-3.1-flash-lite-image"},
			BillingMode: BillingModeImage, PerRequestPrice: testPtrFloat64(0.1),
		}},
	}}

	out, err := newPlazaService(channels, groups, nil).ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, out, 1)
	p := out[0].Models[0].Pricing
	require.Equal(t, BillingModeImage, p.BillingMode)
	require.NotNil(t, p.PerRequestPrice)
	require.InDelta(t, 0.1, *p.PerRequestPrice, 1e-9)
	require.Empty(t, p.Intervals, "模型级固定价不应被分组图片档位覆盖")
}

func TestListPlazaGroups_GroupImagePriceIgnoredForNonImageModes(t *testing.T) {
	// token 模式定价不受分组图片价影响。
	imgPrice := 0.02
	channels := []Channel{plazaPricedChannel(1, "ch", []int64{10}, "openai", "gpt-5")}
	groups := []Group{{ID: 10, Name: "g", Platform: "openai", RateMultiplier: 1, ImagePrice1K: &imgPrice}}
	svc := newPlazaService(channels, groups, nil)
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, out, 1)
	p := out[0].Models[0].Pricing
	require.NotNil(t, p)
	require.Empty(t, p.Intervals)
	require.NotNil(t, p.InputPrice)
	require.Nil(t, p.PerRequestPrice)
}

func TestListPlazaGroups_Image8KTierShownOnlyWhenExplicitlyPriced(t *testing.T) {
	p1K, p2K, p4K, p8K := 0.03, 0.05, 0.11, 0.34
	ch8K := 0.35

	t.Run("hides 8K when neither group nor channel configures 8K", func(t *testing.T) {
		channels := []Channel{{
			ID: 1, Name: "img-ch", Status: StatusActive, GroupIDs: []int64{10},
			ModelPricing: []ChannelModelPricing{{
				Platform:        PlatformGemini,
				Models:          []string{"gemini-3-pro-image"},
				BillingMode:     BillingModeImage,
				PerRequestPrice: testPtrFloat64(0.134),
			}},
		}}
		groups := []Group{{
			ID: 10, Name: "g", Platform: PlatformGemini, RateMultiplier: 1,
			ImagePrice1K: &p1K, ImagePrice2K: &p2K, ImagePrice4K: &p4K,
		}}

		out, err := newPlazaService(channels, groups, nil).ListGroups(context.Background())
		require.NoError(t, err)
		require.Len(t, out, 1)
		p := out[0].Models[0].Pricing
		require.Len(t, p.Intervals, 3)
		labels := []string{p.Intervals[0].TierLabel, p.Intervals[1].TierLabel, p.Intervals[2].TierLabel}
		require.Equal(t, []string{"1K", "2K", "4K"}, labels)
	})

	t.Run("shows 8K when group configures ImagePrice8K", func(t *testing.T) {
		channels := []Channel{{
			ID: 1, Name: "img-ch", Status: StatusActive, GroupIDs: []int64{10},
			ModelPricing: []ChannelModelPricing{{
				Platform:        PlatformGemini,
				Models:          []string{"gemini-nano-banana-3"},
				BillingMode:     BillingModeImage,
				PerRequestPrice: testPtrFloat64(0.05),
			}},
		}}
		groups := []Group{{
			ID: 10, Name: "g", Platform: PlatformGemini, RateMultiplier: 1,
			ImagePrice1K: &p1K, ImagePrice2K: &p2K, ImagePrice4K: &p4K, ImagePrice8K: &p8K,
		}}

		out, err := newPlazaService(channels, groups, nil).ListGroups(context.Background())
		require.NoError(t, err)
		p := out[0].Models[0].Pricing
		require.Len(t, p.Intervals, 4)
		require.Equal(t, "8K", p.Intervals[3].TierLabel)
		require.InDelta(t, 0.34, *p.Intervals[3].PerRequestPrice, 1e-9)
	})

	t.Run("shows channel 8K when channel interval configures 8K and group overrides it when set", func(t *testing.T) {
		channels := []Channel{{
			ID: 1, Name: "img-ch", Status: StatusActive, GroupIDs: []int64{10, 11},
			ModelPricing: []ChannelModelPricing{{
				Platform:        PlatformGemini,
				Models:          []string{"gemini-nano-banana-3"},
				BillingMode:     BillingModeImage,
				PerRequestPrice: testPtrFloat64(0.05),
				Intervals: []PricingInterval{
					{TierLabel: "8K", PerRequestPrice: &ch8K},
				},
			}},
		}}
		groups := []Group{
			{ID: 10, Name: "g-channel-8k", Platform: PlatformGemini, RateMultiplier: 1, ImagePrice1K: &p1K},
			{ID: 11, Name: "g-group-8k", Platform: PlatformGemini, RateMultiplier: 1, ImagePrice1K: &p1K, ImagePrice8K: &p8K},
		}

		out, err := newPlazaService(channels, groups, nil).ListGroups(context.Background())
		require.NoError(t, err)
		require.Len(t, out, 2)
		byName := map[string]*ChannelModelPricing{}
		for _, g := range out {
			byName[g.Name] = g.Models[0].Pricing
		}
		require.Len(t, byName["g-channel-8k"].Intervals, 4)
		require.Equal(t, "8K", byName["g-channel-8k"].Intervals[3].TierLabel)
		require.InDelta(t, 0.35, *byName["g-channel-8k"].Intervals[3].PerRequestPrice, 1e-9)

		require.Len(t, byName["g-group-8k"].Intervals, 4)
		require.Equal(t, "8K", byName["g-group-8k"].Intervals[3].TierLabel)
		require.InDelta(t, 0.34, *byName["g-group-8k"].Intervals[3].PerRequestPrice, 1e-9)
	})
}

func TestListPlazaGroups_RepoErrorsPropagate(t *testing.T) {
	sentinel := errors.New("boom")
	repo := &mockChannelRepository{
		listAllFn: func(ctx context.Context) ([]Channel, error) { return nil, sentinel },
	}
	svc := NewModelPlazaService(repo, &stubGroupRepoForAvailable{}, nil, nil, nil, nil, nil)
	out, err := svc.ListGroups(context.Background())
	require.Nil(t, out)
	require.ErrorIs(t, err, sentinel)

	svc2 := NewModelPlazaService(
		&mockChannelRepository{listAllFn: func(ctx context.Context) ([]Channel, error) { return nil, nil }},
		&stubGroupRepoForAvailable{listActiveErr: sentinel},
		nil, nil, nil, nil, nil,
	)
	out2, err2 := svc2.ListGroups(context.Background())
	require.Nil(t, out2)
	require.ErrorIs(t, err2, sentinel)
}

// newPlazaServiceWithBilling 构造接入计费服务与解析器的广场服务：解析器的渠道服务与广场共用同一份渠道数据。
func newPlazaServiceWithBilling(channels []Channel, groups []Group, groupPlatforms map[int64]string, catalog *PricingService) *ModelPlazaService {
	repo := &mockChannelRepository{
		listAllFn: func(ctx context.Context) ([]Channel, error) { return channels, nil },
		getGroupPlatformsFn: func(ctx context.Context, _ []int64) (map[int64]string, error) {
			return groupPlatforms, nil
		},
	}
	cs := NewChannelService(repo, nil, nil, nil, nil)
	bs := NewBillingService(&config.Config{}, catalog)
	return NewModelPlazaService(repo, &stubGroupRepoForAvailable{activeGroups: groups}, catalog, bs, NewModelPricingResolver(cs, bs), nil, nil)
}

func plazaModelsByName(models []PlazaModel) map[string]PlazaModel {
	out := make(map[string]PlazaModel, len(models))
	for _, m := range models {
		out[m.Name] = m
	}
	return out
}

func TestListPlazaGroups_AccountMediaPricesMatchRealBilling(t *testing.T) {
	group := Group{
		ID: 50, Name: "grok-ultra", Platform: PlatformGrok, RateMultiplier: 0.12,
		ImagePrice1K: testPtrFloat64(0.07), ImagePrice2K: testPtrFloat64(0.07), ImagePrice4K: testPtrFloat64(0.07),
		VideoPrice480P: testPtrFloat64(0.07), VideoPrice720P: testPtrFloat64(0.09), VideoPrice1080P: testPtrFloat64(0.16),
		VideoModelPrices: map[string]map[string]float64{"grok-imagine-video-1.5": {"480p": 0.12, "720p": 0.22, "1080p": 0.32}},
	}
	svc := newPlazaServiceWithBilling(nil, []Group{group}, nil, nil)
	svc.gatewayService = &GatewayService{accountRepo: &plazaAccountCatalogRepo{byGroup: map[int64][]Account{50: {{
		Platform: PlatformGrok, Credentials: map[string]any{"model_mapping": map[string]any{
			"grok-imagine-image-2.0": "grok-imagine-image-2.0", "grok-imagine-video-1.5": "grok-imagine-video-1.5",
		}},
	}}}}}
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, out, 1)
	models := plazaModelsByName(out[0].Models)
	image := models["grok-imagine-image-2.0"]
	require.NotNil(t, image.Pricing)
	require.Equal(t, BillingModeImage, image.Pricing.BillingMode)
	require.Equal(t, "image", image.PricingUnit)
	require.Len(t, image.Pricing.Intervals, 3)
	for _, tier := range image.Pricing.Intervals {
		require.InDelta(t, 0.07, *tier.PerRequestPrice, 1e-12)
		charged := svc.billingService.CalculateImageCost(image.Name, tier.TierLabel, 2,
			imagePriceConfigFromAPIKey(&APIKey{Group: &group}), 0.5)
		require.InDelta(t, *tier.PerRequestPrice*2*0.5, charged.ActualCost, 1e-12)
	}
	video := models["grok-imagine-video-1.5"]
	require.NotNil(t, video.Pricing)
	require.Equal(t, BillingModeVideo, video.Pricing.BillingMode)
	require.Equal(t, "second", video.PricingUnit)
	require.Len(t, video.Pricing.Intervals, 3)
	for _, tier := range video.Pricing.Intervals {
		require.InDelta(t, group.VideoModelPrices[video.Name][tier.TierLabel], *tier.PerRequestPrice, 1e-12)
		charged := svc.billingService.CalculateVideoCost(video.Name, tier.TierLabel, 2, 7, group.VideoPriceConfig(), 0.25)
		require.InDelta(t, *tier.PerRequestPrice*2*7*0.25, charged.ActualCost, 1e-12)
	}
}

func TestPlazaGrokMediaFallbackPreservesZeroAndTokenCards(t *testing.T) {
	group := Group{ID: 50, Platform: PlatformGrok, ImagePrice1K: testPtrFloat64(0),
		VideoModelPrices: map[string]map[string]float64{"grok-imagine-video-1.5": {"480p": 0}},
	}
	svc := newPlazaServiceWithBilling(nil, []Group{group}, nil, nil)
	for _, name := range []string{"grok-imagine-image-2.0", "grok-imagine-video-1.5"} {
		model := PlazaModel{Name: name, Platform: PlatformGrok}
		svc.fillDisplayPricing(context.Background(), &model, &group)
		require.NotNil(t, model.Pricing)
		require.Equal(t, 0.0, *model.Pricing.Intervals[0].PerRequestPrice, "explicit free tier must stay free")
		require.Greater(t, *model.Pricing.Intervals[1].PerRequestPrice, 0.0, "unconfigured tier uses real billing default")
	}
	group.ModelPricing = []ChannelModelPricing{{Models: []string{"grok-imagine-image-2.0"}, BillingMode: BillingModeToken,
		InputPrice: testPtrFloat64(1e-6), OutputPrice: testPtrFloat64(2e-6)}}
	model := PlazaModel{Name: "grok-imagine-image-2.0", Platform: PlatformGrok}
	svc.fillDisplayPricing(context.Background(), &model, &group)
	require.Equal(t, BillingModeToken, model.Pricing.BillingMode)
	require.Empty(t, model.PricingUnit)
	require.InDelta(t, 1e-6, *model.Pricing.InputPrice, 1e-12)
}

func TestPlazaGrokVideoFallbackKeepsChannelRequestUnits(t *testing.T) {
	const name = "grok-imagine-video-1.5"
	group := Group{ID: 50, Platform: PlatformGrok}
	channels := []Channel{{ID: 7, Name: "media", Status: StatusActive, GroupIDs: []int64{50},
		ModelPricing: []ChannelModelPricing{{Platform: PlatformGrok, Models: []string{name},
			BillingMode: BillingModePerRequest, PerRequestPrice: testPtrFloat64(0.9)}},
	}}
	svc := newPlazaServiceWithBilling(channels, []Group{group}, map[int64]string{50: PlatformGrok}, nil)
	model := PlazaModel{Name: name, Platform: PlatformGrok}
	require.True(t, svc.fillGrokMediaDisplayPricing(context.Background(), &model, &group))
	require.Equal(t, "request", model.PricingUnit)
	for _, tier := range model.Pricing.Intervals {
		require.InDelta(t, 0.9, *tier.PerRequestPrice, 1e-12)
	}
	actualGateway := &OpenAIGatewayService{billingService: svc.billingService, resolver: svc.resolver}
	charged := actualGateway.calculateOpenAIVideoCost(context.Background(), name, &APIKey{Group: &group, GroupID: &group.ID},
		&OpenAIForwardResult{VideoCount: 2, VideoDurationSeconds: 7, VideoResolution: "720p"}, 1)
	require.InDelta(t, 0.9*2, charged.TotalCost, 1e-12, "channel request card must not be multiplied by duration")
	group.VideoPrice480P = testPtrFloat64(0.12)
	model = PlazaModel{Name: name, Platform: PlatformGrok}
	require.False(t, svc.fillGrokMediaDisplayPricing(context.Background(), &model, &group), "mixed seconds/request tiers must not receive one misleading unit")
	require.Nil(t, model.Pricing)
}

func TestListGroups_TokenLadderFollowsGroupToggle(t *testing.T) {
	// 同一渠道挂开启/关闭阶梯的两个分组：实付档位随分组开关，官方阶梯不受影响。
	channels := []Channel{{
		ID: 1, Name: "ch", Status: StatusActive, GroupIDs: []int64{10, 20},
		ModelPricing: []ChannelModelPricing{{Platform: PlatformOpenAI, Models: []string{"gpt-5.4"}, BillingMode: BillingModeToken}},
	}}
	groups := []Group{
		{ID: 10, Name: "on", Platform: PlatformOpenAI, RateMultiplier: 1, LongContextPricingEnabled: true},
		{ID: 20, Name: "off", Platform: PlatformOpenAI, RateMultiplier: 2, LongContextPricingEnabled: false},
	}
	svc := newPlazaServiceWithBilling(channels, groups, map[int64]string{10: PlatformOpenAI, 20: PlatformOpenAI},
		newStubPricingServiceFromJSON(t, openAILadderCatalogJSON))
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, out, 2)

	on, off := out[0], out[1]
	require.True(t, on.LongContextPricingEnabled)
	require.False(t, off.LongContextPricingEnabled)

	onModel := on.Models[0]
	require.Equal(t, ContextPricingBasisWholeRequest, onModel.LongContextBasis)
	require.Len(t, onModel.Pricing.Intervals, 2)
	require.Equal(t, "≤272K", onModel.Pricing.Intervals[0].TierLabel)
	require.Equal(t, ">272K", onModel.Pricing.Intervals[1].TierLabel)
	require.InDelta(t, 2.5e-6, *onModel.Pricing.InputPrice, 1e-15)
	require.InDelta(t, 5e-6, *onModel.Pricing.Intervals[1].InputPrice, 1e-15)
	require.InDelta(t, 22.5e-6, *onModel.Pricing.Intervals[1].OutputPrice, 1e-15)
	require.InDelta(t, 5e-6, *onModel.Pricing.Intervals[1].CacheWritePrice, 1e-15)
	require.InDelta(t, 0.5e-6, *onModel.Pricing.Intervals[1].CacheReadPrice, 1e-15)

	offModel := off.Models[0]
	require.Empty(t, offModel.LongContextBasis)
	require.Empty(t, offModel.Pricing.Intervals)
	require.InDelta(t, 2.5e-6, *offModel.Pricing.InputPrice, 1e-15)

}

func TestListGroups_GeminiCatalogLadderShownWholeRequest(t *testing.T) {
	channels := []Channel{{
		ID: 1, Name: "ch", Status: StatusActive, GroupIDs: []int64{10},
		ModelMapping: map[string]map[string]string{PlatformGemini: {"gemini-2.5-pro": "gemini-2.5-pro"}},
	}}
	groups := []Group{{ID: 10, Name: "g", Platform: PlatformGemini, RateMultiplier: 1, LongContextPricingEnabled: true}}
	svc := newPlazaServiceWithBilling(channels, groups, map[int64]string{10: PlatformGemini},
		newStubPricingServiceFromJSON(t, geminiLadderCatalogJSON))
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, out, 1)
	m := out[0].Models[0]
	require.Equal(t, ContextPricingBasisWholeRequest, m.LongContextBasis)
	require.Len(t, m.Pricing.Intervals, 2)
	require.Equal(t, "≤200K", m.Pricing.Intervals[0].TierLabel)
	require.Equal(t, ">200K", m.Pricing.Intervals[1].TierLabel)
	require.InDelta(t, 2.5e-6, *m.Pricing.Intervals[1].InputPrice, 1e-15)
	require.InDelta(t, 15e-6, *m.Pricing.Intervals[1].OutputPrice, 1e-15)
}

func TestListGroups_GroupTokenCardOverridesChannelPricing(t *testing.T) {
	channels := []Channel{plazaPricedChannel(1, "ch", []int64{10}, PlatformAnthropic, "claude-sonnet-4")}
	groups := []Group{{
		ID: 10, Name: "g", Platform: PlatformAnthropic, RateMultiplier: 1, LongContextPricingEnabled: true,
		ModelPricing: []ChannelModelPricing{{Models: []string{"claude-sonnet-*"}, BillingMode: BillingModeToken, InputPrice: testPtrFloat64(1e-6)}},
	}}
	svc := newPlazaServiceWithBilling(channels, groups, map[int64]string{10: PlatformAnthropic}, nil)
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	m := out[0].Models[0]
	require.InDelta(t, 1e-6, *m.Pricing.InputPrice, 1e-15, "分组价卡优先于渠道平价")
	require.InDelta(t, 15e-6, *m.Pricing.OutputPrice, 1e-15, "卡未配置的项回落目录价")
	require.Empty(t, m.Pricing.Intervals)
}

func TestListGroups_ImageModelKeepsTierSynthesisWithBilling(t *testing.T) {
	channels := []Channel{{
		ID: 1, Name: "ch", Status: StatusActive, GroupIDs: []int64{10},
		ModelPricing: []ChannelModelPricing{{
			Platform: PlatformOpenAI, Models: []string{"gpt-image-2"}, BillingMode: BillingModeImage,
			PerRequestPrice: testPtrFloat64(0.04),
		}},
	}}
	groups := []Group{{
		ID: 10, Name: "g", Platform: PlatformOpenAI, RateMultiplier: 1, LongContextPricingEnabled: true,
		ImagePrice1K: testPtrFloat64(0.02),
	}}
	svc := newPlazaServiceWithBilling(channels, groups, map[int64]string{10: PlatformOpenAI}, nil)
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	m := out[0].Models[0]
	require.Equal(t, BillingModeImage, m.Pricing.BillingMode)
	require.Empty(t, m.LongContextBasis)
	require.Len(t, m.Pricing.Intervals, 3)
	require.InDelta(t, 0.02, *m.Pricing.Intervals[0].PerRequestPrice, 1e-12)
	require.InDelta(t, 0.04, *m.Pricing.Intervals[1].PerRequestPrice, 1e-12)
}

func TestListGroups_CatalogMissingStillShowsChannelFlatPricing(t *testing.T) {
	// 目录查不到的模型仍展示渠道平价的基础单价。
	channels := []Channel{plazaPricedChannel(1, "ch", []int64{10}, PlatformAnthropic, "unknown-model-xyz")}
	groups := []Group{{ID: 10, Name: "g", Platform: PlatformAnthropic, RateMultiplier: 1, LongContextPricingEnabled: true}}
	svc := newPlazaServiceWithBilling(channels, groups, map[int64]string{10: PlatformAnthropic}, nil)
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	m := out[0].Models[0]
	require.NotNil(t, m.Pricing)
	require.InDelta(t, 3e-6, *m.Pricing.InputPrice, 1e-15)
	require.Empty(t, m.Pricing.Intervals)
	require.Nil(t, m.Pricing.CacheWritePrice, "目录无价且渠道未配置 → 无价")
}

func TestListGroups_TimePricingPassthrough(t *testing.T) {
	channels := []Channel{{
		ID: 1, Name: "ch", Status: StatusActive, GroupIDs: []int64{10},
		ModelPricing: []ChannelModelPricing{{
			Platform: PlatformDeepseek, Models: []string{"deepseek-chat"}, BillingMode: BillingModeToken,
			InputPrice: testPtrFloat64(0.28e-6), OutputPrice: testPtrFloat64(0.42e-6),
			TimePricing: &ChannelTimePricing{Timezone: "Asia/Shanghai", Periods: []ChannelTimePricingPeriod{
				{StartTime: "00:30", EndTime: "08:30", Multiplier: 0.5},
			}},
		}},
	}}
	groups := []Group{{ID: 10, Name: "cn", Platform: PlatformDeepseek, RateMultiplier: 1, LongContextPricingEnabled: true}}
	svc := newPlazaServiceWithBilling(channels, groups, map[int64]string{10: PlatformDeepseek}, nil)
	out, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	m := out[0].Models[0]
	require.NotNil(t, m.TimePricing)
	require.Equal(t, "Asia/Shanghai", m.TimePricing.Timezone)
	require.Len(t, m.TimePricing.Periods, 1)
	require.InDelta(t, 0.5, m.TimePricing.Periods[0].Multiplier, 1e-12)
	// 展示单价为标准时段价
	require.InDelta(t, 0.28e-6, *m.Pricing.InputPrice, 1e-15)
}

func TestListPlazaGroups_ServiceTierMultipliersFollowPromaxBilling(t *testing.T) {
	for _, tc := range []struct {
		name  string
		group Group
		want  bool
	}{
		{name: "promax", group: Group{ID: 70, Name: "promax", Platform: PlatformOpenAI}, want: true},
		{name: "normalized name", group: Group{ID: 70, Name: " ProMax ", Platform: PlatformOpenAI}, want: true},
		{name: "different id", group: Group{ID: 71, Name: "promax", Platform: PlatformOpenAI}},
		{name: "different name", group: Group{ID: 70, Name: "other", Platform: PlatformOpenAI}},
		{name: "different platform", group: Group{ID: 70, Name: "promax", Platform: PlatformAnthropic}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := newPlazaService([]Channel{plazaPricedChannel(1, "priced", []int64{tc.group.ID}, tc.group.Platform, "example-model")}, []Group{tc.group}, nil)
			groups, err := svc.ListGroups(context.Background())
			require.NoError(t, err)
			require.Len(t, groups, 1)
			if !tc.want {
				require.Nil(t, groups[0].ServiceTierMultipliers)
				return
			}
			require.Equal(t, map[string]float64{OpenAIFastTierUltrafast: 8}, groups[0].ServiceTierMultipliers)
			require.Nil(t, groups[0].Models[0].Pricing.ReasoningEffortMultipliers, "service tier is independent of reasoning effort")
		})
	}
}

func TestListPlazaGroups_FollowsEditedChannelModelMappingPrice(t *testing.T) {
	const alias = "gpt-5.4"
	const target = "private-token-price"
	group := Group{ID: 10, Platform: PlatformOpenAI, RateMultiplier: 1, LongContextPricingEnabled: true}
	channels := []Channel{{
		ID: 12, Name: "mapped", Status: StatusActive, GroupIDs: []int64{group.ID},
		BillingModelSource: BillingModelSourceChannelMapped,
		ModelMapping:       map[string]map[string]string{PlatformOpenAI: {alias: target}},
		ModelPricing: []ChannelModelPricing{
			{Platform: PlatformOpenAI, Models: []string{target}, BillingMode: BillingModeToken,
				InputPrice: testPtrFloat64(9e-6), OutputPrice: testPtrFloat64(6e-6),
				ImageInputPrice: testPtrFloat64(8e-6), CacheReadPrice: testPtrFloat64(0)},
			{Platform: PlatformOpenAI, Models: []string{alias}, BillingMode: BillingModeToken,
				InputPrice: testPtrFloat64(4e-6), ImageInputPrice: testPtrFloat64(3e-6)},
		},
	}}
	svc := newPlazaServiceWithBilling(channels, []Group{group}, map[int64]string{group.ID: PlatformOpenAI}, nil)
	getPrice := func(wantModel string, wantInput, wantImageInput float64) *ChannelModelPricing {
		t.Helper()
		groups, err := svc.ListGroups(context.Background())
		require.NoError(t, err)
		require.Len(t, groups, 1)
		model := plazaModelsByName(groups[0].Models)[alias]
		require.Equal(t, wantModel, model.billingModel)
		require.NotNil(t, model.Pricing)
		require.InDelta(t, wantInput, *model.Pricing.InputPrice, 1e-15)
		require.InDelta(t, wantImageInput, *model.Pricing.ImageInputPrice, 1e-15)
		return model.Pricing
	}
	price := getPrice(target, 9e-6, 8e-6)
	require.NotNil(t, price.CacheReadPrice)
	require.Zero(t, *price.CacheReadPrice, "explicit zero is a configured price")

	channels[0].ModelPricing[0].InputPrice = testPtrFloat64(17e-6)
	svc.resolver.channelService.InvalidateCache()
	getPrice(target, 17e-6, 8e-6)

	channels[0].BillingModelSource = BillingModelSourceRequested
	svc.resolver.channelService.InvalidateCache()
	getPrice(alias, 4e-6, 3e-6)
}

func TestListPlazaGroups_FollowsMappedWildcardRequestCard(t *testing.T) {
	const alias = "unit-price-alias"
	group := Group{ID: 10, Platform: PlatformOpenAI, RateMultiplier: 1}
	channels := []Channel{{
		ID: 12, Name: "mapped", Status: StatusActive, GroupIDs: []int64{group.ID},
		ModelMapping: map[string]map[string]string{PlatformOpenAI: {alias: "channel-unit-priced"}},
		ModelPricing: []ChannelModelPricing{{Platform: PlatformOpenAI, Models: []string{"channel-unit-*"},
			BillingMode: BillingModePerRequest, PerRequestPrice: testPtrFloat64(0.03),
			Intervals: []PricingInterval{
				{TierLabel: "custom", PerRequestPrice: testPtrFloat64(0.04)},
				{TierLabel: "unused"},
			},
		}},
	}}
	svc := newPlazaServiceWithBilling(channels, []Group{group}, map[int64]string{group.ID: PlatformOpenAI}, nil)
	groups, err := svc.ListGroups(context.Background())
	require.NoError(t, err)
	require.Len(t, groups, 1)
	model := plazaModelsByName(groups[0].Models)[alias]
	require.Equal(t, "request", model.PricingUnit)
	require.NotNil(t, model.Pricing)
	require.Equal(t, BillingModePerRequest, model.Pricing.BillingMode)
	require.InDelta(t, 0.03, *model.Pricing.PerRequestPrice, 1e-15)
	require.Len(t, model.Pricing.Intervals, 1)
	require.Equal(t, "custom", model.Pricing.Intervals[0].TierLabel)
	require.InDelta(t, 0.04, *model.Pricing.Intervals[0].PerRequestPrice, 1e-15)
}

func TestPlazaChannelBillingSourceFollowsAccountMapping(t *testing.T) {
	const alias = "gpt-5.4"
	const mapped = "private-channel-price"
	const upstream = "private-account-price"
	group := Group{ID: 10, Platform: PlatformOpenAI, RateMultiplier: 1}
	channels := []Channel{{
		ID: 12, Name: "mapped", Status: StatusActive, GroupIDs: []int64{group.ID},
		ModelMapping: map[string]map[string]string{PlatformOpenAI: {alias: mapped}},
		ModelPricing: []ChannelModelPricing{
			{Platform: PlatformOpenAI, Models: []string{mapped}, BillingMode: BillingModeToken, InputPrice: testPtrFloat64(9e-6)},
			{Platform: PlatformOpenAI, Models: []string{upstream}, BillingMode: BillingModeToken, InputPrice: testPtrFloat64(11e-6)},
		},
	}}
	svc := newPlazaServiceWithBilling(channels, []Group{group}, map[int64]string{group.ID: PlatformOpenAI}, nil)
	accounts := []Account{{Platform: PlatformOpenAI, Credentials: map[string]any{"model_mapping": map[string]any{mapped: upstream}}}}
	for _, tc := range []struct{ source, want string }{
		{BillingModelSourceRequested, alias},
		{BillingModelSourceChannelMapped, mapped},
		{BillingModelSourceUpstream, upstream},
		{BillingModelSourceResponse, upstream},
	} {
		t.Run(tc.source, func(t *testing.T) {
			channels[0].BillingModelSource = tc.source
			svc.resolver.channelService.InvalidateCache()
			ctx := context.Background()
			model := PlazaModel{Name: alias, Platform: PlatformOpenAI, billingModels: svc.accountBillingModels(ctx, &group, accounts, PlatformOpenAI, alias)}
			svc.fillDisplayPricing(ctx, &model, &group)
			require.Equal(t, tc.want, model.billingModel)
		})
	}
}
