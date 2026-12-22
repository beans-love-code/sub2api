package service

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/domain"
)

// PlazaModel 模型广场中的模型条目及应用倍率前的计费单价。
type PlazaModel struct {
	Name     string
	Platform string
	Pricing  *ChannelModelPricing
	// PricingUnit identifies the quantity charged by media tier prices.
	PricingUnit string
	// LongContextBasis 多档时的计价基准（整单 / 仅超出部分），单档为空。
	LongContextBasis ContextPricingBasis
	// TimePricing 计费会生效的分时倍率时段；无分时为 nil。
	TimePricing *TimePricingSchedule
	// Pricing provenance is internal: public names never expose upstream aliases.
	billingModels []string
	billingModel  string
	exactRoute    bool
}

// PlazaGroup 模型广场中以分组为顶层的条目。
//
// 与 AvailableGroupRef 相比多了 Description 与 Models；Models 来自该分组关联渠道的
// 支持模型以及账号目录；固定 OpenAI 目录与网关使用相同的发现结果。
type PlazaGroup struct {
	ID                 int64
	Name               string
	Description        string
	I18n               GroupI18n
	Platform           string
	SubscriptionType   string
	RateMultiplier     float64
	PeakRateEnabled    bool
	PeakStart          string
	PeakEnd            string
	PeakRateMultiplier float64
	IsExclusive        bool
	// ServiceTierMultipliers are token-only multipliers relative to the standard
	// tier prices shown below; group/user and peak multipliers still apply.
	ServiceTierMultipliers map[string]float64
	// 图片按次实付倍率：ImageRateIndependent 为 true 时，图片计费模型的实付
	// = 档位价 × ImageRateMultiplier，不乘分组/用户专属倍率（与计费口径一致）。
	ImageRateIndependent bool
	ImageRateMultiplier  float64
	// 视频独立倍率与图片独立倍率分别配置，开启时覆盖分组/用户专属倍率。
	VideoRateIndependent bool
	VideoRateMultiplier  float64
	// LongContextPricingEnabled 分组是否按上下文长度应用阶梯价；关闭时模型展示的是最低档。
	LongContextPricingEnabled bool
	Models                    []PlazaModel
}

// ModelPlazaService 聚合模型广场数据。
//
// 模型枚举来自渠道配置和网关账号目录；token 模型的展示单价与阶梯由 BillingService 的阶梯表
// 查询给出（与扣费走同一条解析链与计费函数），图片/按次模型沿用渠道/分组档位价。
type ModelPlazaService struct {
	channelRepo    ChannelRepository
	groupRepo      GroupRepository
	pricingService *PricingService
	billingService *BillingService
	resolver       *ModelPricingResolver
	gatewayService *GatewayService
	pinnedCatalog  plazaPinnedCatalog
}

type plazaPinnedCatalog interface {
	FetchPinnedOpenAIModelsList(context.Context, *Group, int, string) (*OpenAIModelsResponse, *Account, error)
}

// NewModelPlazaService 创建模型广场服务。
func NewModelPlazaService(
	channelRepo ChannelRepository,
	groupRepo GroupRepository,
	pricingService *PricingService,
	billingService *BillingService,
	resolver *ModelPricingResolver,
	gatewayService *GatewayService,
	openAIGatewayService *OpenAIGatewayService,
) *ModelPlazaService {
	var pinnedCatalog plazaPinnedCatalog
	if openAIGatewayService != nil {
		pinnedCatalog = openAIGatewayService
	}
	return &ModelPlazaService{
		channelRepo:    channelRepo,
		groupRepo:      groupRepo,
		pricingService: pricingService,
		billingService: billingService,
		resolver:       resolver,
		gatewayService: gatewayService,
		pinnedCatalog:  pinnedCatalog,
	}
}

// ListGroups 返回模型广场数据：每个活跃分组附带其可用模型与定价。
//
// 模型枚举口径与 ListAvailable 一致（Active 渠道、SupportedModels ∪ 全局定价回落、
// 平台隔离），仅把顶层从渠道换成分组：
//   - 渠道按 lower(name) 排序后遍历，保证同名模型去重结果确定；
//   - 同分组同名模型「先见者胜」，仅当已存条目无定价而新条目有定价时升级替换；
//   - token 模型的单价与阶梯按实收口径合成（见 ResolveContextPricingSchedule），
//     图片计费模型的档位价按实收口径合成（见 plazaImageDisplayPricing）；
//   - 只返回 Models 非空的分组；分组按 RateMultiplier 升序（同倍率按名称），
//     组内模型按名称排序。
//
// 可见性过滤（专属分组）不在此层做，由 handler 按登录态裁剪。
func (s *ModelPlazaService) ListGroups(ctx context.Context) ([]PlazaGroup, error) {
	channels, err := s.channelRepo.ListAll(ctx)
	if err != nil {
		return nil, fmt.Errorf("list channels: %w", err)
	}
	groups, err := s.groupRepo.ListActive(ctx)
	if err != nil {
		return nil, fmt.Errorf("list active groups: %w", err)
	}

	sort.SliceStable(channels, func(i, j int) bool {
		return strings.ToLower(channels[i].Name) < strings.ToLower(channels[j].Name)
	})

	byGroup := make(map[int64]*PlazaGroup, len(groups))
	groupEnt := make(map[int64]*Group, len(groups))
	order := make([]int64, 0, len(groups))
	for i := range groups {
		g := &groups[i]
		byGroup[g.ID] = &PlazaGroup{
			ID:                        g.ID,
			Name:                      g.Name,
			Description:               g.Description,
			I18n:                      g.I18n,
			Platform:                  g.Platform,
			SubscriptionType:          g.SubscriptionType,
			RateMultiplier:            g.RateMultiplier,
			PeakRateEnabled:           g.PeakRateEnabled,
			PeakStart:                 g.PeakStart,
			PeakEnd:                   g.PeakEnd,
			PeakRateMultiplier:        g.PeakRateMultiplier,
			IsExclusive:               g.IsExclusive,
			ImageRateIndependent:      g.ImageRateIndependent,
			ImageRateMultiplier:       g.ImageRateMultiplier,
			VideoRateIndependent:      g.VideoRateIndependent,
			VideoRateMultiplier:       g.VideoRateMultiplier,
			LongContextPricingEnabled: g.LongContextPricingEnabled,
		}
		if isPromaxUltrafastBilling(g, OpenAIFastTierUltrafast) {
			pricing := pricingForPromaxUltrafast(&ModelPricing{}, g, OpenAIFastTierUltrafast)
			byGroup[g.ID].ServiceTierMultipliers = map[string]float64{
				OpenAIFastTierUltrafast: pricing.UltrafastMultiplier,
			}
		}
		groupEnt[g.ID] = g
		order = append(order, g.ID)
	}

	type modelKey struct {
		platform string
		name     string
	}
	// modelIdx[groupID][platform+modelName] = index into byGroup[groupID].Models
	modelIdx := make(map[int64]map[modelKey]int, len(groups))
	for i := range channels {
		ch := &channels[i]
		if ch.Status != StatusActive {
			continue
		}
		ch.normalizeBillingModelSource()
		supported := ch.SupportedModels()
		fillGlobalPricingFallback(s.pricingService, supported)

		for _, gid := range ch.GroupIDs {
			pg, ok := byGroup[gid]
			if !ok {
				continue
			}
			idx := modelIdx[gid]
			if idx == nil {
				idx = make(map[modelKey]int, len(supported))
				modelIdx[gid] = idx
			}
			for j := range supported {
				m := supported[j]
				if pg.Platform == PlatformComposite {
					if !isConcreteRequestPlatform(m.Platform) {
						continue
					}
				} else if m.Platform != pg.Platform {
					continue
				}
				key := modelKey{platform: m.Platform, name: m.Name}
				if at, seen := idx[key]; seen {
					// 先见者胜；仅当已存条目无定价而新条目有定价时升级。
					if pg.Models[at].Pricing == nil && m.Pricing != nil {
						pg.Models[at].Pricing = m.Pricing
					}
					continue
				}
				idx[key] = len(pg.Models)
				pg.Models = append(pg.Models, PlazaModel{
					Name:     m.Name,
					Platform: m.Platform,
					Pricing:  m.Pricing,
				})
			}
		}
	}

	// A channel is optional for serving traffic. Reuse the gateway's account
	// catalog so directly bound account groups are visible and account aliases,
	// mixed Gemini scheduling and OpenAI retirement rules match /v1/models.
	if s.gatewayService != nil {
		for _, gid := range order {
			pg := byGroup[gid]
			if groupEnt[gid].Platform == PlatformOpenAI && groupEnt[gid].CodexModelsManifestConfig.Enabled {
				// The pinned catalogue is authoritative, including an empty result.
				pg.Models = nil
				modelIdx[gid] = make(map[modelKey]int)
			}
			for _, model := range s.accountModels(ctx, groupEnt[gid]) {
				if model.exactRoute {
					// Exact routes replace name-based/default routing on every platform.
					filtered := pg.Models[:0]
					for _, old := range pg.Models {
						if !strings.EqualFold(old.Name, model.Name) {
							filtered = append(filtered, old)
						}
					}
					pg.Models = filtered
					modelIdx[gid] = make(map[modelKey]int, len(filtered))
					for i, old := range filtered {
						modelIdx[gid][modelKey{platform: old.Platform, name: old.Name}] = i
					}
				}
				key := modelKey{platform: model.Platform, name: model.Name}
				if modelIdx[gid] == nil {
					modelIdx[gid] = make(map[modelKey]int)
				}
				if at, exists := modelIdx[gid][key]; exists {
					pg.Models[at].billingModels = append(pg.Models[at].billingModels, model.billingModels...)
					continue
				}
				modelIdx[gid][key] = len(pg.Models)
				pg.Models = append(pg.Models, model)
			}
		}
	}

	out := make([]PlazaGroup, 0, len(order))
	for _, gid := range order {
		pg := byGroup[gid]
		g := groupEnt[gid]
		if g.ModelAllowlist.Enabled && len(pg.Models) > 0 {
			source := make([]string, 0, len(pg.Models))
			for i := range pg.Models {
				source = append(source, pg.Models[i].Name)
			}
			allowed := make(map[string]struct{})
			for _, model := range g.ModelAllowlist.FilterForListing(source) {
				allowed[strings.ToLower(model)] = struct{}{}
			}
			filtered := make([]PlazaModel, 0, len(allowed))
			for _, model := range pg.Models {
				if _, ok := allowed[strings.ToLower(model.Name)]; ok {
					filtered = append(filtered, model)
				}
			}
			pg.Models = filtered
		}
		if len(pg.Models) == 0 {
			continue
		}
		sort.SliceStable(pg.Models, func(i, j int) bool {
			if pg.Models[i].Name != pg.Models[j].Name {
				return pg.Models[i].Name < pg.Models[j].Name
			}
			return pg.Models[i].Platform < pg.Models[j].Platform
		})
		for j := range pg.Models {
			s.fillDisplayPricing(ctx, &pg.Models[j], g)
		}
		out = append(out, *pg)
	}

	sort.SliceStable(out, func(i, j int) bool {
		if out[i].RateMultiplier != out[j].RateMultiplier {
			return out[i].RateMultiplier < out[j].RateMultiplier
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

func (s *ModelPlazaService) accountModels(ctx context.Context, group *Group) []PlazaModel {
	if group.Platform == PlatformOpenAI && group.CodexModelsManifestConfig.Enabled {
		return s.pinnedAccountModels(ctx, group)
	}
	accounts, err := s.gatewayService.accountRepo.ListSchedulableByGroupID(ctx, group.ID)
	if err != nil {
		return nil
	}
	platforms := s.gatewayService.GetSchedulablePlatforms(ctx, &group.ID)
	listingPlatforms := []string{group.Platform}
	if group.Platform == PlatformComposite {
		listingPlatforms = domain.CompositePrecedencePlatformIDs()
	}
	models := make([]PlazaModel, 0)
	for _, platform := range listingPlatforms {
		_, hasAccounts := platforms[platform]
		// Mixed scheduling allows Antigravity accounts to serve Gemini groups.
		if !hasAccounts && !(platform == PlatformGemini && group.Platform == PlatformGemini) {
			continue
		}
		available := s.gatewayService.GetAvailableModels(ctx, &group.ID, platform)
		if len(available) == 0 && (platform != PlatformOpenAI || available == nil) {
			if !hasAccounts {
				continue
			}
			// CN composite targets have no static catalog; an unmapped account
			// must not accidentally advertise the Claude fallback list.
			if group.Platform == PlatformComposite && IsMultiProtocolAPIKeyProvider(platform) {
				continue
			}
			available = defaultModelsListCandidateIDs(platform)
		} else if platform == PlatformAnthropic && group.ModelAllowlist.Enabled {
			// /models expands an Anthropic allowlist against both mapped IDs
			// and Claude defaults, because OAuth accounts accept those defaults.
			available = append(available, defaultModelsListCandidateIDs(platform)...)
		}
		for _, name := range available {
			name = strings.TrimSpace(name)
			if name == "" || strings.ContainsAny(name, "*?") {
				continue
			}
			models = append(models, PlazaModel{
				Name: name, Platform: platform,
				billingModels: s.accountBillingModels(ctx, group, accounts, platform, name),
			})
		}
	}
	// Exact composite routes may expose aliases absent from account mappings.
	// Retain each configured concrete target so pricing uses its real platform.
	if group.Platform == PlatformComposite && s.gatewayService.compositeResolver != nil && s.gatewayService.compositeResolver.repo != nil {
		if routes, err := s.gatewayService.compositeResolver.repo.ListByGroup(ctx, group.ID, false); err == nil {
			for _, route := range routes {
				name := strings.TrimSpace(route.PublicModel)
				if route.Enabled && route.MatchType == CompositeRouteMatchExact && name != "" && isConcreteRequestPlatform(route.TargetPlatform) {
					upstream := strings.TrimSpace(route.UpstreamModel)
					if upstream == "" {
						upstream = name
					}
					models = append(models, PlazaModel{Name: name, Platform: route.TargetPlatform, billingModels: []string{upstream}, exactRoute: true})
				}
			}
		}
	}
	return models
}

func (s *ModelPlazaService) accountBillingModels(ctx context.Context, group *Group, accounts []Account, platform, publicModel string) []string {
	// Account mappings receive the model sent after the channel mapping.
	channelModel := publicModel
	if s.resolver != nil && s.resolver.channelService != nil {
		mapping := s.resolver.channelService.ResolveChannelMapping(WithResolvedTargetPlatform(ctx, platform), group.ID, publicModel)
		if mapping.Mapped {
			channelModel = mapping.MappedModel
		}
	}
	return plazaAccountBillingModels(accounts, platform, channelModel)
}

func plazaAccountBillingModels(accounts []Account, platform, channelModel string) []string {
	models := make([]string, 0)
	seen := make(map[string]bool)
	for i := range accounts {
		account := &accounts[i]
		if account.Platform != platform && !mixedListingAccountAllowed(platform, account) {
			continue
		}
		upstream, matched := account.ResolveMappedModel(channelModel)
		if platform == PlatformOpenAI {
			upstream, _ = resolveOpenAIForwardMappedModels(account, channelModel, false)
			matched = true
		}
		upstream = strings.TrimSpace(upstream)
		if matched && upstream != "" && !strings.ContainsAny(upstream, "*?") && !seen[upstream] {
			seen[upstream] = true
			models = append(models, upstream)
		}
	}
	return models
}

func (s *ModelPlazaService) pinnedAccountModels(ctx context.Context, group *Group) []PlazaModel {
	if s.pinnedCatalog == nil {
		return nil
	}
	maxSwitches := 10
	if gateway, ok := s.pinnedCatalog.(*OpenAIGatewayService); ok && gateway != nil && gateway.cfg != nil && gateway.cfg.Gateway.MaxAccountSwitches > 0 {
		maxSwitches = gateway.cfg.Gateway.MaxAccountSwitches
	}
	response, firstAccount, err := s.pinnedCatalog.FetchPinnedOpenAIModelsList(ctx, group, maxSwitches, "")
	if err != nil || response == nil {
		return nil
	}
	_, entries, err := modelCatalogEntries(response.Body, "data")
	if err != nil {
		return nil
	}
	accounts := make([]Account, 0)
	if members, err := s.gatewayService.accountRepo.ListByGroup(ctx, group.ID); err == nil {
		pinned := make(map[int64]bool, len(group.CodexModelsManifestConfig.AccountIDs))
		for _, id := range group.CodexModelsManifestConfig.AccountIDs {
			pinned[id] = true
		}
		for _, member := range members {
			if pinned[member.ID] && member.Platform == PlatformOpenAI && isPinnedCodexModelsAccountUsable(&member) {
				accounts = append(accounts, member)
			}
		}
	}
	if len(accounts) == 0 && firstAccount != nil {
		accounts = append(accounts, *firstAccount)
	}
	models := make([]PlazaModel, 0, len(entries))
	for _, raw := range entries {
		var entry struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(raw, &entry) != nil || strings.TrimSpace(entry.ID) == "" {
			continue
		}
		name := strings.TrimSpace(entry.ID)
		models = append(models, PlazaModel{Name: name, Platform: PlatformOpenAI, billingModels: s.accountBillingModels(ctx, group, accounts, PlatformOpenAI, name)})
	}
	return models
}

func (s *ModelPlazaService) displayBillingModel(ctx context.Context, model *PlazaModel, group *Group) string {
	if group == nil {
		return model.Name
	}
	billingGateway := &GatewayService{billingService: s.billingService, resolver: s.resolver}
	apiKey := &APIKey{Group: group, GroupID: &group.ID}
	routeModel := model.Name
	if model.exactRoute && len(model.billingModels) > 0 {
		routeModel = model.billingModels[0]
	}
	mapping := ChannelMappingResult{MappedModel: routeModel}
	if channelService := s.resolver.channelService; channelService != nil {
		mapping = channelService.ResolveChannelMapping(ctx, group.ID, routeModel)
	}
	mapped := mapping.MappedModel
	selected := mapped
	switch mapping.BillingModelSource {
	case BillingModelSourceRequested:
		selected = model.Name
	case BillingModelSourceUpstream, BillingModelSourceResponse:
		// A uniform account mapping gives the gateway a concrete baseline
		// billing model. A response declaration is known only after forwarding.
		if !model.exactRoute && len(model.billingModels) == 1 && model.Platform == PlatformOpenAI {
			selected = model.billingModels[0]
		}
	}
	if group.Platform == PlatformComposite && len(model.billingModels) > 0 {
		concrete := model.billingModels[0]
		if mapping.Mapped {
			concrete = mapped
		}
		selected = billingGateway.compositeBillableModel(ctx, apiKey, selected, concrete)
	}
	fallbacks := model.billingModels
	if model.Platform == PlatformOpenAI && selected != model.Name {
		// OpenAI billing also tries the original model after the mapped candidates.
		fallbacks = append(append([]string(nil), fallbacks...), model.Name)
	}
	return billingGateway.billableModelWithFallback(ctx, apiKey, selected, append([]string{mapped}, fallbacks...)...)
}

// fillDisplayPricing uses the same resolved model and price card as billing.
// Token tiers are quoted with a neutral group multiplier. Model-level fixed
// prices and group media tiers keep their existing billing precedence.
func (s *ModelPlazaService) fillDisplayPricing(ctx context.Context, m *PlazaModel, g *Group) {
	if s.billingService == nil || s.resolver == nil {
		if groupPricing := matchGroupModelPricing(g, m.Name); groupPricing != nil {
			m.Pricing = groupPricing
			if groupPricing.BillingMode == BillingModeImage || groupPricing.BillingMode == BillingModePerRequest {
				m.PricingUnit = plazaPricingUnit(groupPricing.BillingMode)
				return
			}
		}
		if m.Pricing != nil && m.Pricing.BillingMode == BillingModeVideo {
			m.PricingUnit = "second"
		}
		m.Pricing = plazaImageDisplayPricing(m.Pricing, g)
		return
	}
	ctx = WithResolvedTargetPlatform(ctx, m.Platform)
	m.billingModel = s.displayBillingModel(ctx, m, g)
	input := PricingInput{Model: m.billingModel, Group: g}
	if g != nil {
		input.GroupID = &g.ID
	}
	resolved := s.resolver.Resolve(ctx, input)
	// Dedicated Grok media paths combine channel prices with any group tiers.
	// Model-level group cards already carry their complete fixed price table.
	m.Pricing = nil
	if resolved.Source != PricingSourceGroup && s.fillGrokMediaDisplayPricing(ctx, m, g) {
		return
	}
	// Use the selected card, even when enumeration attached a different one.
	m.Pricing = resolved.channelPricing
	if resolved.Mode != BillingModeToken && m.Pricing != nil {
		price := m.Pricing.Clone()
		price.BillingMode = resolved.Mode
		price.Intervals = resolved.RequestTiers
		m.Pricing = &price
		m.PricingUnit = plazaPricingUnit(resolved.Mode)
		if resolved.Source != PricingSourceGroup {
			m.Pricing = plazaImageDisplayPricing(m.Pricing, g)
		}
		return
	}
	sched, err := s.billingService.ResolveContextPricingSchedule(ctx, s.resolver, ContextPricingScheduleInput{
		Model:    m.billingModel,
		Group:    g,
		Platform: m.Platform,
	})
	if err == nil && sched != nil && len(sched.Tiers) > 0 {
		m.Pricing = plazaPricingFromSchedule(m.Pricing, sched)
		if len(sched.Tiers) > 1 {
			m.LongContextBasis = sched.Basis
		}
		m.TimePricing = sched.TimePricing
		return
	}
	// Some catalogue-only models have per-image prices but no token quote.
	if m.Pricing == nil && s.pricingService != nil {
		m.Pricing = synthesizePricingFromLiteLLM(s.pricingService.GetModelPricing(m.billingModel), nil)
		m.Pricing = plazaImageDisplayPricing(m.Pricing, g)
	}
}

func plazaPricingUnit(mode BillingMode) string {
	switch mode {
	case BillingModeImage:
		return "image"
	case BillingModeVideo:
		return "second"
	case BillingModePerRequest:
		return "request"
	default:
		return ""
	}
}

// Account catalogues carry model names without a channel price card. Dedicated
// Grok media models still have real group/default media prices, so quote their
// normal billing helpers at one image/second instead of treating them as tokens.
func (s *ModelPlazaService) fillGrokMediaDisplayPricing(ctx context.Context, m *PlazaModel, g *Group) bool {
	if s.billingService == nil || g == nil || m.Pricing != nil {
		return false
	}
	billingModel := m.billingModel
	if billingModel == "" {
		billingModel = m.Name
	}
	isImage := isGrokImageGenerationModel(billingModel)
	isVideo := isGrokVideoBillingModel(billingModel)
	if !isImage && !isVideo {
		return false
	}
	ctx = WithResolvedTargetPlatform(ctx, m.Platform)
	key := &APIKey{Group: g, GroupID: &g.ID}
	billingGateway := &OpenAIGatewayService{billingService: s.billingService, resolver: s.resolver}
	resolved := billingGateway.resolveOpenAIChannelPricing(ctx, billingModel, key)
	// Explicit token cards retain the token path, as in usage billing. The
	// image-count switch applies only to these dedicated image endpoints.
	if resolved != nil && resolved.Mode == BillingModeToken && !(isImage && g.ImageCountBilling) {
		return false
	}
	mode, unit := BillingModeImage, "image"
	tiers := []string{ImageBillingSize1K, ImageBillingSize2K, ImageBillingSize4K}
	if isVideo {
		mode, unit = BillingModeVideo, "second"
		tiers = []string{VideoBillingResolution480P, VideoBillingResolution720P, VideoBillingResolution1080P}
		if resolved != nil && resolved.Source == PricingSourceChannel &&
			(resolved.Mode == BillingModePerRequest || resolved.Mode == BillingModeImage) {
			configured := 0
			for _, tier := range tiers {
				if g.GetVideoPriceForModel(billingModel, tier) != nil {
					configured++
				}
			}
			// Channel image/request cards charge per completed video. Partial
			// group overrides would mix seconds and requests within one table;
			// a model-wide unit cannot represent that configuration truthfully.
			if configured > 0 && configured < len(tiers) {
				return false
			}
			if configured == 0 {
				unit = "request"
			}
		}
	}
	pricing := &ChannelModelPricing{BillingMode: mode}
	for i, tier := range tiers {
		var cost *CostBreakdown
		if isVideo {
			cost = billingGateway.calculateOpenAIVideoCost(ctx, billingModel, key, &OpenAIForwardResult{
				VideoCount: 1, VideoResolution: tier, VideoDurationSeconds: 1,
			}, 1)
		} else {
			cost = billingGateway.calculateOpenAIImageCost(ctx, billingModel, key, &OpenAIForwardResult{
				ImageCount: 1, ImageSize: tier, ImageEndpoint: true,
			}, 1)
		}
		if cost == nil {
			return false
		}
		price := cost.TotalCost
		pricing.Intervals = append(pricing.Intervals, PricingInterval{TierLabel: tier, PerRequestPrice: &price, SortOrder: i})
	}
	m.Pricing, m.PricingUnit = pricing, unit
	return true
}

// plazaPricingFromSchedule 把阶梯表压成展示用的 ChannelModelPricing：
// 平价取首档单价，多档时 Intervals 逐档给出绝对单价；图片/按次字段沿用原始定价。
func plazaPricingFromSchedule(raw *ChannelModelPricing, sched *ContextPricingSchedule) *ChannelModelPricing {
	out := &ChannelModelPricing{BillingMode: BillingModeToken}
	if raw != nil {
		out.ImageInputPrice = raw.ImageInputPrice
		out.ImageOutputPrice = raw.ImageOutputPrice
		out.PerRequestPrice = raw.PerRequestPrice
		out.ReasoningEffortMultipliers = reasoningEffortMultipliersFromPricing(raw)
		out.FastMultiplier = raw.FastMultiplier
		out.FlexMultiplier = raw.FlexMultiplier
		out.UltrafastMultiplier = raw.UltrafastMultiplier
	}
	first := sched.Tiers[0]
	out.InputPrice = first.Input
	out.OutputPrice = first.Output
	out.CacheWritePrice = first.CacheWrite
	out.CacheWrite1hPrice = first.CacheWrite1h
	out.CacheWrite12hPrice = first.CacheWrite12h
	out.CacheReadPrice = first.CacheRead
	if len(sched.Tiers) > 1 {
		out.Intervals = plazaIntervalsFromTiers(sched.Tiers)
	}
	return out
}

func plazaIntervalsFromTiers(tiers []ContextPricingTier) []PricingInterval {
	intervals := make([]PricingInterval, 0, len(tiers))
	for i, t := range tiers {
		intervals = append(intervals, PricingInterval{
			MinTokens:          t.MinTokens,
			MaxTokens:          t.MaxTokens,
			TierLabel:          t.Label,
			InputPrice:         t.Input,
			OutputPrice:        t.Output,
			CacheWritePrice:    t.CacheWrite,
			CacheWrite1hPrice:  t.CacheWrite1h,
			CacheWrite12hPrice: t.CacheWrite12h,
			CacheReadPrice:     t.CacheRead,
			SortOrder:          i,
		})
	}
	return intervals
}

// plazaImageDisplayPricing 为图片计费模型合成展示定价，使档位价与实收口径一致：
//   - 1K/2K/4K 单价 = 分组图片价 > 渠道同档位价 > 渠道默认按次价；
//   - 8K 仅在分组图片价或渠道 8K 档位价显式配置时展示（不回落到渠道默认按次价）；
//   - 无价的档不展示；分组未配任何图片价或定价非图片模式时原样返回。
//
// 返回克隆，不修改入参（渠道定价指针指向缓存共享数据）。
func plazaImageDisplayPricing(p *ChannelModelPricing, g *Group) *ChannelModelPricing {
	if p == nil || g == nil || p.BillingMode != BillingModeImage {
		return p
	}
	if g.ImagePrice1K == nil && g.ImagePrice2K == nil && g.ImagePrice4K == nil && g.ImagePrice8K == nil {
		return p
	}
	channelExplicitTierPrice := func(label string) *float64 {
		for i := range p.Intervals {
			if p.Intervals[i].TierLabel == label && p.Intervals[i].PerRequestPrice != nil {
				return p.Intervals[i].PerRequestPrice
			}
		}
		return nil
	}
	channelTierPrice := func(label string) *float64 {
		if explicit := channelExplicitTierPrice(label); explicit != nil {
			return explicit
		}
		return p.PerRequestPrice
	}
	tiers := []struct {
		label            string
		groupPrice       *float64
		fallbackToPerReq bool
	}{
		{"1K", g.ImagePrice1K, true},
		{"2K", g.ImagePrice2K, true},
		{"4K", g.ImagePrice4K, true},
		{"8K", g.ImagePrice8K, false},
	}
	clone := *p
	clone.Intervals = make([]PricingInterval, 0, len(tiers))
	for i, t := range tiers {
		price := t.groupPrice
		if price == nil {
			if t.fallbackToPerReq {
				price = channelTierPrice(t.label)
			} else {
				price = channelExplicitTierPrice(t.label)
			}
		}
		if price == nil {
			continue
		}
		v := *price
		clone.Intervals = append(clone.Intervals, PricingInterval{
			TierLabel:       t.label,
			PerRequestPrice: &v,
			SortOrder:       i,
		})
	}
	return &clone
}
