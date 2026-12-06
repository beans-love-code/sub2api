package service

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
	"github.com/Wei-Shaw/sub2api/internal/pkg/geminicli"
	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
	"github.com/Wei-Shaw/sub2api/internal/pkg/xai"
	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
)

type RequestAuditModelOption struct {
	Label       string `json:"label"`
	Value       string `json:"value"`
	Description string `json:"description,omitempty"`
}

type RequestAuditModelGroup struct {
	Label  string                    `json:"label"`
	Value  string                    `json:"value"`
	Models []RequestAuditModelOption `json:"models"`
}

type requestAuditPricingCatalog interface {
	ListCatalogEntries() []PricingCatalogEntry
}

type requestAuditChannelCatalog interface {
	ListAll(context.Context) ([]Channel, error)
}

type requestAuditUploadGroupCatalog interface {
	List(context.Context) ([]BaiduNetdiskModelGroup, error)
}

type RequestAuditModelCatalogService struct {
	pricing  requestAuditPricingCatalog
	channels requestAuditChannelCatalog
	history  requestaudit.ModelCatalogRepository
	groups   requestAuditUploadGroupCatalog
}

func NewRequestAuditModelCatalogService(
	pricing requestAuditPricingCatalog,
	channels requestAuditChannelCatalog,
	history requestaudit.ModelCatalogRepository,
	groups requestAuditUploadGroupCatalog,
) *RequestAuditModelCatalogService {
	return &RequestAuditModelCatalogService{
		pricing:  pricing,
		channels: channels,
		history:  history,
		groups:   groups,
	}
}

type requestAuditCatalogCandidate struct {
	group            RequestAuditModelGroup
	model            RequestAuditModelOption
	identityPriority requestAuditCatalogIdentityPriority
}

type requestAuditCatalogIdentityPriority uint8

const (
	requestAuditCatalogIdentityOther requestAuditCatalogIdentityPriority = iota
	requestAuditCatalogIdentityInferred
	requestAuditCatalogIdentityBuiltIn
	requestAuditCatalogIdentityPricingProvider
	requestAuditCatalogIdentityChannelPlatform
)

type requestAuditBuiltInModel struct {
	name     string
	identity string
}

func (s *RequestAuditModelCatalogService) List(ctx context.Context, runtimeModels []string) ([]RequestAuditModelGroup, error) {
	if s == nil {
		return nil, fmt.Errorf("request audit model catalog is unavailable")
	}
	if s.channels == nil {
		return nil, fmt.Errorf("request audit model catalog channels are unavailable")
	}
	if s.history == nil {
		return nil, fmt.Errorf("request audit model catalog history is unavailable")
	}
	if s.groups == nil {
		return nil, fmt.Errorf("request audit model catalog baidu model groups are unavailable")
	}

	channels, err := s.channels.ListAll(ctx)
	if err != nil {
		return nil, fmt.Errorf("list request audit model catalog channels: %w", err)
	}
	history, err := s.history.ListDistinctRequestedModels(ctx)
	if err != nil {
		return nil, fmt.Errorf("list request audit model catalog history: %w", err)
	}
	baiduGroups, err := s.groups.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list request audit model catalog baidu model groups: %w", err)
	}

	sort.SliceStable(channels, func(i, j int) bool {
		if channels[i].ID != channels[j].ID {
			return channels[i].ID < channels[j].ID
		}
		return compareCatalogText(channels[i].Name, channels[j].Name) < 0
	})
	sort.SliceStable(baiduGroups, func(i, j int) bool {
		if baiduGroups[i].ID != baiduGroups[j].ID {
			return baiduGroups[i].ID < baiduGroups[j].ID
		}
		return compareCatalogText(baiduGroups[i].Name, baiduGroups[j].Name) < 0
	})

	candidates := make(map[string]requestAuditCatalogCandidate)
	add := func(name, identity, description string, identityPriority requestAuditCatalogIdentityPriority) {
		name = strings.TrimSpace(name)
		if name == "" {
			return
		}
		groupLabel, groupValue, resolvedPriority := requestAuditCatalogGroup(identity, name, identityPriority)
		key := strings.ToLower(name)
		if existing, ok := candidates[key]; ok {
			if resolvedPriority > existing.identityPriority {
				existing.group.Label = groupLabel
				existing.group.Value = groupValue
				existing.identityPriority = resolvedPriority
			}
			description = strings.TrimSpace(description)
			if existing.model.Description == "" && description != "" {
				existing.model.Description = description
			}
			candidates[key] = existing
			return
		}

		candidates[key] = requestAuditCatalogCandidate{
			group:            RequestAuditModelGroup{Label: groupLabel, Value: groupValue},
			identityPriority: resolvedPriority,
			model: RequestAuditModelOption{
				Label:       name,
				Value:       name,
				Description: strings.TrimSpace(description),
			},
		}
	}

	// Channel models are user-facing request names, so their explicit platform
	// takes precedence over pricing-provider inference for duplicate names.
	for i := range channels {
		for _, supported := range channels[i].SupportedModels() {
			add(supported.Name, supported.Platform, "", requestAuditCatalogIdentityChannelPlatform)
		}
	}
	if s.pricing != nil {
		for _, entry := range s.pricing.ListCatalogEntries() {
			add(entry.Name, entry.Provider, entry.Mode, requestAuditCatalogIdentityPricingProvider)
		}
	}
	for _, model := range requestAuditBuiltInModels() {
		add(model.name, model.identity, "", requestAuditCatalogIdentityBuiltIn)
	}
	for _, model := range history {
		add(model, "", "", requestAuditCatalogIdentityOther)
	}
	for _, model := range runtimeModels {
		add(model, "", "", requestAuditCatalogIdentityOther)
	}
	for _, group := range baiduGroups {
		for _, model := range group.Models {
			add(model, "", "", requestAuditCatalogIdentityOther)
		}
	}

	grouped := make(map[string]RequestAuditModelGroup)
	for _, candidate := range candidates {
		group, exists := grouped[candidate.group.Value]
		if !exists {
			group.Label = candidate.group.Label
			group.Value = candidate.group.Value
			group.Models = []RequestAuditModelOption{}
		}
		group.Models = append(group.Models, candidate.model)
		grouped[group.Value] = group
	}

	result := make([]RequestAuditModelGroup, 0, len(grouped))
	for _, group := range grouped {
		sort.SliceStable(group.Models, func(i, j int) bool {
			return compareCatalogText(group.Models[i].Value, group.Models[j].Value) < 0
		})
		result = append(result, group)
	}
	sort.SliceStable(result, func(i, j int) bool {
		if result[i].Value == "other" {
			return false
		}
		if result[j].Value == "other" {
			return true
		}
		comparison := compareCatalogText(result[i].Label, result[j].Label)
		if comparison == 0 {
			return result[i].Value < result[j].Value
		}
		return comparison < 0
	})
	return result, nil
}

func requestAuditBuiltInModels() []requestAuditBuiltInModel {
	models := make([]requestAuditBuiltInModel, 0,
		len(openai.DefaultModels)+len(claude.DefaultModels)+len(geminicli.DefaultModels),
	)
	for _, model := range openai.DefaultModels {
		models = append(models, requestAuditBuiltInModel{name: model.ID, identity: "openai"})
	}
	for _, model := range claude.DefaultModels {
		models = append(models, requestAuditBuiltInModel{name: model.ID, identity: "anthropic"})
	}
	for _, model := range geminicli.DefaultModels {
		models = append(models, requestAuditBuiltInModel{name: model.ID, identity: "gemini"})
	}
	for _, model := range xai.DefaultModels() {
		models = append(models, requestAuditBuiltInModel{name: model.ID, identity: "xai"})
	}
	for _, model := range antigravity.DefaultModels() {
		models = append(models, requestAuditBuiltInModel{name: model.ID, identity: "antigravity"})
	}
	return models
}

func requestAuditCatalogGroup(
	identity string,
	model string,
	identityPriority requestAuditCatalogIdentityPriority,
) (string, string, requestAuditCatalogIdentityPriority) {
	normalized := strings.ToLower(strings.TrimSpace(identity))
	switch normalized {
	case "openai":
		return "OpenAI", "openai", identityPriority
	case "anthropic":
		return "Anthropic", "anthropic", identityPriority
	case "google", "gemini", "vertex_ai", "vertex-ai":
		return "Google", "google", identityPriority
	case "xai", "grok":
		return "xAI", "xai", identityPriority
	case "antigravity":
		return "Antigravity", "antigravity", identityPriority
	case "composite":
		return "Composite", "composite", identityPriority
	case "kiro":
		return "Kiro", "kiro", identityPriority
	}
	if normalized != "" {
		value := normalizeCatalogIdentity(normalized)
		if value != "" {
			return humanizeCatalogIdentity(normalized), value, identityPriority
		}
	}

	lowerModel := strings.ToLower(strings.TrimSpace(model))
	switch {
	case strings.HasPrefix(lowerModel, "claude-"):
		return "Anthropic", "anthropic", requestAuditCatalogIdentityInferred
	case strings.HasPrefix(lowerModel, "gemini-"):
		return "Google", "google", requestAuditCatalogIdentityInferred
	case strings.HasPrefix(lowerModel, "grok-"):
		return "xAI", "xai", requestAuditCatalogIdentityInferred
	case isOpenAIModelCatalogName(lowerModel):
		return "OpenAI", "openai", requestAuditCatalogIdentityInferred
	default:
		return "Other", "other", requestAuditCatalogIdentityOther
	}
}

func isOpenAIModelCatalogName(model string) bool {
	for _, prefix := range []string{"gpt-", "chatgpt-", "codex-", "dall-e-", "whisper-"} {
		if strings.HasPrefix(model, prefix) {
			return true
		}
	}
	for _, family := range []string{"o1", "o3", "o4"} {
		if model == family || strings.HasPrefix(model, family+"-") {
			return true
		}
	}
	return false
}

func normalizeCatalogIdentity(identity string) string {
	return strings.Join(strings.Fields(strings.NewReplacer("_", " ", "-", " ").Replace(identity)), "-")
}

func humanizeCatalogIdentity(identity string) string {
	words := strings.Fields(strings.NewReplacer("_", " ", "-", " ").Replace(identity))
	for i, word := range words {
		if word == "" {
			continue
		}
		words[i] = strings.ToUpper(word[:1]) + word[1:]
	}
	return strings.Join(words, " ")
}

func compareCatalogText(left, right string) int {
	lowerLeft := strings.ToLower(left)
	lowerRight := strings.ToLower(right)
	if lowerLeft < lowerRight {
		return -1
	}
	if lowerLeft > lowerRight {
		return 1
	}
	if left < right {
		return -1
	}
	if left > right {
		return 1
	}
	return 0
}
