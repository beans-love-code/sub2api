package service

import (
	"context"
	"errors"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
	"github.com/Wei-Shaw/sub2api/internal/pkg/geminicli"
	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
	"github.com/Wei-Shaw/sub2api/internal/pkg/xai"
	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/stretchr/testify/require"
)

type requestAuditModelCatalogChannelStub struct {
	channels []Channel
	err      error
}

func (s *requestAuditModelCatalogChannelStub) ListAll(context.Context) ([]Channel, error) {
	return s.channels, s.err
}

type requestAuditModelCatalogHistoryStub struct {
	models []string
	err    error
}

func (s *requestAuditModelCatalogHistoryStub) ListDistinctRequestedModels(context.Context) ([]string, error) {
	return s.models, s.err
}

type requestAuditModelCatalogGroupStub struct {
	groups []BaiduNetdiskModelGroup
	err    error
}

func (s *requestAuditModelCatalogGroupStub) List(context.Context) ([]BaiduNetdiskModelGroup, error) {
	return s.groups, s.err
}

func requestAuditModelCatalogSubset(groups []RequestAuditModelGroup, values ...string) []RequestAuditModelGroup {
	wanted := make(map[string]struct{}, len(values))
	for _, value := range values {
		wanted[value] = struct{}{}
	}
	filtered := make([]RequestAuditModelGroup, 0, len(groups))
	for _, group := range groups {
		models := make([]RequestAuditModelOption, 0, len(group.Models))
		for _, model := range group.Models {
			if _, ok := wanted[model.Value]; ok {
				models = append(models, model)
			}
		}
		if len(models) > 0 {
			group.Models = models
			filtered = append(filtered, group)
		}
	}
	return filtered
}

func TestRequestAuditModelCatalogReturnsBuiltInsWhenDynamicSourcesAreEmpty(t *testing.T) {
	service := NewRequestAuditModelCatalogService(
		nil,
		&requestAuditModelCatalogChannelStub{},
		&requestAuditModelCatalogHistoryStub{},
		&requestAuditModelCatalogGroupStub{},
	)

	groups, err := service.List(context.Background(), nil)

	require.NoError(t, err)
	models := make(map[string]string)
	for _, group := range groups {
		for _, model := range group.Models {
			models[model.Value] = group.Value
		}
	}
	for _, model := range openai.DefaultModels {
		require.Contains(t, models, model.ID)
	}
	for _, model := range claude.DefaultModels {
		require.Contains(t, models, model.ID)
	}
	for _, model := range geminicli.DefaultModels {
		require.Contains(t, models, model.ID)
	}
	for _, model := range xai.DefaultModels() {
		require.Contains(t, models, model.ID)
	}
	for _, model := range antigravity.DefaultModels() {
		require.Contains(t, models, model.ID)
	}
	require.Equal(t, "openai", models["gpt-5.6-sol"])
	require.Equal(t, "anthropic", models["claude-opus-5"])
	require.Equal(t, "google", models["gemini-3.1-flash-lite"])
	require.Equal(t, "xai", models["grok-imagine-video"])
	require.Equal(t, "antigravity", models["gemini-3.6-flash-tiered"])
}

func TestRequestAuditModelCatalogReturnsPricingAndChannelsWhenHistoryIsEmpty(t *testing.T) {
	pricing := &PricingService{pricingData: map[string]*LiteLLMModelPricing{
		"gpt-5.6-sol":        {LiteLLMProvider: "openai", Mode: "chat"},
		"gpt-customer-alias": {LiteLLMProvider: "openai", Mode: "chat"},
	}}
	channels := &requestAuditModelCatalogChannelStub{channels: []Channel{{
		ID: 7,
		ModelPricing: []ChannelModelPricing{{
			Platform:    "anthropic",
			Models:      []string{"gpt-customer-alias"},
			BillingMode: BillingModeToken,
		}},
		ModelMapping: map[string]map[string]string{
			"anthropic": {"gpt-customer-alias": "gpt-customer-alias"},
		},
	}}}
	service := NewRequestAuditModelCatalogService(
		pricing,
		channels,
		&requestAuditModelCatalogHistoryStub{},
		&requestAuditModelCatalogGroupStub{},
	)

	groups, err := service.List(context.Background(), nil)

	require.NoError(t, err)
	require.Equal(t, []RequestAuditModelGroup{
		{
			Label: "Anthropic",
			Value: "anthropic",
			Models: []RequestAuditModelOption{{
				Label:       "gpt-customer-alias",
				Value:       "gpt-customer-alias",
				Description: "chat",
			}},
		},
		{
			Label: "OpenAI",
			Value: "openai",
			Models: []RequestAuditModelOption{{
				Label:       "gpt-5.6-sol",
				Value:       "gpt-5.6-sol",
				Description: "chat",
			}},
		},
	}, requestAuditModelCatalogSubset(groups, "gpt-customer-alias", "gpt-5.6-sol"))
}

func TestRequestAuditModelCatalogMergesSavedAndHistoricalModelsWithStableGrouping(t *testing.T) {
	pricing := &PricingService{pricingData: map[string]*LiteLLMModelPricing{
		"gpt-4o": {LiteLLMProvider: "openai", Mode: "chat"},
	}}
	channels := &requestAuditModelCatalogChannelStub{channels: []Channel{{
		ID: 1,
		ModelMapping: map[string]map[string]string{
			"openai": {"GPT-4O": "gpt-4o-upstream"},
		},
	}}}
	history := &requestAuditModelCatalogHistoryStub{models: []string{
		"legacy-zeta",
		"Claude-History",
		"gPt-4o",
	}}
	baiduGroups := &requestAuditModelCatalogGroupStub{groups: []BaiduNetdiskModelGroup{{
		ID:     9,
		Models: []string{"gemini-saved", "Legacy-Group"},
	}}}
	service := NewRequestAuditModelCatalogService(pricing, channels, history, baiduGroups)

	groups, err := service.List(context.Background(), []string{"legacy-runtime-model", "gpt-4O"})

	require.NoError(t, err)
	require.Equal(t, []RequestAuditModelGroup{
		{
			Label:  "Anthropic",
			Value:  "anthropic",
			Models: []RequestAuditModelOption{{Label: "Claude-History", Value: "Claude-History"}},
		},
		{
			Label:  "Google",
			Value:  "google",
			Models: []RequestAuditModelOption{{Label: "gemini-saved", Value: "gemini-saved"}},
		},
		{
			Label:  "OpenAI",
			Value:  "openai",
			Models: []RequestAuditModelOption{{Label: "GPT-4O", Value: "GPT-4O", Description: "chat"}},
		},
		{
			Label: "Other",
			Value: "other",
			Models: []RequestAuditModelOption{
				{Label: "Legacy-Group", Value: "Legacy-Group"},
				{Label: "legacy-runtime-model", Value: "legacy-runtime-model"},
				{Label: "legacy-zeta", Value: "legacy-zeta"},
			},
		},
	}, requestAuditModelCatalogSubset(
		groups,
		"Claude-History",
		"gemini-saved",
		"GPT-4O",
		"Legacy-Group",
		"legacy-runtime-model",
		"legacy-zeta",
	))
}

func TestRequestAuditModelCatalogUpgradesGroupingByIdentityPriority(t *testing.T) {
	pricing := &PricingService{pricingData: map[string]*LiteLLMModelPricing{
		"neutral-model": {LiteLLMProvider: "openai", Mode: "chat"},
	}}

	t.Run("pricing provider overrides empty channel platform", func(t *testing.T) {
		channels := &requestAuditModelCatalogChannelStub{channels: []Channel{{
			ID: 1,
			ModelMapping: map[string]map[string]string{
				"": {"neutral-model": "neutral-model"},
			},
		}}}
		service := NewRequestAuditModelCatalogService(
			pricing,
			channels,
			&requestAuditModelCatalogHistoryStub{},
			&requestAuditModelCatalogGroupStub{},
		)

		groups, err := service.List(context.Background(), nil)

		require.NoError(t, err)
		require.Equal(t, []RequestAuditModelGroup{{
			Label: "OpenAI", Value: "openai",
			Models: []RequestAuditModelOption{{Label: "neutral-model", Value: "neutral-model", Description: "chat"}},
		}}, requestAuditModelCatalogSubset(groups, "neutral-model"))
	})

	t.Run("explicit channel platform overrides earlier empty platform and pricing", func(t *testing.T) {
		channels := &requestAuditModelCatalogChannelStub{channels: []Channel{
			{
				ID: 1,
				ModelMapping: map[string]map[string]string{
					"": {"neutral-model": "neutral-model"},
				},
			},
			{
				ID: 2,
				ModelMapping: map[string]map[string]string{
					"anthropic": {"neutral-model": "neutral-model"},
				},
			},
		}}
		service := NewRequestAuditModelCatalogService(
			pricing,
			channels,
			&requestAuditModelCatalogHistoryStub{},
			&requestAuditModelCatalogGroupStub{},
		)

		groups, err := service.List(context.Background(), nil)

		require.NoError(t, err)
		require.Equal(t, []RequestAuditModelGroup{{
			Label: "Anthropic", Value: "anthropic",
			Models: []RequestAuditModelOption{{Label: "neutral-model", Value: "neutral-model", Description: "chat"}},
		}}, requestAuditModelCatalogSubset(groups, "neutral-model"))
	})

	t.Run("pricing provider overrides case-insensitive built-in identity", func(t *testing.T) {
		pricing := &PricingService{pricingData: map[string]*LiteLLMModelPricing{
			"GPT-5.6-SOL": {LiteLLMProvider: "anthropic", Mode: "chat"},
		}}
		service := NewRequestAuditModelCatalogService(
			pricing,
			&requestAuditModelCatalogChannelStub{},
			&requestAuditModelCatalogHistoryStub{},
			&requestAuditModelCatalogGroupStub{},
		)

		groups, err := service.List(context.Background(), nil)

		require.NoError(t, err)
		require.Equal(t, []RequestAuditModelGroup{{
			Label: "Anthropic", Value: "anthropic",
			Models: []RequestAuditModelOption{{Label: "GPT-5.6-SOL", Value: "GPT-5.6-SOL", Description: "chat"}},
		}}, requestAuditModelCatalogSubset(groups, "GPT-5.6-SOL"))
	})

	t.Run("channel platform overrides pricing and case-insensitive built-in identity", func(t *testing.T) {
		pricing := &PricingService{pricingData: map[string]*LiteLLMModelPricing{
			"gpt-5.6-sol": {LiteLLMProvider: "anthropic", Mode: "chat"},
		}}
		channels := &requestAuditModelCatalogChannelStub{channels: []Channel{{
			ID: 1,
			ModelMapping: map[string]map[string]string{
				"composite": {"GPT-5.6-SOL": "gpt-5.6-sol"},
			},
		}}}
		service := NewRequestAuditModelCatalogService(
			pricing,
			channels,
			&requestAuditModelCatalogHistoryStub{},
			&requestAuditModelCatalogGroupStub{},
		)

		groups, err := service.List(context.Background(), nil)

		require.NoError(t, err)
		require.Equal(t, []RequestAuditModelGroup{{
			Label: "Composite", Value: "composite",
			Models: []RequestAuditModelOption{{Label: "GPT-5.6-SOL", Value: "GPT-5.6-SOL", Description: "chat"}},
		}}, requestAuditModelCatalogSubset(groups, "GPT-5.6-SOL"))
	})
}

func TestRequestAuditModelCatalogFallsBackForPunctuationOnlyIdentity(t *testing.T) {
	t.Run("channel platform", func(t *testing.T) {
		channels := &requestAuditModelCatalogChannelStub{channels: []Channel{{
			ID: 1,
			ModelMapping: map[string]map[string]string{
				"-": {
					"gpt-punctuation":     "gpt-punctuation",
					"neutral-punctuation": "neutral-punctuation",
				},
			},
		}}}
		service := NewRequestAuditModelCatalogService(
			nil,
			channels,
			&requestAuditModelCatalogHistoryStub{},
			&requestAuditModelCatalogGroupStub{},
		)

		groups, err := service.List(context.Background(), nil)

		require.NoError(t, err)
		require.Equal(t, []RequestAuditModelGroup{
			{
				Label: "OpenAI", Value: "openai",
				Models: []RequestAuditModelOption{{Label: "gpt-punctuation", Value: "gpt-punctuation"}},
			},
			{
				Label: "Other", Value: "other",
				Models: []RequestAuditModelOption{{Label: "neutral-punctuation", Value: "neutral-punctuation"}},
			},
		}, requestAuditModelCatalogSubset(groups, "gpt-punctuation", "neutral-punctuation"))
	})

	t.Run("pricing provider", func(t *testing.T) {
		pricing := &PricingService{pricingData: map[string]*LiteLLMModelPricing{
			"claude-punctuation":  {LiteLLMProvider: "_", Mode: "chat"},
			"neutral-punctuation": {LiteLLMProvider: "_", Mode: "chat"},
		}}
		service := NewRequestAuditModelCatalogService(
			pricing,
			&requestAuditModelCatalogChannelStub{},
			&requestAuditModelCatalogHistoryStub{},
			&requestAuditModelCatalogGroupStub{},
		)

		groups, err := service.List(context.Background(), nil)

		require.NoError(t, err)
		require.Equal(t, []RequestAuditModelGroup{
			{
				Label: "Anthropic", Value: "anthropic",
				Models: []RequestAuditModelOption{{Label: "claude-punctuation", Value: "claude-punctuation", Description: "chat"}},
			},
			{
				Label: "Other", Value: "other",
				Models: []RequestAuditModelOption{{Label: "neutral-punctuation", Value: "neutral-punctuation", Description: "chat"}},
			},
		}, requestAuditModelCatalogSubset(groups, "claude-punctuation", "neutral-punctuation"))
	})
}

func TestRequestAuditModelCatalogPropagatesDatabaseErrors(t *testing.T) {
	sourceErr := errors.New("database unavailable")
	tests := []struct {
		name     string
		channels requestAuditChannelCatalog
		history  requestaudit.ModelCatalogRepository
		groups   requestAuditUploadGroupCatalog
		contains string
	}{
		{
			name:     "channels",
			channels: &requestAuditModelCatalogChannelStub{err: sourceErr},
			history:  &requestAuditModelCatalogHistoryStub{},
			groups:   &requestAuditModelCatalogGroupStub{},
			contains: "channels",
		},
		{
			name:     "history",
			channels: &requestAuditModelCatalogChannelStub{},
			history:  &requestAuditModelCatalogHistoryStub{err: sourceErr},
			groups:   &requestAuditModelCatalogGroupStub{},
			contains: "history",
		},
		{
			name:     "baidu model groups",
			channels: &requestAuditModelCatalogChannelStub{},
			history:  &requestAuditModelCatalogHistoryStub{},
			groups:   &requestAuditModelCatalogGroupStub{err: sourceErr},
			contains: "baidu model groups",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			service := NewRequestAuditModelCatalogService(nil, tt.channels, tt.history, tt.groups)

			groups, err := service.List(context.Background(), nil)

			require.ErrorIs(t, err, sourceErr)
			require.ErrorContains(t, err, tt.contains)
			require.Nil(t, groups)
		})
	}
}
