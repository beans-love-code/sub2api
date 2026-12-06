package service

import (
	"context"
	"math"
	"strings"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

var (
	ErrAffiliateCustomerAlreadyBound    = infraerrors.Conflict("AFFILIATE_CUSTOMER_ALREADY_BOUND", "所选客户已绑定其他代理商，请先移除原关系后再添加")
	ErrAffiliateCustomerRelationChanged = infraerrors.Conflict("AFFILIATE_CUSTOMER_RELATION_CHANGED", "客户已不属于此代理商，请刷新客户列表")
)

type AffiliateCustomerAddResult struct {
	Added        int `json:"added"`
	AlreadyBound int `json:"already_bound"`
}

type AffiliateCustomerRebateRates struct {
	RebateRatePercent          *float64 `json:"rebate_rate_percent"`
	EffectiveRebateRatePercent *float64 `json:"effective_rebate_rate_percent"`
}

type AffiliateAgentCustomer struct {
	AffiliateInviterUser
	AffiliateCustomerRebateRates
}

type AffiliateCustomerRepository interface {
	ListAgentCustomers(context.Context, int64, int, int, string) ([]AffiliateAgentCustomer, int64, error)
	AddAgentCustomers(context.Context, int64, []int64, int64) (*AffiliateCustomerAddResult, error)
	SetAgentCustomerRebateRate(context.Context, int64, int64, int64, *float64) (*AffiliateCustomerRebateRates, error)
}

func (s *AffiliateService) AdminListAgentCustomers(ctx context.Context, agentID int64, page, pageSize int, search string) ([]AffiliateAgentCustomer, int64, error) {
	if agentID <= 0 {
		return nil, 0, ErrUserNotFound
	}
	policy, err := s.AgentPolicy(ctx, agentID)
	if err != nil {
		return nil, 0, err
	}
	r, ok := s.repo.(AffiliateCustomerRepository)
	if !ok {
		return nil, 0, infraerrors.ServiceUnavailable("SERVICE_UNAVAILABLE", "Customer management unavailable")
	}
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}
	items, total, err := r.ListAgentCustomers(ctx, agentID, page, pageSize, strings.TrimSpace(search))
	if err != nil {
		return nil, 0, err
	}
	var regularRate *float64
	if !policy.Enabled && s.IsEnabled(ctx) {
		inviter, err := s.repo.EnsureUserAffiliate(ctx, agentID)
		if err != nil {
			return nil, 0, err
		}
		rate := s.resolveRebateRatePercent(ctx, inviter)
		regularRate = &rate
	}
	for i := range items {
		if policy.Enabled {
			rate := customerRateOrDefault(items[i].RebateRatePercent, policy.RebateRatePercent)
			items[i].EffectiveRebateRatePercent = &rate
		} else {
			items[i].EffectiveRebateRatePercent = regularRate
		}
	}
	return items, total, nil
}

// Adds customers to an agent without replacing that agent's existing customers
// or silently moving customers from another agent. The whole batch is atomic.
func (s *AffiliateService) AdminAddAgentCustomers(ctx context.Context, agentID int64, customerIDs []int64, actorID int64) (*AffiliateCustomerAddResult, error) {
	if agentID <= 0 || actorID <= 0 {
		return nil, ErrUserNotFound
	}
	if len(customerIDs) == 0 || len(customerIDs) > 100 {
		return nil, infraerrors.BadRequest("INVALID_CUSTOMERS", "每次请选择 1 到 100 位客户")
	}
	seen := make(map[int64]bool, len(customerIDs))
	ids := make([]int64, 0, len(customerIDs))
	for _, id := range customerIDs {
		if id <= 0 {
			return nil, infraerrors.BadRequest("INVALID_CUSTOMERS", "客户 ID 必须大于 0")
		}
		if id == agentID {
			return nil, ErrAffiliateInviterCycle
		}
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	if err := s.RequireAgent(ctx, agentID); err != nil {
		return nil, err
	}
	r, ok := s.repo.(AffiliateCustomerRepository)
	if !ok {
		return nil, infraerrors.ServiceUnavailable("SERVICE_UNAVAILABLE", "Customer management unavailable")
	}
	return r.AddAgentCustomers(ctx, agentID, ids, actorID)
}

func (s *AffiliateService) AdminSetAgentCustomerRebateRate(ctx context.Context, agentID, customerID, actorID int64, rate *float64) (*AffiliateCustomerRebateRates, error) {
	if agentID <= 0 || customerID <= 0 || actorID <= 0 {
		return nil, ErrUserNotFound
	}
	if rate != nil {
		v := *rate
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 100 || math.Round(v*1000)/1000 != v {
			return nil, infraerrors.BadRequest("INVALID_RATE", "返利比例必须在 0 到 100 之间，最多三位小数")
		}
	}
	if s == nil {
		return nil, infraerrors.ServiceUnavailable("SERVICE_UNAVAILABLE", "Customer management unavailable")
	}
	r, ok := s.repo.(AffiliateCustomerRepository)
	if !ok {
		return nil, infraerrors.ServiceUnavailable("SERVICE_UNAVAILABLE", "Customer management unavailable")
	}
	return r.SetAgentCustomerRebateRate(ctx, agentID, customerID, actorID, rate)
}
