package service

import (
	"context"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"math"
)

var ErrAgentAccessDenied = infraerrors.Forbidden("AGENT_ACCESS_DENIED", "Agent access has not been enabled by an administrator")

type AgentPolicy struct {
	UserID            int64   `json:"user_id"`
	Enabled           bool    `json:"enabled"`
	RebateRatePercent float64 `json:"rebate_rate_percent"`
	Email             string  `json:"email,omitempty"`
	Username          string  `json:"username,omitempty"`
}

type AgentAffiliateRepository interface {
	GetAgentPolicy(context.Context, int64) (*AgentPolicy, error)
	SetAgentPolicy(context.Context, int64, bool, float64) error
	ListAgents(context.Context) ([]AgentPolicy, error)
}

func (s *AffiliateService) AgentPolicy(ctx context.Context, userID int64) (*AgentPolicy, error) {
	if s == nil || s.repo == nil {
		return nil, infraerrors.ServiceUnavailable("SERVICE_UNAVAILABLE", "Agent service unavailable")
	}
	repo, ok := s.repo.(AgentAffiliateRepository)
	if !ok {
		return &AgentPolicy{UserID: userID, RebateRatePercent: 5}, nil
	}
	return repo.GetAgentPolicy(ctx, userID)
}

func (s *AffiliateService) RequireAgent(ctx context.Context, userID int64) error {
	p, err := s.AgentPolicy(ctx, userID)
	if err != nil {
		return err
	}
	if !p.Enabled {
		return ErrAgentAccessDenied
	}
	return nil
}

func (s *AffiliateService) AdminSetAgent(ctx context.Context, userID int64, enabled bool, rate float64) error {
	if userID <= 0 {
		return ErrUserNotFound
	}
	if math.IsNaN(rate) || math.IsInf(rate, 0) || rate < 0 || rate > 100 {
		return infraerrors.BadRequest("INVALID_RATE", "Commission must be between 0 and 100")
	}
	if _, err := s.EnsureUserAffiliate(ctx, userID); err != nil {
		return err
	}
	repo, ok := s.repo.(AgentAffiliateRepository)
	if !ok {
		return infraerrors.ServiceUnavailable("SERVICE_UNAVAILABLE", "Agent service unavailable")
	}
	return repo.SetAgentPolicy(ctx, userID, enabled, rate)
}

func (s *AffiliateService) AdminListAgents(ctx context.Context) ([]AgentPolicy, error) {
	if s == nil {
		return nil, infraerrors.ServiceUnavailable("SERVICE_UNAVAILABLE", "Agent service unavailable")
	}
	repo, ok := s.repo.(AgentAffiliateRepository)
	if !ok {
		return nil, infraerrors.ServiceUnavailable("SERVICE_UNAVAILABLE", "Agent service unavailable")
	}
	return repo.ListAgents(ctx)
}
