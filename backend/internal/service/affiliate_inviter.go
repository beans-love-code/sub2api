package service

import (
	"context"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

var (
	ErrAffiliateInviterCycle   = infraerrors.BadRequest("AFFILIATE_INVITER_CYCLE", "邀请人不能是用户自己或其下级客户")
	ErrAffiliateInviterChanged = infraerrors.New(409, "AFFILIATE_INVITER_CHANGED", "邀请关系已被修改，请重新选择用户后再保存")
)

type AffiliateInviterUser struct {
	ID       int64  `json:"id"`
	Email    string `json:"email"`
	Username string `json:"username"`
}

type AffiliateInviterRelation struct {
	UserID  int64                 `json:"user_id"`
	Inviter *AffiliateInviterUser `json:"inviter"`
}

type AffiliateInviterRepository interface {
	GetInviterRelation(context.Context, int64) (*AffiliateInviterRelation, error)
	ReplaceInviter(context.Context, int64, *int64, *int64, int64) error
}

func (s *AffiliateService) AdminGetInviter(ctx context.Context, userID int64) (*AffiliateInviterRelation, error) {
	if userID <= 0 {
		return nil, ErrUserNotFound
	}
	r, ok := s.repo.(AffiliateInviterRepository)
	if !ok {
		return nil, infraerrors.ServiceUnavailable("SERVICE_UNAVAILABLE", "Inviter service unavailable")
	}
	return r.GetInviterRelation(ctx, userID)
}

// Only future accruals follow the new relation. Historical ledgers and quotas
// belong to their original recipients and are never moved by this operation.
func (s *AffiliateService) AdminSetInviter(ctx context.Context, userID int64, inviterID, expectedInviterID *int64, actorID int64) error {
	if userID <= 0 || actorID <= 0 {
		return ErrUserNotFound
	}
	if (inviterID != nil && *inviterID <= 0) || (expectedInviterID != nil && *expectedInviterID <= 0) {
		return infraerrors.BadRequest("INVALID_INVITER", "邀请人 ID 必须大于 0，解除关系请使用 null")
	}
	if inviterID != nil && *inviterID == userID {
		return ErrAffiliateInviterCycle
	}
	r, ok := s.repo.(AffiliateInviterRepository)
	if !ok {
		return infraerrors.ServiceUnavailable("SERVICE_UNAVAILABLE", "Inviter service unavailable")
	}
	return r.ReplaceInviter(ctx, userID, inviterID, expectedInviterID, actorID)
}
