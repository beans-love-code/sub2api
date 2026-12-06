package repository

import (
	"context"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

func (r *affiliateRepository) GetAgentPolicy(ctx context.Context, userID int64) (*service.AgentPolicy, error) {
	client := clientFromContext(ctx, r.client)
	rows, err := client.QueryContext(ctx, `SELECT u.id,COALESCE(a.agent_enabled,false),COALESCE(a.agent_rebate_rate_percent,5)::double precision FROM users u LEFT JOIN user_affiliates a ON a.user_id=u.id WHERE u.id=$1 AND u.deleted_at IS NULL`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return nil, service.ErrUserNotFound
	}
	p := &service.AgentPolicy{}
	if err := rows.Scan(&p.UserID, &p.Enabled, &p.RebateRatePercent); err != nil {
		return nil, err
	}
	return p, rows.Err()
}

func (r *affiliateRepository) SetAgentPolicy(ctx context.Context, userID int64, enabled bool, rate float64) error {
	client := clientFromContext(ctx, r.client)
	_, err := client.ExecContext(ctx, `UPDATE user_affiliates SET agent_enabled=$2,agent_rebate_rate_percent=$3,updated_at=NOW() WHERE user_id=$1`, userID, enabled, rate)
	return err
}

func (r *affiliateRepository) ListAgents(ctx context.Context) ([]service.AgentPolicy, error) {
	client := clientFromContext(ctx, r.client)
	rows, err := client.QueryContext(ctx, `SELECT u.id,u.email,u.username,a.agent_enabled,a.agent_rebate_rate_percent::double precision FROM user_affiliates a JOIN users u ON u.id=a.user_id WHERE a.agent_enabled AND u.deleted_at IS NULL ORDER BY u.id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]service.AgentPolicy, 0)
	for rows.Next() {
		var p service.AgentPolicy
		if err := rows.Scan(&p.UserID, &p.Email, &p.Username, &p.Enabled, &p.RebateRatePercent); err != nil {
			return nil, err
		}
		items = append(items, p)
	}
	return items, rows.Err()
}
