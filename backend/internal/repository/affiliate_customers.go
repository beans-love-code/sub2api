package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

func (r *affiliateRepository) ListAgentCustomers(ctx context.Context, agentID int64, page, pageSize int, search string) ([]service.AffiliateAgentCustomer, int64, error) {
	c := clientFromContext(ctx, r.client)
	where := ` FROM user_affiliates a JOIN users u ON u.id=a.user_id WHERE a.inviter_id=$1 AND u.deleted_at IS NULL AND ($2='' OR CASE WHEN $2~'^[0-9]+$' THEN u.id::text=$2 ELSE u.email ILIKE '%'||$2||'%' OR u.username ILIKE '%'||$2||'%' END)`
	rows, err := c.QueryContext(ctx, "SELECT COUNT(*)"+where, agentID, search)
	if err != nil {
		return nil, 0, err
	}
	var total int64
	if rows.Next() {
		err = rows.Scan(&total)
	}
	rowErr := rows.Err()
	rows.Close()
	if err != nil {
		return nil, 0, err
	}
	if rowErr != nil {
		return nil, 0, rowErr
	}
	rows, err = c.QueryContext(ctx, "SELECT u.id,COALESCE(u.email,''),COALESCE(u.username,''),a.customer_rebate_rate_percent::double precision"+where+" ORDER BY u.id DESC LIMIT $3 OFFSET $4", agentID, search, pageSize, int64(page-1)*int64(pageSize))
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	items := make([]service.AffiliateAgentCustomer, 0)
	for rows.Next() {
		var item service.AffiliateAgentCustomer
		var rate sql.NullFloat64
		if err := rows.Scan(&item.ID, &item.Email, &item.Username, &rate); err != nil {
			return nil, 0, err
		}
		item.RebateRatePercent = nullableFloat64Ptr(rate)
		items = append(items, item)
	}
	return items, total, rows.Err()
}

func (r *affiliateRepository) AddAgentCustomers(ctx context.Context, agentID int64, customerIDs []int64, actorID int64) (*service.AffiliateCustomerAddResult, error) {
	result := &service.AffiliateCustomerAddResult{}
	err := r.withTx(ctx, func(txCtx context.Context, c *dbent.Client) error {
		if err := lockAffiliateRelations(txCtx, c); err != nil {
			return err
		}
		// Keep the agent policy stable until all customer bindings are committed.
		rows, err := c.QueryContext(txCtx, "SELECT agent_enabled FROM user_affiliates WHERE user_id=$1 FOR UPDATE", agentID)
		if err != nil {
			return err
		}
		var enabled bool
		if rows.Next() {
			err = rows.Scan(&enabled)
		}
		rowErr := rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if rowErr != nil {
			return rowErr
		}
		if !enabled {
			return service.ErrAgentAccessDenied
		}
		for _, id := range customerIDs {
			relation, err := r.GetInviterRelation(txCtx, id)
			if err != nil {
				return err
			}
			if relation.Inviter != nil {
				if relation.Inviter.ID != agentID {
					return service.ErrAffiliateCustomerAlreadyBound.WithMetadata(map[string]string{"customer_id": strconv.FormatInt(id, 10)})
				}
				result.AlreadyBound++
				continue
			}
			// Reuse the registration/admin graph guard, audit and count updates.
			if err := r.ReplaceInviter(txCtx, id, &agentID, nil, actorID); err != nil {
				return err
			}
			result.Added++
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (r *affiliateRepository) SetAgentCustomerRebateRate(ctx context.Context, agentID, customerID, actorID int64, rate *float64) (*service.AffiliateCustomerRebateRates, error) {
	result := &service.AffiliateCustomerRebateRates{
		RebateRatePercent: rate,
	}
	err := r.withTx(ctx, func(txCtx context.Context, c *dbent.Client) error {
		// Serialize with invitation changes and keep the authority of the agent
		// and the current customer relationship stable until the update commits.
		if err := lockAffiliateRelations(txCtx, c); err != nil {
			return err
		}
		var agentRate float64
		err := scanSingleRow(txCtx, c, `
SELECT a.agent_rebate_rate_percent::double precision
FROM user_affiliates a JOIN users u ON u.id=a.user_id
WHERE a.user_id=$1 AND a.agent_enabled AND u.deleted_at IS NULL
FOR SHARE OF a FOR KEY SHARE OF u`, []any{agentID}, &agentRate)
		if errors.Is(err, sql.ErrNoRows) {
			return service.ErrAgentAccessDenied
		}
		if err != nil {
			return err
		}
		var previous sql.NullFloat64
		err = scanSingleRow(txCtx, c, `
SELECT a.customer_rebate_rate_percent::double precision
FROM user_affiliates a JOIN users u ON u.id=a.user_id
WHERE a.user_id=$1 AND a.inviter_id=$2 AND u.deleted_at IS NULL
FOR NO KEY UPDATE OF a FOR KEY SHARE OF u`, []any{customerID, agentID}, &previous)
		if errors.Is(err, sql.ErrNoRows) {
			return service.ErrAffiliateCustomerRelationChanged
		}
		if err != nil {
			return err
		}
		result.EffectiveRebateRatePercent = rate
		if rate == nil {
			result.EffectiveRebateRatePercent = &agentRate
		}
		if (rate == nil && !previous.Valid) || (rate != nil && previous.Valid && *rate == previous.Float64) {
			return nil
		}
		if _, err = c.ExecContext(txCtx, `
UPDATE user_affiliates SET customer_rebate_rate_percent=$3, updated_at=NOW()
WHERE user_id=$1 AND inviter_id=$2`, customerID, agentID, rate); err != nil {
			return err
		}
		extra, err := json.Marshal(map[string]any{
			"agent_id": agentID, "customer_id": customerID,
			"previous_rebate_rate_percent": nullableFloat64Ptr(previous), "rebate_rate_percent": rate,
		})
		if err != nil {
			return err
		}
		_, err = c.ExecContext(txCtx, `
INSERT INTO audit_logs (actor_user_id,actor_role,action,method,path,status_code,extra)
VALUES ($1,'admin','affiliate.customer_rebate_rate.update','PUT',$2,200,$3::jsonb)`,
			actorID, fmt.Sprintf("/api/v1/admin/affiliates/users/%d/customers/%d/rebate-rate", agentID, customerID), string(extra))
		return err
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}
