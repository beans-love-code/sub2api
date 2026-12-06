package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

// Registration and administrative edits share this transaction lock, so two
// concurrent graph changes cannot each validate an outdated ancestry chain.
func lockAffiliateRelations(ctx context.Context, c *dbent.Client) error {
	_, err := c.ExecContext(ctx, "SELECT pg_advisory_xact_lock(78293461021)")
	return err
}

func (r *affiliateRepository) GetInviterRelation(ctx context.Context, userID int64) (*service.AffiliateInviterRelation, error) {
	c := clientFromContext(ctx, r.client)
	rows, err := c.QueryContext(ctx, `SELECT u.id, i.id, i.email, i.username
FROM users u LEFT JOIN user_affiliates a ON a.user_id=u.id
LEFT JOIN users i ON i.id=a.inviter_id
WHERE u.id=$1 AND u.deleted_at IS NULL`, userID)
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
	out := &service.AffiliateInviterRelation{}
	var id sql.NullInt64
	var email, username sql.NullString
	if err := rows.Scan(&out.UserID, &id, &email, &username); err != nil {
		return nil, err
	}
	if id.Valid {
		out.Inviter = &service.AffiliateInviterUser{ID: id.Int64, Email: email.String, Username: username.String}
	}
	return out, rows.Err()
}

func (r *affiliateRepository) ReplaceInviter(ctx context.Context, userID int64, inviterID, expectedInviterID *int64, actorID int64) error {
	return r.withTx(ctx, func(txCtx context.Context, c *dbent.Client) error {
		if err := lockAffiliateRelations(txCtx, c); err != nil {
			return err
		}
		// Lock the target and the new inviter against concurrent deletion.
		ids := []int64{userID}
		if inviterID != nil {
			ids = append(ids, *inviterID)
		}
		for _, id := range ids {
			rows, err := c.QueryContext(txCtx, "SELECT id FROM users WHERE id=$1 AND deleted_at IS NULL FOR SHARE", id)
			if err != nil {
				return err
			}
			exists := rows.Next()
			rowErr := rows.Err()
			rows.Close()
			if rowErr != nil {
				return rowErr
			}
			if !exists {
				return service.ErrUserNotFound
			}
			if _, err = ensureUserAffiliateWithClient(txCtx, c, id); err != nil {
				return err
			}
		}
		current, err := queryAffiliateByUserID(txCtx, c, userID)
		if err != nil {
			return err
		}
		if !sameInviter(current.InviterID, expectedInviterID) {
			return service.ErrAffiliateInviterChanged
		}
		if sameInviter(current.InviterID, inviterID) {
			return nil
		}
		if inviterID != nil {
			if err := validateAffiliateInviterChain(txCtx, c, userID, *inviterID); err != nil {
				return err
			}
		}
		if _, err = c.ExecContext(txCtx, "UPDATE user_affiliates SET inviter_id=$2,customer_rebate_rate_percent=NULL,updated_at=NOW() WHERE user_id=$1", userID, nullableInt64Arg(inviterID)); err != nil {
			return err
		}
		for _, id := range []*int64{current.InviterID, inviterID} {
			if id == nil {
				continue
			}
			if _, err = c.ExecContext(txCtx, `UPDATE user_affiliates a SET aff_count=(SELECT COUNT(*) FROM user_affiliates child WHERE child.inviter_id=a.user_id),updated_at=NOW() WHERE a.user_id=$1`, *id); err != nil {
				return err
			}
		}
		extra, err := json.Marshal(map[string]any{"user_id": userID, "previous_inviter_id": current.InviterID, "inviter_id": inviterID})
		if err != nil {
			return err
		}
		_, err = c.ExecContext(txCtx, `INSERT INTO audit_logs (actor_user_id,actor_role,action,method,path,status_code,extra)
VALUES ($1,'admin','affiliate.inviter.update','PUT',$2,200,$3::jsonb)`, actorID, fmt.Sprintf("/api/v1/admin/affiliates/users/%d/inviter", userID), string(extra))
		return err
	})
}

func sameInviter(a, b *int64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func validateAffiliateInviterChain(ctx context.Context, c *dbent.Client, userID, inviterID int64) error {
	rows, err := c.QueryContext(ctx, `WITH RECURSIVE chain AS (
SELECT user_id,inviter_id FROM user_affiliates WHERE user_id=$1
UNION SELECT a.user_id,a.inviter_id FROM user_affiliates a JOIN chain p ON a.user_id=p.inviter_id
) SELECT EXISTS(SELECT 1 FROM chain WHERE user_id=$2)`, inviterID, userID)
	if err != nil {
		return err
	}
	defer rows.Close()
	var cycle bool
	if !rows.Next() {
		if err = rows.Err(); err != nil {
			return err
		}
		return fmt.Errorf("empty inviter ancestry result")
	}
	if err = rows.Scan(&cycle); err != nil {
		return err
	}
	if cycle {
		return service.ErrAffiliateInviterCycle
	}
	return rows.Err()
}
