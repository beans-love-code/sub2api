//go:build unit

package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	_ "github.com/Wei-Shaw/sub2api/ent/runtime"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// Runs against an empty, disposable schema. It never uses the production DSN.
func TestAffiliateInviterPostgres(t *testing.T) {
	dsn := os.Getenv("INVITER_TEST_DSN")
	if dsn == "" {
		t.Skip("set INVITER_TEST_DSN to an isolated PostgreSQL schema")
	}
	ctx := context.Background()
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	defer db.Close()
	c := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	repo := NewAffiliateRepository(c, db)
	svc := service.NewAffiliateService(repo, nil, nil, nil)
	r := repo.(service.AffiliateInviterRepository)
	makeUser := func(label string) int64 {
		u, err := c.User.Create().SetEmail(fmt.Sprintf("inviter-test-%s-%d@example.test", label, time.Now().UnixNano())).SetPasswordHash("test-only").Save(ctx)
		require.NoError(t, err)
		return u.ID
	}
	a, b, child := makeUser("a"), makeUser("b"), makeUser("child")
	require.NoError(t, svc.AdminSetAgent(ctx, a, true, 5))
	require.NoError(t, svc.AdminSetAgent(ctx, b, true, 5))
	set := func(user int64, newID, expected *int64) {
		require.NoError(t, svc.AdminSetInviter(ctx, user, newID, expected, a))
	}
	count := func(user int64) int {
		v, err := repo.EnsureUserAffiliate(ctx, user)
		require.NoError(t, err)
		return v.AffCount
	}
	quota := func(user int64) float64 {
		v, err := repo.EnsureUserAffiliate(ctx, user)
		require.NoError(t, err)
		return v.AffQuota
	}
	set(child, &a, nil)
	require.Equal(t, 1, count(a))
	amount, err := svc.AccrueInviteRebate(ctx, child, 100)
	require.NoError(t, err)
	require.Equal(t, 5.0, amount)
	set(child, &b, &a)
	require.Zero(t, count(a))
	require.Equal(t, 1, count(b))
	require.Equal(t, 5.0, quota(a))
	amount, err = svc.AccrueInviteRebate(ctx, child, 100)
	require.NoError(t, err)
	require.Equal(t, 5.0, amount)
	require.Equal(t, 5.0, quota(b))
	set(child, &b, &b)
	require.Equal(t, 1, count(b)) // idempotent save
	require.ErrorIs(t, svc.AdminSetInviter(ctx, child, &a, &a, a), service.ErrAffiliateInviterChanged)
	require.ErrorIs(t, svc.AdminSetInviter(ctx, b, &child, nil, a), service.ErrAffiliateInviterCycle)
	require.ErrorIs(t, svc.AdminSetInviter(ctx, child, &child, &b, a), service.ErrAffiliateInviterCycle)
	missing := int64(900000000000)
	require.ErrorIs(t, svc.AdminSetInviter(ctx, child, &missing, &b, a), service.ErrUserNotFound)
	set(child, nil, &b)
	require.Zero(t, count(b))
	amount, err = svc.AccrueInviteRebate(ctx, child, 100)
	require.NoError(t, err)
	require.Zero(t, amount)
	// Registration uses the same graph guard as administrative changes.
	set(child, &a, nil)
	_, err = repo.BindInviter(ctx, a, child)
	require.ErrorIs(t, err, service.ErrAffiliateInviterCycle)
	set(child, nil, &a)
	// Concurrent edits from the same snapshot: exactly one succeeds.
	start := make(chan struct{})
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for _, id := range []int64{a, b} {
		wg.Add(1)
		go func(id int64) { defer wg.Done(); <-start; errs <- svc.AdminSetInviter(ctx, child, &id, nil, a) }(id)
	}
	close(start)
	wg.Wait()
	close(errs)
	success, conflicts := 0, 0
	for err := range errs {
		if err == nil {
			success++
		} else if errors.Is(err, service.ErrAffiliateInviterChanged) {
			conflicts++
		} else {
			t.Fatal(err)
		}
	}
	require.Equal(t, 1, success)
	require.Equal(t, 1, conflicts)
	relation, err := r.GetInviterRelation(ctx, child)
	require.NoError(t, err)
	require.NotNil(t, relation.Inviter)
	require.Equal(t, 1, count(relation.Inviter.ID))
	var total float64
	require.NoError(t, db.QueryRowContext(ctx, "SELECT SUM(amount)::double precision FROM user_affiliate_ledger WHERE source_user_id=$1 AND action='accrue'", child).Scan(&total))
	require.Equal(t, 10.0, total)
	var audits int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT count(*) FROM audit_logs WHERE action='affiliate.inviter.update' AND (extra->>'user_id')::bigint=$1", child).Scan(&audits))
	require.Equal(t, 6, audits)
	// Reusing a caller transaction keeps relation, counters and audit atomic.
	tx, err := c.Tx(ctx)
	require.NoError(t, err)
	prev := relation.Inviter.ID
	require.NoError(t, svc.AdminSetInviter(dbent.NewTxContext(ctx, tx), child, nil, &prev, a))
	require.NoError(t, tx.Rollback())
	relation, err = r.GetInviterRelation(ctx, child)
	require.NoError(t, err)
	require.Equal(t, prev, relation.Inviter.ID)
	// Two independently valid edits must not produce A -> B -> A.
	start = make(chan struct{})
	errs = make(chan error, 2)
	for _, pair := range [][2]int64{{a, b}, {b, a}} {
		wg.Add(1)
		go func(pair [2]int64) {
			defer wg.Done()
			<-start
			errs <- svc.AdminSetInviter(ctx, pair[0], &pair[1], nil, a)
		}(pair)
	}
	close(start)
	wg.Wait()
	close(errs)
	success, cycles := 0, 0
	for err := range errs {
		if err == nil {
			success++
		} else if errors.Is(err, service.ErrAffiliateInviterCycle) {
			cycles++
		} else {
			t.Fatal(err)
		}
	}
	require.Equal(t, 1, success)
	require.Equal(t, 1, cycles)
	t.Log("assign, replace, clear, old/new commission ownership, counts, cycles, concurrent edits, rollback and audit verified")
}
