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

func TestAffiliateCustomersPostgres(t *testing.T) {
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
	makeUser := func(label string) int64 {
		u, err := c.User.Create().SetEmail(fmt.Sprintf("customers-%s-%d@example.test", label, time.Now().UnixNano())).SetPasswordHash("test-only").Save(ctx)
		require.NoError(t, err)
		return u.ID
	}
	a, b, old, first, second, free := makeUser("a"), makeUser("b"), makeUser("old"), makeUser("first"), makeUser("second"), makeUser("free")
	require.NoError(t, svc.AdminSetAgent(ctx, a, true, 5))
	require.NoError(t, svc.AdminSetAgent(ctx, b, true, 10))
	require.NoError(t, svc.AdminSetInviter(ctx, old, &a, nil, a))
	result, err := svc.AdminAddAgentCustomers(ctx, a, []int64{first, second, first}, a)
	require.NoError(t, err)
	require.Equal(t, 2, result.Added)
	items, total, err := svc.AdminListAgentCustomers(ctx, a, 1, 20, "")
	require.NoError(t, err)
	require.EqualValues(t, 3, total)
	require.Len(t, items, 3)
	relationRepo := repo.(service.AffiliateInviterRepository)
	for _, id := range []int64{old, first, second} {
		relation, err := relationRepo.GetInviterRelation(ctx, id)
		require.NoError(t, err)
		require.Equal(t, a, relation.Inviter.ID)
		amount, err := svc.AccrueInviteRebate(ctx, id, 20)
		require.NoError(t, err)
		require.Equal(t, 1.0, amount)
	}
	summary, err := repo.EnsureUserAffiliate(ctx, a)
	require.NoError(t, err)
	require.Equal(t, 3, summary.AffCount)
	require.Equal(t, 3.0, summary.AffQuota)
	result, err = svc.AdminAddAgentCustomers(ctx, a, []int64{old, first, second}, a)
	require.NoError(t, err)
	require.Zero(t, result.Added)
	require.Equal(t, 3, result.AlreadyBound)
	// A conflict anywhere rolls back every earlier binding and audit in the batch.
	_, err = svc.AdminAddAgentCustomers(ctx, b, []int64{free, first}, a)
	require.ErrorIs(t, err, service.ErrAffiliateCustomerAlreadyBound)
	relation, err := relationRepo.GetInviterRelation(ctx, free)
	require.NoError(t, err)
	require.Nil(t, relation.Inviter)
	var audits int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT count(*) FROM audit_logs WHERE action='affiliate.inviter.update' AND (extra->>'user_id')::bigint=$1", free).Scan(&audits))
	require.Zero(t, audits)
	_, err = svc.AdminAddAgentCustomers(ctx, a, []int64{free, 999999999999}, a)
	require.ErrorIs(t, err, service.ErrUserNotFound)
	relation, err = relationRepo.GetInviterRelation(ctx, free)
	require.NoError(t, err)
	require.Nil(t, relation.Inviter)
	_, err = svc.AdminAddAgentCustomers(ctx, a, []int64{a}, a)
	require.ErrorIs(t, err, service.ErrAffiliateInviterCycle)
	// Keeping the single-inviter graph prevents reverse and indirect cycles.
	require.NoError(t, svc.AdminSetAgent(ctx, first, true, 5))
	_, err = svc.AdminAddAgentCustomers(ctx, first, []int64{a}, a)
	require.ErrorIs(t, err, service.ErrAffiliateInviterCycle)
	items, total, err = svc.AdminListAgentCustomers(ctx, a, 2, 1, "")
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.EqualValues(t, 3, total)
	items, total, err = svc.AdminListAgentCustomers(ctx, a, 1, 20, fmt.Sprint(old))
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.EqualValues(t, 1, total)
	require.Equal(t, old, items[0].ID)
	// Two agents racing for the same customer cannot both claim it.
	start := make(chan struct{})
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for _, agent := range []int64{a, b} {
		wg.Add(1)
		go func(agent int64) {
			defer wg.Done()
			<-start
			_, err := svc.AdminAddAgentCustomers(ctx, agent, []int64{free}, a)
			errs <- err
		}(agent)
	}
	close(start)
	wg.Wait()
	close(errs)
	success, conflict := 0, 0
	for err := range errs {
		if err == nil {
			success++
		} else if errors.Is(err, service.ErrAffiliateCustomerAlreadyBound) {
			conflict++
		} else {
			t.Fatal(err)
		}
	}
	require.Equal(t, 1, success)
	require.Equal(t, 1, conflict)
	// Removing one customer keeps other bindings and historical earnings intact.
	require.NoError(t, svc.AdminSetInviter(ctx, first, nil, &a, a))
	summary, err = repo.EnsureUserAffiliate(ctx, a)
	require.NoError(t, err)
	require.Equal(t, 3.0, summary.AffQuota)
	relation, err = relationRepo.GetInviterRelation(ctx, old)
	require.NoError(t, err)
	require.Equal(t, a, relation.Inviter.ID)
	require.NoError(t, svc.AdminSetAgent(ctx, a, false, 5))
	_, err = svc.AdminAddAgentCustomers(ctx, a, []int64{first}, a)
	require.ErrorIs(t, err, service.ErrAgentAccessDenied)
	t.Log("multiple customer additions preserve old customers; commission ownership, dedupe, batch rollback, pagination, cycles, concurrency and removal verified")
}
