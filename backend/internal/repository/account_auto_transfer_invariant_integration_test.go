//go:build integration

package repository

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestAccountAutoTransferSourceInvariant(t *testing.T) {
	ctx := context.Background()
	client := testEntClient(t)
	repo := newAccountRepositoryWithSQL(client, integrationDB, nil)
	suffix := time.Now().UnixNano()

	useGroup, err := client.Group.Create().
		SetName(fmt.Sprintf("auto-invariant-use-%d", suffix)).
		SetPlatform(service.PlatformOpenAI).
		Save(ctx)
	require.NoError(t, err)
	standbyGroup, err := client.Group.Create().
		SetName(fmt.Sprintf("auto-invariant-standby-%d", suffix)).
		SetPlatform(service.PlatformOpenAI).
		Save(ctx)
	require.NoError(t, err)
	_, err = integrationDB.ExecContext(ctx, `
		INSERT INTO group_auto_transfer_bindings (use_group_id, standby_group_id, enabled)
		VALUES ($1, $2, TRUE)`, useGroup.ID, standbyGroup.ID)
	require.NoError(t, err)

	account := &service.Account{
		Name:        fmt.Sprintf("auto-invariant-account-%d", suffix),
		Platform:    service.PlatformOpenAI,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Schedulable: true,
		Credentials: map[string]any{"api_key": "secret"},
		Extra:       map[string]any{},
	}
	require.NoError(t, repo.CreateWithAccountGroups(ctx, account, []service.AccountGroup{{GroupID: standbyGroup.ID, Priority: 1}}))
	t.Cleanup(func() {
		_, _ = integrationDB.ExecContext(ctx, "DELETE FROM scheduler_outbox WHERE account_id = $1", account.ID)
		_, _ = integrationDB.ExecContext(ctx, "DELETE FROM account_groups WHERE account_id = $1", account.ID)
		_, _ = integrationDB.ExecContext(ctx, "DELETE FROM accounts WHERE id = $1", account.ID)
		_, _ = integrationDB.ExecContext(ctx, "DELETE FROM group_auto_transfer_bindings WHERE use_group_id = $1", useGroup.ID)
		_, _ = integrationDB.ExecContext(ctx, "DELETE FROM groups WHERE id = $1 OR id = $2", useGroup.ID, standbyGroup.ID)
	})

	var sourceGroupID int64
	require.NoError(t, integrationDB.QueryRowContext(ctx, "SELECT source_group_id FROM accounts WHERE id = $1", account.ID).Scan(&sourceGroupID))
	require.Equal(t, standbyGroup.ID, sourceGroupID)

	require.NoError(t, repo.BindGroups(ctx, account.ID, []int64{useGroup.ID}))
	var currentGroupID int64
	require.NoError(t, integrationDB.QueryRowContext(ctx, "SELECT group_id FROM account_groups WHERE account_id = $1", account.ID).Scan(&currentGroupID))
	require.Equal(t, useGroup.ID, currentGroupID)
	require.NoError(t, integrationDB.QueryRowContext(ctx, "SELECT source_group_id FROM accounts WHERE id = $1", account.ID).Scan(&sourceGroupID))
	require.Equal(t, standbyGroup.ID, sourceGroupID)

	err = repo.BindGroups(ctx, account.ID, []int64{standbyGroup.ID})
	require.ErrorIs(t, err, service.ErrGroupAutoTransferSourceConflict)
	require.NoError(t, integrationDB.QueryRowContext(ctx, "SELECT group_id FROM account_groups WHERE account_id = $1", account.ID).Scan(&currentGroupID))
	require.Equal(t, useGroup.ID, currentGroupID)
}
