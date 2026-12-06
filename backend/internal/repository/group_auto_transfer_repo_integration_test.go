//go:build integration

package repository

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func TestGroupAutoTransferRepositoryReplaceConfigBackfillsSources(t *testing.T) {
	ctx := context.Background()
	repo := NewGroupAutoTransferRepository(testEntClient(t), integrationDB)
	useIDs, standbyIDs := createAutoTransferTestGroups(t, service.PlatformOpenAI, 3)
	useID := useIDs[0]
	accountIDs := []int64{
		insertAutoTransferTestAccount(t, "auto-transfer-use", service.PlatformOpenAI, nil),
		insertAutoTransferTestAccount(t, "auto-transfer-standby-1", service.PlatformOpenAI, nil),
		insertAutoTransferTestAccount(t, "auto-transfer-standby-2", service.PlatformOpenAI, nil),
	}
	bindAutoTransferTestAccount(t, accountIDs[0], useID)
	bindAutoTransferTestAccount(t, accountIDs[1], standbyIDs[0])
	bindAutoTransferTestAccount(t, accountIDs[2], standbyIDs[1])
	cleanupAutoTransferTestData(t, append([]int64{useID}, standbyIDs...), accountIDs)

	require.NoError(t, repo.ReplaceConfig(ctx, useID, true, standbyIDs, service.DefaultGroupAutoTransferPolicy()))

	for i, accountID := range accountIDs {
		var sourceID *int64
		require.NoError(t, integrationDB.QueryRowContext(ctx,
			"SELECT source_group_id FROM accounts WHERE id = $1", accountID).Scan(&sourceID))
		want := useID
		if i > 0 {
			want = standbyIDs[i-1]
		}
		require.NotNil(t, sourceID)
		require.Equal(t, want, *sourceID)
	}

	config, err := repo.GetConfig(ctx, useID)
	require.NoError(t, err)
	require.Equal(t, useID, config.UseGroupID)
	require.True(t, config.Enabled)
	require.Len(t, config.StandbyGroups, len(standbyIDs))
}

type testInventoryEvaluator struct{}

func (testInventoryEvaluator) SchedulableAccountIDs(_ context.Context, accounts []service.Account) (map[int64]struct{}, error) {
	ids := make(map[int64]struct{})
	for _, account := range accounts {
		if account.Status == service.StatusActive && account.Schedulable {
			ids[account.ID] = struct{}{}
		}
	}
	return ids, nil
}

func TestGroupAutoTransferRepositoryTryTransferMovesOneWholeStandbyGroup(t *testing.T) {
	ctx := context.Background()
	repo := NewGroupAutoTransferRepository(testEntClient(t), integrationDB)
	useIDs, standbyIDs := createAutoTransferTestGroups(t, service.PlatformOpenAI, 3)
	useID := useIDs[0]
	standbyB, standbyC := standbyIDs[0], standbyIDs[1]
	accountA := insertAutoTransferTestAccount(t, "auto-transfer-trigger", service.PlatformOpenAI, nil)
	accountB1 := insertAutoTransferTestAccount(t, "auto-transfer-b1", service.PlatformOpenAI, nil)
	accountB2 := insertAutoTransferTestAccount(t, "auto-transfer-b2", service.PlatformOpenAI, nil)
	accountC := insertAutoTransferTestAccount(t, "auto-transfer-c", service.PlatformOpenAI, nil)
	bindAutoTransferTestAccount(t, accountA, useID)
	bindAutoTransferTestAccount(t, accountB1, standbyB)
	bindAutoTransferTestAccount(t, accountB2, standbyB)
	bindAutoTransferTestAccount(t, accountC, standbyC)
	cleanupAutoTransferTestData(t, append(useIDs, standbyIDs...), []int64{accountA, accountB1, accountB2, accountC})
	require.NoError(t, repo.ReplaceConfig(ctx, useID, true, []int64{standbyB, standbyC}, service.DefaultGroupAutoTransferPolicy()))
	_, err := integrationDB.ExecContext(ctx, "UPDATE accounts SET schedulable = FALSE WHERE id = $1", accountA)
	require.NoError(t, err)
	_, err = integrationDB.ExecContext(ctx, "UPDATE accounts SET schedulable = FALSE WHERE id = $1", accountB2)
	require.NoError(t, err)
	_, err = integrationDB.ExecContext(ctx, `
		UPDATE accounts
		SET created_at = CASE
			WHEN id = ANY($1) THEN NOW() - INTERVAL '72 hours'
			ELSE NOW()
		END
		WHERE id = ANY($2)`, pq.Array([]int64{accountB1, accountB2}), pq.Array([]int64{accountB1, accountB2, accountC}))
	require.NoError(t, err)

	outcome, err := repo.(*groupAutoTransferRepository).TryTransfer(ctx, service.GroupAutoTransferAttempt{
		UseGroupID:    useID,
		TriggerReason: service.GroupAutoTransferReasonNoSchedulableAccounts,
	}, testInventoryEvaluator{})
	require.NoError(t, err)
	require.True(t, outcome.Transferred)
	require.Equal(t, useID, outcome.TargetGroupID)
	require.Equal(t, standbyB, outcome.SourceGroupID)
	require.Equal(t, 2, outcome.AccountCount, "the oldest source group is moved in full")

	var movedCount int
	require.NoError(t, integrationDB.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM account_groups
		WHERE group_id = $1 AND account_id = ANY($2)`, useID, pq.Array([]int64{accountB1, accountB2, accountC})).Scan(&movedCount))
	require.Equal(t, outcome.AccountCount, movedCount)
	var batchCount int
	require.NoError(t, integrationDB.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM group_account_transfer_batches WHERE target_group_id = $1", useID).Scan(&batchCount))
	require.Equal(t, 1, batchCount)
	var groupEventCount int
	require.NoError(t, integrationDB.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM scheduler_outbox
		WHERE event_type = $1 AND group_id IN ($2, $3)`, service.SchedulerOutboxEventGroupChanged, useID, outcome.SourceGroupID).Scan(&groupEventCount))
	require.Equal(t, 2, groupEventCount)
}

func TestGroupAutoTransferRepositoryTryTransferArchivesOldUseGroupAccounts(t *testing.T) {
	ctx := context.Background()
	repo := NewGroupAutoTransferRepository(testEntClient(t), integrationDB)
	useIDs, standbyIDs := createAutoTransferTestGroups(t, service.PlatformOpenAI, 3)
	useID, standbyID := useIDs[0], standbyIDs[0]
	archiveID := standbyIDs[1]
	oldAccount := insertAutoTransferTestAccount(t, "auto-transfer-rotation-old", service.PlatformOpenAI, nil)
	newAccount := insertAutoTransferTestAccount(t, "auto-transfer-rotation-new", service.PlatformOpenAI, nil)
	bindAutoTransferTestAccount(t, oldAccount, useID)
	bindAutoTransferTestAccount(t, newAccount, standbyID)
	cleanupAutoTransferTestData(t, append(useIDs, standbyIDs...), []int64{oldAccount, newAccount})
	policy := service.DefaultGroupAutoTransferPolicy()
	policy.ArchiveGroupID = &archiveID
	require.NoError(t, repo.ReplaceConfig(ctx, useID, true, []int64{standbyID}, policy))
	_, err := integrationDB.ExecContext(ctx, "UPDATE accounts SET schedulable = FALSE WHERE id = $1", oldAccount)
	require.NoError(t, err)

	outcome, err := repo.(*groupAutoTransferRepository).TryTransfer(ctx, service.GroupAutoTransferAttempt{
		UseGroupID:    useID,
		TriggerReason: service.GroupAutoTransferReasonNoSchedulableAccounts,
	}, testInventoryEvaluator{})

	require.NoError(t, err)
	require.True(t, outcome.Transferred)
	require.Equal(t, standbyID, outcome.SourceGroupID)

	var oldUseBindingCount int
	require.NoError(t, integrationDB.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM account_groups
		WHERE account_id = $1 AND group_id = $2`, oldAccount, useID).Scan(&oldUseBindingCount))
	require.Zero(t, oldUseBindingCount, "old unusable batch account should leave the use group")

	var oldArchiveBindingCount int
	require.NoError(t, integrationDB.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM account_groups
		WHERE account_id = $1 AND group_id = $2`, oldAccount, archiveID).Scan(&oldArchiveBindingCount))
	require.Equal(t, 1, oldArchiveBindingCount, "old unusable batch account should move into the archive group")

	var newUseBindingCount int
	require.NoError(t, integrationDB.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM account_groups
		WHERE account_id = $1 AND group_id = $2`, newAccount, useID).Scan(&newUseBindingCount))
	require.Equal(t, 1, newUseBindingCount, "new standby account should become the only current use-group batch")

	var useGroupAccountCount int
	require.NoError(t, integrationDB.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM account_groups WHERE group_id = $1", useID).Scan(&useGroupAccountCount))
	require.Equal(t, 1, useGroupAccountCount)

	var archiveGroupAccountCount int
	require.NoError(t, integrationDB.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM account_groups WHERE group_id = $1", archiveID).Scan(&archiveGroupAccountCount))
	require.Equal(t, 1, archiveGroupAccountCount)

	var oldSourceGroupID *int64
	require.NoError(t, integrationDB.QueryRowContext(ctx,
		"SELECT source_group_id FROM accounts WHERE id = $1", oldAccount).Scan(&oldSourceGroupID))
	require.NotNil(t, oldSourceGroupID)
	require.Equal(t, useID, *oldSourceGroupID, "rotation should not erase source-group history")
}

func TestGroupAutoTransferRepositoryTryTransferSerializesConcurrentRequests(t *testing.T) {
	ctx := context.Background()
	repo := NewGroupAutoTransferRepository(testEntClient(t), integrationDB)
	useIDs, standbyIDs := createAutoTransferTestGroups(t, service.PlatformOpenAI, 2)
	useID, standbyID := useIDs[0], standbyIDs[0]
	accountA := insertAutoTransferTestAccount(t, "auto-transfer-concurrent-trigger", service.PlatformOpenAI, nil)
	accountB := insertAutoTransferTestAccount(t, "auto-transfer-concurrent-standby", service.PlatformOpenAI, nil)
	bindAutoTransferTestAccount(t, accountA, useID)
	bindAutoTransferTestAccount(t, accountB, standbyID)
	cleanupAutoTransferTestData(t, append(useIDs, standbyIDs...), []int64{accountA, accountB})
	require.NoError(t, repo.ReplaceConfig(ctx, useID, true, []int64{standbyID}, service.DefaultGroupAutoTransferPolicy()))
	_, err := integrationDB.ExecContext(ctx, "UPDATE accounts SET schedulable = FALSE WHERE id = $1", accountA)
	require.NoError(t, err)

	start := make(chan struct{})
	outcomes := make(chan *service.GroupAutoTransferOutcome, 2)
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			outcome, transferErr := repo.(*groupAutoTransferRepository).TryTransfer(ctx, service.GroupAutoTransferAttempt{
				UseGroupID:    useID,
				TriggerReason: service.GroupAutoTransferReasonNoSchedulableAccounts,
			}, testInventoryEvaluator{})
			if transferErr != nil {
				errs <- transferErr
				return
			}
			outcomes <- outcome
		}()
	}
	close(start)
	wg.Wait()
	close(outcomes)
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	transferred := 0
	for outcome := range outcomes {
		if outcome.Transferred {
			transferred++
		}
	}
	require.Equal(t, 1, transferred)
	var batchCount int
	require.NoError(t, integrationDB.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM group_account_transfer_batches WHERE target_group_id = $1", useID).Scan(&batchCount))
	require.Equal(t, 1, batchCount)
}

func TestGroupAutoTransferRepositoryLifecycleReplacesAndEndsBatches(t *testing.T) {
	ctx := context.Background()
	repo := NewGroupAutoTransferRepository(testEntClient(t), integrationDB)
	useIDs, standbyIDs := createAutoTransferTestGroups(t, service.PlatformOpenAI, 3)
	useID, standbyB, standbyC := useIDs[0], standbyIDs[0], standbyIDs[1]
	accountUse := insertAutoTransferTestAccount(t, "auto-transfer-lifecycle-use", service.PlatformOpenAI, nil)
	accountB := insertAutoTransferTestAccount(t, "auto-transfer-lifecycle-b", service.PlatformOpenAI, nil)
	accountC := insertAutoTransferTestAccount(t, "auto-transfer-lifecycle-c", service.PlatformOpenAI, nil)
	bindAutoTransferTestAccount(t, accountUse, useID)
	bindAutoTransferTestAccount(t, accountB, standbyB)
	bindAutoTransferTestAccount(t, accountC, standbyC)
	cleanupAutoTransferTestData(t, append(useIDs, standbyIDs...), []int64{accountUse, accountB, accountC})

	zeroWindow := service.GroupAutoTransferPolicy{EndConditions: []service.GroupAutoTransferEndCondition{}, TieWindowSeconds: 0}
	require.NoError(t, repo.ReplaceConfig(ctx, useID, true, []int64{standbyB, standbyC}, zeroWindow))
	_, err := integrationDB.ExecContext(ctx, `
		UPDATE accounts
		SET created_at = CASE WHEN id = $1 THEN NOW() - INTERVAL '48 hours' ELSE NOW() END,
			rate_limit_reset_at = CASE WHEN id = $2 THEN NOW() + INTERVAL '1 hour' ELSE NULL END,
			schedulable = CASE WHEN id = $2 THEN FALSE ELSE TRUE END
		WHERE id = ANY($3)`, accountB, accountUse, pq.Array([]int64{accountUse, accountB, accountC}))
	require.NoError(t, err)

	first, err := repo.(*groupAutoTransferRepository).TryTransfer(ctx, service.GroupAutoTransferAttempt{UseGroupID: useID}, testInventoryEvaluator{})
	require.NoError(t, err)
	require.True(t, first.Transferred)
	require.Equal(t, standbyB, first.SourceGroupID)

	_, err = integrationDB.ExecContext(ctx, `
		UPDATE accounts SET rate_limit_reset_at = NOW() + INTERVAL '1 hour', schedulable = FALSE
		WHERE id IN ($1, $2)`, accountUse, accountB)
	require.NoError(t, err)
	second, err := repo.(*groupAutoTransferRepository).TryTransfer(ctx, service.GroupAutoTransferAttempt{UseGroupID: useID}, testInventoryEvaluator{})
	require.NoError(t, err)
	require.True(t, second.Transferred)
	require.Equal(t, standbyC, second.SourceGroupID)

	var firstStatus, firstReason string
	var firstEndedAt *time.Time
	require.NoError(t, integrationDB.QueryRowContext(ctx, `
		SELECT lifecycle_status, end_reason, ended_at
		FROM group_account_transfer_batches WHERE id = $1`, first.BatchID).
		Scan(&firstStatus, &firstReason, &firstEndedAt))
	require.Equal(t, service.GroupAutoTransferBatchLifecycleSuperseded, firstStatus)
	require.Equal(t, service.GroupAutoTransferEndReasonReplacement, firstReason)
	require.NotNil(t, firstEndedAt)

	configuredPolicy := service.GroupAutoTransferPolicy{
		EndConditions:    []service.GroupAutoTransferEndCondition{service.GroupAutoTransferEndConditionAllRateLimited},
		TieWindowSeconds: 0,
	}
	require.NoError(t, repo.ReplaceConfig(ctx, useID, true, []int64{standbyB, standbyC}, configuredPolicy))
	_, err = integrationDB.ExecContext(ctx, `
		UPDATE accounts SET rate_limit_reset_at = NOW() + INTERVAL '1 hour', schedulable = FALSE
		WHERE id IN ($1, $2, $3)`, accountUse, accountB, accountC)
	require.NoError(t, err)
	third, err := repo.(*groupAutoTransferRepository).TryTransfer(ctx, service.GroupAutoTransferAttempt{UseGroupID: useID}, testInventoryEvaluator{})
	require.NoError(t, err)
	require.False(t, third.Transferred)
	require.Equal(t, "no_candidate", third.SkipReason)

	var secondStatus, secondReason string
	var secondEndedAt *time.Time
	require.NoError(t, integrationDB.QueryRowContext(ctx, `
		SELECT lifecycle_status, end_reason, ended_at
		FROM group_account_transfer_batches WHERE id = $1`, second.BatchID).
		Scan(&secondStatus, &secondReason, &secondEndedAt))
	require.Equal(t, service.GroupAutoTransferBatchLifecycleEnded, secondStatus)
	require.Equal(t, string(service.GroupAutoTransferEndConditionAllRateLimited), secondReason)
	require.NotNil(t, secondEndedAt)

	var batchCount int
	require.NoError(t, integrationDB.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM group_account_transfer_batches WHERE target_group_id = $1", useID).Scan(&batchCount))
	require.Equal(t, 2, batchCount)
}

func TestGroupAutoTransferRepositoryReplaceConfigRejectsStandbyAlreadyBound(t *testing.T) {
	ctx := context.Background()
	repo := NewGroupAutoTransferRepository(testEntClient(t), integrationDB)
	useIDs, standbyIDs := createAutoTransferTestGroups(t, service.PlatformOpenAI, 2)
	otherUseIDs, _ := createAutoTransferTestGroups(t, service.PlatformOpenAI, 1)
	cleanupAutoTransferTestData(t, append(append(useIDs, standbyIDs...), otherUseIDs...), nil)

	require.NoError(t, repo.ReplaceConfig(ctx, useIDs[0], true, []int64{standbyIDs[0]}, service.DefaultGroupAutoTransferPolicy()))
	err := repo.ReplaceConfig(ctx, otherUseIDs[0], true, []int64{standbyIDs[0]}, service.DefaultGroupAutoTransferPolicy())
	require.Error(t, err)
	require.Equal(t, "GROUP_AUTO_TRANSFER_STANDBY_ALREADY_BOUND", serviceErrorReason(err))
}

func TestGroupAutoTransferRepositoryKeepsUseGroupPoliciesIndependent(t *testing.T) {
	ctx := context.Background()
	repo := NewGroupAutoTransferRepository(testEntClient(t), integrationDB)
	useA, standbyA := createAutoTransferTestGroups(t, service.PlatformOpenAI, 2)
	useB, standbyB := createAutoTransferTestGroups(t, service.PlatformOpenAI, 2)
	groupIDs := append(append(append([]int64{}, useA...), standbyA...), append(useB, standbyB...)...)
	cleanupAutoTransferTestData(t, groupIDs, nil)

	require.NoError(t, repo.ReplaceConfig(ctx, useA[0], true, standbyA, service.GroupAutoTransferPolicy{
		EndConditions:    []service.GroupAutoTransferEndCondition{service.GroupAutoTransferEndConditionAllRateLimited},
		TieWindowSeconds: 3600,
	}))
	require.NoError(t, repo.ReplaceConfig(ctx, useB[0], true, standbyB, service.GroupAutoTransferPolicy{
		EndConditions:    []service.GroupAutoTransferEndCondition{service.GroupAutoTransferEndConditionAllOverloaded},
		TieWindowSeconds: 7200,
	}))

	configA, err := repo.GetConfig(ctx, useA[0])
	require.NoError(t, err)
	configB, err := repo.GetConfig(ctx, useB[0])
	require.NoError(t, err)
	require.Equal(t, []service.GroupAutoTransferEndCondition{service.GroupAutoTransferEndConditionAllRateLimited}, configA.EndConditions)
	require.Equal(t, 3600, configA.TieWindowSeconds)
	require.Equal(t, []service.GroupAutoTransferEndCondition{service.GroupAutoTransferEndConditionAllOverloaded}, configB.EndConditions)
	require.Equal(t, 7200, configB.TieWindowSeconds)
}

func TestGroupAutoTransferRepositoryReplaceConfigRejectsRoleConflict(t *testing.T) {
	tests := []struct {
		name       string
		platformA  string
		platformB  string
		wantReason string
	}{
		{
			name:       "same group",
			platformA:  service.PlatformOpenAI,
			platformB:  service.PlatformOpenAI,
			wantReason: "GROUP_AUTO_TRANSFER_GROUP_CONFLICT",
		},
		{
			name:       "cross platform",
			platformA:  service.PlatformOpenAI,
			platformB:  service.PlatformAnthropic,
			wantReason: "GROUP_AUTO_TRANSFER_PLATFORM_CONFLICT",
		},
		{
			name:       "composite",
			platformA:  service.PlatformOpenAI,
			platformB:  service.PlatformComposite,
			wantReason: "GROUP_AUTO_TRANSFER_COMPOSITE_NOT_ALLOWED",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo := NewGroupAutoTransferRepository(testEntClient(t), integrationDB)
			ids, _ := createAutoTransferTestGroups(t, tc.platformA, 1)
			otherIDs, _ := createAutoTransferTestGroups(t, tc.platformB, 1)
			cleanupAutoTransferTestData(t, append(ids, otherIDs...), nil)
			standbyID := ids[0]
			if tc.name == "same group" {
				standbyID = ids[0]
			} else if tc.name == "cross platform" || tc.name == "composite" {
				standbyID = otherIDs[0]
			}
			require.Equal(t, tc.wantReason, serviceErrorReason(repo.ReplaceConfig(context.Background(), ids[0], true, []int64{standbyID}, service.DefaultGroupAutoTransferPolicy())))
		})
	}
}

func TestGroupAutoTransferRepositoryReplaceConfigRejectsArchiveConflict(t *testing.T) {
	ctx := context.Background()
	repo := NewGroupAutoTransferRepository(testEntClient(t), integrationDB)
	useIDs, standbyIDs := createAutoTransferTestGroups(t, service.PlatformOpenAI, 3)
	useID, standbyID, archiveID := useIDs[0], standbyIDs[0], standbyIDs[1]
	otherPlatformIDs, _ := createAutoTransferTestGroups(t, service.PlatformAnthropic, 1)
	cleanupAutoTransferTestData(t, append(append(useIDs, standbyIDs...), otherPlatformIDs...), nil)

	policy := service.DefaultGroupAutoTransferPolicy()
	policy.ArchiveGroupID = &standbyID
	err := repo.ReplaceConfig(ctx, useID, true, []int64{standbyID}, policy)
	require.Equal(t, "GROUP_AUTO_TRANSFER_ARCHIVE_CONFLICT", serviceErrorReason(err))

	policy.ArchiveGroupID = &archiveID
	require.NoError(t, repo.ReplaceConfig(ctx, useID, true, []int64{standbyID}, policy))

	otherUseIDs, otherStandbyIDs := createAutoTransferTestGroups(t, service.PlatformOpenAI, 2)
	cleanupAutoTransferTestData(t, append(otherUseIDs, otherStandbyIDs...), nil)
	conflictingPolicy := service.DefaultGroupAutoTransferPolicy()
	conflictingPolicy.ArchiveGroupID = &standbyID
	err = repo.ReplaceConfig(ctx, otherUseIDs[0], true, otherStandbyIDs, conflictingPolicy)
	require.Equal(t, "GROUP_AUTO_TRANSFER_ROLE_CONFLICT", serviceErrorReason(err))

	crossPlatformArchiveID := otherPlatformIDs[0]
	conflictingPolicy.ArchiveGroupID = &crossPlatformArchiveID
	err = repo.ReplaceConfig(ctx, otherUseIDs[0], true, otherStandbyIDs, conflictingPolicy)
	require.Equal(t, "GROUP_AUTO_TRANSFER_PLATFORM_CONFLICT", serviceErrorReason(err))
}

func TestGroupAutoTransferRepositoryReplaceConfigRejectsMultipleCurrentGroups(t *testing.T) {
	ctx := context.Background()
	repo := NewGroupAutoTransferRepository(testEntClient(t), integrationDB)
	useIDs, standbyIDs := createAutoTransferTestGroups(t, service.PlatformOpenAI, 2)
	accountID := insertAutoTransferTestAccount(t, "auto-transfer-multi-group", service.PlatformOpenAI, nil)
	bindAutoTransferTestAccount(t, accountID, useIDs[0])
	bindAutoTransferTestAccount(t, accountID, standbyIDs[0])
	cleanupAutoTransferTestData(t, append(useIDs, standbyIDs...), []int64{accountID})

	err := repo.ReplaceConfig(ctx, useIDs[0], true, []int64{standbyIDs[0]}, service.DefaultGroupAutoTransferPolicy())
	require.Error(t, err)
	require.Equal(t, "GROUP_AUTO_TRANSFER_ACCOUNT_MULTI_GROUP", serviceErrorReason(err))
}

func TestGroupAutoTransferRepositoryReplaceConfigRollsBackOnSourceConflict(t *testing.T) {
	ctx := context.Background()
	repo := NewGroupAutoTransferRepository(testEntClient(t), integrationDB)
	groupIDs, standbyIDs := createAutoTransferTestGroups(t, service.PlatformOpenAI, 2)
	accountID := insertAutoTransferTestAccount(t, "auto-transfer-source-conflict", service.PlatformOpenAI, &groupIDs[0])
	bindAutoTransferTestAccount(t, accountID, standbyIDs[0])
	cleanupAutoTransferTestData(t, append(groupIDs, standbyIDs...), []int64{accountID})

	err := repo.ReplaceConfig(ctx, groupIDs[0], true, []int64{standbyIDs[0]}, service.DefaultGroupAutoTransferPolicy())
	require.Error(t, err)
	require.Equal(t, "GROUP_AUTO_TRANSFER_SOURCE_CONFLICT", serviceErrorReason(err))

	var bindingCount int
	require.NoError(t, integrationDB.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM group_auto_transfer_bindings WHERE use_group_id = $1", groupIDs[0]).Scan(&bindingCount))
	require.Zero(t, bindingCount, "failed configuration must roll back binding writes")
}

func TestGroupRepositoryDeleteCascadeRejectsAutoTransferReferences(t *testing.T) {
	groupIDs, _ := createAutoTransferTestGroups(t, service.PlatformOpenAI, 1)
	accountID := insertAutoTransferTestAccount(t, "auto-transfer-delete-reference", service.PlatformOpenAI, &groupIDs[0])
	bindAutoTransferTestAccount(t, accountID, groupIDs[0])
	cleanupAutoTransferTestData(t, groupIDs, []int64{accountID})

	repo := newGroupRepositoryWithSQL(testEntClient(t), integrationDB)
	_, err := repo.DeleteCascade(context.Background(), groupIDs[0])
	require.ErrorIs(t, err, service.ErrGroupAutoTransferGroupReferenced)
}

func createAutoTransferTestGroups(t *testing.T, platform string, count int) ([]int64, []int64) {
	t.Helper()
	ids := make([]int64, 0, count)
	for i := 0; i < count; i++ {
		var id int64
		require.NoError(t, integrationDB.QueryRow(
			"INSERT INTO groups (name, platform, status, subscription_type) VALUES ($1, $2, 'active', 'standard') RETURNING id",
			fmt.Sprintf("auto-transfer-%d-%d", time.Now().UnixNano(), i), platform,
		).Scan(&id))
		ids = append(ids, id)
	}
	if len(ids) < 2 {
		return ids, ids[:0]
	}
	return []int64{ids[0]}, ids[1:]
}

func insertAutoTransferTestAccount(t *testing.T, name, platform string, sourceID *int64) int64 {
	t.Helper()
	var id int64
	require.NoError(t, integrationDB.QueryRow(
		`INSERT INTO accounts (name, platform, type, status, schedulable, source_group_id)
		 VALUES ($1, $2, 'oauth', 'active', TRUE, $3) RETURNING id`,
		name, platform, sourceID,
	).Scan(&id))
	return id
}

func bindAutoTransferTestAccount(t *testing.T, accountID, groupID int64) {
	t.Helper()
	_, err := integrationDB.Exec(
		"INSERT INTO account_groups (account_id, group_id, priority, created_at) VALUES ($1, $2, 50, NOW())",
		accountID, groupID,
	)
	require.NoError(t, err)
}

func cleanupAutoTransferTestData(t *testing.T, groupIDs, accountIDs []int64) {
	t.Helper()
	t.Cleanup(func() {
		ctx := context.Background()
		if len(groupIDs) > 0 || len(accountIDs) > 0 {
			_, _ = integrationDB.ExecContext(ctx, "DELETE FROM scheduler_outbox WHERE group_id = ANY($1) OR account_id = ANY($2)", pq.Array(groupIDs), pq.Array(accountIDs))
		}
		if len(groupIDs) > 0 {
			_, _ = integrationDB.ExecContext(ctx, "DELETE FROM group_auto_transfer_bindings WHERE use_group_id = ANY($1) OR standby_group_id = ANY($1)", pq.Array(groupIDs))
			_, _ = integrationDB.ExecContext(ctx, "DELETE FROM group_auto_transfer_policies WHERE use_group_id = ANY($1)", pq.Array(groupIDs))
			_, _ = integrationDB.ExecContext(ctx, `
				DELETE FROM group_account_transfer_items
				WHERE batch_id IN (
					SELECT id FROM group_account_transfer_batches
					WHERE source_group_id = ANY($1) OR target_group_id = ANY($1)
				)`, pq.Array(groupIDs))
			_, _ = integrationDB.ExecContext(ctx, "DELETE FROM group_account_transfer_batches WHERE source_group_id = ANY($1) OR target_group_id = ANY($1)", pq.Array(groupIDs))
		}
		if len(accountIDs) > 0 {
			_, _ = integrationDB.ExecContext(ctx, "DELETE FROM account_groups WHERE account_id = ANY($1)", pq.Array(accountIDs))
			_, _ = integrationDB.ExecContext(ctx, "DELETE FROM accounts WHERE id = ANY($1)", pq.Array(accountIDs))
		}
		if len(groupIDs) > 0 {
			_, _ = integrationDB.ExecContext(ctx, "DELETE FROM groups WHERE id = ANY($1)", pq.Array(groupIDs))
		}
	})
}

func serviceErrorReason(err error) string {
	if err == nil {
		return ""
	}
	return infraerrors.Reason(err)
}
