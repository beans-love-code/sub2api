package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type gatewayAutoTransferAccountRepoStub struct {
	AccountRepository
	accounts []Account
	err      error
}

func (r *gatewayAutoTransferAccountRepoStub) ListSchedulableByGroupID(context.Context, int64) ([]Account, error) {
	if r.err != nil {
		return nil, r.err
	}
	return append([]Account(nil), r.accounts...), nil
}

func (r *gatewayAutoTransferAccountRepoStub) ListSchedulableByGroupIDAndPlatforms(context.Context, int64, []string) ([]Account, error) {
	if r.err != nil {
		return nil, r.err
	}
	return append([]Account(nil), r.accounts...), nil
}

type gatewayAutoTransferGroupRepoStub struct {
	GroupRepository
	group *Group
}

func (r *gatewayAutoTransferGroupRepoStub) GetByIDLite(context.Context, int64) (*Group, error) {
	return r.group, nil
}

func (r *gatewayAutoTransferGroupRepoStub) GetByID(context.Context, int64) (*Group, error) {
	return r.group, nil
}

type gatewayAutoTransferGatewayRepoStub struct {
	groupAutoTransferRepositoryStub
	onTransfer func()
}

func (r *gatewayAutoTransferGatewayRepoStub) TryTransfer(ctx context.Context, input GroupAutoTransferAttempt, evaluator InventorySchedulabilityEvaluator) (*GroupAutoTransferOutcome, error) {
	if r.onTransfer != nil {
		r.onTransfer()
	}
	return r.transfer, r.transferErr
}

func newGatewayAutoTransferServiceForPrecheck(accountRepo AccountRepository, group *Group) *GatewayService {
	return &GatewayService{
		accountRepo:              accountRepo,
		groupRepo:                &gatewayAutoTransferGroupRepoStub{group: group},
		groupAutoTransferService: NewGroupAutoTransferService(&groupAutoTransferRepositoryStub{}),
	}
}

func TestGatewayAutoTransferPrecheckTreatsModelRateLimitAsUnavailable(t *testing.T) {
	future := time.Now().Add(time.Hour).Format(time.RFC3339)
	accountRepo := &gatewayAutoTransferAccountRepoStub{accounts: []Account{{
		ID: 1, Platform: PlatformAnthropic, Status: StatusActive, Schedulable: true,
		Extra: map[string]any{"model_rate_limits": map[string]any{"claude-sonnet": map[string]any{
			"rate_limit_reset_at": future,
		}}},
	}}}
	svc := newGatewayAutoTransferServiceForPrecheck(accountRepo, &Group{ID: 10, Platform: PlatformAnthropic})

	groupID, ok := svc.autoTransferGroupID(context.Background(), int64Ptr(10), "claude-sonnet")

	require.True(t, ok)
	require.Equal(t, int64(10), *groupID)
}

func TestGatewayAutoTransferPrecheckFailsClosedWhenAccountReadFails(t *testing.T) {
	accountRepo := &gatewayAutoTransferAccountRepoStub{err: errors.New("database unavailable")}
	svc := newGatewayAutoTransferServiceForPrecheck(accountRepo, &Group{ID: 10, Platform: PlatformAnthropic})

	groupID, ok := svc.autoTransferGroupID(context.Background(), int64Ptr(10), "claude-sonnet")

	require.False(t, ok)
	require.Nil(t, groupID)
}

func TestOpenAIAutoTransferPrecheckTreatsModelRateLimitAsUnavailable(t *testing.T) {
	future := time.Now().Add(time.Hour).Format(time.RFC3339)
	accountRepo := &gatewayAutoTransferAccountRepoStub{accounts: []Account{{
		ID: 1, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true,
		Extra: map[string]any{"model_rate_limits": map[string]any{"gpt-5": map[string]any{
			"rate_limit_reset_at": future,
		}}},
	}}}
	svc := &OpenAIGatewayService{
		accountRepo:              accountRepo,
		groupAutoTransferService: NewGroupAutoTransferService(&groupAutoTransferRepositoryStub{}),
	}

	groupID, ok := svc.autoTransferGroupID(context.Background(), int64Ptr(10), "gpt-5")

	require.True(t, ok)
	require.Equal(t, int64(10), *groupID)
}

func TestOpenAIAutoTransferPrecheckFailsClosedWhenAccountReadFails(t *testing.T) {
	accountRepo := &gatewayAutoTransferAccountRepoStub{err: errors.New("database unavailable")}
	svc := &OpenAIGatewayService{
		accountRepo:              accountRepo,
		groupAutoTransferService: NewGroupAutoTransferService(&groupAutoTransferRepositoryStub{}),
	}

	groupID, ok := svc.autoTransferGroupID(context.Background(), int64Ptr(10), "gpt-5")

	require.False(t, ok)
	require.Nil(t, groupID)
}

func TestGatewayAutoTransferPrecheckAllowsEmptyUseGroup(t *testing.T) {
	groupID := int64(10)
	svc := newGatewayAutoTransferServiceForPrecheck(
		&gatewayAutoTransferAccountRepoStub{accounts: []Account{}},
		&Group{ID: groupID, Platform: PlatformAnthropic},
	)

	resolvedGroupID, ok := svc.autoTransferGroupID(context.Background(), &groupID, "claude-sonnet")

	require.True(t, ok)
	require.Equal(t, groupID, *resolvedGroupID)
}

func TestOpenAIAutoTransferPrecheckAllowsEmptyUseGroup(t *testing.T) {
	groupID := int64(10)
	svc := &OpenAIGatewayService{
		accountRepo:              &gatewayAutoTransferAccountRepoStub{accounts: []Account{}},
		groupAutoTransferService: NewGroupAutoTransferService(&groupAutoTransferRepositoryStub{}),
	}

	resolvedGroupID, ok := svc.autoTransferGroupID(context.Background(), &groupID, "gpt-5")

	require.True(t, ok)
	require.Equal(t, groupID, *resolvedGroupID)
}

func TestGatewaySelectionTransfersThenFreshReadsTargetAccounts(t *testing.T) {
	groupID := int64(10)
	accountRepo := &gatewayAutoTransferAccountRepoStub{}
	transferRepo := &gatewayAutoTransferGatewayRepoStub{
		groupAutoTransferRepositoryStub: groupAutoTransferRepositoryStub{
			transfer: &GroupAutoTransferOutcome{Transferred: true, TargetGroupID: groupID, AccountCount: 1},
		},
	}
	transferRepo.onTransfer = func() {
		accountRepo.accounts = []Account{{
			ID: 2, Platform: PlatformAnthropic, Status: StatusActive, Schedulable: true,
			AccountGroups: []AccountGroup{{GroupID: groupID}},
		}}
	}
	svc := &GatewayService{
		accountRepo:              accountRepo,
		groupRepo:                &gatewayAutoTransferGroupRepoStub{group: &Group{ID: groupID, Platform: PlatformAnthropic}},
		groupAutoTransferService: NewGroupAutoTransferService(transferRepo),
	}

	account, err := svc.SelectAccountForModelWithExclusions(context.Background(), &groupID, "", "claude-sonnet", nil)

	require.NoError(t, err)
	require.NotNil(t, account)
	require.Equal(t, int64(2), account.ID)
}

func TestGatewaySelectionDoesNotTransferForModelMismatch(t *testing.T) {
	groupID := int64(10)
	accountRepo := &gatewayAutoTransferAccountRepoStub{accounts: []Account{{
		ID: 1, Platform: PlatformAnthropic, Status: StatusActive, Schedulable: true,
		AccountGroups: []AccountGroup{{GroupID: groupID}},
		Credentials:   map[string]any{"model_mapping": map[string]any{"other-model": "other-model"}},
	}}}
	transferRepo := &gatewayAutoTransferGatewayRepoStub{
		groupAutoTransferRepositoryStub: groupAutoTransferRepositoryStub{
			transfer: &GroupAutoTransferOutcome{Transferred: true, TargetGroupID: groupID, AccountCount: 1},
		},
	}
	transferCalled := false
	transferRepo.onTransfer = func() { transferCalled = true }
	svc := &GatewayService{
		accountRepo:              accountRepo,
		groupRepo:                &gatewayAutoTransferGroupRepoStub{group: &Group{ID: groupID, Platform: PlatformAnthropic}},
		groupAutoTransferService: NewGroupAutoTransferService(transferRepo),
	}

	_, err := svc.SelectAccountForModelWithExclusions(context.Background(), &groupID, "", "claude-sonnet", nil)

	require.ErrorIs(t, err, ErrNoAvailableAccounts)
	require.False(t, transferCalled)
}
