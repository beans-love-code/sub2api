//go:build unit

package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

type inviterServiceRepoStub struct {
	AffiliateRepository
	calls             int
	userID            int64
	newID, expectedID *int64
	err               error
}

func (r *inviterServiceRepoStub) GetInviterRelation(context.Context, int64) (*AffiliateInviterRelation, error) {
	return nil, r.err
}
func (r *inviterServiceRepoStub) ReplaceInviter(_ context.Context, userID int64, newID, expectedID *int64, _ int64) error {
	r.calls++
	r.userID = userID
	r.newID = newID
	r.expectedID = expectedID
	return r.err
}

func TestAdminSetInviterValidationAndConflict(t *testing.T) {
	ctx := context.Background()
	r := &inviterServiceRepoStub{}
	s := NewAffiliateService(r, nil, nil, nil)
	self, zero, negative, newID := int64(10), int64(0), int64(-1), int64(11)
	for _, id := range []*int64{&self, &zero, &negative} {
		require.Error(t, s.AdminSetInviter(ctx, 10, id, nil, 1))
	}
	require.Error(t, s.AdminSetInviter(ctx, 10, &newID, &zero, 1))
	require.Zero(t, r.calls)
	r.err = ErrAffiliateInviterChanged
	require.ErrorIs(t, s.AdminSetInviter(ctx, 10, &newID, &self, 1), ErrAffiliateInviterChanged)
	require.Equal(t, int64(10), r.userID)
	require.Equal(t, &newID, r.newID)
	require.Equal(t, &self, r.expectedID)
	r.err = nil
	require.NoError(t, s.AdminSetInviter(ctx, 10, nil, &newID, 1))
	require.Nil(t, r.newID)
}
