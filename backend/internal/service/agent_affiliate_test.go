//go:build unit

package service

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type agentAffiliateAccrual struct {
	inviterID   int64
	inviteeID   int64
	amount      float64
	freezeHours int
	orderID     *int64
}

type agentAffiliateRepoStub struct {
	AffiliateRepository
	profiles map[int64]*AffiliateSummary
	policies map[int64]*AgentPolicy
	accruals []agentAffiliateAccrual
}

func (r *agentAffiliateRepoStub) EnsureUserAffiliate(_ context.Context, userID int64) (*AffiliateSummary, error) {
	if profile := r.profiles[userID]; profile != nil {
		copy := *profile
		return &copy, nil
	}
	profile := &AffiliateSummary{UserID: userID, AffCode: "USER"}
	r.profiles[userID] = profile
	return profile, nil
}

func (r *agentAffiliateRepoStub) GetAffiliateByCode(_ context.Context, code string) (*AffiliateSummary, error) {
	for _, profile := range r.profiles {
		if profile.AffCode == code {
			copy := *profile
			return &copy, nil
		}
	}
	return nil, ErrAffiliateProfileNotFound
}

func (r *agentAffiliateRepoStub) BindInviter(_ context.Context, userID, inviterID int64) (bool, error) {
	profile := r.profiles[userID]
	id := inviterID
	profile.InviterID = &id
	return true, nil
}

func (r *agentAffiliateRepoStub) AccrueQuota(_ context.Context, inviterID, inviteeID int64, amount float64, freezeHours int, orderID *int64) (bool, error) {
	r.accruals = append(r.accruals, agentAffiliateAccrual{inviterID, inviteeID, amount, freezeHours, orderID})
	return true, nil
}

func (r *agentAffiliateRepoStub) GetAgentPolicy(_ context.Context, userID int64) (*AgentPolicy, error) {
	if policy := r.policies[userID]; policy != nil {
		copy := *policy
		return &copy, nil
	}
	return &AgentPolicy{UserID: userID, RebateRatePercent: 5}, nil
}

func (r *agentAffiliateRepoStub) SetAgentPolicy(_ context.Context, userID int64, enabled bool, rate float64) error {
	r.policies[userID] = &AgentPolicy{UserID: userID, Enabled: enabled, RebateRatePercent: rate}
	return nil
}

func (r *agentAffiliateRepoStub) ListAgents(context.Context) ([]AgentPolicy, error) { return nil, nil }

func (r *agentAffiliateRepoStub) ThawFrozenQuota(context.Context, int64) (float64, error) {
	return 0, nil
}

func (r *agentAffiliateRepoStub) ListInvitees(_ context.Context, inviterID int64, _ int) ([]AffiliateInvitee, error) {
	var invitees []AffiliateInvitee
	for _, profile := range r.profiles {
		if profile.InviterID != nil && *profile.InviterID == inviterID {
			invitees = append(invitees, AffiliateInvitee{UserID: profile.UserID, CustomerRebateRatePercent: profile.CustomerRebateRatePercent})
		}
	}
	return invitees, nil
}

func (r *agentAffiliateRepoStub) TransferQuotaToBalance(_ context.Context, userID int64) (float64, float64, error) {
	profile := r.profiles[userID]
	amount := profile.AffQuota
	profile.AffQuota = 0
	return amount, amount, nil
}

type affiliateCoexistSettings struct {
	SettingRepository
	values map[string]string
}

func (r affiliateCoexistSettings) GetValue(_ context.Context, key string) (string, error) {
	return r.values[key], nil
}

func TestOrdinaryAndAgentAffiliatesShareLinksWithIndependentRates(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := &agentAffiliateRepoStub{
		profiles: map[int64]*AffiliateSummary{
			1: {UserID: 1, AffCode: "ORDINARY", AffQuota: 1.5},
			2: {UserID: 2, AffCode: "AGENT", AffRebateRatePercent: ptrFloat64(99), AffQuota: 2},
			3: {UserID: 3, AffCode: "SPECIAL", AffRebateRatePercent: ptrFloat64(4)},
			4: {UserID: 4, CustomerRebateRatePercent: ptrFloat64(97)},
			5: {UserID: 5, CustomerRebateRatePercent: ptrFloat64(8)},
			6: {UserID: 6},
			7: {UserID: 7},
		},
		policies: map[int64]*AgentPolicy{2: {UserID: 2, Enabled: true, RebateRatePercent: 5}},
	}
	settings := affiliateCoexistSettings{values: map[string]string{
		SettingKeyAffiliateEnabled:    "true",
		SettingKeyAffiliateRebateRate: "3",
	}}
	svc := NewAffiliateService(repo, &SettingService{settingRepo: settings}, nil, nil)
	cases := []struct {
		inviter, invitee     int64
		link                 string
		inviterRate, ownRate float64
	}{
		{inviter: 1, invitee: 4, link: "ORDINARY", inviterRate: 3, ownRate: 3},
		{inviter: 2, invitee: 5, link: "AGENT", inviterRate: 5, ownRate: 8},
		{inviter: 2, invitee: 6, link: "AGENT", inviterRate: 5, ownRate: 5},
		{inviter: 3, invitee: 7, link: "SPECIAL", inviterRate: 4, ownRate: 4},
	}
	for _, test := range cases {
		require.NoError(t, svc.BindInviterByCode(ctx, test.invitee, test.link))
	}
	require.NoError(t, svc.BindInviterByCode(ctx, 4, "AGENT"))
	require.Equal(t, int64(1), *repo.profiles[4].InviterID)
	for _, test := range cases {
		detail, err := svc.GetAffiliateDetail(ctx, test.inviter)
		require.NoError(t, err)
		require.Equal(t, test.link, detail.AffCode)
		require.Equal(t, test.inviter == 2, detail.AgentEnabled)
		require.Equal(t, test.inviterRate, detail.EffectiveRebateRatePercent)
		rates := make(map[int64]float64)
		for _, customer := range detail.Invitees {
			rates[customer.UserID] = customer.EffectiveRebateRatePercent
		}
		require.Contains(t, rates, test.invitee)
		require.Equal(t, test.ownRate, rates[test.invitee])
		earned, err := svc.AccrueInviteRebate(ctx, test.invitee, 100)
		require.NoError(t, err)
		require.Equal(t, test.ownRate, earned)
	}
	require.Len(t, repo.accruals, 4)
	for i, test := range cases {
		require.Equal(t, test.inviter, repo.accruals[i].inviterID)
	}
	for userID, quota := range map[int64]float64{1: 1.5, 2: 2} {
		transferred, balance, err := svc.TransferAffiliateQuota(ctx, userID)
		require.NoError(t, err)
		require.Equal(t, quota, transferred)
		require.Equal(t, quota, balance)
	}
	require.ErrorIs(t, svc.RequireAgent(ctx, 1), ErrAgentAccessDenied)

	settings.values[SettingKeyAffiliateEnabled] = "false"
	_, err := svc.GetAffiliateDetail(ctx, 1)
	require.ErrorIs(t, err, ErrAgentAccessDenied)
	_, err = svc.GetAffiliateDetail(ctx, 2)
	require.NoError(t, err)
	earned, err := svc.AccrueInviteRebate(ctx, 4, 100)
	require.NoError(t, err)
	require.Zero(t, earned)
	earned, err = svc.AccrueInviteRebate(ctx, 5, 100)
	require.NoError(t, err)
	require.Equal(t, 8.0, earned)
}

func (r *agentAffiliateRepoStub) GetAffiliateUserOverview(_ context.Context, userID int64) (*AffiliateUserOverview, error) {
	profile := r.profiles[userID]
	result := &AffiliateUserOverview{UserID: userID}
	if profile != nil && profile.AffRebateRatePercent != nil {
		result.RebateRatePercent = *profile.AffRebateRatePercent
		result.RebateRateCustom = true
	}
	return result, nil
}

func TestAgentRedeemRebateUsesManagementRateWithGlobalDisabled(t *testing.T) {
	for _, legacyRate := range []*float64{nil, ptrFloat64(20)} {
		t.Run(fmt.Sprint(legacyRate), func(t *testing.T) {
			inviter := int64(41)
			repo := &agentAffiliateRepoStub{
				profiles: map[int64]*AffiliateSummary{41: {UserID: 41, AffRebateRatePercent: legacyRate}, 42: {UserID: 42, InviterID: &inviter}},
				policies: map[int64]*AgentPolicy{41: {UserID: 41, Enabled: true, RebateRatePercent: 10}},
			}
			aff := NewAffiliateService(repo, nil, nil, nil)
			redeem := &RedeemService{affiliateService: aff}
			ctx := context.Background()
			require.False(t, aff.IsEnabled(ctx))
			redeem.tryAccrueAffiliateRebateForRedeem(ctx, 42, 20)
			require.Len(t, repo.accruals, 1)
			require.Equal(t, 2.0, repo.accruals[0].amount)
			overview, err := aff.AdminGetUserOverview(ctx, 41)
			require.NoError(t, err)
			require.Equal(t, 10.0, overview.RebateRatePercent)
			require.True(t, overview.RebateRateCustom)
			require.NoError(t, aff.AdminSetAgent(ctx, 41, true, 5))
			redeem.tryAccrueAffiliateRebateForRedeem(ctx, 42, 50)
			require.Equal(t, 2.5, repo.accruals[1].amount)
			overview, err = aff.AdminGetUserOverview(ctx, 41)
			require.NoError(t, err)
			require.Equal(t, 5.0, overview.RebateRatePercent)
			// A zero rate, disabled agent and payment-owned redemption cannot accrue.
			require.NoError(t, aff.AdminSetAgent(ctx, 41, true, 0))
			redeem.tryAccrueAffiliateRebateForRedeem(ctx, 42, 100)
			require.NoError(t, aff.AdminSetAgent(ctx, 41, false, 5))
			redeem.tryAccrueAffiliateRebateForRedeem(ctx, 42, 100)
			require.NoError(t, aff.AdminSetAgent(ctx, 41, true, 5))
			redeem.tryAccrueAffiliateRebateForRedeem(context.WithValue(ctx, ctxKeySkipRedeemAffiliate{}, true), 42, 100)
			require.Len(t, repo.accruals, 2)
		})
	}
}

func TestAgentReferralWorksWhenGlobalAffiliateIsDisabled(t *testing.T) {
	t.Parallel()
	inviterID, inviteeID := int64(41), int64(42)
	orderID := int64(9001)
	invitee := &AffiliateSummary{UserID: inviteeID, AffCode: "CUSTOMER", CreatedAt: time.Now().UTC()}
	inviter := &AffiliateSummary{UserID: inviterID, AffCode: "AGENT41"}
	repo := &agentAffiliateRepoStub{
		profiles: map[int64]*AffiliateSummary{inviterID: inviter, inviteeID: invitee},
		policies: map[int64]*AgentPolicy{inviterID: {UserID: inviterID, Enabled: true, RebateRatePercent: 5}},
	}
	svc := NewAffiliateService(repo, nil, nil, nil) // global affiliate defaults off

	require.NoError(t, svc.BindInviterByCode(context.Background(), inviteeID, inviter.AffCode))
	earned, err := svc.AccrueInviteRebateForOrder(context.Background(), inviteeID, 100, &orderID)
	require.NoError(t, err)
	require.InDelta(t, 5, earned, 1e-9)
	require.Len(t, repo.accruals, 1)
	require.Equal(t, inviterID, repo.accruals[0].inviterID)
	require.Equal(t, inviteeID, repo.accruals[0].inviteeID)
	require.InDelta(t, 5, repo.accruals[0].amount, 1e-9)
	require.Equal(t, &orderID, repo.accruals[0].orderID)
}

func TestNonAgentGetsNoCommissionWhenGlobalAffiliateIsDisabled(t *testing.T) {
	t.Parallel()
	inviterID, inviteeID := int64(51), int64(52)
	repo := &agentAffiliateRepoStub{
		profiles: map[int64]*AffiliateSummary{
			inviterID: {UserID: inviterID, AffCode: "AGENT51"},
			inviteeID: {UserID: inviteeID, AffCode: "CUSTOMER52", InviterID: &inviterID},
		},
		policies: map[int64]*AgentPolicy{inviterID: {UserID: inviterID, Enabled: false, RebateRatePercent: 5}},
	}
	svc := NewAffiliateService(repo, nil, nil, nil)

	earned, err := svc.AccrueInviteRebateForOrder(context.Background(), inviteeID, 100, nil)
	require.NoError(t, err)
	require.Zero(t, earned)
	require.Empty(t, repo.accruals)
}

func TestNonAgentCannotReadAgentCenterOrTransferQuota(t *testing.T) {
	t.Parallel()
	repo := &agentAffiliateRepoStub{profiles: map[int64]*AffiliateSummary{}, policies: map[int64]*AgentPolicy{}}
	svc := NewAffiliateService(repo, nil, nil, nil)
	_, err := svc.GetAffiliateDetail(context.Background(), 53)
	require.ErrorIs(t, err, ErrAgentAccessDenied)
	transferred, balance, err := svc.TransferAffiliateQuota(context.Background(), 53)
	require.ErrorIs(t, err, ErrAgentAccessDenied)
	require.Zero(t, transferred)
	require.Zero(t, balance)
}

func TestAgentDisabledStopsNewAgentCommission(t *testing.T) {
	t.Parallel()
	inviterID := int64(61)
	repo := &agentAffiliateRepoStub{
		profiles: map[int64]*AffiliateSummary{61: {UserID: 61}, 62: {UserID: 62, InviterID: &inviterID}},
		policies: map[int64]*AgentPolicy{61: {UserID: 61, Enabled: true, RebateRatePercent: 5}},
	}
	svc := NewAffiliateService(repo, nil, nil, nil)
	require.NoError(t, svc.AdminSetAgent(context.Background(), 61, false, 5))
	earned, err := svc.AccrueInviteRebateForOrder(context.Background(), 62, 100, nil)
	require.NoError(t, err)
	require.Zero(t, earned)
	require.Empty(t, repo.accruals)
	require.ErrorIs(t, svc.RequireAgent(context.Background(), 61), ErrAgentAccessDenied)
}
