package service

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBaiduNetdiskServiceSetRemoteRootNormalizesAndPersists(t *testing.T) {
	repository := newBaiduProfileTestRepository(time.Now())
	svc := NewBaiduNetdiskService(repository, nil, nil)

	err := svc.SetRemoteRoot(context.Background(), 7, `\apps\sub2api\new`)

	require.NoError(t, err)
	require.Equal(t, 1, repository.remoteRootCalls)
	require.Equal(t, "/apps/sub2api/new", repository.remoteRoot)
}

func TestBaiduNetdiskServiceSetRemoteRootRejectsTraversalBeforeRepository(t *testing.T) {
	repository := newBaiduProfileTestRepository(time.Now())
	svc := NewBaiduNetdiskService(repository, nil, nil)

	err := svc.SetRemoteRoot(context.Background(), 7, "/apps/../outside")

	require.Error(t, err)
	require.Contains(t, err.Error(), "under /apps/")
	require.Zero(t, repository.remoteRootCalls)
}

func TestBaiduNetdiskServiceUpdateAccountConfigEncryptsSecretAndNormalizesValues(t *testing.T) {
	repository := newBaiduProfileTestRepository(time.Now())
	repository.account.Status = BaiduNetdiskStatusAuthorized
	cipher := &baiduServiceCipher{decryptValues: map[string]string{}}
	svc := NewBaiduNetdiskService(repository, nil, cipher)

	account, err := svc.UpdateAccountConfig(context.Background(), 7, BaiduNetdiskAccountConfigInput{
		Name:              "主账号",
		AppKey:            "app-key",
		SecretKey:         "secret-key",
		RedirectURI:       "oob",
		AccountTypeMode:   BaiduNetdiskAccountTypeModeAuto,
		RemoteRoot:        `\apps\sub2api\logs`,
		UploadConcurrency: 8,
		PartSizeBytes:     8 << 20,
	})

	require.NoError(t, err)
	require.Equal(t, "encrypted:secret-key", repository.configSecretCiphertext)
	require.Equal(t, "/apps/sub2api/logs", repository.configUpdate.RemoteRoot)
	require.Equal(t, 8, repository.configUpdate.UploadConcurrency)
	require.Equal(t, int64(8<<20), repository.configUpdate.PartSizeBytes)
	require.Equal(t, int64(7), account.ID)
}

func TestBaiduNetdiskServiceUpdateAccountConfigKeepsSecretWhenBlank(t *testing.T) {
	repository := newBaiduProfileTestRepository(time.Now())
	repository.account.Status = BaiduNetdiskStatusAuthorized
	svc := NewBaiduNetdiskService(repository, nil, &baiduServiceCipher{})

	_, err := svc.UpdateAccountConfig(context.Background(), 7, BaiduNetdiskAccountConfigInput{
		Name:              "主账号",
		AppKey:            "app-key",
		RedirectURI:       "oob",
		AccountTypeMode:   BaiduNetdiskAccountTypeModeAuto,
		RemoteRoot:        "/apps/sub2api",
		UploadConcurrency: 4,
		PartSizeBytes:     4 << 20,
	})

	require.NoError(t, err)
	require.Nil(t, repository.configSecretCiphertextPtr)
}

func TestBaiduNetdiskServiceUpdateAccountConfigRejectsStaleVersion(t *testing.T) {
	repository := newBaiduProfileTestRepository(time.Now())
	conflict := false
	repository.configUpdateResult = &conflict
	svc := NewBaiduNetdiskService(repository, nil, &baiduServiceCipher{})

	_, err := svc.UpdateAccountConfig(context.Background(), 7, BaiduNetdiskAccountConfigInput{
		Name:              "主账号",
		AppKey:            "app-key",
		RedirectURI:       "oob",
		RemoteRoot:        "/apps/sub2api",
		UploadConcurrency: 4,
		PartSizeBytes:     4 << 20,
		Version:           3,
	})

	require.ErrorIs(t, err, ErrBaiduNetdiskAccountVersionConflict)
}

func TestBaiduNetdiskServiceBeginAuthorizationUsesBoundAccountClient(t *testing.T) {
	repository := newBaiduProfileTestRepository(time.Now())
	repository.account.AppKey = "account-app"
	repository.account.RedirectURI = "https://account.example/callback"
	repository.account.SecretKeyCiphertext = "encrypted-account-secret"
	client := &baiduServiceOAuthClient{}
	factory := &baiduServiceOAuthClientFactory{client: client}
	svc := NewBaiduNetdiskServiceWithFactory(repository, factory, &baiduServiceCipher{decryptValues: map[string]string{"encrypted-account-secret": "account-secret"}})

	start, err := svc.BeginAuthorization(context.Background(), 42, 7)

	require.NoError(t, err)
	require.Equal(t, "account-app", factory.config.AppKey)
	require.Equal(t, "account-secret", factory.config.SecretKey)
	require.Equal(t, "https://account.example/callback", factory.config.RedirectURI)
	require.Equal(t, int64(7), *repository.createdAuthSession.AccountID)
	require.NotEmpty(t, start.State)
}

func TestBaiduNetdiskServiceBeginAuthorizationRejectsUnsavedOrIncompleteAccount(t *testing.T) {
	repository := newBaiduProfileTestRepository(time.Now())
	factory := &baiduServiceOAuthClientFactory{client: &baiduServiceOAuthClient{}}
	svc := NewBaiduNetdiskServiceWithFactory(repository, factory, &baiduServiceCipher{})

	_, err := svc.BeginAuthorization(context.Background(), 42, 0)
	require.ErrorContains(t, err, "saved before authorization")
	_, err = svc.BeginAuthorization(context.Background(), 42, 7)
	require.ErrorContains(t, err, "configuration is incomplete")
	require.Zero(t, repository.authSessionCreateCalls)
}

func TestBaiduNetdiskServiceCompleteAuthorizationUsesSessionAccountClient(t *testing.T) {
	repository := newBaiduProfileTestRepository(time.Now())
	accountID := int64(7)
	repository.adminSession = BaiduNetdiskAuthSession{AdminID: 42, AccountID: &accountID}
	repository.account.AppKey = "session-app"
	repository.account.RedirectURI = "oob"
	repository.account.SecretKeyCiphertext = "session-secret-cipher"
	client := &baiduServiceOAuthClient{
		exchangeResult: BaiduOAuthToken{AccessToken: "access", RefreshToken: "refresh", ExpiresIn: time.Hour},
		profileResult:  BaiduUserProfile{UID: "uid-7", QuotaTotal: 1000, QuotaUsed: 100},
	}
	factory := &baiduServiceOAuthClientFactory{client: client}
	svc := NewBaiduNetdiskServiceWithFactory(repository, factory, &baiduServiceCipher{decryptValues: map[string]string{"session-secret-cipher": "session-secret"}})

	_, err := svc.CompleteAuthorizationForAdmin(context.Background(), 42, "state", "code")

	require.NoError(t, err)
	require.Equal(t, "session-app", factory.config.AppKey)
	require.Equal(t, "session-secret", factory.config.SecretKey)
	require.Equal(t, int64(42), repository.adminConsumedBy)
	require.Equal(t, 1, client.exchangeCalls)
}

func TestBaiduNetdiskServiceRefreshUsesLatestAccountOAuthConfig(t *testing.T) {
	now := time.Now()
	repository := newBaiduProfileTestRepository(now)
	repository.account.AppKey = "latest-app"
	repository.account.RedirectURI = "https://latest.example/callback"
	repository.account.SecretKeyCiphertext = "latest-secret-cipher"
	repository.account.RefreshTokenCiphertext = "refresh-cipher"
	client := &baiduServiceOAuthClient{refreshResult: BaiduOAuthToken{AccessToken: "new-access", RefreshToken: "new-refresh", ExpiresIn: time.Hour}}
	factory := &baiduServiceOAuthClientFactory{client: client}
	svc := NewBaiduNetdiskServiceWithFactory(repository, factory, &baiduServiceCipher{decryptValues: map[string]string{
		"latest-secret-cipher": "latest-secret",
		"refresh-cipher":       "plain-refresh",
	}})
	svc.now = func() time.Time { return now }

	err := svc.ForceRefresh(context.Background(), 7, "worker-owner")

	require.NoError(t, err)
	require.Equal(t, "latest-app", factory.config.AppKey)
	require.Equal(t, "latest-secret", factory.config.SecretKey)
	require.Equal(t, "plain-refresh", client.refreshToken)
}

func TestBaiduNetdiskServiceRefreshProfileForOwnerPersistsQuota(t *testing.T) {
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	repository := &baiduServiceAccountRepository{
		account: BaiduNetdiskAccountCredential{
			BaiduNetdiskAccount: BaiduNetdiskAccount{
				ID: 7, UID: "uid-7", Enabled: true, Status: BaiduNetdiskStatusAuthorized,
				TokenExpiresAt: timePointer(now.Add(30 * 24 * time.Hour)), QuotaTotal: 1000, QuotaUsed: 100,
			},
			AccessTokenCiphertext: "encrypted-access", TokenVersion: 3,
		},
		quotaUpdateResult: true,
	}
	client := &baiduServiceOAuthClient{profileResult: BaiduUserProfile{UID: "uid-7", QuotaTotal: 2000, QuotaUsed: 900}}
	service := NewBaiduNetdiskService(repository, client, &baiduServiceCipher{decryptValues: map[string]string{"encrypted-access": "plain-access"}})
	service.now = func() time.Time { return now }

	profile, err := service.RefreshProfileForOwner(context.Background(), 7, "worker-owner")

	require.NoError(t, err)
	require.Equal(t, int64(900), profile.QuotaUsed)
	require.Equal(t, "plain-access", client.profileToken)
	require.Equal(t, 1, repository.quotaUpdateCalls)
	require.Equal(t, "worker-owner", repository.quotaOwner)
	require.Equal(t, int64(3), repository.quotaTokenVersion)
	require.Equal(t, int64(2000), repository.quotaTotal)
	require.Equal(t, int64(900), repository.quotaUsed)
	require.Equal(t, now, repository.quotaVerifiedAt)
}

func TestBaiduNetdiskServiceRefreshProfileForOwnerUsesRefreshedTokenVersion(t *testing.T) {
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	repository := newBaiduProfileTestRepository(now)
	repository.account.TokenExpiresAt = timePointer(now.Add(time.Hour))
	repository.account.RefreshTokenCiphertext = "encrypted-refresh"
	client := &baiduServiceOAuthClient{
		refreshResult: BaiduOAuthToken{AccessToken: "new-access", RefreshToken: "new-refresh", ExpiresIn: 30 * 24 * time.Hour},
		profileResult: BaiduUserProfile{UID: "uid-7", QuotaTotal: 2000, QuotaUsed: 900},
	}
	cipher := &baiduServiceCipher{decryptValues: map[string]string{
		"encrypted-refresh":    "plain-refresh",
		"encrypted:new-access": "new-access",
	}}
	service := NewBaiduNetdiskService(repository, client, cipher)
	service.now = func() time.Time { return now }

	_, err := service.RefreshProfileForOwner(context.Background(), 7, "worker-owner")

	require.NoError(t, err)
	require.Equal(t, "new-access", client.profileToken)
	require.Equal(t, int64(4), repository.quotaTokenVersion)
	require.Equal(t, "worker-owner", repository.leaseOwner)
}

func TestBaiduNetdiskServiceRefreshProfileForOwnerRejectsUIDMismatch(t *testing.T) {
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	repository := newBaiduProfileTestRepository(now)
	client := &baiduServiceOAuthClient{profileResult: BaiduUserProfile{UID: "uid-other", QuotaTotal: 2000, QuotaUsed: 900}}
	service := NewBaiduNetdiskService(repository, client, &baiduServiceCipher{decryptValues: map[string]string{"encrypted-access": "plain-access"}})
	service.now = func() time.Time { return now }

	_, err := service.RefreshProfileForOwner(context.Background(), 7, "worker-owner")

	require.Error(t, err)
	require.Contains(t, err.Error(), "uid")
	require.Zero(t, repository.quotaUpdateCalls)
}

func TestBaiduNetdiskServiceRefreshProfileForOwnerPreservesSnapshotOnNetworkError(t *testing.T) {
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	repository := newBaiduProfileTestRepository(now)
	client := &baiduServiceOAuthClient{profileErr: errors.New("baidu request failed")}
	service := NewBaiduNetdiskService(repository, client, &baiduServiceCipher{decryptValues: map[string]string{"encrypted-access": "plain-access"}})
	service.now = func() time.Time { return now }

	_, err := service.RefreshProfileForOwner(context.Background(), 7, "worker-owner")

	require.Error(t, err)
	require.Zero(t, repository.quotaUpdateCalls)
	require.Empty(t, repository.statusUpdates)
}

func TestBaiduNetdiskServiceRefreshProfileForOwnerMarksUnauthorizedAccount(t *testing.T) {
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	repository := newBaiduProfileTestRepository(now)
	client := &baiduServiceOAuthClient{profileErr: errors.New("baidu request status 401")}
	service := NewBaiduNetdiskService(repository, client, &baiduServiceCipher{decryptValues: map[string]string{"encrypted-access": "plain-access"}})
	service.now = func() time.Time { return now }

	_, err := service.RefreshProfileForOwner(context.Background(), 7, "worker-owner")

	require.Error(t, err)
	require.Zero(t, repository.quotaUpdateCalls)
	require.Equal(t, []BaiduNetdiskAccountStatus{BaiduNetdiskStatusReauth}, repository.statusUpdates)
}

func TestBaiduNetdiskServiceRefreshProfileForOwnerDoesNotApplyStaleUnauthorizedResult(t *testing.T) {
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	repository := newBaiduProfileTestRepository(now)
	client := &baiduServiceOAuthClient{
		profileErr: errors.New("baidu request status 401"),
		profileHook: func() {
			repository.account.TokenVersion++
		},
	}
	service := NewBaiduNetdiskService(repository, client, &baiduServiceCipher{decryptValues: map[string]string{"encrypted-access": "plain-access"}})
	service.now = func() time.Time { return now }

	_, err := service.RefreshProfileForOwner(context.Background(), 7, "worker-owner")

	require.Error(t, err)
	require.Empty(t, repository.statusUpdates)
}

func TestBaiduNetdiskServiceRefreshProfileForOwnerRejectsLostFence(t *testing.T) {
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	repository := newBaiduProfileTestRepository(now)
	repository.quotaUpdateResult = false
	client := &baiduServiceOAuthClient{profileResult: BaiduUserProfile{UID: "uid-7", QuotaTotal: 2000, QuotaUsed: 900}}
	service := NewBaiduNetdiskService(repository, client, &baiduServiceCipher{decryptValues: map[string]string{"encrypted-access": "plain-access"}})
	service.now = func() time.Time { return now }

	_, err := service.RefreshProfileForOwner(context.Background(), 7, "worker-owner")

	require.Error(t, err)
	require.Contains(t, err.Error(), "lease or token")
}

func newBaiduProfileTestRepository(now time.Time) *baiduServiceAccountRepository {
	return &baiduServiceAccountRepository{
		account: BaiduNetdiskAccountCredential{
			BaiduNetdiskAccount: BaiduNetdiskAccount{
				ID: 7, UID: "uid-7", Enabled: true, Status: BaiduNetdiskStatusAuthorized,
				TokenExpiresAt: timePointer(now.Add(30 * 24 * time.Hour)), QuotaTotal: 1000, QuotaUsed: 100,
			},
			AccessTokenCiphertext: "encrypted-access", TokenVersion: 3,
		},
		quotaUpdateResult: true,
	}
}

func TestBaiduNetdiskServiceRefreshKeepsExistingRefreshToken(t *testing.T) {
	now := time.Date(2026, 8, 15, 18, 0, 0, 0, time.UTC)
	account := BaiduNetdiskAccount{
		ID:             7,
		Enabled:        true,
		Status:         BaiduNetdiskStatusAuthorized,
		TokenExpiresAt: timePointer(now.Add(time.Hour)),
	}
	repository := &baiduServiceAccountRepository{
		account: BaiduNetdiskAccountCredential{
			BaiduNetdiskAccount:    account,
			AccessTokenCiphertext:  "encrypted-old-access",
			RefreshTokenCiphertext: "encrypted-old-refresh",
			TokenVersion:           3,
		},
	}
	client := &baiduServiceOAuthClient{
		refreshResult: BaiduOAuthToken{AccessToken: "new-access", ExpiresIn: 30 * 24 * time.Hour},
	}
	cipher := &baiduServiceCipher{decryptValues: map[string]string{
		"encrypted-old-refresh": "old-refresh",
	}}
	service := NewBaiduNetdiskService(repository, client, cipher)
	service.now = func() time.Time { return now }

	if err := service.RefreshIfNeeded(context.Background(), account.ID); err != nil {
		t.Fatalf("RefreshIfNeeded() error = %v", err)
	}
	if client.refreshToken != "old-refresh" {
		t.Fatalf("Refresh() token = %q, want old-refresh", client.refreshToken)
	}
	if repository.savedAccess != "encrypted:new-access" {
		t.Fatalf("saved access token = %q", repository.savedAccess)
	}
	if repository.savedRefresh != "encrypted:old-refresh" {
		t.Fatalf("saved refresh token = %q, want existing token", repository.savedRefresh)
	}
}

func TestBaiduNetdiskServiceForceRefreshBypassesExpiryWindow(t *testing.T) {
	now := time.Date(2026, 8, 15, 18, 0, 0, 0, time.UTC)
	account := BaiduNetdiskAccount{ID: 7, Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: timePointer(now.Add(30 * 24 * time.Hour))}
	repository := &baiduServiceAccountRepository{account: BaiduNetdiskAccountCredential{
		BaiduNetdiskAccount:    account,
		AccessTokenCiphertext:  "encrypted-old-access",
		RefreshTokenCiphertext: "encrypted-old-refresh",
		TokenVersion:           3,
	}}
	client := &baiduServiceOAuthClient{refreshResult: BaiduOAuthToken{AccessToken: "forced-access", RefreshToken: "forced-refresh", ExpiresIn: 30 * 24 * time.Hour}}
	cipher := &baiduServiceCipher{decryptValues: map[string]string{"encrypted-old-refresh": "old-refresh"}}
	service := NewBaiduNetdiskService(repository, client, cipher)
	service.now = func() time.Time { return now }

	if err := service.ForceRefresh(context.Background(), account.ID, "worker-owner"); err != nil {
		t.Fatalf("ForceRefresh() error = %v", err)
	}
	if client.refreshToken != "old-refresh" {
		t.Fatalf("Refresh() token = %q, want old-refresh", client.refreshToken)
	}
	if repository.leaseOwner != "worker-owner" {
		t.Fatalf("token lease owner = %q, want worker-owner", repository.leaseOwner)
	}
	if repository.beginLeaseCalls != 0 {
		t.Fatalf("owned refresh began a second lease %d times, want 0", repository.beginLeaseCalls)
	}
	if repository.savedAccess != "encrypted:forced-access" {
		t.Fatalf("saved access token = %q", repository.savedAccess)
	}
}

func TestBaiduNetdiskServiceOwnedRefreshPreservesWorkerLease(t *testing.T) {
	now := time.Date(2026, 8, 15, 18, 0, 0, 0, time.UTC)
	account := BaiduNetdiskAccount{ID: 7, Enabled: true, Status: BaiduNetdiskStatusAuthorized, TokenExpiresAt: timePointer(now.Add(time.Hour))}
	repository := &baiduServiceAccountRepository{account: BaiduNetdiskAccountCredential{
		BaiduNetdiskAccount:    account,
		AccessTokenCiphertext:  "encrypted-old-access",
		RefreshTokenCiphertext: "encrypted-old-refresh",
		TokenVersion:           3,
	}}
	client := &baiduServiceOAuthClient{refreshResult: BaiduOAuthToken{AccessToken: "owned-access", ExpiresIn: 30 * 24 * time.Hour}}
	cipher := &baiduServiceCipher{decryptValues: map[string]string{"encrypted-old-refresh": "old-refresh", "encrypted-old-access": "old-access"}}
	svc := NewBaiduNetdiskService(repository, client, cipher)
	svc.now = func() time.Time { return now }

	if err := svc.refresh(context.Background(), account.ID, false, "worker-owner"); err != nil {
		t.Fatalf("owned refresh error = %v", err)
	}
	if repository.beginLeaseCalls != 0 {
		t.Fatalf("owned refresh began a second lease %d times, want 0", repository.beginLeaseCalls)
	}
	if repository.leaseOwner != "worker-owner" {
		t.Fatalf("token lease owner = %q, want worker-owner", repository.leaseOwner)
	}
	if repository.savedAccess != "encrypted:owned-access" {
		t.Fatalf("saved access token = %q", repository.savedAccess)
	}
}

func TestBaiduNetdiskServiceDoesNotConsumeAuthorizationStateForAnotherAdmin(t *testing.T) {
	repository := &baiduServiceAccountRepository{adminConsumeErr: sql.ErrNoRows}
	client := &baiduServiceOAuthClient{}
	service := NewBaiduNetdiskService(repository, client, &baiduServiceCipher{})

	_, err := service.CompleteAuthorizationForAdmin(context.Background(), 99, "state", "code")
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("CompleteAuthorizationForAdmin() error = %v, want sql.ErrNoRows", err)
	}
	if repository.adminConsumedBy != 99 {
		t.Fatalf("authorization consume admin = %d, want 99", repository.adminConsumedBy)
	}
	if client.exchangeCalls != 0 {
		t.Fatalf("OAuth exchange calls = %d, want 0", client.exchangeCalls)
	}
}

func TestBaiduNetdiskServiceRejectsCallbackStateMismatchBeforeConsumingSession(t *testing.T) {
	accountID := int64(7)
	repository := &baiduServiceAccountRepository{adminSession: BaiduNetdiskAuthSession{AdminID: 99, AccountID: &accountID, ExpiresAt: time.Now().Add(time.Minute)}}
	client := &baiduServiceOAuthClient{exchangeResult: BaiduOAuthToken{AccessToken: "access", RefreshToken: "refresh", ExpiresIn: time.Hour}, profileResult: BaiduUserProfile{UID: "uid-7"}}
	service := NewBaiduNetdiskService(repository, client, &baiduServiceCipher{})

	_, err := service.CompleteAuthorizationForAdmin(context.Background(), 99, "expected-state", "https://localhost/?code=oob-code&state=other-state")
	if err == nil || !strings.Contains(err.Error(), "state") {
		t.Fatalf("CompleteAuthorizationForAdmin() error = %v, want callback state mismatch", err)
	}
	if repository.adminConsumedBy != 0 {
		t.Fatalf("authorization session was consumed for mismatched callback: admin=%d", repository.adminConsumedBy)
	}
	if client.exchangeCalls != 0 {
		t.Fatalf("OAuth exchange calls = %d, want 0", client.exchangeCalls)
	}
}

func timePointer(value time.Time) *time.Time { return &value }

type baiduServiceCipher struct {
	decryptValues map[string]string
}

func (c *baiduServiceCipher) Encrypt(value string) (string, error) {
	return "encrypted:" + value, nil
}

func (c *baiduServiceCipher) Decrypt(value string) (string, error) {
	return c.decryptValues[value], nil
}

type baiduServiceOAuthClient struct {
	refreshResult  BaiduOAuthToken
	exchangeResult BaiduOAuthToken
	profileResult  BaiduUserProfile
	refreshToken   string
	exchangeCalls  int
	profileErr     error
	profileToken   string
	profileHook    func()
}

type baiduServiceOAuthClientFactory struct {
	config BaiduNetdiskOAuthClientConfig
	client BaiduNetdiskOAuthClient
	err    error
}

func (f *baiduServiceOAuthClientFactory) NewClient(config BaiduNetdiskOAuthClientConfig) (BaiduNetdiskOAuthClient, error) {
	f.config = config
	return f.client, f.err
}

func (c *baiduServiceOAuthClient) AuthorizeURL(string) string { return "" }
func (c *baiduServiceOAuthClient) ExchangeCode(context.Context, string) (BaiduOAuthToken, error) {
	c.exchangeCalls++
	return c.exchangeResult, nil
}
func (c *baiduServiceOAuthClient) Refresh(_ context.Context, refreshToken string) (BaiduOAuthToken, error) {
	c.refreshToken = refreshToken
	return c.refreshResult, nil
}
func (c *baiduServiceOAuthClient) Profile(_ context.Context, accessToken string) (BaiduUserProfile, error) {
	c.profileToken = accessToken
	if c.profileHook != nil {
		c.profileHook()
	}
	return c.profileResult, c.profileErr
}

type baiduServiceAccountRepository struct {
	account                   BaiduNetdiskAccountCredential
	savedAccess               string
	savedRefresh              string
	leaseOwner                string
	beginLeaseCalls           int
	adminConsumedBy           int64
	adminConsumeErr           error
	adminSession              BaiduNetdiskAuthSession
	quotaUpdateCalls          int
	quotaUpdateResult         bool
	quotaOwner                string
	quotaTokenVersion         int64
	quotaTotal                int64
	quotaUsed                 int64
	quotaVerifiedAt           time.Time
	statusUpdates             []BaiduNetdiskAccountStatus
	remoteRoot                string
	remoteRootErr             error
	remoteRootCalls           int
	configUpdate              BaiduNetdiskAccountConfigUpdate
	configSecretCiphertext    string
	configSecretCiphertextPtr *string
	configUpdateResult        *bool
	authSessionCreateCalls    int
	createdAuthSession        BaiduNetdiskAuthSession
}

func (r *baiduServiceAccountRepository) Create(context.Context, string) (BaiduNetdiskAccount, error) {
	return r.account.BaiduNetdiskAccount, nil
}
func (r *baiduServiceAccountRepository) List(context.Context) ([]BaiduNetdiskAccount, error) {
	return []BaiduNetdiskAccount{r.account.BaiduNetdiskAccount}, nil
}
func (r *baiduServiceAccountRepository) Get(context.Context, int64) (BaiduNetdiskAccount, error) {
	return r.account.BaiduNetdiskAccount, nil
}
func (r *baiduServiceAccountRepository) GetCredential(context.Context, int64) (BaiduNetdiskAccountCredential, error) {
	return r.account, nil
}
func (r *baiduServiceAccountRepository) FindByUID(context.Context, string) (BaiduNetdiskAccount, error) {
	return BaiduNetdiskAccount{}, sql.ErrNoRows
}
func (r *baiduServiceAccountRepository) SaveAuthorization(context.Context, int64, string, string, string, time.Time, int64, int64) error {
	return nil
}
func (r *baiduServiceAccountRepository) SetEnabled(context.Context, int64, bool) error { return nil }
func (r *baiduServiceAccountRepository) SetRemoteRoot(_ context.Context, _ int64, remoteRoot string) error {
	r.remoteRootCalls++
	r.remoteRoot = remoteRoot
	return r.remoteRootErr
}
func (r *baiduServiceAccountRepository) UpdateAccountConfig(_ context.Context, _ int64, input BaiduNetdiskAccountConfigUpdate, secretKeyCiphertext *string) (bool, error) {
	r.configUpdate = input
	r.configSecretCiphertextPtr = secretKeyCiphertext
	if secretKeyCiphertext != nil {
		r.configSecretCiphertext = *secretKeyCiphertext
	}
	r.account.BaiduNetdiskAccount.Name = input.Name
	r.account.BaiduNetdiskAccount.RemoteRoot = input.RemoteRoot
	r.account.BaiduNetdiskAccount.UploadConcurrency = input.UploadConcurrency
	r.account.BaiduNetdiskAccount.PartSizeBytes = input.PartSizeBytes
	if r.configUpdateResult != nil {
		return *r.configUpdateResult, nil
	}
	return true, nil
}
func (r *baiduServiceAccountRepository) SetStatus(_ context.Context, _ int64, status BaiduNetdiskAccountStatus, _ string) error {
	r.statusUpdates = append(r.statusUpdates, status)
	return nil
}

func (r *baiduServiceAccountRepository) UpdateQuotaForOwner(_ context.Context, _ int64, owner string, expectedTokenVersion, total, used int64, verifiedAt time.Time) (bool, error) {
	r.quotaUpdateCalls++
	r.quotaOwner = owner
	r.quotaTokenVersion = expectedTokenVersion
	r.quotaTotal = total
	r.quotaUsed = used
	r.quotaVerifiedAt = verifiedAt
	return r.quotaUpdateResult, nil
}

func (r *baiduServiceAccountRepository) BeginTokenLease(_ context.Context, _ int64, owner string, _ time.Time) (bool, error) {
	r.beginLeaseCalls++
	r.leaseOwner = owner
	return true, nil
}
func (r *baiduServiceAccountRepository) UpdateTokens(_ context.Context, _ int64, _ int64, accessCipher, refreshCipher string, _ time.Time) (bool, error) {
	r.savedAccess = accessCipher
	r.savedRefresh = refreshCipher
	return true, nil
}
func (r *baiduServiceAccountRepository) UpdateTokensForOwner(_ context.Context, _ int64, _ int64, accessCipher, refreshCipher string, _ time.Time, owner string) (bool, error) {
	r.savedAccess = accessCipher
	r.savedRefresh = refreshCipher
	r.leaseOwner = owner
	r.account.AccessTokenCiphertext = accessCipher
	r.account.RefreshTokenCiphertext = refreshCipher
	r.account.TokenVersion++
	return true, nil
}
func (r *baiduServiceAccountRepository) CreateAuthSession(_ context.Context, session BaiduNetdiskAuthSession) (int64, error) {
	r.authSessionCreateCalls++
	r.createdAuthSession = session
	return 1, nil
}
func (r *baiduServiceAccountRepository) ConsumeAuthSession(context.Context, string, time.Time) (BaiduNetdiskAuthSession, error) {
	return BaiduNetdiskAuthSession{}, nil
}
func (r *baiduServiceAccountRepository) ConsumeAuthSessionForAdmin(_ context.Context, _ string, adminID int64, _ time.Time) (BaiduNetdiskAuthSession, error) {
	r.adminConsumedBy = adminID
	return r.adminSession, r.adminConsumeErr
}
