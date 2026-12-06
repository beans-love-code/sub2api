package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

type BaiduNetdiskAuthorizationStart struct {
	SessionID int64     `json:"session_id"`
	State     string    `json:"state"`
	URL       string    `json:"url"`
	ExpiresAt time.Time `json:"expires_at"`
}

type BaiduNetdiskService struct {
	accounts      BaiduNetdiskAccountRepository
	client        BaiduNetdiskOAuthClient
	clientFactory BaiduNetdiskOAuthClientFactory
	cipher        BaiduNetdiskCredentialCipher
	now           func() time.Time
}

func NewBaiduNetdiskService(accounts BaiduNetdiskAccountRepository, client BaiduNetdiskOAuthClient, cipher BaiduNetdiskCredentialCipher) *BaiduNetdiskService {
	return &BaiduNetdiskService{accounts: accounts, client: client, cipher: cipher, now: time.Now}
}

func NewBaiduNetdiskServiceWithFactory(accounts BaiduNetdiskAccountRepository, factory BaiduNetdiskOAuthClientFactory, cipher BaiduNetdiskCredentialCipher) *BaiduNetdiskService {
	return &BaiduNetdiskService{accounts: accounts, clientFactory: factory, cipher: cipher, now: time.Now}
}

func (s *BaiduNetdiskService) BeginAuthorization(ctx context.Context, adminID, accountID int64) (BaiduNetdiskAuthorizationStart, error) {
	if s == nil || s.accounts == nil || (s.client == nil && s.clientFactory == nil) || s.cipher == nil {
		return BaiduNetdiskAuthorizationStart{}, errors.New("baidu netdisk service is unavailable")
	}
	if adminID <= 0 {
		return BaiduNetdiskAuthorizationStart{}, errors.New("administrator is required")
	}
	if s.clientFactory != nil && accountID <= 0 {
		return BaiduNetdiskAuthorizationStart{}, errors.New("baidu netdisk account must be saved before authorization")
	}
	client, err := s.oauthClientForAccount(ctx, accountID)
	if err != nil {
		return BaiduNetdiskAuthorizationStart{}, err
	}
	state, err := randomState()
	if err != nil {
		return BaiduNetdiskAuthorizationStart{}, err
	}
	now := s.currentTime()
	session := BaiduNetdiskAuthSession{StateHash: hashState(state), AdminID: adminID, ExpiresAt: now.Add(10 * time.Minute)}
	if accountID > 0 {
		session.AccountID = &accountID
	}
	id, err := s.accounts.CreateAuthSession(ctx, session)
	if err != nil {
		return BaiduNetdiskAuthorizationStart{}, err
	}
	return BaiduNetdiskAuthorizationStart{SessionID: id, State: state, URL: client.AuthorizeURL(state), ExpiresAt: session.ExpiresAt}, nil
}

// CompleteAuthorization accepts either a plain code or the complete OOB
// callback URL. Only the query parameter named code is used; access tokens in
// pasted text are rejected and are never persisted.
func (s *BaiduNetdiskService) CompleteAuthorization(ctx context.Context, state, codeOrURL string) (BaiduNetdiskAccount, error) {
	return s.completeAuthorization(ctx, 0, state, codeOrURL)
}

func (s *BaiduNetdiskService) CompleteAuthorizationForAdmin(ctx context.Context, adminID int64, state, codeOrURL string) (BaiduNetdiskAccount, error) {
	if adminID <= 0 {
		return BaiduNetdiskAccount{}, errors.New("administrator is required")
	}
	return s.completeAuthorization(ctx, adminID, state, codeOrURL)
}

func (s *BaiduNetdiskService) completeAuthorization(ctx context.Context, adminID int64, state, codeOrURL string) (BaiduNetdiskAccount, error) {
	if s == nil || s.accounts == nil || (s.client == nil && s.clientFactory == nil) || s.cipher == nil {
		return BaiduNetdiskAccount{}, errors.New("baidu netdisk service is unavailable")
	}
	code, err := parseBaiduAuthorizationCode(codeOrURL)
	if err != nil {
		return BaiduNetdiskAccount{}, err
	}
	if err := validateBaiduAuthorizationCallbackState(codeOrURL, state); err != nil {
		return BaiduNetdiskAccount{}, err
	}
	stateHash := hashState(strings.TrimSpace(state))
	var session BaiduNetdiskAuthSession
	if adminID > 0 {
		repository, ok := s.accounts.(BaiduNetdiskAdminAuthSessionRepository)
		if !ok {
			return BaiduNetdiskAccount{}, errors.New("administrator-scoped authorization is unavailable")
		}
		session, err = repository.ConsumeAuthSessionForAdmin(ctx, stateHash, adminID, s.currentTime())
	} else {
		session, err = s.accounts.ConsumeAuthSession(ctx, stateHash, s.currentTime())
	}
	if err != nil {
		return BaiduNetdiskAccount{}, err
	}
	if adminID > 0 && session.AdminID != adminID {
		return BaiduNetdiskAccount{}, errors.New("authorization state belongs to another administrator")
	}
	accountID := int64(0)
	if session.AccountID != nil {
		accountID = *session.AccountID
	}
	if s.clientFactory != nil && accountID <= 0 {
		return BaiduNetdiskAccount{}, errors.New("authorization session is not bound to a baidu netdisk account")
	}
	client, err := s.oauthClientForAccount(ctx, accountID)
	if err != nil {
		return BaiduNetdiskAccount{}, err
	}
	token, err := client.ExchangeCode(ctx, code)
	if err != nil {
		return BaiduNetdiskAccount{}, err
	}
	if strings.TrimSpace(token.RefreshToken) == "" {
		return BaiduNetdiskAccount{}, errors.New("baidu oauth returned empty refresh token")
	}
	profile, err := client.Profile(ctx, token.AccessToken)
	if err != nil {
		return BaiduNetdiskAccount{}, err
	}
	if existing, lookupErr := s.accounts.FindByUID(ctx, profile.UID); lookupErr == nil {
		if session.AccountID == nil || existing.ID != *session.AccountID {
			return BaiduNetdiskAccount{}, errors.New("baidu uid is already bound to another account")
		}
	} else if !errors.Is(lookupErr, sql.ErrNoRows) {
		return BaiduNetdiskAccount{}, fmt.Errorf("lookup baidu uid: %w", lookupErr)
	}
	accessCipher, err := s.cipher.Encrypt(token.AccessToken)
	if err != nil {
		return BaiduNetdiskAccount{}, err
	}
	refreshCipher, err := s.cipher.Encrypt(token.RefreshToken)
	if err != nil {
		return BaiduNetdiskAccount{}, err
	}
	if accountID == 0 {
		created, err := s.accounts.Create(ctx, "百度网盘 "+profile.UID)
		if err != nil {
			return BaiduNetdiskAccount{}, err
		}
		accountID = created.ID
	}
	expires := s.currentTime().Add(token.ExpiresIn)
	if err := s.accounts.SaveAuthorization(ctx, accountID, profile.UID, accessCipher, refreshCipher, expires, profile.QuotaTotal, profile.QuotaUsed); err != nil {
		return BaiduNetdiskAccount{}, err
	}
	return s.accounts.Get(ctx, accountID)
}

func validateBaiduAuthorizationCallbackState(value, expectedState string) error {
	value = strings.TrimSpace(value)
	if !strings.Contains(value, "://") {
		return nil
	}
	u, err := url.Parse(value)
	if err != nil {
		return errors.New("invalid authorization callback URL")
	}
	callbackState := strings.TrimSpace(u.Query().Get("state"))
	if callbackState == "" {
		return nil
	}
	expectedState = strings.TrimSpace(expectedState)
	if subtle.ConstantTimeCompare([]byte(callbackState), []byte(expectedState)) != 1 {
		return errors.New("authorization callback state mismatch")
	}
	return nil
}

func (s *BaiduNetdiskService) ListAccounts(ctx context.Context) ([]BaiduNetdiskAccount, error) {
	if s == nil || s.accounts == nil {
		return nil, errors.New("baidu netdisk service is unavailable")
	}
	return s.accounts.List(ctx)
}

func (s *BaiduNetdiskService) SetEnabled(ctx context.Context, id int64, enabled bool) error {
	if s == nil || s.accounts == nil {
		return errors.New("baidu netdisk service is unavailable")
	}
	return s.accounts.SetEnabled(ctx, id, enabled)
}

// SetRemoteRoot updates the root used by future upload batches. Existing jobs
// retain their persisted remote_path, so changing the setting never moves an
// in-flight or completed archive.
func (s *BaiduNetdiskService) SetRemoteRoot(ctx context.Context, id int64, remoteRoot string) error {
	if s == nil || s.accounts == nil {
		return errors.New("baidu netdisk service is unavailable")
	}
	if id <= 0 {
		return errors.New("account id is required")
	}
	clean, err := NormalizeBaiduNetdiskRemoteRoot(remoteRoot)
	if err != nil {
		return err
	}
	updater, ok := s.accounts.(BaiduNetdiskRemoteRootUpdater)
	if !ok || updater == nil {
		return errors.New("baidu netdisk remote root update is unavailable")
	}
	return updater.SetRemoteRoot(ctx, id, clean)
}

// CreateAccountConfig persists a new account's operator-managed settings
// before OAuth authorization. The account remains disabled until an
// administrator explicitly enables it after authorization succeeds.
func (s *BaiduNetdiskService) CreateAccountConfig(ctx context.Context, input BaiduNetdiskAccountConfigInput) (BaiduNetdiskAccount, error) {
	if s == nil || s.accounts == nil || s.cipher == nil {
		return BaiduNetdiskAccount{}, errors.New("baidu netdisk service is unavailable")
	}
	normalized, err := NormalizeBaiduNetdiskAccountConfig(input)
	if err != nil {
		return BaiduNetdiskAccount{}, err
	}
	created, err := s.accounts.Create(ctx, normalized.Name)
	if err != nil {
		return BaiduNetdiskAccount{}, err
	}
	// The repository allocates the account version during Create. Use that
	// version for the first configuration write instead of the request's
	// zero-value version, preserving the same CAS contract as later updates.
	normalized.Version = created.Version
	updated, err := s.updateAccountConfig(ctx, created.ID, normalized)
	if err != nil {
		return BaiduNetdiskAccount{}, err
	}
	if !updated {
		return BaiduNetdiskAccount{}, ErrBaiduNetdiskAccountVersionConflict
	}
	return s.accounts.Get(ctx, created.ID)
}

// GetAccountConfig returns the redacted account configuration summary. It is
// deliberately backed by the normal account read path, which never exposes
// SecretKey ciphertext.
func (s *BaiduNetdiskService) GetAccountConfig(ctx context.Context, id int64) (BaiduNetdiskAccount, error) {
	if s == nil || s.accounts == nil {
		return BaiduNetdiskAccount{}, errors.New("baidu netdisk service is unavailable")
	}
	return s.accounts.Get(ctx, id)
}

// UpdateAccountConfig encrypts a newly supplied SecretKey before handing it
// to the repository. An empty SecretKey preserves the existing ciphertext.
func (s *BaiduNetdiskService) UpdateAccountConfig(ctx context.Context, id int64, input BaiduNetdiskAccountConfigInput) (BaiduNetdiskAccount, error) {
	if s == nil || s.accounts == nil || s.cipher == nil {
		return BaiduNetdiskAccount{}, errors.New("baidu netdisk service is unavailable")
	}
	normalized, err := NormalizeBaiduNetdiskAccountConfig(input)
	if err != nil {
		return BaiduNetdiskAccount{}, err
	}
	updated, err := s.updateAccountConfig(ctx, id, normalized)
	if err != nil {
		return BaiduNetdiskAccount{}, err
	}
	if !updated {
		return BaiduNetdiskAccount{}, ErrBaiduNetdiskAccountVersionConflict
	}
	return s.accounts.Get(ctx, id)
}

func (s *BaiduNetdiskService) updateAccountConfig(ctx context.Context, id int64, input BaiduNetdiskAccountConfigInput) (bool, error) {
	repository, ok := s.accounts.(BaiduNetdiskAccountConfigRepository)
	if !ok || repository == nil {
		return false, errors.New("baidu netdisk account configuration is unavailable")
	}
	var secretCiphertext *string
	if strings.TrimSpace(input.SecretKey) != "" {
		ciphertext, err := s.cipher.Encrypt(input.SecretKey)
		if err != nil {
			return false, err
		}
		secretCiphertext = &ciphertext
	}
	return repository.UpdateAccountConfig(ctx, id, BaiduNetdiskAccountConfigUpdate{
		Name:                  input.Name,
		AppKey:                input.AppKey,
		RedirectURI:           input.RedirectURI,
		AccountTypeMode:       input.AccountTypeMode,
		ConfiguredAccountType: input.ConfiguredAccountType,
		RemoteRoot:            input.RemoteRoot,
		UploadConcurrency:     input.UploadConcurrency,
		PartSizeBytes:         input.PartSizeBytes,
		Version:               input.Version,
	}, secretCiphertext)
}

func (s *BaiduNetdiskService) RefreshIfNeeded(ctx context.Context, id int64) error {
	return s.refresh(ctx, id, false, "")
}

// ForceRefresh bypasses the expiry window after an authenticated API request
// is rejected. leaseOwner must be the account-worker owner so the refresh can
// renew the existing account lease without opening a second writer.
func (s *BaiduNetdiskService) ForceRefresh(ctx context.Context, id int64, leaseOwner string) error {
	leaseOwner = strings.TrimSpace(leaseOwner)
	if leaseOwner == "" {
		return errors.New("token refresh lease owner is required")
	}
	return s.refresh(ctx, id, true, leaseOwner)
}

func (s *BaiduNetdiskService) refresh(ctx context.Context, id int64, force bool, leaseOwner string) error {
	if s == nil || s.accounts == nil || (s.client == nil && s.clientFactory == nil) || s.cipher == nil {
		return errors.New("baidu netdisk service is unavailable")
	}
	cred, err := s.accounts.GetCredential(ctx, id)
	if err != nil {
		return err
	}
	if cred.Status != BaiduNetdiskStatusAuthorized {
		return errors.New("account requires reauthorization")
	}
	if !force && cred.TokenExpiresAt != nil && cred.TokenExpiresAt.After(s.currentTime().Add(24*time.Hour)) {
		return nil
	}
	ownedLease := strings.TrimSpace(leaseOwner) != ""
	if !ownedLease {
		owner, err := randomState()
		if err != nil {
			return err
		}
		leaseOwner = owner
		claimed, err := s.accounts.BeginTokenLease(ctx, id, leaseOwner, s.currentTime().Add(2*time.Minute))
		if err != nil {
			return err
		}
		if !claimed {
			return errors.New("token refresh lease is unavailable")
		}
	}
	refreshToken, err := s.cipher.Decrypt(cred.RefreshTokenCiphertext)
	if err != nil {
		return s.markRefreshFailure(ctx, id, err)
	}
	client, err := s.oauthClientForCredential(cred)
	if err != nil {
		return s.markRefreshFailure(ctx, id, err)
	}
	token, err := client.Refresh(ctx, refreshToken)
	if err != nil {
		return s.markRefreshFailure(ctx, id, err)
	}
	accessCipher, err := s.cipher.Encrypt(token.AccessToken)
	if err != nil {
		return s.markRefreshFailure(ctx, id, err)
	}
	refreshValue := token.RefreshToken
	if strings.TrimSpace(refreshValue) == "" {
		refreshValue = refreshToken
	}
	refreshCipher, err := s.cipher.Encrypt(refreshValue)
	if err != nil {
		return s.markRefreshFailure(ctx, id, err)
	}
	var updated bool
	if ownedLease {
		updater, ok := s.accounts.(BaiduNetdiskOwnedTokenUpdater)
		if !ok {
			return errors.New("owned token refresh is unavailable")
		}
		updated, err = updater.UpdateTokensForOwner(ctx, id, cred.TokenVersion, accessCipher, refreshCipher, s.currentTime().Add(token.ExpiresIn), leaseOwner)
	} else {
		updated, err = s.accounts.UpdateTokens(ctx, id, cred.TokenVersion, accessCipher, refreshCipher, s.currentTime().Add(token.ExpiresIn))
	}
	if err != nil {
		return err
	}
	if !updated {
		return errors.New("token was changed by another refresher")
	}
	return nil
}

// GetAccessTokenForOwner refreshes an account token without replacing an
// existing worker lease. Upload workers must use this path after claiming the
// account lease so a near-expiry token cannot clear the worker's ownership.
func (s *BaiduNetdiskService) GetAccessTokenForOwner(ctx context.Context, id int64, leaseOwner string) (string, error) {
	leaseOwner = strings.TrimSpace(leaseOwner)
	if leaseOwner == "" {
		return "", errors.New("token refresh lease owner is required")
	}
	if err := s.refresh(ctx, id, false, leaseOwner); err != nil {
		return "", err
	}
	cred, err := s.accounts.GetCredential(ctx, id)
	if err != nil {
		return "", err
	}
	if !cred.Enabled || cred.Status != BaiduNetdiskStatusAuthorized {
		return "", errors.New("account is disabled or unauthorized")
	}
	return s.cipher.Decrypt(cred.AccessTokenCiphertext)
}

func (s *BaiduNetdiskService) RefreshProfileForOwner(ctx context.Context, id int64, leaseOwner string) (BaiduUserProfile, error) {
	if s == nil || s.accounts == nil || (s.client == nil && s.clientFactory == nil) || s.cipher == nil {
		return BaiduUserProfile{}, errors.New("baidu netdisk service is unavailable")
	}
	leaseOwner = strings.TrimSpace(leaseOwner)
	if id <= 0 || leaseOwner == "" {
		return BaiduUserProfile{}, errors.New("account and lease owner are required")
	}
	quotaRepository, ok := s.accounts.(BaiduNetdiskQuotaRepository)
	if !ok {
		return BaiduUserProfile{}, errors.New("owned quota refresh is unavailable")
	}
	if err := s.refresh(ctx, id, false, leaseOwner); err != nil {
		return BaiduUserProfile{}, err
	}
	credential, err := s.accounts.GetCredential(ctx, id)
	if err != nil {
		return BaiduUserProfile{}, err
	}
	if !credential.Enabled || credential.Status != BaiduNetdiskStatusAuthorized {
		return BaiduUserProfile{}, errors.New("account is disabled or unauthorized")
	}
	accessToken, err := s.cipher.Decrypt(credential.AccessTokenCiphertext)
	if err != nil {
		return BaiduUserProfile{}, err
	}
	client, err := s.oauthClientForCredential(credential)
	if err != nil {
		return BaiduUserProfile{}, err
	}
	profile, err := client.Profile(ctx, accessToken)
	if err != nil {
		if isBaiduUnauthorizedError(err) {
			current, currentErr := s.accounts.GetCredential(ctx, id)
			if currentErr == nil && current.TokenVersion == credential.TokenVersion {
				_ = s.accounts.SetStatus(ctx, id, BaiduNetdiskStatusReauth, err.Error())
			}
		}
		return BaiduUserProfile{}, err
	}
	profile.UID = strings.TrimSpace(profile.UID)
	if profile.UID == "" || profile.UID != strings.TrimSpace(credential.UID) {
		return BaiduUserProfile{}, errors.New("baidu profile uid does not match the authorized account")
	}
	if profile.QuotaTotal < 0 || profile.QuotaUsed < 0 {
		return BaiduUserProfile{}, errors.New("baidu profile returned invalid quota")
	}
	updated, err := quotaRepository.UpdateQuotaForOwner(
		ctx,
		id,
		leaseOwner,
		credential.TokenVersion,
		profile.QuotaTotal,
		profile.QuotaUsed,
		s.currentTime().UTC(),
	)
	if err != nil {
		return BaiduUserProfile{}, err
	}
	if !updated {
		return BaiduUserProfile{}, errors.New("account lease or token changed during quota refresh")
	}
	return profile, nil
}

func (s *BaiduNetdiskService) GetAccessToken(ctx context.Context, id int64) (string, error) {
	if err := s.RefreshIfNeeded(ctx, id); err != nil {
		return "", err
	}
	cred, err := s.accounts.GetCredential(ctx, id)
	if err != nil {
		return "", err
	}
	if !cred.Enabled || cred.Status != BaiduNetdiskStatusAuthorized {
		return "", errors.New("account is disabled or unauthorized")
	}
	return s.cipher.Decrypt(cred.AccessTokenCiphertext)
}

func (s *BaiduNetdiskService) markRefreshFailure(ctx context.Context, id int64, err error) error {
	message := fmt.Sprintf("token refresh failed: %v", err)
	_ = s.accounts.SetStatus(ctx, id, BaiduNetdiskStatusReauth, message)
	return errors.New("baidu account requires reauthorization")
}

func (s *BaiduNetdiskService) oauthClientForAccount(ctx context.Context, id int64) (BaiduNetdiskOAuthClient, error) {
	if s == nil {
		return nil, errors.New("baidu netdisk service is unavailable")
	}
	if s.clientFactory == nil {
		if s.client == nil {
			return nil, errors.New("baidu netdisk oauth client is unavailable")
		}
		return s.client, nil
	}
	if id <= 0 {
		return nil, errors.New("baidu netdisk account is required")
	}
	credential, err := s.accounts.GetCredential(ctx, id)
	if err != nil {
		return nil, err
	}
	return s.oauthClientForCredential(credential)
}

func (s *BaiduNetdiskService) oauthClientForCredential(credential BaiduNetdiskAccountCredential) (BaiduNetdiskOAuthClient, error) {
	if s.clientFactory == nil {
		if s.client == nil {
			return nil, errors.New("baidu netdisk oauth client is unavailable")
		}
		return s.client, nil
	}
	appKey := strings.TrimSpace(credential.AppKey)
	secretCiphertext := strings.TrimSpace(credential.SecretKeyCiphertext)
	redirectURI := strings.TrimSpace(credential.RedirectURI)
	if appKey == "" || secretCiphertext == "" || redirectURI == "" {
		return nil, errors.New("baidu netdisk account oauth configuration is incomplete")
	}
	secretKey, err := s.cipher.Decrypt(secretCiphertext)
	if err != nil {
		return nil, fmt.Errorf("decrypt baidu netdisk account secret key: %w", err)
	}
	return s.clientFactory.NewClient(BaiduNetdiskOAuthClientConfig{
		AppKey:      appKey,
		SecretKey:   secretKey,
		RedirectURI: redirectURI,
	})
}

func (s *BaiduNetdiskService) currentTime() time.Time {
	if s.now == nil {
		return time.Now()
	}
	return s.now()
}

func randomState() (string, error) {
	data := make([]byte, 32)
	if _, err := rand.Read(data); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(data), nil
}

func hashState(value string) string {
	digest := sha256.Sum256([]byte(value))
	return fmt.Sprintf("%x", digest[:])
}

func parseBaiduAuthorizationCode(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", errors.New("authorization code is required")
	}
	if strings.Contains(strings.ToLower(value), "access_token") {
		return "", errors.New("access token is not accepted; submit the authorization code")
	}
	if strings.Contains(value, "://") {
		u, err := url.Parse(value)
		if err != nil {
			return "", errors.New("invalid authorization callback URL")
		}
		code := strings.TrimSpace(u.Query().Get("code"))
		if code == "" {
			return "", errors.New("callback URL does not contain an authorization code")
		}
		return code, nil
	}
	if strings.ContainsAny(value, "&=?") {
		return "", errors.New("authorization code format is invalid")
	}
	return value, nil
}
