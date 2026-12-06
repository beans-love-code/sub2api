package repository

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

// BaiduNetdiskAccountListItem is the redacted account DTO used by list APIs.
// Token ciphertext is intentionally absent from this type.
type BaiduNetdiskAccountListItem struct {
	ID                    int64
	Name                  string
	BaiduUID              string
	DisplayName           string
	Enabled               bool
	AuthStatus            string
	TokenExpiresAt        *time.Time
	TokenVersion          int64
	Scope                 string
	RemoteRoot            string
	AppKey                string
	SecretKeyConfigured   bool
	RedirectURI           string
	AccountTypeMode       string
	ConfiguredAccountType string
	DetectedAccountType   string
	UploadConcurrency     int
	PartSizeBytes         int64
	QuotaTotal            int64
	QuotaUsed             int64
	LastVerifiedAt        *time.Time
	LastError             string
	Version               int64
	CreatedAt             time.Time
	UpdatedAt             time.Time
}

// BaiduNetdiskAccountCredentials is only returned by the credential-scoped
// method. Values remain encrypted; the repository never decrypts them.
type BaiduNetdiskAccountCredentials struct {
	ID                     int64
	AppKey                 string
	SecretKeyCiphertext    string
	RedirectURI            string
	AccountTypeMode        string
	ConfiguredAccountType  string
	DetectedAccountType    string
	UploadConcurrency      int
	PartSizeBytes          int64
	AccessTokenCiphertext  string
	RefreshTokenCiphertext string
	TokenExpiresAt         *time.Time
	TokenVersion           int64
}

type BaiduNetdiskAccountInput struct {
	Name        string
	BaiduUID    string
	DisplayName string
	RemoteRoot  string
}

type BaiduNetdiskAuthSession struct {
	ID          int64
	StateHash   string
	AdminUserID int64
	AccountID   *int64
	ExpiresAt   time.Time
	ConsumedAt  *time.Time
}

type BaiduNetdiskRepository struct{ db *sql.DB }

func NewBaiduNetdiskRepository(db *sql.DB) *BaiduNetdiskRepository {
	return &BaiduNetdiskRepository{db: db}
}

func (r *BaiduNetdiskRepository) available() error {
	if r == nil || r.db == nil {
		return errors.New("baidu netdisk repository is unavailable")
	}
	return nil
}

const baiduNetdiskAccountListSQL = "SELECT id, name, baidu_uid, display_name, enabled, auth_status, token_expires_at, token_version, scope, remote_root, app_key, secret_key_ciphertext, redirect_uri, account_type_mode, configured_account_type, detected_account_type, upload_concurrency, part_size_bytes, quota_total, quota_used, last_verified_at, last_error, version, created_at, updated_at FROM baidu_netdisk_accounts ORDER BY id DESC"

func (r *BaiduNetdiskRepository) ListAccounts(ctx context.Context) ([]BaiduNetdiskAccountListItem, error) {
	if err := r.available(); err != nil {
		return nil, err
	}
	rows, err := r.db.QueryContext(ctx, baiduNetdiskAccountListSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]BaiduNetdiskAccountListItem, 0)
	for rows.Next() {
		var item BaiduNetdiskAccountListItem
		var tokenExpires, lastVerified sql.NullTime
		var secretKey sql.NullString
		if err := rows.Scan(&item.ID, &item.Name, &item.BaiduUID, &item.DisplayName, &item.Enabled,
			&item.AuthStatus, &tokenExpires, &item.TokenVersion, &item.Scope, &item.RemoteRoot,
			&item.AppKey, &secretKey, &item.RedirectURI, &item.AccountTypeMode,
			&item.ConfiguredAccountType, &item.DetectedAccountType, &item.UploadConcurrency, &item.PartSizeBytes,
			&item.QuotaTotal, &item.QuotaUsed, &lastVerified, &item.LastError, &item.Version,
			&item.CreatedAt, &item.UpdatedAt); err != nil {
			return nil, err
		}
		if tokenExpires.Valid {
			item.TokenExpiresAt = &tokenExpires.Time
		}
		if lastVerified.Valid {
			item.LastVerifiedAt = &lastVerified.Time
		}
		item.SecretKeyConfigured = secretKey.Valid && secretKey.String != ""
		result = append(result, item)
	}
	return result, rows.Err()
}

func (r *BaiduNetdiskRepository) GetAccountCredentials(ctx context.Context, id int64) (BaiduNetdiskAccountCredentials, error) {
	if err := r.available(); err != nil {
		return BaiduNetdiskAccountCredentials{}, err
	}
	var result BaiduNetdiskAccountCredentials
	var accessCipher, refreshCipher sql.NullString
	var expires sql.NullTime
	var secretKey sql.NullString
	err := r.db.QueryRowContext(ctx, "SELECT id, app_key, secret_key_ciphertext, redirect_uri, account_type_mode, configured_account_type, detected_account_type, upload_concurrency, part_size_bytes, access_token_ciphertext, refresh_token_ciphertext, token_expires_at, token_version FROM baidu_netdisk_accounts WHERE id = $1", id).
		Scan(&result.ID, &result.AppKey, &secretKey, &result.RedirectURI, &result.AccountTypeMode, &result.ConfiguredAccountType, &result.DetectedAccountType, &result.UploadConcurrency, &result.PartSizeBytes, &accessCipher, &refreshCipher, &expires, &result.TokenVersion)
	if err != nil {
		return BaiduNetdiskAccountCredentials{}, err
	}
	if secretKey.Valid {
		result.SecretKeyCiphertext = secretKey.String
	}
	if accessCipher.Valid {
		result.AccessTokenCiphertext = accessCipher.String
	}
	if refreshCipher.Valid {
		result.RefreshTokenCiphertext = refreshCipher.String
	}
	if expires.Valid {
		result.TokenExpiresAt = &expires.Time
	}
	return result, nil
}

func (r *BaiduNetdiskRepository) CreateAccount(ctx context.Context, input BaiduNetdiskAccountInput) (int64, error) {
	if err := r.available(); err != nil {
		return 0, err
	}
	if input.BaiduUID == "" {
		return 0, errors.New("baidu uid is required")
	}
	if input.RemoteRoot == "" {
		input.RemoteRoot = "/apps/sub2api"
	}
	remoteRoot, err := service.NormalizeBaiduNetdiskRemoteRoot(input.RemoteRoot)
	if err != nil {
		return 0, err
	}
	var id int64
	err = r.db.QueryRowContext(ctx, "INSERT INTO baidu_netdisk_accounts (name, baidu_uid, display_name, remote_root) VALUES ($1,$2,$3,$4) RETURNING id", input.Name, input.BaiduUID, input.DisplayName, remoteRoot).Scan(&id)
	return id, err
}

// UpdateRemoteRoot changes only the account setting. Jobs already planned have
// their complete remote_path persisted and are intentionally unaffected.
func (r *BaiduNetdiskRepository) UpdateRemoteRoot(ctx context.Context, id int64, remoteRoot string) error {
	if err := r.available(); err != nil {
		return err
	}
	if id <= 0 {
		return errors.New("account id is required")
	}
	clean, err := service.NormalizeBaiduNetdiskRemoteRoot(remoteRoot)
	if err != nil {
		return err
	}
	result, err := r.db.ExecContext(ctx, "UPDATE baidu_netdisk_accounts SET remote_root=$2,version=version+1,updated_at=NOW() WHERE id=$1", id, clean)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// UpdateAccountConfig atomically updates administrator-managed account
// settings. A non-nil secretKeyCiphertext replaces the stored secret; nil
// preserves it. OAuth client changes require reauthorization but never clear
// existing tokens, so an administrator can inspect and reauthorize safely.
func (r *BaiduNetdiskRepository) UpdateAccountConfig(ctx context.Context, id int64, input service.BaiduNetdiskAccountConfigUpdate, secretKeyCiphertext *string) (bool, error) {
	if err := r.available(); err != nil {
		return false, err
	}
	if id <= 0 {
		return false, errors.New("account id is required")
	}
	normalized, err := service.NormalizeBaiduNetdiskAccountConfig(service.BaiduNetdiskAccountConfigInput{
		Name:                  input.Name,
		AppKey:                input.AppKey,
		RedirectURI:           input.RedirectURI,
		AccountTypeMode:       input.AccountTypeMode,
		ConfiguredAccountType: input.ConfiguredAccountType,
		RemoteRoot:            input.RemoteRoot,
		UploadConcurrency:     input.UploadConcurrency,
		PartSizeBytes:         input.PartSizeBytes,
		Version:               input.Version,
	})
	if err != nil {
		return false, err
	}
	var secret any
	if secretKeyCiphertext != nil {
		secret = strings.TrimSpace(*secretKeyCiphertext)
	}
	result, err := r.db.ExecContext(ctx, `
UPDATE baidu_netdisk_accounts
SET name=$2,
    app_key=$3,
    redirect_uri=$4,
    account_type_mode=$5,
    configured_account_type=$6,
    remote_root=$7,
    upload_concurrency=$8,
    part_size_bytes=$9,
    secret_key_ciphertext=CASE WHEN $10::text IS NULL THEN secret_key_ciphertext ELSE NULLIF($10::text,'') END,
    auth_status=CASE WHEN auth_status='authorized' AND (app_key IS DISTINCT FROM $3 OR redirect_uri IS DISTINCT FROM $4 OR ($10::text IS NOT NULL AND secret_key_ciphertext IS DISTINCT FROM NULLIF($10::text,''))) THEN 'reauth_required' ELSE auth_status END,
    version=version+1,
    updated_at=NOW()
WHERE id=$1 AND version=$11`, id, normalized.Name, normalized.AppKey, normalized.RedirectURI, normalized.AccountTypeMode,
		normalized.ConfiguredAccountType, normalized.RemoteRoot, normalized.UploadConcurrency, normalized.PartSizeBytes, secret, normalized.Version)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected == 1, nil
}

// MigrateLegacyConfig imports the old YAML values in one SQL transaction.
// Existing non-default account settings, tokens, quota, and enabled state are
// preserved; only fields still carrying migration defaults are filled.
func (r *BaiduNetdiskRepository) MigrateLegacyConfig(ctx context.Context, input service.BaiduNetdiskLegacyConfigMigrationInput) error {
	if err := r.available(); err != nil {
		return err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtext($1))", service.BaiduNetdiskLegacyConfigMigrationMarker); err != nil {
		return err
	}

	var marker string
	err = tx.QueryRowContext(ctx, "SELECT value FROM settings WHERE key=$1", service.BaiduNetdiskLegacyConfigMigrationMarker).Scan(&marker)
	if err == nil && strings.EqualFold(strings.TrimSpace(marker), "true") {
		return tx.Commit()
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	rows, err := tx.QueryContext(ctx, "SELECT id, app_key, secret_key_ciphertext, redirect_uri, upload_concurrency, part_size_bytes FROM baidu_netdisk_accounts ORDER BY id")
	if err != nil {
		return err
	}
	type accountDefaults struct {
		id                             int64
		appKey, secretCipher, redirect string
		concurrency                    int
		partSize                       int64
	}
	accounts := make([]accountDefaults, 0)
	for rows.Next() {
		var account accountDefaults
		var secret sql.NullString
		if err := rows.Scan(&account.id, &account.appKey, &secret, &account.redirect, &account.concurrency, &account.partSize); err != nil {
			rows.Close()
			return err
		}
		if secret.Valid {
			account.secretCipher = secret.String
		}
		accounts = append(accounts, account)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	for _, account := range accounts {
		_, err := tx.ExecContext(ctx, `UPDATE baidu_netdisk_accounts
SET app_key=CASE WHEN NULLIF(app_key,'') IS NULL AND NULLIF($2,'') IS NOT NULL THEN $2 ELSE app_key END,
    secret_key_ciphertext=CASE WHEN NULLIF(secret_key_ciphertext,'') IS NULL AND NULLIF($3,'') IS NOT NULL THEN $3 ELSE secret_key_ciphertext END,
    redirect_uri=CASE WHEN NULLIF(redirect_uri,'') IS NULL OR redirect_uri='oob' THEN COALESCE(NULLIF($4,''),redirect_uri) ELSE redirect_uri END,
    upload_concurrency=CASE WHEN upload_concurrency=4 THEN $5 ELSE upload_concurrency END,
    part_size_bytes=CASE WHEN part_size_bytes=4194304 THEN $6 ELSE part_size_bytes END,
    updated_at=NOW(), version=version+1
WHERE id=$1`, account.id, input.AppKey, input.SecretKeyCiphertext, input.RedirectURI, input.UploadConcurrency, input.PartSizeBytes)
		if err != nil {
			return err
		}
	}

	if len(accounts) == 0 && strings.TrimSpace(input.AppKey) != "" && strings.TrimSpace(input.SecretKeyCiphertext) != "" {
		var raw [12]byte
		if _, err := rand.Read(raw[:]); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO baidu_netdisk_accounts
 (name, baidu_uid, enabled, auth_status, app_key, secret_key_ciphertext, redirect_uri, account_type_mode, upload_concurrency, part_size_bytes, remote_root)
 VALUES ($1,$2,FALSE,'unauthorized',$3,$4,$5,'auto',$6,$7,'/apps/sub2api')`, "默认百度网盘账号", "pending-"+hex.EncodeToString(raw[:]), input.AppKey, input.SecretKeyCiphertext, input.RedirectURI, input.UploadConcurrency, input.PartSizeBytes)
		if err != nil {
			return err
		}
	}

	settings := map[string]string{
		service.SettingKeyBaiduNetdiskAutoUploadEnabled:      "false",
		service.SettingKeyBaiduNetdiskCompressionConcurrency: strconv.Itoa(input.CompressionConcurrency),
		service.SettingKeyBaiduNetdiskUploadBufferBudget:     strconv.FormatInt(input.UploadBufferBudgetBytes, 10),
		service.SettingKeyBaiduNetdiskLocalArchiveMax:        strconv.FormatInt(input.LocalArchiveMaxBytes, 10),
		service.SettingKeyBaiduNetdiskCheckIntervalSeconds:   strconv.Itoa(service.DefaultBaiduNetdiskCheckIntervalSeconds),
	}
	for key, value := range settings {
		if _, err := tx.ExecContext(ctx, "INSERT INTO settings (key,value,updated_at) VALUES ($1,$2,NOW()) ON CONFLICT (key) DO NOTHING", key, value); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO settings (key,value,updated_at) VALUES ($1,'true',NOW()) ON CONFLICT (key) DO UPDATE SET value='true',updated_at=NOW()", service.BaiduNetdiskLegacyConfigMigrationMarker); err != nil {
		return err
	}
	return tx.Commit()
}

// UpdateTokenWithVersion atomically replaces credentials only when the caller
// still owns the expected token version. It returns false for a stale writer.
func (r *BaiduNetdiskRepository) UpdateTokenWithVersion(ctx context.Context, id, expectedVersion int64, accessCiphertext, refreshCiphertext string, expiresAt time.Time) (bool, error) {
	if err := r.available(); err != nil {
		return false, err
	}
	result, err := r.db.ExecContext(ctx, "UPDATE baidu_netdisk_accounts SET access_token_ciphertext = $2, refresh_token_ciphertext = $3, token_expires_at = $4, token_version = token_version + 1, version = version + 1, lease_owner = '', lease_expires_at = NULL, updated_at = NOW() WHERE id = $1 AND token_version = $5", id, accessCiphertext, refreshCiphertext, expiresAt, expectedVersion)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	return affected == 1, err
}

// UpdateTokenWithVersionForOwner preserves an active account-worker lease and
// fences the token write by both token version and lease owner.
func (r *BaiduNetdiskRepository) UpdateTokenWithVersionForOwner(ctx context.Context, id, expectedVersion int64, accessCiphertext, refreshCiphertext string, expiresAt time.Time, owner string) (bool, error) {
	if err := r.available(); err != nil {
		return false, err
	}
	result, err := r.db.ExecContext(ctx, "UPDATE baidu_netdisk_accounts SET access_token_ciphertext = $2, refresh_token_ciphertext = $3, token_expires_at = $4, token_version = token_version + 1, version = version + 1, updated_at = NOW() WHERE id = $1 AND token_version = $5 AND lease_owner = $6 AND lease_expires_at IS NOT NULL AND lease_expires_at > NOW()", id, accessCiphertext, refreshCiphertext, expiresAt, expectedVersion, owner)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	return affected == 1, err
}

func (r *BaiduNetdiskRepository) CreateAuthSession(ctx context.Context, stateHash string, adminUserID int64, accountID *int64, expiresAt time.Time) (int64, error) {
	if err := r.available(); err != nil {
		return 0, err
	}
	var id int64
	err := r.db.QueryRowContext(ctx, "INSERT INTO baidu_netdisk_auth_sessions (state_hash, admin_user_id, account_id, expires_at) VALUES ($1,$2,$3,$4) RETURNING id", stateHash, adminUserID, accountID, expiresAt).Scan(&id)
	return id, err
}

func (r *BaiduNetdiskRepository) ConsumeAuthState(ctx context.Context, stateHash string, now time.Time) (BaiduNetdiskAuthSession, error) {
	if err := r.available(); err != nil {
		return BaiduNetdiskAuthSession{}, err
	}
	var result BaiduNetdiskAuthSession
	var accountID sql.NullInt64
	var consumedAt sql.NullTime
	err := r.db.QueryRowContext(ctx, "UPDATE baidu_netdisk_auth_sessions SET consumed_at = $2, updated_at = $2 WHERE state_hash = $1 AND consumed_at IS NULL AND expires_at > $2 RETURNING id, state_hash, admin_user_id, account_id, expires_at, consumed_at", stateHash, now).
		Scan(&result.ID, &result.StateHash, &result.AdminUserID, &accountID, &result.ExpiresAt, &consumedAt)
	if err != nil {
		return BaiduNetdiskAuthSession{}, err
	}
	if accountID.Valid {
		result.AccountID = &accountID.Int64
	}
	if consumedAt.Valid {
		result.ConsumedAt = &consumedAt.Time
	}
	return result, nil
}

func (r *BaiduNetdiskRepository) ConsumeAuthStateForAdmin(ctx context.Context, stateHash string, adminUserID int64, now time.Time) (BaiduNetdiskAuthSession, error) {
	if err := r.available(); err != nil {
		return BaiduNetdiskAuthSession{}, err
	}
	var result BaiduNetdiskAuthSession
	var accountID sql.NullInt64
	var consumedAt sql.NullTime
	err := r.db.QueryRowContext(ctx, "UPDATE baidu_netdisk_auth_sessions SET consumed_at = $3, updated_at = $3 WHERE state_hash = $1 AND admin_user_id = $2 AND consumed_at IS NULL AND expires_at > $3 RETURNING id, state_hash, admin_user_id, account_id, expires_at, consumed_at", stateHash, adminUserID, now).
		Scan(&result.ID, &result.StateHash, &result.AdminUserID, &accountID, &result.ExpiresAt, &consumedAt)
	if err != nil {
		return BaiduNetdiskAuthSession{}, err
	}
	if accountID.Valid {
		result.AccountID = &accountID.Int64
	}
	if consumedAt.Valid {
		result.ConsumedAt = &consumedAt.Time
	}
	return result, nil
}

// ClaimAccountLease grants one account worker a lease while preserving manual
// enabled/auth-status gates. A zero affected row means another worker won.
func (r *BaiduNetdiskRepository) ClaimAccountLease(ctx context.Context, accountID int64, owner string, expiresAt time.Time) (bool, error) {
	if err := r.available(); err != nil {
		return false, err
	}
	result, err := r.db.ExecContext(ctx, "UPDATE baidu_netdisk_accounts SET lease_owner = $2, lease_expires_at = $3, version = version + 1, updated_at = NOW() WHERE id = $1 AND enabled = TRUE AND auth_status = 'authorized' AND (lease_expires_at IS NULL OR lease_expires_at < NOW() OR lease_owner = $2)", accountID, owner, expiresAt)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	return affected == 1, err
}

func (r *BaiduNetdiskRepository) ReleaseAccountLease(ctx context.Context, accountID int64, owner string) error {
	if err := r.available(); err != nil {
		return err
	}
	_, err := r.db.ExecContext(ctx, "UPDATE baidu_netdisk_accounts SET lease_owner = '', lease_expires_at = NULL, version = version + 1, updated_at = NOW() WHERE id = $1 AND lease_owner = $2", accountID, owner)
	return err
}

func (r *BaiduNetdiskRepository) String() string {
	if r == nil || r.db == nil {
		return "BaiduNetdiskRepository(unavailable)"
	}
	return fmt.Sprintf("BaiduNetdiskRepository(%p)", r.db)
}
