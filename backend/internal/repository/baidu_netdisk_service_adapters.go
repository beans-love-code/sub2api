package repository

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/internal/util/logredact"
)

// These adapters deliberately expose service-level records while preserving
// the low-level repositories used by the persistence tests. Keeping the
// translation here prevents handlers and workers from knowing SQL names.
type baiduAccountServiceAdapter struct{ repo *BaiduNetdiskRepository }
type baiduModelGroupServiceAdapter struct{ db *sql.DB }
type baiduUploadServiceAdapter struct {
	db                *sql.DB
	trustedUploadRoot string
	inspectRetryFile  func(string, int64, string) (baiduRetryArchiveInspection, error)
	renameRetryFileAt baiduRetryRenameAtFunc
	removeRetryFileAt baiduRetryRemoveAtFunc
}

var _ service.BaiduNetdiskUploadQueueRepository = (*baiduUploadServiceAdapter)(nil)

var (
	_ service.BaiduNetdiskUploadBatchPlanningRepository = (*baiduUploadServiceAdapter)(nil)
	_ service.BaiduNetdiskPackagingLeaseRepository      = (*baiduUploadServiceAdapter)(nil)
	_ service.BaiduNetdiskUploadJobLeaseRenewer         = (*baiduUploadServiceAdapter)(nil)
	_ service.BaiduNetdiskUploadCheckpointRepository    = (*baiduUploadServiceAdapter)(nil)
	_ service.BaiduNetdiskUploadArchiveUsageRepository  = (*baiduUploadServiceAdapter)(nil)
	_ service.BaiduNetdiskQuotaRepository               = (*baiduAccountServiceAdapter)(nil)
)

const baiduUploadItemColumns = "id,audit_file_id,source_audit_file_id,source_request_id,model_group_id,target_account_id,model_name,remote_dir,source_file_path,source_storage_node_id,source_storage_volume_id,source_file_size,source_file_sha256,source_created_at,routing_status,routing_attempt_count,routing_last_error,routing_next_retry_at,status,attempt_count,last_error,cleanup_status,cleanup_attempt_count,cleanup_last_error,cleanup_next_retry_at,cleanup_lease_owner,cleanup_lease_expires_at,cleaned_at,created_at,updated_at"
const baiduUploadJobColumns = "j.id,j.target_account_id,COALESCE(j.model_group_id,item_summary.model_group_id),j.remote_path,j.local_path,j.baidu_upload_id,j.file_size,j.sha256,j.status,j.attempt_count,j.lease_owner,j.lease_expires_at,j.last_error,j.created_at,j.updated_at,j.file_count,j.source_bytes,TO_CHAR(j.source_date,'YYYY-MM-DD'),j.remote_dir_snapshot,j.archive_version,j.plan_key,j.failure_phase,item_summary.item_id,item_summary.model_name,item_summary.cleanup_status,item_summary.cleanup_attempt_count,item_summary.cleanup_last_error,item_summary.cleaned_at,item_summary.cleanup_waiting_count,item_summary.cleanup_pending_count,item_summary.cleanup_completed_count"
const baiduUploadJobItemsAggregateJoin = ` LEFT JOIN LATERAL (SELECT CASE WHEN COUNT(*)=1 THEN MIN(upload_item.id) END AS item_id,CASE WHEN COUNT(DISTINCT upload_item.model_name)=1 THEN MIN(upload_item.model_name) END AS model_name,MIN(upload_item.model_group_id) AS model_group_id,CASE WHEN COUNT(*)>0 AND COUNT(*) FILTER (WHERE upload_item.cleanup_status='completed')=COUNT(*) THEN 'completed' WHEN COUNT(*) FILTER (WHERE upload_item.cleanup_status='pending')>0 THEN 'pending' ELSE 'waiting' END AS cleanup_status,COALESCE(SUM(upload_item.cleanup_attempt_count),0) AS cleanup_attempt_count,COALESCE(MAX(NULLIF(upload_item.cleanup_last_error,'')),'') AS cleanup_last_error,MAX(upload_item.cleaned_at) AS cleaned_at,COUNT(*) FILTER (WHERE upload_item.cleanup_status='waiting') AS cleanup_waiting_count,COUNT(*) FILTER (WHERE upload_item.cleanup_status='pending') AS cleanup_pending_count,COUNT(*) FILTER (WHERE upload_item.cleanup_status='completed') AS cleanup_completed_count FROM request_audit_upload_items upload_item WHERE upload_item.job_id=j.id) item_summary ON TRUE`

type baiduUploadItemScanner interface {
	Scan(...any) error
}

var (
	baiduBearerCredentialPattern = regexp.MustCompile(`(?i)\bBearer\s+[^\s,;]+`)
	baiduAbsolutePathPattern     = regexp.MustCompile(`(^|[\s("'=])(/[^\s,;)"']+)`)
)

func ProvideBaiduNetdiskAccountRepository(repo *BaiduNetdiskRepository) service.BaiduNetdiskAccountRepository {
	return &baiduAccountServiceAdapter{repo: repo}
}

func ProvideBaiduNetdiskConfigMigrationRepository(repo *BaiduNetdiskRepository) service.BaiduNetdiskConfigMigrationRepository {
	return &baiduAccountServiceAdapter{repo: repo}
}

func ProvideBaiduNetdiskModelGroupRepository(db *sql.DB) service.BaiduNetdiskModelGroupRepository {
	return &baiduModelGroupServiceAdapter{db: db}
}

func ProvideBaiduNetdiskUploadRepository(repo *RequestAuditUploadRepository, cfg *config.Config) service.BaiduNetdiskUploadRepository {
	trustedUploadRoot := "data/request-audit-upload"
	if cfg != nil && strings.TrimSpace(cfg.BaiduNetdisk.LocalRootDir) != "" {
		trustedUploadRoot = cfg.BaiduNetdisk.LocalRootDir
	}
	if absoluteRoot, err := filepath.Abs(filepath.Clean(trustedUploadRoot)); err == nil {
		trustedUploadRoot = absoluteRoot
	}
	adapter := &baiduUploadServiceAdapter{trustedUploadRoot: trustedUploadRoot}
	if repo != nil {
		adapter.db = repo.db
	}
	return adapter
}

func (r *baiduUploadServiceAdapter) TrustedUploadRoot() string {
	if r == nil {
		return ""
	}
	return r.trustedUploadRoot
}

func (r *baiduUploadServiceAdapter) OpenUploadArchive(localPath string) (*os.File, error) {
	if r == nil {
		return nil, errors.New("upload repository is unavailable")
	}
	target, err := resolveTrustedBaiduArchiveTarget(r.trustedUploadRoot, localPath)
	if err != nil {
		return nil, err
	}
	return openBaiduRetryArchive(target)
}

func (r *baiduUploadServiceAdapter) RemoveUploadArchive(localPath string) error {
	target, err := resolveTrustedBaiduArchiveTarget(r.trustedUploadRoot, localPath)
	if err != nil {
		return err
	}
	file, err := openBaiduRetryArchive(target)
	if err != nil {
		return err
	}
	info, err := file.Stat()
	closeErr := file.Close()
	if err != nil || closeErr != nil {
		return errors.Join(err, closeErr)
	}
	return removeBaiduRetryCorruptArchive(target, baiduRetryArchiveInspection{State: baiduRetryArchiveCorrupt, Info: info}, renameBaiduRetryFileAt, removeBaiduRetryFileAt)
}

func (a *baiduAccountServiceAdapter) Create(ctx context.Context, name string) (service.BaiduNetdiskAccount, error) {
	if a == nil || a.repo == nil {
		return service.BaiduNetdiskAccount{}, errors.New("baidu netdisk repository is unavailable")
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return service.BaiduNetdiskAccount{}, err
	}
	id, err := a.repo.CreateAccount(ctx, BaiduNetdiskAccountInput{Name: strings.TrimSpace(name), BaiduUID: "pending-" + hex.EncodeToString(raw[:])})
	if err != nil {
		return service.BaiduNetdiskAccount{}, err
	}
	return a.Get(ctx, id)
}

func (a *baiduAccountServiceAdapter) List(ctx context.Context) ([]service.BaiduNetdiskAccount, error) {
	if a == nil || a.repo == nil {
		return nil, errors.New("baidu netdisk repository is unavailable")
	}
	items, err := a.repo.ListAccounts(ctx)
	if err != nil {
		return nil, err
	}
	result := make([]service.BaiduNetdiskAccount, 0, len(items))
	for _, item := range items {
		result = append(result, serviceAccount(item))
	}
	return result, nil
}

func (a *baiduAccountServiceAdapter) Get(ctx context.Context, id int64) (service.BaiduNetdiskAccount, error) {
	items, err := a.List(ctx)
	if err != nil {
		return service.BaiduNetdiskAccount{}, err
	}
	for _, item := range items {
		if item.ID == id {
			return item, nil
		}
	}
	return service.BaiduNetdiskAccount{}, sql.ErrNoRows
}

func (a *baiduAccountServiceAdapter) GetCredential(ctx context.Context, id int64) (service.BaiduNetdiskAccountCredential, error) {
	if a == nil || a.repo == nil {
		return service.BaiduNetdiskAccountCredential{}, errors.New("baidu netdisk repository is unavailable")
	}
	public, err := a.Get(ctx, id)
	if err != nil {
		return service.BaiduNetdiskAccountCredential{}, err
	}
	secret, err := a.repo.GetAccountCredentials(ctx, id)
	if err != nil {
		return service.BaiduNetdiskAccountCredential{}, err
	}
	public.AppKey = secret.AppKey
	public.RedirectURI = secret.RedirectURI
	public.AccountTypeMode = service.BaiduNetdiskAccountTypeMode(secret.AccountTypeMode)
	public.ConfiguredAccountType = secret.ConfiguredAccountType
	public.DetectedAccountType = secret.DetectedAccountType
	public.UploadConcurrency = secret.UploadConcurrency
	public.PartSizeBytes = secret.PartSizeBytes
	public.SecretKeyConfigured = strings.TrimSpace(secret.SecretKeyCiphertext) != ""
	return service.BaiduNetdiskAccountCredential{BaiduNetdiskAccount: public, SecretKeyCiphertext: secret.SecretKeyCiphertext, AccessTokenCiphertext: secret.AccessTokenCiphertext, RefreshTokenCiphertext: secret.RefreshTokenCiphertext, TokenVersion: secret.TokenVersion}, nil
}

func (a *baiduAccountServiceAdapter) UpdateAccountConfig(ctx context.Context, id int64, input service.BaiduNetdiskAccountConfigUpdate, secretKeyCiphertext *string) (bool, error) {
	if a == nil || a.repo == nil {
		return false, errors.New("baidu netdisk repository is unavailable")
	}
	return a.repo.UpdateAccountConfig(ctx, id, input, secretKeyCiphertext)
}

func (a *baiduAccountServiceAdapter) MigrateLegacyConfig(ctx context.Context, input service.BaiduNetdiskLegacyConfigMigrationInput) error {
	if a == nil || a.repo == nil {
		return errors.New("baidu netdisk repository is unavailable")
	}
	return a.repo.MigrateLegacyConfig(ctx, input)
}

func (a *baiduAccountServiceAdapter) FindByUID(ctx context.Context, uid string) (service.BaiduNetdiskAccount, error) {
	if a == nil || a.repo == nil || a.repo.db == nil {
		return service.BaiduNetdiskAccount{}, errors.New("baidu netdisk repository is unavailable")
	}
	row := a.repo.db.QueryRowContext(ctx, `SELECT id,name,baidu_uid,remote_root,enabled,auth_status,token_expires_at,last_error,quota_total,quota_used,created_at,updated_at FROM baidu_netdisk_accounts WHERE baidu_uid=$1`, strings.TrimSpace(uid))
	return scanServiceAccount(row)
}

func (a *baiduAccountServiceAdapter) SaveAuthorization(ctx context.Context, id int64, uid, accessCipher, refreshCipher string, expiresAt time.Time, quotaTotal, quotaUsed int64) error {
	if a == nil || a.repo == nil || a.repo.db == nil {
		return errors.New("baidu netdisk repository is unavailable")
	}
	_, err := a.repo.db.ExecContext(ctx, `UPDATE baidu_netdisk_accounts SET baidu_uid=$1,access_token_ciphertext=$2,refresh_token_ciphertext=$3,token_expires_at=$4,token_version=token_version+1,auth_status='authorized',enabled=FALSE,disabled_at=NOW(),last_error='',quota_total=$5,quota_used=$6,last_verified_at=NOW(),updated_at=NOW() WHERE id=$7`, uid, accessCipher, refreshCipher, expiresAt, quotaTotal, quotaUsed, id)
	return err
}

func (a *baiduAccountServiceAdapter) SetEnabled(ctx context.Context, id int64, enabled bool) error {
	if a == nil || a.repo == nil || a.repo.db == nil {
		return errors.New("baidu netdisk repository is unavailable")
	}
	if enabled {
		result, err := a.repo.db.ExecContext(ctx, `UPDATE baidu_netdisk_accounts SET enabled=TRUE,disabled_at=NULL,updated_at=NOW() WHERE id=$1 AND auth_status='authorized'`, id)
		if err != nil {
			return err
		}
		count, _ := result.RowsAffected()
		if count == 0 {
			return errors.New("account is not authorized")
		}
		return nil
	}
	_, err := a.repo.db.ExecContext(ctx, `UPDATE baidu_netdisk_accounts SET enabled=FALSE,disabled_at=NOW(),updated_at=NOW() WHERE id=$1`, id)
	return err
}

func (a *baiduAccountServiceAdapter) SetRemoteRoot(ctx context.Context, id int64, remoteRoot string) error {
	if a == nil || a.repo == nil {
		return errors.New("baidu netdisk repository is unavailable")
	}
	return a.repo.UpdateRemoteRoot(ctx, id, remoteRoot)
}

func (a *baiduAccountServiceAdapter) SetStatus(ctx context.Context, id int64, status service.BaiduNetdiskAccountStatus, lastError string) error {
	if a == nil || a.repo == nil || a.repo.db == nil {
		return errors.New("baidu netdisk repository is unavailable")
	}
	_, err := a.repo.db.ExecContext(ctx, `UPDATE baidu_netdisk_accounts SET auth_status=$1,last_error=$2,updated_at=NOW() WHERE id=$3`, status, sanitizeBaiduError(lastError), id)
	return err
}

func (a *baiduAccountServiceAdapter) BeginTokenLease(ctx context.Context, id int64, owner string, until time.Time) (bool, error) {
	if a == nil || a.repo == nil {
		return false, errors.New("baidu netdisk repository is unavailable")
	}
	return a.repo.ClaimAccountLease(ctx, id, owner, until)
}

func (a *baiduAccountServiceAdapter) ClaimAccountLease(ctx context.Context, id int64, owner string, until time.Time) (bool, error) {
	if a == nil || a.repo == nil || a.repo.db == nil {
		return false, errors.New("baidu netdisk repository is unavailable")
	}
	result, err := a.repo.db.ExecContext(ctx, `UPDATE baidu_netdisk_accounts SET lease_owner=$2,lease_expires_at=$3,version=version+1,updated_at=NOW() WHERE id=$1 AND enabled=TRUE AND auth_status='authorized' AND (lease_expires_at IS NULL OR lease_expires_at<NOW() OR lease_owner=$2)`, id, owner, until)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

func (a *baiduAccountServiceAdapter) ReleaseAccountLease(ctx context.Context, id int64, owner string) error {
	if a == nil || a.repo == nil {
		return errors.New("baidu netdisk repository is unavailable")
	}
	return a.repo.ReleaseAccountLease(ctx, id, owner)
}

func (a *baiduAccountServiceAdapter) UpdateTokens(ctx context.Context, id int64, expectedVersion int64, accessCipher, refreshCipher string, expiresAt time.Time) (bool, error) {
	if a == nil || a.repo == nil {
		return false, errors.New("baidu netdisk repository is unavailable")
	}
	return a.repo.UpdateTokenWithVersion(ctx, id, expectedVersion, accessCipher, refreshCipher, expiresAt)
}

func (a *baiduAccountServiceAdapter) UpdateTokensForOwner(ctx context.Context, id int64, expectedVersion int64, accessCipher, refreshCipher string, expiresAt time.Time, owner string) (bool, error) {
	if a == nil || a.repo == nil {
		return false, errors.New("baidu netdisk repository is unavailable")
	}
	return a.repo.UpdateTokenWithVersionForOwner(ctx, id, expectedVersion, accessCipher, refreshCipher, expiresAt, owner)
}

func (a *baiduAccountServiceAdapter) UpdateQuotaForOwner(ctx context.Context, id int64, owner string, expectedTokenVersion, total, used int64, verifiedAt time.Time) (bool, error) {
	if a == nil || a.repo == nil || a.repo.db == nil {
		return false, errors.New("baidu netdisk repository is unavailable")
	}
	owner = strings.TrimSpace(owner)
	if id <= 0 || owner == "" || expectedTokenVersion < 0 || total < 0 || used < 0 || verifiedAt.IsZero() {
		return false, errors.New("owned quota update parameters are invalid")
	}
	result, err := a.repo.db.ExecContext(ctx, `UPDATE baidu_netdisk_accounts SET quota_total=$4,quota_used=$5,last_verified_at=$6,last_error='',version=version+1,updated_at=NOW() WHERE id=$1 AND lease_owner=$2 AND lease_expires_at IS NOT NULL AND lease_expires_at>CLOCK_TIMESTAMP() AND token_version=$3 AND enabled=TRUE AND auth_status='authorized'`, id, owner, expectedTokenVersion, total, used, verifiedAt)
	if err != nil {
		return false, err
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if updated > 1 {
		return false, fmt.Errorf("owned quota update count mismatch: %d", updated)
	}
	return updated == 1, nil
}

func (a *baiduAccountServiceAdapter) CreateAuthSession(ctx context.Context, session service.BaiduNetdiskAuthSession) (int64, error) {
	if a == nil || a.repo == nil {
		return 0, errors.New("baidu netdisk repository is unavailable")
	}
	return a.repo.CreateAuthSession(ctx, session.StateHash, session.AdminID, session.AccountID, session.ExpiresAt)
}

func (a *baiduAccountServiceAdapter) ConsumeAuthSession(ctx context.Context, stateHash string, now time.Time) (service.BaiduNetdiskAuthSession, error) {
	if a == nil || a.repo == nil {
		return service.BaiduNetdiskAuthSession{}, errors.New("baidu netdisk repository is unavailable")
	}
	item, err := a.repo.ConsumeAuthState(ctx, stateHash, now)
	if err != nil {
		return service.BaiduNetdiskAuthSession{}, err
	}
	return service.BaiduNetdiskAuthSession{ID: item.ID, StateHash: item.StateHash, AdminID: item.AdminUserID, AccountID: item.AccountID, ExpiresAt: item.ExpiresAt, Consumed: item.ConsumedAt != nil}, nil
}

func (a *baiduAccountServiceAdapter) ConsumeAuthSessionForAdmin(ctx context.Context, stateHash string, adminID int64, now time.Time) (service.BaiduNetdiskAuthSession, error) {
	if a == nil || a.repo == nil {
		return service.BaiduNetdiskAuthSession{}, errors.New("baidu netdisk repository is unavailable")
	}
	item, err := a.repo.ConsumeAuthStateForAdmin(ctx, stateHash, adminID, now)
	if err != nil {
		return service.BaiduNetdiskAuthSession{}, err
	}
	return service.BaiduNetdiskAuthSession{ID: item.ID, StateHash: item.StateHash, AdminID: item.AdminUserID, AccountID: item.AccountID, ExpiresAt: item.ExpiresAt, Consumed: item.ConsumedAt != nil}, nil
}

func serviceAccount(item BaiduNetdiskAccountListItem) service.BaiduNetdiskAccount {
	return service.BaiduNetdiskAccount{ID: item.ID, Name: item.Name, UID: item.BaiduUID, AppKey: item.AppKey, SecretKeyConfigured: item.SecretKeyConfigured, RedirectURI: item.RedirectURI, AccountTypeMode: service.BaiduNetdiskAccountTypeMode(item.AccountTypeMode), ConfiguredAccountType: item.ConfiguredAccountType, DetectedAccountType: item.DetectedAccountType, UploadConcurrency: item.UploadConcurrency, PartSizeBytes: item.PartSizeBytes, RemoteRoot: item.RemoteRoot, Enabled: item.Enabled, Status: service.BaiduNetdiskAccountStatus(item.AuthStatus), TokenExpiresAt: item.TokenExpiresAt, LastError: item.LastError, QuotaTotal: item.QuotaTotal, QuotaUsed: item.QuotaUsed, QuotaRemaining: service.BaiduNetdiskQuotaRemaining(item.QuotaTotal, item.QuotaUsed), CreatedAt: item.CreatedAt, UpdatedAt: item.UpdatedAt, Version: item.Version}
}

type baiduServiceRowScanner interface{ Scan(...any) error }

func scanServiceAccount(row baiduServiceRowScanner) (service.BaiduNetdiskAccount, error) {
	var item service.BaiduNetdiskAccount
	var expires sql.NullTime
	err := row.Scan(&item.ID, &item.Name, &item.UID, &item.RemoteRoot, &item.Enabled, &item.Status, &expires, &item.LastError, &item.QuotaTotal, &item.QuotaUsed, &item.CreatedAt, &item.UpdatedAt)
	if expires.Valid {
		item.TokenExpiresAt = &expires.Time
	}
	item.QuotaRemaining = service.BaiduNetdiskQuotaRemaining(item.QuotaTotal, item.QuotaUsed)
	return item, err
}

func sanitizeBaiduError(value string) string {
	value = logredact.RedactText(strings.TrimSpace(value), "token", "secret", "credential", "api_key", "apikey")
	value = baiduBearerCredentialPattern.ReplaceAllString(value, "Bearer ***")
	value = baiduAbsolutePathPattern.ReplaceAllString(value, "$1<path>")
	value = strings.ToValidUTF8(value, "")
	if len(value) > 1000 {
		end := 1000
		for end > 0 && !utf8.RuneStart(value[end]) {
			end--
		}
		value = value[:end]
	}
	return value
}

func (r *baiduModelGroupServiceAdapter) Create(ctx context.Context, group service.BaiduNetdiskModelGroup) (service.BaiduNetdiskModelGroup, error) {
	return r.save(ctx, group, false)
}
func (r *baiduModelGroupServiceAdapter) Update(ctx context.Context, group service.BaiduNetdiskModelGroup) (service.BaiduNetdiskModelGroup, error) {
	return r.save(ctx, group, true)
}

func (r *baiduModelGroupServiceAdapter) save(ctx context.Context, group service.BaiduNetdiskModelGroup, update bool) (service.BaiduNetdiskModelGroup, error) {
	if r == nil || r.db == nil {
		return service.BaiduNetdiskModelGroup{}, errors.New("model group repository is unavailable")
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return service.BaiduNetdiskModelGroup{}, err
	}
	defer tx.Rollback()
	if update {
		result, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_model_groups SET name=$1,target_account_id=$2,remote_dir=$3,enabled=$4,updated_at=NOW() WHERE id=$5`, group.Name, group.AccountID, group.RemoteDir, group.Enabled, group.ID)
		if err != nil {
			return service.BaiduNetdiskModelGroup{}, err
		}
		count, _ := result.RowsAffected()
		if count == 0 {
			return service.BaiduNetdiskModelGroup{}, sql.ErrNoRows
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM request_audit_upload_group_models WHERE group_id=$1`, group.ID); err != nil {
			return service.BaiduNetdiskModelGroup{}, err
		}
	} else if err := tx.QueryRowContext(ctx, `INSERT INTO request_audit_upload_model_groups (name,target_account_id,remote_dir,enabled) VALUES ($1,$2,$3,$4) RETURNING id,created_at,updated_at`, group.Name, group.AccountID, group.RemoteDir, group.Enabled).Scan(&group.ID, &group.CreatedAt, &group.UpdatedAt); err != nil {
		return service.BaiduNetdiskModelGroup{}, err
	}
	for _, model := range group.Models {
		if _, err := tx.ExecContext(ctx, `INSERT INTO request_audit_upload_group_models (group_id,model_name) VALUES ($1,$2)`, group.ID, model); err != nil {
			return service.BaiduNetdiskModelGroup{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return service.BaiduNetdiskModelGroup{}, err
	}
	return group, nil
}

func (r *baiduModelGroupServiceAdapter) Delete(ctx context.Context, id int64) error {
	if r == nil || r.db == nil {
		return errors.New("model group repository is unavailable")
	}
	_, err := r.db.ExecContext(ctx, `DELETE FROM request_audit_upload_model_groups WHERE id=$1`, id)
	return err
}

func (r *baiduModelGroupServiceAdapter) List(ctx context.Context) ([]service.BaiduNetdiskModelGroup, error) {
	if r == nil || r.db == nil {
		return nil, errors.New("model group repository is unavailable")
	}
	rows, err := r.db.QueryContext(ctx, `SELECT g.id,g.name,g.target_account_id,g.remote_dir,g.enabled,g.created_at,g.updated_at,COALESCE(string_agg(m.model_name,E'\n' ORDER BY m.model_name),'') FROM request_audit_upload_model_groups g LEFT JOIN request_audit_upload_group_models m ON m.group_id=g.id GROUP BY g.id ORDER BY g.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]service.BaiduNetdiskModelGroup, 0)
	for rows.Next() {
		var item service.BaiduNetdiskModelGroup
		var raw string
		if err := rows.Scan(&item.ID, &item.Name, &item.AccountID, &item.RemoteDir, &item.Enabled, &item.CreatedAt, &item.UpdatedAt, &raw); err != nil {
			return nil, err
		}
		if raw != "" {
			item.Models = strings.Split(raw, "\n")
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

func (r *baiduModelGroupServiceAdapter) FindByModel(ctx context.Context, model string) (service.BaiduNetdiskModelGroup, error) {
	if r == nil || r.db == nil {
		return service.BaiduNetdiskModelGroup{}, errors.New("model group repository is unavailable")
	}
	var item service.BaiduNetdiskModelGroup
	err := r.db.QueryRowContext(ctx, `SELECT g.id,g.name,g.target_account_id,g.remote_dir,g.enabled,g.created_at,g.updated_at FROM request_audit_upload_group_models m JOIN request_audit_upload_model_groups g ON g.id=m.group_id WHERE m.model_name=$1`, strings.TrimSpace(model)).Scan(&item.ID, &item.Name, &item.AccountID, &item.RemoteDir, &item.Enabled, &item.CreatedAt, &item.UpdatedAt)
	if err == nil {
		item.Models = []string{strings.TrimSpace(model)}
	}
	return item, err
}

func (r *baiduUploadServiceAdapter) EnsureItem(ctx context.Context, item service.BaiduNetdiskUploadItem) (service.BaiduNetdiskUploadItem, error) {
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadItem{}, errors.New("upload repository is unavailable")
	}
	if item.SourceAuditFileID <= 0 {
		item.SourceAuditFileID = item.AuditFileID
	}
	if item.CleanupStatus == "" {
		item.CleanupStatus = service.BaiduCleanupWaiting
	}
	var id int64
	err := r.db.QueryRowContext(ctx, `INSERT INTO request_audit_upload_items (audit_file_id,source_audit_file_id,source_request_id,source_file_path,source_storage_node_id,source_storage_volume_id,source_file_size,source_file_sha256,model_name,model_group_id,target_account_id,remote_dir,status,cleanup_status) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) ON CONFLICT (audit_file_id) DO UPDATE SET source_audit_file_id=COALESCE(request_audit_upload_items.source_audit_file_id,EXCLUDED.source_audit_file_id),source_request_id=CASE WHEN request_audit_upload_items.source_request_id='' THEN EXCLUDED.source_request_id ELSE request_audit_upload_items.source_request_id END,source_file_path=CASE WHEN request_audit_upload_items.source_file_path='' THEN EXCLUDED.source_file_path ELSE request_audit_upload_items.source_file_path END,source_storage_node_id=CASE WHEN request_audit_upload_items.source_storage_node_id='' THEN EXCLUDED.source_storage_node_id ELSE request_audit_upload_items.source_storage_node_id END,source_storage_volume_id=CASE WHEN request_audit_upload_items.source_storage_volume_id='' THEN EXCLUDED.source_storage_volume_id ELSE request_audit_upload_items.source_storage_volume_id END,source_file_size=CASE WHEN request_audit_upload_items.source_file_size=0 THEN EXCLUDED.source_file_size ELSE request_audit_upload_items.source_file_size END,source_file_sha256=CASE WHEN request_audit_upload_items.source_file_sha256='' THEN EXCLUDED.source_file_sha256 ELSE request_audit_upload_items.source_file_sha256 END RETURNING id`, item.AuditFileID, item.SourceAuditFileID, item.SourceRequestID, item.SourcePath, item.SourceStorageNodeID, item.SourceStorageVolumeID, item.SourceSize, item.SourceSHA256, item.ModelName, item.ModelGroupID, item.AccountID, item.RemoteDir, item.Status, item.CleanupStatus).Scan(&id)
	if err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}
	return r.getItem(ctx, id)
}

func (r *baiduUploadServiceAdapter) LoadAllocationCursor(ctx context.Context) (int64, error) {
	if r == nil || r.db == nil {
		return 0, errors.New("upload repository is unavailable")
	}
	var cursor int64
	err := r.db.QueryRowContext(ctx, `SELECT cursor FROM request_audit_upload_scan_state WHERE id=1`).Scan(&cursor)
	return cursor, err
}

func (r *baiduUploadServiceAdapter) AllocateAndAdvance(ctx context.Context, expectedCursor int64, file requestaudit.FileIndex, route service.BaiduNetdiskUploadRoute) (service.BaiduNetdiskUploadItem, error) {
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadItem{}, errors.New("upload repository is unavailable")
	}
	return NewRequestAuditUploadRepository(r.db).AllocateAndAdvance(ctx, expectedCursor, file, route)
}

func (r *baiduUploadServiceAdapter) CreateOrGetActiveRound(ctx context.Context, trigger service.BaiduNetdiskUploadRoundTrigger, adminUserID *int64) (service.BaiduNetdiskUploadRound, bool, error) {
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadRound{}, false, errors.New("upload repository is unavailable")
	}
	return NewRequestAuditUploadRepository(r.db).CreateOrGetActiveRound(ctx, trigger, adminUserID)
}

func (r *baiduUploadServiceAdapter) GetUploadRound(ctx context.Context, id int64) (service.BaiduNetdiskUploadRound, error) {
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadRound{}, errors.New("upload repository is unavailable")
	}
	return NewRequestAuditUploadRepository(r.db).GetUploadRound(ctx, id)
}

func (r *baiduUploadServiceAdapter) GetActiveUploadRound(ctx context.Context) (service.BaiduNetdiskUploadRound, bool, error) {
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadRound{}, false, errors.New("upload repository is unavailable")
	}
	return NewRequestAuditUploadRepository(r.db).GetActiveUploadRound(ctx)
}

func (r *baiduUploadServiceAdapter) GetLatestFailedAutomaticUploadRound(ctx context.Context) (service.BaiduNetdiskUploadRound, bool, error) {
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadRound{}, false, errors.New("upload repository is unavailable")
	}
	return NewRequestAuditUploadRepository(r.db).GetLatestFailedAutomaticUploadRound(ctx)
}

func (r *baiduUploadServiceAdapter) UpdateUploadRound(ctx context.Context, id int64, update service.BaiduNetdiskUploadRoundUpdate) (service.BaiduNetdiskUploadRound, error) {
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadRound{}, errors.New("upload repository is unavailable")
	}
	return NewRequestAuditUploadRepository(r.db).UpdateUploadRound(ctx, id, update)
}

func (r *baiduUploadServiceAdapter) RefreshUploadRoundProgress(ctx context.Context, id int64) (service.BaiduNetdiskUploadRound, error) {
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadRound{}, errors.New("upload repository is unavailable")
	}
	return NewRequestAuditUploadRepository(r.db).RefreshUploadRoundProgress(ctx, id)
}

func (r *baiduUploadServiceAdapter) AllocateAndAdvanceRound(ctx context.Context, roundID, expectedCursor, maxAuditFileID int64, file requestaudit.FileIndex, route service.BaiduNetdiskUploadRoute) (service.BaiduNetdiskUploadItem, error) {
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadItem{}, errors.New("upload repository is unavailable")
	}
	return NewRequestAuditUploadRepository(r.db).AllocateAndAdvanceRound(ctx, roundID, expectedCursor, maxAuditFileID, file, route)
}

func (r *baiduUploadServiceAdapter) RouteUnmatched(ctx context.Context, routes map[string]service.BaiduNetdiskUploadRoute, limit int) (service.BaiduNetdiskUploadRoutingResult, error) {
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadRoutingResult{}, errors.New("upload repository is unavailable")
	}
	return NewRequestAuditUploadRepository(r.db).RouteUnmatched(ctx, routes, limit)
}

func (r *baiduUploadServiceAdapter) CountUnmatchedByModel(ctx context.Context) (map[string]int64, error) {
	if r == nil || r.db == nil {
		return nil, errors.New("upload repository is unavailable")
	}
	rows, err := r.db.QueryContext(ctx, `SELECT model_name,COUNT(*) FROM request_audit_upload_items WHERE routing_status='unmatched' GROUP BY model_name ORDER BY model_name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make(map[string]int64)
	for rows.Next() {
		var model string
		var count int64
		if err := rows.Scan(&model, &count); err != nil {
			return nil, err
		}
		result[model] = count
	}
	return result, rows.Err()
}

func (r *baiduUploadServiceAdapter) getItem(ctx context.Context, id int64) (service.BaiduNetdiskUploadItem, error) {
	return scanBaiduUploadItem(r.db.QueryRowContext(ctx, `SELECT `+baiduUploadItemColumns+` FROM request_audit_upload_items WHERE id=$1`, id))
}

func (r *baiduUploadServiceAdapter) ListItems(ctx context.Context, accountID int64, statuses []service.BaiduNetdiskUploadItemStatus, limit int) ([]service.BaiduNetdiskUploadItem, error) {
	if r == nil || r.db == nil {
		return nil, errors.New("upload repository is unavailable")
	}
	if limit <= 0 {
		limit = 100
	}
	args := make([]any, 0, len(statuses)+2)
	clauses := []string{`routing_status='routed'`}
	query := `SELECT ` + baiduUploadItemColumns + ` FROM request_audit_upload_items`
	if accountID > 0 {
		args = append(args, accountID)
		clauses = append(clauses, fmt.Sprintf("target_account_id=$%d", len(args)))
	}
	if len(statuses) > 0 {
		marks := make([]string, len(statuses))
		for i, status := range statuses {
			args = append(args, string(status))
			marks[i] = fmt.Sprintf("$%d", len(args))
		}
		clauses = append(clauses, `status IN (`+strings.Join(marks, ",")+`)`)
	}
	query += ` WHERE ` + strings.Join(clauses, ` AND `)
	args = append(args, limit)
	query += ` ORDER BY id LIMIT $` + fmt.Sprint(len(args))
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanBaiduUploadItems(rows)
}

func (r *baiduUploadServiceAdapter) ListItemsAfterID(ctx context.Context, accountID, afterID int64, statuses []service.BaiduNetdiskUploadItemStatus, limit int) ([]service.BaiduNetdiskUploadItem, error) {
	if r == nil || r.db == nil {
		return nil, errors.New("upload repository is unavailable")
	}
	if limit <= 0 {
		limit = 100
	}
	args := make([]any, 0, len(statuses)+3)
	clauses := []string{`routing_status='routed'`, "id>$1"}
	args = append(args, afterID)
	if accountID > 0 {
		args = append(args, accountID)
		clauses = append(clauses, fmt.Sprintf("target_account_id=$%d", len(args)))
	}
	if len(statuses) > 0 {
		marks := make([]string, len(statuses))
		for i, status := range statuses {
			args = append(args, string(status))
			marks[i] = fmt.Sprintf("$%d", len(args))
		}
		clauses = append(clauses, `status IN (`+strings.Join(marks, ",")+")")
	}
	args = append(args, limit)
	query := `SELECT ` + baiduUploadItemColumns + ` FROM request_audit_upload_items WHERE ` + strings.Join(clauses, ` AND `) + ` ORDER BY id LIMIT $` + fmt.Sprint(len(args))
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanBaiduUploadItems(rows)
}

func (r *baiduUploadServiceAdapter) UpdateItem(ctx context.Context, item service.BaiduNetdiskUploadItem, expected service.BaiduNetdiskUploadItemStatus) (bool, error) {
	if r == nil || r.db == nil {
		return false, errors.New("upload repository is unavailable")
	}
	result, err := r.db.ExecContext(ctx, `UPDATE request_audit_upload_items SET status=$1,attempt_count=$2,last_error=$3,updated_at=NOW(),uploaded_at=CASE WHEN $1='uploaded' THEN NOW() ELSE uploaded_at END WHERE id=$4 AND status=$5`, item.Status, item.Attempts, sanitizeBaiduError(item.LastError), item.ID, expected)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

func (r *baiduUploadServiceAdapter) CreateJob(ctx context.Context, job service.BaiduNetdiskUploadJob) (service.BaiduNetdiskUploadJob, error) {
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadJob{}, errors.New("upload repository is unavailable")
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, err
	}
	defer tx.Rollback()
	var priorID sql.NullInt64
	if err := tx.QueryRowContext(ctx, `SELECT job_id FROM request_audit_upload_items WHERE id=$1 AND routing_status='routed' FOR UPDATE`, job.ItemID).Scan(&priorID); err != nil {
		return service.BaiduNetdiskUploadJob{}, err
	}
	if priorID.Valid {
		requested := job
		job, err = scanBaiduUploadJob(tx.QueryRowContext(ctx, `SELECT `+baiduUploadJobColumns+` FROM request_audit_upload_jobs j`+baiduUploadJobItemsAggregateJoin+` WHERE j.id=$1`, priorID.Int64))
		if err != nil {
			return service.BaiduNetdiskUploadJob{}, err
		}
		if job.Status != service.BaiduUploadJobCompleted {
			var requestedModelGroupID any
			if requested.ModelGroupID > 0 {
				requestedModelGroupID = requested.ModelGroupID
			}
			updateResult, updateErr := tx.ExecContext(ctx, `UPDATE request_audit_upload_jobs SET target_account_id=$1,model_group_id=$2,local_path=$3,file_size=$4,sha256=$5,remote_path=$6,baidu_upload_id=$7,status=$8,attempt_count=GREATEST(attempt_count,$9),lease_owner='',lease_expires_at=NULL,last_error=$10,completed_at=NULL,updated_at=NOW() WHERE id=$11 AND status <> 'completed' AND (status <> 'uploading' OR lease_expires_at IS NULL OR lease_expires_at<NOW())`, requested.AccountID, requestedModelGroupID, requested.LocalPath, requested.Size, requested.SHA256, requested.RemotePath, requested.UploadID, requested.Status, requested.Attempts, sanitizeBaiduError(requested.LastError), job.ID)
			if updateErr != nil {
				return service.BaiduNetdiskUploadJob{}, updateErr
			}
			updated, rowsErr := updateResult.RowsAffected()
			if rowsErr != nil {
				return service.BaiduNetdiskUploadJob{}, rowsErr
			}
			if updated == 1 {
				if _, err := tx.ExecContext(ctx, `DELETE FROM request_audit_upload_job_parts WHERE job_id=$1`, job.ID); err != nil {
					return service.BaiduNetdiskUploadJob{}, err
				}
				job.AccountID = requested.AccountID
				job.ModelGroupID = requested.ModelGroupID
				job.RemotePath = requested.RemotePath
				job.LocalPath = requested.LocalPath
				job.Size = requested.Size
				job.SHA256 = requested.SHA256
				job.UploadID = requested.UploadID
				job.Status = requested.Status
				job.LeaseOwner = ""
				job.LeaseUntil = nil
				job.LastError = requested.LastError
				job.UpdatedAt = time.Now()
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_items SET status='packaged',updated_at=NOW() WHERE id=$1 AND status IN ('pending','failed','packaged')`, job.ItemID); err != nil {
			return service.BaiduNetdiskUploadJob{}, err
		}
		if err := tx.Commit(); err != nil {
			return service.BaiduNetdiskUploadJob{}, err
		}
		return job, nil
	}
	var modelGroupID any
	if job.ModelGroupID > 0 {
		modelGroupID = job.ModelGroupID
	}
	var (
		sourceAuditFileID int64
		sourceSHA256      string
		sourceBytes       int64
		sourceCreatedAt   time.Time
		remoteDir         string
	)
	err = tx.QueryRowContext(ctx, `SELECT source_audit_file_id,source_file_sha256,source_file_size,COALESCE(source_created_at,created_at),remote_dir FROM request_audit_upload_items WHERE id=$1`, job.ItemID).
		Scan(&sourceAuditFileID, &sourceSHA256, &sourceBytes, &sourceCreatedAt, &remoteDir)
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, err
	}
	planKey, err := service.BuildBaiduNetdiskUploadPlanKey(service.BaiduNetdiskUploadPlan{
		ArchiveVersion: 1,
		AccountID:      job.AccountID,
		ModelGroupID:   job.ModelGroupID,
		RemoteDir:      remoteDir,
		SourceDate:     sourceCreatedAt,
		Sources: []service.BaiduNetdiskUploadPlanSource{
			{SourceAuditFileID: sourceAuditFileID, SHA256: sourceSHA256},
		},
	})
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, err
	}
	remoteDirSnapshot := path.Clean(strings.TrimSpace(strings.ReplaceAll(remoteDir, `\`, `/`)))
	sourceDate := sourceCreatedAt.UTC().Format("2006-01-02")
	err = tx.QueryRowContext(ctx, `INSERT INTO request_audit_upload_jobs (target_account_id,model_group_id,local_path,file_size,sha256,remote_path,baidu_upload_id,status,file_count,source_bytes,source_date,remote_dir_snapshot,archive_version,plan_key,failure_phase,round_id) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,(SELECT round_id FROM request_audit_upload_items WHERE id=$16)) RETURNING id,created_at,updated_at`, job.AccountID, modelGroupID, job.LocalPath, job.Size, job.SHA256, job.RemotePath, job.UploadID, job.Status, 1, sourceBytes, sourceDate, remoteDirSnapshot, 1, planKey, service.BaiduUploadFailureNone, job.ItemID).Scan(&job.ID, &job.CreatedAt, &job.UpdatedAt)
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE request_audit_upload_items SET job_id=$1,status='packaged',updated_at=NOW() WHERE id=$2`, job.ID, job.ItemID); err != nil {
		return service.BaiduNetdiskUploadJob{}, err
	}
	job, err = scanBaiduUploadJob(tx.QueryRowContext(ctx, `SELECT `+baiduUploadJobColumns+` FROM request_audit_upload_jobs j`+baiduUploadJobItemsAggregateJoin+` WHERE j.id=$1`, job.ID))
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, err
	}
	if err = tx.Commit(); err != nil {
		return service.BaiduNetdiskUploadJob{}, err
	}
	return job, nil
}

func (r *baiduUploadServiceAdapter) ListJobs(ctx context.Context, accountID int64, statuses []service.BaiduNetdiskUploadJobStatus, limit int) ([]service.BaiduNetdiskUploadJob, error) {
	if r == nil || r.db == nil {
		return nil, errors.New("upload repository is unavailable")
	}
	if limit <= 0 {
		limit = 100
	}
	args := make([]any, 0, len(statuses)+2)
	clauses := make([]string, 0, 2)
	query := `SELECT ` + baiduUploadJobColumns + ` FROM request_audit_upload_jobs j` + baiduUploadJobItemsAggregateJoin
	if accountID > 0 {
		args = append(args, accountID)
		clauses = append(clauses, fmt.Sprintf("j.target_account_id=$%d", len(args)))
	}
	if len(statuses) > 0 {
		marks := make([]string, len(statuses))
		for i, status := range statuses {
			args = append(args, string(status))
			marks[i] = fmt.Sprintf("$%d", len(args))
		}
		clauses = append(clauses, `j.status IN (`+strings.Join(marks, ",")+`)`)
	}
	if len(clauses) > 0 {
		query += ` WHERE ` + strings.Join(clauses, ` AND `)
	}
	args = append(args, limit)
	query += ` ORDER BY j.id LIMIT $` + fmt.Sprint(len(args))
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanServiceJobs(rows)
}

func (r *baiduUploadServiceAdapter) GetLocalArchiveUsage(ctx context.Context, accountID int64) (int64, error) {
	if r == nil || r.db == nil {
		return 0, errors.New("baidu upload repository is unavailable")
	}
	if accountID < 0 {
		return 0, errors.New("baidu upload account id cannot be negative")
	}
	query := "SELECT COALESCE(SUM(file_size),0) FROM request_audit_upload_jobs WHERE local_path<>'' AND file_size>0"
	args := make([]any, 0, 1)
	if accountID > 0 {
		query += " AND target_account_id=$1"
		args = append(args, accountID)
	}
	var used int64
	if err := r.db.QueryRowContext(ctx, query, args...).Scan(&used); err != nil {
		return 0, fmt.Errorf("read local archive usage: %w", err)
	}
	if used < 0 {
		return 0, errors.New("local archive usage cannot be negative")
	}
	return used, nil
}

func (r *baiduUploadServiceAdapter) UpdateJob(ctx context.Context, job service.BaiduNetdiskUploadJob, expected service.BaiduNetdiskUploadJobStatus) (bool, error) {
	if r == nil || r.db == nil {
		return false, errors.New("upload repository is unavailable")
	}
	result, err := r.db.ExecContext(ctx, `UPDATE request_audit_upload_jobs SET remote_path=$1,local_path=$2,baidu_upload_id=$3,file_size=$4,sha256=$5,status=$6,attempt_count=$7,lease_owner=$8,lease_expires_at=$9,last_error=$10,updated_at=NOW() WHERE id=$11 AND status=$12`, job.RemotePath, job.LocalPath, job.UploadID, job.Size, job.SHA256, job.Status, job.Attempts, job.LeaseOwner, job.LeaseUntil, sanitizeBaiduError(job.LastError), job.ID, expected)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

func (r *baiduUploadServiceAdapter) ClaimJobLease(ctx context.Context, id int64, owner string, until time.Time, maxAttempts int) (service.BaiduNetdiskUploadJob, bool, error) {
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadJob{}, false, errors.New("upload repository is unavailable")
	}
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	job, err := scanBaiduClaimedUploadJob(r.db.QueryRowContext(ctx, `WITH candidate AS (
		SELECT id,NOT (
			status='uploading'
			OR (status='ready' AND archive_version=2 AND lease_expires_at=TIMESTAMPTZ 'epoch')
		) AS attempt_charged
		FROM request_audit_upload_jobs
		WHERE id=$1
		  AND (lease_expires_at IS NULL OR lease_expires_at<NOW())
		  AND (
			(status IN ('ready','pending','failed') AND attempt_count<$4)
			OR (status='ready' AND archive_version=2 AND lease_expires_at=TIMESTAMPTZ 'epoch' AND attempt_count<=$4)
			OR (status='uploading' AND lease_expires_at IS NOT NULL AND lease_expires_at<NOW() AND attempt_count<=$4)
		  )
		FOR UPDATE
	), claimed AS (
		UPDATE request_audit_upload_jobs AS job
		SET lease_owner=$2,lease_expires_at=$3,status='uploading',
			attempt_count=CASE WHEN candidate.attempt_charged THEN job.attempt_count+1 ELSE job.attempt_count END,
			updated_at=NOW()
		FROM candidate
		WHERE job.id=candidate.id
		RETURNING job.*,candidate.attempt_charged
	)
	SELECT `+baiduUploadJobColumns+`,j.attempt_charged FROM claimed j`+baiduUploadJobItemsAggregateJoin, id, owner, until, maxAttempts))
	if errors.Is(err, sql.ErrNoRows) {
		return service.BaiduNetdiskUploadJob{}, false, nil
	}
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	return job, true, nil
}

const BaiduNetdiskUploadClaimQuery = `SELECT ` + baiduBatchJobColumns + `
		FROM request_audit_upload_jobs AS j
		WHERE j.target_account_id=$1
		  AND (
			(j.status='ready' AND j.lease_expires_at IS NULL AND j.attempt_count<$2)
			OR (j.status='ready' AND j.lease_expires_at<CLOCK_TIMESTAMP() AND j.attempt_count<=$2)
			OR (j.status='uploading' AND j.lease_expires_at<CLOCK_TIMESTAMP() AND j.attempt_count<=$2)
			OR (
				j.status='failed'
				AND (j.failure_phase='uploading' OR (j.archive_version=1 AND j.failure_phase=''))
				AND j.attempt_count<$2
				AND j.updated_at + CASE
					WHEN j.attempt_count<=0 THEN INTERVAL '0 seconds'
					WHEN j.attempt_count=1 THEN INTERVAL '30 seconds'
					WHEN j.attempt_count=2 THEN INTERVAL '1 minute'
					WHEN j.attempt_count=3 THEN INTERVAL '2 minutes'
					WHEN j.attempt_count=4 THEN INTERVAL '4 minutes'
					WHEN j.attempt_count=5 THEN INTERVAL '8 minutes'
					WHEN j.attempt_count=6 THEN INTERVAL '16 minutes'
					ELSE INTERVAL '30 minutes'
				END <= CLOCK_TIMESTAMP()
			)
		  )
		ORDER BY j.source_date,j.id
		FOR UPDATE OF j SKIP LOCKED LIMIT 1`

func (r *baiduUploadServiceAdapter) ClaimNextUploadJob(ctx context.Context, accountID int64, owner string, now, until time.Time, maxAttempts int) (service.BaiduNetdiskUploadJob, bool, error) {
	owner = strings.TrimSpace(owner)
	if accountID <= 0 || owner == "" || now.IsZero() || !until.After(now) {
		return service.BaiduNetdiskUploadJob{}, false, nil
	}
	if r == nil || r.db == nil {
		return service.BaiduNetdiskUploadJob{}, false, errors.New("upload repository is unavailable")
	}
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	defer tx.Rollback()
	if _, eligible, err := lockBaiduBatchAccount(ctx, tx, accountID, owner); err != nil || !eligible {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	job, err := scanBaiduBatchJob(tx.QueryRowContext(ctx, BaiduNetdiskUploadClaimQuery, accountID, maxAttempts))
	if errors.Is(err, sql.ErrNoRows) {
		return service.BaiduNetdiskUploadJob{}, false, nil
	}
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	itemCount, err := lockBaiduUploadJobItems(ctx, tx, job.ID)
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	if itemCount == 0 || itemCount != job.FileCount {
		return service.BaiduNetdiskUploadJob{}, false, fmt.Errorf("upload claim item count mismatch: job=%d actual=%d", job.FileCount, itemCount)
	}
	continuingAttempt := job.Status == service.BaiduUploadJobUploading ||
		(job.Status == service.BaiduUploadJobReady && job.LeaseUntil != nil)
	attemptCharged := !continuingAttempt
	attempts := job.Attempts
	if attemptCharged {
		attempts++
	}
	result, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_jobs SET status='uploading',lease_owner=$2,lease_expires_at=$3,attempt_count=$4,failure_phase='',last_error='',updated_at=NOW() WHERE id=$1 AND $3>CLOCK_TIMESTAMP()`, job.ID, owner, until, attempts)
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	if updated != 1 {
		return service.BaiduNetdiskUploadJob{}, false, nil
	}
	result, err = tx.ExecContext(ctx, `UPDATE request_audit_upload_items SET status='packaged',last_error='',updated_at=NOW() WHERE job_id=$1`, job.ID)
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	updated, err = result.RowsAffected()
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	if updated != int64(itemCount) {
		return service.BaiduNetdiskUploadJob{}, false, fmt.Errorf("upload claim item update count mismatch: locked=%d updated=%d", itemCount, updated)
	}
	if err := tx.Commit(); err != nil {
		return service.BaiduNetdiskUploadJob{}, false, err
	}
	job.Status = service.BaiduUploadJobUploading
	job.Attempts = attempts
	job.AttemptCharged = attemptCharged
	job.LeaseOwner = owner
	job.LeaseUntil = timePointer(until)
	job.FailurePhase = service.BaiduUploadFailureNone
	job.LastError = ""
	return job, true, nil
}

func (r *baiduUploadServiceAdapter) FailLeasedUpload(ctx context.Context, jobID int64, owner, lastError string, terminal bool) (int, bool, error) {
	return r.finishLeasedUploadAttempt(ctx, jobID, owner, lastError, terminal, false, false)
}

func (r *baiduUploadServiceAdapter) RequeueLeasedUpload(ctx context.Context, jobID int64, owner, lastError string, refundAttempt bool) (int, bool, error) {
	return r.finishLeasedUploadAttempt(ctx, jobID, owner, lastError, false, true, refundAttempt)
}

func (r *baiduUploadServiceAdapter) UpdateLeasedUploadCheckpoint(ctx context.Context, jobID int64, owner, uploadID string) (bool, error) {
	owner = strings.TrimSpace(owner)
	uploadID = strings.TrimSpace(uploadID)
	if jobID <= 0 || owner == "" || uploadID == "" {
		return false, nil
	}
	if r == nil || r.db == nil {
		return false, errors.New("upload repository is unavailable")
	}
	result, err := r.db.ExecContext(ctx, `UPDATE request_audit_upload_jobs SET baidu_upload_id=$3,updated_at=NOW() WHERE id=$1 AND status='uploading' AND lease_owner=$2 AND lease_expires_at IS NOT NULL AND lease_expires_at>NOW() AND lease_expires_at>CLOCK_TIMESTAMP()`, jobID, owner, uploadID)
	if err != nil {
		return false, err
	}
	updated, err := result.RowsAffected()
	return updated == 1, err
}

// RequeueLeasedUploadForPackaging keeps the deterministic batch plan and item
// bindings, but discards a local archive that failed integrity validation.
// The next packaging lease can rebuild the archive at the same remote path.
func (r *baiduUploadServiceAdapter) RequeueLeasedUploadForPackaging(ctx context.Context, jobID int64, owner, lastError string, refundAttempt bool) (int, bool, error) {
	owner = strings.TrimSpace(owner)
	if jobID <= 0 || owner == "" {
		return 0, false, nil
	}
	if r == nil || r.db == nil {
		return 0, false, errors.New("upload repository is unavailable")
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback()
	job, err := lockBaiduBatchJob(ctx, tx, jobID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if job.Status != service.BaiduUploadJobUploading || job.LeaseOwner != owner {
		return 0, false, nil
	}
	itemCount, err := lockBaiduUploadJobItems(ctx, tx, job.ID)
	if err != nil {
		return 0, false, err
	}
	if itemCount == 0 || itemCount != job.FileCount {
		return 0, false, fmt.Errorf("upload repackaging item count mismatch: job=%d actual=%d", job.FileCount, itemCount)
	}
	lastError = sanitizeBaiduError(lastError)
	result, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_jobs SET status='packaging',failure_phase='',last_error=$2,attempt_count=CASE WHEN $4 THEN GREATEST(attempt_count-1,0) ELSE attempt_count END,local_path='',file_size=0,sha256='',baidu_upload_id='',lease_owner='',lease_expires_at=CASE WHEN $4 THEN NULL ELSE CLOCK_TIMESTAMP()-INTERVAL '1 second' END,completed_at=NULL,updated_at=NOW() WHERE id=$1 AND status='uploading' AND lease_owner=$3 AND lease_expires_at IS NOT NULL AND lease_expires_at>NOW() AND lease_expires_at>CLOCK_TIMESTAMP()`, job.ID, lastError, owner, refundAttempt)
	if err != nil {
		return 0, false, err
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return 0, false, err
	}
	if updated != 1 {
		return 0, false, nil
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM request_audit_upload_job_parts WHERE job_id=$1`, job.ID); err != nil {
		return 0, false, err
	}
	result, err = tx.ExecContext(ctx, `UPDATE request_audit_upload_items SET status='packaged',last_error='',updated_at=NOW() WHERE job_id=$1`, job.ID)
	if err != nil {
		return 0, false, err
	}
	updated, err = result.RowsAffected()
	if err != nil {
		return 0, false, err
	}
	if updated != int64(itemCount) {
		return 0, false, fmt.Errorf("upload repackaging item update count mismatch: locked=%d updated=%d", itemCount, updated)
	}
	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	return itemCount, true, nil
}

func (r *baiduUploadServiceAdapter) finishLeasedUploadAttempt(ctx context.Context, jobID int64, owner, lastError string, terminal, requeue, refundAttempt bool) (int, bool, error) {
	owner = strings.TrimSpace(owner)
	if jobID <= 0 || owner == "" {
		return 0, false, nil
	}
	if r == nil || r.db == nil {
		return 0, false, errors.New("upload repository is unavailable")
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback()
	job, err := lockBaiduBatchJob(ctx, tx, jobID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if job.Status != service.BaiduUploadJobUploading || job.LeaseOwner != owner {
		return 0, false, nil
	}
	itemCount, err := lockBaiduUploadJobItems(ctx, tx, job.ID)
	if err != nil {
		return 0, false, err
	}
	if itemCount == 0 || itemCount != job.FileCount {
		return 0, false, fmt.Errorf("upload finalization item count mismatch: job=%d actual=%d", job.FileCount, itemCount)
	}
	lastError = sanitizeBaiduError(lastError)
	if requeue {
		result, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_jobs SET status=CASE WHEN $4 THEN 'ready' ELSE 'uploading' END,failure_phase='',last_error=$2,attempt_count=CASE WHEN $4 THEN GREATEST(attempt_count-1,0) ELSE attempt_count END,lease_owner='',lease_expires_at=CASE WHEN $4 THEN NULL ELSE CLOCK_TIMESTAMP()-INTERVAL '1 second' END,updated_at=NOW() WHERE id=$1 AND status='uploading' AND lease_owner=$3 AND lease_expires_at IS NOT NULL AND lease_expires_at>NOW() AND lease_expires_at>CLOCK_TIMESTAMP()`, job.ID, lastError, owner, refundAttempt)
		if err != nil {
			return 0, false, err
		}
		updated, err := result.RowsAffected()
		if err != nil {
			return 0, false, err
		}
		if updated != 1 {
			return 0, false, nil
		}
		result, err = tx.ExecContext(ctx, `UPDATE request_audit_upload_items SET status='packaged',last_error='',updated_at=NOW() WHERE job_id=$1`, job.ID)
		if err != nil {
			return 0, false, err
		}
		updated, err = result.RowsAffected()
		if err != nil {
			return 0, false, err
		}
		if updated != int64(itemCount) {
			return 0, false, fmt.Errorf("upload requeue item update count mismatch: locked=%d updated=%d", itemCount, updated)
		}
	} else {
		result, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_jobs SET status='failed',failure_phase='uploading',last_error=$2,attempt_count=CASE WHEN $4 THEN 2147483647 ELSE attempt_count END,lease_owner='',lease_expires_at=NULL,updated_at=NOW() WHERE id=$1 AND status='uploading' AND lease_owner=$3 AND lease_expires_at IS NOT NULL AND lease_expires_at>NOW() AND lease_expires_at>CLOCK_TIMESTAMP()`, job.ID, lastError, owner, terminal)
		if err != nil {
			return 0, false, err
		}
		updated, err := result.RowsAffected()
		if err != nil {
			return 0, false, err
		}
		if updated != 1 {
			return 0, false, nil
		}
		result, err = tx.ExecContext(ctx, `UPDATE request_audit_upload_items SET status='failed',attempt_count=$2,last_error=$3,updated_at=NOW() WHERE job_id=$1`, job.ID, job.Attempts, lastError)
		if err != nil {
			return 0, false, err
		}
		updated, err = result.RowsAffected()
		if err != nil {
			return 0, false, err
		}
		if updated != int64(itemCount) {
			return 0, false, fmt.Errorf("upload failure item update count mismatch: locked=%d updated=%d", itemCount, updated)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	return itemCount, true, nil
}

func (r *baiduUploadServiceAdapter) UpdateLeasedJob(ctx context.Context, job service.BaiduNetdiskUploadJob, expected service.BaiduNetdiskUploadJobStatus, owner string) (bool, error) {
	if r == nil || r.db == nil {
		return false, errors.New("upload repository is unavailable")
	}
	result, err := r.db.ExecContext(ctx, `UPDATE request_audit_upload_jobs SET remote_path=$1,local_path=$2,baidu_upload_id=$3,file_size=$4,sha256=$5,status=$6,attempt_count=$7,lease_owner=$8,lease_expires_at=$9,last_error=$10,updated_at=NOW(),completed_at=CASE WHEN $6='completed' THEN NOW() ELSE completed_at END WHERE id=$11 AND status=$12 AND lease_owner=$13`, job.RemotePath, job.LocalPath, job.UploadID, job.Size, job.SHA256, job.Status, job.Attempts, job.LeaseOwner, job.LeaseUntil, sanitizeBaiduError(job.LastError), job.ID, expected, owner)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

func (r *baiduUploadServiceAdapter) CompleteLeasedUpload(ctx context.Context, job service.BaiduNetdiskUploadJob, owner string) (int, bool, error) {
	if r == nil || r.db == nil {
		return 0, false, errors.New("upload repository is unavailable")
	}
	owner = strings.TrimSpace(owner)
	if job.ID <= 0 || owner == "" {
		return 0, false, nil
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback()

	var status service.BaiduNetdiskUploadJobStatus
	var leaseOwner string
	var expectedItemCount int
	if err := tx.QueryRowContext(ctx, `SELECT status,lease_owner,file_count FROM request_audit_upload_jobs WHERE id=$1 FOR UPDATE`, job.ID).Scan(&status, &leaseOwner, &expectedItemCount); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, false, nil
		}
		return 0, false, err
	}
	if status != service.BaiduUploadJobUploading || leaseOwner != owner {
		return 0, false, nil
	}
	itemCount, err := lockBaiduUploadJobItems(ctx, tx, job.ID)
	if err != nil {
		return 0, false, err
	}
	if itemCount == 0 {
		return 0, false, nil
	}
	if itemCount != expectedItemCount {
		return 0, false, fmt.Errorf("completed upload item count mismatch: job=%d actual=%d", expectedItemCount, itemCount)
	}
	result, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_jobs SET remote_path=$1,local_path=$2,baidu_upload_id=$3,file_size=$4,sha256=$5,attempt_count=$6,status='completed',lease_owner='',lease_expires_at=NULL,last_error='',updated_at=NOW(),completed_at=NOW() WHERE id=$7 AND status='uploading' AND lease_owner=$8 AND lease_expires_at IS NOT NULL AND lease_expires_at>NOW() AND lease_expires_at>CLOCK_TIMESTAMP()`, job.RemotePath, job.LocalPath, job.UploadID, job.Size, job.SHA256, job.Attempts, job.ID, owner)
	if err != nil {
		return 0, false, err
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return 0, false, err
	}
	if updated != 1 {
		return 0, false, nil
	}
	result, err = tx.ExecContext(ctx, `UPDATE request_audit_upload_items SET status='uploaded',uploaded_at=COALESCE(uploaded_at,NOW()),last_error='',cleanup_status=CASE WHEN cleanup_status='completed' THEN cleanup_status ELSE 'pending' END,cleanup_attempt_count=CASE WHEN cleanup_status='completed' THEN cleanup_attempt_count ELSE 0 END,cleanup_next_retry_at=CASE WHEN cleanup_status='completed' THEN cleanup_next_retry_at ELSE NULL END,cleanup_lease_owner=CASE WHEN cleanup_status='completed' THEN cleanup_lease_owner ELSE '' END,cleanup_lease_expires_at=CASE WHEN cleanup_status='completed' THEN cleanup_lease_expires_at ELSE NULL END,cleanup_last_error=CASE WHEN cleanup_status='completed' THEN cleanup_last_error ELSE '' END,cleaned_at=CASE WHEN cleanup_status='completed' THEN cleaned_at ELSE NULL END,updated_at=NOW() WHERE job_id=$1`, job.ID)
	if err != nil {
		return 0, false, err
	}
	updated, err = result.RowsAffected()
	if err != nil {
		return 0, false, err
	}
	if updated != int64(itemCount) {
		return 0, false, fmt.Errorf("completed upload item count changed: locked %d, updated %d", itemCount, updated)
	}
	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	return itemCount, true, nil
}

func (r *baiduUploadServiceAdapter) RecoverCompletedUpload(ctx context.Context, jobID int64) (int, bool, error) {
	if r == nil || r.db == nil {
		return 0, false, errors.New("upload repository is unavailable")
	}
	if jobID <= 0 {
		return 0, false, nil
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback()

	var status service.BaiduNetdiskUploadJobStatus
	if err := tx.QueryRowContext(ctx, `SELECT status FROM request_audit_upload_jobs WHERE id=$1 FOR UPDATE`, jobID).Scan(&status); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, false, nil
		}
		return 0, false, err
	}
	if status != service.BaiduUploadJobCompleted {
		return 0, false, nil
	}
	itemCount, err := lockBaiduUploadJobItems(ctx, tx, jobID)
	if err != nil {
		return 0, false, err
	}
	if itemCount == 0 {
		return 0, false, nil
	}
	result, err := tx.ExecContext(ctx, `UPDATE request_audit_upload_items SET status='uploaded',uploaded_at=COALESCE(uploaded_at,NOW()),last_error='',cleanup_status=CASE WHEN cleanup_status='waiting' THEN 'pending' ELSE cleanup_status END,cleanup_attempt_count=CASE WHEN cleanup_status='waiting' THEN 0 ELSE cleanup_attempt_count END,cleanup_next_retry_at=CASE WHEN cleanup_status='waiting' THEN NULL ELSE cleanup_next_retry_at END,cleanup_lease_owner=CASE WHEN cleanup_status='waiting' THEN '' ELSE cleanup_lease_owner END,cleanup_lease_expires_at=CASE WHEN cleanup_status='waiting' THEN NULL ELSE cleanup_lease_expires_at END,cleanup_last_error=CASE WHEN cleanup_status='waiting' THEN '' ELSE cleanup_last_error END,cleaned_at=CASE WHEN cleanup_status='waiting' THEN NULL ELSE cleaned_at END,updated_at=NOW() WHERE job_id=$1 AND (status<>'uploaded' OR cleanup_status='waiting')`, jobID)
	if err != nil {
		return 0, false, err
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return 0, false, err
	}
	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	return int(updated), true, nil
}

func (r *baiduUploadServiceAdapter) ListCompletedUploadsForRecovery(ctx context.Context, limit int) ([]service.BaiduNetdiskUploadJob, error) {
	if r == nil || r.db == nil {
		return nil, errors.New("upload repository is unavailable")
	}
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	rows, err := r.db.QueryContext(ctx, `SELECT `+baiduUploadJobColumns+` FROM request_audit_upload_jobs j`+baiduUploadJobItemsAggregateJoin+` WHERE j.status='completed' AND EXISTS (SELECT 1 FROM request_audit_upload_items recovery_item WHERE recovery_item.job_id=j.id AND (recovery_item.status<>'uploaded' OR recovery_item.cleanup_status='waiting')) ORDER BY j.id LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanServiceJobs(rows)
}

func lockBaiduUploadJobItems(ctx context.Context, tx *sql.Tx, jobID int64) (int, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id FROM request_audit_upload_items WHERE job_id=$1 ORDER BY id FOR UPDATE`, jobID)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var itemID int64
		if err := rows.Scan(&itemID); err != nil {
			return 0, err
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	return count, nil
}

func (r *baiduUploadServiceAdapter) ClaimPendingCleanup(ctx context.Context, owner string, now, until time.Time, limit int) ([]service.BaiduNetdiskUploadItem, error) {
	if r == nil || r.db == nil {
		return nil, errors.New("upload repository is unavailable")
	}
	owner = strings.TrimSpace(owner)
	if owner == "" {
		return nil, errors.New("cleanup lease owner is required")
	}
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	query := `WITH candidates AS (
		SELECT id FROM request_audit_upload_items
		WHERE cleanup_status='pending'
		  AND (cleanup_next_retry_at IS NULL OR cleanup_next_retry_at<=$1)
		  AND (cleanup_lease_expires_at IS NULL OR cleanup_lease_expires_at<$1)
		ORDER BY id FOR UPDATE SKIP LOCKED LIMIT $2
	) UPDATE request_audit_upload_items AS item
	SET cleanup_lease_owner=$3,cleanup_lease_expires_at=$4,updated_at=NOW()
	FROM candidates WHERE item.id=candidates.id
	RETURNING ` + qualifyBaiduUploadItemColumns("item")
	rows, err := tx.QueryContext(ctx, query, now, limit, owner, until)
	if err != nil {
		return nil, err
	}
	items, err := scanBaiduUploadItems(rows)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return items, nil
}

func (r *baiduUploadServiceAdapter) CompleteCleanup(ctx context.Context, itemID int64, owner string, cleanedAt time.Time) (bool, error) {
	if r == nil || r.db == nil {
		return false, errors.New("upload repository is unavailable")
	}
	owner = strings.TrimSpace(owner)
	if owner == "" {
		return false, errors.New("cleanup lease owner is required")
	}
	result, err := r.db.ExecContext(ctx, `UPDATE request_audit_upload_items SET cleanup_status='completed',cleanup_lease_owner='',cleanup_lease_expires_at=NULL,cleanup_last_error='',cleanup_next_retry_at=NULL,cleaned_at=$3,updated_at=NOW() WHERE id=$1 AND cleanup_status='pending' AND cleanup_lease_owner=$2`, itemID, owner, cleanedAt)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

func (r *baiduUploadServiceAdapter) FailCleanup(ctx context.Context, itemID int64, owner, lastError string, nextRetry time.Time) (bool, error) {
	if r == nil || r.db == nil {
		return false, errors.New("upload repository is unavailable")
	}
	owner = strings.TrimSpace(owner)
	if owner == "" {
		return false, errors.New("cleanup lease owner is required")
	}
	result, err := r.db.ExecContext(ctx, `UPDATE request_audit_upload_items SET cleanup_attempt_count=cleanup_attempt_count+1,cleanup_last_error=$3,cleanup_next_retry_at=$4,cleanup_lease_owner='',cleanup_lease_expires_at=NULL,updated_at=NOW() WHERE id=$1 AND cleanup_status='pending' AND cleanup_lease_owner=$2`, itemID, owner, sanitizeBaiduError(lastError), nextRetry)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

func (r *baiduUploadServiceAdapter) ListCompletedArchives(ctx context.Context, limit int) ([]service.BaiduNetdiskUploadJob, error) {
	if r == nil || r.db == nil {
		return nil, errors.New("upload repository is unavailable")
	}
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	rows, err := r.db.QueryContext(ctx, `SELECT `+baiduUploadJobColumns+` FROM request_audit_upload_jobs j`+baiduUploadJobItemsAggregateJoin+` WHERE j.status='completed' AND j.local_path<>'' AND j.file_count>0 AND (SELECT COUNT(*) FROM request_audit_upload_items expected_item WHERE expected_item.job_id=j.id)=j.file_count AND NOT EXISTS (SELECT 1 FROM request_audit_upload_items incomplete_item WHERE incomplete_item.job_id=j.id AND incomplete_item.cleanup_status<>'completed') ORDER BY j.id LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanServiceJobs(rows)
}

func (r *baiduUploadServiceAdapter) GetUploadSummary(ctx context.Context) (service.BaiduNetdiskUploadSummary, error) {
	var summary service.BaiduNetdiskUploadSummary
	if r == nil || r.db == nil {
		return summary, errors.New("upload repository is unavailable")
	}
	err := r.db.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM request_audit_upload_jobs WHERE status IN ('pending','packaging','ready','uploading')) AS active_upload_jobs,COUNT(*) FILTER (WHERE status='uploaded' AND cleanup_status='pending') AS cleanup_pending,COUNT(*) FILTER (WHERE cleanup_status='completed') AS cleanup_completed FROM request_audit_upload_items`).Scan(
		&summary.ActiveUploadJobs,
		&summary.CleanupPending,
		&summary.CleanupCompleted,
	)
	return summary, err
}

func (r *baiduUploadServiceAdapter) ClearCompletedArchive(ctx context.Context, jobID int64, localPath string) (bool, error) {
	if r == nil || r.db == nil {
		return false, errors.New("upload repository is unavailable")
	}
	if jobID <= 0 || strings.TrimSpace(localPath) == "" {
		return false, nil
	}
	result, err := r.db.ExecContext(ctx, `UPDATE request_audit_upload_jobs AS job SET local_path='',updated_at=NOW() WHERE job.id=$1 AND job.status='completed' AND job.local_path=$2 AND job.file_count>0 AND (SELECT COUNT(*) FROM request_audit_upload_items expected_item WHERE expected_item.job_id=job.id)=job.file_count AND NOT EXISTS (SELECT 1 FROM request_audit_upload_items incomplete_item WHERE incomplete_item.job_id=job.id AND incomplete_item.cleanup_status<>'completed')`, jobID, localPath)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

func (r *baiduUploadServiceAdapter) ListJobsForItems(ctx context.Context, itemIDs []int64) ([]service.BaiduNetdiskUploadJob, error) {
	if len(itemIDs) == 0 {
		return []service.BaiduNetdiskUploadJob{}, nil
	}
	if r == nil || r.db == nil {
		return nil, errors.New("upload repository is unavailable")
	}
	args := make([]any, len(itemIDs))
	marks := make([]string, len(itemIDs))
	for i, id := range itemIDs {
		args[i] = id
		marks[i] = fmt.Sprintf("$%d", i+1)
	}
	query := `SELECT ` + baiduUploadJobColumns + ` FROM request_audit_upload_jobs j` + baiduUploadJobItemsAggregateJoin + ` WHERE EXISTS (SELECT 1 FROM request_audit_upload_items matched_item WHERE matched_item.job_id=j.id AND matched_item.id IN (` + strings.Join(marks, ",") + `)) ORDER BY j.id`
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanServiceJobs(rows)
}

func (r *baiduUploadServiceAdapter) ListJobItems(ctx context.Context, jobID int64) ([]service.BaiduNetdiskUploadItem, error) {
	if r == nil || r.db == nil {
		return nil, errors.New("upload repository is unavailable")
	}
	rows, err := r.db.QueryContext(ctx, `SELECT `+baiduUploadItemColumns+` FROM request_audit_upload_items WHERE job_id=$1 ORDER BY id`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanBaiduUploadItems(rows)
}

func (r *baiduUploadServiceAdapter) ListParts(ctx context.Context, jobID int64) ([]service.BaiduNetdiskUploadPart, error) {
	if r == nil || r.db == nil {
		return nil, errors.New("upload repository is unavailable")
	}
	rows, err := r.db.QueryContext(ctx, `SELECT job_id,part_no,part_sha256,part_size,status,remote_block_id FROM request_audit_upload_job_parts WHERE job_id=$1 ORDER BY part_no`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]service.BaiduNetdiskUploadPart, 0)
	for rows.Next() {
		var part service.BaiduNetdiskUploadPart
		if err := rows.Scan(&part.JobID, &part.PartNo, &part.Digest, &part.Size, &part.Status, &part.RemoteBlockID); err != nil {
			return nil, err
		}
		result = append(result, part)
	}
	return result, rows.Err()
}

func (r *baiduUploadServiceAdapter) UpsertPart(ctx context.Context, part service.BaiduNetdiskUploadPart) error {
	if r == nil || r.db == nil {
		return errors.New("upload repository is unavailable")
	}
	_, err := r.db.ExecContext(ctx, `INSERT INTO request_audit_upload_job_parts (job_id,part_no,part_sha256,part_size,status,remote_block_id,created_at,updated_at) VALUES ($1,$2,$3,$4,$5,$6,NOW(),NOW()) ON CONFLICT (job_id,part_no) DO UPDATE SET part_sha256=EXCLUDED.part_sha256,part_size=EXCLUDED.part_size,status=EXCLUDED.status,remote_block_id=EXCLUDED.remote_block_id,updated_at=NOW() WHERE request_audit_upload_job_parts.status <> 'uploaded'`, part.JobID, part.PartNo, part.Digest, part.Size, part.Status, part.RemoteBlockID)
	return err
}

func scanServiceJobs(rows *sql.Rows) ([]service.BaiduNetdiskUploadJob, error) {
	result := make([]service.BaiduNetdiskUploadJob, 0)
	for rows.Next() {
		job, err := scanBaiduUploadJob(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, job)
	}
	return result, rows.Err()
}

func scanBaiduUploadJob(scanner baiduUploadItemScanner) (service.BaiduNetdiskUploadJob, error) {
	return scanBaiduUploadJobWithAttemptCharge(scanner, false)
}

func scanBaiduClaimedUploadJob(scanner baiduUploadItemScanner) (service.BaiduNetdiskUploadJob, error) {
	return scanBaiduUploadJobWithAttemptCharge(scanner, true)
}

func scanBaiduUploadJobWithAttemptCharge(scanner baiduUploadItemScanner, includeAttemptCharge bool) (service.BaiduNetdiskUploadJob, error) {
	var job service.BaiduNetdiskUploadJob
	var modelGroupID, itemID, cleanupAttempts sql.NullInt64
	var cleanupWaitingCount, cleanupPendingCount, cleanupCompletedCount sql.NullInt64
	var modelName, cleanupStatus, cleanupLastError sql.NullString
	var lease, cleanedAt sql.NullTime
	scanTargets := []any{
		&job.ID, &job.AccountID, &modelGroupID, &job.RemotePath, &job.LocalPath, &job.UploadID, &job.Size, &job.SHA256,
		&job.Status, &job.Attempts, &job.LeaseOwner, &lease, &job.LastError, &job.CreatedAt, &job.UpdatedAt,
		&job.FileCount, &job.SourceBytes, &job.SourceDate, &job.RemoteDirSnapshot, &job.ArchiveVersion, &job.PlanKey, &job.FailurePhase,
		&itemID, &modelName, &cleanupStatus, &cleanupAttempts, &cleanupLastError, &cleanedAt,
		&cleanupWaitingCount, &cleanupPendingCount, &cleanupCompletedCount,
	}
	if includeAttemptCharge {
		scanTargets = append(scanTargets, &job.AttemptCharged)
	}
	err := scanner.Scan(scanTargets...)
	if err != nil {
		return service.BaiduNetdiskUploadJob{}, err
	}
	if modelGroupID.Valid {
		job.ModelGroupID = modelGroupID.Int64
	}
	if itemID.Valid {
		job.ItemID = itemID.Int64
	}
	if modelName.Valid {
		job.ModelName = modelName.String
	}
	if lease.Valid {
		job.LeaseUntil = &lease.Time
	}
	if cleanupStatus.Valid {
		job.CleanupStatus = service.BaiduNetdiskCleanupStatus(cleanupStatus.String)
	}
	if cleanupAttempts.Valid {
		job.CleanupAttempts = int(cleanupAttempts.Int64)
	}
	if cleanupLastError.Valid {
		job.CleanupLastError = cleanupLastError.String
	}
	if cleanedAt.Valid {
		job.CleanedAt = &cleanedAt.Time
	}
	if cleanupWaitingCount.Valid {
		job.CleanupWaitingCount = int(cleanupWaitingCount.Int64)
	}
	if cleanupPendingCount.Valid {
		job.CleanupPendingCount = int(cleanupPendingCount.Int64)
	}
	if cleanupCompletedCount.Valid {
		job.CleanupCompletedCount = int(cleanupCompletedCount.Int64)
	}
	return job, nil
}

func scanBaiduUploadItem(scanner baiduUploadItemScanner) (service.BaiduNetdiskUploadItem, error) {
	var item service.BaiduNetdiskUploadItem
	var auditFileID, sourceAuditFileID, modelGroupID, accountID sql.NullInt64
	var sourceCreatedAt, routingNextRetryAt, cleanupNextRetryAt, cleanupLeaseUntil, cleanedAt sql.NullTime
	err := scanner.Scan(
		&item.ID, &auditFileID, &sourceAuditFileID, &item.SourceRequestID, &modelGroupID, &accountID,
		&item.ModelName, &item.RemoteDir, &item.SourcePath, &item.SourceStorageNodeID, &item.SourceStorageVolumeID, &item.SourceSize, &item.SourceSHA256,
		&sourceCreatedAt, &item.RoutingStatus, &item.RoutingAttempts, &item.RoutingLastError, &routingNextRetryAt, &item.Status,
		&item.Attempts, &item.LastError, &item.CleanupStatus, &item.CleanupAttempts, &item.CleanupLastError,
		&cleanupNextRetryAt, &item.CleanupLeaseOwner, &cleanupLeaseUntil, &cleanedAt, &item.CreatedAt, &item.UpdatedAt,
	)
	if err != nil {
		return service.BaiduNetdiskUploadItem{}, err
	}
	if auditFileID.Valid {
		item.AuditFileID = auditFileID.Int64
	}
	if sourceAuditFileID.Valid {
		item.SourceAuditFileID = sourceAuditFileID.Int64
	}
	if modelGroupID.Valid {
		item.ModelGroupID = modelGroupID.Int64
	}
	if accountID.Valid {
		item.AccountID = accountID.Int64
	}
	if sourceCreatedAt.Valid {
		item.SourceCreatedAt = sourceCreatedAt.Time
	}
	if routingNextRetryAt.Valid {
		item.RoutingNextRetryAt = &routingNextRetryAt.Time
	}
	if cleanupNextRetryAt.Valid {
		item.CleanupNextRetryAt = &cleanupNextRetryAt.Time
	}
	if cleanupLeaseUntil.Valid {
		item.CleanupLeaseUntil = &cleanupLeaseUntil.Time
	}
	if cleanedAt.Valid {
		item.CleanedAt = &cleanedAt.Time
	}
	return item, nil
}

func scanBaiduUploadItems(rows *sql.Rows) ([]service.BaiduNetdiskUploadItem, error) {
	defer rows.Close()
	result := make([]service.BaiduNetdiskUploadItem, 0)
	for rows.Next() {
		item, err := scanBaiduUploadItem(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

func qualifyBaiduUploadItemColumns(alias string) string {
	columns := strings.Split(baiduUploadItemColumns, ",")
	for i := range columns {
		columns[i] = alias + "." + columns[i]
	}
	return strings.Join(columns, ",")
}
