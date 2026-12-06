package service

import (
	"context"
	"errors"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
)

// BaiduNetdiskAccountStatus describes the server-side health of an account.
// Enabled is deliberately kept separate so an administrator can pause an
// account without discarding its authorization.
type BaiduNetdiskAccountStatus string

const (
	BaiduNetdiskStatusUnauthorized BaiduNetdiskAccountStatus = "unauthorized"
	BaiduNetdiskStatusAuthorized   BaiduNetdiskAccountStatus = "authorized"
	BaiduNetdiskStatusReauth       BaiduNetdiskAccountStatus = "reauth_required"
	BaiduNetdiskStatusError        BaiduNetdiskAccountStatus = "error"
)

type BaiduNetdiskAccountTypeMode string

const (
	BaiduNetdiskAccountTypeModeAuto   BaiduNetdiskAccountTypeMode = "auto"
	BaiduNetdiskAccountTypeModeManual BaiduNetdiskAccountTypeMode = "manual"
)

const (
	BaiduNetdiskDefaultRedirectURI       = "oob"
	BaiduNetdiskDefaultUploadConcurrency = 4
	BaiduNetdiskDefaultPartSizeBytes     = int64(4 << 20)
)

var ErrBaiduNetdiskAccountVersionConflict = errors.New("baidu netdisk account configuration version conflict")

// BaiduNetdiskAccountConfigInput is the administrator-facing account
// configuration. SecretKey is write-only: an empty value means keep the
// existing encrypted value during an update.
type BaiduNetdiskAccountConfigInput struct {
	Name                  string
	AppKey                string
	SecretKey             string
	RedirectURI           string
	AccountTypeMode       BaiduNetdiskAccountTypeMode
	ConfiguredAccountType string
	RemoteRoot            string
	UploadConcurrency     int
	PartSizeBytes         int64
	Version               int64
}

// BaiduNetdiskAccountConfigUpdate is kept separate from the public account
// DTO so callers cannot accidentally persist ciphertext or expose secrets.
type BaiduNetdiskAccountConfigUpdate struct {
	Name                  string
	AppKey                string
	RedirectURI           string
	AccountTypeMode       BaiduNetdiskAccountTypeMode
	ConfiguredAccountType string
	RemoteRoot            string
	UploadConcurrency     int
	PartSizeBytes         int64
	Version               int64
}

func NormalizeBaiduNetdiskAccountConfig(input BaiduNetdiskAccountConfigInput) (BaiduNetdiskAccountConfigInput, error) {
	if input.Version < 0 {
		return BaiduNetdiskAccountConfigInput{}, errors.New("account configuration version must not be negative")
	}
	input.Name = strings.TrimSpace(input.Name)
	input.AppKey = strings.TrimSpace(input.AppKey)
	input.RedirectURI = strings.TrimSpace(input.RedirectURI)
	if input.RedirectURI == "" || strings.IndexAny(input.RedirectURI, "\r\n \t") >= 0 {
		return BaiduNetdiskAccountConfigInput{}, errors.New("redirect uri is required and must not contain whitespace")
	}
	if input.AccountTypeMode == "" {
		input.AccountTypeMode = BaiduNetdiskAccountTypeModeAuto
	}
	if input.AccountTypeMode != BaiduNetdiskAccountTypeModeAuto && input.AccountTypeMode != BaiduNetdiskAccountTypeModeManual {
		return BaiduNetdiskAccountConfigInput{}, errors.New("account type mode must be auto or manual")
	}
	input.ConfiguredAccountType = strings.TrimSpace(input.ConfiguredAccountType)
	if input.AccountTypeMode == BaiduNetdiskAccountTypeModeManual && input.ConfiguredAccountType == "" {
		return BaiduNetdiskAccountConfigInput{}, errors.New("configured account type is required in manual mode")
	}
	if input.RemoteRoot == "" {
		input.RemoteRoot = "/apps/sub2api"
	}
	remoteRoot, err := NormalizeBaiduNetdiskRemoteRoot(input.RemoteRoot)
	if err != nil {
		return BaiduNetdiskAccountConfigInput{}, err
	}
	input.RemoteRoot = remoteRoot
	if input.UploadConcurrency == 0 {
		input.UploadConcurrency = BaiduNetdiskDefaultUploadConcurrency
	}
	if input.UploadConcurrency < 1 || input.UploadConcurrency > 30 {
		return BaiduNetdiskAccountConfigInput{}, errors.New("upload concurrency must be between 1 and 30")
	}
	if input.PartSizeBytes == 0 {
		input.PartSizeBytes = BaiduNetdiskDefaultPartSizeBytes
	}
	if input.PartSizeBytes != 4<<20 && input.PartSizeBytes != 8<<20 && input.PartSizeBytes != 16<<20 {
		return BaiduNetdiskAccountConfigInput{}, errors.New("part size must be 4, 8, or 16 MiB")
	}
	return input, nil
}

type BaiduNetdiskAccount struct {
	ID                    int64                       `json:"id"`
	Name                  string                      `json:"name"`
	UID                   string                      `json:"uid"`
	AppKey                string                      `json:"-"`
	SecretKeyConfigured   bool                        `json:"secret_key_configured"`
	RedirectURI           string                      `json:"redirect_uri"`
	AccountTypeMode       BaiduNetdiskAccountTypeMode `json:"account_type_mode"`
	ConfiguredAccountType string                      `json:"configured_account_type"`
	DetectedAccountType   string                      `json:"detected_account_type"`
	UploadConcurrency     int                         `json:"upload_concurrency"`
	PartSizeBytes         int64                       `json:"part_size_bytes"`
	RemoteRoot            string                      `json:"remote_root"`
	Enabled               bool                        `json:"enabled"`
	Status                BaiduNetdiskAccountStatus   `json:"status"`
	TokenExpiresAt        *time.Time                  `json:"token_expires_at,omitempty"`
	LastError             string                      `json:"last_error,omitempty"`
	QuotaTotal            int64                       `json:"quota_total,omitempty"`
	QuotaUsed             int64                       `json:"quota_used,omitempty"`
	QuotaRemaining        int64                       `json:"quota_remaining,omitempty"`
	CreatedAt             time.Time                   `json:"created_at"`
	UpdatedAt             time.Time                   `json:"updated_at"`
	Version               int64                       `json:"version"`
}

// BaiduNetdiskQuotaRemaining returns the non-negative capacity left on an
// account. Baidu quota values are persisted as bytes and may briefly be
// inconsistent while the provider refreshes its profile, so never expose a
// negative remainder to callers.
func BaiduNetdiskQuotaRemaining(total, used int64) int64 {
	if total < 0 {
		total = 0
	}
	if used < 0 {
		used = 0
	}
	if used >= total {
		return 0
	}
	return total - used
}

type BaiduNetdiskQuotaReservation struct {
	mu        sync.Mutex
	capacity  int64
	remaining int64
}

func NewBaiduNetdiskQuotaReservation(total, used, safetyMargin int64) *BaiduNetdiskQuotaReservation {
	if safetyMargin < 0 {
		safetyMargin = 0
	}
	available := BaiduNetdiskQuotaRemaining(total, used)
	if safetyMargin >= available {
		available = 0
	} else {
		available -= safetyMargin
	}
	return &BaiduNetdiskQuotaReservation{capacity: available, remaining: available}
}

func (r *BaiduNetdiskQuotaReservation) Available() int64 {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.remaining
}

func (r *BaiduNetdiskQuotaReservation) Reserve(size int64) bool {
	if r == nil || size <= 0 {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if size > r.remaining {
		return false
	}
	r.remaining -= size
	return true
}

func (r *BaiduNetdiskQuotaReservation) Release(size int64) {
	if r == nil || size <= 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if size >= r.capacity-r.remaining {
		r.remaining = r.capacity
		return
	}
	r.remaining += size
}

type BaiduNetdiskAccountCredential struct {
	BaiduNetdiskAccount
	SecretKeyCiphertext    string
	AccessTokenCiphertext  string
	RefreshTokenCiphertext string
	TokenVersion           int64
}

type BaiduNetdiskAuthSession struct {
	ID        int64
	StateHash string
	AdminID   int64
	AccountID *int64
	ExpiresAt time.Time
	Consumed  bool
}

type BaiduNetdiskModelGroup struct {
	ID        int64     `json:"id"`
	Name      string    `json:"name"`
	AccountID int64     `json:"account_id"`
	RemoteDir string    `json:"remote_dir"`
	Enabled   bool      `json:"enabled"`
	Models    []string  `json:"models"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type BaiduNetdiskUploadItemStatus string

const (
	BaiduUploadItemPending  BaiduNetdiskUploadItemStatus = "pending"
	BaiduUploadItemPackaged BaiduNetdiskUploadItemStatus = "packaged"
	BaiduUploadItemUploaded BaiduNetdiskUploadItemStatus = "uploaded"
	BaiduUploadItemPaused   BaiduNetdiskUploadItemStatus = "paused"
	BaiduUploadItemFailed   BaiduNetdiskUploadItemStatus = "failed"
)

type BaiduNetdiskUploadRoutingStatus string

const (
	BaiduRoutingRouted    BaiduNetdiskUploadRoutingStatus = "routed"
	BaiduRoutingUnmatched BaiduNetdiskUploadRoutingStatus = "unmatched"
)

var ErrRequestAuditUploadAllocationCursorConflict = errors.New("request audit upload allocation cursor conflict")

type BaiduNetdiskUploadRoute struct {
	RoutingStatus BaiduNetdiskUploadRoutingStatus
	ModelGroupID  int64
	AccountID     int64
	RemoteDir     string
	Status        BaiduNetdiskUploadItemStatus
}

type BaiduNetdiskUploadRoutingResult struct {
	Routed int `json:"routed"`
	Paused int `json:"paused"`
}

// BaiduNetdiskUploadRoundTrigger identifies who requested a bounded scan.
type BaiduNetdiskUploadRoundTrigger string

const (
	BaiduUploadRoundManual    BaiduNetdiskUploadRoundTrigger = "manual"
	BaiduUploadRoundAutomatic BaiduNetdiskUploadRoundTrigger = "automatic"
)

type BaiduNetdiskUploadRoundStatus string

const (
	BaiduUploadRoundPending   BaiduNetdiskUploadRoundStatus = "pending"
	BaiduUploadRoundScanning  BaiduNetdiskUploadRoundStatus = "scanning"
	BaiduUploadRoundRunning   BaiduNetdiskUploadRoundStatus = "running"
	BaiduUploadRoundCompleted BaiduNetdiskUploadRoundStatus = "completed"
	BaiduUploadRoundPaused    BaiduNetdiskUploadRoundStatus = "paused"
	BaiduUploadRoundFailed    BaiduNetdiskUploadRoundStatus = "failed"
)

// BaiduNetdiskUploadRound is the durable boundary and progress record for a
// complete upload scan. next_audit_file_id advances transactionally with the
// upload ledger, so a restarted process can safely resume the same round.
type BaiduNetdiskUploadRound struct {
	ID              int64                          `json:"id"`
	Trigger         BaiduNetdiskUploadRoundTrigger `json:"trigger"`
	AdminUserID     *int64                         `json:"admin_user_id,omitempty"`
	MaxAuditFileID  int64                          `json:"max_audit_file_id"`
	NextAuditFileID int64                          `json:"next_audit_file_id"`
	Status          BaiduNetdiskUploadRoundStatus  `json:"status"`
	ScannedFiles    int64                          `json:"scanned_files"`
	QueuedFiles     int64                          `json:"queued_files"`
	UploadedFiles   int64                          `json:"uploaded_files"`
	CleanedFiles    int64                          `json:"cleaned_files"`
	ErrorMessage    string                         `json:"error_message,omitempty"`
	StartedAt       *time.Time                     `json:"started_at,omitempty"`
	FinishedAt      *time.Time                     `json:"finished_at,omitempty"`
	CreatedAt       time.Time                      `json:"created_at"`
	UpdatedAt       time.Time                      `json:"updated_at"`
}

type BaiduNetdiskUploadRoundUpdate struct {
	Status          BaiduNetdiskUploadRoundStatus
	NextAuditFileID int64
	ScannedFiles    int64
	QueuedFiles     int64
	UploadedFiles   int64
	CleanedFiles    int64
	ErrorMessage    string
	StartedAt       *time.Time
	FinishedAt      *time.Time
}

type BaiduNetdiskCleanupStatus string

const (
	BaiduCleanupWaiting   BaiduNetdiskCleanupStatus = "waiting"
	BaiduCleanupPending   BaiduNetdiskCleanupStatus = "pending"
	BaiduCleanupCompleted BaiduNetdiskCleanupStatus = "completed"
)

type BaiduNetdiskUploadItem struct {
	ID                 int64                           `json:"id"`
	RoundID            int64                           `json:"round_id,omitempty"`
	AuditFileID        int64                           `json:"audit_file_id"`
	SourceAuditFileID  int64                           `json:"-"`
	SourceRequestID    string                          `json:"-"`
	ModelGroupID       int64                           `json:"model_group_id"`
	AccountID          int64                           `json:"account_id"`
	ModelName          string                          `json:"model_name"`
	RemoteDir          string                          `json:"remote_dir"`
	SourcePath         string                          `json:"-"`
	SourceStorageNodeID   string                       `json:"-"`
	SourceStorageVolumeID string                       `json:"-"`
	SourceSize         int64                           `json:"-"`
	SourceSHA256       string                          `json:"-"`
	SourceCreatedAt    time.Time                       `json:"-"`
	RoutingStatus      BaiduNetdiskUploadRoutingStatus `json:"routing_status"`
	RoutingAttempts    int                             `json:"routing_attempts"`
	RoutingLastError   string                          `json:"routing_last_error,omitempty"`
	RoutingNextRetryAt *time.Time                      `json:"routing_next_retry_at,omitempty"`
	Status             BaiduNetdiskUploadItemStatus    `json:"status"`
	Attempts           int                             `json:"attempts"`
	LastError          string                          `json:"last_error,omitempty"`
	CleanupStatus      BaiduNetdiskCleanupStatus       `json:"cleanup_status"`
	CleanupAttempts    int                             `json:"cleanup_attempts"`
	CleanupLastError   string                          `json:"cleanup_last_error,omitempty"`
	CleanupNextRetryAt *time.Time                      `json:"cleanup_next_retry_at,omitempty"`
	CleanupLeaseOwner  string                          `json:"-"`
	CleanupLeaseUntil  *time.Time                      `json:"-"`
	CleanedAt          *time.Time                      `json:"cleaned_at,omitempty"`
	CreatedAt          time.Time                       `json:"created_at"`
	UpdatedAt          time.Time                       `json:"updated_at"`
}

type BaiduNetdiskUploadJobStatus string

const (
	BaiduUploadJobPending   BaiduNetdiskUploadJobStatus = "pending"
	BaiduUploadJobPackaging BaiduNetdiskUploadJobStatus = "packaging"
	BaiduUploadJobReady     BaiduNetdiskUploadJobStatus = "ready"
	BaiduUploadJobUploading BaiduNetdiskUploadJobStatus = "uploading"
	BaiduUploadJobCompleted BaiduNetdiskUploadJobStatus = "completed"
	BaiduUploadJobPaused    BaiduNetdiskUploadJobStatus = "paused"
	BaiduUploadJobFailed    BaiduNetdiskUploadJobStatus = "failed"
)

type BaiduNetdiskUploadFailurePhase string

const (
	BaiduUploadFailureNone      BaiduNetdiskUploadFailurePhase = ""
	BaiduUploadFailurePackaging BaiduNetdiskUploadFailurePhase = "packaging"
	BaiduUploadFailureUploading BaiduNetdiskUploadFailurePhase = "uploading"
)

type BaiduNetdiskUploadJob struct {
	ID                    int64                          `json:"id"`
	RoundID               int64                          `json:"round_id,omitempty"`
	ItemID                int64                          `json:"item_id,omitempty"`
	ModelGroupID          int64                          `json:"model_group_id"`
	ModelName             string                         `json:"model_name,omitempty"`
	AccountID             int64                          `json:"account_id"`
	RemotePath            string                         `json:"remote_path"`
	LocalPath             string                         `json:"-"`
	UploadID              string                         `json:"-"`
	Size                  int64                          `json:"size"`
	SHA256                string                         `json:"sha256"`
	FileCount             int                            `json:"file_count"`
	SourceBytes           int64                          `json:"source_bytes"`
	SourceDate            string                         `json:"source_date"`
	RemoteDirSnapshot     string                         `json:"remote_dir_snapshot"`
	ArchiveVersion        int                            `json:"archive_version"`
	PlanKey               string                         `json:"plan_key"`
	FailurePhase          BaiduNetdiskUploadFailurePhase `json:"failure_phase,omitempty"`
	Status                BaiduNetdiskUploadJobStatus    `json:"status"`
	Attempts              int                            `json:"attempts"`
	AttemptCharged        bool                           `json:"-"`
	LeaseOwner            string                         `json:"-"`
	LeaseUntil            *time.Time                     `json:"-"`
	LastError             string                         `json:"last_error,omitempty"`
	CleanupStatus         BaiduNetdiskCleanupStatus      `json:"cleanup_status,omitempty"`
	CleanupAttempts       int                            `json:"cleanup_attempts"`
	CleanupLastError      string                         `json:"cleanup_last_error,omitempty"`
	CleanedAt             *time.Time                     `json:"cleaned_at,omitempty"`
	CleanupWaitingCount   int                            `json:"cleanup_waiting_count"`
	CleanupPendingCount   int                            `json:"cleanup_pending_count"`
	CleanupCompletedCount int                            `json:"cleanup_completed_count"`
	CreatedAt             time.Time                      `json:"created_at"`
	UpdatedAt             time.Time                      `json:"updated_at"`
}

type BaiduNetdiskUploadBatchLimits struct {
	MaxFiles       int
	MaxSourceBytes int64
	ArchiveVersion int
}

func NormalizeBaiduNetdiskBatchLimits(limits BaiduNetdiskUploadBatchLimits) BaiduNetdiskUploadBatchLimits {
	if limits.MaxFiles == 0 {
		limits.MaxFiles = 100
	} else if limits.MaxFiles < 1 {
		limits.MaxFiles = 1
	} else if limits.MaxFiles > 100 {
		limits.MaxFiles = 100
	}
	if limits.MaxSourceBytes == 0 {
		limits.MaxSourceBytes = 256 << 20
	} else if limits.MaxSourceBytes < 1<<20 {
		limits.MaxSourceBytes = 1 << 20
	} else if limits.MaxSourceBytes > 1<<30 {
		limits.MaxSourceBytes = 1 << 30
	}
	limits.ArchiveVersion = 2
	return limits
}

type BaiduNetdiskUploadBatch struct {
	Job   BaiduNetdiskUploadJob
	Items []BaiduNetdiskUploadItem
}

type BaiduNetdiskUploadArtifact struct {
	LocalPath  string
	RemotePath string
	SHA256     string
	Size       int64
}

type BaiduNetdiskUploadPart struct {
	JobID         int64  `json:"job_id"`
	PartNo        int    `json:"part_no"`
	Digest        string `json:"digest"`
	Size          int64  `json:"size"`
	Status        string `json:"status"`
	RemoteBlockID string `json:"remote_block_id,omitempty"`
}

type BaiduNetdiskUploadSummary struct {
	ActiveUploadJobs int64 `json:"active_upload_jobs"`
	CleanupPending   int64 `json:"cleanup_pending"`
	CleanupCompleted int64 `json:"cleanup_completed"`
}

type BaiduNetdiskAccountRepository interface {
	Create(ctx context.Context, name string) (BaiduNetdiskAccount, error)
	List(ctx context.Context) ([]BaiduNetdiskAccount, error)
	Get(ctx context.Context, id int64) (BaiduNetdiskAccount, error)
	GetCredential(ctx context.Context, id int64) (BaiduNetdiskAccountCredential, error)
	FindByUID(ctx context.Context, uid string) (BaiduNetdiskAccount, error)
	SaveAuthorization(ctx context.Context, id int64, uid, accessCipher, refreshCipher string, expiresAt time.Time, quotaTotal, quotaUsed int64) error
	SetEnabled(ctx context.Context, id int64, enabled bool) error
	SetStatus(ctx context.Context, id int64, status BaiduNetdiskAccountStatus, lastError string) error
	BeginTokenLease(ctx context.Context, id int64, owner string, until time.Time) (bool, error)
	UpdateTokens(ctx context.Context, id int64, expectedVersion int64, accessCipher, refreshCipher string, expiresAt time.Time) (bool, error)
	CreateAuthSession(ctx context.Context, session BaiduNetdiskAuthSession) (int64, error)
	ConsumeAuthSession(ctx context.Context, stateHash string, now time.Time) (BaiduNetdiskAuthSession, error)
}

// BaiduNetdiskAccountConfigRepository is an optional administrative
// capability. Keeping it separate avoids forcing upload-worker test doubles
// and read-only consumers to implement configuration writes.
type BaiduNetdiskAccountConfigRepository interface {
	UpdateAccountConfig(ctx context.Context, id int64, input BaiduNetdiskAccountConfigUpdate, secretKeyCiphertext *string) (bool, error)
}

const BaiduNetdiskLegacyConfigMigrationMarker = "baidu_netdisk_config_migrated_v1"

type BaiduNetdiskLegacyConfigMigrationInput struct {
	AppKey                  string
	SecretKeyCiphertext     string
	RedirectURI             string
	UploadConcurrency       int
	PartSizeBytes           int64
	CompressionConcurrency  int
	UploadBufferBudgetBytes int64
	LocalArchiveMaxBytes    int64
}

type BaiduNetdiskConfigMigrationRepository interface {
	MigrateLegacyConfig(ctx context.Context, input BaiduNetdiskLegacyConfigMigrationInput) error
}

// BaiduNetdiskRemoteRootUpdater is intentionally separate from the account
// repository contract. Upload workers and existing test doubles only need
// account reads and authorization operations; administrative root changes are
// an optional capability exposed by the SQL-backed adapter.
type BaiduNetdiskRemoteRootUpdater interface {
	SetRemoteRoot(ctx context.Context, id int64, remoteRoot string) error
}

// NormalizeBaiduNetdiskRemoteRoot validates and canonicalizes the provider
// root. Baidu app-scoped paths must be absolute and may not escape /apps.
func NormalizeBaiduNetdiskRemoteRoot(value string) (string, error) {
	value = strings.TrimSpace(strings.ReplaceAll(value, "\\", "/"))
	if value == "" || !strings.HasPrefix(value, "/apps/") {
		return "", errors.New("remote root must be under /apps/")
	}
	if strings.Contains(value, "/../") || strings.HasSuffix(value, "/..") {
		return "", errors.New("remote root must be under /apps/")
	}
	clean := path.Clean(value)
	if clean == "/apps" || !strings.HasPrefix(clean, "/apps/") {
		return "", errors.New("remote root must be under /apps/")
	}
	return clean, nil
}

type BaiduNetdiskOwnedTokenUpdater interface {
	UpdateTokensForOwner(ctx context.Context, id int64, expectedVersion int64, accessCipher, refreshCipher string, expiresAt time.Time, owner string) (bool, error)
}

type BaiduNetdiskQuotaRepository interface {
	UpdateQuotaForOwner(ctx context.Context, id int64, owner string, expectedTokenVersion, total, used int64, verifiedAt time.Time) (bool, error)
}

type BaiduNetdiskAdminAuthSessionRepository interface {
	ConsumeAuthSessionForAdmin(ctx context.Context, stateHash string, adminID int64, now time.Time) (BaiduNetdiskAuthSession, error)
}

// BaiduNetdiskAccountLeaseRepository is kept separate from the account CRUD
// contract so token-refresh test doubles do not need to emulate worker leases.
type BaiduNetdiskAccountLeaseRepository interface {
	ClaimAccountLease(ctx context.Context, id int64, owner string, until time.Time) (bool, error)
	ReleaseAccountLease(ctx context.Context, id int64, owner string) error
}

type BaiduNetdiskModelGroupRepository interface {
	Create(ctx context.Context, group BaiduNetdiskModelGroup) (BaiduNetdiskModelGroup, error)
	Update(ctx context.Context, group BaiduNetdiskModelGroup) (BaiduNetdiskModelGroup, error)
	Delete(ctx context.Context, id int64) error
	List(ctx context.Context) ([]BaiduNetdiskModelGroup, error)
	FindByModel(ctx context.Context, model string) (BaiduNetdiskModelGroup, error)
}

type BaiduNetdiskUploadRepository interface {
	EnsureItem(ctx context.Context, item BaiduNetdiskUploadItem) (BaiduNetdiskUploadItem, error)
	ListItems(ctx context.Context, accountID int64, statuses []BaiduNetdiskUploadItemStatus, limit int) ([]BaiduNetdiskUploadItem, error)
	UpdateItem(ctx context.Context, item BaiduNetdiskUploadItem, expected BaiduNetdiskUploadItemStatus) (bool, error)
	CreateJob(ctx context.Context, job BaiduNetdiskUploadJob) (BaiduNetdiskUploadJob, error)
	ListJobs(ctx context.Context, accountID int64, statuses []BaiduNetdiskUploadJobStatus, limit int) ([]BaiduNetdiskUploadJob, error)
	UpdateJob(ctx context.Context, job BaiduNetdiskUploadJob, expected BaiduNetdiskUploadJobStatus) (bool, error)
	ListJobsForItems(ctx context.Context, itemIDs []int64) ([]BaiduNetdiskUploadJob, error)
	ListParts(ctx context.Context, jobID int64) ([]BaiduNetdiskUploadPart, error)
	UpsertPart(ctx context.Context, part BaiduNetdiskUploadPart) error
}

type BaiduNetdiskUploadBatchPlanningRepository interface {
	PlanNextBatch(ctx context.Context, accountID int64, owner string, now time.Time, limits BaiduNetdiskUploadBatchLimits) (BaiduNetdiskUploadBatch, bool, error)
}

type BaiduNetdiskPackagingLeaseRepository interface {
	ClaimNextPackagingJob(ctx context.Context, accountID int64, owner string, now, until time.Time, maxAttempts int) (BaiduNetdiskUploadBatch, bool, error)
	CompletePackaging(ctx context.Context, jobID int64, owner string, artifact BaiduNetdiskUploadArtifact) (BaiduNetdiskUploadJob, bool, error)
	FailPackaging(ctx context.Context, jobID int64, owner, lastError string) (int, bool, error)
	RequeuePackaging(ctx context.Context, jobID int64, owner, lastError string, refundAttempt bool) (bool, error)
}

type BaiduNetdiskUploadQueueRepository interface {
	ClaimNextUploadJob(ctx context.Context, accountID int64, owner string, now, until time.Time, maxAttempts int) (BaiduNetdiskUploadJob, bool, error)
	// FailLeasedUpload records a failure; terminal=true marks it as non-retryable.
	FailLeasedUpload(ctx context.Context, jobID int64, owner, lastError string, terminal bool) (int, bool, error)
	RequeueLeasedUpload(ctx context.Context, jobID int64, owner, lastError string, refundAttempt bool) (int, bool, error)
	RequeueLeasedUploadForPackaging(ctx context.Context, jobID int64, owner, lastError string, refundAttempt bool) (int, bool, error)
}

type BaiduNetdiskUploadJobLeaseRenewer interface {
	RenewJobLease(ctx context.Context, jobID int64, owner string, until time.Time) (bool, error)
}

type BaiduNetdiskUploadCheckpointRepository interface {
	UpdateLeasedUploadCheckpoint(ctx context.Context, jobID int64, owner, uploadID string) (bool, error)
}

type BaiduNetdiskUploadJobItemsRepository interface {
	ListJobItems(ctx context.Context, jobID int64) ([]BaiduNetdiskUploadItem, error)
}

type BaiduNetdiskUploadAllocationRepository interface {
	LoadAllocationCursor(ctx context.Context) (int64, error)
	AllocateAndAdvance(ctx context.Context, expectedCursor int64, file requestaudit.FileIndex, route BaiduNetdiskUploadRoute) (BaiduNetdiskUploadItem, error)
	CountUnmatchedByModel(ctx context.Context) (map[string]int64, error)
}

// BaiduNetdiskUploadRoundRepository owns the durable scan-round state. The
// create operation snapshots MAX(request_audit_files.id) and reuses an
// existing active round when another request races with it.
type BaiduNetdiskUploadRoundRepository interface {
	CreateOrGetActiveRound(ctx context.Context, trigger BaiduNetdiskUploadRoundTrigger, adminUserID *int64) (BaiduNetdiskUploadRound, bool, error)
	GetUploadRound(ctx context.Context, id int64) (BaiduNetdiskUploadRound, error)
	GetActiveUploadRound(ctx context.Context) (BaiduNetdiskUploadRound, bool, error)
	GetLatestFailedAutomaticUploadRound(ctx context.Context) (BaiduNetdiskUploadRound, bool, error)
	UpdateUploadRound(ctx context.Context, id int64, update BaiduNetdiskUploadRoundUpdate) (BaiduNetdiskUploadRound, error)
	RefreshUploadRoundProgress(ctx context.Context, id int64) (BaiduNetdiskUploadRound, error)
}

// BaiduNetdiskUploadRoundAllocationRepository advances a round cursor in the
// same transaction that inserts the idempotent upload item.
type BaiduNetdiskUploadRoundAllocationRepository interface {
	AllocateAndAdvanceRound(ctx context.Context, roundID, expectedCursor, maxAuditFileID int64, file requestaudit.FileIndex, route BaiduNetdiskUploadRoute) (BaiduNetdiskUploadItem, error)
}

type BaiduNetdiskUploadUnmatchedRoutingRepository interface {
	RouteUnmatched(ctx context.Context, routes map[string]BaiduNetdiskUploadRoute, limit int) (BaiduNetdiskUploadRoutingResult, error)
}

type BaiduNetdiskUploadItemPageRepository interface {
	ListItemsAfterID(ctx context.Context, accountID, afterID int64, statuses []BaiduNetdiskUploadItemStatus, limit int) ([]BaiduNetdiskUploadItem, error)
}

// BaiduNetdiskUploadLeaseRepository owns the atomic transitions used by upload
// workers. Updates after a claim must carry the same owner to fence stale jobs.
type BaiduNetdiskUploadLeaseRepository interface {
	ClaimJobLease(ctx context.Context, id int64, owner string, until time.Time, maxAttempts int) (BaiduNetdiskUploadJob, bool, error)
	UpdateLeasedJob(ctx context.Context, job BaiduNetdiskUploadJob, expected BaiduNetdiskUploadJobStatus, owner string) (bool, error)
}

type BaiduNetdiskUploadCompletionRepository interface {
	CompleteLeasedUpload(ctx context.Context, job BaiduNetdiskUploadJob, owner string) (updatedCount int, applied bool, err error)
	RecoverCompletedUpload(ctx context.Context, jobID int64) (updatedCount int, applied bool, err error)
	ListCompletedUploadsForRecovery(ctx context.Context, limit int) ([]BaiduNetdiskUploadJob, error)
}

type BaiduNetdiskCleanupRepository interface {
	ClaimPendingCleanup(ctx context.Context, owner string, now, until time.Time, limit int) ([]BaiduNetdiskUploadItem, error)
	CompleteCleanup(ctx context.Context, itemID int64, owner string, cleanedAt time.Time) (bool, error)
	FailCleanup(ctx context.Context, itemID int64, owner, lastError string, nextRetry time.Time) (bool, error)
	ListCompletedArchives(ctx context.Context, limit int) ([]BaiduNetdiskUploadJob, error)
	ClearCompletedArchive(ctx context.Context, jobID int64, localPath string) (bool, error)
}

type BaiduNetdiskUploadSummaryRepository interface {
	GetUploadSummary(ctx context.Context) (BaiduNetdiskUploadSummary, error)
}

type BaiduNetdiskUploadArchiveUsageRepository interface {
	GetLocalArchiveUsage(ctx context.Context, accountID int64) (int64, error)
}

type BaiduNetdiskUploadArchiveStore interface {
	TrustedUploadRoot() string
	OpenUploadArchive(localPath string) (*os.File, error)
	RemoveUploadArchive(localPath string) error
}

type BaiduNetdiskCredentialCipher interface {
	Encrypt(string) (string, error)
	Decrypt(string) (string, error)
}
