package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
)

const (
	SettingKeyBaiduNetdiskAutoUploadEnabled      = "baidu_netdisk_auto_upload_enabled"
	SettingKeyBaiduNetdiskCompressionConcurrency = "baidu_netdisk_compression_concurrency"
	SettingKeyBaiduNetdiskUploadBufferBudget     = "baidu_netdisk_upload_buffer_budget_bytes"
	SettingKeyBaiduNetdiskLocalArchiveMax        = "baidu_netdisk_local_archive_max_bytes"
	SettingKeyBaiduNetdiskCheckIntervalSeconds   = "baidu_netdisk_check_interval_seconds"
	SettingKeyBaiduNetdiskUploadControllerStatus = "baidu_netdisk_upload_controller_status"

	DefaultBaiduNetdiskCompressionConcurrency = 2
	DefaultBaiduNetdiskUploadBufferBudget     = int64(128 << 20)
	DefaultBaiduNetdiskLocalArchiveMax        = int64(4 << 30)
	DefaultBaiduNetdiskCheckIntervalSeconds   = 1800
)

type BaiduNetdiskRuntimeSettings struct {
	AutoUploadEnabled       bool  `json:"auto_upload_enabled"`
	CompressionConcurrency  int   `json:"compression_concurrency"`
	UploadBufferBudgetBytes int64 `json:"upload_buffer_budget_bytes"`
	LocalArchiveMaxBytes    int64 `json:"local_archive_max_bytes"`
	CheckIntervalSeconds    int   `json:"check_interval_seconds"`
}

type BaiduNetdiskRuntimeSettingsUpdate struct {
	AutoUploadEnabled       *bool  `json:"auto_upload_enabled,omitempty"`
	CompressionConcurrency  *int   `json:"compression_concurrency,omitempty"`
	UploadBufferBudgetBytes *int64 `json:"upload_buffer_budget_bytes,omitempty"`
	LocalArchiveMaxBytes    *int64 `json:"local_archive_max_bytes,omitempty"`
}

type BaiduNetdiskRuntimeSettingsService struct {
	repo     SettingRepository
	mu       sync.RWMutex
	snapshot *BaiduNetdiskRuntimeSettings
	observer func(BaiduNetdiskRuntimeSettings)
}

func NewBaiduNetdiskRuntimeSettingsService(repo SettingRepository) *BaiduNetdiskRuntimeSettingsService {
	return &BaiduNetdiskRuntimeSettingsService{repo: repo}
}

func (s *BaiduNetdiskRuntimeSettingsService) SetObserver(observer func(BaiduNetdiskRuntimeSettings)) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.observer = observer
	s.mu.Unlock()
}

func (s *BaiduNetdiskRuntimeSettingsService) Snapshot(ctx context.Context) (BaiduNetdiskRuntimeSettings, error) {
	if s == nil || s.repo == nil {
		return BaiduNetdiskRuntimeSettings{}, errors.New("baidu netdisk runtime settings are unavailable")
	}
	values, err := s.repo.GetMultiple(ctx, baiduNetdiskRuntimeSettingKeys())
	if err != nil {
		return BaiduNetdiskRuntimeSettings{}, fmt.Errorf("load baidu netdisk runtime settings: %w", err)
	}
	settings, err := parseBaiduNetdiskRuntimeSettings(values)
	if err != nil {
		return BaiduNetdiskRuntimeSettings{}, err
	}
	s.mu.Lock()
	s.snapshot = &settings
	s.mu.Unlock()
	return settings, nil
}

func (s *BaiduNetdiskRuntimeSettingsService) Update(ctx context.Context, update BaiduNetdiskRuntimeSettingsUpdate) (BaiduNetdiskRuntimeSettings, error) {
	if s == nil || s.repo == nil {
		return BaiduNetdiskRuntimeSettings{}, errors.New("baidu netdisk runtime settings are unavailable")
	}
	current, err := s.Snapshot(ctx)
	if err != nil {
		return BaiduNetdiskRuntimeSettings{}, err
	}
	if update.AutoUploadEnabled != nil {
		current.AutoUploadEnabled = *update.AutoUploadEnabled
	}
	if update.CompressionConcurrency != nil {
		current.CompressionConcurrency = *update.CompressionConcurrency
	}
	if update.UploadBufferBudgetBytes != nil {
		current.UploadBufferBudgetBytes = *update.UploadBufferBudgetBytes
	}
	if update.LocalArchiveMaxBytes != nil {
		current.LocalArchiveMaxBytes = *update.LocalArchiveMaxBytes
	}
	current.CheckIntervalSeconds = DefaultBaiduNetdiskCheckIntervalSeconds
	if err := validateBaiduNetdiskRuntimeSettings(current); err != nil {
		return BaiduNetdiskRuntimeSettings{}, err
	}
	if err := s.repo.SetMultiple(ctx, map[string]string{
		SettingKeyBaiduNetdiskAutoUploadEnabled:      strconv.FormatBool(current.AutoUploadEnabled),
		SettingKeyBaiduNetdiskCompressionConcurrency: strconv.Itoa(current.CompressionConcurrency),
		SettingKeyBaiduNetdiskUploadBufferBudget:     strconv.FormatInt(current.UploadBufferBudgetBytes, 10),
		SettingKeyBaiduNetdiskLocalArchiveMax:        strconv.FormatInt(current.LocalArchiveMaxBytes, 10),
		SettingKeyBaiduNetdiskCheckIntervalSeconds:   strconv.Itoa(DefaultBaiduNetdiskCheckIntervalSeconds),
	}); err != nil {
		return BaiduNetdiskRuntimeSettings{}, fmt.Errorf("save baidu netdisk runtime settings: %w", err)
	}
	s.mu.Lock()
	s.snapshot = &current
	observer := s.observer
	s.mu.Unlock()
	if observer != nil {
		observer(current)
	}
	return current, nil
}

func baiduNetdiskRuntimeSettingKeys() []string {
	return []string{
		SettingKeyBaiduNetdiskAutoUploadEnabled,
		SettingKeyBaiduNetdiskCompressionConcurrency,
		SettingKeyBaiduNetdiskUploadBufferBudget,
		SettingKeyBaiduNetdiskLocalArchiveMax,
		SettingKeyBaiduNetdiskCheckIntervalSeconds,
	}
}

func parseBaiduNetdiskRuntimeSettings(values map[string]string) (BaiduNetdiskRuntimeSettings, error) {
	settings := BaiduNetdiskRuntimeSettings{
		CompressionConcurrency:  DefaultBaiduNetdiskCompressionConcurrency,
		UploadBufferBudgetBytes: DefaultBaiduNetdiskUploadBufferBudget,
		LocalArchiveMaxBytes:    DefaultBaiduNetdiskLocalArchiveMax,
		CheckIntervalSeconds:    DefaultBaiduNetdiskCheckIntervalSeconds,
	}
	var err error
	if raw, ok := values[SettingKeyBaiduNetdiskAutoUploadEnabled]; ok {
		settings.AutoUploadEnabled, err = strconv.ParseBool(raw)
		if err != nil {
			return BaiduNetdiskRuntimeSettings{}, fmt.Errorf("invalid baidu netdisk auto upload setting: %w", err)
		}
	}
	if raw, ok := values[SettingKeyBaiduNetdiskCompressionConcurrency]; ok {
		settings.CompressionConcurrency, err = strconv.Atoi(raw)
		if err != nil {
			return BaiduNetdiskRuntimeSettings{}, fmt.Errorf("invalid baidu netdisk compression concurrency: %w", err)
		}
	}
	if raw, ok := values[SettingKeyBaiduNetdiskUploadBufferBudget]; ok {
		settings.UploadBufferBudgetBytes, err = strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return BaiduNetdiskRuntimeSettings{}, fmt.Errorf("invalid baidu netdisk upload buffer budget: %w", err)
		}
	}
	if raw, ok := values[SettingKeyBaiduNetdiskLocalArchiveMax]; ok {
		settings.LocalArchiveMaxBytes, err = strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return BaiduNetdiskRuntimeSettings{}, fmt.Errorf("invalid baidu netdisk local archive limit: %w", err)
		}
	}
	// The interval is intentionally fixed and never controlled by persisted data.
	settings.CheckIntervalSeconds = DefaultBaiduNetdiskCheckIntervalSeconds
	return settings, validateBaiduNetdiskRuntimeSettings(settings)
}

func validateBaiduNetdiskRuntimeSettings(settings BaiduNetdiskRuntimeSettings) error {
	if settings.CompressionConcurrency < 1 || settings.CompressionConcurrency > 8 {
		return errors.New("baidu netdisk compression concurrency must be between 1 and 8")
	}
	if settings.UploadBufferBudgetBytes < 8<<20 || settings.UploadBufferBudgetBytes > 4<<30 {
		return errors.New("baidu netdisk upload buffer budget must be between 8 MiB and 4 GiB")
	}
	if settings.LocalArchiveMaxBytes < 256<<20 || settings.LocalArchiveMaxBytes > 1<<40 {
		return errors.New("baidu netdisk local archive limit must be between 256 MiB and 1 TiB")
	}
	if settings.CheckIntervalSeconds != DefaultBaiduNetdiskCheckIntervalSeconds {
		return errors.New("baidu netdisk check interval is fixed at 1800 seconds")
	}
	return nil
}

func (s BaiduNetdiskRuntimeSettings) MarshalJSON() ([]byte, error) {
	type alias BaiduNetdiskRuntimeSettings
	return json.Marshal(alias(s))
}

func (s *BaiduNetdiskRuntimeSettingsService) LoadUploadControllerStatus(ctx context.Context) (BaiduNetdiskUploadControllerStatus, error) {
	if s == nil || s.repo == nil {
		return BaiduNetdiskUploadControllerStatus{}, errors.New("baidu netdisk runtime settings are unavailable")
	}
	raw, err := s.repo.GetValue(ctx, SettingKeyBaiduNetdiskUploadControllerStatus)
	if errors.Is(err, ErrSettingNotFound) {
		return BaiduNetdiskUploadControllerStatus{State: BaiduUploadControllerDisabled}, nil
	}
	if err != nil {
		return BaiduNetdiskUploadControllerStatus{}, fmt.Errorf("load baidu netdisk upload controller status: %w", err)
	}
	var status BaiduNetdiskUploadControllerStatus
	if err := json.Unmarshal([]byte(raw), &status); err != nil {
		return BaiduNetdiskUploadControllerStatus{}, fmt.Errorf("decode baidu netdisk upload controller status: %w", err)
	}
	if status.State == "" {
		status.State = BaiduUploadControllerDisabled
	}
	return status, nil
}

func (s *BaiduNetdiskRuntimeSettingsService) SaveUploadControllerStatus(ctx context.Context, status BaiduNetdiskUploadControllerStatus) error {
	if s == nil || s.repo == nil {
		return errors.New("baidu netdisk runtime settings are unavailable")
	}
	payload, err := json.Marshal(status)
	if err != nil {
		return fmt.Errorf("encode baidu netdisk upload controller status: %w", err)
	}
	if err := s.repo.Set(ctx, SettingKeyBaiduNetdiskUploadControllerStatus, string(payload)); err != nil {
		return fmt.Errorf("save baidu netdisk upload controller status: %w", err)
	}
	return nil
}
