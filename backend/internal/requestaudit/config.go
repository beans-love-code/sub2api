package requestaudit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

const (
	// RuntimeConfigVersion is the schema version stored in settings.value.
	RuntimeConfigVersion = 1

	// RuntimeConfigSettingKey is deliberately separate from management audit
	// logs so request-audit configuration cannot be confused with admin events.
	RuntimeConfigSettingKey = "request_audit_config"
)

var (
	ErrInvalidRuntimeConfigVersion = errors.New("invalid request audit runtime config version")
	ErrInvalidRetentionDays        = errors.New("request audit retention days must be zero or positive")
	ErrRuntimeConfigCorrupt        = errors.New("request audit runtime config is corrupt")
	ErrConfigStoreUnavailable      = errors.New("request audit config store is unavailable")
	ErrSnapshotStoreUnavailable    = errors.New("request audit snapshot store is unavailable")
)

// RuntimeConfig contains administrator-controlled capture behavior. Its
// CaptureEnabled field is the sole switch for creating new audit records.
type RuntimeConfig struct {
	Version                 int      `json:"version"`
	CaptureEnabled          bool     `json:"capture_enabled"`
	ModelAllowlist          []string `json:"model_allowlist"`
	ExcludedUserIDs         []int64  `json:"excluded_user_ids"`
	CaptureUpstreamRequests bool     `json:"capture_upstream_requests"`
	CaptureStreamEvents     bool     `json:"capture_stream_events"`
	RetentionDays           int      `json:"retention_days"`
}

// ConfigStore is the persistence boundary used by the request-audit manager.
// Implementations must not be called by request hot paths; callers load once
// and publish an immutable Snapshot instead.
type ConfigStore interface {
	Load(context.Context) (RuntimeConfig, error)
	Save(context.Context, RuntimeConfig) error
}

func DefaultRuntimeConfig() RuntimeConfig {
	return RuntimeConfig{
		Version:         RuntimeConfigVersion,
		ModelAllowlist:  []string{},
		ExcludedUserIDs: []int64{},
		RetentionDays:   30,
	}
}

// NormalizeRuntimeConfig validates and canonicalizes a runtime configuration.
// It preserves an explicit retention_days=0, which means no automatic cleanup.
func NormalizeRuntimeConfig(cfg RuntimeConfig) (RuntimeConfig, error) {
	if cfg.Version == 0 {
		cfg.Version = RuntimeConfigVersion
	}
	if cfg.Version != RuntimeConfigVersion {
		return RuntimeConfig{}, fmt.Errorf("%w: got %d, want %d", ErrInvalidRuntimeConfigVersion, cfg.Version, RuntimeConfigVersion)
	}
	if cfg.RetentionDays < 0 {
		return RuntimeConfig{}, ErrInvalidRetentionDays
	}

	cfg.ModelAllowlist = normalizeModels(cfg.ModelAllowlist)
	cfg.ExcludedUserIDs = normalizeUserIDs(cfg.ExcludedUserIDs)
	return cfg, nil
}

func normalizeModels(values []string) []string {
	if len(values) == 0 {
		return []string{}
	}
	result := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.ToLower(strings.TrimSpace(value))
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result
}

func normalizeUserIDs(values []int64) []int64 {
	if len(values) == 0 {
		return []int64{}
	}
	result := make([]int64, 0, len(values))
	seen := make(map[int64]struct{}, len(values))
	for _, value := range values {
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result
}

func EncodeRuntimeConfig(cfg RuntimeConfig) ([]byte, error) {
	normalized, err := NormalizeRuntimeConfig(cfg)
	if err != nil {
		return nil, err
	}
	return json.Marshal(normalized)
}

// DecodeRuntimeConfig rejects unknown fields and trailing JSON values. The
// defaults are applied before decoding so omitted fields retain safe defaults,
// while an explicit retention_days=0 remains distinguishable from omission.
func DecodeRuntimeConfig(raw string) (RuntimeConfig, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return DefaultRuntimeConfig(), nil
	}
	if trimmed == "null" {
		return RuntimeConfig{}, fmt.Errorf("%w: null is not an object", ErrRuntimeConfigCorrupt)
	}
	cfg := DefaultRuntimeConfig()
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return RuntimeConfig{}, fmt.Errorf("%w: %v", ErrRuntimeConfigCorrupt, err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return RuntimeConfig{}, fmt.Errorf("%w: trailing JSON value", ErrRuntimeConfigCorrupt)
		}
		return RuntimeConfig{}, fmt.Errorf("%w: trailing JSON: %v", ErrRuntimeConfigCorrupt, err)
	}
	normalized, err := NormalizeRuntimeConfig(cfg)
	if err != nil {
		return RuntimeConfig{}, fmt.Errorf("%w: %v", ErrRuntimeConfigCorrupt, err)
	}
	return normalized, nil
}

func cloneRuntimeConfig(cfg RuntimeConfig) RuntimeConfig {
	cfg.ModelAllowlist = append([]string(nil), cfg.ModelAllowlist...)
	cfg.ExcludedUserIDs = append([]int64(nil), cfg.ExcludedUserIDs...)
	if cfg.ModelAllowlist == nil {
		cfg.ModelAllowlist = []string{}
	}
	if cfg.ExcludedUserIDs == nil {
		cfg.ExcludedUserIDs = []int64{}
	}
	return cfg
}
