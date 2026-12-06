package config

import (
	"path/filepath"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
)

func TestRequestAuditDefaults(t *testing.T) {
	resetViperWithJWTSecret(t)

	cfg, err := Load()
	require.NoError(t, err)
	require.False(t, cfg.RequestAudit.Enabled)
	wantUploadRoot, err := filepath.Abs(filepath.Join("data", "request-audit-upload"))
	require.NoError(t, err)
	require.Equal(t, filepath.Join("data", "request-audit"), cfg.RequestAudit.RootDir)
	require.Equal(t, wantUploadRoot, cfg.BaiduNetdisk.LocalRootDir)
	require.Equal(t, "fail_open", cfg.RequestAudit.FailureMode)
	require.Equal(t, 4, cfg.RequestAudit.WorkerCount)
	require.Equal(t, 256, cfg.RequestAudit.QueueSize)
	require.Equal(t, int64(64*1024*1024), cfg.RequestAudit.MaxRecordBytes)
	require.Equal(t, 300, cfg.RequestAudit.StaleOpenAfterSeconds)
	require.Equal(t, 5, cfg.RequestAudit.ScanIntervalSeconds)
}

func TestBaiduNetdiskLocalRootDirNormalizesExplicitRelativePath(t *testing.T) {
	resetViperWithJWTSecret(t)
	viper.Set("baidu_netdisk.local_root_dir", filepath.Join("var", "audit-uploads"))

	cfg, err := Load()
	require.NoError(t, err)
	want, err := filepath.Abs(filepath.Join("var", "audit-uploads"))
	require.NoError(t, err)
	require.Equal(t, want, cfg.BaiduNetdisk.LocalRootDir)
}

func TestRequestAuditRootDirUsesDataDir(t *testing.T) {
	resetViperWithJWTSecret(t)
	dataDir := t.TempDir()
	t.Setenv("DATA_DIR", dataDir)

	cfg, err := Load()
	require.NoError(t, err)
	require.Equal(t, filepath.Join(dataDir, "request-audit"), cfg.RequestAudit.RootDir)
}

func TestRequestAuditLoadsEveryFieldFromEnvironment(t *testing.T) {
	resetViperWithJWTSecret(t)
	rootDir := filepath.Join(t.TempDir(), "audit")
	t.Setenv("REQUEST_AUDIT_ENABLED", "true")
	t.Setenv("REQUEST_AUDIT_ROOT_DIR", rootDir)
	t.Setenv("REQUEST_AUDIT_FAILURE_MODE", "fail_closed")
	t.Setenv("REQUEST_AUDIT_WORKER_COUNT", "8")
	t.Setenv("REQUEST_AUDIT_QUEUE_SIZE", "1024")
	t.Setenv("REQUEST_AUDIT_MAX_RECORD_BYTES", "134217728")
	t.Setenv("REQUEST_AUDIT_STALE_OPEN_AFTER_SECONDS", "600")
	t.Setenv("REQUEST_AUDIT_SCAN_INTERVAL_SECONDS", "10")

	cfg, err := Load()
	require.NoError(t, err)
	require.True(t, cfg.RequestAudit.Enabled)
	require.Equal(t, rootDir, cfg.RequestAudit.RootDir)
	require.Equal(t, "fail_closed", cfg.RequestAudit.FailureMode)
	require.Equal(t, 8, cfg.RequestAudit.WorkerCount)
	require.Equal(t, 1024, cfg.RequestAudit.QueueSize)
	require.Equal(t, int64(134217728), cfg.RequestAudit.MaxRecordBytes)
	require.Equal(t, 600, cfg.RequestAudit.StaleOpenAfterSeconds)
	require.Equal(t, 10, cfg.RequestAudit.ScanIntervalSeconds)
}

func TestRequestAuditRejectsInvalidFailureMode(t *testing.T) {
	resetViperWithJWTSecret(t)
	viper.Set("request_audit.failure_mode", "ignore")

	_, err := Load()
	require.ErrorContains(t, err, "request_audit.failure_mode")
}

func TestRequestAuditRejectsResourceValuesOutsideLimits(t *testing.T) {
	tests := []struct {
		name    string
		key     string
		value   any
		errText string
	}{
		{name: "worker count zero", key: "request_audit.worker_count", value: 0, errText: "request_audit.worker_count"},
		{name: "worker count too large", key: "request_audit.worker_count", value: 65, errText: "request_audit.worker_count"},
		{name: "queue size zero", key: "request_audit.queue_size", value: 0, errText: "request_audit.queue_size"},
		{name: "queue size too large", key: "request_audit.queue_size", value: 65537, errText: "request_audit.queue_size"},
		{name: "record limit zero", key: "request_audit.max_record_bytes", value: 0, errText: "request_audit.max_record_bytes"},
		{name: "record limit too large", key: "request_audit.max_record_bytes", value: int64(1024*1024*1024 + 1), errText: "request_audit.max_record_bytes"},
		{name: "stale interval zero", key: "request_audit.stale_open_after_seconds", value: 0, errText: "request_audit.stale_open_after_seconds"},
		{name: "stale interval too large", key: "request_audit.stale_open_after_seconds", value: 86401, errText: "request_audit.stale_open_after_seconds"},
		{name: "scan interval zero", key: "request_audit.scan_interval_seconds", value: 0, errText: "request_audit.scan_interval_seconds"},
		{name: "scan interval too large", key: "request_audit.scan_interval_seconds", value: 3601, errText: "request_audit.scan_interval_seconds"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resetViperWithJWTSecret(t)
			viper.Set(test.key, test.value)

			_, err := Load()
			require.ErrorContains(t, err, test.errText)
		})
	}
}
