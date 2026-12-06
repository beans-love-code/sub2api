package config

import (
	"encoding/json"
	"path/filepath"
	"strconv"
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
	require.Empty(t, cfg.RequestAudit.NodeID)
	require.Equal(t, 90, cfg.RequestAudit.DiskThresholdPercent)
	require.True(t, cfg.RequestAudit.AutoDiscoverVolumes)
	require.Empty(t, cfg.RequestAudit.OverflowReceiverNodeID)
	require.Empty(t, cfg.RequestAudit.OverflowReceiverURL)
	require.Empty(t, cfg.RequestAudit.OverflowReceiverToken)
	require.False(t, cfg.RequestAudit.ReceiverEnabled)
	require.Empty(t, cfg.RequestAudit.ReceiverToken)
	require.Equal(t, cfg.RequestAudit.RootDir, cfg.RequestAudit.ReceiverRootDir)
}

func TestRequestAuditAutoDiscoverVolumesCanBeDisabled(t *testing.T) {
	resetViperWithJWTSecret(t)
	viper.Set("request_audit.auto_discover_volumes", false)

	cfg, err := Load()
	require.NoError(t, err)
	require.False(t, cfg.RequestAudit.AutoDiscoverVolumes)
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

func TestRequestAuditVolumesNormalizePathsAndRequireMountedRoots(t *testing.T) {
	resetViperWithJWTSecret(t)
	viper.Set("request_audit.root_dir", filepath.Join("var", "audit-primary"))
	viper.Set("request_audit.volumes", []map[string]any{{
		"id": " primary ", "root_dir": filepath.Join("var", "audit-primary"), "mount_point": ".",
	}})

	cfg, err := Load()
	require.NoError(t, err)
	require.Len(t, cfg.RequestAudit.Volumes, 1)
	wantRoot, err := filepath.Abs(filepath.Join("var", "audit-primary"))
	require.NoError(t, err)
	wantMount, err := filepath.Abs(".")
	require.NoError(t, err)
	require.Equal(t, "primary", cfg.RequestAudit.Volumes[0].ID)
	require.Equal(t, wantRoot, cfg.RequestAudit.Volumes[0].RootDir)
	require.Equal(t, wantMount, cfg.RequestAudit.Volumes[0].MountPoint)
}

func TestRequestAuditVolumesRejectMissingOrInvalidMountPoint(t *testing.T) {
	tests := []struct {
		name    string
		volume  map[string]any
		errText string
	}{
		{name: "mount point required", volume: map[string]any{"id": "disk-a", "root_dir": "/mnt/a/audit"}, errText: "mount_point is required"},
		{name: "root must be below mount point", volume: map[string]any{"id": "disk-a", "root_dir": "/var/audit", "mount_point": "/mnt/a"}, errText: "must be inside mount_point"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resetViperWithJWTSecret(t)
			viper.Set("request_audit.volumes", []map[string]any{test.volume})
			_, err := Load()
			require.ErrorContains(t, err, test.errText)
		})
	}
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

func TestRequestAuditLoadsOverflowConfigFromEnvironment(t *testing.T) {
	resetViperWithJWTSecret(t)
	receiverRoot := filepath.Join(t.TempDir(), "receiver-audit")
	sharedToken := "request-audit-receiver-token-with-at-least-32-bytes"
	t.Setenv("REQUEST_AUDIT_NODE_ID", "load-node-1")
	t.Setenv("REQUEST_AUDIT_DISK_THRESHOLD_PERCENT", "82")
	t.Setenv("REQUEST_AUDIT_OVERFLOW_RECEIVER_NODE_ID", "storage-node-1")
	t.Setenv("REQUEST_AUDIT_OVERFLOW_RECEIVER_URL", "https://audit-storage.example/internal/request-audit")
	t.Setenv("REQUEST_AUDIT_OVERFLOW_RECEIVER_TOKEN", sharedToken)
	t.Setenv("REQUEST_AUDIT_RECEIVER_ENABLED", "true")
	t.Setenv("REQUEST_AUDIT_RECEIVER_TOKEN", sharedToken)
	t.Setenv("REQUEST_AUDIT_RECEIVER_ROOT_DIR", receiverRoot)

	cfg, err := Load()
	require.NoError(t, err)
	require.Equal(t, "load-node-1", cfg.RequestAudit.NodeID)
	require.Equal(t, 82, cfg.RequestAudit.DiskThresholdPercent)
	require.Equal(t, "storage-node-1", cfg.RequestAudit.OverflowReceiverNodeID)
	require.Equal(t, "https://audit-storage.example/internal/request-audit", cfg.RequestAudit.OverflowReceiverURL)
	require.Equal(t, sharedToken, cfg.RequestAudit.OverflowReceiverToken)
	require.True(t, cfg.RequestAudit.ReceiverEnabled)
	require.Equal(t, sharedToken, cfg.RequestAudit.ReceiverToken)
	require.Equal(t, receiverRoot, cfg.RequestAudit.ReceiverRootDir)

	encoded, err := json.Marshal(cfg)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), sharedToken)
}

func TestRequestAuditRejectsInvalidDiskThresholdPercent(t *testing.T) {
	for _, threshold := range []int{-1, 101} {
		t.Run("threshold_"+strconv.Itoa(threshold), func(t *testing.T) {
			resetViperWithJWTSecret(t)
			viper.Set("request_audit.disk_threshold_percent", threshold)
			_, err := Load()
			require.ErrorContains(t, err, "request_audit.disk_threshold_percent")
		})
	}
}

func TestRequestAuditRejectsMalformedNodeID(t *testing.T) {
	resetViperWithJWTSecret(t)
	viper.Set("request_audit.node_id", "load/node-1")

	_, err := Load()
	require.ErrorContains(t, err, "request_audit.node_id")
}

func TestRequestAuditRequiresCompleteOverflowReceiverConfig(t *testing.T) {
	tests := []struct {
		name    string
		set     func()
		wantErr string
	}{
		{
			name: "source node ID is required",
			set: func() {
				viper.Set("request_audit.overflow_receiver_node_id", "storage-1")
				viper.Set("request_audit.overflow_receiver_url", "https://storage.example/audit")
				viper.Set("request_audit.overflow_receiver_token", "request-audit-overflow-token-with-32-bytes")
			},
			wantErr: "request_audit.node_id",
		},
		{
			name: "all receiver fields are required together",
			set: func() {
				viper.Set("request_audit.node_id", "load-1")
				viper.Set("request_audit.overflow_receiver_node_id", "storage-1")
				viper.Set("request_audit.overflow_receiver_url", "https://storage.example/audit")
			},
			wantErr: "request_audit.overflow_receiver_token",
		},
		{
			name: "self receiver is rejected",
			set: func() {
				viper.Set("request_audit.node_id", "same-node")
				viper.Set("request_audit.overflow_receiver_node_id", "same-node")
				viper.Set("request_audit.overflow_receiver_url", "https://storage.example/audit")
				viper.Set("request_audit.overflow_receiver_token", "request-audit-overflow-token-with-32-bytes")
			},
			wantErr: "request_audit.overflow_receiver_node_id",
		},
		{
			name: "public receiver requires TLS",
			set: func() {
				viper.Set("request_audit.node_id", "load-1")
				viper.Set("request_audit.overflow_receiver_node_id", "storage-1")
				viper.Set("request_audit.overflow_receiver_url", "http://203.0.113.10:8080/internal/audit")
				viper.Set("request_audit.overflow_receiver_token", "request-audit-overflow-token-with-32-bytes")
			},
			wantErr: "HTTPS",
		},
		{
			name: "malformed receiver URL is rejected",
			set: func() {
				viper.Set("request_audit.node_id", "load-1")
				viper.Set("request_audit.overflow_receiver_node_id", "storage-1")
				viper.Set("request_audit.overflow_receiver_url", "storage.example/audit")
				viper.Set("request_audit.overflow_receiver_token", "request-audit-overflow-token-with-32-bytes")
			},
			wantErr: "request_audit.overflow_receiver_url",
		},
		{
			name: "weak receiver token is rejected",
			set: func() {
				viper.Set("request_audit.node_id", "load-1")
				viper.Set("request_audit.overflow_receiver_node_id", "storage-1")
				viper.Set("request_audit.overflow_receiver_url", "https://storage.example/audit")
				viper.Set("request_audit.overflow_receiver_token", "short-token")
			},
			wantErr: "at least 32 bytes",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resetViperWithJWTSecret(t)
			test.set()
			_, err := Load()
			require.ErrorContains(t, err, test.wantErr)
		})
	}
}

func TestRequestAuditAllowsPrivateHTTPOverflowReceiver(t *testing.T) {
	resetViperWithJWTSecret(t)
	viper.Set("request_audit.node_id", "load-1")
	viper.Set("request_audit.overflow_receiver_node_id", "storage-1")
	viper.Set("request_audit.overflow_receiver_url", "http://10.0.0.5:8080/internal/audit")
	viper.Set("request_audit.overflow_receiver_token", "request-audit-overflow-token-with-32-bytes")

	cfg, err := Load()
	require.NoError(t, err)
	require.Equal(t, "http://10.0.0.5:8080/internal/audit", cfg.RequestAudit.OverflowReceiverURL)
}

func TestRequestAuditReceiverRequiresNodeAndStrongToken(t *testing.T) {
	tests := []struct {
		name    string
		set     func()
		wantErr string
	}{
		{
			name: "receiver node ID is required",
			set: func() {
				viper.Set("request_audit.receiver_enabled", true)
				viper.Set("request_audit.receiver_token", "request-audit-receiver-token-with-at-least-32-bytes")
			},
			wantErr: "request_audit.node_id",
		},
		{
			name: "receiver token is required",
			set: func() {
				viper.Set("request_audit.node_id", "storage-1")
				viper.Set("request_audit.receiver_enabled", true)
			},
			wantErr: "request_audit.receiver_token",
		},
		{
			name: "receiver token must be strong",
			set: func() {
				viper.Set("request_audit.node_id", "storage-1")
				viper.Set("request_audit.receiver_enabled", true)
				viper.Set("request_audit.receiver_token", "short-token")
			},
			wantErr: "at least 32 bytes",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resetViperWithJWTSecret(t)
			test.set()
			_, err := Load()
			require.ErrorContains(t, err, test.wantErr)
		})
	}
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
