package repository

import (
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestProvideBaiduNetdiskUploadRepositoryInjectsTrustedUploadRoot(t *testing.T) {
	trustedRoot := t.TempDir()
	cfg := &config.Config{BaiduNetdisk: config.BaiduNetdiskConfig{LocalRootDir: trustedRoot}}

	provided := ProvideBaiduNetdiskUploadRepository(nil, cfg)

	adapter, ok := provided.(*baiduUploadServiceAdapter)
	require.True(t, ok)
	require.Equal(t, trustedRoot, adapter.trustedUploadRoot)
}
