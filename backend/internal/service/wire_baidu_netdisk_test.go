package service

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestBaiduNetdiskRuntimeProvidersDoNotStartDuringDependencyConstruction(t *testing.T) {
	worker := ProvideRequestAuditUploadWorker(nil, nil, nil, nil, nil, nil, &config.Config{
		BaiduNetdisk: config.BaiduNetdiskConfig{LocalRootDir: t.TempDir()},
	}, nil)
	controller := ProvideBaiduNetdiskUploadController(nil, nil, nil, worker, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		require.NoError(t, controller.Stop(ctx))
		require.NoError(t, worker.Stop(ctx))
	})

	require.Nil(t, worker.cancel, "worker must start only after legacy config migration")
	require.Nil(t, controller.cancel, "controller must start only after legacy config migration")
}
