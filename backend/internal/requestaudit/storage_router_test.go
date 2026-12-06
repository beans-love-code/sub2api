package requestaudit

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

type testRoutedSpool struct{ commits int }

func (*testRoutedSpool) Append(spoolFrameType, []byte) error { return nil }
func (*testRoutedSpool) Checkpoint() error                   { return nil }
func (s *testRoutedSpool) Commit() (string, error)           { s.commits++; return "ready", nil }
func (*testRoutedSpool) Discard() (string, error)            { return "", nil }
func (*testRoutedSpool) Close() error                        { return nil }

func TestStorageRouterUsesLocalSpoolBelowThreshold(t *testing.T) {
	local := &testRoutedSpool{}
	remoteCalls := 0
	router := newStorageRouter(StorageRouterOptions{
		RootDir:          t.TempDir(),
		NodeID:           "load-a",
		OverflowNodeID:   "overflow-store",
		ThresholdPercent: 80,
		Usage: func(string) (FilesystemUsage, error) {
			return FilesystemUsage{UsedPercent: 79}, nil
		},
		LocalSpoolFactory: func(string, string) (recorderSpool, error) { return local, nil },
		OverflowSpoolFactory: func(context.Context, string) (recorderSpool, error) {
			remoteCalls++
			return &testRoutedSpool{}, nil
		},
	})

	spool, storageNodeID, remote, err := router.OpenSpool(context.Background(), "request-1")
	require.NoError(t, err)
	require.Same(t, local, spool)
	require.Equal(t, "load-a", storageNodeID)
	require.False(t, remote)
	require.Zero(t, remoteCalls)
}

func TestStorageRouterUsesOverflowAtThresholdAndKeepsSelectionForRecorder(t *testing.T) {
	localCalls := 0
	remote := &testRoutedSpool{}
	remoteCalls := 0
	usage := FilesystemUsage{UsedPercent: 80}
	router := newStorageRouter(StorageRouterOptions{
		RootDir:          t.TempDir(),
		NodeID:           "load-a",
		OverflowNodeID:   "overflow-store",
		ThresholdPercent: 80,
		Usage: func(string) (FilesystemUsage, error) {
			return usage, nil
		},
		LocalSpoolFactory: func(string, string) (recorderSpool, error) {
			localCalls++
			return &testRoutedSpool{}, nil
		},
		OverflowSpoolFactory: func(context.Context, string) (recorderSpool, error) {
			remoteCalls++
			return remote, nil
		},
	})

	spool, storageNodeID, remoteSelected, err := router.OpenSpool(context.Background(), "request-2")
	require.NoError(t, err)
	usage = FilesystemUsage{UsedPercent: 10}
	_, err = spool.Commit()
	require.NoError(t, err)
	require.Same(t, remote, spool)
	require.Equal(t, "overflow-store", storageNodeID)
	require.True(t, remoteSelected)
	require.Equal(t, 1, remoteCalls)
	require.Zero(t, localCalls)
	require.Equal(t, 1, remote.commits)
}

func TestStorageRouterDoesNotWriteLocallyWhenUsageProbeFails(t *testing.T) {
	localCalls := 0
	router := newStorageRouter(StorageRouterOptions{
		RootDir:          t.TempDir(),
		NodeID:           "load-a",
		OverflowNodeID:   "overflow-store",
		ThresholdPercent: 80,
		Usage: func(string) (FilesystemUsage, error) {
			return FilesystemUsage{}, errors.New("statfs failed")
		},
		LocalSpoolFactory: func(string, string) (recorderSpool, error) {
			localCalls++
			return &testRoutedSpool{}, nil
		},
	})

	_, _, _, err := router.OpenSpool(context.Background(), "request-3")
	require.ErrorContains(t, err, "statfs failed")
	require.Zero(t, localCalls)
}

func TestStorageRouterSelectsLowestUsageVolume(t *testing.T) {
	volumes := []StorageVolume{{ID: "fast", RootDir: t.TempDir()}, {ID: "slow", RootDir: t.TempDir()}}
	usage := map[string]FilesystemUsage{
		volumes[0].RootDir: {UsedPercent: 72, AvailableBytes: 20},
		volumes[1].RootDir: {UsedPercent: 41, AvailableBytes: 10},
	}
	var selectedRoot string
	router := newStorageRouter(StorageRouterOptions{
		Volumes:          volumes,
		NodeID:           "node-a",
		ThresholdPercent: 80,
		Usage:            func(path string) (FilesystemUsage, error) { return usage[path], nil },
		LocalSpoolFactory: func(root, _ string) (recorderSpool, error) {
			selectedRoot = root
			return &testRoutedSpool{}, nil
		},
	})
	_, nodeID, volumeID, remote, err := router.OpenSpoolWithVolume(context.Background(), "request-volume")
	require.NoError(t, err)
	require.Equal(t, "node-a", nodeID)
	require.Equal(t, "slow", volumeID)
	require.False(t, remote)
	require.Equal(t, volumes[1].RootDir, selectedRoot)
}

func TestStorageRouterUsesOverflowOnlyWhenEveryVolumeReachesThreshold(t *testing.T) {
	volumes := []StorageVolume{{ID: "one", RootDir: t.TempDir()}, {ID: "two", RootDir: t.TempDir()}}
	remoteCalls := 0
	router := newStorageRouter(StorageRouterOptions{
		Volumes:          volumes,
		NodeID:           "node-a",
		OverflowNodeID:   "archive",
		ThresholdPercent: 80,
		Usage: func(path string) (FilesystemUsage, error) {
			return FilesystemUsage{UsedPercent: 90}, nil
		},
		OverflowSpoolFactory: func(context.Context, string) (recorderSpool, error) {
			remoteCalls++
			return &testRoutedSpool{}, nil
		},
	})
	_, nodeID, volumeID, remote, err := router.OpenSpoolWithVolume(context.Background(), "request-overflow")
	require.NoError(t, err)
	require.Equal(t, "archive", nodeID)
	require.Empty(t, volumeID)
	require.True(t, remote)
	require.Equal(t, 1, remoteCalls)
}

func TestStorageRouterFallsBackWhenSelectedLocalVolumeCannotCreateSpool(t *testing.T) {
	volumes := []StorageVolume{{ID: "fuller", RootDir: t.TempDir()}, {ID: "healthier", RootDir: t.TempDir()}}
	usage := map[string]FilesystemUsage{
		volumes[0].RootDir: {UsedPercent: 20},
		volumes[1].RootDir: {UsedPercent: 40},
	}
	var selected []string
	router := newStorageRouter(StorageRouterOptions{
		Volumes: volumes, NodeID: "node-a", ThresholdPercent: 80,
		Usage: func(path string) (FilesystemUsage, error) { return usage[path], nil },
		LocalSpoolFactory: func(root, _ string) (recorderSpool, error) {
			selected = append(selected, root)
			if root == volumes[0].RootDir {
				return nil, errors.New("disk is read-only")
			}
			return &testRoutedSpool{}, nil
		},
	})

	_, nodeID, volumeID, remote, err := router.OpenSpoolWithVolume(context.Background(), "request-fallback")

	require.NoError(t, err)
	require.Equal(t, "node-a", nodeID)
	require.Equal(t, "healthier", volumeID)
	require.False(t, remote)
	require.Equal(t, []string{volumes[0].RootDir, volumes[1].RootDir}, selected)
}

func TestStorageRouterSkipsVolumesWithoutTheirConfiguredMount(t *testing.T) {
	volume := StorageVolume{ID: "unmounted", RootDir: t.TempDir(), MountPoint: filepath.Join(t.TempDir(), "missing-mount")}
	localCalls := 0
	remote := &testRoutedSpool{}
	router := newStorageRouter(StorageRouterOptions{
		Volumes: []StorageVolume{volume}, NodeID: "node-a", OverflowNodeID: "archive", ThresholdPercent: 90,
		MountPointPresent: func(string) (bool, error) { return false, nil },
		Usage:             func(string) (FilesystemUsage, error) { return FilesystemUsage{UsedPercent: 10}, nil },
		LocalSpoolFactory: func(string, string) (recorderSpool, error) {
			localCalls++
			return &testRoutedSpool{}, nil
		},
		OverflowSpoolFactory: func(context.Context, string) (recorderSpool, error) { return remote, nil },
	})

	spool, nodeID, volumeID, isRemote, err := router.OpenSpoolWithVolume(context.Background(), "request-unmounted")

	require.NoError(t, err)
	require.Same(t, remote, spool)
	require.Equal(t, "archive", nodeID)
	require.Empty(t, volumeID)
	require.True(t, isRemote)
	require.Zero(t, localCalls)
}
