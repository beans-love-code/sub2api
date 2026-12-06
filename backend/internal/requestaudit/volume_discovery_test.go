package requestaudit

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDiscoverRequestAuditVolumesUsesStableIDsAndDeduplicatesFilesystems(t *testing.T) {
	mountA := newAuditTestMount(t)
	mountB := newAuditTestMount(t)
	partitions := []requestAuditPartition{
		{device: "/dev/nvme0n1p2", mountPoint: mountB, filesystem: "ext4", identity: "fs-nvme-2", options: []string{"rw"}},
		{device: "/dev/nvme0n1p2", mountPoint: mountA, filesystem: "ext4", identity: "fs-nvme-2", options: []string{"rw"}},
	}

	first := discoverRequestAuditVolumes(partitions, nil, requestAuditMountPresentForTest)
	second := discoverRequestAuditVolumes([]requestAuditPartition{partitions[1], partitions[0]}, nil, requestAuditMountPresentForTest)
	wantMountPoint := mountA
	if mountB < mountA {
		wantMountPoint = mountB
	}

	require.Len(t, first, 1)
	require.Len(t, second, 1)
	require.Equal(t, filepath.Join(wantMountPoint, "sub2api", "request-audit"), first[0].RootDir)
	require.Equal(t, wantMountPoint, first[0].MountPoint)
	require.NotEmpty(t, first[0].ID)
	require.Equal(t, first[0], second[0])
	info, err := os.Stat(first[0].RootDir)
	require.NoError(t, err)
	require.True(t, info.IsDir())
	require.Equal(t, os.FileMode(0o750), info.Mode().Perm())
}

func TestDiscoverRequestAuditVolumesSkipsReadOnlyVirtualNetworkAndProtectedMounts(t *testing.T) {
	readOnly := newAuditTestMount(t)
	virtual := newAuditTestMount(t)
	network := newAuditTestMount(t)
	local := newAuditTestMount(t)
	loop := newAuditTestMount(t)
	partitions := []requestAuditPartition{
		{device: "/dev/vda2", mountPoint: readOnly, filesystem: "ext4", identity: "readonly", options: []string{"ro"}},
		{device: "tmpfs", mountPoint: virtual, filesystem: "tmpfs", identity: "virtual", options: []string{"rw"}},
		{device: "nas:/audit", mountPoint: network, filesystem: "nfs4", identity: "network", options: []string{"rw"}},
		{device: "/dev/vda2", mountPoint: local, filesystem: "ext4", identity: "local", options: []string{"rw"}},
		{device: "/dev/loop0", mountPoint: loop, filesystem: "ext4", identity: "loop", options: []string{"rw"}},
	}

	volumes := discoverRequestAuditVolumes(partitions, nil, requestAuditMountPresentForTest)

	require.Len(t, volumes, 1)
	require.Equal(t, local, volumes[0].MountPoint)
	require.DirExists(t, volumes[0].RootDir)
	require.NoDirExists(t, filepath.Join(readOnly, "sub2api"))
	require.NoDirExists(t, filepath.Join(virtual, "sub2api"))
	require.NoDirExists(t, filepath.Join(network, "sub2api"))
	require.NoDirExists(t, filepath.Join(loop, "sub2api"))
}

func TestIsProtectedRequestAuditMountPoint(t *testing.T) {
	for _, mountPoint := range []string{"/boot", "/boot/efi", "/efi", "/proc", "/sys", "/dev", "/run", "/var/run", "/usr", "/etc", "/var", "/snap"} {
		t.Run(mountPoint, func(t *testing.T) {
			require.True(t, isProtectedRequestAuditMountPoint(mountPoint))
		})
	}
	require.False(t, isProtectedRequestAuditMountPoint("/"))
	require.False(t, isProtectedRequestAuditMountPoint("/var/lib/data"))
	require.False(t, isProtectedRequestAuditMountPoint("/mnt/data"))
}

func TestDiscoverRequestAuditVolumesDoesNotDuplicateRootFilesystem(t *testing.T) {
	existingRoot := newAuditTestMount(t)
	partitions := []requestAuditPartition{{
		device: "/dev/root", mountPoint: string(filepath.Separator), filesystem: "ext4", identity: "root-fs", options: []string{"rw"},
	}}

	volumes := discoverRequestAuditVolumes(partitions, []StorageVolume{{ID: "default", RootDir: existingRoot}}, requestAuditMountPresentForTest)

	require.Empty(t, volumes)
}

func TestDiscoverRequestAuditVolumesSkipsFilesystemAlreadyRepresentedByRootDir(t *testing.T) {
	mountPoint := newAuditTestMount(t)
	existingRoot := filepath.Join(mountPoint, "custom-audit")
	partitions := []requestAuditPartition{{
		device: "/dev/sdb1", mountPoint: mountPoint, filesystem: "xfs", identity: "fs-xfs", options: []string{"rw"},
	}}

	volumes := discoverRequestAuditVolumes(partitions, []StorageVolume{{ID: "default", RootDir: existingRoot}}, requestAuditMountPresentForTest)

	require.Empty(t, volumes)
	require.NoDirExists(t, filepath.Join(mountPoint, "sub2api"))
}

func TestDiscoverRequestAuditVolumesKeepsParentMountWhenRootDirIsOnNestedMount(t *testing.T) {
	parentMount := newAuditTestMount(t)
	childMount := filepath.Join(parentMount, "data")
	require.NoError(t, os.Mkdir(childMount, 0o750))
	existingRoot := filepath.Join(childMount, "custom-audit")
	partitions := []requestAuditPartition{
		{device: "/dev/parent", mountPoint: parentMount, filesystem: "ext4", identity: "parent-fs", options: []string{"rw"}},
		{device: "/dev/child", mountPoint: childMount, filesystem: "xfs", identity: "child-fs", options: []string{"rw"}},
	}

	volumes := discoverRequestAuditVolumes(partitions, []StorageVolume{{ID: "child", RootDir: existingRoot}}, requestAuditMountPresentForTest)

	require.Equal(t, []StorageVolume{{
		ID:      discoveredRequestAuditVolumeID("parent-fs", parentMount),
		RootDir: filepath.Join(parentMount, "sub2api", "request-audit"), MountPoint: parentMount,
	}}, volumes)
	require.NoDirExists(t, filepath.Join(childMount, "sub2api"))
}

func TestRequestAuditFilesystemIdentityForPathUsesMostSpecificMountPoint(t *testing.T) {
	partitions := []requestAuditPartition{
		{mountPoint: "/", identity: "root-fs"},
		{mountPoint: "/mnt", identity: "parent-fs"},
		{mountPoint: "/mnt/data", identity: "child-fs"},
	}

	require.Equal(t, "root-fs", requestAuditFilesystemIdentityForPath("/etc/audit", partitions))
	require.Equal(t, "parent-fs", requestAuditFilesystemIdentityForPath("/mnt/audit", partitions))
	require.Equal(t, "child-fs", requestAuditFilesystemIdentityForPath("/mnt/data/audit", partitions))
}

func TestDiscoverRequestAuditVolumesSkipsIDCollisionBeforeCreatingDirectory(t *testing.T) {
	mountPoint := newAuditTestMount(t)
	identity := "fs-collision"
	collisionID := discoveredRequestAuditVolumeID(identity, mountPoint)

	volumes := discoverRequestAuditVolumes([]requestAuditPartition{{
		device: "/dev/sdb2", mountPoint: mountPoint, filesystem: "ext4", identity: identity, options: []string{"rw"},
	}}, []StorageVolume{{ID: collisionID, RootDir: filepath.Join(newAuditTestMount(t), "audit")}}, requestAuditMountPresentForTest)

	require.Empty(t, volumes)
	require.NoDirExists(t, filepath.Join(mountPoint, "sub2api"))
}

func TestDiscoverRequestAuditVolumesRejectsSymlinkedVolumeDirectory(t *testing.T) {
	mountPoint := newAuditTestMount(t)
	external := newAuditTestMount(t)
	require.NoError(t, os.Symlink(external, filepath.Join(mountPoint, "sub2api")))

	volumes := discoverRequestAuditVolumes([]requestAuditPartition{{
		device: "/dev/sdc1", mountPoint: mountPoint, filesystem: "ext4", identity: "fs-ext4", options: []string{"rw"},
	}}, nil, requestAuditMountPresentForTest)

	require.Empty(t, volumes)
	require.NoDirExists(t, filepath.Join(external, "request-audit"))
}

func TestDiscoverRequestAuditVolumesSkipsUnmountedOrUncheckableMounts(t *testing.T) {
	unmounted := newAuditTestMount(t)
	checkFailed := newAuditTestMount(t)
	partitions := []requestAuditPartition{
		{device: "/dev/sdd1", mountPoint: unmounted, filesystem: "ext4", identity: "unmounted", options: []string{"rw"}},
		{device: "/dev/sde1", mountPoint: checkFailed, filesystem: "xfs", identity: "failed-check", options: []string{"rw"}},
	}

	volumes := discoverRequestAuditVolumes(partitions, nil, func(path string) (bool, error) {
		if path == checkFailed {
			return false, os.ErrPermission
		}
		return false, nil
	})

	require.Empty(t, volumes)
	require.NoDirExists(t, filepath.Join(unmounted, "sub2api"))
	require.NoDirExists(t, filepath.Join(checkFailed, "sub2api"))
}

func requestAuditMountPresentForTest(string) (bool, error) { return true, nil }

func newAuditTestMount(t *testing.T) string {
	t.Helper()
	path, err := os.MkdirTemp("/tmp", "sub2api-audit-volume-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(path) })
	return path
}
