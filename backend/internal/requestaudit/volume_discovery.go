package requestaudit

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"

	"github.com/shirou/gopsutil/v4/disk"
)

type requestAuditPartition struct {
	device     string
	mountPoint string
	filesystem string
	identity   string
	options    []string
}

type requestAuditPartitionProvider func() ([]requestAuditPartition, error)

func requestAuditMountedPartitions() ([]requestAuditPartition, error) {
	partitions, err := disk.Partitions(true)
	if err != nil {
		return nil, err
	}
	result := make([]requestAuditPartition, 0, len(partitions))
	for _, partition := range partitions {
		mountPoint := filepath.Clean(strings.TrimSpace(partition.Mountpoint))
		if mountPoint == "." || mountPoint == "" {
			continue
		}
		result = append(result, requestAuditPartition{
			device:     strings.TrimSpace(partition.Device),
			mountPoint: mountPoint,
			filesystem: strings.ToLower(strings.TrimSpace(partition.Fstype)),
			identity:   requestAuditFilesystemIdentity(mountPoint, partition.Device, partition.Fstype),
			options:    append([]string(nil), partition.Opts...),
		})
	}
	return result, nil
}

func requestAuditFilesystemIdentity(mountPoint, device, filesystem string) string {
	if info, err := os.Stat(mountPoint); err == nil {
		if deviceID := requestAuditDeviceID(info.Sys()); deviceID != "" {
			return "device:" + deviceID
		}
	}
	if device = strings.TrimSpace(device); device != "" {
		return "source:" + strings.ToLower(device) + ":" + strings.ToLower(strings.TrimSpace(filesystem))
	}
	return "mount:" + filepath.Clean(mountPoint) + ":" + strings.ToLower(strings.TrimSpace(filesystem))
}

func requestAuditDeviceID(systemInfo any) string {
	value := reflect.ValueOf(systemInfo)
	for value.IsValid() && (value.Kind() == reflect.Pointer || value.Kind() == reflect.Interface) {
		if value.IsNil() {
			return ""
		}
		value = value.Elem()
	}
	if !value.IsValid() || value.Kind() != reflect.Struct {
		return ""
	}
	device := value.FieldByName("Dev")
	if !device.IsValid() {
		return ""
	}
	switch device.Kind() {
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return fmt.Sprintf("%x", device.Uint())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return fmt.Sprintf("%x", device.Int())
	default:
		return ""
	}
}

func discoverRequestAuditVolumes(partitions []requestAuditPartition, existing []StorageVolume, mountPresent MountPointProbe) []StorageVolume {
	if mountPresent == nil {
		mountPresent = requestAuditMountPointPresent
	}
	ordered := append([]requestAuditPartition(nil), partitions...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].mountPoint != ordered[j].mountPoint {
			return ordered[i].mountPoint < ordered[j].mountPoint
		}
		if ordered[i].identity != ordered[j].identity {
			return ordered[i].identity < ordered[j].identity
		}
		return ordered[i].device < ordered[j].device
	})

	usedIDs := make(map[string]struct{}, len(existing))
	for _, volume := range existing {
		if id := strings.TrimSpace(volume.ID); id != "" {
			usedIDs[id] = struct{}{}
		}
	}
	representedFilesystems := make(map[string]struct{})
	for _, volume := range existing {
		if identity := requestAuditFilesystemIdentityForPath(volume.RootDir, ordered); identity != "" {
			representedFilesystems[identity] = struct{}{}
		}
	}

	seenFilesystems := make(map[string]struct{})
	seenMountPoints := make(map[string]struct{})
	volumes := make([]StorageVolume, 0, len(ordered))
	for _, partition := range ordered {
		mountPoint := filepath.Clean(strings.TrimSpace(partition.mountPoint))
		identity := strings.TrimSpace(partition.identity)
		if !filepath.IsAbs(mountPoint) || mountPoint == "." || identity == "" {
			continue
		}
		if !isWritableRequestAuditFilesystem(partition.filesystem, partition.device, partition.options) || isProtectedRequestAuditMountPoint(mountPoint) {
			continue
		}
		if _, seen := seenMountPoints[mountPoint]; seen {
			continue
		}
		seenMountPoints[mountPoint] = struct{}{}
		if _, represented := representedFilesystems[identity]; represented {
			continue
		}
		if _, seen := seenFilesystems[identity]; seen {
			continue
		}
		id := discoveredRequestAuditVolumeID(identity, mountPoint)
		if _, collision := usedIDs[id]; collision {
			slog.Warn("request audit discovered volume ID collides with a configured volume; skipping volume", "volume_id", id, "mount_point", mountPoint)
			continue
		}
		present, err := mountPresent(mountPoint)
		if err != nil {
			slog.Warn("request audit discovered mount check failed; skipping volume", "mount_point", mountPoint, "error", err)
			continue
		}
		if !present {
			slog.Warn("request audit discovered mount is no longer present; skipping volume", "mount_point", mountPoint)
			continue
		}
		rootDir, err := ensureDiscoveredRequestAuditRoot(mountPoint)
		if err != nil {
			slog.Warn("request audit discovered volume is not writable or safe; skipping volume", "mount_point", mountPoint, "error", err)
			continue
		}
		stillPresent, probeErr := mountPresent(mountPoint)
		if probeErr != nil || !stillPresent {
			if probeErr != nil {
				slog.Warn("request audit discovered mount recheck failed; skipping volume", "mount_point", mountPoint, "error", probeErr)
			} else {
				slog.Warn("request audit discovered mount disappeared during initialization; skipping volume", "mount_point", mountPoint)
			}
			continue
		}
		mountInfo, mountErr := os.Stat(mountPoint)
		rootInfo, rootErr := os.Stat(rootDir)
		mountDevice := ""
		rootDevice := ""
		if mountErr == nil {
			mountDevice = requestAuditDeviceID(mountInfo.Sys())
		}
		if rootErr == nil {
			rootDevice = requestAuditDeviceID(rootInfo.Sys())
		}
		if mountErr != nil || rootErr != nil || (mountDevice != "" && rootDevice != "" && mountDevice != rootDevice) {
			slog.Warn("request audit discovered volume root does not match its mounted filesystem; skipping volume", "mount_point", mountPoint)
			continue
		}
		usedIDs[id] = struct{}{}
		seenFilesystems[identity] = struct{}{}
		volumes = append(volumes, StorageVolume{ID: id, RootDir: rootDir, MountPoint: mountPoint})
	}
	return volumes
}

func requestAuditFilesystemIdentityForPath(path string, partitions []requestAuditPartition) string {
	path = strings.TrimSpace(path)
	if path == "" {
		return ""
	}
	if absolute, err := filepath.Abs(filepath.Clean(path)); err == nil {
		path = absolute
	} else {
		path = filepath.Clean(path)
	}

	bestMountPoint := ""
	bestIdentity := ""
	for _, partition := range partitions {
		mountPoint := filepath.Clean(strings.TrimSpace(partition.mountPoint))
		identity := strings.TrimSpace(partition.identity)
		if identity == "" || !filepath.IsAbs(mountPoint) || !pathIsWithin(mountPoint, path) {
			continue
		}
		if len(mountPoint) > len(bestMountPoint) || (len(mountPoint) == len(bestMountPoint) && identity < bestIdentity) {
			bestMountPoint = mountPoint
			bestIdentity = identity
		}
	}
	if bestIdentity != "" {
		return bestIdentity
	}

	return requestAuditFilesystemIdentity(path, "", "")
}

func isWritableRequestAuditFilesystem(filesystem, device string, options []string) bool {
	switch strings.ToLower(strings.TrimSpace(filesystem)) {
	case "ext2", "ext3", "ext4", "xfs", "btrfs", "zfs", "f2fs", "bcachefs", "jfs", "reiserfs", "ntfs", "ntfs3", "exfat":
	default:
		return false
	}
	device = strings.TrimSpace(strings.ToLower(device))
	if strings.HasPrefix(device, "/dev/loop") || strings.HasPrefix(device, "//") || strings.HasPrefix(device, `\\`) || strings.Contains(device, ":") {
		return false
	}
	for _, optionGroup := range options {
		for _, option := range strings.Split(strings.ToLower(optionGroup), ",") {
			if strings.TrimSpace(option) == "ro" {
				return false
			}
		}
	}
	return true
}

func isProtectedRequestAuditMountPoint(mountPoint string) bool {
	mountPoint = filepath.Clean(strings.TrimSpace(mountPoint))
	for _, protected := range []string{
		"/boot", "/boot/efi", "/efi", "/proc", "/sys", "/dev", "/run", "/var/run", "/usr", "/etc", "/var", "/bin", "/sbin", "/lib", "/lib64", "/snap",
	} {
		if mountPoint == filepath.Clean(protected) {
			return true
		}
	}
	return false
}

func discoveredRequestAuditVolumeID(identity, mountPoint string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(identity) + "\x00" + filepath.Clean(mountPoint)))
	return "auto-" + hex.EncodeToString(sum[:12])
}

func ensureDiscoveredRequestAuditRoot(mountPoint string) (string, error) {
	absoluteMount, err := filepath.Abs(filepath.Clean(mountPoint))
	if err != nil {
		return "", err
	}
	mountInfo, err := os.Lstat(absoluteMount)
	if err != nil {
		return "", err
	}
	if mountInfo.Mode()&os.ModeSymlink != 0 || !mountInfo.IsDir() {
		return "", ErrUnsafeFilePath
	}
	parent := filepath.Join(absoluteMount, "sub2api")
	if err := ensureDiscoveredRequestAuditDirectory(parent); err != nil {
		return "", err
	}
	rootDir := filepath.Join(parent, "request-audit")
	if err := ensureDiscoveredRequestAuditDirectory(rootDir); err != nil {
		return "", err
	}
	if err := os.Chmod(rootDir, 0o750); err != nil {
		return "", err
	}
	probe, err := os.CreateTemp(rootDir, ".write-check-*")
	if err != nil {
		return "", err
	}
	probePath := probe.Name()
	if err := probe.Close(); err != nil {
		_ = os.Remove(probePath)
		return "", err
	}
	if err := os.Remove(probePath); err != nil {
		return "", err
	}
	return rootDir, nil
}

func ensureDiscoveredRequestAuditDirectory(path string) error {
	if err := os.Mkdir(path, 0o750); err != nil && !os.IsExist(err) {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return ErrUnsafeFilePath
	}
	return nil
}
