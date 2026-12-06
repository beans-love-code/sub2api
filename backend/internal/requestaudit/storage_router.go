package requestaudit

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"sort"
	"strings"

	"github.com/shirou/gopsutil/v4/disk"
)

type FilesystemUsage struct {
	UsedPercent    float64
	AvailableBytes uint64
}

type FilesystemUsageProbe func(path string) (FilesystemUsage, error)
type MountPointProbe func(path string) (bool, error)
type LocalSpoolFactory func(rootDir, requestID string) (recorderSpool, error)
type OverflowSpoolFactory func(ctx context.Context, requestID string) (recorderSpool, error)

type StorageRouterOptions struct {
	RootDir              string
	Volumes              []StorageVolume
	MountPointPresent    MountPointProbe
	NodeID               string
	OverflowNodeID       string
	ThresholdPercent     int
	Usage                FilesystemUsageProbe
	LocalSpoolFactory    LocalSpoolFactory
	OverflowSpoolFactory OverflowSpoolFactory
}

// StorageVolume describes one local filesystem candidate for request-audit
// spools. The ID is persisted with each index so a file can be routed back to
// the same volume after a restart.
type StorageVolume struct {
	ID         string
	RootDir    string
	MountPoint string
}

type storageRouter struct {
	rootDir              string
	volumes              []StorageVolume
	mountPointPresent    MountPointProbe
	nodeID               string
	overflowNodeID       string
	thresholdPercent     int
	usage                FilesystemUsageProbe
	localSpoolFactory    LocalSpoolFactory
	overflowSpoolFactory OverflowSpoolFactory
}

func newStorageRouter(options StorageRouterOptions) *storageRouter {
	root := strings.TrimSpace(options.RootDir)
	if root == "" {
		root = filepath.Join("data", "request-audit")
	}
	if options.Usage == nil {
		options.Usage = requestAuditFilesystemUsage
	}
	if options.MountPointPresent == nil {
		options.MountPointPresent = requestAuditMountPointPresent
	}
	if options.LocalSpoolFactory == nil {
		options.LocalSpoolFactory = func(rootDir, requestID string) (recorderSpool, error) {
			return newSpoolWriter(rootDir, requestID)
		}
	}
	volumes := make([]StorageVolume, 0, len(options.Volumes)+1)
	for _, volume := range options.Volumes {
		id := strings.TrimSpace(volume.ID)
		rootDir := strings.TrimSpace(volume.RootDir)
		mountPoint := strings.TrimSpace(volume.MountPoint)
		if id == "" || rootDir == "" {
			continue
		}
		if absolute, err := filepath.Abs(rootDir); err == nil {
			rootDir = absolute
		}
		if absolute, err := filepath.Abs(mountPoint); err == nil && mountPoint != "" {
			mountPoint = absolute
		}
		duplicate := false
		for _, existing := range volumes {
			if existing.ID == id || existing.RootDir == rootDir {
				duplicate = true
				break
			}
		}
		if !duplicate {
			volumes = append(volumes, StorageVolume{ID: id, RootDir: rootDir, MountPoint: mountPoint})
		}
	}
	if len(volumes) == 0 {
		volumes = append(volumes, StorageVolume{ID: "default", RootDir: root})
	}
	return &storageRouter{
		rootDir:              root,
		volumes:              volumes,
		mountPointPresent:    options.MountPointPresent,
		nodeID:               strings.TrimSpace(options.NodeID),
		overflowNodeID:       strings.TrimSpace(options.OverflowNodeID),
		thresholdPercent:     options.ThresholdPercent,
		usage:                options.Usage,
		localSpoolFactory:    options.LocalSpoolFactory,
		overflowSpoolFactory: options.OverflowSpoolFactory,
	}
}

func (r *storageRouter) OpenSpool(ctx context.Context, requestID string) (recorderSpool, string, bool, error) {
	spool, nodeID, _, remote, err := r.OpenSpoolWithVolume(ctx, requestID)
	return spool, nodeID, remote, err
}

func (r *storageRouter) OpenSpoolWithVolume(ctx context.Context, requestID string) (recorderSpool, string, string, bool, error) {
	if r == nil {
		return nil, "", "", false, errors.New("request audit storage router is unavailable")
	}
	type candidate struct {
		volume StorageVolume
		usage  FilesystemUsage
	}
	candidates := make([]candidate, 0, len(r.volumes))
	var measured int
	var lastErr error
	for _, volume := range r.volumes {
		if volume.MountPoint != "" {
			present, err := r.mountPointPresent(volume.MountPoint)
			if err != nil {
				lastErr = fmt.Errorf("check request audit mount point %q: %w", volume.MountPoint, err)
				continue
			}
			if !present {
				lastErr = fmt.Errorf("request audit mount point %q is not mounted", volume.MountPoint)
				continue
			}
			if !pathIsWithin(volume.MountPoint, volume.RootDir) {
				lastErr = fmt.Errorf("request audit root %q is outside mount point %q", volume.RootDir, volume.MountPoint)
				continue
			}
		}
		usage, err := r.usage(volume.RootDir)
		if err != nil {
			lastErr = err
			continue
		}
		if math.IsNaN(usage.UsedPercent) || math.IsInf(usage.UsedPercent, 0) || usage.UsedPercent < 0 || usage.UsedPercent > 100 {
			lastErr = fmt.Errorf("invalid used percentage %v", usage.UsedPercent)
			continue
		}
		measured++
		if r.thresholdPercent > 0 && usage.UsedPercent >= float64(r.thresholdPercent) {
			continue
		}
		candidates = append(candidates, candidate{volume: volume, usage: usage})
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].usage.UsedPercent != candidates[j].usage.UsedPercent {
			return candidates[i].usage.UsedPercent < candidates[j].usage.UsedPercent
		}
		return candidates[i].usage.AvailableBytes > candidates[j].usage.AvailableBytes
	})
	for _, candidate := range candidates {
		spool, err := r.localSpoolFactory(candidate.volume.RootDir, requestID)
		if err != nil {
			lastErr = fmt.Errorf("create request audit spool on volume %q: %w", candidate.volume.ID, err)
			continue
		}
		if spool == nil {
			lastErr = fmt.Errorf("create request audit spool on volume %q returned no spool", candidate.volume.ID)
			continue
		}
		return spool, r.nodeID, candidate.volume.ID, false, nil
	}
	if r.overflowSpoolFactory == nil || r.overflowNodeID == "" {
		if lastErr != nil {
			return nil, "", "", false, fmt.Errorf("select request audit storage volume: %w", lastErr)
		}
		if measured == 0 {
			return nil, "", "", false, errors.New("no request audit storage volumes are available")
		}
		return nil, "", "", false, errors.New("all request audit storage volumes reached the configured threshold and overflow storage is not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	spool, err := r.overflowSpoolFactory(ctx, requestID)
	if err != nil {
		return nil, "", "", false, fmt.Errorf("open request audit overflow spool: %w", err)
	}
	if spool == nil {
		return nil, "", "", false, errors.New("request audit overflow spool factory returned no spool")
	}
	return spool, r.overflowNodeID, "", true, nil
}

func pathIsWithin(parent, child string) bool {
	parent, parentErr := filepath.Abs(filepath.Clean(parent))
	child, childErr := filepath.Abs(filepath.Clean(child))
	if parentErr != nil || childErr != nil {
		return false
	}
	relative, err := filepath.Rel(parent, child)
	return err == nil && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))
}

func requestAuditMountPointPresent(path string) (bool, error) {
	partitions, err := disk.Partitions(false)
	if err != nil {
		return false, err
	}
	clean := filepath.Clean(path)
	for _, partition := range partitions {
		if filepath.Clean(partition.Mountpoint) == clean {
			return true, nil
		}
	}
	return false, nil
}

func requestAuditFilesystemUsage(path string) (FilesystemUsage, error) {
	usage, err := disk.Usage(path)
	if err != nil {
		return FilesystemUsage{}, err
	}
	if usage == nil {
		return FilesystemUsage{}, errors.New("filesystem usage provider returned no data")
	}
	return FilesystemUsage{UsedPercent: usage.UsedPercent, AvailableBytes: usage.Free}, nil
}
