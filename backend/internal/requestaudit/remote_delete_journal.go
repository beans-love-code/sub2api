package requestaudit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
)

const maxRemoteDeleteItems = 5000

type remoteDeleteIntent string

const (
	remoteDeleteIntentStage   remoteDeleteIntent = "stage"
	remoteDeleteIntentRestore remoteDeleteIntent = "restore"
	remoteDeleteIntentPurge   remoteDeleteIntent = "purge"
)

type remoteDeleteJournal struct {
	OperationID   string             `json:"operation_id"`
	StorageNodeID string             `json:"storage_node_id"`
	Intent        remoteDeleteIntent `json:"intent"`
	VolumeIDs     []string           `json:"volume_ids"`
	Items         []remoteDeleteItem `json:"items"`
}

type remoteDeleteItem struct {
	ID              int64  `json:"id"`
	StorageVolumeID string `json:"storage_volume_id,omitempty"`
	FilePath        string `json:"file_path"`
}

func (m *Manager) remoteDeleteJournalDir() (string, error) {
	if m == nil {
		return "", errors.New("request audit manager is unavailable")
	}
	root, err := m.remoteDeleteJournalRoot()
	if err != nil {
		return "", err
	}
	dir := filepath.Join(root, ".spool", "remote-delete")
	if err := spoolEnsurePrivateDir(root, dir); err != nil {
		return "", err
	}
	return dir, nil
}

func (m *Manager) remoteDeleteJournalRoot() (string, error) {
	root := strings.TrimSpace(m.static.RootDir)
	if len(m.static.Volumes) > 0 {
		rootIsOnConfiguredVolume := false
		for _, volume := range m.static.Volumes {
			mountPoint := strings.TrimSpace(volume.MountPoint)
			if mountPoint != "" && pathIsWithin(mountPoint, root) {
				rootIsOnConfiguredVolume = true
				break
			}
		}
		if rootIsOnConfiguredVolume {
			available := m.availableStorageVolumes()
			if len(available) == 0 {
				return "", errors.New("no request audit storage volume is available for remote delete journal")
			}
			root = available[0].RootDir
		}
	}
	if root == "" {
		return "", errors.New("request audit remote delete journal root is empty")
	}
	return filepath.Abs(root)
}

func (m *Manager) remoteDeleteJournalDirs() ([]string, error) {
	if m == nil {
		return nil, errors.New("request audit manager is unavailable")
	}
	root := strings.TrimSpace(m.static.RootDir)
	if len(m.static.Volumes) == 0 {
		absolute, err := filepath.Abs(root)
		if err != nil {
			return nil, err
		}
		return []string{filepath.Join(absolute, ".spool", "remote-delete")}, nil
	}
	roots := make([]string, 0, len(m.static.Volumes)+1)
	rootIsOnConfiguredVolume := false
	rootVolumeMountPoint := ""
	for _, volume := range m.static.Volumes {
		mountPoint := strings.TrimSpace(volume.MountPoint)
		if mountPoint != "" && pathIsWithin(mountPoint, root) {
			rootIsOnConfiguredVolume = true
			rootVolumeMountPoint = mountPoint
			break
		}
	}
	if root != "" && !rootIsOnConfiguredVolume {
		if absolute, err := filepath.Abs(root); err != nil {
			return nil, err
		} else {
			roots = append(roots, absolute)
		}
	}
	availableVolumes := m.availableStorageVolumes()
	if root != "" && rootIsOnConfiguredVolume {
		// Earlier versions stored journals under RequestAudit.RootDir. Keep
		// scanning that location during upgrades only when its mount is
		// available; scanning an unmounted mount point could see the host's
		// hidden underlay directory instead of the configured volume.
		for _, volume := range availableVolumes {
			if filepath.Clean(volume.MountPoint) == filepath.Clean(rootVolumeMountPoint) {
				absolute, err := filepath.Abs(root)
				if err != nil {
					return nil, err
				}
				roots = append(roots, absolute)
				break
			}
		}
	}
	for _, volume := range availableVolumes {
		absolute, err := filepath.Abs(volume.RootDir)
		if err != nil {
			return nil, err
		}
		roots = append(roots, absolute)
	}
	if len(roots) == 0 {
		return nil, errors.New("no request audit storage volumes are available for remote delete recovery")
	}
	seen := make(map[string]struct{}, len(roots))
	dirs := make([]string, 0, len(roots))
	for _, item := range roots {
		dir := filepath.Join(item, ".spool", "remote-delete")
		if _, exists := seen[dir]; exists {
			continue
		}
		seen[dir] = struct{}{}
		dirs = append(dirs, dir)
	}
	return dirs, nil
}

func (m *Manager) saveRemoteDeleteJournal(journal remoteDeleteJournal) (string, error) {
	operationID, err := uuid.Parse(strings.TrimSpace(journal.OperationID))
	if err != nil || strings.TrimSpace(journal.StorageNodeID) == "" || len(journal.Items) == 0 || len(journal.Items) > maxRemoteDeleteItems {
		return "", errors.New("invalid remote request audit delete journal")
	}
	journal.OperationID = operationID.String()
	journal.StorageNodeID = strings.TrimSpace(journal.StorageNodeID)
	if journal.Intent != remoteDeleteIntentStage && journal.Intent != remoteDeleteIntentRestore && journal.Intent != remoteDeleteIntentPurge {
		return "", errors.New("invalid remote request audit delete journal intent")
	}
	if err := validateRemoteDeleteItems(journal); err != nil {
		return "", err
	}
	dir, err := m.remoteDeleteJournalDir()
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, operationID.String()+".json")
	if _, err := os.Lstat(path); err == nil {
		return "", errors.New("remote request audit delete journal already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if err := writeAtomicJSON(path, journal, m.syncDirectory); err != nil {
		return "", err
	}
	return path, nil
}

func (m *Manager) removeRemoteDeleteJournal(path string) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("remote request audit delete journal path is empty")
	}
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return m.syncJournalDirectory(filepath.Dir(path))
}

func (m *Manager) recoverRemoteDeleteJournals(ctx context.Context) error {
	if m == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	dirs, err := m.remoteDeleteJournalDirs()
	if err != nil {
		return err
	}
	var result error
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			result = errors.Join(result, err)
			continue
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return errors.Join(result, err)
			}
			if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
				continue
			}
			path := filepath.Join(dir, entry.Name())
			journal, err := readRemoteDeleteJournal(path)
			if err != nil {
				result = errors.Join(result, err)
				continue
			}
			if _, err := m.executeRemoteDeleteJournal(ctx, path, &journal); err != nil {
				result = errors.Join(result, fmt.Errorf("recover remote request audit delete %s: %w", journal.OperationID, err))
			}
		}
	}
	return result
}

func readRemoteDeleteJournal(path string) (remoteDeleteJournal, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return remoteDeleteJournal{}, err
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return remoteDeleteJournal{}, ErrUnsafeFilePath
	}
	body, err := os.ReadFile(path)
	if err != nil {
		return remoteDeleteJournal{}, err
	}
	var journal remoteDeleteJournal
	if err := json.Unmarshal(body, &journal); err != nil {
		return remoteDeleteJournal{}, err
	}
	operationID, err := uuid.Parse(journal.OperationID)
	if err != nil || operationID.String()+".json" != filepath.Base(path) || strings.TrimSpace(journal.StorageNodeID) == "" || len(journal.Items) == 0 || len(journal.Items) > maxRemoteDeleteItems {
		return remoteDeleteJournal{}, errors.New("invalid remote request audit delete journal")
	}
	if journal.Intent != remoteDeleteIntentStage && journal.Intent != remoteDeleteIntentRestore && journal.Intent != remoteDeleteIntentPurge {
		return remoteDeleteJournal{}, errors.New("invalid remote request audit delete journal intent")
	}
	if err := validateRemoteDeleteItems(journal); err != nil {
		return remoteDeleteJournal{}, err
	}
	return journal, nil
}

func validateRemoteDeleteItems(journal remoteDeleteJournal) error {
	if len(journal.Items) == 0 || len(journal.Items) > maxRemoteDeleteItems {
		return errors.New("invalid remote request audit delete journal item count")
	}
	for _, item := range journal.Items {
		if item.ID <= 0 || ValidateRelativeFilePath(item.FilePath) != nil {
			return errors.New("invalid remote request audit delete journal item")
		}
	}
	if err := validateRemoteDeleteVolumes(journal); err != nil {
		return err
	}
	return nil
}

func (m *Manager) executeRemoteDeleteJournal(ctx context.Context, path string, journal *remoteDeleteJournal) (bool, error) {
	if m == nil || journal == nil {
		return false, errors.New("remote request audit delete journal is unavailable")
	}
	m.remoteDeleteMu.Lock()
	defer m.remoteDeleteMu.Unlock()
	current, err := readRemoteDeleteJournal(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	*journal = current
	return m.executeRemoteDeleteJournalLocked(ctx, path, journal)
}

func (m *Manager) executeRemoteDeleteJournalLocked(ctx context.Context, path string, journal *remoteDeleteJournal) (bool, error) {
	storage := m.remoteStorageForNode(journal.StorageNodeID)
	if storage == nil {
		return false, fmt.Errorf("request audit storage node %q is unavailable", journal.StorageNodeID)
	}
	switch journal.Intent {
	case remoteDeleteIntentStage:
		if err := storage.StageDelete(ctx, journal.OperationID, journal.fileIndexes()); err != nil {
			journal.Intent = remoteDeleteIntentRestore
			if saveErr := m.saveExistingRemoteDeleteJournal(path, *journal); saveErr != nil {
				return false, errors.Join(err, saveErr)
			}
			_, restoreErr := m.executeRemoteDeleteJournalLocked(ctx, path, journal)
			return false, errors.Join(err, restoreErr)
		}
		ids := remoteDeleteJournalIDs(journal.Items)
		if err := m.DeleteIndexes(ctx, ids); err != nil {
			journal.Intent = remoteDeleteIntentRestore
			if saveErr := m.saveExistingRemoteDeleteJournal(path, *journal); saveErr != nil {
				return false, errors.Join(err, saveErr)
			}
			_, restoreErr := m.executeRemoteDeleteJournalLocked(ctx, path, journal)
			return false, errors.Join(err, restoreErr)
		}
		journal.Intent = remoteDeleteIntentPurge
		if err := m.saveExistingRemoteDeleteJournal(path, *journal); err != nil {
			return true, err
		}
		return m.executeRemoteDeleteJournalLocked(ctx, path, journal)
	case remoteDeleteIntentRestore:
		if err := storage.RestoreDelete(ctx, journal.OperationID, journal.VolumeIDs...); err != nil {
			return false, err
		}
		return false, m.removeRemoteDeleteJournal(path)
	case remoteDeleteIntentPurge:
		if err := storage.PurgeDelete(ctx, journal.OperationID, journal.VolumeIDs...); err != nil {
			return true, err
		}
		return true, m.removeRemoteDeleteJournal(path)
	default:
		return false, errors.New("invalid remote request audit delete journal intent")
	}
}

func (m *Manager) saveExistingRemoteDeleteJournal(path string, journal remoteDeleteJournal) error {
	current, err := readRemoteDeleteJournal(path)
	if err != nil {
		return err
	}
	if current.OperationID != journal.OperationID || current.StorageNodeID != journal.StorageNodeID || filepath.Clean(path) != filepath.Join(filepath.Dir(path), current.OperationID+".json") {
		return ErrUnsafeFilePath
	}
	if err := validateRemoteDeleteItems(journal); err != nil {
		return err
	}
	return writeAtomicJSON(path, journal, m.syncDirectory)
}

func (j remoteDeleteJournal) fileIndexes() []FileIndex {
	items := make([]FileIndex, 0, len(j.Items))
	for _, item := range j.Items {
		items = append(items, FileIndex{
			ID: item.ID, StorageNodeID: j.StorageNodeID,
			StorageVolumeID: item.StorageVolumeID, FilePath: item.FilePath,
		})
	}
	return items
}

func remoteDeleteJournalIDs(items []remoteDeleteItem) []int64 {
	ids := make([]int64, 0, len(items))
	for _, item := range items {
		ids = append(ids, item.ID)
	}
	return ids
}

func remoteDeleteItemsFromIndexes(items []FileIndex) []remoteDeleteItem {
	result := make([]remoteDeleteItem, 0, len(items))
	for _, item := range items {
		result = append(result, remoteDeleteItem{
			ID: item.ID, StorageVolumeID: item.StorageVolumeID, FilePath: item.FilePath,
		})
	}
	return result
}

func validateRemoteDeleteVolumes(journal remoteDeleteJournal) error {
	volumes := make(map[string]struct{}, len(journal.VolumeIDs))
	for _, volumeID := range journal.VolumeIDs {
		volumeID = strings.TrimSpace(volumeID)
		if volumeID == "" {
			volumeID = "default"
		}
		if _, exists := volumes[volumeID]; exists {
			return errors.New("invalid duplicate volume in remote request audit delete journal")
		}
		volumes[volumeID] = struct{}{}
	}
	if len(volumes) == 0 {
		return errors.New("remote request audit delete journal has no storage volumes")
	}
	referenced := make(map[string]struct{}, len(volumes))
	for _, item := range journal.Items {
		volumeID := strings.TrimSpace(item.StorageVolumeID)
		if volumeID == "" {
			volumeID = "default"
		}
		if _, ok := volumes[volumeID]; !ok {
			return errors.New("remote request audit delete journal item refers to an unlisted volume")
		}
		referenced[volumeID] = struct{}{}
	}
	if len(referenced) != len(volumes) {
		return errors.New("remote request audit delete journal contains an unreferenced volume")
	}
	return nil
}

func (m *Manager) syncJournalDirectory(path string) error {
	if m != nil && m.syncDirectory != nil {
		return m.syncDirectory(path)
	}
	return syncDirectory(path)
}
