package requestaudit

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type trashLookupRepository struct {
	index   FileIndex
	noRow   bool
	deleted bool
}

func (r *trashLookupRepository) Upsert(context.Context, FileIndex) (int64, error) { return 1, nil }
func (r *trashLookupRepository) GetByID(context.Context, int64) (FileIndex, error) {
	if r.noRow {
		return FileIndex{}, sql.ErrNoRows
	}
	return r.index, nil
}

func (r *trashLookupRepository) DeleteByIDs(context.Context, []int64) error {
	r.deleted = true
	return nil
}

func TestManagerDeleteFilesDoesNotDeleteIndexesWhenDirectorySyncFails(t *testing.T) {
	root := t.TempDir()
	relative := "openai/gpt-test/request.json"
	path := filepath.Join(root, filepath.FromSlash(relative))
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte("payload"), 0o640))
	repo := &trashLookupRepository{}
	manager := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root, NodeID: "test-node"}}, nil, repo)
	directorySyncErr := errors.New("directory sync unavailable")
	manager.syncDirectory = func(string) error { return directorySyncErr }

	_, err := manager.DeleteFiles(context.Background(), []FileIndex{{ID: 7, NodeID: "test-node", FilePath: relative}})

	require.ErrorIs(t, err, directorySyncErr)
	require.False(t, repo.deleted)
}

func TestManagerRecoversTrashWhenIndexStillExists(t *testing.T) {
	root := t.TempDir()
	trash := filepath.Join(root, ".trash")
	require.NoError(t, os.MkdirAll(trash, 0o750))
	bodyName := ".delete-abc.body"
	relative := "openai/gpt-4o/request.json"
	require.NoError(t, os.WriteFile(filepath.Join(trash, bodyName), []byte("payload"), 0o640))
	manifest, err := json.Marshal(deletionManifest{IndexID: 7, FilePath: relative, TrashFile: bodyName})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(trash, bodyName+".json"), manifest, 0o640))
	repo := &trashLookupRepository{index: FileIndex{ID: 7, FilePath: relative}}
	m := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root}}, nil, repo)

	require.NoError(t, m.recoverTrash(context.Background()))
	require.Equal(t, "payload", string(mustReadFile(t, filepath.Join(root, filepath.FromSlash(relative)))))
	_, err = os.Stat(filepath.Join(trash, bodyName))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestManagerPurgesTrashWhenIndexWasDeleted(t *testing.T) {
	root := t.TempDir()
	trash := filepath.Join(root, ".trash")
	require.NoError(t, os.MkdirAll(trash, 0o750))
	bodyName := ".delete-def.body"
	relative := "openai/request.json"
	require.NoError(t, os.WriteFile(filepath.Join(trash, bodyName), []byte("payload"), 0o640))
	manifest, err := json.Marshal(deletionManifest{IndexID: 8, FilePath: relative, TrashFile: bodyName})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(trash, bodyName+".json"), manifest, 0o640))
	repo := &trashLookupRepository{noRow: true}
	m := NewManager(&config.Config{RequestAudit: config.RequestAuditConfig{RootDir: root}}, nil, repo)

	require.NoError(t, m.recoverTrash(context.Background()))
	_, err = os.Stat(filepath.Join(trash, bodyName))
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(filepath.Join(root, filepath.FromSlash(relative)))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	body, err := os.ReadFile(path)
	require.NoError(t, err)
	return body
}
