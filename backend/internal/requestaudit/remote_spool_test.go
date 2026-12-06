package requestaudit

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRemoteSpoolPersistsFramesAndCommitsOnReceiver(t *testing.T) {
	root := t.TempDir()
	var committed string
	receiver := NewAuditReceiver(AuditReceiverOptions{
		RootDir: root,
		NodeID:  "audit-store",
		Token:   "test-receiver-token-that-is-long-enough-for-in-process-use",
		OnCommit: func(path string) bool {
			committed = path
			return true
		},
	})
	server := httptest.NewServer(receiver)
	defer server.Close()

	spool, err := newRemoteSpool(context.Background(), server.URL, "test-receiver-token-that-is-long-enough-for-in-process-use", "request-1", server.Client())
	require.NoError(t, err)
	require.NoError(t, spool.Append(spoolFrameMetadata, []byte(`{"request_id":"request-1"}`)))
	require.NoError(t, spool.Append(spoolFrameCompletion, []byte(`{"complete":true}`)))
	require.NoError(t, spool.Checkpoint())

	readyPath, err := spool.Commit()
	require.NoError(t, err)
	require.NotEmpty(t, readyPath)
	require.Equal(t, readyPath, committed)
	require.FileExists(t, readyPath)

	var frames []spoolFrameType
	require.NoError(t, readSpoolFrames(readyPath, func(frame spoolFrame) error {
		frames = append(frames, frame.Type)
		return nil
	}))
	require.Equal(t, []spoolFrameType{spoolFrameMetadata, spoolFrameCompletion}, frames)
}

func TestAuditReceiverLeavesPartialStageForSenderRecoveryWhenLaterPathIsInvalid(t *testing.T) {
	root := t.TempDir()
	firstPath := filepath.Join(root, "first.body")
	require.NoError(t, os.WriteFile(firstPath, []byte("audit body"), 0o640))
	secondPath := filepath.Join(root, "second.body")
	require.NoError(t, os.Mkdir(secondPath, 0o750))

	receiver := NewAuditReceiver(AuditReceiverOptions{RootDir: root, NodeID: "audit-store"})
	err := receiver.stageDeleteOperation("default", "operation-1", []string{"first.body", "second.body"})
	require.Error(t, err)
	require.NoFileExists(t, firstPath)
	require.FileExists(t, filepath.Join(root, ".trash", "remote-operation-1", "file-000000.body"))
	manifestBody, readErr := os.ReadFile(filepath.Join(root, ".trash", "remote-operation-1", "manifest.json"))
	require.NoError(t, readErr)
	var manifest receiverDeleteManifest
	require.NoError(t, json.Unmarshal(manifestBody, &manifest))
	require.False(t, manifest.RestoreRequested)
	require.NoError(t, receiver.restoreDeleteOperation("default", "operation-1"))
	body, readErr := os.ReadFile(firstPath)
	require.NoError(t, readErr)
	require.Equal(t, "audit body", string(body))
}

func TestAuditReceiverRecoversPurgeRequestedDeletes(t *testing.T) {
	root := t.TempDir()
	original := filepath.Join(root, "audit.body")
	require.NoError(t, os.WriteFile(original, []byte("audit body"), 0o640))
	operationID := "d736fcfd-fda1-42e1-90d0-1179ed455752"
	receiver := NewAuditReceiver(AuditReceiverOptions{RootDir: root, NodeID: "audit-store"})
	require.NoError(t, receiver.stageDeleteOperation("default", operationID, []string{"audit.body"}))

	opDir := filepath.Join(root, ".trash", "remote-"+operationID)
	manifestPath := filepath.Join(opDir, "manifest.json")
	manifestBody, err := os.ReadFile(manifestPath)
	require.NoError(t, err)
	var manifest map[string]any
	require.NoError(t, json.Unmarshal(manifestBody, &manifest))
	manifest["purge_requested"] = true
	manifestBody, err = json.Marshal(manifest)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(manifestPath, manifestBody, 0o600))

	require.NoError(t, receiver.RecoverDeleteOperations(context.Background()))
	require.NoDirExists(t, opDir)
	require.NoFileExists(t, original)
}

func TestRemoteAuditStorageLeavesRollbackToDurableSenderJournal(t *testing.T) {
	restored := make(chan []string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case auditReceiverPrefix + "/files/delete/stage":
			var payload struct {
				VolumeID string `json:"volume_id"`
			}
			if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
				http.Error(w, "invalid stage request", http.StatusBadRequest)
				return
			}
			if payload.VolumeID == "volume-b" {
				http.Error(w, "partial staging failure", http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		case auditReceiverPrefix + "/files/delete/restore":
			var payload struct {
				VolumeIDs []string `json:"volume_ids"`
			}
			if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
				http.Error(w, "invalid restore request", http.StatusBadRequest)
				return
			}
			restored <- payload.VolumeIDs
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, request)
		}
	}))
	defer server.Close()

	storage, err := NewRemoteAuditStorage(server.URL, "test-receiver-token-that-is-long-enough-for-in-process-use", server.Client())
	require.NoError(t, err)
	err = storage.StageDelete(context.Background(), "operation-1", []FileIndex{
		{FilePath: "first.body", StorageVolumeID: "volume-a"},
		{FilePath: "second.body", StorageVolumeID: "volume-b"},
	})
	require.Error(t, err)
	select {
	case <-restored:
		t.Fatal("remote storage attempted rollback before the sender persisted its restore intent")
	default:
	}
}

func TestAuditReceiverRequiresBearerToken(t *testing.T) {
	receiver := NewAuditReceiver(AuditReceiverOptions{
		RootDir: t.TempDir(),
		NodeID:  "audit-store",
		Token:   "test-receiver-token-that-is-long-enough-for-in-process-use",
	})
	server := httptest.NewServer(receiver)
	defer server.Close()

	request, err := http.NewRequest(http.MethodPost, server.URL+"/internal/request-audit/spools", nil)
	require.NoError(t, err)
	response, err := server.Client().Do(request)
	require.NoError(t, err)
	defer response.Body.Close()
	require.Equal(t, http.StatusUnauthorized, response.StatusCode)
}

func TestRemoteSpoolAcceptsReceiverPathInEndpoint(t *testing.T) {
	receiver := NewAuditReceiver(AuditReceiverOptions{
		RootDir: t.TempDir(),
		NodeID:  "audit-store",
		Token:   "test-receiver-token-that-is-long-enough-for-in-process-use",
	})
	server := httptest.NewServer(receiver)
	defer server.Close()

	spool, err := newRemoteSpool(context.Background(), server.URL+auditReceiverPrefix, "test-receiver-token-that-is-long-enough-for-in-process-use", "request-with-path", server.Client())
	require.NoError(t, err)
	_, err = spool.Commit()
	require.NoError(t, err)
}
