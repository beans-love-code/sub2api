package service

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBaiduNetdiskUploadClientUsesArchiveStoreForManifest(t *testing.T) {
	content := []byte("trusted archive")
	realPath := filepath.Join(t.TempDir(), "archive.tar.gz")
	if err := os.WriteFile(realPath, content, 0o600); err != nil {
		t.Fatal(err)
	}
	store := &baiduUploadArchiveStoreStub{realPath: realPath}
	client := &baiduNetdiskUploadClient{archiveStore: store}
	job := BaiduNetdiskUploadJob{LocalPath: "/database/path/must/not/be/opened.tar.gz", Size: int64(len(content))}

	file, manifest, err := client.openUploadManifest(job, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if store.openedPath != job.LocalPath {
		t.Fatalf("archive store opened path = %q, want %q", store.openedPath, job.LocalPath)
	}
	if manifest.Size != int64(len(content)) {
		t.Fatalf("manifest size = %d, want %d", manifest.Size, len(content))
	}
}

func TestBaiduNetdiskUploadClientProbeExistingDoesNotOpenArchiveWhenRemoteIsMissing(t *testing.T) {
	job := BaiduNetdiskUploadJob{LocalPath: "/database/missing.tar.gz", RemotePath: "/apps/sub2api/model/missing.tar.gz", Size: 1024}
	store := &baiduUploadArchiveStoreStub{openErr: errors.New("archive must not be opened")}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("method") != "list" {
			t.Fatalf("unexpected baidu request: %s", r.URL.String())
		}
		writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "list": []any{}})
	}))
	defer server.Close()
	client := &baiduNetdiskUploadClient{httpClient: server.Client(), baseURL: server.URL, archiveStore: store}

	result, exists, err := client.ProbeExisting(context.Background(), "token", job, 4)

	if err != nil {
		t.Fatalf("ProbeExisting() error = %v", err)
	}
	if exists || result.AlreadyExists {
		t.Fatal("missing remote file was reported as existing")
	}
	if store.opens.Load() != 0 {
		t.Fatalf("archive opens = %d, want 0", store.opens.Load())
	}
}

func TestBaiduNetdiskUploadClientProbeExistingDoesNotOpenArchiveOnRemoteSizeConflict(t *testing.T) {
	job := BaiduNetdiskUploadJob{LocalPath: "/database/conflict.tar.gz", RemotePath: "/apps/sub2api/model/conflict.tar.gz", Size: 1024}
	store := &baiduUploadArchiveStoreStub{openErr: errors.New("archive must not be opened")}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "list": []map[string]any{{"path": job.RemotePath, "size": job.Size + 1, "md5": strings.Repeat("0", 32)}}})
	}))
	defer server.Close()
	client := &baiduNetdiskUploadClient{httpClient: server.Client(), baseURL: server.URL, archiveStore: store}

	_, exists, err := client.ProbeExisting(context.Background(), "token", job, 4)

	if err == nil || !strings.Contains(err.Error(), "remote file conflict") {
		t.Fatalf("ProbeExisting() error = %v, want remote file conflict", err)
	}
	if exists {
		t.Fatal("size-conflicting remote file was reported as matching")
	}
	if store.opens.Load() != 0 {
		t.Fatalf("archive opens = %d, want 0", store.opens.Load())
	}
}

func TestBaiduNetdiskUploadClientProbeExistingScansArchiveWhenRemoteSizeMatches(t *testing.T) {
	content := []byte("matching remote archive")
	realPath := filepath.Join(t.TempDir(), "archive.tar.gz")
	if err := os.WriteFile(realPath, content, 0o600); err != nil {
		t.Fatal(err)
	}
	job := BaiduNetdiskUploadJob{LocalPath: "/database/matching.tar.gz", RemotePath: "/apps/sub2api/model/matching.tar.gz", Size: int64(len(content))}
	store := &baiduUploadArchiveStoreStub{realPath: realPath}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "list": []map[string]any{{"path": job.RemotePath, "size": job.Size, "md5": md5Hex(content)}}})
	}))
	defer server.Close()
	client := &baiduNetdiskUploadClient{httpClient: server.Client(), baseURL: server.URL, archiveStore: store}

	result, exists, err := client.ProbeExisting(context.Background(), "token", job, 4)

	if err != nil {
		t.Fatalf("ProbeExisting() error = %v", err)
	}
	if !exists || !result.AlreadyExists {
		t.Fatal("matching remote file was not reported as existing")
	}
	if store.opens.Load() != 1 {
		t.Fatalf("archive opens = %d, want 1", store.opens.Load())
	}
}

func TestBaiduNetdiskUploadClientUsesPrecreateMD5AndMissingParts(t *testing.T) {
	content := append(make([]byte, 4<<20), []byte("def")...)
	job := baiduUploadTestJob(t, content)
	wantBlocks := []string{md5Hex(content[:4<<20]), md5Hex([]byte("def"))}
	var created atomic.Bool
	var located atomic.Int32

	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method := r.URL.Query().Get("method")
		if method == "list" && r.URL.Query().Get("dir") != filepath.Dir(job.RemotePath) {
			t.Fatalf("list dir = %q, want %q", r.URL.Query().Get("dir"), filepath.Dir(job.RemotePath))
		}
		switch method {
		case "list":
			if created.Load() {
				writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "list": []map[string]any{{"path": job.RemotePath, "size": len(content), "md5": md5Hex(content)}}})
				return
			}
			writeBaiduUploadJSON(t, w, map[string]any{"errno": -9})
		case "precreate":
			requireBaiduUploadForm(t, r, job, wantBlocks, "")
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "uploadid": "upload-123", "return_type": 2, "block_list": []int{1}})
		case "locateupload":
			located.Add(1)
			if got := r.URL.Query().Get("appid"); got != "250528" {
				t.Fatalf("appid = %q, want 250528", got)
			}
			if got := r.URL.Query().Get("upload_version"); got != "2.0" {
				t.Fatalf("upload_version = %q, want 2.0", got)
			}
			if got := r.URL.Query().Get("uploadid"); got != "upload-123" {
				t.Fatalf("uploadid = %q, want upload-123", got)
			}
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "servers": []string{server.URL}})
		case "upload":
			if got := r.URL.Query().Get("uploadid"); got != "upload-123" {
				t.Fatalf("uploadid = %q, want upload-123", got)
			}
			if got := r.URL.Query().Get("partseq"); got != "1" {
				t.Fatalf("partseq = %q, want 1", got)
			}
			if got := readBaiduUploadedPart(t, r); got != "def" {
				t.Fatalf("uploaded part = %q, want def", got)
			}
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "md5": wantBlocks[1]})
		case "create":
			requireBaiduUploadForm(t, r, job, wantBlocks, "upload-123")
			created.Store(true)
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "path": job.RemotePath})
		default:
			t.Fatalf("unexpected baidu request: %s %s", r.Method, r.URL.String())
		}
	}))
	defer server.Close()

	client := &baiduNetdiskUploadClient{httpClient: server.Client(), baseURL: server.URL}
	result, err := client.Upload(context.Background(), "token", job, 4<<20)
	if err != nil {
		t.Fatalf("Upload() error = %v", err)
	}
	if result.UploadID != "upload-123" {
		t.Fatalf("UploadID = %q, want upload-123", result.UploadID)
	}
	if located.Load() != 1 {
		t.Fatalf("locateupload calls = %d, want 1", located.Load())
	}
}

func TestBaiduNetdiskUploadClientTreatsMatchingRemoteFileAsSuccess(t *testing.T) {
	content := []byte("already uploaded")
	job := baiduUploadTestJob(t, content)
	var nonListCalls atomic.Int32
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("method") != "list" {
			nonListCalls.Add(1)
			t.Fatalf("matching remote file should not be uploaded: %s", r.URL.String())
		}
		writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "list": []map[string]any{{"path": job.RemotePath, "size": len(content), "md5": md5Hex(content)}}})
	}))
	defer server.Close()

	client := &baiduNetdiskUploadClient{httpClient: server.Client(), baseURL: server.URL}
	result, err := client.Upload(context.Background(), "token", job, 4)
	if err != nil {
		t.Fatalf("Upload() error = %v", err)
	}
	if !result.AlreadyExists {
		t.Fatal("matching remote file was not reported as already existing")
	}
	if nonListCalls.Load() != 0 {
		t.Fatalf("non-list calls = %d, want 0", nonListCalls.Load())
	}
}

func TestBaiduNetdiskUploadClientTreatsOpaqueBaiduRemoteMD5AsSizeVerifiedMatch(t *testing.T) {
	content := []byte("already uploaded with baidu md5")
	job := baiduUploadTestJob(t, content)
	var nonListCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("method") != "list" {
			nonListCalls.Add(1)
		}
		writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "list": []map[string]any{{"path": job.RemotePath, "size": len(content), "md5": "d9cb458acuc8c0293a63cd6c607da85a"}}})
	}))
	defer server.Close()

	client := &baiduNetdiskUploadClient{httpClient: server.Client(), baseURL: server.URL}
	result, err := client.Upload(context.Background(), "token", job, 4)
	if err != nil {
		t.Fatalf("Upload() error = %v", err)
	}
	if !result.AlreadyExists {
		t.Fatal("same-size remote file with opaque Baidu MD5 was not reported as already existing")
	}
	if nonListCalls.Load() != 0 {
		t.Fatalf("non-list calls = %d, want 0", nonListCalls.Load())
	}
}

func TestBaiduNetdiskUploadClientCompletesWhenPostCreateBaiduMD5IsOpaque(t *testing.T) {
	content := []byte("new upload with opaque baidu md5")
	job := baiduUploadTestJob(t, content)
	block := md5Hex(content)
	var created atomic.Bool
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("method") {
		case "list":
			if created.Load() {
				writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "list": []map[string]any{{"path": job.RemotePath, "size": len(content), "md5": "d9cb458acuc8c0293a63cd6c607da85a"}}})
				return
			}
			writeBaiduUploadJSON(t, w, map[string]any{"errno": -9})
		case "precreate":
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "uploadid": "opaque-md5-upload", "block_list": []int{0}})
		case "locateupload":
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "servers": []string{server.URL}})
		case "upload":
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "md5": block})
		case "create":
			created.Store(true)
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "path": job.RemotePath})
		default:
			t.Fatalf("unexpected request: %s", r.URL.String())
		}
	}))
	defer server.Close()

	client := &baiduNetdiskUploadClient{httpClient: server.Client(), baseURL: server.URL}
	if _, err := client.Upload(context.Background(), "token", job, 4<<20); err != nil {
		t.Fatalf("Upload() error = %v", err)
	}
}

func TestBaiduNetdiskUploadClientRejectsRemoteDigestConflict(t *testing.T) {
	content := []byte("local payload")
	job := baiduUploadTestJob(t, content)
	var nonListCalls atomic.Int32
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("method") != "list" {
			nonListCalls.Add(1)
		}
		writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "list": []map[string]any{{"path": job.RemotePath, "size": len(content), "md5": md5Hex([]byte("different payload"))}}})
	}))
	defer server.Close()

	client := &baiduNetdiskUploadClient{httpClient: server.Client(), baseURL: server.URL}
	_, err := client.Upload(context.Background(), "token", job, 4)
	if err == nil || !strings.Contains(err.Error(), "remote file conflict") {
		t.Fatalf("Upload() error = %v, want remote file conflict", err)
	}
	if nonListCalls.Load() != 0 {
		t.Fatalf("non-list calls = %d, want 0", nonListCalls.Load())
	}
}

func TestBaiduNetdiskUploadClientResumesByPrecreatingWithExistingUploadID(t *testing.T) {
	content := append(make([]byte, 4<<20), []byte("tail")...)
	job := baiduUploadTestJob(t, content)
	job.UploadID = "resume-123"
	wantBlocks := []string{md5Hex(content[:4<<20]), md5Hex([]byte("tail"))}
	var created atomic.Bool

	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("method") {
		case "list":
			if created.Load() {
				writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "list": []map[string]any{{"path": job.RemotePath, "size": len(content), "md5": md5Hex(content)}}})
				return
			}
			writeBaiduUploadJSON(t, w, map[string]any{"errno": -9})
		case "precreate":
			requireBaiduUploadForm(t, r, job, wantBlocks, "resume-123")
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "uploadid": "resume-123", "block_list": []int{1}})
		case "locateupload":
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "servers": []string{server.URL}})
		case "upload":
			if got := r.URL.Query().Get("partseq"); got != "1" {
				t.Fatalf("partseq = %q, want 1", got)
			}
			if got := readBaiduUploadedPart(t, r); got != "tail" {
				t.Fatalf("uploaded part = %q, want tail", got)
			}
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "md5": wantBlocks[1]})
		case "create":
			requireBaiduUploadForm(t, r, job, wantBlocks, "resume-123")
			created.Store(true)
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0})
		default:
			t.Fatalf("unexpected baidu request: %s", r.URL.String())
		}
	}))
	defer server.Close()

	client := &baiduNetdiskUploadClient{httpClient: server.Client(), baseURL: server.URL}
	result, err := client.Upload(context.Background(), "token", job, 4<<20)
	if err != nil {
		t.Fatalf("Upload() error = %v", err)
	}
	if result.UploadID != "resume-123" {
		t.Fatalf("UploadID = %q, want resume-123", result.UploadID)
	}
}

func TestBaiduNetdiskUploadClientUploadsPartZeroForEmptyPrecreateBlockList(t *testing.T) {
	content := []byte("tail")
	job := baiduUploadTestJob(t, content)
	blocks := []string{md5Hex(content)}
	var created atomic.Bool
	var uploaded atomic.Int32

	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("method") {
		case "list":
			if created.Load() {
				writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "list": []map[string]any{{"path": job.RemotePath, "size": len(content), "md5": md5Hex(content)}}})
				return
			}
			writeBaiduUploadJSON(t, w, map[string]any{"errno": -9})
		case "precreate":
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "uploadid": "upload-123", "block_list": []int{}})
		case "locateupload":
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "servers": []string{server.URL}})
		case "upload":
			if got := r.URL.Query().Get("partseq"); got != "0" {
				t.Fatalf("partseq = %q, want 0", got)
			}
			uploaded.Add(1)
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "md5": blocks[0]})
		case "create":
			created.Store(true)
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0})
		default:
			t.Fatalf("unexpected baidu request: %s", r.URL.String())
		}
	}))
	defer server.Close()

	client := &baiduNetdiskUploadClient{httpClient: server.Client(), baseURL: server.URL}
	if _, err := client.Upload(context.Background(), "token", job, 4<<20); err != nil {
		t.Fatalf("Upload() error = %v", err)
	}
	if got := uploaded.Load(); got != 1 {
		t.Fatalf("uploaded parts = %d, want 1", got)
	}
}

func TestBaiduNetdiskUploadClientUploadsServerNeededPartDespiteLocalCheckpoint(t *testing.T) {
	content := []byte("persisted part")
	job := baiduUploadTestJob(t, content)
	job.UploadID = "resume-persisted"
	block := md5Hex(content)
	store := &baiduUploadPartStoreStub{parts: []BaiduNetdiskUploadPart{{JobID: job.ID, PartNo: 0, Digest: block, Size: int64(len(content)), Status: "uploaded"}}}
	var created atomic.Bool
	var uploaded atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("method") {
		case "list":
			if created.Load() {
				writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "list": []map[string]any{{"path": job.RemotePath, "size": len(content), "md5": md5Hex(content)}}})
				return
			}
			writeBaiduUploadJSON(t, w, map[string]any{"errno": -9})
		case "precreate":
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "uploadid": job.UploadID, "block_list": []int{0}})
		case "locateupload":
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "servers": []string{"http://" + r.Host}})
		case "upload":
			uploaded.Add(1)
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "md5": block})
		case "create":
			created.Store(true)
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0})
		default:
			t.Fatalf("unexpected request: %s", r.URL.String())
		}
	}))
	defer server.Close()

	client := &baiduNetdiskUploadClient{httpClient: server.Client(), baseURL: server.URL, partStore: store}
	if _, err := client.Upload(context.Background(), "token", job, 4<<20); err != nil {
		t.Fatalf("Upload() error = %v", err)
	}
	if uploaded.Load() != 1 {
		t.Fatalf("uploaded parts = %d, want 1 because precreate is authoritative", uploaded.Load())
	}
	if len(store.upserts) != 2 || store.upserts[len(store.upserts)-1].Status != "uploaded" {
		t.Fatalf("part upserts = %v, want uploading/uploaded checkpoints", store.upserts)
	}
}

func TestBaiduNetdiskUploadClientRejectsMismatchedRemotePartMD5(t *testing.T) {
	content := []byte("part payload")
	job := baiduUploadTestJob(t, content)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("method") {
		case "list":
			writeBaiduUploadJSON(t, w, map[string]any{"errno": -9})
		case "precreate":
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "uploadid": "upload-md5", "block_list": []int{0}})
		case "locateupload":
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "servers": []string{"http://" + r.Host}})
		case "upload":
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "md5": md5Hex([]byte("different part"))})
		default:
			t.Fatalf("unexpected request: %s", r.URL.String())
		}
	}))
	defer server.Close()

	client := &baiduNetdiskUploadClient{httpClient: server.Client(), baseURL: server.URL}
	_, err := client.Upload(context.Background(), "token", job, 4<<20)
	if err == nil || !strings.Contains(err.Error(), "part md5 mismatch") {
		t.Fatalf("Upload() error = %v, want part md5 mismatch", err)
	}
}

func TestBaiduNetdiskUploadClientStopsBeforeNextRequestWhenAccountIsDisabled(t *testing.T) {
	content := []byte("abcdefgh")
	job := baiduUploadTestJob(t, content)
	job.AccountID = 9
	blocks := []string{md5Hex(content[:4]), md5Hex(content[4:])}
	accounts := &baiduUploadGateAccountRepository{account: BaiduNetdiskAccount{ID: job.AccountID, Enabled: true, Status: BaiduNetdiskStatusAuthorized}}
	var uploaded atomic.Int32

	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("method") {
		case "list":
			writeBaiduUploadJSON(t, w, map[string]any{"errno": -9})
		case "precreate":
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "uploadid": "upload-disable", "block_list": []int{0, 1}})
		case "locateupload":
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "servers": []string{server.URL}})
		case "upload":
			if got := uploaded.Add(1); got > 1 {
				t.Fatalf("upload requests = %d, want only the in-flight part", got)
			}
			accounts.setEnabled(false)
			partNo, _ := strconv.Atoi(r.URL.Query().Get("partseq"))
			writeBaiduUploadJSON(t, w, map[string]any{"errno": 0, "md5": blocks[partNo]})
		case "create":
			t.Fatal("create request started after account was disabled")
		default:
			t.Fatalf("unexpected request: %s", r.URL.String())
		}
	}))
	defer server.Close()

	client := &baiduNetdiskUploadClient{httpClient: server.Client(), baseURL: server.URL, accountStore: accounts}
	_, err := client.Upload(context.Background(), "token", job, 4)
	if !errors.Is(err, ErrBaiduNetdiskAccountUnavailable) {
		t.Fatalf("Upload() error = %v, want ErrBaiduNetdiskAccountUnavailable", err)
	}
	if got := uploaded.Load(); got != 1 {
		t.Fatalf("upload requests = %d, want 1", got)
	}
}

func TestBaiduNetdiskUploadClientDoesNotExposeLocalArchivePath(t *testing.T) {
	localPath := filepath.Join(t.TempDir(), "private", "audit.tar.gz")
	job := BaiduNetdiskUploadJob{LocalPath: localPath, RemotePath: "/apps/sub2api/audit.tar.gz"}
	client := &baiduNetdiskUploadClient{httpClient: http.DefaultClient, baseURL: "https://pan.baidu.test"}

	_, err := client.Upload(context.Background(), "token", job, 4<<20)
	if err == nil {
		t.Fatal("Upload() unexpectedly succeeded")
	}
	if strings.Contains(err.Error(), localPath) {
		t.Fatalf("Upload() error exposed local archive path: %v", err)
	}
}

func TestBaiduNetdiskUploadTransportErrorsDoNotLeakAccessToken(t *testing.T) {
	const token = "secret-access-token"
	client := &baiduNetdiskUploadClient{
		httpClient: &http.Client{Transport: baiduRoundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, errors.New("network unavailable")
		})},
		baseURL: "https://pan.baidu.test",
	}

	t.Run("formJSON", func(t *testing.T) {
		var out map[string]any
		err := client.formJSON(context.Background(), http.MethodGet, client.xpanURL(), token, "list", nil, &out)
		assertBaiduErrorRedactsToken(t, err, token)
	})
	t.Run("locateUploadServer", func(t *testing.T) {
		_, err := client.locateUploadServer(context.Background(), token, "upload-123")
		assertBaiduErrorRedactsToken(t, err, token)
	})
	t.Run("uploadPart", func(t *testing.T) {
		_, err := client.uploadPart(context.Background(), "https://upload.baidu.test", token, "/apps/sub2api/a.tar.gz", "upload-123", 0, []byte("part"), md5Hex([]byte("part")))
		assertBaiduErrorRedactsToken(t, err, token)
	})
}

func TestBaiduNetdiskUploadTransportErrorsPreserveContextCancellation(t *testing.T) {
	client := &baiduNetdiskUploadClient{
		httpClient: &http.Client{Transport: baiduRoundTripFunc(func(request *http.Request) (*http.Response, error) {
			return nil, request.Context().Err()
		})},
		baseURL: "https://pan.baidu.test",
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	var out map[string]any
	if err := client.formJSON(canceled, http.MethodGet, client.xpanURL(), "token", "list", nil, &out); !errors.Is(err, context.Canceled) {
		t.Fatalf("formJSON() error = %v, want context.Canceled", err)
	}

	deadline, cancelDeadline := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelDeadline()
	if _, err := client.locateUploadServer(deadline, "token", "upload-123"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("locateUploadServer() error = %v, want context.DeadlineExceeded", err)
	}
}

func TestBaiduNetdiskLocateUploadCacheIsIsolatedByAccountToken(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		token := r.URL.Query().Get("access_token")
		writeBaiduUploadJSON(t, w, map[string]any{
			"errno":   0,
			"servers": []string{"https://upload-" + token + ".example.test"},
		})
	}))
	defer server.Close()
	client := &baiduNetdiskUploadClient{httpClient: server.Client(), baseURL: server.URL}

	first, err := client.locateUploadServer(context.Background(), "account-a", "shared-upload-id")
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.locateUploadServer(context.Background(), "account-b", "shared-upload-id")
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatalf("locate cache crossed accounts: first=%q second=%q", first, second)
	}
	if calls.Load() != 2 {
		t.Fatalf("locateupload calls = %d, want 2 for different accounts", calls.Load())
	}
}

func assertBaiduErrorRedactsToken(t *testing.T, err error, token string) {
	t.Helper()
	if err == nil {
		t.Fatal("request unexpectedly succeeded")
	}
	message := err.Error()
	if strings.Contains(message, token) || strings.Contains(message, "access_token") {
		t.Fatalf("transport error leaked token-bearing URL: %q", message)
	}
}

type baiduRoundTripFunc func(*http.Request) (*http.Response, error)

func (f baiduRoundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

type baiduUploadPartStoreStub struct {
	parts   []BaiduNetdiskUploadPart
	upserts []BaiduNetdiskUploadPart
}

type baiduUploadArchiveStoreStub struct {
	realPath   string
	openedPath string
	openErr    error
	opens      atomic.Int32
	removes    atomic.Int32
	removeErr  error
}

func (s *baiduUploadArchiveStoreStub) TrustedUploadRoot() string {
	return filepath.Dir(s.realPath)
}

func (s *baiduUploadArchiveStoreStub) OpenUploadArchive(localPath string) (*os.File, error) {
	s.opens.Add(1)
	s.openedPath = localPath
	if s.openErr != nil {
		return nil, s.openErr
	}
	return os.Open(s.realPath)
}

func (s *baiduUploadArchiveStoreStub) RemoveUploadArchive(string) error {
	s.removes.Add(1)
	if s.removeErr != nil {
		return s.removeErr
	}
	if s.realPath == "" {
		return nil
	}
	return os.Remove(s.realPath)
}

type baiduUploadGateAccountRepository struct {
	workerAccountRepository
	gateMu  sync.Mutex
	account BaiduNetdiskAccount
}

func (r *baiduUploadGateAccountRepository) Get(context.Context, int64) (BaiduNetdiskAccount, error) {
	r.gateMu.Lock()
	defer r.gateMu.Unlock()
	return r.account, nil
}

func (r *baiduUploadGateAccountRepository) setEnabled(enabled bool) {
	r.gateMu.Lock()
	r.account.Enabled = enabled
	r.gateMu.Unlock()
}

func (s *baiduUploadPartStoreStub) ListParts(context.Context, int64) ([]BaiduNetdiskUploadPart, error) {
	return s.parts, nil
}

func (s *baiduUploadPartStoreStub) UpsertPart(_ context.Context, part BaiduNetdiskUploadPart) error {
	s.upserts = append(s.upserts, part)
	return nil
}

func baiduUploadTestJob(t *testing.T, content []byte) BaiduNetdiskUploadJob {
	t.Helper()
	path := filepath.Join(t.TempDir(), "audit.tar.gz")
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	sha := sha256.Sum256(content)
	return BaiduNetdiskUploadJob{
		ID:         7,
		LocalPath:  path,
		RemotePath: "/apps/sub2api/model/audit.tar.gz",
		Size:       int64(len(content)),
		SHA256:     hex.EncodeToString(sha[:]),
	}
}

func requireBaiduUploadForm(t *testing.T, r *http.Request, job BaiduNetdiskUploadJob, wantBlocks []string, wantUploadID string) {
	t.Helper()
	if err := r.ParseForm(); err != nil {
		t.Fatal(err)
	}
	if got := r.Form.Get("path"); got != job.RemotePath {
		t.Fatalf("path = %q, want %q", got, job.RemotePath)
	}
	if got := r.Form.Get("size"); got != strconv.FormatInt(job.Size, 10) {
		t.Fatalf("size = %q, want %d", got, job.Size)
	}
	if got := r.Form.Get("uploadid"); got != wantUploadID {
		t.Fatalf("uploadid = %q, want %q", got, wantUploadID)
	}
	if got := r.Form.Get("rtype"); got != "" {
		t.Fatalf("rtype = %q, want empty to prevent overwrite", got)
	}
	var gotBlocks []string
	if err := json.Unmarshal([]byte(r.Form.Get("block_list")), &gotBlocks); err != nil {
		t.Fatalf("decode block_list: %v", err)
	}
	if fmt.Sprint(gotBlocks) != fmt.Sprint(wantBlocks) {
		t.Fatalf("block_list = %v, want %v", gotBlocks, wantBlocks)
	}
}

func readBaiduUploadedPart(t *testing.T, r *http.Request) string {
	t.Helper()
	if err := r.ParseMultipartForm(1 << 20); err != nil {
		t.Fatal(err)
	}
	files := r.MultipartForm.File["file"]
	if len(files) != 1 {
		t.Fatalf("uploaded files = %d, want 1", len(files))
	}
	file, err := files[0].Open()
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	data, err := io.ReadAll(file)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func writeBaiduUploadJSON(t *testing.T, w http.ResponseWriter, value any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(value); err != nil {
		t.Fatal(err)
	}
}

func md5Hex(data []byte) string {
	digest := md5.Sum(data)
	return hex.EncodeToString(digest[:])
}
