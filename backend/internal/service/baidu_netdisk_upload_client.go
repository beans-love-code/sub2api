package service

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const baiduNetdiskDefaultBase = "https://pan.baidu.com"

var ErrBaiduNetdiskAccountUnavailable = errors.New("baidu netdisk account is disabled or unauthorized")

type baiduUploadAccountContextKey struct{}

type BaiduNetdiskUploadResult struct {
	UploadID      string
	RemotePath    string
	AlreadyExists bool
}

type BaiduNetdiskUploadClient interface {
	Upload(ctx context.Context, accessToken string, job BaiduNetdiskUploadJob, partSize int64) (BaiduNetdiskUploadResult, error)
}

type BaiduNetdiskExistingUploadProbe interface {
	ProbeExisting(ctx context.Context, accessToken string, job BaiduNetdiskUploadJob, partSize int64) (BaiduNetdiskUploadResult, bool, error)
}

type baiduNetdiskUploadClient struct {
	httpClient    *http.Client
	baseURL       string
	uploadBaseURL string
	locateMu      sync.Mutex
	locateCache   map[string]baiduLocatedUploadServer
	now           func() time.Time
	accountStore  BaiduNetdiskAccountRepository
	archiveStore  BaiduNetdiskUploadArchiveStore
	partStore     interface {
		ListParts(context.Context, int64) ([]BaiduNetdiskUploadPart, error)
		UpsertPart(context.Context, BaiduNetdiskUploadPart) error
	}
}

func NewBaiduNetdiskUploadClient(accounts ...BaiduNetdiskAccountRepository) BaiduNetdiskUploadClient {
	client := &baiduNetdiskUploadClient{httpClient: &http.Client{Timeout: 2 * time.Minute}, baseURL: baiduNetdiskDefaultBase, uploadBaseURL: "https://d.pcs.baidu.com"}
	if len(accounts) > 0 {
		client.accountStore = accounts[0]
	}
	return client
}

type baiduUploadManifest struct {
	Size       int64
	BlockMD5   []string
	FileMD5    string
	FileSHA256 string
}

type baiduUploadPreparation struct {
	UploadID    string
	NeededParts []int
}

type baiduLocatedUploadServer struct {
	BaseURL   string
	ExpiresAt time.Time
}

type baiduRemoteFile struct {
	Exists bool
	Size   int64
	MD5    string
}

func (c *baiduNetdiskUploadClient) Upload(ctx context.Context, accessToken string, job BaiduNetdiskUploadJob, partSize int64) (BaiduNetdiskUploadResult, error) {
	result := BaiduNetdiskUploadResult{RemotePath: job.RemotePath, UploadID: strings.TrimSpace(job.UploadID)}
	if c == nil || c.httpClient == nil || strings.TrimSpace(c.baseURL) == "" {
		return result, errors.New("baidu upload client is unavailable")
	}
	if strings.TrimSpace(accessToken) == "" {
		return result, errors.New("baidu access token is required")
	}
	if job.LocalPath == "" || job.RemotePath == "" {
		return result, errors.New("upload job path is incomplete")
	}
	ctx = context.WithValue(ctx, baiduUploadAccountContextKey{}, job.AccountID)
	if partSize <= 0 {
		partSize = 4 << 20
	}
	if partSize > int64(int(^uint(0)>>1)) {
		return result, errors.New("upload part size exceeds platform limit")
	}

	file, manifest, err := c.openUploadManifest(job, int(partSize))
	if err != nil {
		return result, err
	}
	defer file.Close()

	remote, err := c.remoteFile(ctx, accessToken, job.RemotePath)
	if err != nil {
		return result, err
	}
	if remote.Exists {
		if remote.Size != manifest.Size || baiduRemoteDigestConflicts(remote.MD5, manifest.FileMD5) {
			return result, fmt.Errorf("remote file conflict at %s", job.RemotePath)
		}
		result.AlreadyExists = true
		return result, nil
	}

	preparation, err := c.precreate(ctx, accessToken, job.RemotePath, manifest, result.UploadID)
	if err != nil {
		return result, err
	}
	if preparation.UploadID == "" {
		preparation.UploadID = result.UploadID
	}
	result.UploadID = preparation.UploadID
	if preparation.NeededParts == nil {
		preparation.NeededParts = allBaiduPartIndexes(len(manifest.BlockMD5))
	}
	if preparation.UploadID == "" {
		return result, errors.New("baidu precreate returned empty uploadid")
	}
	if len(preparation.NeededParts) == 0 && len(manifest.BlockMD5) > 0 {
		preparation.NeededParts = allBaiduPartIndexes(len(manifest.BlockMD5))
	}
	if err := validateBaiduPartIndexes(preparation.NeededParts, len(manifest.BlockMD5)); err != nil {
		return result, err
	}
	uploadServer := ""
	for _, partNo := range preparation.NeededParts {
		data, err := readBaiduUploadPart(file, int64(partNo)*partSize, int(partSize), manifest.BlockMD5[partNo])
		if err != nil {
			if !strings.Contains(err.Error(), "local upload part digest changed") {
				err = baiduLocalArchiveError("read part", err)
			}
			return result, err
		}
		if c.partStore != nil && job.ID > 0 {
			if err := c.partStore.UpsertPart(ctx, BaiduNetdiskUploadPart{JobID: job.ID, PartNo: partNo, Digest: manifest.BlockMD5[partNo], Size: int64(len(data)), Status: "uploading"}); err != nil {
				return result, err
			}
		}
		if uploadServer == "" {
			uploadServer, err = c.locateUploadServer(ctx, accessToken, preparation.UploadID)
			if err != nil {
				return result, err
			}
		}
		remoteMD5, err := c.uploadPart(ctx, uploadServer, accessToken, job.RemotePath, preparation.UploadID, partNo, data, manifest.BlockMD5[partNo])
		if err != nil {
			if c.partStore != nil && job.ID > 0 {
				_ = c.partStore.UpsertPart(ctx, BaiduNetdiskUploadPart{JobID: job.ID, PartNo: partNo, Digest: manifest.BlockMD5[partNo], Size: int64(len(data)), Status: "failed"})
			}
			return result, err
		}
		if c.partStore != nil && job.ID > 0 {
			if err := c.partStore.UpsertPart(ctx, BaiduNetdiskUploadPart{JobID: job.ID, PartNo: partNo, Digest: manifest.BlockMD5[partNo], Size: int64(len(data)), Status: "uploaded", RemoteBlockID: remoteMD5}); err != nil {
				return result, err
			}
		}
	}
	if err := c.createFile(ctx, accessToken, job.RemotePath, manifest, preparation.UploadID); err != nil {
		return result, err
	}
	verified, err := c.remoteFile(ctx, accessToken, job.RemotePath)
	if err != nil {
		return result, fmt.Errorf("verify remote file: %w", err)
	}
	if !verified.Exists || verified.Size != manifest.Size || baiduRemoteDigestConflicts(verified.MD5, manifest.FileMD5) {
		return result, fmt.Errorf("remote file verification failed at %s", job.RemotePath)
	}
	return result, nil
}

func (c *baiduNetdiskUploadClient) ProbeExisting(ctx context.Context, accessToken string, job BaiduNetdiskUploadJob, partSize int64) (BaiduNetdiskUploadResult, bool, error) {
	result := BaiduNetdiskUploadResult{RemotePath: job.RemotePath, UploadID: strings.TrimSpace(job.UploadID)}
	if c == nil || c.httpClient == nil || strings.TrimSpace(c.baseURL) == "" {
		return result, false, errors.New("baidu upload client is unavailable")
	}
	if strings.TrimSpace(accessToken) == "" {
		return result, false, errors.New("baidu access token is required")
	}
	if partSize <= 0 {
		partSize = 4 << 20
	}
	if partSize > int64(int(^uint(0)>>1)) {
		return result, false, errors.New("upload part size exceeds platform limit")
	}
	ctx = context.WithValue(ctx, baiduUploadAccountContextKey{}, job.AccountID)
	remote, err := c.remoteFile(ctx, accessToken, job.RemotePath)
	if err != nil {
		return result, false, err
	}
	if !remote.Exists {
		return result, false, nil
	}
	if job.Size > 0 && remote.Size != job.Size {
		return result, false, fmt.Errorf("remote file conflict at %s", job.RemotePath)
	}
	file, manifest, err := c.openUploadManifest(job, int(partSize))
	if err != nil {
		return result, false, err
	}
	if err := file.Close(); err != nil {
		return result, false, baiduLocalArchiveError("close", err)
	}
	if remote.Size != manifest.Size || baiduRemoteDigestConflicts(remote.MD5, manifest.FileMD5) {
		return result, false, fmt.Errorf("remote file conflict at %s", job.RemotePath)
	}
	result.AlreadyExists = true
	return result, true, nil
}

func (c *baiduNetdiskUploadClient) openUploadManifest(job BaiduNetdiskUploadJob, partSize int) (*os.File, baiduUploadManifest, error) {
	var (
		file *os.File
		err  error
	)
	if c.archiveStore != nil {
		file, err = c.archiveStore.OpenUploadArchive(job.LocalPath)
	} else {
		file, err = os.Open(job.LocalPath)
	}
	if err != nil {
		return nil, baiduUploadManifest{}, baiduLocalArchiveError("open", err)
	}
	stat, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, baiduUploadManifest{}, baiduLocalArchiveError("stat", err)
	}
	if job.Size > 0 && job.Size != stat.Size() {
		_ = file.Close()
		return nil, baiduUploadManifest{}, errors.New("local upload size changed")
	}
	manifest, err := scanBaiduUploadManifest(file, stat.Size(), partSize)
	if err != nil {
		_ = file.Close()
		return nil, baiduUploadManifest{}, baiduLocalArchiveError("read", err)
	}
	if job.SHA256 != "" && !strings.EqualFold(job.SHA256, manifest.FileSHA256) {
		_ = file.Close()
		return nil, baiduUploadManifest{}, errors.New("local upload digest changed")
	}
	return file, manifest, nil
}

func scanBaiduUploadManifest(file *os.File, size int64, partSize int) (baiduUploadManifest, error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return baiduUploadManifest{}, err
	}
	manifest := baiduUploadManifest{Size: size, BlockMD5: make([]string, 0)}
	fileMD5 := md5.New()
	fileSHA256 := sha256.New()
	buffer := make([]byte, partSize)
	for {
		n, readErr := io.ReadFull(file, buffer)
		if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
			return baiduUploadManifest{}, readErr
		}
		if n > 0 {
			part := buffer[:n]
			digest := md5.Sum(part)
			manifest.BlockMD5 = append(manifest.BlockMD5, hex.EncodeToString(digest[:]))
			if _, err := fileMD5.Write(part); err != nil {
				return baiduUploadManifest{}, err
			}
			if _, err := fileSHA256.Write(part); err != nil {
				return baiduUploadManifest{}, err
			}
		}
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			break
		}
	}
	if len(manifest.BlockMD5) == 0 {
		emptyDigest := md5.Sum(nil)
		manifest.BlockMD5 = []string{hex.EncodeToString(emptyDigest[:])}
	}
	manifest.FileMD5 = hex.EncodeToString(fileMD5.Sum(nil))
	manifest.FileSHA256 = hex.EncodeToString(fileSHA256.Sum(nil))
	return manifest, nil
}

func readBaiduUploadPart(file *os.File, offset int64, partSize int, expectedMD5 string) ([]byte, error) {
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		return nil, err
	}
	data := make([]byte, partSize)
	n, err := io.ReadFull(file, data)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, err
	}
	data = data[:n]
	digest := md5.Sum(data)
	if !strings.EqualFold(expectedMD5, hex.EncodeToString(digest[:])) {
		return nil, errors.New("local upload part digest changed")
	}
	return data, nil
}

func (c *baiduNetdiskUploadClient) precreate(ctx context.Context, token, remote string, manifest baiduUploadManifest, uploadID string) (baiduUploadPreparation, error) {
	form := url.Values{
		"path":       {remote},
		"size":       {strconv.FormatInt(manifest.Size, 10)},
		"isdir":      {"0"},
		"autoinit":   {"1"},
		"block_list": {marshalBaiduJSON(manifest.BlockMD5)},
	}
	if strings.TrimSpace(uploadID) != "" {
		form.Set("uploadid", strings.TrimSpace(uploadID))
	}
	var payload struct {
		Errno     int    `json:"errno"`
		Errmsg    string `json:"errmsg"`
		Error     string `json:"error_msg"`
		UploadID  string `json:"uploadid"`
		BlockList []int  `json:"block_list"`
	}
	if err := c.formJSON(ctx, http.MethodPost, c.xpanURL(), token, "precreate", form, &payload); err != nil {
		return baiduUploadPreparation{}, err
	}
	if payload.Errno != 0 {
		return baiduUploadPreparation{}, fmt.Errorf("baidu precreate error %d: %s", payload.Errno, firstBaiduError(payload.Errmsg, payload.Error))
	}
	needed := payload.BlockList
	if needed == nil {
		needed = allBaiduPartIndexes(len(manifest.BlockMD5))
	}
	return baiduUploadPreparation{UploadID: strings.TrimSpace(payload.UploadID), NeededParts: needed}, nil
}

func (c *baiduNetdiskUploadClient) uploadPart(ctx context.Context, uploadServer, token, remote, uploadID string, partNo int, data []byte, expectedMD5 string) (string, error) {
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	part, err := mw.CreateFormFile("file", filepath.Base(remote))
	if err != nil {
		return "", err
	}
	if _, err := part.Write(data); err != nil {
		return "", err
	}
	if err := mw.Close(); err != nil {
		return "", err
	}
	if err := c.ensureAccountAvailable(ctx); err != nil {
		return "", err
	}
	query := url.Values{"method": {"upload"}, "access_token": {token}, "path": {remote}, "uploadid": {uploadID}, "type": {"tmpfile"}, "partseq": {strconv.Itoa(partNo)}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.uploadURL(uploadServer)+"?"+query.Encode(), &body)
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", baiduTransportError("part upload", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", &baiduUploadHTTPError{StatusCode: resp.StatusCode, Operation: "part upload"}
	}
	var payload struct {
		Errno int    `json:"errno"`
		Error string `json:"error_msg"`
		MD5   string `json:"md5"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&payload); err != nil {
		return "", err
	}
	if payload.Errno != 0 {
		return "", fmt.Errorf("baidu part upload error %d: %s", payload.Errno, payload.Error)
	}
	remoteMD5 := strings.TrimSpace(payload.MD5)
	if remoteMD5 == "" || !strings.EqualFold(remoteMD5, expectedMD5) {
		return "", fmt.Errorf("baidu part md5 mismatch: local=%s remote=%s", expectedMD5, remoteMD5)
	}
	return remoteMD5, nil
}

func (c *baiduNetdiskUploadClient) createFile(ctx context.Context, token, remote string, manifest baiduUploadManifest, uploadID string) error {
	form := url.Values{
		"path":       {remote},
		"size":       {strconv.FormatInt(manifest.Size, 10)},
		"isdir":      {"0"},
		"autoinit":   {"1"},
		"uploadid":   {uploadID},
		"block_list": {marshalBaiduJSON(manifest.BlockMD5)},
	}
	var payload struct {
		Errno  int    `json:"errno"`
		Errmsg string `json:"errmsg"`
		Error  string `json:"error_msg"`
	}
	if err := c.formJSON(ctx, http.MethodPost, c.xpanURL(), token, "create", form, &payload); err != nil {
		return err
	}
	if payload.Errno != 0 {
		return fmt.Errorf("baidu create file error %d: %s", payload.Errno, firstBaiduError(payload.Errmsg, payload.Error))
	}
	return nil
}

func (c *baiduNetdiskUploadClient) remoteFile(ctx context.Context, token, remote string) (baiduRemoteFile, error) {
	const pageSize = 1000
	dir := path.Dir(remote)
	for start := 0; start < 100*pageSize; start += pageSize {
		form := url.Values{"dir": {dir}, "order": {"name"}, "desc": {"0"}, "start": {strconv.Itoa(start)}, "limit": {strconv.Itoa(pageSize)}, "web": {"0"}}
		var payload struct {
			Errno  int    `json:"errno"`
			Errmsg string `json:"errmsg"`
			Error  string `json:"error_msg"`
			List   []struct {
				Path           string `json:"path"`
				ServerFilename string `json:"server_filename"`
				Size           int64  `json:"size"`
				MD5            string `json:"md5"`
			} `json:"list"`
		}
		if err := c.formJSON(ctx, http.MethodGet, c.xpanURL(), token, "list", form, &payload); err != nil {
			return baiduRemoteFile{}, err
		}
		if payload.Errno != 0 {
			if payload.Errno == -9 || payload.Errno == -8 {
				return baiduRemoteFile{}, nil
			}
			return baiduRemoteFile{}, fmt.Errorf("baidu remote list error %d: %s", payload.Errno, firstBaiduError(payload.Errmsg, payload.Error))
		}
		for _, item := range payload.List {
			if item.Path == remote {
				return baiduRemoteFile{Exists: true, Size: item.Size, MD5: normalizeBaiduRemoteMD5(item.MD5)}, nil
			}
		}
		if len(payload.List) < pageSize {
			return baiduRemoteFile{}, nil
		}
	}
	return baiduRemoteFile{}, fmt.Errorf("baidu remote list exceeded verification limit for %s", dir)
}

func normalizeBaiduRemoteMD5(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	if len(value) != md5.Size*2 {
		return ""
	}
	if _, err := hex.DecodeString(value); err != nil {
		return ""
	}
	return value
}

func baiduRemoteDigestConflicts(remoteMD5, localMD5 string) bool {
	return remoteMD5 != "" && !strings.EqualFold(remoteMD5, localMD5)
}

type baiduUploadServerList []string

func (s *baiduUploadServerList) UnmarshalJSON(data []byte) error {
	var stringsOnly []string
	if err := json.Unmarshal(data, &stringsOnly); err == nil {
		*s = stringsOnly
		return nil
	}
	var objects []struct {
		Server string `json:"server"`
	}
	if err := json.Unmarshal(data, &objects); err != nil {
		return err
	}
	result := make([]string, 0, len(objects))
	for _, object := range objects {
		if strings.TrimSpace(object.Server) != "" {
			result = append(result, object.Server)
		}
	}
	*s = result
	return nil
}

func (c *baiduNetdiskUploadClient) locateUploadServer(ctx context.Context, token, uploadID string) (string, error) {
	now := c.currentTime()
	cacheKey := baiduLocateCacheKey(token, uploadID)
	c.locateMu.Lock()
	if cached, ok := c.locateCache[cacheKey]; ok && now.Before(cached.ExpiresAt) {
		c.locateMu.Unlock()
		return cached.BaseURL, nil
	}
	c.locateMu.Unlock()
	if err := c.ensureAccountAvailable(ctx); err != nil {
		return "", err
	}

	query := url.Values{
		"method":         {"locateupload"},
		"access_token":   {token},
		"appid":          {"250528"},
		"upload_version": {"2.0"},
		"uploadid":       {uploadID},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.locateURL()+"?"+query.Encode(), nil)
	if err != nil {
		return "", err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", baiduTransportError("locateupload", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", &baiduUploadHTTPError{StatusCode: resp.StatusCode, Operation: "locateupload"}
	}
	var payload struct {
		Errno   int                   `json:"errno"`
		Errmsg  string                `json:"errmsg"`
		Error   string                `json:"error_msg"`
		Expire  int64                 `json:"expire"`
		Servers baiduUploadServerList `json:"servers"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&payload); err != nil {
		return "", err
	}
	if payload.Errno != 0 {
		return "", &baiduUploadAPIError{Errno: payload.Errno, Msg: firstBaiduError(payload.Errmsg, payload.Error)}
	}
	if len(payload.Servers) == 0 {
		return "", errors.New("baidu locateupload returned no upload server")
	}
	server, err := normalizeBaiduUploadServer(payload.Servers[0])
	if err != nil {
		return "", err
	}
	expiresAt := now.Add(5 * time.Minute)
	if payload.Expire > now.Unix() {
		expiresAt = time.Unix(payload.Expire, 0)
	} else if payload.Expire > 0 {
		expiresAt = now.Add(time.Duration(payload.Expire) * time.Second)
	}
	c.locateMu.Lock()
	if c.locateCache == nil {
		c.locateCache = make(map[string]baiduLocatedUploadServer)
	}
	c.locateCache[cacheKey] = baiduLocatedUploadServer{BaseURL: server, ExpiresAt: expiresAt}
	c.locateMu.Unlock()
	return server, nil
}

func baiduLocateCacheKey(token, uploadID string) string {
	digest := sha256.Sum256([]byte(token + "\x00" + uploadID))
	return hex.EncodeToString(digest[:])
}

func normalizeBaiduUploadServer(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", errors.New("baidu locateupload returned empty upload server")
	}
	if !strings.Contains(value, "://") {
		value = "https://" + value
	}
	parsed, err := url.Parse(value)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return "", errors.New("baidu locateupload returned invalid upload server")
	}
	parsed.Path = ""
	parsed.RawPath = ""
	parsed.RawQuery = ""
	parsed.Fragment = ""
	return strings.TrimRight(parsed.String(), "/"), nil
}

func (c *baiduNetdiskUploadClient) currentTime() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

type baiduUploadAPIError struct {
	Errno int
	Msg   string
}

type baiduUploadHTTPError struct {
	StatusCode int
	Operation  string
}

func (e *baiduUploadHTTPError) Error() string {
	return fmt.Sprintf("baidu %s status %d", e.Operation, e.StatusCode)
}

func (e *baiduUploadAPIError) Error() string {
	return fmt.Sprintf("baidu api error %d: %s", e.Errno, e.Msg)
}

func (c *baiduNetdiskUploadClient) formJSON(ctx context.Context, method, endpoint, token, apiMethod string, form url.Values, out any) error {
	if err := c.ensureAccountAvailable(ctx); err != nil {
		return err
	}
	query := url.Values{"method": {apiMethod}, "access_token": {token}}
	if method == http.MethodGet {
		for key, values := range form {
			for _, value := range values {
				query.Add(key, value)
			}
		}
	}
	target := endpoint + "?" + query.Encode()
	var body io.Reader
	if method == http.MethodPost {
		body = strings.NewReader(form.Encode())
	}
	req, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return err
	}
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return baiduTransportError("request", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &baiduUploadHTTPError{StatusCode: resp.StatusCode, Operation: "request"}
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out); err != nil {
		return err
	}
	return nil
}

func (c *baiduNetdiskUploadClient) ensureAccountAvailable(ctx context.Context) error {
	if c == nil || c.accountStore == nil {
		return nil
	}
	accountID, _ := ctx.Value(baiduUploadAccountContextKey{}).(int64)
	if accountID <= 0 {
		return ErrBaiduNetdiskAccountUnavailable
	}
	account, err := c.accountStore.Get(ctx, accountID)
	if err != nil {
		return fmt.Errorf("%w: account lookup failed", ErrBaiduNetdiskAccountUnavailable)
	}
	if !account.Enabled || account.Status != BaiduNetdiskStatusAuthorized {
		return ErrBaiduNetdiskAccountUnavailable
	}
	return nil
}

func baiduTransportError(operation string, err error) error {
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return fmt.Errorf("baidu %s transport failed", operation)
}

func baiduLocalArchiveError(operation string, err error) error {
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	if strings.TrimSpace(operation) == "" {
		operation = "access"
	}
	return fmt.Errorf("local upload archive %s failed", operation)
}

func (c *baiduNetdiskUploadClient) xpanURL() string {
	return strings.TrimRight(c.baseURL, "/") + "/rest/2.0/xpan/file"
}

func (c *baiduNetdiskUploadClient) locateURL() string {
	base := c.uploadBaseURL
	if strings.TrimSpace(base) == "" {
		base = c.baseURL
	}
	return strings.TrimRight(base, "/") + "/rest/2.0/pcs/file"
}

func (c *baiduNetdiskUploadClient) uploadURL(base string) string {
	return strings.TrimRight(base, "/") + "/rest/2.0/pcs/superfile2"
}

func allBaiduPartIndexes(count int) []int {
	result := make([]int, count)
	for i := range result {
		result[i] = i
	}
	return result
}

func validateBaiduPartIndexes(indexes []int, count int) error {
	seen := make(map[int]struct{}, len(indexes))
	for _, index := range indexes {
		if index < 0 || index >= count {
			return fmt.Errorf("baidu precreate returned invalid block index %d", index)
		}
		if _, exists := seen[index]; exists {
			return fmt.Errorf("baidu precreate returned duplicate block index %d", index)
		}
		seen[index] = struct{}{}
	}
	return nil
}

func firstBaiduError(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func marshalBaiduJSON(value any) string {
	raw, _ := json.Marshal(value)
	return string(raw)
}
