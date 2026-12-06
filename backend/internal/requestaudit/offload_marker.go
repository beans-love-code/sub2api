package requestaudit

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
)

// A marker hands a sealed spool to the remote finalizer. The producer writes it
// before moving the spool to its outbox, with the spool inode locked throughout.
const offloadMarkerSuffix = ".offloaded"
const maxOffloadMarkerBytes = 4096

var errSpoolOffloaded = errors.New("request audit spool is owned by remote finalizer")

type spoolOffloadMarker struct {
	Version     int    `json:"version"`
	ClaimID     string `json:"claim_id"`
	SpoolKey    string `json:"spool_key"`
	InputSHA256 string `json:"input_sha256"`
	InputSize   int64  `json:"input_size"`
}

func checkSpoolOffloadMarker(spoolPath string, spool recoveryFile, info fs.FileInfo) (resultErr error) {
	if filepath.Ext(spoolPath) != ".ready" {
		return nil
	}
	markerPath := spoolBase(spoolPath) + offloadMarkerSuffix
	marker, err := openRecoveryFile(markerPath, os.O_RDONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open request audit offload marker: %w", err)
	}
	defer func() {
		if err := marker.Close(); err != nil {
			resultErr = fmt.Errorf("close request audit offload marker: %w", err)
		}
	}()
	if err := verifyOpenedSpoolPath(marker, markerPath, os.Lstat); err != nil {
		return fmt.Errorf("verify request audit offload marker: %w", err)
	}

	body, err := io.ReadAll(io.LimitReader(marker, maxOffloadMarkerBytes+1))
	if err != nil {
		return fmt.Errorf("read request audit offload marker: %w", err)
	}
	if len(body) > maxOffloadMarkerBytes {
		return errors.New("request audit offload marker is too large")
	}
	var claim spoolOffloadMarker
	if err := json.Unmarshal(body, &claim); err != nil {
		return fmt.Errorf("read request audit offload marker: %w", err)
	}
	root, relative, ok := strings.Cut(claim.SpoolKey, ":")
	if claim.Version != 1 || !isOffloadSHA256(claim.ClaimID) ||
		!isOffloadSHA256(claim.InputSHA256) || claim.InputSize <= 0 ||
		!ok || root == "" || !fs.ValidPath(relative) || path.Base(relative) != filepath.Base(spoolPath) {
		return errors.New("invalid request audit offload marker")
	}

	if spool != nil {
		if info.Size() != claim.InputSize {
			return errors.New("request audit spool size differs from offload marker")
		}
		digest := sha256.New()
		if _, err := io.Copy(digest, spool); err != nil {
			return fmt.Errorf("hash request audit spool for offload marker: %w", err)
		}
		if hex.EncodeToString(digest.Sum(nil)) != claim.InputSHA256 {
			return errors.New("request audit spool hash differs from offload marker")
		}
	}
	return errSpoolOffloaded
}

func isOffloadSHA256(value string) bool {
	if len(value) != sha256.Size*2 || value != strings.ToLower(value) {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}
