//go:build !linux && !darwin

package repository

import (
	"errors"
	"os"
	"path/filepath"
)

var errBaiduRetrySecureRemovalUnsupported = errors.New("secure corrupt upload archive removal is unsupported on this platform")

func renameBaiduRetryFileAt(int, string, int, string) error {
	return errBaiduRetrySecureRemovalUnsupported
}

func removeBaiduRetryFileAt(int, string) error {
	return errBaiduRetrySecureRemovalUnsupported
}

func removeBaiduRetryCorruptArchive(baiduRetryArchiveTarget, baiduRetryArchiveInspection, baiduRetryRenameAtFunc, baiduRetryRemoveAtFunc) error {
	return errBaiduRetrySecureRemovalUnsupported
}

func openBaiduRetryArchive(target baiduRetryArchiveTarget) (*os.File, error) {
	return os.Open(filepath.Join(target.RootPath, target.RelativePath))
}
