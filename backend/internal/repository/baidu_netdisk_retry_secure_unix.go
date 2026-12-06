//go:build linux || darwin

package repository

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

const baiduRetryQuarantineFileName = "archive"

func renameBaiduRetryFileAt(oldDirFD int, oldName string, newDirFD int, newName string) error {
	return unix.Renameat(oldDirFD, oldName, newDirFD, newName)
}

func removeBaiduRetryFileAt(dirFD int, name string) error {
	return unix.Unlinkat(dirFD, name, 0)
}

func removeBaiduRetryCorruptArchive(target baiduRetryArchiveTarget, inspection baiduRetryArchiveInspection, renameFileAt baiduRetryRenameAtFunc, removeFileAt baiduRetryRemoveAtFunc) error {
	if inspection.State != baiduRetryArchiveCorrupt || inspection.Info == nil || !inspection.Info.Mode().IsRegular() {
		return errors.New("upload archive is not a removable corrupt file")
	}
	if renameFileAt == nil || removeFileAt == nil {
		return errors.New("upload archive file operations are unavailable")
	}
	parentRelative, fileName, err := splitBaiduRetryArchiveTarget(target.RelativePath)
	if err != nil {
		return err
	}
	rootFD, err := openBaiduRetryDirectory(target.RootPath)
	if err != nil {
		return fmt.Errorf("open trusted upload root: %w", err)
	}
	defer unix.Close(rootFD)
	parentFD, err := openBaiduRetryRelativeDirectory(rootFD, parentRelative)
	if err != nil {
		return fmt.Errorf("open upload archive parent under trusted upload root: %w", err)
	}
	defer unix.Close(parentFD)
	quarantineName, quarantineFD, err := createBaiduRetryQuarantineDirectory(parentFD)
	if err != nil {
		return fmt.Errorf("create upload archive quarantine under trusted upload root: %w", err)
	}
	defer unix.Close(quarantineFD)
	defer func() { _ = unix.Unlinkat(parentFD, quarantineName, unix.AT_REMOVEDIR) }()
	if err := verifyBaiduRetryDirectoryAttachment(target.RootPath, rootFD, parentRelative, parentFD, quarantineName, quarantineFD); err != nil {
		return err
	}
	if err := renameFileAt(parentFD, fileName, quarantineFD, baiduRetryQuarantineFileName); errors.Is(err, unix.ENOENT) {
		return nil
	} else if err != nil {
		return fmt.Errorf("quarantine upload archive: %w", err)
	}
	quarantinedInfo, err := statBaiduRetryFileAt(quarantineFD, baiduRetryQuarantineFileName)
	if err != nil {
		return fmt.Errorf("inspect quarantined upload archive: %w", err)
	}
	if !quarantinedInfo.Mode().IsRegular() || !os.SameFile(inspection.Info, quarantinedInfo) {
		restoreErr := restoreBaiduRetryQuarantinedFile(quarantineFD, parentFD, fileName, quarantinedInfo)
		changedErr := errors.New("upload archive changed before removal")
		if restoreErr != nil {
			return errors.Join(changedErr, restoreErr)
		}
		return changedErr
	}
	if err := verifyBaiduRetryDirectoryAttachment(target.RootPath, rootFD, parentRelative, parentFD, quarantineName, quarantineFD); err != nil {
		restoreErr := restoreBaiduRetryQuarantinedFile(quarantineFD, parentFD, fileName, quarantinedInfo)
		if restoreErr != nil {
			return errors.Join(err, restoreErr)
		}
		return err
	}
	if err := removeFileAt(quarantineFD, baiduRetryQuarantineFileName); err != nil {
		restoreErr := restoreBaiduRetryQuarantinedFile(quarantineFD, parentFD, fileName, quarantinedInfo)
		if restoreErr != nil {
			return errors.Join(err, restoreErr)
		}
		return err
	}
	currentInfo, err := statBaiduRetryFileAt(quarantineFD, baiduRetryQuarantineFileName)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("verify quarantined upload archive removal: %w", err)
	}
	if !currentInfo.Mode().IsRegular() || !os.SameFile(quarantinedInfo, currentInfo) {
		return errors.New("upload archive quarantine changed during removal")
	}
	restoreErr := restoreBaiduRetryQuarantinedFile(quarantineFD, parentFD, fileName, currentInfo)
	notRemovedErr := errors.New("upload archive remover left quarantined file in place")
	if restoreErr != nil {
		return errors.Join(notRemovedErr, restoreErr)
	}
	return notRemovedErr
}

func splitBaiduRetryArchiveTarget(relativePath string) (string, string, error) {
	relativePath = filepath.Clean(relativePath)
	if !isStrictlyWithinBaiduRetryRoot(relativePath) {
		return "", "", errors.New("upload archive is outside trusted upload root")
	}
	parent, name := filepath.Split(relativePath)
	parent = filepath.Clean(parent)
	if name == "" || name == "." || name == ".." || strings.ContainsRune(name, filepath.Separator) {
		return "", "", errors.New("upload archive name is invalid")
	}
	if parent != "." && !isStrictlyWithinBaiduRetryRoot(parent) {
		return "", "", errors.New("upload archive parent is outside trusted upload root")
	}
	return parent, name, nil
}

func openBaiduRetryDirectory(path string) (int, error) {
	return unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
}

func openBaiduRetryArchive(target baiduRetryArchiveTarget) (*os.File, error) {
	parentRelative, fileName, err := splitBaiduRetryArchiveTarget(target.RelativePath)
	if err != nil {
		return nil, err
	}
	rootFD, err := openBaiduRetryDirectory(target.RootPath)
	if err != nil {
		return nil, fmt.Errorf("open trusted upload root: %w", err)
	}
	defer unix.Close(rootFD)
	parentFD, err := openBaiduRetryRelativeDirectory(rootFD, parentRelative)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil, os.ErrNotExist
		}
		return nil, fmt.Errorf("open upload archive parent under trusted upload root: %w", err)
	}
	defer unix.Close(parentFD)
	fd, err := unix.Openat(parentFD, fileName, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil, os.ErrNotExist
		}
		return nil, fmt.Errorf("open upload archive under trusted upload root: %w", err)
	}
	file := os.NewFile(uintptr(fd), fileName)
	if file == nil {
		unix.Close(fd)
		return nil, errors.New("wrap upload archive descriptor")
	}
	if err := verifyBaiduRetryParentAttachment(target.RootPath, rootFD, parentRelative, parentFD); err != nil {
		_ = file.Close()
		return nil, err
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = file.Close()
		return nil, errors.Join(err, errors.New("upload archive path is not a regular file"))
	}
	return file, nil
}

func openBaiduRetryRelativeDirectory(rootFD int, relativePath string) (int, error) {
	currentFD, err := unix.Openat(rootFD, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, err
	}
	if relativePath == "." {
		return currentFD, nil
	}
	for _, component := range strings.Split(relativePath, string(filepath.Separator)) {
		if component == "" || component == "." || component == ".." {
			unix.Close(currentFD)
			return -1, errors.New("upload archive parent is outside trusted upload root")
		}
		nextFD, openErr := unix.Openat(currentFD, component, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		unix.Close(currentFD)
		if openErr != nil {
			return -1, openErr
		}
		currentFD = nextFD
	}
	return currentFD, nil
}

func createBaiduRetryQuarantineDirectory(parentFD int) (string, int, error) {
	for attempt := 0; attempt < 100; attempt++ {
		var random [12]byte
		if _, err := rand.Read(random[:]); err != nil {
			return "", -1, err
		}
		name := ".sub2api-retry-quarantine-" + hex.EncodeToString(random[:])
		if err := unix.Mkdirat(parentFD, name, 0o700); errors.Is(err, unix.EEXIST) {
			continue
		} else if err != nil {
			return "", -1, err
		}
		fd, err := unix.Openat(parentFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			_ = unix.Unlinkat(parentFD, name, unix.AT_REMOVEDIR)
			return "", -1, err
		}
		return name, fd, nil
	}
	return "", -1, errors.New("allocate unique upload archive quarantine")
}

func verifyBaiduRetryDirectoryAttachment(rootPath string, rootFD int, parentRelative string, parentFD int, quarantineName string, quarantineFD int) error {
	if err := verifyBaiduRetryParentAttachment(rootPath, rootFD, parentRelative, parentFD); err != nil {
		return err
	}
	freshRootFD, err := openBaiduRetryDirectory(rootPath)
	if err != nil {
		return fmt.Errorf("trusted upload root changed during archive removal: %w", err)
	}
	defer unix.Close(freshRootFD)
	freshParentFD, err := openBaiduRetryRelativeDirectory(freshRootFD, parentRelative)
	if err != nil {
		return fmt.Errorf("upload archive parent left trusted upload root: %w", err)
	}
	defer unix.Close(freshParentFD)
	freshQuarantineFD, err := unix.Openat(freshParentFD, quarantineName, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("upload archive quarantine left trusted upload root: %w", err)
	}
	defer unix.Close(freshQuarantineFD)
	if same, err := sameBaiduRetryDirectory(freshQuarantineFD, quarantineFD); err != nil {
		return fmt.Errorf("verify upload archive quarantine identity: %w", err)
	} else if !same {
		return errors.New("upload archive quarantine left trusted upload root")
	}
	return nil
}

func verifyBaiduRetryParentAttachment(rootPath string, rootFD int, parentRelative string, parentFD int) error {
	freshRootFD, err := openBaiduRetryDirectory(rootPath)
	if err != nil {
		return fmt.Errorf("trusted upload root changed during archive removal: %w", err)
	}
	defer unix.Close(freshRootFD)
	if same, err := sameBaiduRetryDirectory(freshRootFD, rootFD); err != nil {
		return fmt.Errorf("verify trusted upload root identity: %w", err)
	} else if !same {
		return errors.New("trusted upload root changed during archive removal")
	}
	freshParentFD, err := openBaiduRetryRelativeDirectory(freshRootFD, parentRelative)
	if err != nil {
		return fmt.Errorf("upload archive parent left trusted upload root: %w", err)
	}
	defer unix.Close(freshParentFD)
	if same, err := sameBaiduRetryDirectory(freshParentFD, parentFD); err != nil {
		return fmt.Errorf("verify upload archive parent identity: %w", err)
	} else if !same {
		return errors.New("upload archive parent left trusted upload root")
	}
	return nil
}

func sameBaiduRetryDirectory(leftFD, rightFD int) (bool, error) {
	var left, right unix.Stat_t
	if err := unix.Fstat(leftFD, &left); err != nil {
		return false, err
	}
	if err := unix.Fstat(rightFD, &right); err != nil {
		return false, err
	}
	return left.Dev == right.Dev && left.Ino == right.Ino, nil
}

func statBaiduRetryFileAt(dirFD int, name string) (os.FileInfo, error) {
	fd, err := unix.Openat(dirFD, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil, os.ErrNotExist
		}
		return nil, err
	}
	file := os.NewFile(uintptr(fd), name)
	if file == nil {
		unix.Close(fd)
		return nil, errors.New("wrap quarantined upload archive descriptor")
	}
	defer file.Close()
	return file.Stat()
}

func restoreBaiduRetryQuarantinedFile(quarantineFD, parentFD int, fileName string, quarantinedInfo os.FileInfo) error {
	if quarantinedInfo == nil || !quarantinedInfo.Mode().IsRegular() {
		return errors.New("quarantined upload archive retained")
	}
	if err := renameBaiduRetryFileAtNoReplace(quarantineFD, baiduRetryQuarantineFileName, parentFD, fileName); err != nil {
		return fmt.Errorf("restore quarantined upload archive without replacement: %w", err)
	}
	return nil
}
