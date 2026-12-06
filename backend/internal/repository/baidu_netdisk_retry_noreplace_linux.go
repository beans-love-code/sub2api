//go:build linux

package repository

import (
	"errors"

	"golang.org/x/sys/unix"
)

func renameBaiduRetryFileAtNoReplace(oldDirFD int, oldName string, newDirFD int, newName string) error {
	err := unix.Renameat2(oldDirFD, oldName, newDirFD, newName, unix.RENAME_NOREPLACE)
	if !errors.Is(err, unix.ENOSYS) && !errors.Is(err, unix.EINVAL) && !errors.Is(err, unix.EOPNOTSUPP) {
		return err
	}
	if err := unix.Linkat(oldDirFD, oldName, newDirFD, newName, 0); err != nil {
		return err
	}
	return unix.Unlinkat(oldDirFD, oldName, 0)
}
