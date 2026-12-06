//go:build darwin

package repository

import "golang.org/x/sys/unix"

func renameBaiduRetryFileAtNoReplace(oldDirFD int, oldName string, newDirFD int, newName string) error {
	return unix.RenameatxNp(oldDirFD, oldName, newDirFD, newName, unix.RENAME_EXCL)
}
