//go:build linux

package requestaudit

import (
	"errors"

	"golang.org/x/sys/unix"
)

func renameSpoolNoReplace(oldPath, newPath string) error {
	return renameSpoolNoReplaceUsing(
		oldPath,
		newPath,
		func(oldPath, newPath string) error {
			return unix.Renameat2(unix.AT_FDCWD, oldPath, unix.AT_FDCWD, newPath, unix.RENAME_NOREPLACE)
		},
		renameSpoolNoReplaceByLink,
		func(err error) bool {
			return errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EOPNOTSUPP)
		},
	)
}
