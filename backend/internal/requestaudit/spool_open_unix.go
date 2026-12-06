//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris

package requestaudit

import (
	"errors"
	"fmt"
	"io/fs"
	"os"

	"golang.org/x/sys/unix"
)

func openSpoolFile(path string, flag int, perm fs.FileMode) (spoolFile, error) {
	file, err := os.OpenFile(path, flag|unix.O_NOFOLLOW, perm)
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return nil, errors.Join(ErrUnsafeFilePath, fmt.Errorf("refuse symlinked request audit spool: %w", err))
		}
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	if !info.Mode().IsRegular() {
		return nil, errors.Join(ErrUnsafeFilePath, file.Close())
	}
	return file, nil
}
