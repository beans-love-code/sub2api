package requestaudit

import (
	"errors"
	"io/fs"
	"os"
)

func renameSpoolNoReplaceUsing(
	oldPath, newPath string,
	primary func(string, string) error,
	fallback func(string, string) error,
	shouldFallback func(error) bool,
) error {
	err := primary(oldPath, newPath)
	if err == nil || !shouldFallback(err) {
		return err
	}
	return fallback(oldPath, newPath)
}

func renameSpoolNoReplaceByLink(oldPath, newPath string) error {
	if err := os.Link(oldPath, newPath); err == nil {
		// A crash between Link and Remove can leave two names for one inode.
		// Recovery recognizes that case with os.SameFile and removes only the
		// lower-priority name on its next pass.
		return os.Remove(oldPath)
	} else if !errors.Is(err, fs.ErrExist) {
		return err
	}

	oldInfo, oldErr := os.Lstat(oldPath)
	newInfo, newErr := os.Lstat(newPath)
	if oldErr == nil && newErr == nil && os.SameFile(oldInfo, newInfo) {
		return os.Remove(oldPath)
	}
	return fs.ErrExist
}
