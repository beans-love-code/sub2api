//go:build windows

package requestaudit

import (
	"fmt"

	"golang.org/x/sys/windows"
)

func renameSpoolNoReplace(oldPath, newPath string) error {
	oldPathPointer, err := windows.UTF16PtrFromString(oldPath)
	if err != nil {
		return fmt.Errorf("encode source request audit spool path: %w", err)
	}
	newPathPointer, err := windows.UTF16PtrFromString(newPath)
	if err != nil {
		return fmt.Errorf("encode target request audit spool path: %w", err)
	}
	return windows.MoveFileEx(oldPathPointer, newPathPointer, windows.MOVEFILE_WRITE_THROUGH)
}
