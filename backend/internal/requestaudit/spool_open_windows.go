//go:build windows

package requestaudit

import (
	"errors"
	"io/fs"
	"os"

	"golang.org/x/sys/windows"
)

type windowsSpoolOpenOptions struct {
	access              uint32
	shareMode           uint32
	creationDisposition uint32
	flagsAndAttributes  uint32
}

func openSpoolFile(path string, flag int, perm fs.FileMode) (spoolFile, error) {
	if path == "" {
		return nil, &os.PathError{Op: "open", Path: path, Err: windows.ERROR_FILE_NOT_FOUND}
	}
	pathPointer, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	options := windowsSpoolOpenOptionsFor(flag, perm)
	handle, err := windows.CreateFile(
		pathPointer,
		options.access,
		options.shareMode,
		nil,
		options.creationDisposition,
		options.flagsAndAttributes,
		0,
	)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &info); err != nil {
		closeErr := windows.CloseHandle(handle)
		return nil, &os.PathError{Op: "open", Path: path, Err: errors.Join(err, closeErr)}
	}
	if info.FileAttributes&(windows.FILE_ATTRIBUTE_REPARSE_POINT|windows.FILE_ATTRIBUTE_DIRECTORY) != 0 {
		closeErr := windows.CloseHandle(handle)
		return nil, &os.PathError{Op: "open", Path: path, Err: errors.Join(ErrUnsafeFilePath, closeErr)}
	}
	file := os.NewFile(uintptr(handle), path)
	if file == nil {
		closeErr := windows.CloseHandle(handle)
		return nil, &os.PathError{
			Op:   "open",
			Path: path,
			Err:  errors.Join(errors.New("create request audit spool file wrapper"), closeErr),
		}
	}
	return file, nil
}

func windowsSpoolOpenOptionsFor(flag int, perm fs.FileMode) windowsSpoolOpenOptions {
	var access uint32
	switch flag & (os.O_RDONLY | os.O_WRONLY | os.O_RDWR) {
	case os.O_RDONLY:
		access = windows.GENERIC_READ
	case os.O_WRONLY:
		access = windows.GENERIC_WRITE
	case os.O_RDWR:
		access = windows.GENERIC_READ | windows.GENERIC_WRITE
	}
	if flag&os.O_CREATE != 0 {
		access |= windows.GENERIC_WRITE
	}
	if flag&os.O_APPEND != 0 {
		access &^= windows.GENERIC_WRITE
		access |= windows.FILE_APPEND_DATA
	}

	creationDisposition := uint32(windows.OPEN_EXISTING)
	switch {
	case flag&(os.O_CREATE|os.O_EXCL) == os.O_CREATE|os.O_EXCL:
		creationDisposition = windows.CREATE_NEW
	case flag&(os.O_CREATE|os.O_TRUNC) == os.O_CREATE|os.O_TRUNC:
		creationDisposition = windows.CREATE_ALWAYS
	case flag&os.O_CREATE != 0:
		creationDisposition = windows.OPEN_ALWAYS
	case flag&os.O_TRUNC != 0:
		creationDisposition = windows.TRUNCATE_EXISTING
	}

	flagsAndAttributes := uint32(windows.FILE_ATTRIBUTE_NORMAL)
	if perm.Perm()&0o200 == 0 {
		flagsAndAttributes = windows.FILE_ATTRIBUTE_READONLY
	}
	if flag&os.O_SYNC != 0 {
		flagsAndAttributes |= windows.FILE_FLAG_WRITE_THROUGH
	}
	flagsAndAttributes |= windows.FILE_FLAG_OPEN_REPARSE_POINT

	return windowsSpoolOpenOptions{
		access:              access,
		shareMode:           windows.FILE_SHARE_READ | windows.FILE_SHARE_WRITE | windows.FILE_SHARE_DELETE,
		creationDisposition: creationDisposition,
		flagsAndAttributes:  flagsAndAttributes,
	}
}
