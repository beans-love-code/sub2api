//go:build windows

package requestaudit

import (
	"errors"
	"fmt"
	"sync"

	"golang.org/x/sys/windows"
)

type windowsSpoolFileLock struct {
	mu         sync.Mutex
	handle     windows.Handle
	overlapped windows.Overlapped
	released   bool
}

func tryLockSpoolFile(file spoolFile) (spoolFileLock, bool, error) {
	if file == nil {
		return nil, false, errors.New("request audit spool file is nil")
	}
	lock := &windowsSpoolFileLock{handle: windows.Handle(file.Fd())}
	err := windows.LockFileEx(
		lock.handle,
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0,
		1,
		0,
		&lock.overlapped,
	)
	if err != nil {
		if errors.Is(err, windows.ERROR_LOCK_VIOLATION) || errors.Is(err, windows.ERROR_SHARING_VIOLATION) {
			return nil, true, nil
		}
		return nil, false, fmt.Errorf("lock request audit spool file: %w", err)
	}
	return lock, false, nil
}

func (l *windowsSpoolFileLock) Unlock() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return nil
	}
	if err := windows.UnlockFileEx(l.handle, 0, 1, 0, &l.overlapped); err != nil {
		return fmt.Errorf("unlock request audit spool file: %w", err)
	}
	l.released = true
	return nil
}
