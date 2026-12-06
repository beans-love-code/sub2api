//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris

package requestaudit

import (
	"errors"
	"fmt"
	"sync"

	"golang.org/x/sys/unix"
)

type unixSpoolFileLock struct {
	mu       sync.Mutex
	fd       int
	released bool
}

func tryLockSpoolFile(file spoolFile) (spoolFileLock, bool, error) {
	if file == nil {
		return nil, false, errors.New("request audit spool file is nil")
	}
	fd := int(file.Fd())
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return nil, true, nil
		}
		return nil, false, fmt.Errorf("lock request audit spool file: %w", err)
	}
	return &unixSpoolFileLock{fd: fd}, false, nil
}

func (l *unixSpoolFileLock) Unlock() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return nil
	}
	if err := unix.Flock(l.fd, unix.LOCK_UN); err != nil {
		return fmt.Errorf("unlock request audit spool file: %w", err)
	}
	l.released = true
	return nil
}
