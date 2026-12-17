//go:build unix

package store

import (
	"errors"
	"os"
	"syscall"
)

// tryLock attempts a non-blocking exclusive flock on f. It reports
// (false, nil) if another process holds the lock.
func tryLock(f *os.File) (bool, error) {
	err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return false, nil
	}
	return false, err
}
