//go:build windows

// Package filelock holds advisory file locks that the operating system releases when the process ends, so a lock file
// left behind by a killed process never has to be removed by hand.
package filelock

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

// TryLock takes an exclusive lock on file without waiting; it lasts until the file is closed. The locked byte lies far
// beyond the content, which other processes can still read.
func TryLock(file *os.File) error {
	return windows.LockFileEx(windows.Handle(file.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0,
		&windows.Overlapped{Offset: 0x7fffffff})
}

// ConnRefused reports a connection nobody accepts: the socket file exists but no process listens on it.
func ConnRefused(err error) bool { return errors.Is(err, windows.WSAECONNREFUSED) }
