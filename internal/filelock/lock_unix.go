//go:build !windows

// Package filelock holds advisory file locks that the operating system releases when the process ends, so a lock file
// left behind by a killed process never has to be removed by hand.
package filelock

import (
	"errors"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// TryLock takes an exclusive lock on file without waiting; it lasts until the file is closed.
func TryLock(file *os.File) error { return unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB) }

// ConnRefused reports a connection nobody accepts: the socket file exists but no process listens on it.
func ConnRefused(err error) bool { return errors.Is(err, syscall.ECONNREFUSED) }
