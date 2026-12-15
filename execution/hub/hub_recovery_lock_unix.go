//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package hub

import (
	"os"

	"golang.org/x/sys/unix"
)

// lockHubRecoveryFile blocks until the exclusive lock of the registry lock file is held.
func lockHubRecoveryFile(file *os.File) error { return unix.Flock(int(file.Fd()), unix.LOCK_EX) }

func unlockHubRecoveryFile(file *os.File) error { return unix.Flock(int(file.Fd()), unix.LOCK_UN) }
