//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package live

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func lockApprovalDispatch(file *os.File) error {
	return unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
}

func dispatchLockBusy(err error) bool { return errors.Is(err, unix.EWOULDBLOCK) }
