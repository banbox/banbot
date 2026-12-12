//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package deploy

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func acquireDeployLease(root *os.Root) (*os.File, error) {
	file, err := root.OpenFile(".active.lock", os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0600)
	if err != nil {
		return nil, errDeployStorage
	}
	info, err := file.Stat()
	if err == nil && info.Mode().IsRegular() && info.Mode().Perm()&0077 == 0 {
		err = unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return file, nil
		}
	}
	_ = file.Close()
	if errors.Is(err, unix.EWOULDBLOCK) {
		return nil, errDeployBusy
	}
	return nil, errDeployStorage
}
