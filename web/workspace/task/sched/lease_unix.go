//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package sched

import (
	"errors"
	"os"
	"os/exec"

	"golang.org/x/sys/unix"
)

func lockFile(root *os.Root, name string) (*os.File, error) {
	file, err := root.OpenFile(name, os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0600)
	if err != nil {
		return nil, err
	}
	if info, statErr := file.Stat(); statErr != nil || !info.Mode().IsRegular() {
		file.Close()
		return nil, errors.New("invalid task execution lock")
	}
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		file.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, ErrExecuting
		}
		return nil, err
	}
	return file, nil
}

// Attach hands the locked file to cmd so the lock lives as long as the child.
func (l *Lease) Attach(cmd *exec.Cmd) {
	cmd.ExtraFiles = append(cmd.ExtraFiles, l.file)
}
