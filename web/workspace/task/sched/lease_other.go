//go:build !windows && !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package sched

import (
	"errors"
	"os"
	"os/exec"
)

func lockFile(_ *os.Root, _ string) (*os.File, error) {
	return nil, errors.New("task execution locking unavailable on this platform")
}

// Attach is a no-op on platforms without execution locks.
func (l *Lease) Attach(_ *exec.Cmd) {}
