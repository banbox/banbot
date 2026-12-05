//go:build !windows && !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package dev

import (
	"errors"
	"os"
	"os/exec"
)

func lockTaskExecution(_ *os.Root, _ string) (*os.File, error) {
	return nil, errors.New("task execution locking unavailable on this platform")
}

func (l *taskExecution) attach(_ *exec.Cmd) {}
