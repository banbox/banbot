//go:build unix

package sched

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

// ConfigureProcessTree makes cmd lead its own process group and kill the whole group on Cancel.
func ConfigureProcessTree(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		} else {
			return err
		}
	}
}
