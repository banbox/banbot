//go:build !unix

package sched

import (
	"os/exec"
	"runtime"
	"strconv"
)

// ConfigureProcessTree makes Cancel kill the whole process tree of cmd (taskkill on Windows).
func ConfigureProcessTree(cmd *exec.Cmd) {
	if runtime.GOOS != "windows" {
		return
	}
	cancel := cmd.Cancel
	cmd.Cancel = func() error {
		if err := exec.Command("taskkill.exe", "/PID", strconv.Itoa(cmd.Process.Pid), "/T", "/F").Run(); err != nil {
			return cancel()
		}
		return nil
	}
}
