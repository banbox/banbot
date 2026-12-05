//go:build !unix

package dev

import (
	"os/exec"
	"runtime"
	"strconv"
)

func configureOptimizeProcess(cmd *exec.Cmd) {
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
