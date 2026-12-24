//go:build !linux

package sandbox

import (
	"os/exec"
	"strconv"
	"strings"
)

// Only Linux enforces a data limit; elsewhere the child's own watchdog and the parent's polling hold the limit.
func setDataLimit(int64) {}

func residentBytes(pid int) int64 {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return 0
	}
	kb, _ := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	return kb << 10
}
