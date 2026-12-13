//go:build !windows

package testenv

import (
	"os"
	"path/filepath"
	"syscall"
)

// LockRealDB serializes the test binaries that share the integration databases. The orm packages replace and
// rewrite tables (compaction, table swaps, sranges, schema setup) that every package's real-database tests use,
// so their test binaries must not run at the same time: `go test ./...` starts one binary per package. The lock
// is a file lock in the temp directory, taken only when BANBOT_TEST_INTEGRATION=1, and released by the returned
// function (or when the process exits).
func LockRealDB() (unlock func()) {
	if os.Getenv("BANBOT_TEST_INTEGRATION") != "1" {
		return func() {}
	}
	f, err := os.OpenFile(filepath.Join(os.TempDir(), "banbot-realdb-tests.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return func() {}
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		_ = f.Close()
		return func() {}
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}
}
