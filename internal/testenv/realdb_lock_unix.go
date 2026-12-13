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
//
// Helper processes a test spawns from its own binary inherit the environment and skip the lock: the parent
// already holds it.
func LockRealDB() (unlock func()) {
	if os.Getenv("BANBOT_TEST_INTEGRATION") != "1" || os.Getenv(realDBLockHeld) != "" {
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
	_ = os.Setenv(realDBLockHeld, "1")
	return func() {
		_ = os.Unsetenv(realDBLockHeld)
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}
}

// realDBLockHeld marks the processes started by a test binary that holds the lock.
const realDBLockHeld = "BANBOT_TEST_REALDB_LOCK_HELD"
