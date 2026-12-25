package hub

import (
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/internal/filelock"
)

// claimHubSocket makes path free to bind for this process alone and returns the lock that keeps it so until closed.
// A Hub that was killed leaves its socket file behind: it is removed only when nothing answers on it, and only while
// this process holds `<path>.lock`, so two Hubs starting at once cannot take it from each other. The lock file stays
// (removing it would let two processes lock different files) and needs no cleanup: the lock ends with the process.
func claimHubSocket(path string) (*os.File, error) {
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("execution: open hub lock: %w", err)
	}
	if err = filelock.TryLock(lock); err != nil {
		data, _ := io.ReadAll(io.LimitReader(lock, 32))
		_ = lock.Close()
		owner := ""
		if pid, perr := strconv.Atoi(strings.TrimSpace(string(data))); perr == nil {
			owner = " (pid " + strconv.Itoa(pid) + ")"
		}
		return nil, fmt.Errorf("execution: hub already running%s on %s: %w", owner, path, err)
	}
	if err = removeStaleSocket(path); err == nil {
		if err = lock.Truncate(0); err == nil {
			_, err = lock.WriteAt([]byte(strconv.Itoa(os.Getpid())+"\n"), 0)
		}
	}
	if err != nil {
		_ = lock.Close()
		return nil, err
	}
	return lock, nil
}

// removeStaleSocket removes a socket file nobody listens on. Anything else at path is left alone and refused.
func removeStaleSocket(path string) error {
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("execution: hub socket path %s exists and is not a socket", path)
	}
	conn, err := net.DialTimeout("unix", path, 2*time.Second)
	if err == nil {
		_ = conn.Close()
		return fmt.Errorf("execution: hub already running on %s", path)
	}
	if !filelock.ConnRefused(err) {
		return fmt.Errorf("execution: cannot tell whether a hub is running on %s: %w", path, err)
	}
	return os.Remove(path)
}
