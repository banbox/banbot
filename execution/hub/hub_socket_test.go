//go:build !windows

package hub

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func socketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "hs") // socket paths are limited to about 104 bytes
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, "hub.sock")
}

func testHub(t *testing.T) *Hub {
	t.Helper()
	h, err := NewHub(func(context.Context, HubAccountRegistration) (HubAccountBinding, error) {
		return HubAccountBinding{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// leaveSocket is what a killed Hub leaves behind: a socket file nobody listens on.
func leaveSocket(t *testing.T, path string) {
	t.Helper()
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	l.SetUnlinkOnClose(false)
	if err = l.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestHubStartsOverAStaleSocket(t *testing.T) {
	path := socketDir(t)
	leaveSocket(t, path)
	// the pid and the lock file of the killed Hub stay too
	if err := os.WriteFile(path+".lock", []byte("999999\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	server, err := ListenHubUnix(path, testHub(t))
	if err != nil {
		t.Fatal(err)
	}
	if err = server.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := ListenHubUnix(path, testHub(t))
	if err != nil {
		t.Fatal(err)
	}
	_ = again.Close()
}

func TestSecondHubIsRefused(t *testing.T) {
	path := socketDir(t)
	first, err := ListenHubUnix(path, testHub(t))
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	_, err = ListenHubUnix(path, testHub(t))
	if err == nil || !strings.Contains(err.Error(), "hub already running (pid "+strconv.Itoa(os.Getpid())+")") {
		t.Fatalf("second hub: %v", err)
	}
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal("the running hub lost its socket", err)
	}
	_ = conn.Close()
}

// A listener that does not hold the lock (an earlier engine) still counts as a running hub.
func TestHubRefusesALiveSocket(t *testing.T) {
	path := socketDir(t)
	l, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if _, err = ListenHubUnix(path, testHub(t)); err == nil || !strings.Contains(err.Error(), "already running") {
		t.Fatalf("live socket: %v", err)
	}
	if _, err = os.Lstat(path); err != nil {
		t.Fatal("removed a live socket", err)
	}
}

func TestHubLeavesAnOrdinaryFileAlone(t *testing.T) {
	path := socketDir(t)
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ListenHubUnix(path, testHub(t)); err == nil {
		t.Fatal("bound over a file")
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "x" {
		t.Fatal("the file was touched", err)
	}
}
