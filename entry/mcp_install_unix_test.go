//go:build unix

package entry

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestMCPInstallRejectsFIFO(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, ".mcp.json")
	if err := unix.Mkfifo(path, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runMCPCommand(t, "install", "--client", "claude-code", "--project-dir", dir, "--datadir", dir, "--apply"); err == nil {
		t.Fatal("accepted a FIFO as client config")
	}
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeNamedPipe == 0 {
		t.Fatalf("FIFO was modified: %v (%v)", info, err)
	}
}
