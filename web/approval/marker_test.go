package approval

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMarkerMutationPaths(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, "mcp-approvals.block")
	a := &Service{blockFile: marker}
	check := func(err error, blocked bool) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if got := a.Blocked(); got != blocked {
			t.Fatalf("blocked = %t, want %t", got, blocked)
		}
	}
	check(nil, false)
	check(os.WriteFile(marker, nil, 0600), true)
	check(os.Remove(marker), false)
	staged := filepath.Join(dir, "staged")
	check(os.WriteFile(staged, nil, 0600), false)
	check(os.Rename(staged, marker), true)
	check(os.Rename(marker, staged), false)
	check(os.Mkdir(marker, 0700), true)
	check(os.Remove(marker), false)

	if err := os.Symlink(filepath.Base(marker), marker); err == nil {
		check(nil, true)
		check(os.Remove(marker), false)
	}
	// A symlink loop in the parent path makes Lstat fail with an error
	// other than ErrNotExist.
	loop := filepath.Join(dir, "loop")
	if err := os.Symlink(filepath.Base(loop), loop); err == nil {
		a.blockFile = filepath.Join(loop, filepath.Base(marker))
		check(nil, true)
	}
	a.blockFile = marker
	a.Policy.Blocked = true
	check(nil, true)
}
