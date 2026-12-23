package editor

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// A duplicate or malformed strategy name is the caller's mistake (409/400, not 500), and saving source leaves no
// lock file in the strategy folder.
func TestNewStrategyConflictAndSaveLeaveNoLockFile(t *testing.T) {
	root := scaffoldTestProject(t, t.TempDir())
	p := &Project{StrategyDir: func() string { return root }, DataDir: func() string { return t.TempDir() }}
	if err := p.NewStrategy("scratch", "Demo", false); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]int{"Demo": 409, "bad name": 400} {
		var failure *Error
		if err := p.NewStrategy("scratch", name, false); !errors.As(err, &failure) || failure.Status != want {
			t.Errorf("%q: err = %v, want status %d", name, err, want)
		}
	}
	file := filepath.Join(root, "scratch", "Demo.go")
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = p.WriteText(Save{Path: "scratch/Demo.go", Content: string(raw) + "// edit\n", Digest: Digest(raw)}); err != nil {
		t.Fatal(err)
	}
	if locks, _ := filepath.Glob(filepath.Join(root, "scratch", "*.lock")); len(locks) != 0 {
		t.Fatalf("lock files left behind: %v", locks)
	}
}
