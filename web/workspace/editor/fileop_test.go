package editor

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestFileOpNeverReplacesAnExistingEntry(t *testing.T) {
	dir := t.TempDir()
	for name, body := range map[string]string{"a.go": "A", "b.go": "B", "sub/a.go": "SUB"} {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	project := &Project{StrategyDir: func() string { return dir }}
	for _, op := range []FileOp{
		{Op: "newFile", Target: "a.go"},
		{Op: "newFolder", Target: "sub"},
		{Op: "rename", Path: "a.go", Target: "b.go"},
		{Op: "copy", Path: "a.go", Target: "sub"},
		{Op: "cut", Path: "a.go", Target: "sub"},
	} {
		var opErr *Error
		if err := project.FileOp(op); !errors.As(err, &opErr) || opErr.Status != 409 {
			t.Errorf("%+v: %v", op, err)
		}
	}
	for name, want := range map[string]string{"a.go": "A", "b.go": "B", "sub/a.go": "SUB"} {
		if got, err := os.ReadFile(filepath.Join(dir, name)); err != nil || string(got) != want {
			t.Errorf("%s = %q, %v", name, got, err)
		}
	}
	if err := project.FileOp(FileOp{Op: "rename", Path: "a.go", Target: "c.go"}); err != nil {
		t.Fatal(err)
	}
}
