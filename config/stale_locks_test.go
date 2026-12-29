package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRemoveStaleSourceLocksKeepsConfigHeldAndForeignFiles(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	stale := write("trend/a.go.migration.lock", "")
	held := filepath.Join(dir, "b.go")
	lock, err := acquireConfigFileLock(held)
	if err != nil {
		t.Fatal(err)
	}
	defer releaseConfigFileLock(lock)
	keep := []string{held + ".migration.lock", write("config.yml.migration.lock", ""),
		write("c.go.migration.lock", "data"), write(".git/d.go.migration.lock", "")}
	if got := RemoveStaleSourceLocks(dir); got != 1 {
		t.Fatalf("removed %d, want 1", got)
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatalf("stale lock remains: %v", err)
	}
	for _, path := range keep {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("%s was removed: %v", path, err)
		}
	}
}
