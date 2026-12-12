package fsx

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCopyDir(t *testing.T) {
	root := t.TempDir()
	srcDir := filepath.Join(root, "source")
	tgtDir := filepath.Join(root, "target")
	nestedDir := filepath.Join(srcDir, "nested")
	if err := os.MkdirAll(nestedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	fixtures := map[string]string{
		filepath.Join(srcDir, "strategy.go"):   "package main\n",
		filepath.Join(nestedDir, "config.yml"): "enabled: true\n",
	}
	for path, content := range fixtures {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	if err := CopyDir(srcDir, tgtDir); err != nil {
		t.Fatal(err)
	}
	for srcPath, want := range fixtures {
		relPath, err := filepath.Rel(srcDir, srcPath)
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(filepath.Join(tgtDir, relPath))
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != want {
			t.Errorf("copied %s = %q, want %q", relPath, got, want)
		}
	}
}

func TestCopyDirExcluding(t *testing.T) {
	root := t.TempDir()
	srcDir := filepath.Join(root, "source")
	tgtDir := filepath.Join(root, "target")
	excludedDir := filepath.Join(srcDir, "backtest")
	if err := os.MkdirAll(filepath.Join(excludedDir, "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "strategy.go"), []byte("package main\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(excludedDir, "nested", "report.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := CopyDirExcluding(srcDir, tgtDir, excludedDir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(tgtDir, "strategy.go")); err != nil {
		t.Fatalf("expected non-excluded source file to be copied: %v", err)
	}
	if _, err := os.Stat(filepath.Join(tgtDir, "backtest")); !os.IsNotExist(err) {
		t.Fatalf("expected excluded subtree to be absent, got %v", err)
	}
}
