package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// With only --datadir (BanDataDir unset) every data-directory consumer of config must use the flag directory.
func TestDataDirFlagOnlyWithoutEnvironment(t *testing.T) {
	t.Setenv("BanDataDir", "")
	dir := t.TempDir()
	if ResolveDataDir("") != "" {
		t.Fatal("environment must be empty for this test")
	}
	if got := ResolveDataDir(dir); got != dir {
		t.Fatalf("ResolveDataDir(flag) = %q, want %q", got, dir)
	}
	cfg := "name: flagonly\nenv: dry_run\nmarkets:\n  crypto: {venue: binance, type: linear, quote: USDT}\ntime_start: \"2024-01-01\"\ntime_end: \"2024-01-02\"\n"
	if err := os.WriteFile(filepath.Join(dir, "config.yml"), []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	spec, err := LoadRuntimeSpec(&LoadOptions{DataDir: dir})
	if err != nil {
		t.Fatalf("LoadRuntimeSpec with flag only: %v", err)
	}
	if spec.DataDir() != dir {
		t.Fatalf("spec.DataDir() = %q, want %q", spec.DataDir(), dir)
	}
	if got, want := spec.ParsePath("$logs/x"), filepath.Join(dir, "logs", "x"); got != want {
		t.Fatalf("spec.ParsePath = %q, want %q", got, want)
	}
	if got, want := spec.ParsePath("@a/b"), filepath.Join(dir, "a", "b"); got != want {
		t.Fatalf("spec.ParsePath @ = %q, want %q", got, want)
	}
	// config.local.yml is written below the flag directory, not below a cwd-relative or empty path.
	if err := UpdateLocal(dir, nil, "name: extra\n", false); err != nil {
		t.Fatalf("UpdateLocal: %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "config.local.yml")); statErr != nil && !strings.Contains(statErr.Error(), "no such file") {
		t.Fatal(statErr)
	}
	if err := UpdateLocal("", nil, "", false); err == nil {
		t.Fatal("UpdateLocal without a data directory must fail, not use a guessed path")
	}
}
