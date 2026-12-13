package runcfg

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func expand(p string) (string, error) {
	return filepath.Join(os.TempDir(), "runcfg-missing", strings.TrimPrefix(p, "@")), nil
}

func TestPrepareBacktestConfigFilesUsesRequestPrivateCopies(t *testing.T) {
	firstDir, firstPaths, err := Prepare(expand,
		map[string]string{"@config.yml": "name: first\n"}, []string{"@config.yml"})
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(firstDir)
	secondDir, secondPaths, err := Prepare(expand,
		map[string]string{"@config.yml": "name: second\n"}, []string{"@config.yml"})
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(secondDir)
	if firstDir == secondDir || len(firstPaths) != 1 || len(secondPaths) != 1 || firstPaths[0] == secondPaths[0] {
		t.Fatalf("temporary config paths are not isolated: %q/%q and %q/%q", firstDir, firstPaths, secondDir, secondPaths)
	}
	first, err := os.ReadFile(firstPaths[0])
	if err != nil {
		t.Fatal(err)
	}
	second, err := os.ReadFile(secondPaths[0])
	if err != nil {
		t.Fatal(err)
	}
	if string(first) != "name: first\n" || string(second) != "name: second\n" {
		t.Fatalf("private config contents = %q, %q", first, second)
	}
}

func TestBacktestConfigTempPathRejectsTraversal(t *testing.T) {
	for _, path := range []string{"@../config.yml", "../config.yml", "@"} {
		if _, err := tempPath(path); err == nil {
			t.Fatalf("tempPath(%q) accepted an unsafe path", path)
		}
	}
}

func TestPrepareBacktestConfigFilesRejectsBasenameCollision(t *testing.T) {
	firstDir := t.TempDir()
	secondDir := t.TempDir()
	firstPath := filepath.Join(firstDir, "config.yml")
	secondPath := filepath.Join(secondDir, "config.yml")
	if err := os.WriteFile(firstPath, []byte("name: first\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(secondPath, []byte("name: second\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if tempDir, paths, err := Prepare(expand, nil, []string{firstPath, secondPath}); err == nil {
		_ = os.RemoveAll(tempDir)
		t.Fatalf("basename collision was accepted with paths %q", paths)
	}
}

func TestContentsPreservesAllAdvancedPathBases(t *testing.T) {
	dataDir := t.TempDir()
	expand := func(p string) (string, error) { return filepath.Join(dataDir, strings.TrimPrefix(p, "$/")), nil }
	t.Setenv("WEB_TEST_ARCHIVE", "../env.jsonl")
	raw := []byte(`data:
  archive: "${WEB_TEST_ARCHIVE}"
execution:
  store: ":memory:"
  sender_lease_dir: locks
accounts:
  shared:
    store: ../account.db
    sender_lease_dir: ../account-locks
run_policy:
  - name: MomentumVol
    engine: factor
    archive: ../history.jsonl
    chunks:
      - path: ../chunk.jsonl
  - name: Legacy
    archive: user-strategy-value
    config: {path: user-value}
`)
	copy, err := contents(expand, "$/layers/overlay.yml", raw)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := yaml.Unmarshal(copy, &fields); err != nil {
		t.Fatal(err)
	}
	data := fields["data"].(map[string]any)
	execution := fields["execution"].(map[string]any)
	account := fields["accounts"].(map[string]any)["shared"].(map[string]any)
	policy := fields["run_policy"].([]any)[0].(map[string]any)
	checks := []struct {
		value    any
		relative string
	}{
		{data["archive"], "env.jsonl"},
		{execution["sender_lease_dir"], "layers/locks"},
		{account["store"], "account.db"},
		{account["sender_lease_dir"], "account-locks"},
		{policy["archive"], "history.jsonl"},
		{policy["chunks"].([]any)[0].(map[string]any)["path"], "chunk.jsonl"},
	}
	for _, check := range checks {
		if check.value != filepath.Join(dataDir, filepath.FromSlash(check.relative)) {
			t.Fatalf("path %v lost original source base, want %s", check.value, check.relative)
		}
	}
	legacy := fields["run_policy"].([]any)[1].(map[string]any)
	if execution["store"] != ":memory:" || legacy["archive"] != "user-strategy-value" || legacy["config"].(map[string]any)["path"] != "user-value" || !bytes.Contains(raw, []byte("${WEB_TEST_ARCHIVE}")) {
		t.Fatal("private normalization changed special path, custom strategy field, or original input")
	}
}
