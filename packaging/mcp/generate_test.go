package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDistributedSkills(t *testing.T) {
	if err := syncSkills(".", true); err != nil {
		t.Fatal(err)
	}
}

func TestSkillGeneration(t *testing.T) {
	dir := t.TempDir()
	mustCreatePluginDir(t, dir)
	file := filepath.Join(dir, "skills", "banbot-research", "SKILL.md")
	if err := syncSkills(dir, true); err == nil {
		t.Fatal("check accepted missing files")
	}
	if _, err := os.Stat(filepath.Join(dir, "skills")); !os.IsNotExist(err) {
		t.Fatalf("check created the standalone tree: %v", err)
	}
	if err := syncSkills(dir, false); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("changed"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := syncSkills(dir, true); err == nil || !strings.Contains(err.Error(), "skills/banbot-research/SKILL.md") {
		t.Fatalf("check did not report modified skill: %v", err)
	}
	if got, err := os.ReadFile(file); err != nil || string(got) != "changed" {
		t.Fatalf("check modified the skill: %q, %v", got, err)
	}
	if err := syncSkills(dir, false); err != nil {
		t.Fatal(err)
	}
	if err := syncSkills(dir, true); err != nil {
		t.Fatal(err)
	}
}

func TestSkillGenerationRejectsUnexpectedEntries(t *testing.T) {
	for _, kind := range []string{"extra file", "symlink"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			mustCreatePluginDir(t, dir)
			skills := filepath.Join(dir, "skills")
			if err := os.Mkdir(skills, 0755); err != nil {
				t.Fatal(err)
			}
			extra := filepath.Join(skills, "stale.md")
			sentinel := extra
			if kind == "symlink" {
				extra = filepath.Join(skills, "banbot-research")
				sentinel = t.TempDir()
				if err := os.Symlink(sentinel, extra); err != nil {
					t.Skipf("cannot create symlink: %v", err)
				}
				sentinel = filepath.Join(sentinel, "SKILL.md")
			}
			if err := os.WriteFile(sentinel, []byte("keep"), 0644); err != nil {
				t.Fatal(err)
			}
			if err := syncSkills(dir, false); err == nil || !strings.Contains(err.Error(), "unexpected entry") {
				t.Fatalf("generate accepted unexpected entry: %v", err)
			}
			if got, err := os.ReadFile(sentinel); err != nil || string(got) != "keep" {
				t.Fatalf("generate touched unrelated file: %q, %v", got, err)
			}
			if _, err := os.Stat(filepath.Join(dir, "claude-plugin", "skills")); !os.IsNotExist(err) {
				t.Fatalf("generate started writing despite invalid tree: %v", err)
			}
		})
	}
}

func mustCreatePluginDir(t *testing.T, dir string) {
	t.Helper()
	manifestDir := filepath.Join(dir, "claude-plugin", ".claude-plugin")
	if err := os.MkdirAll(manifestDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(manifestDir, "plugin.json"), []byte(`{"version":"0.1.0"}`), 0644); err != nil {
		t.Fatal(err)
	}
}
