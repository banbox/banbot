package runner

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	finput "github.com/banbox/banbot/factor/input"
	"github.com/banbox/banbot/internal/fsroot"
)

// Run, RunMany and WriteRunArtifact touch only paths below the data directory the host granted.
func TestRunFilesAreConfinedToTheDataDirectory(t *testing.T) {
	base, outside := t.TempDir(), t.TempDir()
	root, err := fsroot.Open(base)
	if err != nil {
		t.Fatal(err)
	}
	secret := filepath.Join(outside, "archive.db")
	if err := os.WriteFile(secret, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := func(chunk, artifact string) Config {
		c := Config{InputConfig: InputConfig{Files: fsroot.GrantOf(root)}, OutputConfig: OutputConfig{ArtifactPath: artifact}}
		if chunk != "" {
			c.Chunks = []finput.Chunk{{Path: chunk}}
		}
		return c
	}
	bad := []Config{
		cfg(secret, ""),
		cfg("../"+filepath.Base(outside)+"/archive.db", ""),
		cfg("", filepath.Join(outside, "run.json")),
		cfg("", "../escape.json"),
		{InputConfig: InputConfig{Chunks: []finput.Chunk{{Path: "archive.db"}}}}, // no root at all
	}
	if runtime.GOOS != "windows" {
		if err := os.Symlink(outside, filepath.Join(base, "link")); err != nil {
			t.Fatal(err)
		}
		bad = append(bad, cfg("link/archive.db", ""), cfg("", "link/run.json"))
	}
	for i, c := range bad {
		if _, err := Run(context.Background(), c, nil, nil); err == nil || !strings.Contains(err.Error(), "runner:") {
			t.Errorf("Run case %d: want a confinement error, got %v", i, err)
		}
		if _, err := RunMany(context.Background(), []Config{c}, []Sink{nil}, []Output{nil}); err == nil {
			t.Errorf("RunMany case %d: want a confinement error", i)
		}
	}
	if _, err := os.Stat(filepath.Join(outside, "run.json")); err == nil {
		t.Error("an artifact was written outside the data directory")
	}

	// WriteRunArtifact: below the root it writes, outside it refuses, without a root it refuses
	art := RunArtifact{Version: 1, Status: "complete"}
	if err := WriteRunArtifact(fsroot.GrantOf(root), "runs/ok.json", art); err != nil {
		t.Fatalf("inside the root: %v", err)
	}
	if _, err := os.Stat(filepath.Join(base, "runs", "ok.json")); err != nil {
		t.Errorf("artifact not written: %v", err)
	}
	for _, path := range []string{filepath.Join(outside, "x.json"), "../x.json", "link/x.json"} {
		if err := WriteRunArtifact(fsroot.GrantOf(root), path, art); err == nil {
			t.Errorf("WriteRunArtifact(%q) escaped the root", path)
		}
	}
	if err := WriteRunArtifact(fsroot.Grant{}, filepath.Join(base, "nil.json"), art); err == nil {
		t.Error("WriteRunArtifact without a root must fail")
	}
	if entries, _ := os.ReadDir(outside); len(entries) != 1 {
		t.Errorf("the outside directory changed: %v", entries)
	}
}

func TestConfigWithoutPathsNeedsNoRoot(t *testing.T) {
	var c Config
	if err := c.confineFiles(); err != nil {
		t.Fatal(err)
	}
	c.ArtifactPath = "run.json"
	if err := c.confineFiles(); err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a path without a root must be rejected, got %v", err)
	}
}

// The archive is opened through the held root: a directory swapped for a link to the outside after the path was
// confined makes the open fail instead of reading the outside file.
func TestChunkOpenFailsClosedWhenADirectoryIsSwappedForALink(t *testing.T) {
	base, outside := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "archive.db"), []byte("outside"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(base, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "data", "archive.db"), []byte("inside"), 0o600); err != nil {
		t.Fatal(err)
	}
	root, err := fsroot.Open(base)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	c := Config{InputConfig: InputConfig{Files: fsroot.GrantOf(root), Chunks: []finput.Chunk{{Path: "data/archive.db"}}}}
	if err := c.confineFiles(); err != nil {
		t.Fatal(err)
	}
	if f, err := finput.OpenChunk(c.Chunks[0]); err != nil {
		t.Fatalf("before the swap: %v", err)
	} else {
		f.Close()
	}
	if err := os.RemoveAll(filepath.Join(base, "data")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(base, "data")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if f, err := finput.OpenChunk(c.Chunks[0]); err == nil {
		f.Close()
		t.Fatal("the swapped link was followed")
	}
}
