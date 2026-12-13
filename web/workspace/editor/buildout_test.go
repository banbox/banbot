package editor

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestBuildOutputRejectsSymlinkOutsideDataDir(t *testing.T) {
	data := t.TempDir()
	p := &Project{DataDir: func() string { return data },
		Expand: func(s string) string { return filepath.Join(data, strings.TrimLeft(s, "$@/")) }}
	if err := os.Symlink(t.TempDir(), filepath.Join(data, "external")); err != nil {
		t.Fatal(err)
	}
	if _, err := p.BuildOutput("$/external/output", "linux"); err == nil {
		t.Fatal("build accepted a symlink outside the data directory")
	}
	if _, err := p.BuildOutput("$/ok", "windows"); err != nil {
		t.Fatalf("plain data dir output refused: %v", err)
	}
}

func TestToolBuildPathValidatesTargets(t *testing.T) {
	p := &Project{}
	if _, err := p.ToolBuildPath("linux;x", "", ""); err == nil {
		t.Fatal("accepted bad os")
	}
	if got, err := p.ToolBuildPath("linux", "arm64", ""); err != nil || got != "" {
		t.Fatalf("empty path: %q %v", got, err)
	}
}
