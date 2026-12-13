package editor

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParsePathRejectsEscape(t *testing.T) {
	dataDir := t.TempDir()
	p := &Project{DataDir: func() string { return dataDir }, Expand: func(path string) string { return filepath.Join(dataDir, path[1:]) }}
	if _, err := p.ParsePath("@../outside.yml"); err == nil {
		t.Fatal("expected @.. escape to be rejected")
	}
	if got, err := p.ParsePath("@sub/a.yml"); err != nil || got != filepath.Join(dataDir, "sub", "a.yml") {
		t.Fatalf("valid data path rejected: %v %v", got, err)
	}
}

func TestFileOperationsKeepPrivateDirsPrivate(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	private := filepath.Join(dataDir, "deploy")
	for _, dir := range []string{private, filepath.Join(root, "work"), filepath.Join(root, "target")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	p := &Project{StrategyDir: func() string { return root }, DataDir: func() string { return dataDir }, PrivateDirs: []string{"deploy"}}
	if err := os.Symlink("data/deploy", filepath.Join(root, "alias")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []FileOp{
		{Op: "newFile", Path: "data/deploy", Target: "config.yml"},
		{Op: "newFolder", Path: "alias", Target: "nested"},
		{Op: "delete", Path: "data"},
		{Op: "rename", Path: "work", Target: "data/deploy"},
		{Op: "cut", Path: "data", Target: "target"},
		{Op: "copy", Path: "data", Target: "target"},
		{Op: "copy", Path: "work", Target: "alias"},
	} {
		err := p.FileOp(tc)
		if failure, ok := err.(*Error); !ok || failure.Status != 403 && failure.Status != 400 {
			t.Errorf("%+v: got %v, want a 4xx editor error", tc, err)
		}
	}
	if err := p.FileOp(FileOp{Op: "newFile", Path: "work", Target: "example.txt"}); err != nil {
		t.Fatal(err)
	}
	if err := p.FileOp(FileOp{Op: "copy", Path: "work", Target: "target"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "target", "work", "example.txt")); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(private); err != nil || len(entries) != 0 {
		t.Fatalf("private directory contains %v, err = %v", entries, err)
	}
}
