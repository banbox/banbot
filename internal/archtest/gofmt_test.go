package archtest

import (
	"bytes"
	"go/format"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestGoFilesAreGofmtClean keeps every Go file in the repository gofmt-clean, so formatting never shows up as
// noise in a diff or a merge.
func TestGoFilesAreGofmtClean(t *testing.T) {
	root := "../.."
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			if path != root && (strings.HasPrefix(name, ".") || name == "node_modules" || name == "testdata" || name == "vendor") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		formatted, err := format.Source(raw)
		if err != nil {
			t.Errorf("%s: %v", filepath.ToSlash(path), err)
			return nil
		}
		if !bytes.Equal(raw, formatted) {
			rel, _ := filepath.Rel(root, path)
			t.Errorf("%s is not gofmt-clean: run gofmt -w %s", filepath.ToSlash(rel), filepath.ToSlash(rel))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
