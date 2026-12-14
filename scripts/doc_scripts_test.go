package main

import (
	"os"
	"path/filepath"
	"testing"
)

// The scripts in doc/ are copied to a server and run (crontab), so the repository ships them executable: a
// checkout has the mode git records.
func TestDocShellScriptsAreExecutable(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("..", "doc", "*.sh"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no doc/*.sh found (err %v)", err)
	}
	for _, file := range files {
		info, err := os.Stat(file)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm()&0o111 == 0 {
			t.Errorf("%s is mode %v; git update-index --chmod=+x %s", file, info.Mode().Perm(), file)
		}
	}
}
