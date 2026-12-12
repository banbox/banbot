package execution

import (
	"fmt"
	"os"
	"testing"
)

// OpenStore fences accounts with a flock under os.TempDir(). Test binaries of
// different packages run in parallel with the same account keys, so each
// binary needs a private temp root or they contend for the same lease file.
func TestMain(m *testing.M) {
	root, err := os.MkdirTemp("", "ex")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Setenv("TMPDIR", root)
	code := m.Run()
	os.RemoveAll(root)
	os.Exit(code)
}
