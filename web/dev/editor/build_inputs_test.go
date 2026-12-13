package editor

import (
	"os"
	"path/filepath"
	"testing"
)

func TestBuildTaskRejectsInvalidCommandInputs(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	for _, args := range []editorBuildArgs{
		{OS: "linux;invalid", Arch: "arm64"},
		{OS: "linux", Arch: "arm64\nGOFLAGS=-x"},
		{OS: "linux", Path: "$/../outside"},
	} {
		_, err := s.buildStrategy(t.Context(), &args)
		if failure, ok := err.(*editorError); !ok || failure.Status != 400 {
			t.Fatalf("unexpected result for %+v: %v", args, err)
		}
	}
	symlink := filepath.Join(s.DataDir(), "external")
	if err := os.Symlink(t.TempDir(), symlink); err != nil {
		t.Fatal(err)
	}
	if _, err := s.buildOutputPath("$/external/output", "linux"); err == nil {
		t.Fatal("build accepted a symlink outside the data directory")
	}
}
