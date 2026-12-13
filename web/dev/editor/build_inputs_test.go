package editor

import (
	"testing"

	"github.com/banbox/banbot/web/workspace/editor"
)

func TestBuildTaskRejectsInvalidCommandInputs(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	for _, args := range []editor.BuildIn{
		{OS: "linux;invalid", Arch: "arm64"},
		{OS: "linux", Arch: "arm64\nGOFLAGS=-x"},
		{OS: "linux", Path: "$/../outside"},
	} {
		_, err := s.buildStrategy(t.Context(), &args)
		if failure, ok := err.(*editorError); !ok || failure.Status != 400 {
			t.Fatalf("unexpected result for %+v: %v", args, err)
		}
	}
}
