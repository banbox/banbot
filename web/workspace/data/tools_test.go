package data

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckTool(t *testing.T) {
	for _, tc := range []struct {
		action, folder string
		periods        []string
		start          int64
		want           string
	}{
		{"export", "", nil, 0, "folder is required"},
		{"import", "backup", nil, 0, ""},
		{"download", "", []string{"1m"}, 0, "startTime is required"},
		{"download", "", nil, 5, "periods is required"},
		{"download", "", []string{"bogus"}, 5, "invalid download timeframe"},
		{"download", "", []string{"1m"}, 5, ""},
		{"correct", "", nil, 0, ""},
		{"purge", "", nil, 0, "startTime is required"},
	} {
		if got := CheckTool(tc.action, tc.folder, tc.periods, tc.start); got != tc.want {
			t.Errorf("%s: got %q want %q", tc.action, got, tc.want)
		}
	}
	if ValidTool("rm") || !ValidTool("purge") {
		t.Fatal("unexpected action table")
	}
}

func TestToolPlan(t *testing.T) {
	plan := ToolPlan("download", "crypto", "binance", "", 2, []string{"1m"}, 0, 60_000*1000, 0)
	for _, want := range []string{"Market: crypto", "Venue: binance", "Pairs: 2", "Cost Time:"} {
		if !strings.Contains(plan, want) {
			t.Errorf("plan lacks %q: %s", want, plan)
		}
	}
	if folder := ToolPlan("export", "", "", "/data/out", 0, nil, 0, 0, 1); folder != "\nFolder: /data/out" {
		t.Errorf("export plan = %q", folder)
	}
}

func TestToolProgressStages(t *testing.T) {
	for _, action := range []string{"download", "export", "import", "purge", "correct"} {
		names, weights := ToolProgress(action)
		if len(names) == 0 || len(names) != len(weights) {
			t.Errorf("%s: %v %v", action, names, weights)
		}
	}
}

func TestToolFolder(t *testing.T) {
	root := t.TempDir()
	if got, err := ToolFolder(root, "out"); err != nil || got != filepath.Join(root, "out") {
		t.Fatalf("got %q %v", got, err)
	}
	for _, bad := range []string{"", ".", "../x", "$data/x", "@x", root, filepath.Dir(root)} {
		if _, err := ToolFolder(root, bad); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
}
