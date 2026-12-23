package data

import (
	"github.com/banbox/banbot/pkg/cliui"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckTool(t *testing.T) {
	for _, tc := range []struct {
		action, folder string
		periods        []string
		start          int64
		end            int64
		want           string
	}{
		{"export", "", nil, 0, 0, "folder is required"},
		{"import", "backup", nil, 0, 0, ""},
		{"download", "", []string{"1m"}, 0, 0, "startTime is required"},
		{"download", "", nil, 5, 0, "periods is required"},
		{"download", "", []string{"bogus"}, 5, 0, "invalid download timeframe"},
		{"download", "", []string{"1m"}, 5, 0, ""},
		{"correct", "", nil, 0, 0, ""},
		{"download", "", []string{"1m"}, 10, 5, "endTime must be after startTime"},
		{"purge", "", []string{"1m"}, 10, 20, "purge removes all stored data of the selected periods and takes no time range"},
		{"purge", "", nil, 0, 0, "periods is required"},
		{"purge", "", []string{"1m"}, 0, 0, ""},
	} {
		if got := CheckTool(tc.action, tc.folder, tc.periods, tc.start, tc.end); got != tc.want {
			t.Errorf("%s: got %q want %q", tc.action, got, tc.want)
		}
	}
	if ValidTool("rm") || !ValidTool("purge") {
		t.Fatal("unexpected action table")
	}
}

func TestToolPlan(t *testing.T) {
	plan := ToolPlan("download", "crypto", "binance", "", 2, []string{"1m"}, 0, 60_000*1000, 0)
	for _, want := range []string{"Market: crypto", "Venue: binance", "Pairs: 2", "Start: -", "End: 1970-01-01", "Cost Time:"} {
		if !strings.Contains(plan, want) {
			t.Errorf("plan lacks %q: %s", want, plan)
		}
	}
	if purge := ToolPlan("purge", "crypto", "binance", "", 1, []string{"15m"}, 0, 0, 0); !strings.Contains(purge, "all stored data") || strings.Contains(purge, "Start:") {
		t.Errorf("purge plan = %q", purge)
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

// Every stage a maintenance action reports must be registered, StagedPrg panics on an unknown one.
func TestToolProgressRegistersReportedStages(t *testing.T) {
	reported := map[string][]string{
		"download": {"downKline"}, "export": {"holes", "kline"}, "import": {"kline", "range"},
		"correct": {"fixKInfoZeros", "syncTfRanges"},
	}
	for action, stages := range reported {
		bar := cliui.NewStagedPrg(ToolProgress(action))
		for _, stage := range stages {
			bar.SetProgress(stage, 1)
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
