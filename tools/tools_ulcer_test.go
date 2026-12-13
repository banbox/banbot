package tools

import (
	"math"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/stats"
)

func TestFilePerformanceAnnualization(t *testing.T) {
	rows := [][]string{{"date"}, {"2024-01-01"}, {"2024-01-03"}, {"2024-01-04"}}
	if got := filePerfYears(rows, &config.CmdArgs{}, false); math.Abs(got-3/stats.UlcerYearDays) > 1e-12 {
		t.Fatalf("years=%v", got)
	}
	if got := filePerfYears(rows, &config.CmdArgs{}, true); got != 0 {
		t.Fatal("irregular returns cannot infer baseline interval")
	}
	unknown := [][]string{{"index"}, {"a"}, {"b"}, {"c"}}
	if got := filePerfYears(unknown, &config.CmdArgs{}, false); got != 0 {
		t.Fatal("unknown time labels assumed annualization")
	}
	if got := filePerfYears(unknown, &config.CmdArgs{TimeFrames: []string{"1d"}}, true); math.Abs(got-3/stats.UlcerYearDays) > 1e-12 {
		t.Fatalf("explicit timeframe years=%v", got)
	}
}
