package opt

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
)

func TestReportKlineQueryStopsAtBacktestCutoff(t *testing.T) {
	const endMS = int64(1_700_006_400_000)
	for _, test := range []struct {
		name     string
		backtest bool
		want     int64
	}{{"backtest", true, endMS}, {"not a replay", false, endMS + 86_400_000}} {
		deps := &ReportDeps{
			Core: core.NewStateWith(core.WithMode(core.ModeBy(test.backtest, false))),
			Config: config.NewSnapshotWithDirs(&config.Config{
				TimeRange: &config.TimeTuple{StartMS: endMS - 86_400_000, EndMS: endMS},
			}, t.TempDir(), ""),
		}
		if got := deps.replayQueryEndMS(endMS + 86_400_000); got != test.want {
			t.Fatalf("%s: query end = %d, want %d", test.name, got, test.want)
		}
		if got := deps.replayQueryEndMS(endMS - 1); got != endMS-1 {
			t.Fatalf("%s: an earlier end must be kept, got %d", test.name, got)
		}
	}
}
