package data

import (
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/rtenv"
)

// A replay downloads [replay clock, replay end): bounding the closed bars by the replay clock would empty the
// window, so a backtest on a fresh database ran over warm-up bars only.
func TestReplayDownloadOptionsBoundByWallClock(t *testing.T) {
	clock := btime.NewClockState(true, nil)
	start := int64(1_700_000_000_000)
	clock.SetTimeMS(start)
	loader := &TfSeriesLoader{Deps: &RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Clock: clock},
	}}
	before := btime.UTCStamp()
	options := loader.downloadOptions()
	if options.Now() < before {
		t.Fatalf("download bounded by the replay clock: now=%d, want >= %d", options.Now(), before)
	}
	if !options.ClockValid || !options.Backtest {
		t.Fatalf("unexpected options: %+v", options)
	}
}
