package source

import (
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/replay"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
)

// histTestDeps returns explicit backtest dependencies for historical replay
// tests: an own simulated clock, time range, strategy state and catalog.
func histTestDeps(catalog *DataSourceCatalog, timeRange *config.TimeTuple, nowMS int64) *data.RuntimeDeps {
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(nowMS)
	return &data.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Clock: clock, Config: config.NewSnapshotWithDirs(&config.Config{TimeRange: timeRange}, "", "")},

		Strategies: strat.NewState(),
		Catalog:    catalog,
	}
}

func newHistTestProvider(t testing.TB, deps *data.RuntimeDeps, callBack data.FnDataSeries) *replay.HistProvider {
	t.Helper()
	provider, err := replay.NewHistProvider(deps, callBack, nil, nil, false, nil)
	if err != nil {
		t.Fatalf("NewHistProvider failed: %v", err)
	}
	return provider
}
