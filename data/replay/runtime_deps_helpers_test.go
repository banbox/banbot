package replay

import (
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/rtenv"
)

// histTestDeps returns explicit backtest dependencies for historical replay
// tests: an own simulated clock, time range, strategy state and catalog.
func histTestDeps(catalog *source.DataSourceCatalog, timeRange *config.TimeTuple, nowMS int64) *data.RuntimeDeps {
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(nowMS)
	return &data.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Clock: clock, Config: config.NewSpecWithDirs(&config.Config{TimeRange: timeRange}, "", "")},

		Strategies: engine.NewState(),
		Catalog:    catalog,
	}
}

// histSeriesTestDeps returns the minimal dependencies of a generic historical
// series feeder: only a simulated clock.
func histSeriesTestDeps() *data.RuntimeDeps {
	return &data.RuntimeDeps{
		Env: &rtenv.Env{Clock: btime.NewClockState(true, nil)},
	}
}

func newHistTestProvider(t testing.TB, deps *data.RuntimeDeps, callBack data.FnDataSeries) *HistProvider {
	t.Helper()
	provider, err := NewHistProvider(deps, callBack, nil, nil, false, nil)
	if err != nil {
		t.Fatalf("NewHistProvider failed: %v", err)
	}
	return provider
}
