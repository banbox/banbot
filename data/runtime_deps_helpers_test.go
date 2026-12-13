package data

import (
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat/engine"
)

// histTestDeps returns explicit backtest dependencies for historical replay
// tests: an own simulated clock, time range, strategy state and catalog.
func histTestDeps(catalog *source.DataSourceCatalog, timeRange *config.TimeTuple, nowMS int64) *RuntimeDeps {
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(nowMS)
	return &RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Clock: clock, Config: config.NewSpecWithDirs(&config.Config{TimeRange: timeRange}, "", "")},

		Strategies: engine.NewState(),
		Catalog:    catalog,
	}
}

// histSeriesTestDeps returns the minimal dependencies of a generic historical
// series feeder: only a simulated clock.
func histSeriesTestDeps() *RuntimeDeps {
	return &RuntimeDeps{
		Env: &rtenv.Env{Clock: btime.NewClockState(true, nil)},
	}
}
