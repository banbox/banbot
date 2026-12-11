package data

import (
	"math"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

// FeederSource supplies the stored data of a SeriesFeeder from memory: the raw warm-up history, the factor line
// (corporate actions or the roll table of a continuous contract) and the corporate actions of an ex-date. It is
// the seam hosts and tests use to run the real feeder (adjustment, re-anchoring, warm-up replay, events) without
// a database; the database-backed feeders read the same things from the series tables, adj_factors and
// corp_action.
type FeederSource struct {
	// Line is the adjustment history of the instrument, nil for none.
	Line *orm.FactorLine
	// Mode is the adjustment mode (core.AdjFront by default).
	Mode int
	// Warm returns the raw stored bars of tf that end before endMS, at most limit of them, ascending.
	Warm func(tf string, endMS int64, limit int) ([]*orm.DataSeries, *errs.Error)
	// Actions returns the corporate actions whose ex time is exMS.
	Actions func(sid int32, exMS int64) ([]*orm.CorpAction, error)
}

// NewSourceSeriesFeeder builds a SeriesFeeder of ins that reads from src and subscribes to tfs. Bars are fed with
// Feed; cb receives every closed bar. deps must carry the strategy state and a clock.
func NewSourceSeriesFeeder(deps *RuntimeDeps, ins *orm.Instrument, tfs []string, src FeederSource, cb FnDataSeries) (*SeriesFeeder, *errs.Error) {
	if deps == nil || ins == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "source feeder requires runtime dependencies and an instrument")
	}
	deps = deps.For(ins)
	f := &SeriesFeeder{Feeder: Feeder{
		Instrument: ins,
		symbols:    deps.Symbols,
		deps:       deps,
		CallBack:   cb,
		tfBars:     make(map[string][]*orm.DataSeries),
		readWarm:   src.Warm,
		actionsAt:  src.Actions,
		adjust: feederAdjust{line: src.Line, mode: src.Mode, appliedMS: math.MinInt64,
			live: deps.isLive()},
	}}
	if src.Warm == nil {
		f.readWarm = func(string, int64, int) ([]*orm.DataSeries, *errs.Error) { return nil, nil }
	}
	f.States = nil
	for _, tf := range tfs {
		f.States = append(f.States, &PairTFCache{TimeFrame: tf, TFSecs: utils2.TFToSecs(tf)})
	}
	return f, nil
}

// Feed processes closed source bars of timeframe tfMS (raw, ascending) as the live and back-test loops do:
// re-anchoring on a factor change, aggregation, callbacks.
func (f *SeriesFeeder) Feed(tfMS int64, rows []*orm.DataSeries) (bool, *errs.Error) {
	return f.onNewData(tfMS, rows)
}
