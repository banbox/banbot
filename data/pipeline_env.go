package data

import (
	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

// barEnv is the pipeline.Env of one instrument: the runtime it assembles bars in and, for a feeder, the price
// adjustment its open buckets are kept in.
type barEnv struct {
	deps   *RuntimeDeps
	exs    *orm.Instrument
	adjust *feederAdjust // nil: bars are not adjusted (the live ingress stage in front of the feeders)
	// readGap replaces the read of stored source bars of a hole; nil reads the database.
	readGap func(tf string, startMS, endMS int64) ([]*orm.DataSeries, *errs.Error)
}

var _ pipeline.Env = (*barEnv)(nil)

// env returns the pipeline environment of the feeder.
func (f *Feeder) env() *barEnv {
	e := &f.envVal
	e.deps, e.exs, e.adjust, e.readGap = f.deps, f.Instrument, &f.adjust, f.readGap
	return e
}

// Prepare reports whether gap recovery may run: the runtime is live and knows the instrument.
func (e *barEnv) Prepare() *errs.Error {
	deps := e.deps
	if deps == nil {
		return errs.NewMsg(core.ErrBadConfig, "gap recovery requires explicit runtime dependencies")
	}
	if err := deps.context().Err(); err != nil {
		return errs.New(errs.CodeCancel, err)
	}
	if deps.Symbols == nil {
		return errs.NewMsg(core.ErrInvalidSymbol, "runtime symbol state is required for gap recovery")
	}
	_, err := gapRecoverySymbol(deps.Symbols, e.exs)
	return err
}

func (e *barEnv) Calendar() *calendar.Calendar { return e.exs.Calendar() }

func (e *barEnv) Resample(tf string, rows []*orm.DataSeries, toMS int64, preFire float64, prev []*orm.DataSeries,
	fromMS int64, warm bool) ([]*orm.DataSeries, bool, *errs.Error) {
	return buildAggSeriesWithRuntimeDeps(e.deps, e.exs, tf, rows, toMS, preFire, prev, fromMS, false, warm)
}

// ReadGap reads the stored bars of fetchTF in [openMS, endMS) of the symbol as the runtime catalog knows it, and
// aggregates them into buckets of tf.
func (e *barEnv) ReadGap(fetchTF, tf string, tfMS, openMS, endMS int64) ([]*orm.DataSeries, *errs.Error) {
	exs, err := gapRecoverySymbol(e.deps.Symbols, e.exs)
	if err != nil {
		return nil, err
	}
	var preRows []*orm.DataSeries
	if e.readGap != nil {
		preRows, err = e.readGap(fetchTF, openMS, endMS)
	} else {
		_, preRows, err = autoFetchOhlcvWithRuntimeDeps(e.deps, exs, fetchTF, openMS, endMS)
	}
	if err != nil || len(preRows) == 0 {
		return nil, err
	}
	fromMS := int64(utils2.TFToSecs(fetchTF) * 1000)
	oldBars, _, err := buildAggSeriesWithRuntimeDeps(e.deps, exs, tf, preRows, tfMS, 0, nil, fromMS, false)
	return oldBars, err
}

func (e *barEnv) Rebase(rows []*orm.DataSeries) []*orm.DataSeries {
	if e.adjust == nil {
		return rows
	}
	return e.adjust.apply(rows)
}

func (e *barEnv) RebaseOne(row *orm.DataSeries) *orm.DataSeries {
	if e.adjust == nil {
		return row
	}
	return e.adjust.applyOne(row)
}

// feederPolicy resolves how the assemblers of a feeder admit bars, once per feeder. A feeder of an isolated
// subscription receives typed rows that can be corrections of bars it already saw, so its assemblers are
// revisable and it does not move the shared simulated clock. Plain back-test replay merges bars of an open
// bucket in batches. A back-test reference instrument is fed like any other but never moves the clock.
func feederPolicy(d *RuntimeDeps, backtest, live, reference bool) (pol pipeline.Policy, ownsClock bool) {
	isolated := d != nil && d.IsolatedSubscriptions
	pol.Revisable = isolated
	pol.BatchSynthesis = backtest && !isolated
	ownsClock = !reference && !isolated
	return pol, ownsClock
}
