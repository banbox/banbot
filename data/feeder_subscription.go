package data

import (
	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg/errs"
)

// AdoptLine replaces the feeder's line by a newer one of the same instrument. Factor lines are append-only: a
// line with fewer points than the current one is a stale read and is ignored.
func (f *SeriesFeeder) AdoptLine(line *orm.FactorLine) {
	a := &f.Adjust
	if line.Empty() || (!a.Line.Empty() && len(line.Points) < len(a.Line.Points)) {
		return
	}
	a.Line = line
}

func (f *SeriesFeeder) BindSubscriptionIngress(deps *RuntimeDeps, symbols *catalog.Catalog, callback FnDataSeries) {
	// keep the feeder on the data venue of its instrument's market
	deps = deps.For(f.Instrument)
	f.Deps, f.Symbols, f.CallBack = deps, symbols, callback
	if f.Hour != nil {
		f.Hour.Deps, f.Hour.Symbols = deps, symbols
	}
	// Live series dispatch already flushes each completed decision grid.
	f.OnEnvEnd = func(*orm.DataSeries) {}
}

func (f *SeriesFeeder) BindSubscriptionEnvEnd(callback FuncEnvEnd) { f.OnEnvEnd = callback }

// The revision mapper consumes the same typed projection as the final callback.
// Enrich before revision admission, then reuse these rows through aggregation
// and dispatch so a late OHLCV-only packet needs only one storage read.
func (f *SeriesFeeder) EnrichSubscriptionInput(timeframe string, rows []*orm.DataSeries) ([]*orm.DataSeries, *errs.Error) {
	return EnrichStoredKlineFieldsWithRuntimeDepsAndReader(f.Deps, f.Instrument, timeframe, rows, f.ReadKlineFields, f.SubscriptionFields[timeframe])
}

func (f *SeriesFeeder) SubscriptionRevisionView(row *orm.DataSeries) *orm.DataSeries {
	view := *f.Adjust.ApplyOne(row)
	view.IsWarmUp = false
	return &view
}

func (f *SeriesFeeder) SetKlineSubscriptionFields(subs []source.Subscription) {
	if f.SubscriptionFields == nil {
		f.SubscriptionFields = make(map[string][]string)
	}
	for _, sub := range subs {
		f.SubscriptionFields[sub.TimeFrame] = orm.MergeSeriesFields(orm.DefaultKlineFields(), f.SubscriptionFields[sub.TimeFrame], sub.Fields, sub.SeriesFields)
	}
	if f.Hour != nil {
		f.Hour.SubscriptionFields = f.SubscriptionFields
	}
}
