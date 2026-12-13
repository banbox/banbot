// Package pipeline holds the per-symbol bar assembly shared by back-test replay and live ingress.
//
// A BarAssembler exists once per (instrument, target timeframe). Its input is a run of closed source bars (finer
// or equal to the target timeframe), its output the target bars those complete. It owns the single piece of state
// the conversion needs, the open bucket (WaitBar), plus the cursors that detect holes (SubNextMS) and duplicates
// (NextMS). Which bucket a bar belongs to, and when a bucket is complete, is decided by the instrument calendar
// only, so a 24x7 market, a session market and a market with a daily break all go through the same code.
//
// The assembler never reads a clock, a database or a socket: everything environment specific is behind Env, and
// the live-only heuristics (OpenBarGate) are separate strategy objects. A back-test feeder (pages of stored bars)
// and the live ingress (spider messages) therefore only differ in how they produce source bars; the output is
// identical for the same source stream, which is what the equivalence tests assert.
package pipeline

import (
	"cmp"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

// Policy is the part of the environment that changes how bars are admitted. It is resolved once per feed by the
// owner of the assemblers (FeederSet) and replaces per-call "isolated" / "backtest" checks inside the assemblers.
type Policy struct {
	// Revisable admits bars out of order and revisions of bars already seen (typed, isolated subscriptions): the
	// duplicate filter is off and a newer open bar is not replaced by an older one.
	Revisable bool
	// BatchSynthesis defers source bars that only extend the open bucket until the bucket closes, then merges
	// them in one call. The merge order is the same as bar by bar, so the closed bar is identical; it only avoids
	// re-aggregating the open bucket on every source bar. Plain back-test replay only.
	BatchSynthesis bool
}

// Env is everything an assembler needs from its surroundings.
type Env interface {
	// Prepare reports whether bars may be assembled at all (not cancelled, symbol state present).
	Prepare() *errs.Error
	Calendar() *calendar.Calendar
	// Resample merges rows (of source timeframe fromMS) and the open buckets prev into bars of timeframe tf.
	// It reports whether the last returned bar is complete.
	Resample(tf string, rows []*orm.DataSeries, toMS int64, preFire float64, prev []*orm.DataSeries, fromMS int64, warm bool) ([]*orm.DataSeries, bool, *errs.Error)
	// ReadGap returns the stored source bars [startMS, endMS) of timeframe fetchTF, aggregated into buckets of
	// tf/tfMS. It is the recovery of a hole in the source stream.
	ReadGap(fetchTF string, tf string, tfMS, openMS, endMS int64) ([]*orm.DataSeries, *errs.Error)
	// Rebase re-anchors bars read from storage (raw) to the current price adjustment anchor.
	Rebase(rows []*orm.DataSeries) []*orm.DataSeries
	RebaseOne(row *orm.DataSeries) *orm.DataSeries
}

// BarAssembler builds the bars of one target timeframe of one instrument.
type BarAssembler struct {
	TimeFrame string
	TFSecs    int
	// PhysicalOnly marks a timeframe that is only kept so coarser ones can be built from stored bars; nothing
	// subscribes to it.
	PhysicalOnly bool
	// SubNextMS is the start of the next source bar expected. A source bar that starts later means bars are missing
	// and must be recovered from storage.
	SubNextMS int64
	// NextMS is the start of the next target bar expected: closed bars before it were delivered already.
	NextMS  int64
	WaitBar *orm.DataSeries // the open bucket: its bars so far, not yet closed
	Latest  *orm.DataSeries
	// pend holds source bars of the open bucket that were not merged into WaitBar yet (Policy.BatchSynthesis).
	pend []*orm.DataSeries
	// oldBuf backs the one-element "previous buckets" slice handed to Env.Resample, which does not keep it.
	oldBuf [1]*orm.DataSeries
	// mergeBuf backs the merged run of held and current source bars handed to Env.Resample, which does not keep it.
	mergeBuf []*orm.DataSeries
	// tgt and src cache the bound grids of the target and the source timeframe: the calendar does not change
	// between calls, so each is bound once.
	tgt, src gridCache
}

// gridCache keeps the Grid of one (calendar, timeframe) pair.
type gridCache struct {
	cal *calendar.Calendar
	ms  int64
	g   calendar.Grid
	ok  bool
}

func (c *gridCache) get(cal *calendar.Calendar, ms int64) calendar.Grid {
	if !c.ok || c.cal != cal || c.ms != ms {
		c.cal, c.ms, c.g, c.ok = cal, ms, cal.Bind(ms), true
	}
	return c.g
}

// New returns the assembler of timeframe tf.
func New(tf string) *BarAssembler {
	return &BarAssembler{TimeFrame: tf, TFSecs: utils2.TFToSecs(tf)}
}

// TFMS is the length of a target bar in milliseconds.
func (a *BarAssembler) TFMS() int64 { return int64(a.TFSecs) * 1000 }

// Compare orders assemblers by timeframe length, then name.
func Compare(a, b *BarAssembler) int {
	if order := cmp.Compare(a.TFSecs, b.TFSecs); order != 0 {
		return order
	}
	return cmp.Compare(a.TimeFrame, b.TimeFrame)
}

// Merge aggregates source rows into the open bucket and returns the target bars, and whether the last one is
// complete. fromMS is the timeframe of the source rows.
func (a *BarAssembler) Merge(env Env, rows []*orm.DataSeries, fromMS int64, preFire float64, warm bool) ([]*orm.DataSeries, bool, *errs.Error) {
	var olds []*orm.DataSeries
	if a.WaitBar != nil {
		a.oldBuf[0] = a.WaitBar
		olds = a.oldBuf[:1]
	}
	return env.Resample(a.TimeFrame, rows, a.TFMS(), preFire, olds, fromMS, warm)
}

// Close settles the state after target bars were built: rows are target bars in time order, the last of which is
// complete only if lastOk. It returns the bars that closed and were not delivered before. This is the only place
// the open bucket, the latest bar and the delivery cursor change after a merge.
func (a *BarAssembler) Close(rows []*orm.DataSeries, lastOk bool, cal *calendar.Calendar, pol Policy) []*orm.DataSeries {
	if len(rows) == 0 {
		return nil
	}
	latest := rows[len(rows)-1]
	previousLatest, previousWait := a.Latest, a.WaitBar
	a.Latest = latest
	if pol.Revisable && previousLatest != nil && previousLatest.TimeMS > latest.TimeMS {
		a.Latest = previousLatest
	}
	if a.WaitBar != nil && a.WaitBar.TimeMS < rows[0].TimeMS {
		rows = append([]*orm.DataSeries{a.WaitBar}, rows...)
	}
	a.WaitBar = nil
	finish := rows
	if !lastOk {
		finish = rows[:len(rows)-1]
		a.WaitBar = latest
	}
	if pol.Revisable && previousWait != nil && previousWait.TimeMS > latest.TimeMS {
		a.WaitBar = previousWait
	}
	tfMS := a.TFMS()
	for len(finish) > 0 && finish[0].TimeMS < a.NextMS && !pol.Revisable {
		finish = finish[1:]
	}
	if len(finish) > 0 {
		a.NextMS = max(a.NextMS, a.tgt.get(cal, tfMS).Next(finish[len(finish)-1].TimeMS))
	}
	return finish
}

// Settle is Close for an assembler whose output feeds another pipeline stage (the live ingress): the bars after
// the last complete one stay open, and nothing is filtered, since the stage behind owns the delivery cursor.
func (a *BarAssembler) Settle(rows []*orm.DataSeries, lastOk bool) []*orm.DataSeries {
	if len(rows) == 0 {
		return rows
	}
	a.WaitBar = nil
	if !lastOk {
		a.WaitBar = rows[len(rows)-1]
		rows = rows[:len(rows)-1]
	}
	return rows
}

// FillLacks checks the source bars [startMS, endMS) that are about to be fed for a hole behind the last one fed.
// With a hole it rebuilds the buckets from storage: the open bucket is replaced and the returned bars are the
// ones the hole completed. srcSecs is the source timeframe.
func (a *BarAssembler) FillLacks(env Env, srcSecs int, startMS, endMS int64) ([]*orm.DataSeries, *errs.Error) {
	if err := env.Prepare(); err != nil {
		return nil, err
	}
	if a.SubNextMS == 0 || a.SubNextMS >= startMS {
		a.SubNextMS = max(a.SubNextMS, endMS)
		return nil, nil
	}
	// SubNextMS < startMS: source bars are missing, read them back.
	tfMS := a.TFMS()
	// Read the sub-bars of the bucket the first missing bar belongs to from where that bucket opens (before its
	// label when a daily bar starts with a night session).
	cal := env.Calendar()
	grid := a.tgt.get(cal, tfMS)
	openMS := grid.Open(grid.Align(a.SubNextMS))
	oldBars, err := env.ReadGap(utils2.SecsToTF(srcSecs), a.TimeFrame, tfMS, openMS, startMS)
	if err != nil {
		return nil, err
	}
	var done []*orm.DataSeries
	a.WaitBar = nil
	if len(oldBars) > 0 {
		a.WaitBar = oldBars[len(oldBars)-1]
		done = oldBars[:len(oldBars)-1]
	}
	a.SubNextMS = endMS
	return done, nil
}

// Feed turns source bars of timeframe srcMS into target bars: it recovers a hole before the first bar, merges the
// bars into the open bucket and returns the resulting target bars (the last one is complete only if lastDone).
// With Policy.BatchSynthesis a lone source bar that only extends the open bucket is held back instead
// (deferred): nothing is returned and the bar is merged with its successors when the bucket closes. The caller
// runs Close on the result.
func (a *BarAssembler) Feed(env Env, src []*orm.DataSeries, srcMS int64, preFire float64, warm bool, pol Policy) (agg []*orm.DataSeries, lastDone, deferred bool, err *errs.Error) {
	cal := env.Calendar()
	subEndMS := a.src.get(cal, srcMS).Next(src[len(src)-1].TimeMS)
	waitBefore := a.WaitBar
	olds, err := a.FillLacks(env, int(srcMS/1000), src[0].TimeMS, subEndMS)
	if err != nil {
		return nil, false, false, err
	}
	if a.WaitBar != waitBefore {
		// rebuilt from stored (raw) bars
		a.WaitBar = env.RebaseOne(a.WaitBar)
	}
	olds = env.Rebase(olds)
	if a.WaitBar != waitBefore {
		// Gap recovery rebuilt the open bucket from stored bars, which already include the deferred rows.
		a.pend = nil
	}
	tfMS := a.TFMS()
	if len(olds) == 0 && pol.BatchSynthesis && a.extendsOpenBucket(src, tfMS, srcMS, preFire, cal) {
		a.pend = append(a.pend, src[0])
		return nil, false, true, nil
	}
	if len(a.pend) > 0 {
		a.mergeBuf = append(append(a.mergeBuf[:0], a.pend...), src...)
		src, a.pend = a.mergeBuf, a.pend[:0]
	}
	if a.WaitBar != nil {
		if olds == nil {
			a.oldBuf[0] = a.WaitBar
			olds = a.oldBuf[:1]
		} else {
			olds = append(olds, a.WaitBar)
		}
	}
	agg, lastDone, err = env.Resample(a.TimeFrame, src, tfMS, preFire, olds, srcMS, warm)
	if err != nil {
		return nil, false, false, err
	}
	return agg, lastDone, false, nil
}

// Move replaces the open bucket, the latest bar and the held source bars with fn of each (a price re-anchor).
func (a *BarAssembler) Move(fn func(*orm.DataSeries) *orm.DataSeries) {
	a.WaitBar, a.Latest = fn(a.WaitBar), fn(a.Latest)
	for i, row := range a.pend {
		a.pend[i] = fn(row)
	}
}

// Pending is the number of source bars held back by batch synthesis.
func (a *BarAssembler) Pending() int { return len(a.pend) }

// extendsOpenBucket reports whether the source bar only extends the open bucket of the assembler without
// finishing it, so that aggregating it can wait until the bucket closes. Re-aggregating the whole open bucket on
// every source bar costs O(bar count) per bucket for a result nobody reads: an unfinished bucket is only kept in
// WaitBar and the next call resumes from it. The assembler must already hold the open bucket the bar belongs to.
func (a *BarAssembler) extendsOpenBucket(rows []*orm.DataSeries, toMS int64, fromMS int64, preFire float64, cal *calendar.Calendar) bool {
	if a.WaitBar == nil || len(rows) != 1 {
		return false
	}
	start, finishes, ok := orm.OHLCVBucketStep(rows[0], preFire, a.tgt.get(cal, toMS), a.src.get(cal, fromMS))
	return ok && !finishes && start == a.WaitBar.TimeMS
}
