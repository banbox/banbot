package data

import (
	"math"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// Read-time price adjustment of one feeder (see orm/adjust.go for the maths).
//
// Bars are stored raw. A feeder whose instrument has a factor line adjusts every bar on entry (warm-up reads, the
// base bars of onNewData, the coarse loader, gap recovery), so aggregation, caches and callbacks all work in one
// price space: the one anchored at the newest factor point the feeder has absorbed. Under the default mode (pre)
// that anchor is "now", so the newest bars are returned untouched (ratio 1, raw and tradable) and an instrument
// without factors pays one nil check per batch.
//
// When a factor point takes effect by the time of an incoming bar (an ex-date or a contract roll; in a live run
// also a point that the downloader stored late), the feeder re-anchors before that bar is processed, in the same
// code for back-test and live:
//
//  1. bars of the batch older than the point are fed under the old anchor;
//  2. the AdjEvent of each point is handed to the strategy state (series.StrategyState.ApplyAdjEvent: the contract of a
//     continuous series moves, price levels of the jobs on that instrument are rescaled, their DataHub views
//     reset, observers notified: the order managers restate positions at an ex-date and roll them at a contract
//     roll) and to OnAdjEvent;
//  3. under pre, open aggregation buckets are moved to the new price space, the warm-up cache is dropped, the
//     warm-up window of every warmed timeframe is re-read with the new anchor and replayed with IsWarmUp=true
//     after the indicator environments were reset (no orders during replay);
//  4. the bar that triggered it is processed normally.
//
// Only this feeder's instrument is touched. Under post the history never changes and under none there is no
// adjustment, so neither replays; both still emit the event.
type feederAdjust struct {
	line *orm.FactorLine
	mode int
	// appliedMS is the start of the newest factor point the feeder has absorbed: bars are adjusted relative to
	// it. math.MinInt64 = none yet (factors of 1).
	appliedMS int64
	started   bool
	// live feeders reload the line, at most once per refreshMS of the runtime clock
	live      bool
	checkedMS int64
	// replaying is set while the warm-up is replayed after a change
	replaying bool
}

const adjustRefreshMS = int64(60_000)

func newFeederAdjust(deps *RuntimeDeps, sess *storage.Queries, exs *orm.Instrument) (feederAdjust, *errs.Error) {
	res := feederAdjust{mode: deps.adjMode(exs), appliedMS: math.MinInt64, live: deps.isLive()}
	line, err := adjust.On(sess).GetFactorLine(deps.context(), exs.ID)
	if err != nil {
		return res, err
	}
	res.line = line
	res.checkedMS = deps.timeMS()
	return res, nil
}

// active reports whether the feeder may have to adjust: it has a line, or it is live and one may appear.
func (a *feederAdjust) active() bool {
	return a.live || !a.line.Empty()
}

// setAnchor absorbs every point in effect at ms.
func (a *feederAdjust) setAnchor(ms int64) {
	a.started = true
	if a.line.Empty() {
		return
	}
	if a.line.Points[0].StartMS > ms {
		return
	}
	if at := a.line.At(ms); at.StartMS > a.appliedMS {
		a.appliedMS = at.StartMS
	}
}

// due returns the first unabsorbed point that is in effect at ms.
func (a *feederAdjust) due(ms int64) (orm.AdjPoint, bool) {
	if a.line.Empty() {
		return orm.AdjPoint{}, false
	}
	next, ok := a.line.NextChange(a.appliedMS)
	if !ok || next.StartMS > ms {
		return orm.AdjPoint{}, false
	}
	return next, true
}

// apply adjusts raw rows with the current anchor. Rows whose ratios are 1 are returned as they are.
func (a *feederAdjust) apply(rows []*orm.DataSeries) []*orm.DataSeries {
	if a.line.Empty() || a.mode == core.AdjNone || len(rows) == 0 {
		return rows
	}
	return a.line.Adjust(rows, a.mode, a.appliedMS)
}

func (a *feederAdjust) applyOne(row *orm.DataSeries) *orm.DataSeries {
	if row == nil || a.line.Empty() || a.mode == core.AdjNone {
		return row
	}
	return a.line.Adjust([]*orm.DataSeries{row}, a.mode, a.appliedMS)[0]
}

// adjMode is the adjustment mode of the instrument's market (`markets.<label>.adjust`), pre by default.
func (d *RuntimeDeps) adjMode(ins *orm.Instrument) int {
	if d == nil {
		return core.AdjFront
	}
	if market := d.marketOf(ins); market != nil {
		if cfg := d.configView(); cfg != nil {
			if item := cfg.Markets[market.Label]; item != nil {
				if mode, err := orm.ParseAdjMode(item.Adjust); err == nil {
					return mode
				}
			}
		}
	}
	return core.AdjFront
}

// refreshLine reloads the factor line of a live feeder (the downloader of another process may have stored a new
// point). A failed read keeps the current line: adjustment state must never be dropped on a transient error.
func (f *SeriesFeeder) refreshLine() {
	a := &f.adjust
	if !a.live || f.deps == nil {
		return
	}
	now := f.deps.timeMS()
	if now-a.checkedMS < adjustRefreshMS {
		return
	}
	a.checkedMS = now
	if f.deps.storage() == nil {
		return
	}
	sess, conn, err := f.deps.conn()
	if err != nil {
		f.deps.logger().Warn("reload adjust factors fail", zap.String("pair", f.Symbol), zap.Error(err))
		return
	}
	defer conn.Release()
	if f.symbols != nil {
		sess = catalog.On(sess).WithSeriesCatalog(f.symbols)
	}
	line, err := adjust.On(sess).GetFactorLine(f.deps.context(), f.ID)
	if err != nil {
		f.deps.logger().Warn("reload adjust factors fail", zap.String("pair", f.Symbol), zap.Error(err))
		return
	}
	if line.Empty() && !a.line.Empty() {
		// factors are append-only: an empty answer after a non-empty one is a read that cannot be trusted
		return
	}
	a.line = line
}

// anchorWarmUp prepares the adjustment for a warm-up window ending at curMS. The first warm-up only sets the
// anchor; a later one that crosses a factor point goes through the same re-anchoring as an incoming bar.
func (f *SeriesFeeder) anchorWarmUp(curMS int64) *errs.Error {
	a := &f.adjust
	if !a.active() {
		return nil
	}
	if !a.started {
		a.setAnchor(curMS - 1)
		f.publishLine()
		return nil
	}
	if _, ok := a.due(curMS - 1); ok {
		return f.reAnchor(curMS-1, curMS, true)
	}
	return nil
}

// adjustIncoming re-anchors when a factor point is in effect by the newest incoming bar, and returns the rows
// adjusted with the current anchor. done tells that the rows were already fed (the batch was split at the point).
func (f *SeriesFeeder) adjustIncoming(barTfMSecs int64, rows []*orm.DataSeries) (out, closed []*orm.DataSeries, done bool, err *errs.Error) {
	a := &f.adjust
	f.refreshLine()
	if a.line.Empty() {
		return rows, nil, false, nil
	}
	if !a.started {
		a.setAnchor(rows[0].TimeMS - 1)
	}
	f.publishLine()
	next, ok := a.due(rows[len(rows)-1].TimeMS)
	if !ok {
		return a.apply(rows), nil, false, nil
	}
	// Bars before the point belong to the old price space: feed them first.
	split := 0
	for split < len(rows) && rows[split].TimeMS < next.StartMS {
		split++
	}
	if split > 0 {
		if closed, err = f.ingest(barTfMSecs, rows[:split]); err != nil {
			return nil, closed, true, err
		}
		rows = rows[split:]
	}
	if err = f.reAnchor(rows[0].TimeMS, rows[0].TimeMS, false); err != nil {
		return nil, closed, true, err
	}
	// Re-enter: a later point inside the same batch is handled the same way.
	more, err := f.ingest(barTfMSecs, rows)
	return nil, append(closed, more...), true, err
}

// adjustCoarse is adjustIncoming for a bar of the coarse loader fed on its own (onCoarseData): it re-anchors
// when a factor point is in effect by barMS, so the bar is adjusted with the anchor of its own time.
func (f *SeriesFeeder) adjustCoarse(barMS int64) *errs.Error {
	a := &f.adjust
	if !a.active() {
		return nil
	}
	f.refreshLine()
	if a.line.Empty() {
		return nil
	}
	if !a.started {
		a.setAnchor(barMS - 1)
	}
	f.publishLine()
	if _, ok := a.due(barMS); ok {
		return f.reAnchor(barMS, barMS, false)
	}
	return nil
}

// reAnchor absorbs the factor points in effect at anchorMS: events, rescaling of open buckets and, under pre,
// the replay of the warm-up window ending at warmMS.
func (f *SeriesFeeder) reAnchor(anchorMS, warmMS int64, warmup bool) *errs.Error {
	a := &f.adjust
	events := a.line.Events(f.Instrument, a.appliedMS, anchorMS)
	a.setAnchor(anchorMS)
	if len(events) == 0 {
		return nil
	}
	replay := a.mode == core.AdjFront && len(f.warmNums) > 0
	mode := orm.AdjModeName(a.mode)
	for _, evt := range events {
		evt.Mode = mode
		evt.LevelRatio = evt.PriceRatio
		if a.mode == core.AdjBehind {
			evt.LevelRatio = 1
		}
		evt.Replayed = replay
		evt.Warmup = warmup
		evt.Actions = f.eventActions(evt)
		if f.deps != nil && f.deps.Strategies != nil {
			f.deps.Strategies.ApplyAdjEvent(evt)
		}
		if f.OnAdjEvent != nil {
			f.OnAdjEvent(evt)
		}
	}
	if a.mode != core.AdjFront {
		return nil
	}
	// Move what the feeder still holds in the old price space to the new one, then replay the warm-up. A bar
	// that starts at or after a point is already in its space (a point stored late, after its first bars were
	// fed). An open bucket that starts before such a late point and already holds bars after it is moved as a
	// whole: its open is right, its close is replaced by the next bar.
	for _, evt := range events {
		price, volume := evt.PriceRatio, 1/evt.ShareRatio
		move := func(row *orm.DataSeries) *orm.DataSeries {
			if row == nil || row.TimeMS >= evt.TimeMS {
				return row
			}
			return orm.RescaleSeries(row, price, volume)
		}
		for _, state := range f.States {
			state.Move(move)
		}
	}
	clear(f.tfBars)
	if !replay {
		return nil
	}
	// The replay ends at the last closed bar of each timeframe and moves the simulated clock through the
	// warm-up window: keep the cursors of open buckets and put the clock back afterwards.
	clockMS := f.deps.timeMS()
	cursors := make([]int64, len(f.States))
	for i, state := range f.States {
		cursors[i] = state.SubNextMS
	}
	a.replaying = true
	_, skips, err := f.WarmTfs(warmMS, nil, nil)
	a.replaying = false
	for i, state := range f.States {
		state.SubNextMS = max(state.SubNextMS, cursors[i])
	}
	if !f.deps.isLive() && clockMS > 0 {
		f.deps.setTimeMS(clockMS)
	}
	if err != nil {
		return err
	}
	if len(skips) > 0 {
		f.deps.logger().Warn("warm lacks after adjust", zap.String("items", StrWarmLacks(skips)))
	}
	return nil
}

// eventActions loads the corporate actions whose ex time is the event's, for the consumers that restate
// positions and cash. Best effort: an event is still delivered when they cannot be read.
func (f *SeriesFeeder) eventActions(evt *orm.AdjEvent) []*orm.CorpAction {
	if evt.Kind != orm.AdjEventCorpAction {
		return nil
	}
	if f.actionsAt != nil {
		actions, err := f.actionsAt(evt.Sid, evt.TimeMS)
		if err != nil {
			f.deps.logger().Warn("load corp actions fail", zap.String("pair", f.Symbol), zap.Error(err))
		}
		return actions
	}
	if f.deps == nil || f.deps.storage() == nil {
		return nil
	}
	sess, conn, err := f.deps.conn()
	if err != nil {
		f.deps.logger().Warn("load corp actions fail", zap.String("pair", f.Symbol), zap.Error(err))
		return nil
	}
	defer conn.Release()
	actions, err := adjust.On(sess).ListCorpActions(f.deps.context(), evt.Sid, evt.TimeMS, evt.TimeMS+1)
	if err != nil {
		f.deps.logger().Warn("load corp actions fail", zap.String("pair", f.Symbol), zap.Error(err))
		return nil
	}
	return actions
}

// publishLine tells the strategy state the roll table of a continuous series the feeder runs on, for the
// consumers that reconstruct a roll they saw no event for (series.StrategyState.RollPath).
func (f *SeriesFeeder) publishLine() {
	if f.deps != nil && f.deps.Strategies != nil && f.adjust.line.Continuous() {
		f.deps.Strategies.NoteRollLine(f.ID, f.adjust.line)
	}
}
