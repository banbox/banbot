package orm

import (
	"context"
	"math"
	"sort"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// Downloading corporate actions and building the adjustment line of an ordinary instrument.
//
// The line is append-only. Every sync continues from the newest stored point (F_last, S_last) and adds points
// after it; nothing stored is rewritten. What a sync cannot decide yet is left for a later sync, and what it
// finds in disagreement with stored data is reported, not repaired.
//
//   - Price factor, venue with banexg.AdjFactorFetcher: the venue's factors are the price factors. Only their
//     ratios are used: the venue's series is rescaled so that it passes through the newest stored point
//     (F(t) = F_last * v(t) / v(t_last)), which keeps the line continuous whatever level the venue publishes and
//     however it restates old values. On the first sync the line is scaled to be 1 before its first change.
//   - Price factor, any other venue: derived from the stored corporate actions and the stored raw daily closes
//     with banexg.AdjFactorsFromActions. An ex-date whose preceding close is not known to be stored stops the
//     derivation: it and every later date wait for a later sync.
//   - Share factor: always from the stored actions (split * ratio, rights issue * (1 + ratio)).
//
// A sync that fails on the venue (network, banexg CodeNotSupport) leaves the stored data untouched.

// Sources of the price factors of a sync (AdjSyncResult.Source).
const (
	AdjSourceVendor  = "vendor"
	AdjSourceActions = "actions"
)

// CorpActionSyncResult is the outcome of SyncCorpActions.
type CorpActionSyncResult struct {
	Fetched int // actions returned by the venue
	Written int // rows written: new or changed actions
	Skipped int // actions the venue returned that are not usable (unknown type, no ratio or amount)
}

// AdjMismatch is an ex-date on which the venue's price factor and the corporate actions disagree. Steps are the
// growth of the cumulative factor on that date (price before / theoretical price after), 1 when the source has
// no change there. The venue's factor is what is stored.
type AdjMismatch struct {
	StartMS int64
	Vendor  float64
	Derived float64
}

// AdjSyncResult is the outcome of SyncAdjFactors.
type AdjSyncResult struct {
	Source     string        // AdjSourceVendor or AdjSourceActions
	Added      []AdjPoint    // points appended to the line
	Conflicts  []AdjConflict // stored points that disagree with what this sync computed for their time, kept
	Mismatches []AdjMismatch // new ex-dates on which venue factors and corporate actions disagree
	Pending    []int64       // ex times left for a later sync, ascending
}

// AdjustmentSyncResult is the outcome of SyncAdjustments. Actions is nil when the venue has no corporate actions.
type AdjustmentSyncResult struct {
	Actions *CorpActionSyncResult
	Factors *AdjSyncResult
}

// adjDailyBars reads the stored raw 1d bars of ins that start before endMS, ascending. StorageHooks.AdjDailyBars
// replaces it in tests without bar tables.
func adjDailyBars(_ context.Context, q *Queries, ins *Instrument, endMS int64) ([]*banexg.Kline, *errs.Error) {
	if fn := Attached[adjSyncHooks](q.storage).DailyBars; fn != nil {
		return fn(context.Background(), q, ins, endMS)
	}
	rows, err := q.Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: "1d", StartMS: 1, EndMS: endMS, Limit: 0, WithUnfinished: false})
	if err != nil {
		return nil, err
	}
	bars, err_ := SeriesToKLines(rows, ins)
	if err_ != nil {
		return nil, errs.New(core.ErrInvalidBars, err_)
	}
	return bars, nil
}

// adjKnownDailyRanges returns the parts of [startMS, endMS) for which the 1d bars of ins are known: downloaded,
// or downloaded and found empty. StorageHooks.AdjKnownDailyRanges replaces it in tests.
func adjKnownDailyRanges(ctx context.Context, q *Queries, ins *Instrument, startMS, endMS int64) ([]MSRange, *errs.Error) {
	if fn := Attached[adjSyncHooks](q.storage).KnownDailyRanges; fn != nil {
		return fn(ctx, q, ins, startMS, endMS)
	}
	rows, err := q.ListSRanges(ctx, ins.ID, ins.BarTable("1d"), "1d", startMS, endMS)
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	known := make([]MSRange, 0, len(rows))
	for _, row := range rows {
		if row.StopMs > row.StartMs {
			known = append(known, MSRange{Start: row.StartMs, Stop: row.StopMs})
		}
	}
	return mergeMSRanges(known), nil
}

func syncNowMS(q *Queries, untilMS int64) int64 {
	if untilMS > 0 {
		return untilMS
	}
	return q.klineRuntimeOptions().nowMS()
}

// SyncCorpActions downloads the corporate actions of ins with ex time in [sinceMS, untilMS] (untilMS <= 0: no
// upper bound, announced future ex-dates included) from a venue with banexg.CorpActionFetcher and upserts them.
// Several actions of one type on one ex-date are stored as one: dividends add up, split ratios multiply, rights
// issues combine into one issue at the average price. Actions the venue no longer lists are not removed.
// A venue without the capability returns errs.CodeNotSupport.
func SyncCorpActions(ctx context.Context, q *Queries, exchange banexg.BanExchange, ins *Instrument, sinceMS, untilMS int64) (*CorpActionSyncResult, *errs.Error) {
	if ins == nil || ins.ID <= 0 {
		return nil, errs.NewMsg(errs.CodeParamRequired, "sync corporate actions: a stored instrument is required")
	}
	fetcher, err := exg.Require[banexg.CorpActionFetcher](exchange)
	if err != nil {
		return nil, err
	}
	fetched, err := fetcher.FetchCorpActions(ins.Symbol, sinceMS, max(untilMS, 0), nil)
	if err != nil {
		return nil, err
	}
	res := &CorpActionSyncResult{Fetched: len(fetched)}
	merged := make(map[CorpActionKey]*CorpAction, len(fetched))
	for _, src := range fetched {
		if src == nil || src.ExTime < sinceMS || (untilMS > 0 && src.ExTime > untilMS) {
			res.Skipped++
			continue
		}
		item := &CorpAction{Sid: ins.ID, ExMS: src.ExTime, Type: src.Type, Ratio: src.Ratio, Cash: src.Cash,
			Currency: src.Currency, PayMS: src.PayTime}
		if item.Type == CorpDividend {
			item.Ratio = 0
		} else if item.Type == CorpSplit {
			item.Cash = 0
		}
		if item.validate() != nil {
			res.Skipped++
			continue
		}
		old := merged[item.Key()]
		if old == nil {
			merged[item.Key()] = item
			continue
		}
		switch item.Type {
		case CorpDividend:
			old.Cash += item.Cash
		case CorpSplit:
			old.Ratio *= item.Ratio
		case CorpRights:
			old.Cash = (old.Cash*old.Ratio + item.Cash*item.Ratio) / (old.Ratio + item.Ratio)
			old.Ratio += item.Ratio
		}
		old.PayMS = max(old.PayMS, item.PayMS)
		if old.Currency == "" {
			old.Currency = item.Currency
		}
	}
	items := make([]*CorpAction, 0, len(merged))
	for _, item := range merged {
		items = append(items, item)
	}
	res.Written, err = q.SaveCorpActions(ctx, items)
	return res, err
}

// SyncAdjFactors extends the adjustment line of an ordinary instrument up to untilMS (<= 0: the runtime clock)
// from the venue's factors, or from the stored corporate actions when the venue publishes none, as described at
// the top of this file. Run SyncCorpActions first: the share factor, and the derived price factor, only know the
// stored actions.
func SyncAdjFactors(ctx context.Context, q *Queries, exchange banexg.BanExchange, ins *Instrument, untilMS int64) (*AdjSyncResult, *errs.Error) {
	if ins == nil || ins.ID <= 0 {
		return nil, errs.NewMsg(errs.CodeParamRequired, "sync adjustment factors: a stored instrument is required")
	}
	untilMS = syncNowMS(q, untilMS)
	stored, err_ := q.GetAdjFactors(ctx, ins.ID)
	if err_ != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err_)
	}
	line := factorLineOfRows(ins.ID, stored, nil)
	if line.Continuous() {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "sync adjustment factors: %s is a continuous series, its factors come from the roll calculator", ins.Symbol)
	}
	last := AdjPoint{Factor: 1, Share: 1}
	if n := len(line.Points); n > 0 {
		last = line.Points[n-1]
	}
	actions, err := q.ListCorpActions(ctx, ins.ID, 0, untilMS+1)
	if err != nil {
		return nil, err
	}
	plan := &adjSyncPlan{ctx: ctx, q: q, ins: ins, line: line, last: last, untilMS: untilMS,
		byDate: make(map[int64][]*CorpAction)}
	for _, act := range actions {
		plan.byDate[act.ExMS] = append(plan.byDate[act.ExMS], act)
		if act.ExMS > last.StartMS && (len(plan.dates) == 0 || plan.dates[len(plan.dates)-1] != act.ExMS) {
			plan.dates = append(plan.dates, act.ExMS)
		}
	}
	res := &AdjSyncResult{Source: AdjSourceActions}
	var points []AdjPoint
	if fetcher, ok := exg.Capability[banexg.AdjFactorFetcher](exchange); ok {
		res.Source = AdjSourceVendor
		points, err = plan.fromVendor(fetcher, res)
	} else {
		points, err = plan.fromActions(res)
	}
	if err != nil {
		return nil, err
	}
	if len(points) > 0 {
		appended, err := q.AppendAdjFactors(ctx, ins.ID, points)
		if appended != nil {
			res.Added = appended.Added
			res.Conflicts = append(res.Conflicts, appended.Conflicts...)
		}
		if err != nil {
			return res, err
		}
	}
	for _, c := range res.Conflicts {
		log.Warn("stored adjustment factor disagrees with the venue, kept", zap.String("symbol", ins.Symbol),
			zap.Int32("sid", ins.ID), zap.String("conflict", c.String()))
	}
	for _, m := range res.Mismatches {
		log.Warn("venue adjustment factor disagrees with corporate actions", zap.String("symbol", ins.Symbol),
			zap.Int32("sid", ins.ID), zap.Int64("ex_ms", m.StartMS), zap.Float64("vendor_step", m.Vendor),
			zap.Float64("derived_step", m.Derived))
	}
	return res, nil
}

// SyncAdjustments downloads the corporate actions of ins from the newest stored factor point on (everything on
// the first sync) and then extends its adjustment line. A venue without corporate actions is not an error when
// it publishes factors.
func SyncAdjustments(ctx context.Context, q *Queries, exchange banexg.BanExchange, ins *Instrument, untilMS int64) (*AdjustmentSyncResult, *errs.Error) {
	if ins == nil || ins.ID <= 0 {
		return nil, errs.NewMsg(errs.CodeParamRequired, "sync adjustments: a stored instrument is required")
	}
	stored, err_ := q.GetAdjFactors(ctx, ins.ID)
	if err_ != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err_)
	}
	sinceMS := int64(0)
	if n := len(stored); n > 0 {
		// Actions on the newest stored ex-date are fetched again: a venue may complete a date it listed partly.
		sinceMS = stored[n-1].StartMs
	}
	res := &AdjustmentSyncResult{}
	var err *errs.Error
	// Future ex-dates are stored as soon as they are announced. They enter the line when their date is reached.
	res.Actions, err = SyncCorpActions(ctx, q, exchange, ins, sinceMS, 0)
	if err != nil {
		if err.Code != errs.CodeNotSupport || !exg.Supports[banexg.AdjFactorFetcher](exchange) {
			return res, err
		}
		res.Actions = nil
	}
	res.Factors, err = SyncAdjFactors(ctx, q, exchange, ins, untilMS)
	return res, err
}

type adjSyncPlan struct {
	ctx     context.Context
	q       *Queries
	ins     *Instrument
	line    *FactorLine
	last    AdjPoint // newest stored point, {1, 1} at time 0 when there is none
	untilMS int64
	byDate  map[int64][]*CorpAction // every stored action up to untilMS by ex time
	dates   []int64                 // ex times after last, ascending

	bars     []*banexg.Kline
	barsRead bool
}

// shareStep is what the share factor is multiplied by on an ex-date.
func shareStep(actions []*CorpAction) float64 {
	step := 1.0
	for _, act := range actions {
		switch act.Type {
		case CorpSplit:
			if act.Ratio > 0 {
				step *= act.Ratio
			}
		case CorpRights:
			if act.Ratio > 0 {
				step *= 1 + act.Ratio
			}
		}
	}
	return step
}

// priceStep derives what the price factor is multiplied by on the ex-date exMS from the actions of that date and
// the close before it. ok is false when that close is not known to be stored: there is no bar before the date,
// or between the last bar and the date lies a stretch with trading whose bars were never downloaded.
func (p *adjSyncPlan) priceStep(exMS int64) (step float64, ok bool, err *errs.Error) {
	if !p.barsRead {
		endMS := exMS
		if n := len(p.dates); n > 0 {
			endMS = max(endMS, p.dates[n-1])
		}
		if p.bars, err = adjDailyBars(p.ctx, p.q, p.ins, endMS); err != nil {
			return 0, false, err
		}
		p.barsRead = true
	}
	idx := sort.Search(len(p.bars), func(i int) bool { return p.bars[i].Time >= exMS })
	if idx == 0 || !(p.bars[idx-1].Close > 0) {
		return 0, false, nil
	}
	prev := p.bars[idx-1]
	known, err := adjKnownDailyRanges(p.ctx, p.q, p.ins, prev.Time, exMS)
	if err != nil {
		return 0, false, err
	}
	cal := p.q.calendarOf(p.ins)
	for _, gap := range subtractMSRanges(MSRange{Start: prev.Time, Stop: exMS}, known) {
		if mayTradeIn(cal, gap) {
			return 0, false, nil
		}
	}
	src := make([]*banexg.CorpAction, 0, len(p.byDate[exMS]))
	for _, act := range p.byDate[exMS] {
		src = append(src, &banexg.CorpAction{Symbol: p.ins.Symbol, Type: act.Type, ExTime: act.ExMS, Ratio: act.Ratio,
			Cash: act.Cash, Currency: act.Currency, PayTime: act.PayMS})
	}
	// The actions of one date start from factor 1, so the single result is the step of the date. No result
	// means the actions do not move the price (or cannot: a payout that is not below the close).
	if factors := banexg.AdjFactorsFromActions(p.bars[:idx], src); len(factors) > 0 {
		return factors[len(factors)-1].Factor, true, nil
	}
	return 1, true, nil
}

// mayTradeIn reports whether bars can be missing inside gap, a stretch not covered by the downloaded ranges:
// true unless the calendar knows the whole stretch and has no trading in it.
func mayTradeIn(cal interface {
	Full() bool
	Covers(int64) bool
	IsOpen(int64) bool
	NextOpen(int64) (int64, bool)
}, gap MSRange) bool {
	if gap.Stop <= gap.Start {
		return false
	}
	if cal.Full() || !cal.Covers(gap.Start) || !cal.Covers(gap.Stop-1) || cal.IsOpen(gap.Start) {
		return true
	}
	next, ok := cal.NextOpen(gap.Start)
	return ok && next < gap.Stop
}

// fromActions derives the new points from the stored actions, date by date, until a date cannot be derived.
func (p *adjSyncPlan) fromActions(res *AdjSyncResult) ([]AdjPoint, *errs.Error) {
	// The newest stored point against the actions stored for its date now: a venue may have completed or
	// corrected that date since the point was written.
	if n := len(p.line.Points); n > 0 && len(p.byDate[p.last.StartMS]) > 0 {
		before := AdjPoint{Factor: 1, Share: 1}
		if n > 1 {
			before = p.line.Points[n-2]
		}
		step, ok, err := p.priceStep(p.last.StartMS)
		if err != nil {
			return nil, err
		}
		want := AdjPoint{StartMS: p.last.StartMS, Factor: before.factor() * step,
			Share: before.share() * shareStep(p.byDate[p.last.StartMS])}
		if ok && (!sameFactorValue(want.Factor, p.last.factor(), p.q.storage.adjConflictTolerance()) ||
			!sameFactorValue(want.Share, p.last.share(), p.q.storage.adjConflictTolerance())) {
			res.Conflicts = append(res.Conflicts, AdjConflict{StartMS: p.last.StartMS, Stored: p.last, Got: want})
		}
	}
	var points []AdjPoint
	cur := p.last
	for i, exMS := range p.dates {
		step, ok, err := p.priceStep(exMS)
		if err != nil {
			return nil, err
		}
		if !ok {
			res.Pending = append(res.Pending, p.dates[i:]...)
			break
		}
		cur = AdjPoint{StartMS: exMS, Factor: cur.factor() * step, Share: cur.share() * shareStep(p.byDate[exMS])}
		points = append(points, cur)
	}
	return points, nil
}

// fromVendor builds the new points from the venue's factors and the stored actions.
func (p *adjSyncPlan) fromVendor(fetcher banexg.AdjFactorFetcher, res *AdjSyncResult) ([]AdjPoint, *errs.Error) {
	fetch := func(sinceMS int64) ([]*banexg.AdjFactor, *errs.Error) {
		items, err := fetcher.FetchAdjFactors(p.ins.Symbol, sinceMS, p.untilMS, nil)
		if err != nil {
			return nil, err
		}
		out := make([]*banexg.AdjFactor, 0, len(items))
		for _, item := range items {
			if item != nil && item.Factor > 0 && !math.IsInf(item.Factor, 0) && item.Time <= p.untilMS {
				out = append(out, item)
			}
		}
		sort.SliceStable(out, func(i, j int) bool { return out[i].Time < out[j].Time })
		return out, nil
	}
	hasStored := !p.line.Empty()
	vendor, err := fetch(p.last.StartMS)
	if err != nil {
		return nil, err
	}
	newer := func(items []*banexg.AdjFactor) bool {
		return len(items) > 0 && items[len(items)-1].Time > p.last.StartMS
	}
	if hasStored && newer(vendor) && vendor[0].Time > p.last.StartMS {
		// The answer does not say what the venue's factor is at the newest stored point: ask for its history.
		if vendor, err = fetch(0); err != nil {
			return nil, err
		}
	}
	if len(vendor) == 0 {
		// The venue has nothing for the period, so no ex-date after the stored line can be confirmed by it.
		res.Pending = append(res.Pending, p.dates...)
		return nil, nil
	}
	// base is the venue's level that corresponds to factor 1 of the stored line.
	firstIsEvent := len(p.byDate[vendor[0].Time]) > 0
	anchor := 0.0
	for _, item := range vendor {
		if item.Time > p.last.StartMS {
			break
		}
		anchor = item.Factor
	}
	if anchor == 0 {
		// No value of the venue is in effect at the newest stored point (or nothing is stored). Its first
		// value is a change from 1 when a stored action has that ex time, and else the level its series starts
		// at, which carries no adjustment.
		anchor = vendor[0].Factor
		if firstIsEvent {
			anchor = 1
		}
	}
	base := anchor / p.last.factor()
	// Stored history against the venue's current answer, wherever the answer reaches back.
	prev := 0.0
	for _, item := range vendor {
		if item.Time > p.last.StartMS {
			break
		}
		changed := prev == 0 || !sameFactorValue(prev, item.Factor, adjSameTolerance)
		prev = item.Factor
		if !changed || !hasStored {
			continue
		}
		at := p.line.At(item.Time)
		if !sameFactorValue(at.factor(), item.Factor/base, p.q.storage.adjConflictTolerance()) {
			res.Conflicts = append(res.Conflicts, AdjConflict{StartMS: item.Time, Stored: at,
				Got: AdjPoint{StartMS: item.Time, Factor: item.Factor / base, Share: at.share()}})
		}
	}
	// New price changes of the venue, and the last time its answer covers.
	priceAt := make(map[int64]float64)
	var times []int64
	cur := p.last.factor()
	coveredMS := vendor[len(vendor)-1].Time
	for _, item := range vendor {
		if item.Time <= p.last.StartMS {
			continue
		}
		if f := item.Factor / base; !sameFactorValue(cur, f, adjSameTolerance) {
			priceAt[item.Time], cur = f, f
			times = append(times, item.Time)
		}
	}
	for _, exMS := range p.dates {
		if _, ok := priceAt[exMS]; !ok {
			times = append(times, exMS)
		}
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	var points []AdjPoint
	state := p.last
	for i, ms := range times {
		acts := p.byDate[ms]
		if len(acts) > 0 && ms > coveredMS {
			// The venue's answer ends before this ex-date: its factor for the date is not published yet.
			for _, rest := range times[i:] {
				if len(p.byDate[rest]) > 0 {
					res.Pending = append(res.Pending, rest)
				}
			}
			break
		}
		next := AdjPoint{StartMS: ms, Factor: state.factor(), Share: state.share() * shareStep(acts)}
		if f, ok := priceAt[ms]; ok {
			next.Factor = f
		}
		if len(acts) > 0 {
			derived, ok, err := p.priceStep(ms)
			if err != nil {
				return nil, err
			}
			if vendorStep := next.Factor / state.factor(); ok && !sameFactorValue(vendorStep, derived, p.q.storage.adjCheckTolerance()) {
				res.Mismatches = append(res.Mismatches, AdjMismatch{StartMS: ms, Vendor: vendorStep, Derived: derived})
			}
		}
		points = append(points, next)
		state = next
	}
	return points, nil
}

// adjSyncHooks are the test seams of the adjustment sync: DailyBars replaces the read of the stored raw 1d bars
// of ins that start before endMS (ascending); KnownDailyRanges the parts of [startMS, endMS) whose 1d bars are
// known. They stand in for the derivation reads in tests without bar tables.
type adjSyncHooks struct {
	DailyBars        func(ctx context.Context, q *Queries, ins *Instrument, endMS int64) ([]*banexg.Kline, *errs.Error)
	KnownDailyRanges func(ctx context.Context, q *Queries, ins *Instrument, startMS, endMS int64) ([]MSRange, *errs.Error)
}
