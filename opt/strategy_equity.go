package opt

import (
	"cmp"
	"slices"

	"github.com/banbox/banbot/opt/metrics"
	"github.com/banbox/banbot/orm/ormo"
)

// Per-strategy and per-market daily equity of a backtest (detail.json "strategyEquity", metrics.StrategyEquity).
//
// The contribution of a group is the profit of its orders (net of fees and funding, in the order's currency)
// that closed by the day end plus the Profit its open orders show then. It is read at the SAME instant as the
// day close of the account's daily equity (the last logState of each UTC day), from the order books the engine
// already keeps: no K-line is read and no group is replayed, the grid is dailyEquity's own. Per bar the engine
// pays one due() check (integer arithmetic, no allocation); once per day it walks the orders that closed since the
// last snapshot and the open orders. Amounts are held per (strategy, market, currency) in the order's own
// currency and converted to the base currency at the snapshot time, like the account values them.
//
// The open orders' Profit is each order's own mark at that instant, so the open lots of every day are attributed to
// their strategy and market in the same pass. What the account holds beyond the orders' profit (initial capital
// aside) is metrics.StrategyEquity.Unattributed; its exact content is documented there.

type attrKey struct{ strategy, market, currency string }

type daySnapshot struct{ byStrategy, byMarket map[string]float64 }

type strategyEquityTracker struct {
	conv     *ormo.BaseConv
	stepMS   int64 // the smallest observed distance between two logState times: the engine's time step
	lastMS   int64
	histOff  int                 // history orders already folded into realized
	realized map[attrKey]float64 // closed orders' profit by group, native currency
	marketOf map[int64]string    // sid -> market label
	snaps    map[int64]*daySnapshot
}

// dayCloseKey is the key of the DailyUlcer row that closes the UTC day of timeMS (a mark at exactly midnight
// closes the preceding day, see DailyUlcer.Record).
func dayCloseKey(timeMS, startMS int64) int64 {
	day := timeMS / dayMS
	if timeMS > startMS && timeMS%dayMS == 0 {
		day--
	}
	return (day + 1) * dayMS
}

// due reports whether the state at timeMS is the last one of its UTC day, so that its snapshot is the day close.
// The step is learned from the log times themselves; until it is known every call is due.
func (t *strategyEquityTracker) due(timeMS, startMS int64) bool {
	if t.lastMS > 0 {
		if d := timeMS - t.lastMS; d > 0 && (t.stepMS == 0 || d < t.stepMS) {
			t.stepMS = d
		}
	}
	t.lastMS = timeMS
	if t.stepMS == 0 {
		return true
	}
	return dayCloseKey(timeMS+t.stepMS, startMS) != dayCloseKey(timeMS, startMS)
}

func (r *BTResult) strategyEquityTrackerFor() *strategyEquityTracker {
	if r.stratEq == nil {
		r.stratEq = &strategyEquityTracker{realized: map[attrKey]float64{}, marketOf: map[int64]string{}, snaps: map[int64]*daySnapshot{}}
	}
	return r.stratEq
}

// logStrategyEquity snapshots the contributions when timeMS is the last step of a UTC day. Called by logState
// under stateMu.
func (r *BTResult) logStrategyEquity(timeMS int64) {
	t := r.strategyEquityTrackerFor()
	if !t.due(timeMS, r.StartMS) {
		return
	}
	r.snapshotStrategyEquity(t, timeMS)
}

func (r *BTResult) snapshotStrategyEquity(t *strategyEquityTracker, timeMS int64) {
	deps := r.reportRuntimeDeps()
	if deps == nil || deps.Orders == nil {
		return
	}
	hist := r.historyOrders()
	if t.histOff > len(hist) {
		clear(t.realized)
		t.histOff = 0
	}
	openOds, lock := deps.Orders.GetOpenODs(r.reportAccount())
	lock.Lock()
	open := make([]*ormo.InOutOrder, 0, len(openOds))
	for _, od := range openOds {
		if od != nil && od.Status < ormo.InOutStatusFullExit {
			open = append(open, od)
		}
	}
	lock.Unlock()
	if t.conv == nil || t.conv.Base == "" { // a run whose base is not known yet (no wallet, no config) retries
		all := append(slices.Clone(hist), open...)
		slices.SortFunc(all, func(a, b *ormo.InOutOrder) int { return cmp.Compare(a.ID, b.ID) }) // a deterministic fallback base
		t.conv = deps.baseConv(all)
	}
	for _, od := range hist[t.histOff:] {
		t.realized[t.keyOf(deps, od)] += od.Profit
	}
	t.histOff = len(hist)
	native := make(map[attrKey]float64, len(t.realized)+len(open))
	for k, v := range t.realized {
		native[k] = v
	}
	slices.SortFunc(open, func(a, b *ormo.InOutOrder) int { return cmp.Compare(a.ID, b.ID) }) // float sums must not depend on map order
	for _, od := range open {
		native[t.keyOf(deps, od)] += od.Profit
	}
	keys := make([]attrKey, 0, len(native))
	for k := range native {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b attrKey) int {
		return cmp.Or(cmp.Compare(a.strategy, b.strategy), cmp.Compare(a.market, b.market), cmp.Compare(a.currency, b.currency))
	})
	snap := &daySnapshot{byStrategy: map[string]float64{}, byMarket: map[string]float64{}}
	for _, k := range keys {
		base, ok := t.conv.Convert(native[k], k.currency, timeMS)
		if !ok {
			continue // no FX rate: the amount stays unattributed rather than being counted at a guessed rate
		}
		snap.byStrategy[k.strategy] += base
		snap.byMarket[k.market] += base
	}
	t.snaps[dayCloseKey(timeMS, r.StartMS)] = snap
}

func (t *strategyEquityTracker) keyOf(deps *ReportDeps, od *ormo.InOutOrder) attrKey {
	label, ok := t.marketOf[od.Sid]
	if !ok {
		if ins := deps.instrumentOf(od); ins != nil {
			if m := deps.marketOf(ins); m != nil {
				label = m.Label
			}
		}
		t.marketOf[od.Sid] = label
	}
	return attrKey{orDimUnknown(od.Strategy), orDimUnknown(label), od.Currency()}
}

// collectStrategyEquity fills StrategyEquity on the day grid of DailyEquity. It runs after collectUlcer (the grid
// includes the provisional row of the open day); the row of the end time is re-read from the final order state.
// A grid day without a snapshot carries the previous one, like the daily equity carries a day without a mark.
func (r *BTResult) collectStrategyEquity() {
	t := r.strategyEquityTrackerFor()
	rows := r.DailyEquity
	if n := len(rows); n > 0 && r.EndMS > 0 && dayCloseKey(r.EndMS, r.StartMS) == int64(rows[n-1][0]) {
		r.snapshotStrategyEquity(t, r.EndMS)
	}
	currency := ""
	if t.conv != nil {
		currency = t.conv.Base
	}
	b := metrics.NewStrategyEquityBuilder(currency, r.TotalInvest)
	var last *daySnapshot
	for i, row := range rows {
		if s := t.snaps[int64(row[0])]; s != nil && i > 0 {
			last = s
		}
		var byS, byM map[string]float64
		if last != nil && i > 0 {
			byS, byM = last.byStrategy, last.byMarket
		}
		b.AddDay(int64(row[0]), row[1], byS, byM)
	}
	r.StrategyEquity = b.Build()
}
