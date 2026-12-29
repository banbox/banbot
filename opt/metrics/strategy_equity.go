package metrics

import (
	"math"
	"slices"
	"sort"
)

// StrategyEquitySchemaVersion is the schema_version of the StrategyEquity block (detail.json "strategyEquity", the
// live/paper reader of biz/trader.ReadStrategyEquity).
const StrategyEquitySchemaVersion = 1

// StrategyEquitySumRule is the documented sum rule, written into every block.
const StrategyEquitySumRule = "equity[i] = initial + sum(strategies.series[*][i]) + strategies.unattributed[i] = initial + sum(markets.series[*][i]) + markets.unattributed[i]"

// UnknownDim titles the series of orders without a strategy name or a resolved market.
const UnknownDim = "unknown"

// StrategyEquity is the daily contribution of every strategy and every market to the account equity, on the day
// grid of the account's daily equity (backtest: detail.json dailyEquity; live: the UTC days of the bot curve).
//
// Series values are cumulative contributions in the base currency: the net profit (fees, funding and interest of
// the order included) of the strategy's orders closed by the day end, plus the profit the strategy's open orders
// show at the day end. They are not equity levels: add Initial for that. Per dimension
//
//	equity[i] = initial + sum(series[k][i]) + unattributed[i]
//
// holds exactly by construction, Unattributed being the remainder. The open lots' profit of a day is attributed to
// the strategy and market of each order (backtest: the order books at the day close; live/paper: the split stored
// with the equity snapshot), so Unattributed holds only what no order owns:
//
//   - backtest (account equity): deposits, withdrawals, transfers; interest on idle cash; fees or funding that no
//     order carries; FX revaluation of non-base cash; a currency without an FX rate; equity zeroed by a liquidation;
//     float rounding;
//   - live/paper (the bot curve, deposits are not in it): float rounding; orders missing from or rewritten in the
//     order store after the snapshot; the open profit of days with several open groups in snapshots written before
//     the split existed (EquitySnapshot.OpenAttr == nil).
type StrategyEquity struct {
	SchemaVersion int     `json:"schema_version"`
	Currency      string  `json:"currency"`
	Initial       float64 `json:"initial"`
	// Dates are the UTC day-end timestamps (ms) of the grid; the same as the first column of dailyEquity.
	Dates []int64 `json:"dates"`
	// Equity is the account equity of each date (the second column of dailyEquity).
	Equity     []float64 `json:"equity"`
	Strategies EquityDim `json:"strategies"`
	Markets    EquityDim `json:"markets"`
	SumRule    string    `json:"sum_rule"`
	// HistoryShared is set by the live API when the curve of a dry-run bot with several accounts holds all of them.
	HistoryShared bool `json:"history_shared_across_accounts,omitempty"`
}

// EquityDim is the series of one dimension (strategy or market) and the remainder to the account equity.
type EquityDim struct {
	Series       map[string][]float64 `json:"series"`
	Unattributed []float64            `json:"unattributed"`
}

// StrategyEquityBuilder assembles a StrategyEquity from day rows.
type StrategyEquityBuilder struct {
	currency string
	initial  float64
	dates    []int64
	equity   []float64
	strat    []map[string]float64
	market   []map[string]float64
}

// NewStrategyEquityBuilder starts a block whose account equity starts at initial.
func NewStrategyEquityBuilder(currency string, initial float64) *StrategyEquityBuilder {
	return &StrategyEquityBuilder{currency: currency, initial: initial}
}

// AddDay appends one grid day: the account equity at endMS and the cumulative contribution per strategy and per
// market at that time. The maps are kept (not copied); nil means no contribution.
func (b *StrategyEquityBuilder) AddDay(endMS int64, equity float64, byStrategy, byMarket map[string]float64) {
	b.dates = append(b.dates, endMS)
	b.equity = append(b.equity, equity)
	b.strat = append(b.strat, byStrategy)
	b.market = append(b.market, byMarket)
}

// Build returns the block. Never nil; every list and map is non-nil.
func (b *StrategyEquityBuilder) Build() *StrategyEquity {
	n := len(b.dates)
	out := &StrategyEquity{
		SchemaVersion: StrategyEquitySchemaVersion, Currency: b.currency, Initial: b.initial,
		Dates: append(make([]int64, 0, n), b.dates...), Equity: append(make([]float64, 0, n), b.equity...),
		SumRule: StrategyEquitySumRule,
	}
	out.Strategies = b.dim(b.strat)
	out.Markets = b.dim(b.market)
	return out
}

func (b *StrategyEquityBuilder) dim(rows []map[string]float64) EquityDim {
	n := len(rows)
	d := EquityDim{Series: map[string][]float64{}, Unattributed: make([]float64, n)}
	keys := map[string]bool{}
	for _, row := range rows {
		for k := range row {
			keys[k] = true
		}
	}
	sorted := make([]string, 0, len(keys))
	for k := range keys {
		sorted = append(sorted, k)
	}
	sort.Strings(sorted)
	for _, k := range sorted {
		d.Series[k] = make([]float64, n)
	}
	for i, row := range rows {
		sum := 0.0
		for _, k := range sorted { // sorted key order: the sum a consumer repeats in the same order is bit-identical
			v := row[k]
			if math.IsNaN(v) || math.IsInf(v, 0) {
				v = 0
			}
			d.Series[k][i] = v
			sum += v
		}
		d.Unattributed[i] = b.equity[i] - b.initial - sum
	}
	return d
}

// SumDim returns initial + sum(series) + unattributed at index i, summing the series in sorted key order. It
// equals Equity[i] up to float rounding; tests and consumers use it to check the sum rule.
func (e *StrategyEquity) SumDim(dim *EquityDim, i int) float64 {
	keys := make([]string, 0, len(dim.Series))
	for k := range dim.Series {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	sum := 0.0
	for _, k := range keys {
		sum += dim.Series[k][i]
	}
	return e.Initial + sum + dim.Unattributed[i]
}

// AttrOrder is one order of a strategy for the offline attribution (live/paper): its dimensions, the fill times
// and the profit. Profit is final for a closed order (ExitMS > 0, booked at ExitMS) and the current open profit
// for an open one (ExitMS <= 0), which is only valid for the present.
type AttrOrder struct {
	Strategy, Market string
	EnterMS, ExitMS  int64
	Profit           float64
}

// OpenValuer returns the open profit of order o as of atMS (a past day end); ok=false: unknown.
type OpenValuer func(o AttrOrder, atMS int64) (profit float64, ok bool)

// DayMark is the account equity at a day end (or at the live end of the curve).
type DayMark struct {
	EndMS  int64
	Equity float64
	// OpenKnown reports that the mark carries the split of its open profit (a stored snapshot with the split, or a
	// flat one): OpenByStrategy / OpenByMarket (nil = nothing open) are then the open profit of each group at the
	// instant AsOfMS, and no per-order valuation, deduction or leftover is needed for the day. Closed orders count
	// when they exited by AsOfMS (0: EndMS), the instant the equity was read.
	OpenKnown                    bool
	AsOfMS                       int64
	OpenByStrategy, OpenByMarket map[string]float64
}

// AttributeOrders builds the block of an account whose equity is initial + order profits (the live bot curve:
// BotPnL = closed profit + open profit) from its orders, without any price lookup.
//
// Closed orders count from their ExitMS; exact. The open profit of a day is the profit of orders entered by the day
// end and not yet exited: open(o, dayEnd) values them. A mark with OpenKnown takes its open profit from its own split (per strategy and per market). Without a valuer (or where it answers ok=false) the open
// profit of the day is known only in total, deduced as equity - initial - closed profit when DeduceOpen is set
// (the bot curve satisfies it by definition); it is then assigned to the strategy (market) when all open orders
// of the day belong to one, otherwise it stays unattributed. Orders still open at the last mark are valued at their Profit
// when that mark is the live end (liveNow = true), exactly like the bot curve.
func AttributeOrders(orders []AttrOrder, marks []DayMark, initial float64, currency string, open OpenValuer, deduceOpen, liveNow bool) *StrategyEquity {
	ods := slices.Clone(orders)
	for i := range ods {
		ods[i].Strategy = orUnknown(ods[i].Strategy)
		ods[i].Market = orUnknown(ods[i].Market)
	}
	slices.SortStableFunc(ods, func(a, b AttrOrder) int { return int(a.EnterMS - b.EnterMS) })
	b := NewStrategyEquityBuilder(currency, initial)
	for mi, m := range marks {
		T := m.EndMS
		if m.OpenKnown && m.AsOfMS > 0 && m.AsOfMS < T {
			T = m.AsOfMS
		}
		byS, byM := map[string]float64{}, map[string]float64{}
		booked := 0.0
		type openOd struct {
			o   AttrOrder
			val float64
			ok  bool
		}
		var opens []openOd
		for _, o := range ods {
			if o.EnterMS > T {
				break
			}
			if o.ExitMS > 0 && o.ExitMS <= T {
				byS[o.Strategy] += o.Profit
				byM[o.Market] += o.Profit
				booked += o.Profit
				continue
			}
			if m.OpenKnown {
				continue // its profit is in the mark's split
			}
			od := openOd{o: o}
			if liveNow && mi == len(marks)-1 && o.ExitMS <= 0 {
				od.val, od.ok = o.Profit, true
			} else if open != nil {
				od.val, od.ok = open(o, T)
			}
			opens = append(opens, od)
		}
		if m.OpenKnown {
			booked += addSorted(byS, m.OpenByStrategy)
			addSorted(byM, m.OpenByMarket)
		}
		unknown := map[string]bool{}
		unknownM := map[string]bool{}
		for _, od := range opens {
			if od.ok {
				byS[od.o.Strategy] += od.val
				byM[od.o.Market] += od.val
				booked += od.val
			} else {
				unknown[od.o.Strategy] = true
				unknownM[od.o.Market] = true
			}
		}
		if deduceOpen && len(unknown) > 0 {
			rest := m.Equity - initial - booked // booked now includes the valued open profits
			if len(unknown) == 1 {
				for k := range unknown {
					byS[k] += rest
				}
			}
			if len(unknownM) == 1 {
				for k := range unknownM {
					byM[k] += rest
				}
			}
		}
		b.AddDay(T, m.Equity, byS, byM)
	}
	return b.Build()
}

// addSorted adds src into dst in sorted key order (the unknown dimension title for an empty key) and returns the
// sum added.
func addSorted(dst, src map[string]float64) float64 {
	keys := make([]string, 0, len(src))
	for k := range src {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	sum := 0.0
	for _, k := range keys {
		v := src[k]
		if math.IsNaN(v) || math.IsInf(v, 0) {
			continue
		}
		dst[orUnknown(k)] += v
		sum += v
	}
	return sum
}

func orUnknown(s string) string {
	if s == "" {
		return UnknownDim
	}
	return s
}
