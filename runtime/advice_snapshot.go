package runtime

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/banbox/banbot/biz/trader"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/ormo"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

const (
	adviceBars        = 48 // closed bars of one instrument the figures are taken from
	adviceMinBars     = 5  // fewer tell nothing
	adviceInstruments = 20 // instruments described one by one
	adviceReads       = 60 // instruments read, which the breadth of the market is taken from
	advicePositions   = 30
	adviceReadWait    = 20 * time.Second // all reads of one snapshot
	// adviceEventTF is the timeframe shown for a job that runs on events instead of bars.
	adviceEventTF = "1h"
	// adviceLateMin is how old, at least, the newest bar must be to count as missing data.
	adviceLateMin = 15 * time.Minute
)

// errAdviceNoData ends a round for a policy: a model asked without market data could only guess.
var errAdviceNoData = errors.New("no closed bar is recent enough")

// adviceSnapshots builds what the model may see. It reads stored bars, never the series the strategies are using, so
// it needs no lock of the trading goroutine.
type adviceSnapshots struct {
	rt     *Runtime
	cfg    *config.AIAdviceConfig
	limits map[string]map[string]any // by policy
	// bars reads the newest stored bars that are closed at endMS, oldest first; replaced in tests.
	bars func(ctx context.Context, ins *orm.Instrument, timeframe string, endMS int64, limit int) ([]*orm.DataSeries, error)

	mu   sync.Mutex
	seen map[string]int // by policy: the fewest bars an instrument was described with the last time
}

func (s *adviceSnapshots) barsSeen(policy string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seen[policy]
}

func newAdviceSnapshots(rt *Runtime, cfg *config.AIAdviceConfig, policies []*config.RunPolicyConfig, every, ttl time.Duration) *adviceSnapshots {
	s := &adviceSnapshots{rt: rt, cfg: cfg, limits: map[string]map[string]any{}, seen: map[string]int{}}
	for _, p := range policies {
		dirt := p.Clone().OdDirt() // it normalises its receiver
		s.limits[p.ID()] = map[string]any{"may_open_long": dirt != core.OdDirtShort, "may_open_short": dirt != core.OdDirtLong,
			"asked_every_minutes": every.Minutes(), "posture_valid_minutes": ttl.Minutes()}
	}
	s.bars = s.storedBars
	return s
}

// adviceTarget is one instrument and timeframe a policy trades.
type adviceTarget struct {
	label     string // <market>@<symbol>
	ins       *orm.Instrument
	timeframe string
}

// build freezes the view of one policy at nowMS.
func (s *adviceSnapshots) build(ctx context.Context, policy string, nowMS int64) (advice.Snapshot, error) {
	account, held := s.account()
	targets := s.targets(policy, held)
	ctx, cancel := context.WithTimeout(ctx, adviceReadWait)
	defer cancel()
	market := s.market(ctx, targets, nowMS)
	if market == nil {
		return advice.Snapshot{}, errAdviceNoData
	}
	fewest := adviceBars
	for _, row := range market["instruments"].([]any) {
		fewest = min(fewest, row.(map[string]any)["bars"].(int))
	}
	s.mu.Lock()
	s.seen[policy] = fewest
	s.mu.Unlock()
	return advice.Snapshot{AsOfMS: nowMS, Market: market, Account: account, Limits: s.limits[policy]}, nil
}

func adviceInstrument(rt *Runtime, ins *orm.Instrument) string {
	if market := rt.Strategies.SymbolCatalog().MarketFor(ins); market != nil {
		return market.Label + config.PairLabelSep + ins.Symbol
	}
	return ins.Symbol
}

func advicePolicy(job *strat.StratJob) string {
	if job.Strat.Policy != nil {
		return job.Strat.Policy.ID()
	}
	return job.Strat.Name
}

// targets lists what the policy trades, instruments with a position first.
func (s *adviceSnapshots) targets(policy string, held map[int32]bool) []adviceTarget {
	seen := map[adviceTarget]bool{}
	for _, job := range s.rt.Strategies.CollectJobs() {
		if job.Strat == nil || job.Ins == nil || advicePolicy(job) != policy {
			continue
		}
		timeframe := job.TimeFrame
		if ormSeries.ValidateKlineTimeframe(timeframe) != nil {
			timeframe = adviceEventTF
		}
		seen[adviceTarget{adviceInstrument(s.rt, job.Ins), job.Ins, timeframe}] = true
	}
	rank := func(t adviceTarget) int {
		if held[t.ins.ID] {
			return 0
		}
		return 1
	}
	return slices.SortedFunc(maps.Keys(seen), func(a, b adviceTarget) int {
		return cmp.Or(cmp.Compare(rank(a), rank(b)), cmp.Compare(a.label, b.label), cmp.Compare(a.timeframe, b.timeframe))
	})
}

// market describes the targets; nil when none of them has recent bars.
func (s *adviceSnapshots) market(ctx context.Context, targets []adviceTarget, nowMS int64) map[string]any {
	var rows []any
	var moves []float64
	read, missing := 0, 0
	for _, t := range targets[:min(len(targets), adviceReads)] {
		read++
		bars, err := s.bars(ctx, t.ins, t.timeframe, nowMS, adviceBars)
		if err != nil {
			log.Warn("ai_advice: cannot read bars", zap.String("instrument", t.label), zap.String("timeframe", t.timeframe), zap.Error(err))
		}
		row, move, ok := describeBars(t, bars, nowMS)
		if !ok {
			missing++
			continue
		}
		if move != nil {
			moves = append(moves, *move)
		}
		if len(rows) < adviceInstruments {
			rows = append(rows, row)
		}
	}
	if len(rows) == 0 {
		return nil
	}
	breadth := map[string]any{"traded": len(targets), "read": read, "without_recent_data": missing, "priced": len(moves)}
	if len(moves) == 0 { // data without prices neither rises nor falls
		return map[string]any{"instruments": rows, "breadth": breadth}
	}
	slices.Sort(moves)
	rising, _ := slices.BinarySearchFunc(moves, 0.0, func(v, _ float64) int {
		if v > 0 {
			return 1
		}
		return -1
	})
	breadth["rising_share"] = round6(float64(len(moves)-rising) / float64(len(moves)))
	breadth["median_return"] = round6(moves[len(moves)/2])
	return map[string]any{"instruments": rows, "breadth": breadth}
}

// closedBars keeps the bars that had ended at nowMS. Storage returns no others; this is where it is made sure.
func closedBars(t adviceTarget, bars []*orm.DataSeries, nowMS int64) []*orm.DataSeries {
	grid := t.ins.Calendar().Bind(adviceTFMS(t.timeframe))
	return slices.DeleteFunc(slices.Clone(bars), func(b *orm.DataSeries) bool {
		return b == nil || !b.Closed || max(b.EndMS, grid.BarEnd(b.TimeMS)) > nowMS
	})
}

// describeBars turns the closed bars of an instrument into ratios. move is its return over all of them, nil without usable
// prices. ok is false
// without enough of them, or when the newest is older than the calendar of the instrument explains.
func describeBars(t adviceTarget, bars []*orm.DataSeries, nowMS int64) (row map[string]any, move *float64, ok bool) {
	bars = closedBars(t, bars, nowMS)
	if len(bars) < adviceMinBars {
		return nil, nil, false
	}
	tfMS := adviceTFMS(t.timeframe)
	grid := t.ins.Calendar().Bind(tfMS)
	last := bars[len(bars)-1]
	late := grid.Count(grid.Next(last.TimeMS), grid.Align(nowMS))
	if int64(late)*tfMS > max(3*tfMS, adviceLateMin.Milliseconds()) {
		return nil, nil, false
	}
	row = map[string]any{"instrument": t.label, "timeframe": t.timeframe, "bars": len(bars), "late_bars": late,
		"last_bar_closed_ms": max(last.EndMS, grid.BarEnd(last.TimeMS))}
	closes := columnOf(bars, "close")
	if len(closes) >= adviceMinBars && slices.Min(closes) > 0 {
		all := describePrices(row, closes, columnOf(bars, "high"), columnOf(bars, "low"))
		move = &all
	}
	if fields := describeFields(bars); len(fields) > 0 {
		row["fields"] = fields
	}
	return row, move, true
}

// describePrices adds returns, volatility and the place in the range, and returns the return over all closes.
func describePrices(row map[string]any, closes, highs, lows []float64) float64 {
	last := closes[len(closes)-1]
	since := func(bars int) float64 { return last/closes[len(closes)-1-bars] - 1 }
	returns := map[string]any{}
	for name, bars := range map[string]int{"1": 1, "5": 5, "20": 20} {
		if bars < len(closes) {
			returns[name] = round6(since(bars))
		}
	}
	all := since(len(closes) - 1)
	returns["all"] = round6(all)
	row["return_over_bars"] = returns
	steps := make([]float64, 0, len(closes)-1)
	for i := 1; i < len(closes); i++ {
		steps = append(steps, math.Log(closes[i]/closes[i-1]))
	}
	_, vol := meanStd(steps)
	_, recent := meanStd(steps[max(0, len(steps)-10):])
	row["volatility_per_bar"] = map[string]any{"all": round6(vol), "last_10": round6(recent)}
	if len(highs) == len(closes) && len(lows) == len(closes) {
		if high, low := slices.Max(highs), slices.Min(lows); high > low {
			row["range_position"] = round6((last - low) / (high - low))
			row["below_high"] = round6(last/high - 1)
		}
	}
	return all
}

// describeFields compares the newest value of every other numeric column with its own history, whatever the columns
// of the instrument are: the distance from the mean in standard deviations.
func describeFields(bars []*orm.DataSeries) map[string]any {
	names := map[string]bool{}
	for _, b := range bars {
		for name := range b.Values {
			names[name] = true
		}
	}
	for _, name := range []string{"open", "high", "low", "close", "factor"} {
		delete(names, name)
	}
	out := map[string]any{}
	for name := range names {
		values := columnOf(bars, name)
		if len(values) != len(bars) {
			continue // the newest value has to belong to the newest bar
		}
		if mean, std := meanStd(values); std > 0 {
			out[name] = map[string]any{"deviation": round6((values[len(values)-1] - mean) / std)}
		}
	}
	return out
}

// columnOf returns the finite numbers of a column, skipping bars without one.
func columnOf(bars []*orm.DataSeries, name string) []float64 {
	out := make([]float64, 0, len(bars))
	for _, b := range bars {
		if v, ok := b.FloatValueNonNull(name); ok && !math.IsNaN(v) && !math.IsInf(v, 0) {
			out = append(out, v)
		}
	}
	return out
}

func meanStd(values []float64) (mean, std float64) {
	if len(values) == 0 {
		return 0, 0
	}
	for _, v := range values {
		mean += v / float64(len(values))
	}
	for _, v := range values {
		std += (v - mean) * (v - mean) / float64(len(values))
	}
	return mean, math.Sqrt(std)
}

func round6(v float64) float64 {
	if r := math.Round(v*1e6) / 1e6; r != 0 && !math.IsNaN(r) && !math.IsInf(r, 0) {
		return r
	}
	return 0
}

func adviceTFMS(timeframe string) int64 {
	return int64(utils2.TFToSecs(timeframe)) * 1000
}

// storedBars implements bars from the bar tables. Prices are scaled to the newest factor point known at endMS, so a
// split is not read as a loss. Nothing is downloaded.
func (s *adviceSnapshots) storedBars(ctx context.Context, ins *orm.Instrument, timeframe string, endMS int64, limit int) ([]*orm.DataSeries, error) {
	deps := s.rt.DataDeps()
	if deps.Storage == nil {
		return nil, errors.New("the run has no storage")
	}
	return readAdviceBars(ctx, deps, ins, timeframe, endMS, limit)
}

func readAdviceBars(ctx context.Context, deps *data.RuntimeDeps, ins *orm.Instrument, timeframe string, endMS int64, limit int) ([]*orm.DataSeries, error) {
	q, release, qErr := deps.SeriesQueries(ctx, ins)
	if qErr != nil {
		return nil, qErr
	}
	defer release()
	q = q.WithReadContext(ctx)
	rows, rErr := ormSeries.On(q).Read(ctx, ormSeries.ReadRequest{Ins: ins, TimeFrame: timeframe, EndMS: endMS, Limit: limit, Order: ormSeries.ReadReverse})
	if rErr != nil {
		return nil, rErr
	}
	factors, err := adjust.On(q).GetAdjFactors(ctx, ins.ID)
	if err != nil {
		return nil, err
	}
	return adjust.FactorLineOfRows(ins.ID, factors, nil).Adjust(rows, core.AdjFront, endMS), nil
}

// advicePositionSum is the open position of one side of an instrument.
type advicePositionSum struct {
	ins          int32
	label, side  string
	cost, profit float64
	priced       bool // cost and profit are in the currency of the account
}

// positions sums the open orders of the account by instrument and side.
func (s *adviceSnapshots) positions(currency string) []*advicePositionSum {
	type key struct {
		sid   int64
		short bool
	}
	sums := map[key]*advicePositionSum{}
	open, lock := s.rt.Orders.GetOpenODs(s.rt.defaultAccount)
	lock.Lock()
	for _, od := range open {
		if od == nil || od.IOrder == nil || od.Enter == nil || od.Status >= ormo.InOutStatusFullExit || od.HoldAmount() <= 0 {
			continue
		}
		k := key{od.Sid, od.Short}
		sum := sums[k]
		if sum == nil {
			sum = &advicePositionSum{ins: int32(od.Sid), label: od.Symbol, side: advice.SideLong, priced: true}
			if od.Short {
				sum.side = advice.SideShort
			}
			sums[k] = sum
		}
		sum.cost += od.HoldCost()
		sum.profit += od.Profit
		sum.priced = sum.priced && s.inCurrency(od, currency)
	}
	lock.Unlock()
	for _, sum := range sums {
		if ins := s.rt.Symbols.BySID(sum.ins); ins != nil {
			sum.label = adviceInstrument(s.rt, ins)
		}
	}
	return slices.SortedFunc(maps.Values(sums), func(a, b *advicePositionSum) int {
		return cmp.Or(cmp.Compare(b.cost, a.cost), cmp.Compare(a.label, b.label), cmp.Compare(a.side, b.side))
	})
}

// inCurrency reports whether the amounts of an order are in the currency of the account or one worth the same.
func (s *adviceSnapshots) inCurrency(od *ormo.InOutOrder, currency string) bool {
	l := od.Ledger()
	if l == nil || l.Currency == "" || l.Currency == currency {
		return true
	}
	prices := s.rt.Market.Prices
	return prices.IsParityCurrency(l.Currency) && prices.IsParityCurrency(currency)
}

// account describes the account in ratios, with amounts only when the user shares them, and tells which instruments
// have a position.
func (s *adviceSnapshots) account() (map[string]any, map[int32]bool) {
	name := s.rt.defaultAccount
	currency, m, backed, _ := trader.ExecutionAccountBalance(s.rt.BizDeps(), name)
	if !backed {
		m = s.rt.Strategies.AccountMetrics(name)
		if cfg := s.rt.Config.View(); cfg != nil {
			currency = cfg.BaseCurrency
		}
	}
	known := m.Valid && m.Equity > 0
	out := map[string]any{"equity_known": known}
	if peak := max(m.Peak, s.rt.Strategies.AccountPeakEquity(name)); known && peak > 0 {
		out["equity_to_peak"] = round6(m.Equity / peak)
	}
	held := map[int32]bool{}
	var rows []any
	var gross, net float64
	unpriced := 0
	sums := s.positions(currency)
	for _, p := range sums {
		held[p.ins] = true
		row := map[string]any{"instrument": p.label, "side": p.side}
		if p.cost > 0 {
			row["profit_ratio"] = round6(p.profit / p.cost)
		}
		if !p.priced {
			unpriced++
		} else if known {
			row["exposure_to_equity"] = round6(p.cost / m.Equity)
			gross += p.cost
			if p.side == advice.SideShort {
				net -= p.cost
			} else {
				net += p.cost
			}
		}
		if s.cfg.ShareAccountData {
			row["cost"], row["profit"] = round6(p.cost), round6(p.profit)
		}
		if len(rows) < advicePositions {
			rows = append(rows, row)
		}
	}
	out["positions"], out["position_count"] = rows, len(sums)
	if known {
		out["gross_exposure_to_equity"], out["net_exposure_to_equity"] = round6(gross/m.Equity), round6(net/m.Equity)
		out["positions_not_in_exposure"] = unpriced
	}
	if s.cfg.ShareAccountData && known {
		out["equity"], out["available"], out["currency"] = round6(m.Equity), round6(m.Available), currency
	}
	return out, held
}
