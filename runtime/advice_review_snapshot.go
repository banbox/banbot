package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/biz/trader"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/llm/advice"
)

// What a review sees is made of closed bars, the parameters of the order itself and ratios of the account. It holds no
// free text of the run: no tag, strategy, policy or account name, no order ID, and only column names of plain letters.

const (
	reviewMaxSnapshot = 8 << 10
	// reviewBarWait is how long a review waits for the bar just closed to be readable.
	reviewBarWait = 5 * time.Second
	reviewMinGap  = 0.001
)

var reviewHigherTF = map[string]string{"5m": "1h", "10m": "1h", "15m": "1h", "30m": "4h", "1h": "4h", "2h": "1d", "4h": "1d"}

var errReviewData = errors.New("no recent data or no usable price for a review")

var errReviewPositions = errors.New("the open positions cannot be read for a review")

// question is one review before it is asked.
type question struct {
	point    advice.Point
	snapshot advice.Snapshot
	bounds   advice.Bounds
}

type reviewJob struct {
	strategy  string
	sid       int32
	timeframe string
}

type reviewAt struct{ policy, instrument string }

// reviewPolicies says which policy and instrument the orders of a job belong to.
func (s *adviceSupervisor) reviewPolicies() map[reviewJob]reviewAt {
	out := map[reviewJob]reviewAt{}
	for _, job := range s.rt.Strategies.CollectJobs() {
		if job.Strat != nil && job.Ins != nil {
			out[reviewJob{job.Strat.Name, job.Ins.ID, job.TimeFrame}] = reviewAt{advicePolicy(job), adviceInstrument(s.rt, job.Ins)}
		}
	}
	return out
}

// reviewBars are the closed bars a review is made of.
type reviewBars struct {
	row                 map[string]any // ratios of them, as a posture sees them
	closes, highs, lows []float64
	times               []int64
	closedMS            int64 // close of the newest one
}

// reviewMarket reads the closed bars of an instrument and describes them. With wantMS it waits for the bar that closed
// then, as long as the deadline allows.
func (s *adviceSupervisor) reviewMarket(ctx context.Context, t adviceTarget, wantMS, deadlineMS int64) (out reviewBars, err error) {
	wait := time.Now().Add(min(reviewBarWait, time.Duration(deadlineMS-s.clock())*time.Millisecond))
	for {
		now := s.clock()
		bars, err := s.snapshots.bars(ctx, t.ins, t.timeframe, now, adviceBars)
		if err != nil {
			return out, err
		}
		bars = closedBars(t, bars, now)
		if wantMS > 0 && (len(bars) == 0 || bars[len(bars)-1].EndMS < wantMS) && time.Now().Before(wait) {
			select {
			case <-ctx.Done():
				return out, ctx.Err()
			case <-time.After(200 * time.Millisecond):
				continue
			}
		}
		row, _, ok := describeBars(t, bars, now)
		if !ok {
			return out, errReviewData
		}
		delete(row, "instrument")
		if fields, ok := row["fields"].(map[string]any); ok {
			maps.DeleteFunc(fields, func(name string, _ any) bool { return !plainColumn(name) })
		}
		out = reviewBars{row: row, closes: columnOf(bars, "close"), highs: columnOf(bars, "high"), lows: columnOf(bars, "low")}
		out.closedMS, _ = row["last_bar_closed_ms"].(int64)
		for _, b := range bars {
			out.times = append(out.times, b.TimeMS)
		}
		return out, nil
	}
}

func plainColumn(name string) bool {
	return len(name) > 0 && len(name) <= 40 && strings.Trim(name, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_") == ""
}

// reviewTarget is the instrument of a label among those a policy trades.
func (s *adviceSupervisor) reviewTarget(policy, label, timeframe string) (adviceTarget, bool) {
	for _, t := range s.snapshots.targets(policy, nil) {
		if t.label == label {
			t.timeframe = timeframe
			return t, true
		}
	}
	return adviceTarget{}, false
}

// reviewAccount is the account in ratios; amounts only when the user shares them.
func (s *adviceSupervisor) reviewAccount() (out map[string]any, equity float64) {
	full, _ := s.snapshots.account()
	_, metrics, backed, _ := trader.ExecutionAccountBalance(s.rt.BizDeps(), s.account)
	if !backed {
		metrics = s.rt.Strategies.AccountMetrics(s.account)
	}
	if metrics.Valid {
		equity = metrics.Equity
	}
	out = map[string]any{}
	for _, key := range []string{"equity_known", "equity_to_peak", "gross_exposure_to_equity", "net_exposure_to_equity", "equity", "available", "currency"} {
		if v, ok := full[key]; ok {
			out[key] = v
		}
	}
	return out, equity
}

func ratioTo(price, base float64) float64 { return advice.Round6(price/base - 1) }

func minGap(row map[string]any) float64 {
	vol, _ := row["volatility_per_bar"].(map[string]any)
	all, _ := vol["all"].(float64)
	return math.Max(reviewMinGap, min(0.5*all, 0.5))
}

func (s *adviceSupervisor) entryQuestion(ctx context.Context, item reviewItem) (question, error) {
	e := item.entry
	t, ok := s.reviewTarget(e.policy, e.instrument, e.timeframe)
	if !ok {
		return question{}, errReviewData
	}
	bars, err := s.reviewMarket(ctx, t, e.barMS, item.deadline)
	if err != nil {
		return question{}, err
	}
	row, closes := bars.row, bars.closes
	if len(closes) == 0 || !(closes[len(closes)-1] > 0) || !(e.price > 0) {
		return question{}, errReviewData
	}
	last := closes[len(closes)-1]
	b := advice.Bounds{Side: advice.SideOf(e.short), RefPrice: e.price, HasStop: e.hasStop, NoStop: !e.hasStop, MinGap: minGap(row)}
	if e.hasStop {
		b.StopPrice = e.stop
	}
	// posture_ratio is what the real order has; what a shadow posture would have left is named apart
	entry := map[string]any{"side": b.Side, "posture_ratio": e.ratio}
	if e.hypothetical != nil {
		entry["hypothetical_posture_ratio"] = *e.hypothetical
	}
	if e.noPosture {
		entry["posture"] = "none"
	}
	if e.orderType >= 0 && e.orderType < len(core.OrderTypeEnums) && core.OrderTypeEnums[e.orderType] != "" {
		entry["order_type"] = core.OrderTypeEnums[e.orderType]
	}
	for name, price := range map[string]float64{"price_to_last_close": e.price, "limit_to_last_close": e.limit, "trigger_to_last_close": e.trigger} {
		if price > 0 {
			entry[name] = ratioTo(price, last)
		}
	}
	if e.hasStop {
		entry["stop_distance"] = advice.Round6(math.Abs(e.price-e.stop) / e.price)
	}
	if e.takeProfit > 0 {
		entry["take_profit_distance"] = advice.Round6(math.Abs(e.takeProfit-e.price) / e.price)
	}
	if e.callback > 0 {
		entry["trailing_callback_pct"] = e.callback
	}
	account, equity := s.reviewAccount()
	held, readable := s.reviewer.positions()
	if !readable {
		return question{}, errReviewPositions
	}
	policies, same := s.reviewPolicies(), 0
	for _, p := range held {
		// the order under review may be filled by now
		if strconv.FormatInt(p.OrderID, 10) != item.order.ID && policies[reviewJob{p.Strategy, p.SID, p.TimeFrame}] == (reviewAt{e.policy, e.instrument}) {
			same++
		}
	}
	entry["positions_on_instrument"] = same
	notional := e.legalCost
	if notional == 0 {
		notional = e.amount * e.price
	}
	if equity > 0 && notional > 0 {
		entry["size_to_equity"] = advice.Round6(notional * e.ratio / equity)
	}
	point := advice.Point{Kind: advice.KindEntry, Policy: e.policy, Account: s.account, Instrument: e.instrument, TimeFrame: e.timeframe,
		BarEndMS: e.barMS, Tag: e.tag, Side: b.Side, Seq: e.seq}
	return s.freeze(ctx, t, question{point: point, bounds: b, snapshot: advice.Snapshot{AsOfMS: bars.closedMS,
		Market: map[string]any{"bars": row}, Account: map[string]any{"account": account, "entry": entry}}}, item.deadline)
}

func (s *adviceSupervisor) positionQuestion(ctx context.Context, item reviewItem) (question, error) {
	p := item.position
	t, ok := s.reviewTarget(item.policy, item.ins, p.TimeFrame)
	if !ok || !(p.ExitQuote > 0) || !(p.EntryPrice > 0) {
		return question{}, errReviewData
	}
	bars, err := s.reviewMarket(ctx, t, 0, item.deadline)
	if err != nil {
		return question{}, err
	}
	row, highs, lows, times := bars.row, bars.highs, bars.lows, bars.times
	dir := 1.0
	if p.Short {
		dir = -1
	}
	b := advice.Bounds{Side: advice.SideOf(p.Short), RefPrice: p.ExitQuote, NoStop: true, MinGap: minGap(row)}
	if p.StopPrice > 0 {
		if dir*(p.ExitQuote-p.StopPrice) <= 0 { // the stop is being executed
			return question{}, errReviewData
		}
		b.HasStop, b.NoStop, b.StopPrice = true, false, p.StopPrice
	}
	position := map[string]any{"side": b.Side, "bars_held": max(0, s.clock()-p.EntryMS) / adviceTFMS(p.TimeFrame),
		"profit_ratio": advice.Round6(dir * (p.ExitQuote/p.EntryPrice - 1)), "held_share": advice.Round6(float64(p.HeldSteps) / float64(p.EnteredSteps)),
		"trailing": p.Trailing, "trigger": item.trigger, "positions_on_instrument": item.sameSide}
	if s.reviewer.apply != "" { // lets a replay find the position again
		tfMS := adviceTFMS(p.TimeFrame)
		position["entry_bar_ms"] = p.EntryMS - p.EntryMS%tfMS
		position["entry_seq"] = item.entrySeq
	}
	if p.StopPrice > 0 {
		position["stop_distance"] = advice.Round6(math.Abs(p.ExitQuote-p.StopPrice) / p.ExitQuote)
	}
	if p.TakeProfit > 0 {
		position["take_profit_distance"] = advice.Round6(math.Abs(p.TakeProfit-p.ExitQuote) / p.ExitQuote)
	}
	// the best and worst price of the bars since entry that are among those read
	best, worst := p.ExitQuote, p.ExitQuote
	if len(highs) == len(times) && len(lows) == len(times) {
		for i, at := range times {
			if at < p.EntryMS {
				continue
			}
			high, low := highs[i], lows[i]
			if p.Short {
				high, low = low, high
			}
			if dir*(high-best) > 0 {
				best = high
			}
			if dir*(worst-low) > 0 {
				worst = low
			}
		}
	}
	position["best_ratio"], position["worst_ratio"] = advice.Round6(dir*(best/p.EntryPrice-1)), advice.Round6(dir*(worst/p.EntryPrice-1))
	account, _ := s.reviewAccount()
	point := advice.Point{Kind: advice.KindExit, Policy: item.policy, Account: s.account, Instrument: item.ins, TimeFrame: p.TimeFrame,
		BarEndMS: item.barMS, Tag: p.EnterTag, Side: b.Side, Seq: item.seq}
	return s.freeze(ctx, t, question{point: point, bounds: b, snapshot: advice.Snapshot{AsOfMS: bars.closedMS,
		Market: map[string]any{"bars": row}, Account: map[string]any{"account": account, "position": position}}}, item.deadline)
}

// freeze adds a higher timeframe where one is stored and keeps the snapshot small: column figures are left out, in the
// order of their names, until it fits.
func (s *adviceSupervisor) freeze(ctx context.Context, t adviceTarget, q question, deadlineMS int64) (question, error) {
	market := q.snapshot.Market
	if higher := reviewHigherTF[t.timeframe]; higher != "" {
		t.timeframe = higher
		if bars, err := s.reviewMarket(ctx, t, 0, deadlineMS); err == nil {
			market["higher_bars"] = bars.row
		}
	}
	for _, key := range []string{"higher_bars", "bars"} {
		row, _ := market[key].(map[string]any)
		fields, _ := row["fields"].(map[string]any)
		for _, name := range slices.Sorted(maps.Keys(fields)) {
			data, err := json.Marshal([]any{market, q.snapshot.Account})
			if err != nil {
				return question{}, err
			}
			if len(data) <= reviewMaxSnapshot {
				return q, nil
			}
			delete(fields, name)
		}
	}
	data, err := json.Marshal([]any{market, q.snapshot.Account})
	if err == nil && len(data) > reviewMaxSnapshot {
		delete(market, "higher_bars")
	}
	return q, err
}

// adverse reports whether a position has lost half the way to its stop, or without one three times the volatility of a
// bar.
func (r *adviceReviewer) adverse(p orders.AdvicePosition, instrument, policy string, nowMS int64) bool {
	if !(p.ExitQuote > 0) || !(p.EntryPrice > 0) {
		return false
	}
	dir := 1.0
	if p.Short {
		dir = -1
	}
	loss := -dir * (p.ExitQuote/p.EntryPrice - 1)
	if loss <= 0 {
		return false
	}
	if p.StopPrice > 0 {
		distance := dir * (p.EntryPrice - p.StopPrice) / p.EntryPrice
		return distance > 0 && loss >= distance/2
	}
	t, ok := r.s.reviewTarget(policy, instrument, p.TimeFrame)
	if !ok {
		return false
	}
	ctx, cancel := context.WithTimeout(r.s.ctx, adviceStoreWait)
	defer cancel()
	bars, err := r.s.reviewMarket(ctx, t, 0, nowMS)
	if err != nil {
		return false
	}
	vol, _ := bars.row["volatility_per_bar"].(map[string]any)
	all, _ := vol["all"].(float64)
	return all > 0 && loss >= 3*all
}
