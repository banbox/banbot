package biz

import (
	"fmt"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"go.uber.org/zap"
)

// Live and dry-run executor of the roll state machine (roll_state.go): the Hub and shared-account managers.
//
// One attempt to close the old leg, in order:
//  1. Pre-check against what is known (ledger.Instrument.PreCheck): the latest bar's limit_up / limit_down of
//     the old contract, else the venue's snapshot (banexg Ticker limits, PriceLimitFetcher, cached per trading
//     day), the latest price, the status and the calendar session. Known-locked against the closing side or
//     suspended: nothing is sent, the bar counts as one attempt. Outside a tradable session: nothing is sent and
//     the bar is not an attempt. Unknown limits: the close is sent and the venue decides.
//  2. Send the reduce-only close with a command identity of the attempt (attempt 0 keeps the identity derived
//     from the old leg, later ones add the attempt number), as a market order, or as a marketable limit priced
//     inside the known band on the tick grid when the band is known.
//  3. Wait up to rollConfirmWait for the venue's answer: flat -> tryClosed (the caller then releases the entry in
//     the same bar), refused -> deferred / fatal by account.RollCloseRetryable, otherwise pending (settled by
//     the next bar).

// rollMarketableTicks is how many ticks beyond the reference price a marketable-limit roll leg is priced.
const rollMarketableTicks = 5

type rollLimitCacheRecord struct {
	up, down float64
	last     float64
}

// liveRoll is the live executor; the manager supplies its own submission facts.
type liveRoll struct {
	mgr        func() IOrderMgr
	isWorking  func(od *ormo.InOutOrder) bool
	settle     func(wait time.Duration)
	instrument func(symbol string) (ledger.Instrument, bool)
	// quote overrides the default market view of an old contract (tests, custom sources).
	quote func(old *orm.Instrument, atMS int64) ledger.LiveQuote
}

func (x *liveRoll) begin(*rollBook, *strat.StratJob, []*ormo.InOutOrder, *orm.AdjEvent) {}

func (x *liveRoll) opened(*rollBook, []*ormo.InOutOrder, *orm.DataSeries) {}

func closingSide(od *ormo.InOutOrder) ledger.OrderSide {
	if od.Short {
		return ledger.Buy
	}
	return ledger.Sell
}

// exitCommand is the command identity of the attempt-th close of an old leg.
func rollExitCommand(orderID int64, attempt int) string {
	id := strat.RollExitCommandID(core.ExitTagRoll, orderID)
	if attempt > 0 {
		id += fmt.Sprintf("-r%d", attempt)
	}
	return id
}

func (x *liveRoll) try(b *rollBook, leg *rollLeg, od *ormo.InOutOrder, job *strat.StratJob, bar *orm.DataSeries) rollTry {
	if od == nil || od.IOrder == nil {
		return rollTry{Kind: tryDeferred, Reason: "order_unknown", NoCount: true}
	}
	old := b.oldInstrument(leg)
	now := b.now()
	var q ledger.LiveQuote
	if old != nil {
		q = b.quoteOf(x, old, now)
	}
	inst, hasInst := x.instrument(leg.FromSymbol)
	side := closingSide(od)
	if hasInst && old != nil {
		switch verdict, code := inst.PreCheck(side, false, q, b.env.deps.Symbols.Calendar(old), now); verdict {
		case ledger.FillDeferred, ledger.FillRefused:
			return rollTry{Kind: tryDeferred, Reason: code, NoCount: code == ledger.GuardOutOfSession}
		}
	}
	attempt := leg.Sends
	b.mutate(leg.Key, func(l *rollLeg) { l.Sends++; l.Sent = true })
	req := &strat.ExitReq{Tag: core.ExitTagRoll, StratName: job.Strat.Name, Force: true, OrderID: od.ID, CommandID: rollExitCommand(od.ID, attempt)}
	if hasInst {
		if price, ok := ledger.MarketableLimit(side, firstPositive(q.Last), inst.PriceTick, rollMarketableTicks, q.LimitUp, q.LimitDown); ok && (q.LimitUp > 0 || q.LimitDown > 0) {
			req.Limit = price
		}
	}
	mgr := x.mgr()
	if mgr == nil {
		return rollTry{Kind: tryDeferred, Reason: rollReasonSendFailed}
	}
	if _, err := mgr.ExitOrder(od, req); err != nil {
		b.logger().Warn("roll: submitting the old-leg close failed", zap.String("from", leg.FromSymbol), zap.Error(err))
		return rollTry{Kind: tryDeferred, Reason: rollReasonSendFailed}
	}
	return x.await(b, leg)
}

// await waits for the venue's answer to the close just submitted.
func (x *liveRoll) await(b *rollBook, leg *rollLeg) rollTry {
	deadline := time.Now().Add(rollConfirmWait)
	for {
		if x.settle != nil {
			x.settle(50 * time.Millisecond)
		}
		od := b.lookup(leg)
		if hold, _ := rollHold(leg, od); hold <= rollEps {
			return rollTry{Kind: tryClosed}
		}
		if !x.working(od) {
			if code := b.takeRefusal(leg.From); code != "" {
				if !account.RollCloseRetryable(code) {
					return rollTry{Kind: tryFatal, Reason: code}
				}
				return rollTry{Kind: tryDeferred, Reason: code}
			}
		}
		if time.Now().After(deadline) {
			return rollTry{Kind: tryPending}
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (x *liveRoll) canOpen(b *rollBook, leg *rollLeg, job *strat.StratJob, bar *orm.DataSeries) (bool, string) {
	mapped := job.Mapped()
	if mapped == nil {
		return false, "no_contract"
	}
	inst, ok := x.instrument(mapped.Symbol)
	if !ok {
		return true, ""
	}
	side := ledger.Buy
	if leg.Short {
		side = ledger.Sell
	}
	now := b.now()
	q := b.quoteOf(x, mapped, now)
	if verdict, code := inst.PreCheck(side, true, q, b.env.deps.Symbols.Calendar(mapped), now); verdict != ledger.FillAllowed {
		return false, code
	}
	return true, ""
}

func firstPositive(v float64) float64 {
	if v > 0 {
		return v
	}
	return 0
}

// quoteOf is the market view of a contract for a pre-check: the last raw bar the process saw of it, completed with
// the venue's snapshot where the bar says nothing about the band.
func (b *rollBook) quoteOf(x *liveRoll, ins *orm.Instrument, atMS int64) ledger.LiveQuote {
	if x != nil && x.quote != nil {
		return x.quote(ins, atMS)
	}
	var q ledger.LiveQuote
	day := b.dayOf(ins, atMS)
	if st := b.strategies(); st != nil {
		if cq, ok := st.ContractQuoteOf(ins.Symbol); ok {
			q.Last, q.Status = cq.Close, cq.Status
			if b.dayOf(ins, cq.TimeMS) == day {
				q.LimitUp, q.LimitDown = cq.LimitUp, cq.LimitDown
			}
		}
	}
	if q.LimitUp <= 0 && q.LimitDown <= 0 || q.Last <= 0 {
		rec := b.venueSnapshot(ins, day)
		if q.LimitUp <= 0 && q.LimitDown <= 0 {
			q.LimitUp, q.LimitDown = rec.up, rec.down
		}
		if q.Last <= 0 {
			q.Last = rec.last
		}
	}
	return q
}

// venueSnapshot asks the venue (through banexg's unified capabilities, no venue names) for the day's band and
// the latest price of a contract, once per symbol and trading day (also when the answer is empty).
func (b *rollBook) venueSnapshot(ins *orm.Instrument, day int32) rollLimitCacheRecord {
	key := fmt.Sprintf("%s|%d", ins.Symbol, day)
	b.rmu.Lock()
	rec, ok := b.limits[key]
	b.rmu.Unlock()
	if ok {
		return rec
	}
	if mc := b.env.deps.MarketFor(ins); mc != nil && mc.Data != nil {
		if ex := mc.Data.Exchange(); ex != nil {
			if f, ok := exg.Capability[banexg.PriceLimitFetcher](ex); ok {
				if list, err := f.FetchPriceLimits(ins.Symbol, time.Now().Add(-48*time.Hour).UnixMilli(), 3, nil); err == nil && len(list) > 0 {
					last := list[len(list)-1]
					rec.up, rec.down = last.Upper, last.Lower
				}
			}
			if f, ok := exg.Capability[banexg.TickerFetcher](ex); ok {
				if t, err := f.FetchTicker(ins.Symbol, nil); err == nil && t != nil {
					if rec.up <= 0 && rec.down <= 0 {
						rec.up, rec.down = t.UpperLimit, t.LowerLimit
					}
					rec.last = t.Last
				}
			}
		}
	}
	b.rmu.Lock()
	b.limits[key] = rec
	b.rmu.Unlock()
	return rec
}

func (x *liveRoll) working(od *ormo.InOutOrder) bool {
	return od != nil && x.isWorking != nil && x.isWorking(od)
}
