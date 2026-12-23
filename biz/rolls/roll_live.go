package rolls

import (
	"fmt"
	"time"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/core"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"go.uber.org/zap"
)

// rollMarketableTicks is how many ticks beyond the reference price a marketable-limit roll leg is priced.
const rollMarketableTicks = 5

type rollLimitCacheRecord struct {
	up, down float64
}

// liveRoll is the live executor; the manager supplies its own submission facts.
type LiveRoll struct {
	Mgr        func() account.IOrderMgr
	IsWorking  func(od *ormo.InOutOrder) bool
	Settle     func(wait time.Duration)
	Instrument func(symbol string) (ledger.Instrument, bool)
	// quote overrides the default market view of an old contract (tests, custom sources).
	Quote func(old *orm.Instrument, atMS int64) ledger.LiveQuote
	// ConfirmWait bounds the in-bar wait for the venue to confirm a close (DefaultRollConfirmWait when zero).
	ConfirmWait time.Duration
}

func (x *LiveRoll) Begin(*RollBook, *strat.StratJob, []*ormo.InOutOrder, *orm.AdjEvent) {}

func (x *LiveRoll) Opened(*RollBook, []*ormo.InOutOrder, *orm.DataSeries) {}

func closingSide(od *ormo.InOutOrder) ledger.OrderSide {
	if od.Short {
		return ledger.Buy
	}
	return ledger.Sell
}

// exitCommand is the command identity of the attempt-th close of an old leg.
func RollExitCommand(orderID int64, attempt int) string {
	id := strat.RollExitCommandID(core.ExitTagRoll, orderID)
	if attempt > 0 {
		id += fmt.Sprintf("-r%d", attempt)
	}
	return id
}

func (x *LiveRoll) Try(b *RollBook, leg *RollLeg, od *ormo.InOutOrder, job *strat.StratJob, bar *orm.DataSeries) RollTry {
	if od == nil || od.IOrder == nil {
		return RollTry{Kind: TryDeferred, Reason: "order_unknown", NoCount: true}
	}
	old := b.OldInstrument(leg)
	now := b.now()
	var q ledger.LiveQuote
	if old != nil {
		q = b.QuoteOf(x, old, now)
	}
	inst, hasInst := x.Instrument(leg.FromSymbol)
	side := closingSide(od)
	if hasInst && old != nil {
		switch verdict, code := inst.PreCheck(side, false, q, b.env.Deps.Symbols.Calendar(old), now); verdict {
		case ledger.FillDeferred, ledger.FillRefused:
			return RollTry{Kind: TryDeferred, Reason: code, NoCount: code == ledger.GuardOutOfSession}
		}
	}
	attempt := leg.Sends
	b.mutate(leg.Key, func(l *RollLeg) { l.Sends++; l.Sent = true })
	req := &strat.ExitReq{Tag: core.ExitTagRoll, StratName: job.Strat.Name, Force: true, OrderID: od.ID, CommandID: RollExitCommand(od.ID, attempt)}
	if hasInst {
		if price, ok := ledger.MarketableLimit(side, firstPositive(q.Last), inst.PriceTick, rollMarketableTicks, q.LimitUp, q.LimitDown); ok && (q.LimitUp > 0 || q.LimitDown > 0) {
			req.Limit = price
		}
	}
	mgr := x.Mgr()
	if mgr == nil {
		return RollTry{Kind: TryDeferred, Reason: rollReasonSendFailed}
	}
	if _, err := mgr.ExitOrder(od, req); err != nil {
		b.logger().Warn("roll: submitting the old-leg close failed", zap.String("from", leg.FromSymbol), zap.Error(err))
		return RollTry{Kind: TryDeferred, Reason: rollReasonSendFailed}
	}
	return x.await(b, leg)
}

// await waits for the venue's answer to the close just submitted.
func (x *LiveRoll) await(b *RollBook, leg *RollLeg) RollTry {
	wait := x.ConfirmWait
	if wait <= 0 {
		wait = DefaultRollConfirmWait
	}
	deadline := time.Now().Add(wait)
	for {
		if x.Settle != nil {
			x.Settle(50 * time.Millisecond)
		}
		od := b.lookup(leg)
		if hold, _ := rollHold(leg, od); hold <= rollEps {
			return RollTry{Kind: TryClosed}
		}
		if !x.Working(od) {
			if code := b.takeRefusal(leg.From); code != "" {
				if !exacct.RollCloseRetryable(code) {
					return RollTry{Kind: TryFatal, Reason: code}
				}
				return RollTry{Kind: TryDeferred, Reason: code}
			}
		}
		if time.Now().After(deadline) {
			return RollTry{Kind: tryPending}
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (x *LiveRoll) CanOpen(b *RollBook, leg *RollLeg, job *strat.StratJob, bar *orm.DataSeries) (bool, string) {
	mapped := job.Facts().Mapped()
	if mapped == nil {
		return false, "no_contract"
	}
	inst, ok := x.Instrument(mapped.Symbol)
	if !ok {
		return true, ""
	}
	side := ledger.Buy
	if leg.Short {
		side = ledger.Sell
	}
	now := b.now()
	q := b.QuoteOf(x, mapped, now)
	if verdict, code := inst.PreCheck(side, true, q, b.env.Deps.Symbols.Calendar(mapped), now); verdict != ledger.FillAllowed {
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
func (b *RollBook) QuoteOf(x *LiveRoll, ins *orm.Instrument, atMS int64) ledger.LiveQuote {
	if x != nil && x.Quote != nil {
		return x.Quote(ins, atMS)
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
	needBand, needLast := q.LimitUp <= 0 && q.LimitDown <= 0, q.Last <= 0
	if needBand || needLast {
		up, down, last := b.venueQuote(b.dataExchange(ins), ins.Symbol, day, needLast)
		if needBand {
			q.LimitUp, q.LimitDown = up, down
		}
		if needLast {
			q.Last = last
		}
	}
	return q
}

func (b *RollBook) dataExchange(ins *orm.Instrument) banexg.Venue {
	if mc := b.env.Deps.MarketFor(ins); mc != nil && mc.Data != nil {
		return mc.Data.Exchange()
	}
	return nil
}

// venueQuote asks the venue (through banexg's unified capabilities, no venue names) for the day's price band of a
// contract and, with wantLast, its price now (0 = unknown). The band is asked once per symbol and trading day,
// also when the answer is empty but not when a request failed. The price prices a close order: it is never kept.
func (b *RollBook) venueQuote(ex banexg.Venue, symbol string, day int32, wantLast bool) (up, down, last float64) {
	key := fmt.Sprintf("%s|%d", symbol, day)
	b.rmu.Lock()
	rec, known := b.limits[key]
	b.rmu.Unlock()
	if ex == nil || known && !wantLast {
		return rec.up, rec.down, 0
	}
	answered := true
	if f, ok := exgvenue.Capability[banexg.PriceLimitFetcher](ex); ok && !known {
		list, err := f.FetchPriceLimits(symbol, time.Now().Add(-48*time.Hour).UnixMilli(), 3, nil)
		if err != nil {
			answered = false
		} else if len(list) > 0 {
			rec.up, rec.down = list[len(list)-1].Upper, list[len(list)-1].Lower
		}
	}
	noBand := rec.up <= 0 && rec.down <= 0
	if _, ok := exgvenue.Capability[banexg.TickerFetcher](ex); ok && (wantLast || !known && noBand) {
		t, err := exgvenue.FetchTicker(ex, symbol, 0, nil)
		if err != nil {
			answered = false
		} else if t != nil {
			if !known && noBand {
				rec.up, rec.down = t.UpperLimit, t.LowerLimit
			}
			last = t.Last
		}
	}
	if !known && answered {
		b.rmu.Lock()
		b.limits[key] = rec
		b.rmu.Unlock()
	}
	return rec.up, rec.down, last
}

func (x *LiveRoll) Working(od *ormo.InOutOrder) bool {
	return od != nil && x.IsWorking != nil && x.IsWorking(od)
}
