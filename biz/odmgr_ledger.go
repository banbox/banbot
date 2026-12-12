package biz

import (
	"cmp"
	"errors"
	"slices"
	"strings"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rule"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// This file maps the simulated order manager onto the account ledger (AccountLedger, an in-memory
// execution.Book): sizing and admission, fills, fees, settlement events and liquidation. The manager keeps the
// strategy-facing round-trip records (InOutOrder); money and positions are the ledger's.

// ledger returns the account ledger of the simulated account, nil when the account has none (a real account,
// or no base currency).
func (o *OrderMgr) ledger() *AccountLedger {
	w := o.walletsForOrder()
	if w == nil {
		return nil
	}
	if w.ledger == nil {
		if _, err := w.ensureLedger(); err != nil {
			return nil
		}
	}
	if w.ledger.onEvent == nil {
		w.ledger.onEvent = o.onLedgerEvent
	}
	return w.ledger
}

// ledgerInst registers the order's instrument in the ledger.
func (o *OrderMgr) ledgerInst(od *ormo.InOutOrder) (*AccountLedger, *ledgerInst, *errs.Error) {
	l := o.ledger()
	if l == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "simulated account %s has no ledger: set base_currency and wallet_amounts", o.Account)
	}
	if li := l.insts[int32(od.Sid)]; li != nil {
		return l, li, nil
	}
	li, err := l.Instrument(int32(od.Sid))
	if err != nil {
		return l, nil, errs.New(core.ErrBadConfig, err)
	}
	o.loadFunding(l, li)
	return l, li, nil
}

// loadFunding schedules the stored funding settlements of a perpetual that the ledger has not settled past
// yet. The instrument is registered while a bar is matched, when the clock already reads the bar's end but
// fills are dated inside the bar: the settlements after the ledger's settlement time (the bar's start) are
// still ahead of such a fill. The ones before the fill find no position (settleFunding).
func (o *OrderMgr) loadFunding(l *AccountLedger, li *ledgerInst) {
	if !li.rules.Settlement().Funding || !o.isBacktest() {
		return
	}
	pts, ok := o.symbolFundingPoints(li.ins.ID)
	if !ok {
		return
	}
	from := o.priceNow()
	if l.clockMS > 0 && l.clockMS < from {
		from = l.clockMS
	}
	for _, p := range pts {
		if p.AtMS > from {
			l.ObserveFunding(li, p.AtMS, p.Rate)
		}
	}
}

// settleFunding applies the funding settlements of the instrument due up to a fill dated fillMS before the
// fill is booked, so that funding follows the time the position was really held: a settlement between the
// start of the bar and the fill belongs to the position before the fill.
func (o *OrderMgr) settleFunding(l *AccountLedger, li *ledgerInst, fillMS int64) *errs.Error {
	if !o.isBacktest() {
		return nil
	}
	if err := l.SettleFundingTo(li, fillMS); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	return nil
}

// rejectionOf extracts the typed rejection of a ledger error.
func rejectionOf(err error) *execution.OrderRejection {
	var rej *execution.OrderRejection
	if errors.As(err, &rej) {
		return rej
	}
	return nil
}

// surfaceReject records a ledger rejection on the order (Info[OdInfoReject] holds the typed code) and logs
// it: the first rejection of each code per symbol as a warning, the rest at debug level.
func (o *OrderMgr) surfaceReject(od *ormo.InOutOrder, code string, enter bool) {
	od.SetInfo(ormo.OdInfoReject, code)
	o.noteReject(od, code, enter)
}

// noteReject counts a refused request on od and tells the strategy and the log, without marking the order:
// the order itself goes on (a partial exit too small to trade leaves it open and whole).
func (o *OrderMgr) noteReject(od *ormo.InOutOrder, code string, enter bool) {
	o.reportRejection(od, code, enter)
	if o.rejects == nil {
		o.rejects = make(map[rejectKey]int)
	}
	key := rejectKey{Sid: int32(od.Sid), Code: code}
	o.rejects[key]++
	write := o.Logger().Debug
	if o.rejects[key] == 1 {
		write = o.Logger().Warn
	}
	write("order rejected by the account ledger", zap.String("acc", o.Account), zap.String("od", od.Key()),
		zap.String("code", code), zap.Bool("enter", enter))
}

// RejectCounts returns how many orders the ledger rejected, by "symbol code".
func (o *OrderMgr) RejectCounts() map[string]int {
	res := make(map[string]int, len(o.rejects))
	for k, v := range o.rejects {
		res[o.sidName(k.Sid)+" "+k.Code] += v
	}
	return res
}

// rejectKey groups the ledger rejections of one instrument by code.
type rejectKey struct {
	Sid  int32
	Code string
}

// isMakerType reports whether an order of this type is charged the maker fee.
func isMakerType(orderType string) bool {
	return strings.Contains(orderType, banexg.OdTypeLimit)
}

// normOrderType names a filled limit order by its fee side, as the venue fee calculation did.
func normOrderType(sub *ormo.ExOrder) {
	if sub.OrderType == banexg.OdTypeLimit {
		sub.OrderType = core.OdTypeLimitMaker
	}
}

func (o *OrderMgr) minOpenRate() float64 {
	if cfg := o.walletDeps.ConfigView(); cfg != nil && cfg.MinOpenRate != 0 {
		return cfg.MinOpenRate
	}
	return 0.5
}

// feeInSettle converts a fee charged in another currency to the order's settlement currency (0 when the
// rate is unknown: the ledger still charged it in its own currency).
func feeInSettle(l *AccountLedger, li *ledgerInst, fill ledgerFill) float64 {
	if fill.FeeCcy == "" || fill.FeeCcy == li.settle {
		return fill.Fee
	}
	if rate, ok := l.Rate(fill.FeeCcy, li.settle); ok {
		return fill.Fee * rate
	}
	return 0
}

// bookEntry sizes, checks and books the entry of od at the raw price. It returns a typed rejection when the
// ledger refuses the order (the order is then untouched).
func (o *OrderMgr) bookEntry(od *ormo.InOutOrder, price float64, fillMS int64, status string) (*execution.OrderRejection, *errs.Error) {
	l, li, err := o.ledgerInst(od)
	if err != nil {
		return nil, err
	}
	sub := od.Enter
	buy := !od.Short
	price = li.rawPrice(price)
	if rounded, why := l.rulesAt(li, fillMS).RoundPrice(price, 0); why == rule.OK {
		price = rounded
	}
	maker := isMakerType(sub.OrderType)
	qty := sub.Amount
	if qty == 0 {
		var rej *execution.OrderRejection
		if qty, rej = l.QtyFromCost(li, buy, od.GetInfoFloat64(ormo.OdInfoLegalCost), price, od.Leverage); rej != nil {
			return rej, nil
		}
	}
	check, cErr := l.CheckEntry(li, buy, qty, price, od.Leverage, o.minOpenRate(), maker, status)
	wallets := o.walletsForOrder()
	if cErr != nil {
		rej := rejectionOf(cErr)
		if rej == nil {
			return nil, errs.New(core.ErrRunTime, cErr)
		}
		if rej.Code == execution.RejectInsufficientFunds {
			wallets.recordFundShortage(FundShortageEvent{Kind: FundShortEntryReject, Order: od.Key(), Coin: check.Currency,
				Required: check.Need, Available: check.Funds})
		}
		return rej, nil
	}
	if check.Reduced {
		wallets.recordFundShortage(FundShortageEvent{Kind: FundShortEntryReduced, Order: od.Key(), Coin: check.Currency,
			Required: check.Need, Available: check.Funds})
	}
	if err = o.settleFunding(l, li, fillMS); err != nil {
		return nil, err
	}
	orderID := od.Key() + "/in"
	fill, fErr := l.FillEntry(li, orderID, buy, check.Steps, price, od.Leverage, maker, fillMS)
	if fErr != nil {
		if rej := rejectionOf(fErr); rej != nil {
			return rej, nil
		}
		return nil, errs.New(core.ErrRunTime, fErr)
	}
	l.CloseOrder(orderID)
	normOrderType(sub)
	sub.Amount, sub.Filled, sub.Average = fill.Qty, fill.Qty, price
	if sub.Price == 0 {
		sub.Price = price
	}
	sub.Fee, sub.FeeType, sub.FeeQuote = fill.Fee, fill.FeeCcy, feeInSettle(l, li, fill)
	ledger := od.Ledger()
	if ledger == nil {
		ledger = &ormo.OrderLedger{}
	}
	ledger.Currency, ledger.Multiplier, ledger.Inverse = li.settle, li.rules.Multiplier(), li.rules.Inverse()
	ledger.EnterFees = ledger.EnterFees.Add(fill.Items)
	ledger.Legs = append(ledger.Legs, fill.Legs...)
	ledger.Income += fill.Accrued
	od.SetLedger(ledger)
	od.QuoteCost = od.Notional(price, fill.Qty)
	od.DirtyEnter, od.DirtyMain = true, true
	return nil, nil
}

// bookExit books the exit of the order's filled quantity at the raw price and fills the exit leg from the
// ledger's result. A typed rejection (not sellable under T+N, suspended) leaves the order untouched.
func (o *OrderMgr) bookExit(od *ormo.InOutOrder, price float64, fillMS int64, status string) (*execution.OrderRejection, *errs.Error) {
	return o.bookExitWith(od, price, fillMS, status, o.forceClose)
}

// bookExitWith is bookExit; force books the close as a fact when the rules would refuse it now (the final
// close of a run sells positions still locked by T+N).
func (o *OrderMgr) bookExitWith(od *ormo.InOutOrder, price float64, fillMS int64, status string, force bool) (*execution.OrderRejection, *errs.Error) {
	l, li, err := o.ledgerInst(od)
	if err != nil {
		return nil, err
	}
	sub := od.Exit
	price = li.rawPrice(price)
	if rounded, why := l.rulesAt(li, fillMS).RoundPrice(price, 0); why == rule.OK {
		price = rounded
	}
	qty := od.Enter.Filled
	if sub.Amount > 0 && sub.Amount < qty {
		qty = sub.Amount
	}
	if err = o.settleFunding(l, li, fillMS); err != nil {
		return nil, err
	}
	orderID := od.Key() + "/out"
	var reserved, held float64 // isolated margin: the margin reserved by the position and its quantity before the close
	if li.isolated {
		reserved, held = l.isolatedReserved(li, od.Short)
	}
	fill, fErr := l.FillExit(li, orderID, od.Short, qty, price, isMakerType(sub.OrderType), fillMS, status)
	if fErr != nil && force && (rejectionOf(fErr) != nil || errors.Is(fErr, execution.ErrNotSellable)) {
		code := rule.NotSellable.String()
		if rej := rejectionOf(fErr); rej != nil {
			code = rej.Code
		}
		od.SetInfo("forced_close", code)
		fill, fErr = l.BookFact(li, orderID, od.Short, false, qty, price, isMakerType(sub.OrderType), nil, fillMS)
	}
	if fErr != nil {
		if rej := rejectionOf(fErr); rej != nil {
			return rej, nil
		}
		if errors.Is(fErr, execution.ErrNotSellable) {
			return reject(li, rule.NotSellable), nil
		}
		return nil, errs.New(core.ErrRunTime, fErr)
	}
	l.CloseOrder(orderID)
	normOrderType(sub)
	sub.Amount, sub.Filled, sub.Average, sub.Price = od.Enter.Filled, od.Enter.Filled, price, price
	sub.Fee, sub.FeeType, sub.FeeQuote = fill.Fee, fill.FeeCcy, feeInSettle(l, li, fill)
	sub.Status = ormo.OdStatusClosed
	ledger := od.Ledger()
	if ledger == nil {
		ledger = &ormo.OrderLedger{Currency: li.settle, Multiplier: li.rules.Multiplier(), Inverse: li.rules.Inverse()}
	}
	ledger.ExitFees = ledger.ExitFees.Add(fill.Items)
	ledger.Legs = append(ledger.Legs, fill.Legs...)
	ledger.Income += fill.Accrued
	if li.isolated && held > 0 {
		// an isolated position loses at most the margin it reserved: the part of the loss beyond the closed share
		// of that margin is credited back and counted in the order's profit
		share := reserved * min(1, fill.Qty/held)
		credit, cErr := l.CapLoss(li, fill.Realized, share, fillMS)
		if cErr != nil {
			return nil, errs.New(core.ErrRunTime, cErr)
		}
		if credit > 0 {
			ledger.Income += credit
			od.SetInfo("margin_cap", credit)
		}
	}
	od.SetLedger(ledger)
	o.settleApproxFunding(l, li, od, fillMS)
	if ledger.Funding != 0 {
		// reports read the funding an order paid (positive = paid) from its info
		od.SetInfo("funding", -ledger.Funding)
	}
	od.DirtyExit, od.DirtyMain = true, true
	return nil, nil
}

// settleApproxFunding charges the constant-rate funding approximation (bt_funding_apr) of an order on a
// perpetual without funding data: notional at entry x apr x holding years, paid by longs and received by
// shorts under a positive rate. It is booked to the ledger as a funding settlement and attributed to the order.
func (o *OrderMgr) settleApproxFunding(l *AccountLedger, li *ledgerInst, od *ormo.InOutOrder, exitMS int64) {
	apr := o.runtimeCfg.fundingApr
	if apr == 0 || !o.isBacktest() || !li.rules.Settlement().Funding {
		return
	}
	if _, hasReal := o.symbolFundingPoints(int32(od.Sid)); hasReal {
		return
	}
	if o.runtimeCfg.legacyApproxFunding && (apr < 0 || od.Short) {
		return
	}
	enterMS := od.EnterAt
	if exitMS <= enterMS {
		exitMS = o.priceNow()
	}
	cost := fundingApproxCost(od.Notional(od.Enter.Average, od.Enter.Filled), apr, exitMS-enterMS)
	if od.Short {
		cost = -cost
	}
	if cost == 0 {
		return
	}
	if err := l.ApplyCash(li, execution.EventFunding, -cost, exitMS); err != nil {
		o.Logger().Error("book approximate funding fail", zap.String("od", od.Key()), zap.Error(err))
		return
	}
	od.Ledger().Funding -= cost
	od.SetInfo("funding_mode", "approx")
}

// exitRejection tells whether the ledger would refuse closing the order now (the quantity bought today on
// a T+1 market, a suspended instrument). nil when it can be closed or was never filled.
func (o *OrderMgr) exitRejection(od *ormo.InOutOrder, status string) *execution.OrderRejection {
	if od == nil || od.Enter == nil || !(od.Enter.Filled > 0) || o.isEnvReal() {
		return nil
	}
	l := o.ledger()
	if l == nil {
		return nil
	}
	li := l.insts[int32(od.Sid)]
	if li == nil {
		return nil
	}
	if err := l.CheckExit(li, od.Short, od.Enter.Filled, status); err != nil {
		if rej := rejectionOf(err); rej != nil {
			return rej
		}
	}
	return nil
}

// marketState is what the matcher is told about the bar's instrument: the status column of the row and the
// calendar session the bar trades in. A bar that overlaps no session of the instrument's calendar is out of
// session; calendars that trade around the clock have no session state.
func marketState(li *ledgerInst, evt *orm.DataSeries) execution.MarketState {
	var state execution.MarketState
	if evt == nil {
		return state
	}
	if s, ok := evt.Values["status"].(string); ok {
		state.Status = s
	}
	return sessionState(state, li.cal, evt.TimeMS, evt.EndMS)
}

func sessionState(state execution.MarketState, cal *calendar.Calendar, startMS, endMS int64) execution.MarketState {
	if cal == nil || cal.Is24x7() {
		return state
	}
	if session, ok := cal.SessionAt(startMS); ok {
		state.Session = session.Kind
		return state
	}
	if next, ok := cal.NextOpen(startMS); ok && next < endMS {
		if session, ok := cal.SessionAt(next); ok {
			state.Session = session.Kind
			return state
		}
	}
	state.OutOfSession = true
	return state
}

// rawPrice converts a price of the fed (possibly adjusted) price space to the raw price orders trade at.
func (li *ledgerInst) rawPrice(price float64) float64 {
	if li != nil && li.factor > 0 && li.factor != 1 {
		return price / li.factor
	}
	return price
}

// observeBar feeds the bar to the ledger before it is matched: settlement events due at its start are applied
// (day rolls, daily marks, funding, corporate actions), and the instrument's adjustment factor is noted.
func (o *LocalOrderMgr) advanceLedger(evt *orm.DataSeries) *errs.Error {
	w := o.wallet
	if w == nil || w.ledger == nil {
		return nil
	}
	l := w.ledger
	if li := l.insts[evt.Sid]; li != nil {
		li.factor = evt.AdjFactor()
	}
	if l.Due(evt.TimeMS) {
		if l.onEvent == nil {
			l.onEvent = o.onLedgerEvent
		}
		if err := l.Advance(evt.TimeMS); err != nil {
			return errs.New(core.ErrRunTime, err)
		}
	}
	return nil
}

// observeClose hands the finished bar's raw close (and settlement price) to the ledger as the instrument's mark.
func (o *LocalOrderMgr) observeClose(evt *orm.DataSeries) {
	w := o.wallet
	if w == nil || w.ledger == nil {
		return
	}
	li := w.ledger.insts[evt.Sid]
	if li == nil {
		// marks of instruments the account never traded only matter as FX sources, read from the prices
		w.ledger.ObserveFXSource()
		return
	}
	closeVal, err := evt.RawFloat("close")
	if err != nil || !(closeVal > 0) {
		return
	}
	settle := 0.0
	if _, ok := evt.Values["settle"]; ok {
		settle, _ = evt.RawFloat("settle")
	}
	endMS := evt.EndMS
	if endMS <= 0 {
		endMS = evt.TimeMS
	}
	w.ledger.ObserveBar(li, endMS, closeVal, settle)
}

// openOrdersOf lists the account's open orders of an instrument that hold a position, in a stable order.
func (o *OrderMgr) openOrdersOf(sid int32) []*ormo.InOutOrder {
	openOds, lock := o.openOrders()
	lock.Lock()
	var res []*ormo.InOutOrder
	for _, od := range openOds {
		if od != nil && int32(od.Sid) == sid && od.Status < ormo.InOutStatusFullExit && od.Enter != nil && od.Enter.Filled > 0 {
			res = append(res, od)
		}
	}
	lock.Unlock()
	sortOrdersByID(res)
	return res
}

// onLedgerEvent restates the round-trip records after a settlement event changed the ledger: funding, swap,
// dividends and coupons are attributed to the open orders of the instrument by quantity, a split restates
// their quantities and entry prices; an expiry, delisting, exercise, expiry close or bond redemption ends the
// position in the ledger and closes them at the price it settled at (see settleExit).
func (o *OrderMgr) onLedgerEvent(ev execution.BookEvent, res execution.EventResult) {
	l := o.wallet.ledger
	li := l.byID[ev.Instrument]
	if li == nil {
		return
	}
	switch ev.Kind {
	case execution.EventFunding, execution.EventSwap, execution.EventDividend, execution.EventCoupon,
		execution.EventSplit, execution.EventExpiry, execution.EventDelist, execution.EventExpiryClose, execution.EventExercise,
		execution.EventRedeem:
	default:
		return
	}
	orders := o.openOrdersOf(li.sid)
	if len(orders) == 0 {
		return
	}
	price := ev.Price.InexactFloat64()
	switch ev.Kind {
	case execution.EventFunding:
		if ev.Amount.IsZero() && price > 0 {
			rate := ev.Rate.InexactFloat64()
			for _, od := range orders {
				cash := -od.Notional(price, od.Enter.Filled) * rate
				if od.Short {
					cash = -cash
				}
				o.attribute(od, li, cash, 0)
				od.SetInfo("funding_mode", "real")
			}
		}
	case execution.EventSwap:
		long, short := ev.PerUnit.InexactFloat64(), ev.PerUnitShort.InexactFloat64()
		for _, od := range orders {
			per := long
			if od.Short {
				per = short
			}
			o.attribute(od, li, od.Enter.Filled*per, 0)
		}
	case execution.EventDividend, execution.EventCoupon:
		per := ev.PerUnit.InexactFloat64() * (1 - ev.TaxRate.InexactFloat64())
		if ev.Currency != "" && ev.Currency != li.settle {
			rate, ok := l.Rate(ev.Currency, li.settle)
			if !ok {
				return // the ledger holds the cash in its own currency; the order's profit cannot express it
			}
			per *= rate
		}
		for _, od := range orders {
			cash := od.Enter.Filled * per
			if od.Short {
				cash = -cash
			}
			o.attribute(od, li, 0, cash)
		}
	case execution.EventSplit:
		ratio := ev.Ratio.InexactFloat64()
		if !(ratio > 0) || ratio == 1 {
			return
		}
		for _, od := range orders {
			od.Enter.Amount *= ratio
			od.Enter.Filled *= ratio
			od.Enter.Average /= ratio
			od.Enter.Price /= ratio
			if od.Exit != nil && od.Exit.Amount > 0 {
				od.Exit.Amount *= ratio
			}
			od.DirtyEnter, od.DirtyMain = true, true
			o.fireOdChange(od, strat.OdChgEnterFill)
		}
	case execution.EventExpiry, execution.EventDelist, execution.EventExpiryClose, execution.EventExercise, execution.EventRedeem:
		tag, price, ok := settleExit(li, ev)
		if !ok {
			return
		}
		for _, od := range orders {
			o.setExit(od, ev.AtMS, tag, banexg.OdTypeMarket, price)
			od.ExitTag = tag
			sub := od.Exit
			sub.Amount, sub.Filled, sub.Average, sub.Price = od.Enter.Filled, od.Enter.Filled, price, price
			sub.Status, sub.UpdateAt = ormo.OdStatusClosed, ev.AtMS
			od.Status = ormo.InOutStatusFullExit
			od.DirtyExit, od.DirtyMain = true, true
			_ = o.finishOrder(od)
			if o.callBack != nil {
				o.callBack(od, false)
			}
			o.fireOdChange(od, strat.OdChgExitFill)
		}
	}
}

// settleExit is the exit tag and the per-unit exit price of the records of a position a terminal ledger event
// closed. A cash-settled option pays its intrinsic value (the event carries the underlying's price), an exercise
// closes the option at its intrinsic value while the underlying leg is a ledger position of its own, an expiry
// close is at the option's last price and a redemption at the bond's redemption price (per 100 of face). ok is
// false for an early partial exercise, which leaves the records open.
func settleExit(li *ledgerInst, ev execution.BookEvent) (tag string, price float64, ok bool) {
	price = ev.Price.InexactFloat64()
	opt := li.inst.Option
	switch ev.Kind {
	case execution.EventDelist:
		return ExitTagDelist, price, true
	case execution.EventRedeem:
		return core.ExitTagRedeem, price, true
	case execution.EventExpiryClose:
		return core.ExitTagExpiry, price, true
	case execution.EventExercise:
		if opt == nil || ev.Steps > 0 && ev.AtMS < opt.ExpiryMS {
			return "", 0, false
		}
		return core.ExitTagExercise, opt.Payoff(ev.Price).InexactFloat64(), true
	}
	if opt != nil {
		price = opt.Payoff(ev.Price).InexactFloat64()
	}
	return core.ExitTagExpiry, price, true
}

func (o *OrderMgr) attribute(od *ormo.InOutOrder, li *ledgerInst, funding, income float64) {
	if funding == 0 && income == 0 {
		return
	}
	ledger := od.Ledger()
	if ledger == nil {
		ledger = &ormo.OrderLedger{Currency: li.settle, Multiplier: li.rules.Multiplier(), Inverse: li.rules.Inverse()}
		od.SetLedger(ledger)
	}
	ledger.Funding += funding
	ledger.Income += income
	od.DirtyInfo = true
}

// checkLiquidation applies the rule-driven liquidation test to the account: equity below the maintenance
// margin of its margined positions. An account that cannot be valued is not liquidated (the ledger warns
// once about what is missing).
func (o *LocalOrderMgr) checkLiquidation() *errs.Error {
	w := o.wallet
	if w == nil || w.ledger == nil {
		return nil
	}
	if err := o.liquidateIsolated(w.ledger); err != nil {
		return err
	}
	due, v, ok := w.ledger.LiquidationDue()
	if !ok || !due {
		return nil
	}
	return errs.NewMsg(core.ErrLiquidation, "account %s liquidation: equity %s < maintenance margin %s %s",
		o.Account, v.Equity.StringFixed(4), v.MaintMargin.StringFixed(4), v.Base)
}

// liquidateIsolated closes, at the last price, every isolated position whose own margin no longer covers its
// maintenance requirement (exit tag liquidation). The account goes on: the loss of such a position was limited to
// its margin when it closed (AccountLedger.CapLoss).
func (o *LocalOrderMgr) liquidateIsolated(l *AccountLedger) *errs.Error {
	due := l.IsolatedDue()
	if len(due) == 0 {
		return nil
	}
	sids := make(map[int64]bool, len(due))
	for _, li := range due {
		sids[int64(li.sid)] = true
	}
	openOds, lock := o.openOrders()
	lock.Lock()
	var hold []*ormo.InOutOrder
	for _, od := range executionOpenOrders(openOds, o.executionDeps()) {
		if sids[od.Sid] && od.Status < ormo.InOutStatusFullExit && od.Enter != nil && od.Enter.Filled > 0 {
			hold = append(hold, od)
		}
	}
	lock.Unlock()
	if len(hold) == 0 {
		return nil
	}
	slices.SortFunc(hold, func(a, b *ormo.InOutOrder) int { return cmp.Compare(a.ID, b.ID) })
	req := &strat.ExitReq{Tag: core.ExitTagLiquidation, Dirt: core.OdDirtBoth, Force: true}
	if err := o.ExitAndFill(hold, req); err != nil {
		return err
	}
	o.Logger().Warn("isolated margin liquidation", zap.String("account", o.Account), zap.Int("orders", len(hold)))
	return nil
}
