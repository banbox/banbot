package orders

import (
	"cmp"
	"errors"
	"math"
	"slices"
	"strings"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// ledger returns the account ledger of the simulated account, nil when the account has none (a real account,
// or no base currency).
func (o *SimBroker) Ledger() *account.AccountLedger {
	w := o.WalletsForOrder()
	if w == nil {
		return nil
	}
	if w.Ledger() == nil {
		if _, err := w.EnsureLedger(); err != nil {
			return nil
		}
	}
	if w.Ledger().OnEvent == nil {
		w.Ledger().OnEvent = o.OnLedgerEvent
	}
	return w.Ledger()
}

// ledgerInst registers the order's instrument in the ledger.
func (o *SimBroker) LedgerInst(od *ormo.InOutOrder) (*account.AccountLedger, *account.LedgerInst, *errs.Error) {
	l := o.Ledger()
	if l == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "simulated account %s has no ledger: set base_currency and wallet_amounts", o.Account)
	}
	if li := l.Insts[int32(od.Sid)]; li != nil {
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
func (o *SimBroker) loadFunding(l *account.AccountLedger, li *account.LedgerInst) {
	if !li.Rules.Settlement().Funding || !o.IsBacktest() {
		return
	}
	pts, ok := o.SymbolFundingPoints(li.Ins.ID)
	if !ok {
		return
	}
	from := o.priceNow()
	if l.ClockMS > 0 && l.ClockMS < from {
		from = l.ClockMS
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
func (o *SimBroker) settleFunding(l *account.AccountLedger, li *account.LedgerInst, fillMS int64) *errs.Error {
	if !o.IsBacktest() {
		return nil
	}
	if err := l.SettleFundingTo(li, fillMS); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	return nil
}

// rejectionOf extracts the typed rejection of a ledger error.
func rejectionOf(err error) *ledger.OrderRejection {
	var rej *ledger.OrderRejection
	if errors.As(err, &rej) {
		return rej
	}
	return nil
}

// surfaceReject records a ledger rejection on the order (Info[OdInfoReject] holds the typed code) and logs
// it: the first rejection of each code per symbol as a warning, the rest at debug level.
func (o *SimBroker) surfaceReject(od *ormo.InOutOrder, code string, enter bool) {
	od.SetInfo(ormo.OdInfoReject, code)
	o.noteReject(od, code, enter)
}

// noteReject counts a refused request on od and tells the strategy and the log, without marking the order:
// the order itself goes on (a partial exit too small to trade leaves it open and whole).
func (o *SimBroker) noteReject(od *ormo.InOutOrder, code string, enter bool) {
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
func (o *SimBroker) RejectCounts() map[string]int {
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

// takerLimitFill decides, at fill time, whether a limit order that was marketable when placed (its limit crossed the
// reference price then, OdInfoMktLimit*) executes as a taker: it did when it filled at the market (a price other than
// its limit), which is the first bar's open. It then pays the taker fee and the adverse slippage of market fills,
// never beyond its limit; one that rested and later filled at its limit stays a maker. The decision uses only the
// reference price at placement and the fill price.
func (o *SimBroker) takerLimitFill(od *ormo.InOutOrder, enter bool, price float64) (float64, bool) {
	sub, flag, mark := od.Exit, ormo.OdInfoMktLimitExit, ormo.OdInfoTakerExit
	buy := od.Short
	if enter {
		sub, flag, mark, buy = od.Enter, ormo.OdInfoMktLimitEnter, ormo.OdInfoTakerEnter, !od.Short
	}
	if sub == nil || sub.Price <= 0 || od.GetInfoInt64(flag) == 0 || !isMakerType(sub.OrderType) ||
		math.Abs(price-sub.Price) <= sub.Price*1e-9 {
		return price, false
	}
	price = o.ohlcProfile().Slip(price, buy)
	if buy && price > sub.Price || !buy && price < sub.Price {
		price = sub.Price
	}
	od.SetInfo(mark, 1)
	return price, true
}

// normOrderType names a filled limit order by its fee side, as the venue fee calculation did.
func normOrderType(sub *ormo.ExOrder) {
	if sub.OrderType == banexg.OdTypeLimit {
		sub.OrderType = core.OdTypeLimitMaker
	}
}

func (o *SimBroker) minOpenRate() float64 {
	if cfg := o.WalletDeps.ConfigView(); cfg != nil && cfg.MinOpenRate != 0 {
		return cfg.MinOpenRate
	}
	return 0.5
}

// feeInSettle converts a fee charged in another currency to the order's settlement currency (0 when the
// rate is unknown: the ledger still charged it in its own currency).
func feeInSettle(l *account.AccountLedger, li *account.LedgerInst, fill account.LedgerFill) float64 {
	if fill.FeeCcy == "" || fill.FeeCcy == li.Settle {
		return fill.Fee
	}
	if rate, ok := l.Rate(fill.FeeCcy, li.Settle); ok {
		return fill.Fee * rate
	}
	return 0
}

// bookEntry sizes, checks and books the entry of od at the raw price. It returns a typed rejection when the
// ledger refuses the order (the order is then untouched).
func (o *SimBroker) bookEntry(od *ormo.InOutOrder, price float64, fillMS int64, status string) (*ledger.OrderRejection, *errs.Error) {
	l, li, err := o.LedgerInst(od)
	if err != nil {
		return nil, err
	}
	sub := od.Enter
	buy := !od.Short
	price = li.RawPrice(price)
	if rounded, why := l.RulesAt(li, fillMS).RoundPrice(price, 0); why == rule.OK {
		price = rounded
	}
	maker := isMakerType(sub.OrderType) && od.GetInfoInt64(ormo.OdInfoTakerEnter) == 0
	qty := sub.Amount
	if qty == 0 {
		var rej *ledger.OrderRejection
		if qty, rej = l.QtyFromCost(li, buy, od.GetInfoFloat64(ormo.OdInfoLegalCost), price, od.Leverage); rej != nil {
			return rej, nil
		}
	}
	if capRate := o.RuntimeCfg.volCapRate; capRate > 0 && o.fillTurnover > 0 && price > 0 && o.IsBacktest() {
		if maxQty := capRate * o.fillTurnover / price; qty > maxQty {
			qty = maxQty
			o.paths.noteCapCut()
		}
	}
	if o.IsBacktest() {
		// the funds freed by exits that fill later than this entry did not exist at its time
		l.SetEntryAsOf(fillMS)
	}
	check, cErr := l.CheckEntry(li, buy, qty, price, od.Leverage, o.minOpenRate(), maker, status)
	l.SetEntryAsOf(0)
	wallets := o.WalletsForOrder()
	if cErr != nil {
		rej := rejectionOf(cErr)
		if rej == nil {
			return nil, errs.New(core.ErrRunTime, cErr)
		}
		if rej.Code == ledger.RejectInsufficientFunds {
			wallets.RecordFundShortage(account.FundShortageEvent{Kind: account.FundShortEntryReject, Order: od.Key(), Coin: check.Currency,
				Required: check.Need, Available: check.Funds})
		}
		return rej, nil
	}
	if check.Reduced {
		wallets.RecordFundShortage(account.FundShortageEvent{Kind: account.FundShortEntryReduced, Order: od.Key(), Coin: check.Currency,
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
	ledger.Currency, ledger.Multiplier, ledger.Inverse = li.Settle, li.Rules.Multiplier(), li.Rules.Inverse()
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
func (o *SimBroker) bookExit(od *ormo.InOutOrder, price float64, fillMS int64, status string) (*ledger.OrderRejection, *errs.Error) {
	return o.bookExitWith(od, price, fillMS, status, o.forceClose)
}

// bookExitWith is bookExit; force books the close as a fact when the rules would refuse it now (the final
// close of a run sells positions still locked by T+N).
func (o *SimBroker) bookExitWith(od *ormo.InOutOrder, price float64, fillMS int64, status string, force bool) (*ledger.OrderRejection, *errs.Error) {
	l, li, err := o.LedgerInst(od)
	if err != nil {
		return nil, err
	}
	sub := od.Exit
	price = li.RawPrice(price)
	if !(o.IsBacktest() && o.RuntimeCfg.legacyExitPrice) {
		if rounded, why := l.RulesAt(li, fillMS).RoundPrice(price, 0); why == rule.OK {
			price = rounded
		}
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
	if li.Isolated {
		reserved, held = l.IsolatedReserved(li, od.Short)
	}
	freeBefore, freeKnown := 0.0, false
	if o.IsBacktest() {
		if li.Cash {
			freeBefore = l.CashPower(li)
		} else {
			freeBefore, freeKnown = l.FreeFunds()
		}
	}
	fill, fErr := l.FillExit(li, orderID, od.Short, qty, price, isMakerType(sub.OrderType) && od.GetInfoInt64(ormo.OdInfoTakerExit) == 0, fillMS, status)
	if fErr == nil && o.IsBacktest() {
		if li.Cash {
			l.NoteCashRelease(fillMS, l.CashPower(li)-freeBefore, li.Settle)
		} else if freeKnown {
			if freeAfter, ok := l.FreeFunds(); ok {
				l.NoteRelease(fillMS, freeAfter-freeBefore)
			}
		}
	}
	if fErr != nil && force && (rejectionOf(fErr) != nil || errors.Is(fErr, ledger.ErrNotSellable)) {
		code := rule.NotSellable.String()
		if rej := rejectionOf(fErr); rej != nil {
			code = rej.Code
		}
		od.SetInfo("forced_close", code)
		fill, fErr = l.BookFact(li, orderID, od.Short, false, qty, price, isMakerType(sub.OrderType) && od.GetInfoInt64(ormo.OdInfoTakerExit) == 0, nil, fillMS)
	}
	if fErr != nil {
		if rej := rejectionOf(fErr); rej != nil {
			return rej, nil
		}
		if errors.Is(fErr, ledger.ErrNotSellable) {
			return account.Reject(li, rule.NotSellable), nil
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
		ledger = &ormo.OrderLedger{Currency: li.Settle, Multiplier: li.Rules.Multiplier(), Inverse: li.Rules.Inverse()}
	}
	ledger.ExitFees = ledger.ExitFees.Add(fill.Items)
	ledger.Legs = append(ledger.Legs, fill.Legs...)
	ledger.Income += fill.Accrued
	if li.Isolated && held > 0 {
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

// approxFundingStepMS is the grid the constant-rate funding approximation accrues on: the 8h settlement times of a
// real perpetual (00:00, 08:00, 16:00 UTC).
const approxFundingStepMS = 8 * 3600 * 1000

// approxFundingOn tells whether the constant-rate funding approximation (bt_funding_apr) applies to an order: a
// backtest perpetual that has no funding data of its own.
func (o *SimBroker) approxFundingOn(li *account.LedgerInst, od *ormo.InOutOrder) bool {
	apr := o.RuntimeCfg.fundingApr
	if apr == 0 || !o.IsBacktest() || !li.Rules.Settlement().Funding {
		return false
	}
	if _, hasReal := o.SymbolFundingPoints(int32(od.Sid)); hasReal {
		return false
	}
	return !(o.RuntimeCfg.legacyApproxFunding && (apr < 0 || od.Short))
}

// bookApproxFunding books the approximate funding of the order's entry notional from its accrued time to toMS: the
// notional at entry x apr x holding years, paid by longs and received by shorts under a positive rate. It is a
// funding settlement of the ledger attributed to the order. The accrued time moves to toMS, so the sum of the
// bookings of a holding period equals one charge over the whole period.
func (o *SimBroker) bookApproxFunding(l *account.AccountLedger, li *account.LedgerInst, od *ormo.InOutOrder, toMS int64) {
	from := od.EnterAt
	if acc := od.Ledger(); acc != nil && acc.FundingAccrMS > from {
		from = acc.FundingAccrMS
	}
	if toMS == from {
		return
	}
	// an exit dated before the accrued time (a delist or data-gap exit is dated at the symbol's last bar, which
	// the accrual of that bar has already passed) gives the excess back
	span, sign := toMS-from, 1.0
	if span < 0 {
		span, sign = -span, -1
	}
	cost := sign * FundingApproxCost(od.Notional(od.Enter.Average, od.Enter.Filled), o.RuntimeCfg.fundingApr, span)
	if od.Short {
		cost = -cost
	}
	if cost == 0 {
		return
	}
	if od.Ledger() == nil {
		od.SetLedger(&ormo.OrderLedger{Currency: li.Settle, Multiplier: li.Rules.Multiplier(), Inverse: li.Rules.Inverse()})
	}
	// the ledger books money in whole units of the settlement scale: book the change of the rounded cumulative
	// funding, so the bookings of a holding period add up to the rounded single charge
	unit := math.Pow10(int(li.Inst.MoneyScale))
	was := od.Ledger().Funding
	cash := math.Round((was-cost)*unit)/unit - math.Round(was*unit)/unit
	if err := l.ApplyCash(li, ledger.EventFunding, cash, toMS); err != nil {
		o.Logger().Error("book approximate funding fail", zap.String("od", od.Key()), zap.Error(err))
		return
	}
	od.Ledger().Funding -= cost
	od.Ledger().FundingAccrMS = toMS
	od.SetInfo("funding_mode", "approx")
}

// settleApproxFunding books what is left of the order's approximate funding at its exit.
func (o *SimBroker) settleApproxFunding(l *account.AccountLedger, li *account.LedgerInst, od *ormo.InOutOrder, exitMS int64) {
	if !o.approxFundingOn(li, od) {
		return
	}
	if exitMS <= od.EnterAt {
		exitMS = o.priceNow()
	}
	o.bookApproxFunding(l, li, od, exitMS)
}

// accrueApproxFunding books the approximate funding of the open orders of the bar's instrument up to the last 8h
// settlement time the bar's end has reached, so the equity carries the funding while the position is held.
func (o *SimBroker) accrueApproxFunding(evt *orm.DataSeries) {
	l := o.Ledger()
	if l == nil || o.RuntimeCfg.fundingApr == 0 || !o.IsBacktest() {
		return
	}
	li := l.Insts[evt.Sid]
	if li == nil || !li.Rules.Settlement().Funding {
		return
	}
	endMS := evt.EndMS
	if endMS <= 0 {
		endMS = evt.TimeMS
	}
	grid := endMS / approxFundingStepMS * approxFundingStepMS
	if grid <= o.approxAccr[evt.Sid] {
		return
	}
	for _, od := range o.OpenOrdersOf(evt.Sid) {
		if od.EnterAt >= grid || !o.approxFundingOn(li, od) {
			continue
		}
		o.bookApproxFunding(l, li, od, grid)
	}
	if o.approxAccr == nil {
		o.approxAccr = make(map[int32]int64)
	}
	o.approxAccr[evt.Sid] = grid
}

// exitRejection tells whether the ledger would refuse closing the order now (the quantity bought today on
// a T+1 market, a suspended instrument). nil when it can be closed or was never filled.
func (o *SimBroker) exitRejection(od *ormo.InOutOrder, status string) *ledger.OrderRejection {
	if od == nil || od.Enter == nil || !(od.Enter.Filled > 0) {
		return nil
	}
	l := o.Ledger()
	if l == nil {
		return nil
	}
	li := l.Insts[int32(od.Sid)]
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
func marketState(li *account.LedgerInst, evt *orm.DataSeries) ledger.MarketState {
	var state ledger.MarketState
	if evt == nil {
		return state
	}
	if s, ok := evt.Values["status"].(string); ok {
		state.Status = s
	}
	return sessionState(state, li.Cal, evt.TimeMS, evt.EndMS)
}

func sessionState(state ledger.MarketState, cal *calendar.Calendar, startMS, endMS int64) ledger.MarketState {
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

// observeBar feeds the bar to the ledger before it is matched: settlement events due at its start are applied
// (day rolls, daily marks, funding, corporate actions), and the instrument's adjustment factor is noted.
func (o *SimBroker) advanceLedger(evt *orm.DataSeries) *errs.Error {
	w := o.Wallet
	if w == nil || w.Ledger() == nil {
		return nil
	}
	l := w.Ledger()
	if li := l.Insts[evt.Sid]; li != nil {
		li.Factor = evt.AdjFactor()
	}
	if l.Due(evt.TimeMS) {
		if l.OnEvent == nil {
			l.OnEvent = o.OnLedgerEvent
		}
		if err := l.Advance(evt.TimeMS); err != nil {
			return errs.New(core.ErrRunTime, err)
		}
	}
	return nil
}

// observeClose hands the finished bar's raw close (and settlement price) to the ledger as the instrument's mark.
func (o *SimBroker) observeClose(evt *orm.DataSeries) {
	w := o.Wallet
	if w == nil || w.Ledger() == nil {
		return
	}
	li := w.Ledger().Insts[evt.Sid]
	if li == nil {
		// marks of instruments the account never traded only matter as FX sources, read from the prices
		w.Ledger().ObserveFXSource()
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
	w.Ledger().ObserveBar(li, endMS, closeVal, settle)
	o.accrueApproxFunding(evt)
}

// openOrdersOf lists the account's open orders of an instrument that hold a position, in a stable order.
func (o *SimBroker) OpenOrdersOf(sid int32) []*ormo.InOutOrder {
	openOds, lock := o.OpenOrders()
	lock.Lock()
	var res []*ormo.InOutOrder
	for _, od := range openOds {
		if od != nil && int32(od.Sid) == sid && od.Status < ormo.InOutStatusFullExit && od.Enter != nil && od.Enter.Filled > 0 {
			res = append(res, od)
		}
	}
	lock.Unlock()
	SortOrdersByID(res)
	return res
}

// onLedgerEvent restates the round-trip records after a settlement event changed the ledger: funding, swap,
// dividends and coupons are attributed to the open orders of the instrument by quantity, a split restates
// their quantities and entry prices; an expiry, delisting, exercise, expiry close or bond redemption ends the
// position in the ledger and closes them at the price it settled at (see settleExit).
func (o *SimBroker) OnLedgerEvent(ev ledger.BookEvent, res ledger.EventResult) {
	l := o.Wallet.Ledger()
	li := l.ByID[ev.Instrument]
	if li == nil {
		return
	}
	switch ev.Kind {
	case ledger.EventFunding, ledger.EventSwap, ledger.EventDividend, ledger.EventCoupon,
		ledger.EventSplit, ledger.EventExpiry, ledger.EventDelist, ledger.EventExpiryClose, ledger.EventExercise,
		ledger.EventRedeem:
	default:
		return
	}
	orders := o.OpenOrdersOf(li.Sid)
	if len(orders) == 0 {
		return
	}
	price := ev.Price.InexactFloat64()
	switch ev.Kind {
	case ledger.EventFunding:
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
	case ledger.EventSwap:
		long, short := ev.PerUnit.InexactFloat64(), ev.PerUnitShort.InexactFloat64()
		for _, od := range orders {
			per := long
			if od.Short {
				per = short
			}
			o.attribute(od, li, od.Enter.Filled*per, 0)
		}
	case ledger.EventDividend, ledger.EventCoupon:
		per := ev.PerUnit.InexactFloat64() * (1 - ev.TaxRate.InexactFloat64())
		if ev.Currency != "" && ev.Currency != li.Settle {
			rate, ok := l.Rate(ev.Currency, li.Settle)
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
	case ledger.EventSplit:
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
	case ledger.EventExpiry, ledger.EventDelist, ledger.EventExpiryClose, ledger.EventExercise, ledger.EventRedeem:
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
			if o.CallBack != nil {
				o.CallBack(od, false)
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
func settleExit(li *account.LedgerInst, ev ledger.BookEvent) (tag string, price float64, ok bool) {
	price = ev.Price.InexactFloat64()
	opt := li.Inst.Option
	switch ev.Kind {
	case ledger.EventDelist:
		return ExitTagDelist, price, true
	case ledger.EventRedeem:
		return core.ExitTagRedeem, price, true
	case ledger.EventExpiryClose:
		return core.ExitTagExpiry, price, true
	case ledger.EventExercise:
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

func (o *SimBroker) attribute(od *ormo.InOutOrder, li *account.LedgerInst, funding, income float64) {
	if funding == 0 && income == 0 {
		return
	}
	ledger := od.Ledger()
	if ledger == nil {
		ledger = &ormo.OrderLedger{Currency: li.Settle, Multiplier: li.Rules.Multiplier(), Inverse: li.Rules.Inverse()}
		od.SetLedger(ledger)
	}
	ledger.Funding += funding
	ledger.Income += income
	od.DirtyInfo = true
}

// checkLiquidation applies the rule-driven liquidation test to the account: equity below the maintenance
// margin of its margined positions. An account that cannot be valued is not liquidated (the ledger warns
// once about what is missing).
func (o *SimBroker) CheckLiquidation() *errs.Error { return o.CheckLiquidationAt(nil) }

// CheckLiquidationAt is CheckLiquidation for the bar evt being matched: with bt_liquidation_intrabar the positions are
// valued at the worst price of that bar.
func (o *SimBroker) CheckLiquidationAt(evt *orm.DataSeries) *errs.Error {
	w := o.Wallet
	if w == nil || w.Ledger() == nil {
		return nil
	}
	if o.RuntimeCfg.liqIntrabar && o.IsBacktest() && evt != nil {
		if handled, err := o.checkLiquidationIntrabar(w.Ledger(), evt); handled {
			return err
		}
	}
	if err := o.liquidateIsolated(w.Ledger()); err != nil {
		return err
	}
	due, v, ok := w.Ledger().LiquidationDue()
	if !ok || !due {
		return nil
	}
	return errs.NewMsg(core.ErrLiquidation, "account %s liquidation: equity %s < maintenance margin %s %s",
		o.Account, v.Equity.StringFixed(4), v.MaintMargin.StringFixed(4), v.Base)
}

// liquidateIsolated closes, at the last price, every isolated position whose own margin no longer covers its
// maintenance requirement (exit tag liquidation). The account goes on: the loss of such a position was limited to
// its margin when it closed (AccountLedger.CapLoss).
func (o *SimBroker) liquidateIsolated(l *account.AccountLedger) *errs.Error {
	return o.liquidateIsolatedSids(l, l.IsolatedDue())
}

// liquidateIsolatedSids closes the positions of the given isolated instruments (see liquidateIsolated).
func (o *SimBroker) liquidateIsolatedSids(l *account.AccountLedger, due []*account.LedgerInst) *errs.Error {
	if len(due) == 0 {
		return nil
	}
	sids := make(map[int64]bool, len(due))
	for _, li := range due {
		sids[int64(li.Sid)] = true
	}
	openOds, lock := o.OpenOrders()
	lock.Lock()
	var hold []*ormo.InOutOrder
	for _, od := range ExecutionOpenOrders(openOds, o.ExecutionDeps()) {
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

// checkLiquidationIntrabar is CheckLiquidation with the positions valued at the worst price of the bar being
// matched (bt_liquidation_intrabar): the low of a net long, the high of a net short. The adverse prices of the
// instruments already processed at the same bar time stay in force, so the positions of one bar time count at their
// worst together. handled is false when the bar carries no usable range (the closes test runs instead).
func (o *SimBroker) checkLiquidationIntrabar(l *account.AccountLedger, evt *orm.DataSeries) (handled bool, err *errs.Error) {
	endMS := evt.EndMS
	if endMS <= 0 {
		endMS = evt.TimeMS
	}
	if o.liqSlotMS != endMS {
		o.liqSlotMS, o.liqMarks = endMS, nil
	}
	if li := l.Insts[evt.Sid]; li != nil && !li.Cash {
		high, hErr := evt.RawFloat("high")
		low, lErr := evt.RawFloat("low")
		if hErr == nil && lErr == nil && high > 0 && low > 0 {
			if p := l.AdverseMark(li, high, low); p > 0 {
				if o.liqMarks == nil {
					o.liqMarks = make(map[*account.LedgerInst]float64)
				}
				o.liqMarks[li] = p
			} else {
				delete(o.liqMarks, li)
			}
		}
	}
	if len(o.liqMarks) == 0 {
		return false, nil
	}
	// instruments that closed since their adverse price was taken no longer count
	for li := range o.liqMarks {
		if p := l.AdverseMark(li, 1, 1); p == 0 {
			delete(o.liqMarks, li)
		}
	}
	due, v, ok, isolated := l.LiquidationDueIntrabar(o.liqMarks)
	if len(isolated) > 0 {
		if err = o.liquidateIsolatedSids(l, isolated); err != nil {
			return true, err
		}
	}
	if !ok || !due {
		return true, nil
	}
	return true, errs.NewMsg(core.ErrLiquidation, "account %s liquidation: equity %s < maintenance margin %s %s (intrabar)",
		o.Account, v.Equity.StringFixed(4), v.MaintMargin.StringFixed(4), v.Base)
}
