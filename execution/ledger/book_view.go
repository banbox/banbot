package ledger

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/market/rule"
)

// FXRates converts between currencies. Rate returns how many units of to one unit of from is worth; ok is
// false when the rate is not known. Implementations must not return a zero or guessed rate.
type FXRates interface {
	Rate(from, to string) (rate dnum.Dec, ok bool)
}

// FXTable is a fixed FXRates table keyed "FROM/TO". It answers a pair from its direct entry or from the
// inverse entry, and identical currencies with 1.
type FXTable map[string]dnum.Dec

func (t FXTable) Rate(from, to string) (dnum.Dec, bool) {
	if from == to {
		return dnum.NewFromInt(1), true
	}
	if r, ok := t[from+"/"+to]; ok && r.IsPositive() {
		return r, true
	}
	if r, ok := t[to+"/"+from]; ok && r.IsPositive() {
		return dnum.NewFromInt(1).Div(r), true
	}
	return dnum.Zero, false
}

// Marks supplies valuation prices. ok is false when an instrument has no usable price.
type Marks interface {
	Mark(instrument string) (price dnum.Dec, ok bool)
}

// MarkTable is a fixed Marks table.
type MarkTable map[string]dnum.Dec

func (t MarkTable) Mark(instrument string) (dnum.Dec, bool) {
	p, ok := t[instrument]
	return p, ok
}

// AccountValue is the account valued in its base currency.
//
// Available is false when a needed FX rate or mark is missing: the amounts are then not meaningful and must
// not be used. An unavailable value is never reported as zero equity; Missing* say what was missing.
type AccountValue struct {
	Base      string
	Available bool
	// Equity = Cash + Receivable + PositionValue + Accrued.
	Equity dnum.Dec
	// Cash is settled plus unsettled cash of every currency.
	Cash       dnum.Dec
	Receivable dnum.Dec
	// PositionValue is the market value of spot-model holdings (negative for shorts) plus the unrealised
	// profit of contracts. A bond is valued at its clean mark: its accrued interest is Accrued.
	PositionValue dnum.Dec
	// Accrued is the interest accrued on bond positions at the valuation time (Book.SetValuationTime),
	// negative for short positions; zero until a valuation time is set.
	Accrued dnum.Dec
	// Unrealized is the open profit of all positions against their basis.
	Unrealized dnum.Dec
	// InitMargin and MaintMargin are the rule sets' requirements for the open positions. Fully paid
	// positions (margin mode cash) need no maintenance margin.
	InitMargin  dnum.Dec
	MaintMargin dnum.Dec

	// MarginUnknown lists short options whose margin neither the venue nor the rule set declares: their margin
	// is understated (premium only).
	MarginUnknown []string
	MissingRates  []string // "FROM/TO" pairs
	MissingMarks  []string // instrument ids
}

// Amount returns the equity and whether it is available.
func (v AccountValue) Amount() (dnum.Dec, bool) { return v.Equity, v.Available }

// ErrValueUnavailable is returned by helpers that need an available AccountValue.
var ErrValueUnavailable = errors.New("execution: account value is unavailable (missing FX rate or mark)")

// LiquidationDue reports whether the account's equity no longer covers the maintenance margin of its
// margined positions. An account that only holds fully paid positions has no maintenance requirement and is
// never liquidated by this rule; an unavailable value is an error, not a decision.
func (v AccountValue) LiquidationDue() (bool, error) {
	if !v.Available {
		return false, ErrValueUnavailable
	}
	return v.MaintMargin.IsPositive() && v.Equity.LessThan(v.MaintMargin), nil
}

// Value prices the whole account in the base currency. A Book that TrackMarks values it incrementally (see
// book_valagg.go); any other Book prices every position, as ValueFull does.
func (b *Book) Value(marks Marks, fx FXRates) (AccountValue, error) {
	if b.track {
		return b.valueTracked(marks, fx)
	}
	return b.ValueFull(marks, fx)
}

// ValueFull prices the whole account in the base currency from scratch: every held position is valued at its
// mark. It is the reference the incremental Value is checked against.
func (b *Book) ValueFull(marks Marks, fx FXRates) (AccountValue, error) {
	v := AccountValue{Base: b.base, Available: true}
	if err := b.LoadAll(); err != nil {
		return v, err
	}
	var missing map[string]bool // allocated on the first missing rate
	convert := func(amount dnum.Dec, currency string) dnum.Dec {
		if amount.IsZero() || currency == b.base {
			return amount
		}
		var rate dnum.Dec
		ok := false
		if fx != nil {
			rate, ok = fx.Rate(currency, b.base)
		}
		if !ok || !rate.IsPositive() {
			if pair := currency + "/" + b.base; !missing[pair] {
				if missing == nil {
					missing = map[string]bool{}
				}
				missing[pair] = true
				v.MissingRates = append(v.MissingRates, pair)
			}
			return dnum.Zero
		}
		return amount.Mul(rate)
	}
	// Sums of exact decimals do not depend on the order, so the maps are walked as they are; only the lists
	// of missing inputs are sorted (below) to stay deterministic.
	for currency, c := range b.CashByCurrency {
		v.Cash = addNonZero(v.Cash, convert(c.Total(), currency))
		v.Receivable = addNonZero(v.Receivable, convert(c.Receivable, currency))
	}
	for id, p := range b.Pos {
		if p.Long.Total() == 0 && p.Short.Total() == 0 {
			continue
		}
		bi, ok := b.Insts[id]
		if !ok {
			return v, fmt.Errorf("%w: %s", ErrUnknownInstrument, id)
		}
		var mark dnum.Dec
		ok = false
		if marks != nil {
			mark, ok = marks.Mark(id)
		}
		if !ok || !bi.ValidMark(mark) {
			v.MissingMarks = append(v.MissingMarks, id)
			continue
		}
		var under dnum.Dec
		if bi.IsOption() && bi.Option != nil && p.Short.Total() > 0 {
			// a short option is margined on the underlying's price: without it the value is unavailable
			uok := false
			if marks != nil {
				under, uok = marks.Mark(bi.Option.UnderlyingID)
			}
			if !uok || !under.IsPositive() {
				v.MissingMarks = append(v.MissingMarks, bi.Option.UnderlyingID)
				continue
			}
		}
		pv := b.positionValue(id, bi, p, mark, under)
		if pv.marginUnknown {
			v.MarginUnknown = append(v.MarginUnknown, id)
		}
		if bi.Bond != nil && b.valuedAtMS > 0 {
			if acc, err := b.accruedValue(bi, p); err == nil {
				v.Accrued = addNonZero(v.Accrued, convert(acc, bi.SettlementCurrency))
			}
		}
		v.PositionValue = addNonZero(v.PositionValue, convert(pv.held, bi.SettlementCurrency))
		v.Unrealized = addNonZero(v.Unrealized, convert(pv.unrealized, bi.SettlementCurrency))
		v.InitMargin = addNonZero(v.InitMargin, convert(pv.init, bi.SettlementCurrency))
		v.MaintMargin = addNonZero(v.MaintMargin, convert(pv.maint, bi.SettlementCurrency))
	}
	if len(v.MissingRates) > 0 || len(v.MissingMarks) > 0 {
		sort.Strings(v.MissingRates)
		sort.Strings(v.MissingMarks)
		// never a partial number: an unavailable value carries no amounts
		return AccountValue{Base: b.base, MissingRates: v.MissingRates, MissingMarks: v.MissingMarks}, nil
	}
	sort.Strings(v.MarginUnknown)
	v.Equity = addNonZero(addNonZero(addNonZero(v.Cash, v.Receivable), v.PositionValue), v.Accrued)
	return v, nil
}

// addNonZero is a+b without the big-number work of adding a zero.
func addNonZero(a, b dnum.Dec) dnum.Dec {
	if b.IsZero() {
		return a
	}
	if a.IsZero() {
		return b
	}
	return a.Add(b)
}

// ---- order entry ----

// OrderRequest describes an order before it is sent.
type OrderRequest struct {
	ID         string // working-order identity, required by PlaceOrder
	Instrument string
	Side       OrderSide
	// Reduce closes an existing position (a sell reduces the long side, a buy the short side); otherwise
	// the order opens or adds. Strategies only say "reduce": the ledger adds the open/close flags.
	Reduce bool
	// Qty is the wanted quantity in instrument units; it is rounded down to what the rules accept.
	Qty float64
	// Price is the limit price, 0 for a market order. RefPrice is the price a market order is valued at.
	Price, RefPrice float64
	// Status is the instrument's status of the day from the data feed (rule.Status*), "" when unknown.
	Status string
	// Session is the kind of the trading session at submission (calendar.Kind*), "" to skip the check.
	Session  string
	Leverage float64
	// AccruedPerUnit is the interest accrued per quantity unit at the settlement date of a bond purchase: the
	// buyer pays it on top of the clean price (CheckFunds adds it to the needed cash).
	AccruedPerUnit float64
	// UnderlyingPrice is the price of the underlying of an option, needed for the margin of a short opening
	// order.
	UnderlyingPrice float64
	// CheckFunds verifies (and PlaceOrder reserves) the cash an opening order needs: the full value or the
	// initial margin, plus the estimated fee.
	CheckFunds bool
	// AtMS is the time the order is checked at; the rule set in force then applies (Instrument.RulesAt). 0 = the
	// time of the ledger's latest event.
	AtMS int64
}

// OrderLeg is one venue order of a checked request.
type OrderLeg struct {
	// Send is the flag the order carries (rule.OffsetNone on one-way markets).
	Send rule.Offset
	// Bucket is the position bucket the leg consumes; rule.OffsetClose when the rules do not say.
	Bucket rule.Offset
	Steps  int64
}

// OrderPlan is an accepted request: the rounded quantity and price and the legs to send.
type OrderPlan struct {
	Steps int64
	Qty   float64
	// Price is the limit rounded to the instrument's tick at that level; zero for a market order.
	Price dnum.Dec
	Legs  [2]OrderLeg
	N     int
	// Need is the cash an opening order requires in Currency (value or initial margin, plus estimated fee).
	Need     dnum.Dec
	Currency string
	// BucketsKnown is false when the rules do not say which bucket a reduction consumes.
	BucketsKnown bool
}

type orderCheck struct {
	b     *Book
	bi    *BookInst
	req   OrderRequest
	rs    *rule.RuleSet
	side  rule.Side
	price float64
	plan  OrderPlan
}

func (c *orderCheck) reject(why rule.Reason) (OrderPlan, error) {
	return OrderPlan{}, rejectRule(c.bi.ID, why)
}

// CheckOrder validates an order against the instrument's rule set and the ledger's position and cash, and
// returns what to send. A refusal is an *OrderRejection with a stable code.
//
// Opening orders: instrument status, short-selling rule, lot and minimum-quantity rounding, tick rounding
// of the limit, minimum notional, and (CheckFunds) buying power. Reductions: status, the sellable quantity
// (T+N locks and quantity reserved by other working orders excluded), odd-lot rounding, and the split into
// close-today / close-yesterday legs.
func (b *Book) CheckOrder(req OrderRequest) (OrderPlan, error) {
	c, err := b.beginOrderCheck(req)
	if err != nil {
		return OrderPlan{}, err
	}
	if req.Reduce {
		return c.planReduce()
	}
	return c.planOpen()
}

// beginOrderCheck validates the request shape, status/session and rounds the limit price.
func (b *Book) beginOrderCheck(req OrderRequest) (*orderCheck, error) {
	bi, ok := b.Insts[req.Instrument]
	if !ok {
		return nil, &OrderRejection{Instrument: req.Instrument, Code: RejectUnknownInstrument}
	}
	c := &orderCheck{b: b, bi: bi, req: req}
	if req.Side != Buy && req.Side != Sell || !(req.Qty > 0) || math.IsInf(req.Qty, 0) || req.Price < 0 || math.IsNaN(req.Price) {
		return nil, rejectRule(bi.ID, rule.BadInput)
	}
	if p := b.Pos[bi.ID]; p != nil && p.Closed {
		return nil, &OrderRejection{Instrument: bi.ID, Code: RejectPositionClosed}
	}
	c.side = rule.Buy
	if req.Side == Sell {
		c.side = rule.Sell
	}
	c.price = req.Price
	if c.price == 0 {
		c.price = req.RefPrice
	}
	c.plan.Currency = bi.SettlementCurrency
	c.plan.BucketsKnown = true
	c.rs = bi.rulesAtTime(cmp.Or(req.AtMS, b.atMS))
	if why := rule.StatusReason(req.Status, !req.Reduce); why != rule.OK {
		return nil, rejectRule(bi.ID, why)
	}
	if c.rs != nil && req.Session != "" && c.rs.SessionMode(req.Session) == rule.SessionClosed {
		return nil, &OrderRejection{Instrument: bi.ID, Code: RejectSessionClosed}
	}
	if req.Price > 0 {
		rounded := req.Price
		if c.rs != nil {
			var why rule.Reason
			if rounded, why = c.rs.RoundPrice(req.Price, c.side); why != rule.OK {
				return nil, rejectRule(bi.ID, why)
			}
		}
		c.plan.Price = dnum.NewFromFloat(rounded)
		if c.rs == nil {
			if _, rem := c.plan.Price.QuoRem(bi.PriceTick, 0); !rem.IsZero() {
				return nil, &OrderRejection{Instrument: bi.ID, Code: RejectPriceOffTick}
			}
		}
		c.price = rounded
	}
	return c, nil
}

// planReduce sizes a reducing order against the sellable quantity and splits it into close legs.
func (c *orderCheck) planReduce() (OrderPlan, error) {
	b, bi, req, rs, plan, reject := c.b, c.bi, c.req, c.rs, c.plan, c.reject
	closeSide := Long
	if req.Side == Buy {
		closeSide = Short
	}
	var sp SidePosition
	if p := b.Pos[bi.ID]; p != nil {
		sp = *p.Side(closeSide)
	}
	sellable := sp.Sellable()
	qty := math.Min(req.Qty, bi.Quantity(sellable))
	if rs != nil {
		if why := rs.CanClose(req.Qty, bi.Quantity(sellable)); why != rule.OK && why != rule.ExceedsSellable {
			return reject(why)
		}
		var why rule.Reason
		if qty, why = rs.RoundQty(false, req.Qty, bi.Quantity(sellable)); why != rule.OK {
			return reject(why)
		}
	} else if sellable == 0 {
		return reject(rule.NotSellable)
	}
	steps, ok := bi.StepsOf(qty)
	if !ok || steps <= 0 {
		if steps, ok = bi.StepsOf(math.Floor(qty/bi.stepF+1e-9) * bi.stepF); !ok || steps <= 0 {
			return reject(rule.BelowLot)
		}
	}
	plan.Steps, plan.Qty = steps, bi.Quantity(steps)
	if rs == nil {
		plan.Legs[0], plan.N = OrderLeg{Bucket: rule.OffsetClose, Steps: steps}, 1
		return plan, nil
	}
	// locked and reserved quantity is not closable: take it out of today's bucket first (it was
	// bought last), then out of yesterday's
	blocked := sp.Total() - sellable
	today := max(0, sp.Today-blocked)
	yesterday := sp.Yesterday - max(0, blocked-sp.Today)
	legs, n, why := rs.SplitClose(plan.Qty, bi.Quantity(today), bi.Quantity(yesterday))
	if why != rule.OK {
		return reject(why)
	}
	for i := 0; i < n; i++ {
		legSteps, ok := bi.StepsOf(legs[i].Qty)
		if !ok {
			return reject(rule.BadInput)
		}
		plan.Legs[i] = OrderLeg{Send: legs[i].Send, Bucket: legs[i].Offset, Steps: legSteps}
	}
	plan.N, plan.BucketsKnown = n, rs.CoverKnown()
	return plan, nil
}

// planOpen sizes an opening order: expiry, lot/min-quantity rounding, option margin and buying power.
func (c *orderCheck) planOpen() (OrderPlan, error) {
	b, bi, req, rs, plan, reject, side, price := c.b, c.bi, c.req, c.rs, c.plan, c.reject, c.side, c.price
	if bi.IsDated() && bi.ExpiryMS > 0 && b.atMS >= bi.ExpiryMS || bi.IsOption() && bi.Option != nil && b.atMS >= bi.Option.ExpiryMS ||
		bi.Bond != nil && b.atMS >= bi.Bond.MaturityAtMS() {
		return plan, &OrderRejection{Instrument: bi.ID, Code: RejectExpired}
	}
	qty := req.Qty
	if rs != nil {
		if why := rs.CanOpen(side); why != rule.OK {
			return reject(why)
		}
		var why rule.Reason
		if qty, why = rs.RoundQty(true, req.Qty, 0); why != rule.OK {
			return reject(why)
		}
		if price > 0 {
			if why := rs.CheckNotional(price, qty); why != rule.OK {
				return reject(why)
			}
		}
	} else if req.Side == Sell && !bi.ShortAllowed() {
		return reject(rule.NoShort)
	}
	steps, ok := bi.StepsOf(qty)
	if !ok {
		steps = int64(math.Floor(qty/bi.stepF + 1e-9))
	}
	if steps <= 0 || bi.RulesAt == nil && steps < bi.MinSteps { // with dated rules the minimum quantity is the rule set's of that time (RoundQty)
		return reject(rule.BelowMinQty)
	}
	plan.Steps, plan.Qty = steps, bi.Quantity(steps)
	if rs == nil && price > 0 && bi.Notional(steps, dnum.NewFromFloat(price)).LessThan(bi.MinNotional) {
		return reject(rule.BelowMinNotional)
	}
	send := rule.OffsetNone
	if bi.usesOffset {
		send = rule.OffsetOpen
	}
	plan.Legs[0], plan.N = OrderLeg{Send: send, Bucket: rule.OffsetOpen, Steps: steps}, 1
	shortOption := bi.IsOption() && req.Side == Sell
	var optionMargin dnum.Dec
	if shortOption {
		// A short option is never opened without a margin: the venue's amount or the rule set's model, and the
		// underlying's price to apply it to.
		var known bool
		optionMargin, known = bi.ShortOptionMargin(steps, dnum.NewFromFloat(price), dnum.NewFromFloat(req.UnderlyingPrice))
		if !known {
			code := RejectNoMarginModel
			if rs != nil && rs.Margin().Option.Known() && !(req.UnderlyingPrice > 0) {
				code = RejectUnderlyingUnavailable
			}
			return plan, &OrderRejection{Instrument: bi.ID, Code: code}
		}
	}
	if req.CheckFunds {
		if !(price > 0) {
			return reject(rule.BadInput)
		}
		need := bi.Notional(steps, dnum.NewFromFloat(price)).InexactFloat64()
		fee := 0.0
		if rs != nil {
			need = rs.InitMargin(side, price, plan.Qty, req.Leverage)
			if res := rs.Fee(rule.Fill{Side: side, Offset: send, Price: price, Qty: plan.Qty, TimeMS: b.atMS}, nil); res.Currency == bi.SettlementCurrency {
				fee = math.Max(res.Total, 0)
			}
		}
		if bi.Bond != nil && req.Side == Buy && req.AccruedPerUnit > 0 {
			need += req.AccruedPerUnit * plan.Qty
		}
		if shortOption {
			// the premium received offsets the requirement that includes it
			need = math.Max(optionMargin.InexactFloat64()-bi.Notional(steps, dnum.NewFromFloat(price)).InexactFloat64(), 0)
		}
		plan.Need = dnum.NewFromFloat(need + fee).RoundCeil(bi.MoneyScale)
		reuse := bi.settle.CashReuse
		power := dnum.Zero
		if c := b.CashByCurrency[bi.SettlementCurrency]; c != nil {
			power = c.BuyingPower(reuse)
		}
		if plan.Need.GreaterThan(power) {
			return plan, &OrderRejection{Instrument: bi.ID, Code: RejectInsufficientFunds}
		}
	}
	return plan, nil
}

// PlaceOrder checks a request and registers the working order with its reservations: the quantity of a
// reduction is frozen in the position (so that concurrent reduce orders cannot oversell) and, with
// CheckFunds, the cash of an opening order is frozen. Fills of the order release what they use; CloseOrder
// releases the rest. PlaceOrder is idempotent by req.ID.
func (b *Book) PlaceOrder(req OrderRequest) (OrderPlan, error) {
	var plan OrderPlan
	if !CanonicalID(req.ID) {
		return plan, errors.New("execution: working order needs an identity")
	}
	if old, ok := b.Orders[req.ID]; ok {
		if old.Instrument != req.Instrument || old.Side != req.Side || old.Reduce != req.Reduce {
			return plan, fmt.Errorf("%w: order %s", ErrEventReused, req.ID)
		}
		return OrderPlan{Steps: old.Steps, Currency: old.Currency, Need: old.FrozenCash}, nil
	}
	plan, err := b.CheckOrder(req)
	if err != nil {
		return plan, err
	}
	b.Begin(b.eventName("order:", req.ID), "Order", b.atMS)
	err = func() error {
		bi := b.Insts[req.Instrument]
		order, err := b.orderOf(req.ID, true)
		if err != nil {
			return err
		}
		*order = BookOrder{ID: req.ID, Instrument: bi.ID, Side: req.Side, Reduce: req.Reduce, Steps: plan.Steps, Currency: plan.Currency}
		if req.Reduce {
			p, err := b.PositionPtr(bi)
			if err != nil {
				return err
			}
			side := Long
			if req.Side == Buy {
				side = Short
			}
			p.Side(side).Frozen += plan.Steps
			order.FrozenSteps = plan.Steps
		} else if req.CheckFunds && plan.Need.IsPositive() {
			c, err := b.cashOf(plan.Currency)
			if err != nil {
				return err
			}
			c.Frozen = c.Frozen.Add(plan.Need)
			order.FrozenCash = plan.Need
		}
		return nil
	}()
	if err != nil {
		b.Rollback()
		return OrderPlan{}, err
	}
	b.Commit()
	return plan, nil
}

// CloseOrder ends a working order (filled, cancelled or rejected): its remaining reservations are released
// and its fee state is final. Closing an unknown or closed order is a no-op.
func (b *Book) CloseOrder(id string) error {
	if o, ok := b.Orders[id]; b.Backend == nil && (!ok || o.Closed) {
		return nil
	}
	b.Begin(b.eventName("order-close:", id), "Order", b.atMS)
	err := func() error {
		order, err := b.orderOf(id, false)
		if err != nil || order == nil || order.Closed {
			return err
		}
		if order.FrozenSteps > 0 {
			if bi, ok := b.Insts[order.Instrument]; ok {
				p, err := b.PositionPtr(bi)
				if err != nil {
					return err
				}
				side := Long
				if order.Side == Buy {
					side = Short
				}
				sp := p.Side(side)
				sp.Frozen = max(0, sp.Frozen-order.FrozenSteps)
			}
			order.FrozenSteps = 0
		}
		if err := b.unfreezeCash(order, order.FrozenCash); err != nil {
			return err
		}
		order.Closed = true
		return nil
	}()
	if err != nil {
		b.Rollback()
		return err
	}
	b.Commit()
	return nil
}
