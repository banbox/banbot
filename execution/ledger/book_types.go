package ledger

import (
	"errors"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/market/rule"
)

// PosSide is a position direction. Its numeric value is the sign of the position.
type PosSide int8

const (
	Long  PosSide = 1
	Short PosSide = -1
)

func (s PosSide) String() string {
	if s == Short {
		return "short"
	}
	return "long"
}

// LockTranche is a quantity that cannot be sold until Days more trading-day rolls have passed (T+N).
type LockTranche struct {
	Steps int64
	Days  int
}

// SidePosition is one direction of a position. Quantities are instrument steps.
//
// Invariants: Today, Yesterday and Frozen are never negative; locked ≤ Today + Yesterday;
// Sellable = Today + Yesterday − locked − Frozen, floored at 0.
type SidePosition struct {
	Today     int64         `json:",omitempty"` // opened since the last trading-day roll
	Yesterday int64         `json:",omitempty"` // carried over a roll
	Frozen    int64         `json:",omitempty"` // reserved by working reduce orders
	Locks     []LockTranche `json:",omitempty"` // T+N sell locks, oldest first
	// Cost is the open basis in the settlement currency: the value paid (spot model, clean of accrued
	// interest) or the open notional (contracts; restated to the settlement price by a daily mark).
	Cost dnum.Dec
	// Accrued is the accrued interest bought with the position and not yet recovered by a sale or coupon.
	Accrued dnum.Dec
}

func (p SidePosition) Total() int64 { return p.Today + p.Yesterday }

// Locked is the quantity under a T+N sell lock.
func (p SidePosition) Locked() int64 {
	var n int64
	for _, l := range p.Locks {
		n += l.Steps
	}
	return n
}

// Sellable is the quantity a new reduce order may close now.
func (p SidePosition) Sellable() int64 {
	return max(0, p.Total()-p.Locked()-p.Frozen)
}

func (p *SidePosition) Clone() SidePosition {
	c := *p
	if len(p.Locks) > 0 {
		c.Locks = append([]LockTranche(nil), p.Locks...)
	}
	return c
}

// Position is the account's holding of one instrument. A one-way (net) instrument has at most one non-empty
// side; a two-sided one may hold both.
type Position struct {
	Instrument string
	Version    string `json:",omitempty"` // instrument version the position was opened under
	Calendar   string `json:",omitempty"` // calendar whose rolls age this position
	Long       SidePosition
	Short      SidePosition
	// Cumulative results in the settlement currency.
	Realized dnum.Dec // closed trades, daily marks, expiry and delisting
	Fees     dnum.Dec // fees charged in the settlement currency
	Funding  dnum.Dec // perpetual funding and overnight swap
	Income   dnum.Dec // dividends and bond interest
	// LastSettle is the last settlement price of a daily mark, zero before the first one.
	LastSettle dnum.Dec
	// BucketsAssumed is set when a today/yesterday split was booked by assumption (the rules do not know
	// which bucket a reduction consumes, or a venue fill contradicted the book) and cleared by a venue
	// position report.
	BucketsAssumed bool `json:",omitempty"`
	// Closed is set by expiry or delisting: the position accepts no further trades.
	Closed bool `json:",omitempty"`
}

// Side returns the long or short half.
func (p *Position) Side(side PosSide) *SidePosition {
	if side == Short {
		return &p.Short
	}
	return &p.Long
}

// Net is the signed quantity in steps.
func (p Position) Net() int64 { return p.Long.Total() - p.Short.Total() }

func (p *Position) Clone() Position {
	c := *p
	c.Long, c.Short = p.Long.Clone(), p.Short.Clone()
	return c
}

// CashTranche is an amount that becomes settled cash after Days more rolls of Calendar.
type CashTranche struct {
	Amount   dnum.Dec
	Days     int
	Calendar string `json:",omitempty"`
}

// CashAccount is the cash of one currency.
//
//   - Available is settled cash. It may be negative while purchases are funded by unsettled proceeds, or
//     on a margin account in debit.
//   - Frozen is the part of the buying power reserved by working orders.
//   - Unsettled is sale proceeds waiting for their settlement day: usable for buying when the bought
//     instrument's rule set allows reuse, never withdrawable.
//   - Receivable is declared cash that has not been paid yet (a dividend between ex-date and pay date).
type CashAccount struct {
	Currency   string
	Available  dnum.Dec
	Frozen     dnum.Dec
	Unsettled  []CashTranche `json:",omitempty"`
	Receivable dnum.Dec
}

// UnsettledTotal sums the unsettled tranches.
func (c CashAccount) UnsettledTotal() dnum.Dec {
	sum := dnum.Zero
	for _, t := range c.Unsettled {
		sum = sum.Add(t.Amount)
	}
	return sum
}

// Total is settled plus unsettled cash (receivables are not cash yet).
func (c CashAccount) Total() dnum.Dec { return c.Available.Add(c.UnsettledTotal()) }

// BuyingPower is what a new purchase may spend: settled cash, plus unsettled proceeds when reuse is allowed,
// less reservations.
func (c CashAccount) BuyingPower(reuse bool) dnum.Dec {
	v := c.Available.Sub(c.Frozen)
	if reuse {
		v = v.Add(c.UnsettledTotal())
	}
	return v
}

// Withdrawable is settled cash that is neither reserved nor already spent against unsettled proceeds.
func (c CashAccount) Withdrawable() dnum.Dec {
	return dnum.Max(dnum.Zero, c.Available.Sub(c.Frozen))
}

func (c *CashAccount) Clone() CashAccount {
	d := *c
	if len(c.Unsettled) > 0 {
		d.Unsettled = append([]CashTranche(nil), c.Unsettled...)
	}
	return d
}

// FeeBreakdown is the itemised fee of a fill or order, all in Currency.
type FeeBreakdown struct {
	Currency   string   `json:",omitempty"`
	Total      dnum.Dec // sum of the items
	Commission dnum.Dec
	Tax        dnum.Dec // stamp duty and other transaction taxes
	Transfer   dnum.Dec
	Exchange   dnum.Dec
	Other      dnum.Dec // regulatory, clearing and unclassified components
}

func (f *FeeBreakdown) add(typ string, amount dnum.Dec) {
	switch typ {
	case rule.FeeCommission:
		f.Commission = f.Commission.Add(amount)
	case rule.FeeTax:
		f.Tax = f.Tax.Add(amount)
	case rule.FeeTransfer:
		f.Transfer = f.Transfer.Add(amount)
	case rule.FeeExchange:
		f.Exchange = f.Exchange.Add(amount)
	default:
		f.Other = f.Other.Add(amount)
	}
	f.Total = f.Total.Add(amount)
}

func (f *FeeBreakdown) merge(o FeeBreakdown) {
	if f.Currency == "" {
		f.Currency = o.Currency
	}
	f.Total, f.Commission, f.Tax = f.Total.Add(o.Total), f.Commission.Add(o.Commission), f.Tax.Add(o.Tax)
	f.Transfer, f.Exchange, f.Other = f.Transfer.Add(o.Transfer), f.Exchange.Add(o.Exchange), f.Other.Add(o.Other)
}

// BookOrder is the ledger's state of one working order: the reservations it holds and the running fee state
// that makes per-order minimums and caps apply once across its partial fills.
type BookOrder struct {
	ID          string
	Instrument  string
	Side        OrderSide
	Reduce      bool     `json:",omitempty"`
	Steps       int64    `json:",omitempty"` // ordered quantity, 0 when the order was first seen by a fill
	Filled      int64    `json:",omitempty"`
	FrozenSteps int64    `json:",omitempty"`
	FrozenCash  dnum.Dec // reserved in Currency
	Currency    string   `json:",omitempty"`
	FeeState    rule.FeeState
	Fees        FeeBreakdown // charged so far
	Closed      bool         `json:",omitempty"`
}

// Receivable is cash declared for the account and not yet paid.
type Receivable struct {
	ID         string // the declaring event
	Instrument string
	Currency   string
	Amount     dnum.Dec // negative: owed by a short position
	// Accrued is the accrued interest bought with the position that this payment repays (a coupon): it is
	// not income when the payment arrives.
	Accrued dnum.Dec `json:",omitempty"`
	// PayAtMS is when the declaring event pays it (0 = unknown, e.g. declared before the pay time was kept). A
	// restarted settlement host schedules the payment from it (SettleHost.SetSource).
	PayAtMS int64 `json:",omitempty"`
}

// BookEntry is one line of the ledger journal. Every applied event writes at least one.
type BookEntry struct {
	EventID    string
	Seq        int      `json:",omitempty"` // index within the event
	Kind       string   // "Trade" or an EventKind
	AtMS       int64    `json:",omitempty"`
	Instrument string   `json:",omitempty"`
	Side       PosSide  `json:",omitempty"` // position side changed
	Offset     string   `json:",omitempty"` // open / close / close_today / close_yesterday
	Steps      int64    `json:",omitempty"` // change of the side's total quantity
	Today      int64    `json:",omitempty"` // change of the today bucket
	Yesterday  int64    `json:",omitempty"` // change of the yesterday bucket
	Price      dnum.Dec // trade, settlement or reference price
	Currency   string   `json:",omitempty"`
	Cash       dnum.Dec // change of settled cash
	Unsettled  dnum.Dec // change of unsettled cash
	Receivable dnum.Dec // change of receivables
	Realized   dnum.Dec
	Fee        *FeeBreakdown `json:",omitempty"`
	// Assumed marks a today/yesterday split booked by the documented assumption; FeeAlt is then the fee of
	// the same fill had the venue consumed today's position first.
	Assumed bool      `json:",omitempty"`
	FeeAlt  *dnum.Dec `json:",omitempty"`
	Note    string    `json:",omitempty"`
}

// EventKind names a ledger event other than a trade.
type EventKind string

const (
	EventDeposit       EventKind = "Deposit"       // Currency, Amount
	EventWithdraw      EventKind = "Withdraw"      // Currency, Amount; limited to withdrawable cash
	EventConvert       EventKind = "Convert"       // Amount of Currency becomes Amount × Rate of ToCurrency
	EventRollDay       EventKind = "RollDay"       // Calendar, TradingDay
	EventMarkToMarket  EventKind = "MarkToMarket"  // Instrument, Price = settlement price
	EventFunding       EventKind = "Funding"       // Instrument, Rate + Price (mark), or Amount
	EventSwap          EventKind = "Swap"          // Instrument, PerUnit (long) + PerUnitShort, or Amount
	EventDividend      EventKind = "Dividend"      // ex-date: Instrument, PerUnit, TaxRate, Currency
	EventDividendPay   EventKind = "DividendPay"   // pay date: Ref = id of the Dividend event
	EventSplit         EventKind = "Split"         // Instrument, Ratio (new per old), Price for the fraction
	EventRights        EventKind = "Rights"        // Instrument, Ratio (entitlement per unit), Price, Steps subscribed
	EventExpiry        EventKind = "Expiry"        // Instrument, Price = final settlement price / option fixing
	EventDelist        EventKind = "Delist"        // Instrument, Price = cash paid per unit (may be zero)
	EventCoupon        EventKind = "Coupon"        // Instrument, PerUnit, Currency; PayAtMS later than AtMS declares a receivable
	EventCouponPay     EventKind = "CouponPay"     // pay date: Ref = id of the Coupon event
	EventRedeem        EventKind = "Redeem"        // Instrument (bond), Price = redemption price per 100 of face
	EventExpiryClose   EventKind = "ExpiryClose"   // Instrument (physically delivered option), Price = premium to cash out at
	EventExercise      EventKind = "Exercise"      // Instrument (option), Price = underlying price, Steps = quantity (0 = all)
	EventVenuePosition EventKind = "VenuePosition" // Instrument, Long / Short as reported by the venue
)

// VenueSide is one direction of a venue position report, in steps.
type VenueSide struct {
	Total int64
	Today int64
	// TodayKnown says the venue distinguishes today's quantity; otherwise only Total is authoritative.
	TodayKnown bool `json:",omitempty"`
}

// BookEvent is a ledger event other than a trade. ID is its idempotency key: applying the same event twice
// changes nothing, reusing an ID with different content is an error.
type BookEvent struct {
	ID         string
	Kind       EventKind
	AtMS       int64  `json:",omitempty"`
	Instrument string `json:",omitempty"`

	Calendar   string `json:",omitempty"`
	TradingDay int32  `json:",omitempty"` // YYYYMMDD of the day that begins

	Currency   string   `json:",omitempty"`
	ToCurrency string   `json:",omitempty"`
	Amount     dnum.Dec // explicit cash amount; positive credits the account
	Rate       dnum.Dec
	Price      dnum.Dec
	// PerUnit amounts are per quantity unit (share, contract, unit of face value).
	PerUnit      dnum.Dec
	PerUnitShort dnum.Dec
	Ratio        dnum.Dec
	TaxRate      dnum.Dec
	Steps        int64  `json:",omitempty"`
	Ref          string `json:",omitempty"`
	// PayAtMS is when a declared amount is paid (Coupon, Dividend): later than AtMS it makes a coupon a receivable
	// settled by a CouponPay event, the record or ex-date convention of the market. A dividend's receivable keeps
	// it, so that the payment can be scheduled again from the ledger after a restart.
	PayAtMS int64 `json:",omitempty"`

	Long  *VenueSide `json:",omitempty"`
	Short *VenueSide `json:",omitempty"`
}

// Trade is one fill.
type Trade struct {
	ID         string // idempotency key
	OrderID    string // the working order it belongs to; "" = a one-fill order
	Instrument string
	Side       OrderSide
	// Offset is the open/close flag of the fill. OffsetNone lets the ledger decide: reduce the opposite side
	// first and open the rest. A two-sided instrument takes OffsetOpen or one of the close flags.
	Offset rule.Offset
	Steps  int64
	Price  dnum.Dec
	// Cost is the exact settlement notional when the venue reports it (cumulative snapshots); zero = derived
	// from Steps and Price.
	Cost  dnum.Dec
	Maker bool
	AtMS  int64
	// Fee is the venue-reported fee, authoritative when set. nil = charged by the instrument's rule set
	// with the order's fee state.
	Fee *FeeBreakdown
	// Accrued is the accrued interest of the fill (bonds): paid by the buyer on top of the clean price.
	Accrued dnum.Dec
	// Venue marks a fill reported by a venue. It is booked as a fact: sell locks are not enforced and a
	// bucket the book believes too small is completed from the other one (the position is then flagged
	// BucketsAssumed until the next venue position report).
	Venue bool
}

// TradeLeg is the part of a fill that changed one position bucket set.
type TradeLeg struct {
	Side      PosSide
	Offset    rule.Offset // OffsetOpen, or the bucket rule the close was booked under
	Steps     int64
	Today     int64 // signed change of the today bucket
	Yesterday int64
	Realized  dnum.Dec
	Fee       FeeBreakdown
}

// TradeResult reports what a fill did.
type TradeResult struct {
	Applied  bool // false: the event was already applied
	Legs     [3]TradeLeg
	N        int
	Realized dnum.Dec
	Fee      FeeBreakdown
	// Cash is the change of the settlement currency's cash (settled + unsettled), fees in that currency included.
	Cash      dnum.Dec
	Unsettled dnum.Dec // the part of Cash that is not settled yet
	// Assumed: the today/yesterday split followed the bookkeeping assumption. FeeAlt is the fee under the
	// opposite extreme (today's position consumed first).
	Assumed bool
	FeeAlt  dnum.Dec
}

// Errors of the ledger.
var (
	ErrUnknownInstrument = errors.New("execution: instrument is not registered in the ledger")
	ErrEventReused       = errors.New("execution: event identity reused with different content")
	ErrNotApplicable     = errors.New("execution: event does not apply to the instrument")
	ErrExceedsPosition   = errors.New("execution: reduction exceeds the position")
	ErrNotSellable       = errors.New("execution: quantity is locked or reserved")
	ErrBucketShort       = errors.New("execution: position bucket is smaller than the reduction")
	ErrPositionClosed    = errors.New("execution: position was settled by expiry or delisting")
	ErrInsufficientCash  = errors.New("execution: insufficient cash")
	ErrPositionMismatch  = errors.New("execution: venue position differs from the ledger")
	// ErrNoReceivable: a DividendPay names a dividend that declared nothing for the account (it held no
	// position at the ex-date) or that was already paid.
	ErrNoReceivable = errors.New("execution: nothing receivable")
)

// OrderRejection is a typed order-entry rejection. Code is stable snake_case: a rule.Reason code
// (below_lot, no_short, not_sellable, limit_up, ...) or one of the ledger's own Reject* codes.
type OrderRejection struct {
	Instrument string
	Code       string
	Rule       rule.Reason // the rule reason, OK for ledger codes
}

const (
	RejectInsufficientFunds        = rule.CodeInsufficientFunds
	RejectInsufficientFundsPending = rule.CodeInsufficientFundsPending
	RejectSessionClosed            = rule.CodeSessionClosed
	RejectUnknownInstrument        = rule.CodeUnknownInstrument
	RejectPositionClosed           = rule.CodePositionClosed
	RejectExpired                  = rule.CodeExpired
	RejectPriceOffTick             = rule.CodePriceOffTick
	// RejectNoMarginModel: a short option order on an instrument whose margin neither the venue nor the rule
	// set declares; RejectUnderlyingUnavailable: the underlying's price needed for that margin is not known.
	RejectNoMarginModel         = rule.CodeNoMarginModel
	RejectUnderlyingUnavailable = rule.CodeUnderlyingUnavailable
)

func (e *OrderRejection) Error() string {
	return "execution: order rejected: " + e.Code + " (" + e.Instrument + ")"
}

// Is matches another rejection with the same code, so errors.Is(err, &OrderRejection{Code: "no_short"}) works.
func (e *OrderRejection) Is(target error) bool {
	t, ok := target.(*OrderRejection)
	return ok && t.Code == e.Code
}

func rejectRule(instrument string, why rule.Reason) *OrderRejection {
	return &OrderRejection{Instrument: instrument, Code: why.String(), Rule: why}
}

// BookSnapshot is the complete stored state of a Book.
type BookSnapshot struct {
	Base        string
	Cash        []CashAccount
	Positions   []Position
	Orders      []BookOrder
	Receivables []Receivable
	Days        map[string]int32 // last rolled trading day per calendar
	Events      map[string]uint64
}

func SortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
