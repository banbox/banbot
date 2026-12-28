package ledger

import (
	"errors"
	"fmt"
	"strings"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/market/rule"
)

// Valuation models. Which one an instrument uses is derived from its rule set by NewInstrument; the
// literals remain valid for descriptors built without one (tests, research instruments).
const (
	// ValuationLinearPerpetual settles profit and loss only, with no expiry: perpetual swaps and margin
	// FX / CFD positions. PnL = quantity × contract size × price difference.
	ValuationLinearPerpetual = "linear_perpetual"
	// ValuationLinearFuture is the same payoff for a dated contract (multiplier futures).
	ValuationLinearFuture = "linear_future"
	// ValuationInversePerpetual and ValuationInverseFuture settle in the base currency:
	// PnL = quantity × contract size × (1/entry − 1/exit).
	ValuationInversePerpetual = "inverse_perpetual"
	ValuationInverseFuture    = "inverse_future"
	// ValuationSpot exchanges the full value for cash: crypto spot, stocks, ETFs, bonds.
	ValuationSpot       = "spot"
	ValuationCashOption = "cash_european_option"
)

// Instrument fixes the ledger units and the valuation model of one instrument.
//
// NewInstrument derives every field from a *rule.RuleSet, which stays attached as Rules. The stored fields
// are the snapshot the ledger persists inside lots, orders and plans; Version hashes the resolved rules, so a
// rule change is a new instrument version. Rules is not serialised: a decoded descriptor is re-bound to its
// rule set by identity and version (Store.BindInstruments, Book.Register). A descriptor without Rules behaves
// as a plain one-way instrument with no lot, lock, bucket or settlement-cycle rules.
type Instrument struct {
	ID        string
	Version   string
	Valuation string          // one of the Valuation* models
	Option    *EuropeanOption `json:",omitempty"`
	// Bond holds the terms of a bond: the coupon schedule, accrued interest and redemption. Only the spot
	// model carries it.
	Bond               *BondTerms `json:",omitempty"`
	SettlementCurrency string
	QuantityStep       dnum.Dec
	ContractSize       dnum.Dec
	PriceTick          dnum.Dec
	MoneyScale         int32
	MinSteps           int64
	MinNotional        dnum.Dec
	// ExpiryMS is the last trading time of a dated contract, 0 when unknown or not dated.
	ExpiryMS int64 `json:",omitempty"`
	// Calendar names the trading calendar whose day rolls move this instrument's today position to yesterday
	// and release its sell locks and unsettled cash. "" is the account's default calendar.
	Calendar string `json:",omitempty"`
	// Rules is the rule set the descriptor was derived from; nil for a plain descriptor.
	Rules *rule.RuleSet `json:"-"`
	// RulesAt, when set, gives the rule set in force at a time (a backtest with dated rule versions): order
	// admission (rounding, minimum quantity and notional) and fees follow it, so an order is checked against the
	// rules of its own time. Rules stays the descriptor's base (units, valuation, margin, settlement). nil = Rules at
	// every time.
	RulesAt func(atMS int64) *rule.RuleSet `json:"-"`
	// baseRate is the valuation context of a descriptor inside an AccountSnapshot: units of the account's
	// base currency per unit of SettlementCurrency (zero = 1). It is never stored; only the risk amounts
	// (RiskGross, Collateral, BaseNotional, VirtualLot.EquityValue) apply it.
	baseRate dnum.Dec
}

// inBase converts an amount in the settlement currency with the descriptor's valuation context.
func (i Instrument) InBase(amount dnum.Dec) dnum.Dec {
	if i.baseRate.IsZero() {
		return amount
	}
	return amount.Mul(i.baseRate)
}

// BaseNotional is Notional valued in the account's base currency (see AccountSnapshot.Valued).
func (i Instrument) BaseNotional(steps int64, price dnum.Dec) dnum.Dec {
	return i.InBase(i.Notional(steps, price))
}

// Validate checks the descriptor for the account store. A cash option may declare the research stress bound its
// collateral is computed from (EuropeanOption.UnderlyingStressMax); a venue-derived option declares none and is
// margined by the venue's amount or the rule set's option margin model (see Instrument.Collateral and the
// admission gate of Store.PrepareOrder).
func (i Instrument) Validate() error {
	if err := i.ValidateStress(false); err != nil {
		return err
	}
	return nil
}

// validateBook is Validate for the ledger Book.
func (i Instrument) validateBook() error { return i.ValidateStress(false) }

func (i Instrument) ValidateStress(needStress bool) error {
	if !CanonicalID(i.ID) || !CanonicalID(i.Version) || !CanonicalID(i.SettlementCurrency) || !i.QuantityStep.IsPositive() || !i.ContractSize.IsPositive() || !i.PriceTick.IsPositive() || i.MoneyScale < 0 || i.MoneyScale > 18 || i.MinSteps < 0 || i.MinNotional.IsNegative() || i.ExpiryMS < 0 {
		return errors.New("execution: invalid instrument units/version/scale")
	}
	switch i.Valuation {
	case ValuationCashOption:
		if i.Option == nil || !CanonicalID(i.Option.UnderlyingID) || i.Option.UnderlyingID == i.ID || (i.Option.Right != "call" && i.Option.Right != "put") || !i.Option.Strike.IsPositive() || i.Option.ExpiryMS <= 0 || i.Option.UnderlyingStressMax.IsNegative() || needStress && !i.Option.UnderlyingStressMax.IsPositive() {
			return errors.New("execution: option requires a payoff identity (underlying, call or put, strike, expiry)")
		}
		switch i.Option.Exercise {
		case "", ExerciseEuropean, ExerciseAmerican, ExerciseBermudan:
		default:
			return fmt.Errorf("execution: unknown option exercise style %q", i.Option.Exercise)
		}
		switch i.Option.Delivery {
		case "", DeliveryCash, DeliveryPhysical:
		default:
			return fmt.Errorf("execution: unknown option delivery %q", i.Option.Delivery)
		}
	case ValuationLinearPerpetual, ValuationLinearFuture, ValuationInversePerpetual, ValuationInverseFuture, ValuationSpot:
		if i.Option != nil {
			return errors.New("execution: unsupported valuation contract")
		}
	default:
		return errors.New("execution: unsupported valuation contract")
	}
	if i.Bond != nil {
		if i.Valuation != ValuationSpot {
			return errors.New("execution: bond terms need the spot valuation")
		}
		if err := i.Bond.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func CanonicalID(s string) bool { return s != "" && strings.TrimSpace(s) == s }

// Notional is the value of steps quantity steps at price in the settlement currency: quantity × contract
// size × price, or quantity × contract size / price for an inverse contract (rounded half-up to the money
// scale, because the quotient is not a finite decimal).
func (i Instrument) Notional(steps int64, price dnum.Dec) dnum.Dec {
	units := i.units(steps)
	if i.IsInverse() {
		if !price.IsPositive() {
			return dnum.Zero
		}
		return units.DivRound(price, i.MoneyScale)
	}
	return units.Mul(price)
}

// FundingCash is the cash one funding settlement moves for signed steps (positive long): rate x notional rounded
// to MoneyScale, paid by longs and received by shorts at a positive rate. It is the one rounding rule of funding:
// the simulated venue (per side) and the account ledger (per lot) both use it, so their cash agrees to the digit.
func (i Instrument) FundingCash(steps int64, price, rate dnum.Dec) dnum.Dec {
	return i.Notional(steps, price).Mul(rate).Neg().Round(i.MoneyScale)
}

// units is the quantity of steps times the contract size: base units of a linear or spot instrument, the face
// value in the quote currency of an inverse contract.
func (i Instrument) units(steps int64) dnum.Dec {
	return dnum.NewFromInt(steps).Mul(i.QuantityStep).Mul(i.ContractSize)
}

// AveragePrice is the price at which steps cost basis (a sum of Notional values): basis / units, or units /
// basis for an inverse contract. steps and basis must be positive.
func (i Instrument) AveragePrice(steps int64, basis dnum.Dec) dnum.Dec {
	if i.IsInverse() {
		if !basis.IsPositive() {
			return dnum.Zero
		}
		return i.units(steps).Div(basis)
	}
	return basis.Div(i.units(steps))
}

// StepsForValue is the whole number of steps (rounded toward zero) whose Notional at price does not exceed
// value, an amount in the settlement currency.
func (i Instrument) StepsForValue(value, price dnum.Dec) (int64, error) {
	var units dnum.Dec
	if i.IsInverse() {
		units, _ = value.Mul(price).QuoRem(i.units(1), 0)
	} else {
		units, _ = value.QuoRem(i.units(1).Mul(price), 0)
	}
	return QuantitySteps(units, dnum.NewFromInt(1))
}

// NotionalExceeds reports whether the Notional of steps at price is above limit, without the rounding of an
// inverse quotient.
func (i Instrument) NotionalExceeds(steps int64, price, limit dnum.Dec) bool {
	if i.IsInverse() {
		return i.units(steps).GreaterThan(limit.Mul(price))
	}
	return i.units(steps).Mul(price).GreaterThan(limit)
}

// BelowMinNotional reports an order worth less than MinNotional, which is in the quote currency: the face value
// of an inverse contract (see rule.RuleSet.QuoteValue), else its notional at price.
func (i Instrument) BelowMinNotional(steps int64, price dnum.Dec) bool {
	if i.IsInverse() {
		return i.units(steps).LessThan(i.MinNotional)
	}
	return i.Notional(steps, price).LessThan(i.MinNotional)
}

// OpenPnL is the unrealized profit in the settlement currency of a long or short position of steps entered at
// entry and marked at mark.
func (i Instrument) OpenPnL(long bool, steps int64, entry, mark dnum.Dec) dnum.Dec {
	if i.IsInverse() {
		return i.Pnl(long, i.Notional(steps, entry), i.Notional(steps, mark))
	}
	pnl := i.units(steps).Mul(mark.Sub(entry))
	if !long {
		pnl = pnl.Neg()
	}
	return pnl
}

type Plan struct {
	ID                     string
	Sequence               int64
	DecisionMS             int64
	ExpiresMS              int64
	Intents                []EligibleIntent
	ConditionalIntents     []ConditionalReservation // dormant venue reductions, never locally crossed
	Targets                []ExecutableTarget       // complete account-combined executable view
	RequestHash            string
	CarriedIntents         []EligibleIntent
	CarriedTargets         []ExecutableTarget // frozen untouched membership; never initiates execution
	ContributorConstraints []EligibleIntent   // original frozen definitions for retries and carried-strategy deltas
	Instruments            []Instrument
	RebalancedInstruments  []string // execution subset; other descriptors only reserve carried risk
	RiskValidUntilMS       int64
}

type FillAllocation struct {
	ID       string
	IntentID VirtualIntentID
	Strategy StrategyID
	Lot      VirtualLotID
	Side     OrderSide
	Kind     IntentKind
	Steps    int64
}

type OrderIntent struct {
	SubmitAtMS  int64 `json:"-"` // owner-assigned actual submission time, not frozen source quote time
	ID          string
	PlanID      string
	Instrument  Instrument
	Side        OrderSide
	Steps       int64
	Limit       dnum.Dec
	PostOnly    bool
	Observation ExecutionObservation
	ReduceOnly  bool
	// Offset is the open/close flag the venue order carries on markets that use one (rule.OffsetNone
	// otherwise): the ledger's split of a reduction into close-yesterday / close-today legs.
	Offset         rule.Offset    `json:",omitempty"`
	RequiresFilled []string       // preceding decrease legs, never bypassed by Send
	Risk           *PortfolioRisk // coordinated plans freeze bounded quote/risk reservations
	Allocations    []FillAllocation
	Conditional    *ConditionalOrder `json:",omitempty"`
}

type ExecutionObservation struct {
	Price        dnum.Dec
	Bid          dnum.Dec // optional for market orders, required for passive simulation
	Ask          dnum.Dec
	AtMS         int64
	ValidUntilMS int64
	Bar          int64
}

type RealOrderState string

const (
	OrderPrepared      RealOrderState = "Prepared"
	OrderSending       RealOrderState = "Sending"
	OrderAcknowledged  RealOrderState = "Acknowledged"
	OrderPartial       RealOrderState = "Partial"
	OrderFilled        RealOrderState = "Filled"
	OrderUnknown       RealOrderState = "Unknown"
	OrderCancelPending RealOrderState = "CancelPending"
	OrderCanceled      RealOrderState = "Canceled"
	OrderRejected      RealOrderState = "Rejected"
)

type StoredOrder struct {
	Intent           OrderIntent
	ClientID         string
	ExchangeID       string
	State            RealOrderState
	FilledSteps      int64
	ReportedFee      dnum.Dec
	ReportedCost     dnum.Dec
	Attempt          int64
	Generation       uint64
	AllocationFilled map[string]int64
}

type FillReport struct {
	EventID               string // stable trade ID or documented cumulative-report identity
	OrderID               string
	Steps                 int64    // incremental fill units, or total if Cumulative
	Fee                   dnum.Dec // incremental fee, or total if Cumulative
	Price                 dnum.Dec
	Cost                  dnum.Dec // exact cumulative settlement notional for snapshots
	Cumulative            bool
	AuthoritativeSnapshot bool // controlled transition to cumulative normalization
	AtMS                  int64
	// Offset is the open/close flag the venue reported for the fill, when it differs from the order's.
	Offset rule.Offset `json:",omitempty"`
	// Fees itemises Fee (commission / tax / transfer / exchange) when the source knows the components. Its
	// Total must equal the incremental fee; otherwise the fee is recorded as commission.
	Fees *FeeBreakdown `json:",omitempty"`
	// FeeOffCash is the part of Fee (same convention, incremental or total) the venue charged in another asset,
	// e.g. a BNB discount, valued in the settlement currency: the order bears it as fee but the account's settled
	// cash does not move by it. A pointer (nil when nothing was): every fill report is encoded on the fill path, and
	// an omitzero Dec costs one allocation there.
	FeeOffCash *dnum.Dec `json:",omitempty"`
	// Accrued is the interest of a bond fill the venue itself reported (incremental reports); zero lets the
	// store compute it from the bond terms to the settlement date.
	Accrued dnum.Dec `json:",omitzero"`
}

// OffCash is FeeOffCash, zero when absent.
func (r FillReport) OffCash() dnum.Dec {
	if r.FeeOffCash == nil {
		return dnum.Zero
	}
	return *r.FeeOffCash
}

// OffCashFee is the FeeOffCash value of an amount: nil for zero.
func OffCashFee(amount dnum.Dec) *dnum.Dec {
	if amount.IsZero() {
		return nil
	}
	return &amount
}

type VirtualLot struct {
	Strategy    StrategyID
	ID          VirtualLotID
	Instrument  Instrument
	SignedSteps int64
	CostBasis   dnum.Dec // absolute open notional, exact decimal
	RealizedPnL dnum.Dec
	Fees        dnum.Dec
	Funding     dnum.Dec
	// Accrued is the interest bought (sold) with the open quantity of a bond lot and not yet recovered by a
	// coupon; Income is the interest income the lot realised (coupons net of it, accrued of its sales).
	Accrued dnum.Dec `json:",omitzero"`
	Income  dnum.Dec `json:",omitzero"`
	// Sides is the per-direction detail of the account's actual position in a two-sided (hedged)
	// instrument: SignedSteps is then Long − Short and CostBasis the sum of both open notionals. nil for
	// strategy lots and for one-way instruments.
	Sides *PositionSides `json:",omitempty"`
}

// PositionSides is both directions of a two-sided actual position, in steps and open notional.
type PositionSides struct {
	LongSteps, ShortSteps int64
	LongBasis, ShortBasis dnum.Dec
}

// open reports a holding on either side.
func (l VirtualLot) Open() bool {
	return l.SignedSteps != 0 || l.Sides != nil && (l.Sides.LongSteps != 0 || l.Sides.ShortSteps != 0)
}

func (l VirtualLot) Unrealized(mark dnum.Dec) dnum.Dec {
	if l.Sides != nil {
		long := l.Instrument.Pnl(true, l.Sides.LongBasis, l.Instrument.Notional(l.Sides.LongSteps, mark))
		short := l.Instrument.Pnl(false, l.Sides.ShortBasis, l.Instrument.Notional(l.Sides.ShortSteps, mark))
		return long.Add(short)
	}
	value := l.Instrument.Notional(AbsSteps(l.SignedSteps), mark)
	if (l.SignedSteps < 0) != l.Instrument.IsInverse() {
		return l.CostBasis.Sub(value)
	}
	return value.Sub(l.CostBasis)
}

// EquityValue is the contribution added to settled cash. Cash-settled assets
// (spot inventory and option premiums) have already moved cash by trade cost,
// so their contribution is signed market value rather than unrealized PnL.
func (l VirtualLot) EquityValue(mark dnum.Dec) dnum.Dec {
	if l.Instrument.IsCashSettled() {
		return l.Instrument.InBase(l.Instrument.Notional(l.SignedSteps, mark))
	}
	return l.Instrument.InBase(l.Unrealized(mark))
}

type CashEventKind string

const (
	CapitalTransfer    CashEventKind = "CapitalTransfer"
	ExternalCashChange CashEventKind = "ExternalCashChange"
	Funding            CashEventKind = "Funding"
	Fee                CashEventKind = "Fee"
	Liquidation        CashEventKind = "Liquidation"
	Reconciliation     CashEventKind = "Reconciliation"
)

type CashPosting struct {
	Strategy StrategyID // empty means the explicit unassigned account balance
	Amount   dnum.Dec   // positive credits account cash; negative debits it
}

// CashEvent postings must exactly total AccountDelta. CapitalTransfer moves
// between strategies/unassigned and requires AccountDelta=0. External events
// are unassigned and freeze risk until explicit reconciliation.
type CashEvent struct {
	ID   string
	Kind CashEventKind
	// Currency of the amounts; "" is the account's settlement domain. Cash in another currency is kept
	// per currency (AccountSnapshot.Currencies) and never converted when booked.
	Currency     string `json:",omitempty"`
	AccountDelta dnum.Dec
	Postings     []CashPosting
	AtMS         int64
	// Detail says why a freezing event was recorded; it is kept with the account's risk-freeze record.
	Detail string `json:",omitempty"`
}

type LedgerEntry struct {
	ID            int64
	EventID       string
	Kind          string
	Strategy      StrategyID
	Lot           VirtualLotID
	QuantityDelta int64
	CashDelta     dnum.Dec
	Fee           dnum.Dec
	RealizedPnL   dnum.Dec
	AtMS          int64
}

type AccountSnapshot struct {
	// Base is the account's base currency (the settlement domain); "" in a snapshot built by hand, which is
	// then valued without conversion.
	Base string `json:",omitempty"`
	// Currencies is the cash settled in currencies other than Base, with its strategy attribution.
	Currencies []CurrencyCash `json:",omitempty"`
	// Receivables is declared, unpaid cash (a dividend between ex-date and pay date) per owning strategy.
	Receivables []StrategyReceivable `json:",omitempty"`
	// MissingRates lists the "FROM/TO" pairs the snapshot needs and the injected FXRates did not answer.
	// While it is not empty the account's base-currency value is unavailable (Equity fails).
	MissingRates []string            `json:",omitempty"`
	Rates        map[string]dnum.Dec `json:"-"`
	Fx           FXRates             `json:"-"`

	AccountSettledCash    dnum.Dec
	UnassignedCash        dnum.Dec
	RiskFrozen            bool
	RiskLifts             *uint64                 `json:",omitempty"` // risk freezes lifted so far (nil: the owner does not count them); an entry command carries it (PendingCommand.RiskLifts)
	SyntheticStrategyCash map[StrategyID]dnum.Dec // capital + perpetual realized PnL or signed option cash flows - fee + funding; never a venue withdrawal balance
	PnLReclassification   dnum.Dec                // synthetic + unassigned cash minus actual settled cash
	Lots                  []VirtualLot
	ActualPositions       []VirtualLot
	ExternalPositions     []VirtualLot
	Orders                []StoredOrder
	Checkpoint            int64
}

// Equity is the account value in the base currency: settled cash of every currency and unpaid receivables
// at the snapshot's FX rates, plus the marked actual positions. A missing rate or mark is an error
// (ErrValueUnavailable for a rate), never a zero contribution.
func (s AccountSnapshot) Equity(marks map[string]dnum.Dec) (dnum.Dec, error) {
	if len(s.MissingRates) > 0 {
		return dnum.Zero, fmt.Errorf("%w: %v", ErrValueUnavailable, s.MissingRates)
	}
	value := s.AccountSettledCash
	for _, c := range s.Currencies {
		value = value.Add(c.Settled.Mul(s.Rates[c.Currency]))
	}
	for _, r := range s.Receivables {
		value = value.Add(s.ToBase(r.Currency, r.Amount))
	}
	for _, lot := range s.ActualPositions {
		if !lot.Open() {
			continue
		}
		mark, ok := marks[lot.Instrument.ID]
		if !ok || !lot.Instrument.ValidMark(mark) {
			return dnum.Zero, fmt.Errorf("execution: missing mark for %s", lot.Instrument.ID)
		}
		value = value.Add(lot.EquityValue(mark))
	}
	return value, nil
}

func AbsSteps(n int64) int64 {
	if n < 0 {
		return -n
	}
	return n
}
