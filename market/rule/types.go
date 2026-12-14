package rule

import "math"

// Side is an order side. Its numeric value is the direction sign of the position it opens.
type Side int8

const (
	Buy  Side = 1
	Sell Side = -1
)

// Offset is the open/close flag of an order or fill. String returns the venue-neutral
// spelling used by the exchange layer ("open", "close", "close_today", "close_yesterday").
type Offset uint8

const (
	OffsetNone           Offset = iota // no flag: one-way (net) positions
	OffsetOpen                         // "open"
	OffsetClose                        // "close"
	OffsetCloseToday                   // "close_today"
	OffsetCloseYesterday               // "close_yesterday"
)

var offsetNames = [...]string{"", "open", "close", "close_today", "close_yesterday"}

func (o Offset) String() string {
	if int(o) < len(offsetNames) {
		return offsetNames[o]
	}
	return ""
}

// ParseOffset converts the string form back to an Offset; ok is false for unknown text.
func ParseOffset(s string) (o Offset, ok bool) {
	for i, n := range offsetNames {
		if n == s {
			return Offset(i), true
		}
	}
	return OffsetNone, false
}

// Reason says why a rule rejected or zeroed a request. The zero value OK means accepted.
type Reason uint8

const (
	OK               Reason = iota
	BadInput                // non-positive or non-finite quantity, price or cost
	Suspended               // instrument is suspended: no orders
	CloseOnly               // instrument only accepts reductions
	NoShort                 // opening by selling is not allowed
	NotSellable             // nothing can be closed now: T+N lock or no position
	ExceedsSellable         // close quantity is larger than the sellable quantity
	BelowLot                // rounds down to less than one lot / quantity step
	BelowMinQty             // below the minimum order quantity
	BelowMinNotional        // below the minimum order value
	LimitUp                 // buy blocked at the upper price limit, or price above the band
	LimitDown               // sell blocked at the lower price limit, or price below the band
	reasonCount
)

var reasonNames = [reasonCount]string{"", "bad_input", "suspended", "close_only", "no_short", "not_sellable",
	"exceeds_sellable", "below_lot", "below_min_qty", "below_min_notional", "limit_up", "limit_down"}

// String is a stable snake_case code, "" for OK.
func (r Reason) String() string {
	if r < reasonCount {
		return reasonNames[r]
	}
	return "unknown"
}

// Instrument kinds (contract form, orthogonal to the asset class).
const (
	KindSpot   = "spot"
	KindPerp   = "perp"
	KindFuture = "future"
	KindOption = "option"
)

// Instrument status values, same spelling as the exchange layer.
const (
	StatusCloseOnly = "close_only"
	StatusSuspended = "suspended"
	StatusDelisting = "delisting"
	StatusRisk      = "risk"
)

// TickBand is one band of a tiered tick ladder: prices below Upto move in steps of Tick.
// Bands ascend by Upto; the last band has Upto 0 (no upper bound).
type TickBand struct {
	Upto float64 `rule:"upto"`
	Tick float64 `rule:"tick"`
}

// Tri is a flag with three states. The zero value is unknown: the profile decides.
type Tri int8

const (
	Unknown Tri = 0
	Yes     Tri = 1
	No      Tri = -1
)

// Count is a small count whose zero is meaningful (T+0, same-day settlement). The zero value is unknown.
type Count struct {
	N     int
	Known bool
}

// CountOf returns a known count.
func CountOf(n int) Count { return Count{N: n, Known: true} }

// Rate is an optional rate. The zero value is "not distinguished by the source".
type Rate struct {
	V   float64
	Set bool
}

// RateOf returns a set rate; a zero v is a real zero.
func RateOf(v float64) Rate { return Rate{V: v, Set: true} }

// Whose charge or requirement a set of venue-reported fee items or margin figures is.
const (
	SourceExchange = "exchange" // published by the listing exchange or regulator; a broker adds its own on top
	SourceAccount  = "account"  // what the venue charges or requires from this account, everything included
	SourceVenue    = "venue"    // the venue's public default schedule; the account may differ
)

// SpecFee is one fee component the venue reports for the instrument. It exists only when its Rate is known, so
// a zero rate is a real zero.
type SpecFee struct {
	Type  string // FeeCommission, FeeExchange, FeeTax, ...
	Basis string // "notional", "unit", "contract" or "flat"
	Side  string // "", "buy" or "sell"
	// Rate applies to every fill without a more specific rate: opening fills, closing fills when Close is not
	// set, maker fills when Maker is not set. Close falls back to Rate, CloseToday to Close.
	Rate                     float64
	Close, CloseToday, Maker Rate
	Min, Max                 float64 // per order, 0 = none
	Currency                 string  // literal code; "" = Spec.FeeCurrency, then the settlement currency
}

// SpecMargin is the margin requirement the venue reports; 0 = unknown in every field. Rates are fractions of
// the notional, amounts are per quantity unit (contract) in Currency.
type SpecMargin struct {
	InitLong, InitShort, MaintLong, MaintShort             float64
	InitLongAmt, InitShortAmt, MaintLongAmt, MaintShortAmt float64
	Currency                                               string // of the amounts; "" = the settlement currency
	Source                                                 string // SourceExchange / SourceAccount / SourceVenue, "" = unknown
}

// Spec is the neutral set of instrument facts the rules need. The caller fills it from the
// exchange metadata. Unknown is always the zero value, in which case the profile value applies; facts whose
// zero is meaningful are Tri, Count or Rate, or carry a "known" flag.
type Spec struct {
	Symbol  string // unique within Scope; matched by instrument rules
	Scope   string // listing exchange (ISO 10383 MIC), or venue id for OTC and crypto instruments
	Asset   string // crypto / stock / etf / index / future / forex / cfd / bond
	Kind    string // KindSpot / KindPerp / KindFuture / KindOption
	Product string // product root of derivatives in the listing exchange's spelling

	Base, Quote, Settle string
	Inverse             bool // settled in base; one quantity unit is Multiplier of quote face value

	Multiplier float64 // value of one quantity unit per unit of price
	Lot        float64 // board lot: quantity step of orders that are not odd lots
	QtyStep    float64 // smallest quantity increment the venue accepts
	Fractional bool    // quantities below one lot may be opened in QtyStep increments
	Tick       float64
	Ticks      []TickBand // tiered ladder; replaces the profile ladder when set

	MinQty, MaxQty, MinNotional float64
	// MinBuyQty is the smallest opening quantity and BuyQtyStep the increment above it when they differ from
	// the board lot (minimum 200, then steps of 1). 0 = unknown: Lot and MinQty apply.
	MinBuyQty, BuyQtyStep float64
	OddLot                string // "", "none", "close_all", "sell" or "any" (see Sizing.OddLot)

	SellLock                 Count   // N of T+N
	ShortSell                Tri     // a plain sell order may open a short position
	PriceLimit               Tri     // the exchange sets daily limit prices
	LimitUpPct, LimitDownPct float64 // regular band as a fraction of the reference price, 0 = unknown
	// Cover is the today/yesterday rule of reductions in the spelling of PositionMode.Cover, "" = unknown.
	Cover    string
	CashDays Count  // N of the cash settlement cycle T+N
	Delivery string // "", "cash" or "physical"
	// Exercise is the exercise style of an option: "", "european", "american" or "bermudan" ("" = unknown).
	Exercise string
	// Accrued says whether the instrument's quoted price excludes the accrued interest the buyer pays on top
	// (a clean-quoted bond: Yes) or includes it (No); Unknown keeps the profile's flag.
	Accrued Tri
	// QtyUnit says what a bond quantity counts: "face" (units of face value, price per 100 of face), "bonds" (a
	// number of bonds, each of the face value of the bond terms) or "" (unknown: the multiplier of the profile
	// applies and the instrument is reported as having an unverified quantity convention).
	QtyUnit string
	// Underlying is the raw identifier the venue gives for what an option is written on (venue specific). It is
	// resolved to an instrument by the catalog.
	Underlying string
	// StampDuty and TransferFee say whether the market's stamp duty and transfer fee apply to the instrument:
	// No disables the profile's components of type tax / transfer, Yes enables them.
	StampDuty, TransferFee Tri

	MarginRate  float64 // single initial margin rate, 0.05 = 5%; Margin.InitLong wins when set
	MaxLeverage float64
	Margin      SpecMargin

	// Maker and Taker replace the rates of fee components declared with rate_from: spec. Non-zero values are
	// always meant; zero values only when RatesKnown says the venue vouches for them (a real zero fee).
	Maker, Taker float64
	RatesKnown   bool
	// Fees are the fee components the venue reports. Each replaces the profile's components of the same type;
	// with FeeSource == SourceAccount they replace every profile component (see doc.go).
	Fees        []SpecFee
	FeeSource   string // SourceExchange / SourceAccount / SourceVenue, "" = unknown
	FeeCurrency string // currency of Fees without their own; "" = the settlement currency

	Status string // "", StatusCloseOnly, StatusSuspended, StatusDelisting, StatusRisk

	// Override is the instrument's own rule patch (see ParsePatch), applied last.
	Override *Patch
}

func (s *Spec) equal(o *Spec) bool {
	if len(s.Ticks) != len(o.Ticks) || len(s.Fees) != len(o.Fees) || specScalarsOf(s) != specScalarsOf(o) {
		return false
	}
	for i, t := range s.Ticks {
		if t != o.Ticks[i] {
			return false
		}
	}
	for i, f := range s.Fees {
		if f != o.Fees[i] {
			return false
		}
	}
	return true
}

// specScalars is Spec without its slices, so two specs compare with ==.
type specScalars struct {
	Symbol, Scope, Asset, Kind, Product string
	Base, Quote, Settle                 string
	OddLot, Cover, Delivery             string
	Exercise, QtyUnit, Underlying       string
	FeeSource, FeeCurrency, Status      string
	Inverse, Fractional, RatesKnown     bool
	Nums                                [15]float64
	SellLock, CashDays                  Count
	Flags                               [5]Tri
	Margin                              SpecMargin
	Override                            *Patch
}

func specScalarsOf(s *Spec) specScalars {
	return specScalars{s.Symbol, s.Scope, s.Asset, s.Kind, s.Product, s.Base, s.Quote, s.Settle,
		s.OddLot, s.Cover, s.Delivery, s.Exercise, s.QtyUnit, s.Underlying, s.FeeSource, s.FeeCurrency, s.Status, s.Inverse, s.Fractional, s.RatesKnown,
		[15]float64{s.Multiplier, s.Lot, s.QtyStep, s.Tick, s.MinQty, s.MaxQty, s.MinNotional, s.MarginRate,
			s.MaxLeverage, s.Maker, s.Taker, s.MinBuyQty, s.BuyQtyStep, s.LimitUpPct, s.LimitDownPct},
		s.SellLock, s.CashDays, [5]Tri{s.ShortSell, s.PriceLimit, s.StampDuty, s.TransferFee, s.Accrued}, s.Margin, s.Override}
}

// Tradability says when an instrument may be traded.
type Tradability struct {
	// SellLockDays is N of T+N: a quantity bought becomes sellable N trading days later.
	// The ledger tracks the locked quantity; rules only consume the sellable quantity.
	SellLockDays int  `rule:"sell_lock_days"`
	ShortAllowed bool `rule:"short_allowed"`
	// PriceLimit is "none" or "lock": with lock, a buy cannot fill at the upper limit and a
	// sell cannot fill at the lower limit (the book is one-sided there).
	PriceLimit string `rule:"price_limit"`
	// LimitUpPct and LimitDownPct are the regular daily band as a positive fraction of the reference price
	// (0.1 = 10%), 0 = unknown or not a fixed percentage. They are information: the limit prices of a day are
	// data and are passed to FillBlocked; listing days and other exceptions follow the exchange.
	LimitUpPct   float64 `rule:"limit_up_pct"`
	LimitDownPct float64 `rule:"limit_down_pct"`
	// Sessions maps a session kind (regular, pre, post, open_auc, close_auc, night) to
	// "continuous", "auction" (orders collect and match once at a single price) or
	// "closed". The key "default" covers kinds that are not listed; it defaults to continuous.
	Sessions map[string]string `rule:"sessions"`
}

// Sizing is the quantity and price grid.
type Sizing struct {
	Lot        float64 `rule:"lot"`
	QtyStep    float64 `rule:"qty_step"`
	Fractional bool    `rule:"fractional"`
	// OddLot says how an order may leave the lot grid: "none" (never), "close_all" (only a reduction that
	// closes the whole sellable quantity), "sell" (any reduction may be any multiple of QtyStep; opening
	// orders stay on the lot grid) or "any" (opening orders and reductions in any multiple of QtyStep).
	OddLot string `rule:"odd_lot"`
	// MinBuyQty is the smallest quantity of an order on the lot grid and BuyQtyStep the increment above it,
	// for boards where they differ from the lot (minimum 200, then steps of 1). BuyQtyStep replaces Lot as the
	// step of that grid; quantities are MinBuyQty + k × BuyQtyStep. 0 = not set: Lot and MinQty apply.
	MinBuyQty   float64    `rule:"min_buy_qty"`
	BuyQtyStep  float64    `rule:"buy_qty_step"`
	MinQty      float64    `rule:"min_qty"`
	MaxQty      float64    `rule:"max_qty"`
	MinNotional float64    `rule:"min_notional"`
	Tick        float64    `rule:"tick"`
	Ticks       []TickBand `rule:"ticks"` // used instead of Tick when not empty
}

// MarginTier caps leverage, or raises the margin rate, for notionals below Upto.
// Tiers ascend by Upto; the last has Upto 0.
type MarginTier struct {
	Upto        float64 `rule:"upto"`
	MaxLeverage float64 `rule:"max_leverage"`
	Rate        float64 `rule:"rate"`
	Maint       float64 `rule:"maint"`
}

// Margin is the collateral model.
type Margin struct {
	// Mode is "cash" (full payment), "rate" (fixed initial margin rate, the caller's
	// leverage is ignored) or "leverage" (the caller chooses leverage up to MaxLeverage).
	Mode  string  `rule:"mode"`
	Rate  float64 `rule:"rate"`  // initial margin rate (of long positions when RateShort is set)
	Maint float64 `rule:"maint"` // maintenance margin rate
	// RateShort and MaintShort are the rates of short positions when they differ; 0 = the same as long.
	RateShort  float64 `rule:"rate_short"`
	MaintShort float64 `rule:"maint_short"`
	// Amount / MaintAmount are the initial / maintenance margin per quantity unit (contract) in the
	// settlement currency, for venues that quote margin as money. When set they replace the rate (and the
	// tiers and leverage) of that side in rate and leverage mode; the Short variants default to the long ones.
	Amount           float64 `rule:"amount"`
	AmountShort      float64 `rule:"amount_short"`
	MaintAmount      float64 `rule:"maint_amount"`
	MaintAmountShort float64 `rule:"maint_amount_short"`
	// MaintIsInit says that the exchange requires one margin only: a side that declares no maintenance figure
	// (rate or amount) takes its initial margin as the maintenance margin (China futures: the broker liquidates
	// when equity falls below the margin in use). A declared maintenance figure wins.
	MaintIsInit bool         `rule:"maint_is_init"`
	Leverage    float64      `rule:"leverage"` // leverage mode: used when the caller passes 0
	MaxLeverage float64      `rule:"max_leverage"`
	Tiers       []MarginTier `rule:"tiers"`
	// Option is the model of the margin a short option needs when the venue quotes none (see OptionMargin).
	Option OptionMargin `rule:"option"`
}

// OptionMargin is the margin model of an uncovered (short) option, per unit of the underlying:
//
//	premium + max(Rate × underlying − out-of-the-money amount, Floor × (underlying for a call, strike for a put))
//
// It is the formula of the US equity option rules (FINRA Rule 4210(f)(2)(A) and the Cboe margin manual: 20% and
// 10%), kept as DATA so a profile or a rule override can replace the rates. It is an APPROXIMATION used when the
// venue reports no margin of its own: a venue's per-contract amounts (Spec.Margin) always win, and a profile
// that does not declare the model leaves the instrument without one, which the ledger reports as a typed
// rejection of short option orders instead of a zero margin. A long option needs no margin: the premium is paid
// in full.
type OptionMargin struct {
	Rate  float64 `rule:"rate"`  // fraction of the underlying value; 0 = no model
	Floor float64 `rule:"floor"` // minimum, as a fraction of the underlying (calls) or of the strike (puts)
}

// Known reports whether the model is declared.
func (m OptionMargin) Known() bool { return m.Rate > 0 }

// PerUnit is the margin of one underlying unit of a short option of the given premium, in the settlement
// currency. Negative inputs are treated as zero.
func (m OptionMargin) PerUnit(call bool, premium, underlying, strike float64) float64 {
	premium, underlying, strike = math.Max(premium, 0), math.Max(underlying, 0), math.Max(strike, 0)
	otm := math.Max(strike-underlying, 0)
	floorBase := strike
	if call {
		floorBase = underlying
	} else {
		otm = math.Max(underlying-strike, 0)
	}
	return premium + math.Max(m.Rate*underlying-otm, m.Floor*floorBase)
}

// Settlement lists the cash-flow events the ledger has to run for the instrument.
type Settlement struct {
	CashDays  int  `rule:"cash_days"`  // sale proceeds settle on T+N
	CashReuse bool `rule:"cash_reuse"` // unsettled proceeds may fund new purchases
	DailyMark bool `rule:"daily_mark"` // daily mark-to-market at the settlement price
	Funding   bool `rule:"funding"`    // periodic funding payments
	Swap      bool `rule:"swap"`       // overnight financing / swap points
	Dividend  bool `rule:"dividend"`   // cash dividends and other corporate actions
	Accrued   bool `rule:"accrued"`    // trades settle at clean price plus accrued interest
	// CouponRecordDays is how many calendar days before a coupon's pay date the entitlement is fixed (the holder
	// of record or at the ex-date is paid): the ledger then books a receivable on that day and the cash on the
	// pay date. 0 = the holder at the pay date is paid. No profile sets it: it is the market's convention and
	// comes from data (a profile of a market that documents it, or an instrument rule override).
	CouponRecordDays int `rule:"coupon_record_days"`
	// Delivery is how a derivative is settled at expiry: "cash", "physical" or "" (unknown / not applicable).
	Delivery string `rule:"delivery"`
	// ExercisePolicy is what the ledger does with a physically delivered option at expiry: "auto_close" (the
	// default: the position is closed at the last price, with its own event, because delivery is not done) or
	// "exercise" (the holder exercises and the assigned writer delivers into the underlying position of the
	// same account, which must be registered with the ledger).
	ExercisePolicy string `rule:"exercise_policy"`
}

// PositionMode says how positions are kept and how reductions are flagged.
type PositionMode struct {
	Mode string `rule:"mode"` // "net" or "hedge" (separate long and short positions)
	// Cover is the today/yesterday rule of reductions: "none" (no distinction),
	// "close_today" (today's quantity needs its own close_today order),
	// "yesterday_first" / "today_first" (one close flag, consumed in that order), or
	// "close" (one close flag; which bucket the exchange and the broker consume is not known).
	Cover string `rule:"cover"`
}

// FeeDef is one fee component as declared in a profile.
type FeeDef struct {
	Name string `rule:"name"` // unique within a rule set; components merge across layers by name
	// Type groups components in the breakdown: commission, tax, transfer, exchange,
	// regulatory, clearing or other.
	Type string `rule:"type"`
	// Basis is "notional" (rate × value), "unit" (rate × quantity × multiplier),
	// "contract" (rate × quantity) or "flat" (rate once per order).
	Basis      string   `rule:"basis"`
	Rate       float64  `rule:"rate"`        // taker rate, and the maker rate when Maker is unset
	Maker      *float64 `rule:"maker"`       // maker rate; may be negative (rebate)
	Close      *float64 `rule:"close"`       // rate of closing fills (close, close_yesterday, close_today) when it differs
	CloseToday *float64 `rule:"close_today"` // rate of fills flagged close_today; unset = the closing rate
	// RateFrom "spec": when the venue's maker/taker rates are known (Spec.Maker / Taker non-zero, or zero with
	// Spec.RatesKnown) they are the whole pricing of the component: fractions of the traded value whatever
	// Basis says, without Min, Max, MaxRate, Close, CloseToday and Schedule. Otherwise the component is as declared.
	RateFrom  string   `rule:"rate_from"`
	Side      string   `rule:"side"`       // "buy", "sell" or "" for both
	Offsets   []string `rule:"offsets"`    // charge only these offsets; empty = every fill
	Min       float64  `rule:"min"`        // per-order minimum, charged once across partial fills
	Max       float64  `rule:"max"`        // per-order cap
	MaxRate   float64  `rule:"max_rate"`   // per-order cap as a fraction of the order's notional
	Round     *int     `rule:"round"`      // decimals the amount is rounded to; unset = not rounded
	RoundMode string   `rule:"round_mode"` // "nearest" (default), "up" or "down"
	// Currency is "settle" (default), "quote", "base", "received" (base when buying, quote
	// when selling) or a literal currency code.
	Currency string    `rule:"currency"`
	Schedule []FeeStep `rule:"schedule"` // dated changes, ascending by From
	Disabled bool      `rule:"disabled"` // removes a component inherited from a lower layer
}

// FeeStep changes a component from a date on. Unset fields keep the component's value.
type FeeStep struct {
	From       string   `rule:"from"` // YYYY-MM-DD in the profile's time zone, inclusive
	Rate       *float64 `rule:"rate"`
	Maker      *float64 `rule:"maker"`
	Close      *float64 `rule:"close"`
	CloseToday *float64 `rule:"close_today"`
	Min        *float64 `rule:"min"`
	Max        *float64 `rule:"max"`
	MaxRate    *float64 `rule:"max_rate"`
}

// Fee component types.
const (
	FeeCommission = "commission"
	FeeTax        = "tax"
	FeeTransfer   = "transfer"
	FeeExchange   = "exchange"
	FeeRegulatory = "regulatory"
	FeeClearing   = "clearing"
	FeeOther      = "other"
)

// SessionMode is how orders are handled in a trading session.
type SessionMode uint8

const (
	SessionContinuous SessionMode = iota // continuous matching
	SessionAuction                       // call auction: orders collect, one match at a single price
	SessionClosed                        // no order acceptance and no fills
)
