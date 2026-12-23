package orm

import (
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	"github.com/banbox/banbot/exg/calendarsync"
	"github.com/banbox/banbot/exg/rulemap"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banexg"
)

// Contract forms of Instrument.Kind (orthogonal to Asset).
const (
	KindSpot   = rule.KindSpot
	KindPerp   = rule.KindPerp
	KindFuture = rule.KindFuture
	KindOption = rule.KindOption
)

// ScopeCustom is the scope of instruments that no venue lists: macro series, synthetic baskets, user data.
const ScopeCustom = "custom"

// Instrument is one version of an instrument master row. Identity is (Scope, Symbol): Scope is the ISO 10383 MIC
// of the listing exchange for listed instruments and the venue id otherwise (OTC, crypto, custom data); the same
// listed instrument seen through several venues is one Instrument with one ID. Venue-native ids live in
// SymbolAlias. Asset (banexg Asset*) and Kind + Inverse replace market-type strings; currencies are fields, never
// parsed from the symbol.
//
// Every fact of rule.Spec is persisted, in the scalar columns and in Rules, Fees and Margin, so that Spec()
// of a stored row equals rulemap.RuleSpec of the market it was built from. A new version (Ver) is written only when
// a persisted fact changes.
type Instrument struct {
	ID  int32 `json:"id"`  // sid: stable, allocated once per (Scope, Symbol)
	Ver int64 `json:"ver"` // version effective time, UTC microseconds; 0 = not persisted yet

	Symbol  string `json:"symbol"`
	Scope   string `json:"scope"`
	Asset   string `json:"asset"` // banexg.Asset*: crypto / stock / etf / index / future / forex / cfd / bond
	Kind    string `json:"kind"`  // KindSpot / KindPerp / KindFuture / KindOption
	Inverse bool   `json:"inverse"`
	Product string `json:"product"` // product root of derivatives
	Base    string `json:"base"`
	Quote   string `json:"quote"`
	Settle  string `json:"settle"`

	Multiplier  float64         `json:"multiplier"`
	Tick        float64         `json:"tick"`
	TickLadder  []rule.TickBand `json:"tick_ladder,omitempty"`
	Lot         float64         `json:"lot"`
	MinQty      float64         `json:"min_qty"`
	Fractional  bool            `json:"fractional"`
	MarginRate  float64         `json:"margin_rate"`
	MaxLeverage float64         `json:"max_leverage"`
	Maker       float64         `json:"maker"`
	Taker       float64         `json:"taker"`

	ListMs        int64   `json:"list_ms"`
	DelistMs      int64   `json:"delist_ms"`
	Expiry        int64   `json:"expiry"`
	Strike        float64 `json:"strike"`
	OptType       string  `json:"opt_type"`
	UnderlyingSid int32   `json:"underlying_sid"`

	CalendarID string `json:"calendar_id"`
	TZ         string `json:"tz"`
	Status     string `json:"status"`
	// RuleOverrides is the instrument's own rule patch (profile.ParsePatch), applied above every other rule layer.
	RuleOverrides string `json:"rule_overrides"`
	Combined      bool   `json:"combined"`
	AggRules      string `json:"agg_rules"`

	Rules  InsRules        `json:"rules"`
	Fees   InsFees         `json:"fees"`
	Margin rule.SpecMargin `json:"margin"`

	// cal is the runtime handle of the trading calendar named by CalendarID, attached by the catalog that
	// publishes the instrument (see Calendar). It is not a persisted fact.
	cal *CalRef
}

// InsRules are the facts of rule.Spec without a column of their own (the `rules` JSON column). Zero = unknown.
type InsRules struct {
	QtyStep      float64    `json:"qty_step,omitzero"`
	MaxQty       float64    `json:"max_qty,omitzero"`
	MinNotional  float64    `json:"min_notional,omitzero"`
	MinBuyQty    float64    `json:"min_buy_qty,omitzero"`
	BuyQtyStep   float64    `json:"buy_qty_step,omitzero"`
	OddLot       string     `json:"odd_lot,omitzero"`
	SellLock     rule.Count `json:"sell_lock,omitzero"`
	ShortSell    rule.Tri   `json:"short_sell,omitzero"`
	PriceLimit   rule.Tri   `json:"price_limit,omitzero"`
	LimitUpPct   float64    `json:"limit_up_pct,omitzero"`
	LimitDownPct float64    `json:"limit_down_pct,omitzero"`
	Cover        string     `json:"cover,omitzero"`
	CashDays     rule.Count `json:"cash_days,omitzero"`
	Delivery     string     `json:"delivery,omitzero"`
	StampDuty    rule.Tri   `json:"stamp_duty,omitzero"`
	TransferFee  rule.Tri   `json:"transfer_fee,omitzero"`
	// Exercise is the option exercise style, Accrued says the quote is clean (accrued interest is settled on top),
	// QtyUnit is the bond quantity unit and Underlying the venue's id of an option's underlying (resolved to
	// UnderlyingSid by the catalog).
	Exercise   string   `json:"exercise,omitzero"`
	Accrued    rule.Tri `json:"accrued,omitzero"`
	QtyUnit    string   `json:"qty_unit,omitzero"`
	Underlying string   `json:"underlying,omitzero"`
}

// InsFees are the fee facts of rule.Spec beside Maker/Taker (the `fees` JSON column).
type InsFees struct {
	RatesKnown bool           `json:"rates_known,omitzero"`
	Items      []rule.SpecFee `json:"items,omitempty"`
	Source     string         `json:"source,omitzero"`
	Currency   string         `json:"currency,omitzero"`
}

// SymbolAlias maps an id of an instrument in some source's own spelling to its sid for [StartMs, EndMs)
// (EndMs 0 = open). A venue's alias uses the venue id as Source and the venue's banexg symbol as RawID; other
// sources (vendor codes, renamed tickers, reused codes) are free to name themselves.
type SymbolAlias struct {
	Sid     int32  `json:"sid"`
	Source  string `json:"source"`
	RawID   string `json:"raw_id"`
	StartMs int64  `json:"start_ms"`
	EndMs   int64  `json:"end_ms"`
}

func InstrumentKey(scope, symbol string) string {
	return scope + ":" + symbol
}

// Key is the logical identity "scope:symbol".
func (s *Instrument) Key() string {
	return InstrumentKey(s.Scope, s.Symbol)
}

// IsContract reports whether positions of the instrument are contracts (perp, dated future or option).
func (s *Instrument) IsContract() bool {
	return s != nil && (s.Kind == KindPerp || s.Kind == KindFuture || s.Kind == KindOption)
}

// normalize fills the defaults of identity fields: an empty Asset is crypto (banexg's default), an empty Kind spot.
func (s *Instrument) Normalize() {
	if s.Asset == "" {
		s.Asset = banexg.AssetCrypto
	}
	// rows stored with the venue's contract size of a base-unit market read as the multiplier they mean
	s.Multiplier = rulemap.QtyMultiplier(s.Asset, s.Inverse, s.Kind == KindOption, s.Multiplier)
	if s.Kind == "" {
		s.Kind = KindSpot
	}
	if len(s.TickLadder) == 0 {
		s.TickLadder = nil
	}
	if len(s.Fees.Items) == 0 {
		s.Fees.Items = nil
	}
}

// Clone returns an independent copy.
func (s *Instrument) Clone() *Instrument {
	if s == nil {
		return nil
	}
	cp := *s
	cp.TickLadder = append([]rule.TickBand(nil), s.TickLadder...)
	cp.Fees.Items = append([]rule.SpecFee(nil), s.Fees.Items...)
	return &cp
}

// SameFacts reports whether two versions persist the same facts (everything but ID and Ver).
func (s *Instrument) SameFacts(o *Instrument) bool {
	if s == nil || o == nil {
		return s == o
	}
	a, b := *s, *o
	a.ID, a.Ver, b.ID, b.Ver = 0, 0, 0, 0
	a.cal, b.cal = nil, nil
	a.Normalize()
	b.Normalize()
	return reflect.DeepEqual(&a, &b)
}

func SameInstrument(a, b *Instrument) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.ID == b.ID && a.SameFacts(b)
}

// VerTime is the version effective time.
func (s *Instrument) VerTime() time.Time {
	return time.UnixMicro(s.Ver).UTC()
}

// Spec rebuilds the rule facts of the instrument: the same rule.Spec rulemap.RuleSpec returns for the market the
// version was stored from, plus the instrument's own RuleOverrides as Spec.Override.
func (s *Instrument) Spec() (rule.Spec, error) {
	spec := rule.Spec{
		Symbol: s.Symbol, Scope: s.Scope, Asset: s.Asset, Kind: s.Kind, Product: s.Product,
		Base: s.Base, Quote: s.Quote, Settle: s.Settle, Inverse: s.Inverse,
		Multiplier: s.Multiplier, Lot: s.Lot, QtyStep: s.Rules.QtyStep, Fractional: s.Fractional, Tick: s.Tick,
		MinQty: s.MinQty, MaxQty: s.Rules.MaxQty, MinNotional: s.Rules.MinNotional,
		MinBuyQty: s.Rules.MinBuyQty, BuyQtyStep: s.Rules.BuyQtyStep, OddLot: s.Rules.OddLot,
		SellLock: s.Rules.SellLock, ShortSell: s.Rules.ShortSell, PriceLimit: s.Rules.PriceLimit,
		LimitUpPct: s.Rules.LimitUpPct, LimitDownPct: s.Rules.LimitDownPct, Cover: s.Rules.Cover,
		CashDays: s.Rules.CashDays, Delivery: s.Rules.Delivery, StampDuty: s.Rules.StampDuty, TransferFee: s.Rules.TransferFee,
		Exercise: s.Rules.Exercise, Accrued: s.Rules.Accrued, QtyUnit: s.Rules.QtyUnit, Underlying: s.Rules.Underlying,
		MarginRate: s.MarginRate, MaxLeverage: s.MaxLeverage, Margin: s.Margin,
		Maker: s.Maker, Taker: s.Taker, RatesKnown: s.Fees.RatesKnown,
		FeeSource: s.Fees.Source, FeeCurrency: s.Fees.Currency, Status: s.Status,
	}
	if len(s.TickLadder) > 0 {
		spec.Ticks = append([]rule.TickBand(nil), s.TickLadder...)
	}
	if len(s.Fees.Items) > 0 {
		spec.Fees = append([]rule.SpecFee(nil), s.Fees.Items...)
	}
	if s.RuleOverrides != "" {
		patch, err := profile.ParsePatch([]byte(s.RuleOverrides))
		if err != nil {
			return rule.Spec{}, fmt.Errorf("instrument %s rule_overrides: %w", s.Key(), err)
		}
		spec.Override = patch
	}
	return spec, nil
}

// setSpec copies every fact of spec into the instrument (the inverse of Spec, Override excluded).
func (s *Instrument) setSpec(spec *rule.Spec) {
	s.Symbol, s.Scope, s.Asset, s.Kind, s.Product = spec.Symbol, spec.Scope, spec.Asset, spec.Kind, spec.Product
	s.Base, s.Quote, s.Settle, s.Inverse = spec.Base, spec.Quote, spec.Settle, spec.Inverse
	s.Multiplier, s.Lot, s.Fractional, s.Tick, s.MinQty = spec.Multiplier, spec.Lot, spec.Fractional, spec.Tick, spec.MinQty
	s.TickLadder = append([]rule.TickBand(nil), spec.Ticks...)
	s.MarginRate, s.MaxLeverage, s.Margin = spec.MarginRate, spec.MaxLeverage, spec.Margin
	s.Maker, s.Taker, s.Status = spec.Maker, spec.Taker, spec.Status
	s.Rules = InsRules{QtyStep: spec.QtyStep, MaxQty: spec.MaxQty, MinNotional: spec.MinNotional,
		MinBuyQty: spec.MinBuyQty, BuyQtyStep: spec.BuyQtyStep, OddLot: spec.OddLot, SellLock: spec.SellLock,
		ShortSell: spec.ShortSell, PriceLimit: spec.PriceLimit, LimitUpPct: spec.LimitUpPct, LimitDownPct: spec.LimitDownPct,
		Cover: spec.Cover, CashDays: spec.CashDays, Delivery: spec.Delivery, StampDuty: spec.StampDuty, TransferFee: spec.TransferFee,
		Exercise: spec.Exercise, Accrued: spec.Accrued, QtyUnit: spec.QtyUnit, Underlying: spec.Underlying}
	s.Fees = InsFees{RatesKnown: spec.RatesKnown, Items: append([]rule.SpecFee(nil), spec.Fees...),
		Source: spec.FeeSource, Currency: spec.FeeCurrency}
	s.Normalize()
}

// NewInstrument builds the instrument a venue's market describes (ID and Ver unset). Scope is the listing MIC
// when the market is exchange-listed, else the venue id (rulemap.RuleScope); the rule facts are rulemap.RuleSpec; the
// calendar id and time zone come from calendarsync.CalendarRefOf. info may be nil (no calendar is derived then).
func NewInstrument(venueID string, info *banexg.ExgInfo, market *banexg.Market) (*Instrument, error) {
	spec, err := rulemap.RuleSpec(venueID, market)
	if err != nil {
		return nil, err
	}
	ins := &Instrument{ListMs: market.Created, DelistMs: market.Expiry, Expiry: market.Expiry,
		Strike: market.Strike, OptType: market.OptionType, Combined: market.Combined}
	ins.setSpec(&spec)
	if info != nil {
		ref, err := calendarsync.CalendarRefOf(info, market)
		if err != nil {
			return nil, err
		}
		ins.CalendarID, ins.TZ = ref.ID, ref.TZ
	}
	return ins, nil
}

// instrumentColumns is the column list shared by instrument_q (QuestDB), instrument and instrument_ver
// (TimescaleDB), in scan order. ts is the version time: a TIMESTAMP on QuestDB, UTC microseconds on TimescaleDB.
const InstrumentColumns = `sid, ts, symbol, scope, asset, kind, inverse, product, base, quote, settle, ` +
	`multiplier, tick, tick_ladder, lot, min_qty, fractional, margin_rate, max_leverage, maker, taker, ` +
	`list_ms, delist_ms, expiry, strike, opt_type, underlying_sid, calendar_id, tz, status, rule_overrides, ` +
	`combined, agg_rules, rules, fees, margin`

// instrumentParams is "$1, ..., $36" for instrumentColumns.
var InstrumentParams = func() string {
	out := ""
	for i := 1; i <= 36; i++ {
		if i > 1 {
			out += ", "
		}
		out += fmt.Sprintf("$%d", i)
	}
	return out
}()

func jsonColumn(v any, empty bool) (string, error) {
	if empty {
		return "", nil
	}
	data, err := json.Marshal(v)
	return string(data), err
}

func parseJSONColumn(text *string, out any) error {
	if text == nil || *text == "" {
		return nil
	}
	return json.Unmarshal([]byte(*text), out)
}

// instrumentArgs returns the insert arguments of one version in instrumentColumns order. ts is the version
// time in the representation of the backend (time.Time for QuestDB, microseconds for TimescaleDB).
func InstrumentArgs(s *Instrument, ts any) ([]any, error) {
	ladder, err := jsonColumn(s.TickLadder, len(s.TickLadder) == 0)
	if err != nil {
		return nil, err
	}
	rules, err := jsonColumn(s.Rules, s.Rules == InsRules{})
	if err != nil {
		return nil, err
	}
	fees, err := jsonColumn(s.Fees, !s.Fees.RatesKnown && len(s.Fees.Items) == 0 && s.Fees.Source == "" && s.Fees.Currency == "")
	if err != nil {
		return nil, err
	}
	margin, err := jsonColumn(s.Margin, s.Margin == rule.SpecMargin{})
	if err != nil {
		return nil, err
	}
	return []any{s.ID, ts, s.Symbol, s.Scope, s.Asset, s.Kind, s.Inverse, s.Product, s.Base, s.Quote, s.Settle,
		s.Multiplier, s.Tick, ladder, s.Lot, s.MinQty, s.Fractional, s.MarginRate, s.MaxLeverage, s.Maker, s.Taker,
		s.ListMs, s.DelistMs, s.Expiry, s.Strike, s.OptType, s.UnderlyingSid, s.CalendarID, s.TZ, s.Status, s.RuleOverrides,
		s.Combined, s.AggRules, rules, fees, margin}, nil
}

// scanInstrument reads one row selected with instrumentColumns; ts must be selected as UTC microseconds
// (see instrumentSelect). NULLs (columns added to old rows, QuestDB) read as zero values.
func ScanInstrument(row RowScanner) (*Instrument, error) {
	var s Instrument
	var ver, listMs, delistMs, expiry *int64
	var sym, scope, asset, kind, product, base, quote, settle, ladder, optType, calID, tz, status, overrides, agg, rules, fees, margin *string
	var inverse, fractional, combined *bool
	var mult, tick, lot, minQty, marginRate, maxLev, maker, taker, strike *float64
	var underlying *int32
	if err := row.Scan(&s.ID, &ver, &sym, &scope, &asset, &kind, &inverse, &product, &base, &quote, &settle,
		&mult, &tick, &ladder, &lot, &minQty, &fractional, &marginRate, &maxLev, &maker, &taker,
		&listMs, &delistMs, &expiry, &strike, &optType, &underlying, &calID, &tz, &status, &overrides,
		&combined, &agg, &rules, &fees, &margin); err != nil {
		return nil, err
	}
	str := func(v *string) string {
		if v == nil {
			return ""
		}
		return *v
	}
	num := func(v *float64) float64 {
		if v == nil || v != nil && *v != *v { // NULL or NaN (QuestDB's NULL double)
			return 0
		}
		return *v
	}
	i64 := func(v *int64) int64 {
		if v == nil {
			return 0
		}
		return *v
	}
	flag := func(v *bool) bool { return v != nil && *v }
	s.Ver, s.Symbol, s.Scope, s.Asset, s.Kind, s.Inverse = i64(ver), str(sym), str(scope), str(asset), str(kind), flag(inverse)
	s.Product, s.Base, s.Quote, s.Settle = str(product), str(base), str(quote), str(settle)
	s.Multiplier, s.Tick, s.Lot, s.MinQty, s.Fractional = num(mult), num(tick), num(lot), num(minQty), flag(fractional)
	s.MarginRate, s.MaxLeverage, s.Maker, s.Taker = num(marginRate), num(maxLev), num(maker), num(taker)
	s.ListMs, s.DelistMs, s.Expiry, s.Strike, s.OptType = i64(listMs), i64(delistMs), i64(expiry), num(strike), str(optType)
	if underlying != nil {
		s.UnderlyingSid = *underlying
	}
	s.CalendarID, s.TZ, s.Status, s.RuleOverrides = str(calID), str(tz), str(status), str(overrides)
	s.Combined, s.AggRules = flag(combined), str(agg)
	if err := parseJSONColumn(ladder, &s.TickLadder); err != nil {
		return nil, fmt.Errorf("instrument sid %d tick_ladder: %w", s.ID, err)
	}
	if err := parseJSONColumn(rules, &s.Rules); err != nil {
		return nil, fmt.Errorf("instrument sid %d rules: %w", s.ID, err)
	}
	if err := parseJSONColumn(fees, &s.Fees); err != nil {
		return nil, fmt.Errorf("instrument sid %d fees: %w", s.ID, err)
	}
	if err := parseJSONColumn(margin, &s.Margin); err != nil {
		return nil, fmt.Errorf("instrument sid %d margin: %w", s.ID, err)
	}
	s.Normalize()
	return &s, nil
}
