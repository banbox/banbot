package venue

import (
	"errors"
	"fmt"
	"math"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/exg/rulemap"
	"github.com/banbox/banbot/internal/startfail"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banexg"
)

// RuleResolver returns the rule set of an instrument described by spec. The composition root supplies it,
// typically (*rule.Resolver).Resolve bound to the market's profile; this package never reads configuration.
type RuleResolver func(spec *rule.Spec) (*rule.RuleSet, error)

// BanexgRules is how InstrumentFromBanexgMarket turns venue metadata into a rule set.
type BanexgRules struct {
	// Venue is the venue id; it scopes instruments without a listing exchange (crypto, OTC).
	Venue   string
	Resolve RuleResolver
	// Calendar is the id of the instrument's trading calendar ("" = the account default).
	Calendar string
	// Override is the instrument's own rule patch (instrument.rule_overrides), applied last.
	Override *rule.Patch
	// UnderlyingID is the ledger identity of the instrument an option is written on, resolved by the caller
	// from the catalog (orm underlying_sid). An option without it is refused with an *UnsupportedError.
	UnderlyingID string
	// Scales are the money scales the account's ledger was written with (store.ReadMoneyScales); they win over
	// the venue's current currency precision. The zero value is a new ledger.
	Scales store.MoneyScales
	// MoneyScale, when positive, is the declared money scale of an instrument the ledger says nothing about, instead
	// of the venue's current precision; one that contradicts the ledger is refused.
	MoneyScale int32
	// Zone is the IANA time zone the civil dates of a bond's terms are in; "" takes Market.TimeZone, then UTC.
	Zone string
}

// InstrumentFromBanexgMarket builds the ledger instrument of any venue market: spot, stocks, ETFs, bonds,
// linear and inverse perpetuals, dated futures, margin FX and CFDs. The market's facts go through
// rulemap.RuleSpec into the injected resolver, and every unit (quantity step, lot rules, tick ladder, multiplier,
// minimums, settlement currency, valuation model) comes from the resulting rule set. Settlement precision is
// explicit currency metadata, never inferred from a symbol.
//
// Options are built from the market's strike, option type, expiry and exercise style, the delivery of its rules
// and the caller's resolved underlying (BanexgRules.UnderlyingID). Bonds carry their terms (banexg.BondInfo:
// face, coupon, frequency, issue, maturity, day count, quantity unit) as BondTerms.
//
// Not supported, with an *UnsupportedError: inverse (coin-margined) options, an option without a resolved
// underlying.
func InstrumentFromBanexgMarket(id string, market *banexg.Market, settlement *banexg.Currency, rules BanexgRules) (ledger.Instrument, error) {
	var none ledger.Instrument
	if !ledger.CanonicalID(id) || market == nil || !ledger.CanonicalID(market.Symbol) || settlement == nil {
		return none, errors.New("execution: instrument identity, normalized market and settlement currency metadata required")
	}
	if rules.Resolve == nil {
		return none, errors.New("execution: a rule resolver is required to build an instrument")
	}
	if market.Option && market.ContractSize != 1 && market.ContractSize > 0 && (market.Asset == "" || market.Asset == banexg.AssetCrypto) {
		// Crypto option amounts are in venue contracts in some banexg releases and in base units in others, while
		// the ledger multiplies every quantity by the contract size: booking one would be off by the contract size
		// (Binance DOGE: 1000x). Refused until banexg states one unit.
		return none, ledger.Unsupported("crypto option with a contract size other than 1 (quantity unit not settled between banexg releases)", id)
	}
	if market.Spot && (market.Contract || market.Swap || market.Future) {
		return none, errors.New("execution: market is flagged both spot and contract")
	}
	spec, err := rulemap.RuleSpec(rules.Venue, market)
	if err != nil {
		return none, err
	}
	spec.Override = rules.Override
	if err := checkBanexgSpec(&spec, market); err != nil {
		return none, err
	}
	rs, err := rules.Resolve(&spec)
	if err != nil {
		return none, err
	}
	if rs == nil {
		return none, errors.New("execution: rule resolver returned no rule set")
	}
	// A persisted scale is never re-derived or rounded away (banexg Currency.LedgerDecimals is the same rule).
	moneyScale, stored := rules.Scales.Lookup(id, settlement.Code)
	switch {
	case rules.MoneyScale < 0 || rules.MoneyScale > 18:
		return none, fmt.Errorf("execution: declared money_scale %d is outside 0..18", rules.MoneyScale)
	case rules.MoneyScale > 0 && stored && rules.MoneyScale != moneyScale:
		return none, fmt.Errorf("execution: declared money_scale %d disagrees with the account ledger, which books %s at %d: declare %d or drop it", rules.MoneyScale, id, moneyScale, moneyScale)
	case rules.MoneyScale > 0:
		moneyScale = rules.MoneyScale
	case !stored:
		if moneyScale, err = settlementMoneyScale(settlement); err != nil {
			return none, err
		}
	}
	is := ledger.InstrumentSpec{ID: id, Rules: rs, MoneyScale: moneyScale, ExpiryMS: market.Expiry, Calendar: rules.Calendar}
	if market.Option {
		if is.Option, err = banexgOption(id, market, rules); err != nil {
			return none, err
		}
	}
	if market.Bond != nil {
		is.Bond = banexgBond(market, rules)
	}
	instrument, err := ledger.NewInstrument(is)
	if err != nil {
		return none, err
	}
	if err := checkStoredUnits(market, instrument, rules.Scales); err != nil {
		return none, err
	}
	if settlement.Code != instrument.SettlementCurrency {
		return none, fmt.Errorf("execution: settlement metadata is for %q, the instrument settles in %q", settlement.Code, instrument.SettlementCurrency)
	}
	return instrument, nil
}

// ErrOldContractUnits refuses a ledger booked with the venue's contract size on top of base-unit quantities.
var ErrOldContractUnits = startfail.Sentinel("old_contract_units", "execution: ledger booked with the old contract unit convention")

// checkStoredUnits refuses a ledger that booked a linear crypto contract with the venue's contract size as
// multiplier although banexg states its quantities in base units. Its money figures (cost, notional, margin, risk,
// PnL) are off by that factor and its records pin the old descriptor, so no order of the instrument could be
// booked against them: the account must not start on them, open or flat.
func checkStoredUnits(market *banexg.Market, instrument ledger.Instrument, stored store.MoneyScales) error {
	if !rulemap.BaseUnitContract(market) {
		return nil
	}
	for _, size := range stored.ContractSizes(instrument.ID) {
		if !size.Equal(instrument.ContractSize) {
			return startfail.Refuse(fmt.Errorf("%w: it booked %s with contract size %s, not the unit of %s: quantities are base units, so its cost, notional, margin, risk and PnL figures are off by a factor of %s, and an order sized from a stake was sent at 1/%s times the stake. The account is not started. `banbot tool check-ledger <ledger.db or execution dir>` lists what the start refuses; compare the venue position with the ledger, close or take it over by hand at the venue, then stop the robot and run `banbot tool new-ledger <data dir> --name <robot> --force-with-open-positions` (the old ledger still lists the positions); moving only the ledger directory is not enough (doc/upgrading.md)",
				ErrOldContractUnits, instrument.ID, size, market.Symbol, size, size), "old_contract_units",
				map[string]any{"instrument": instrument.ID, "symbol": market.Symbol, "stored_contract_size": size.String(), "contract_size": instrument.ContractSize.String()})
		}
	}
	return nil
}

// checkBanexgSpec requires the normalized market metadata to be finite, to carry a contract size where the
// kind needs one, and to have a fixed price and quantity quantum.
func checkBanexgSpec(spec *rule.Spec, market *banexg.Market) error {
	for _, v := range []float64{spec.Multiplier, spec.QtyStep, spec.Lot, spec.Tick, spec.MinQty, spec.MinNotional} {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return errors.New("execution: nonfinite or negative normalized market metadata")
		}
	}
	if spec.Kind != rule.KindSpot && !(spec.Multiplier > 0) {
		return errors.New("execution: normalized contract size is missing or invalid")
	}
	if market.Precision == nil || !(spec.Tick > 0) && len(spec.Ticks) == 0 {
		return errors.New("execution: normalized price precision has no supported fixed quantum")
	}
	if step := fixedStep(market.Precision.Amount, market.Precision.ModeAmount); !(step > 0) && !(spec.Lot > 0) {
		return errors.New("execution: normalized quantity precision has no supported fixed quantum")
	}
	return nil
}

// settlementMoneyScale is the decimal scale of the settlement currency's money quantum.
func settlementMoneyScale(settlement *banexg.Currency) (int32, error) {
	moneyQuantum, err := fixedPrecisionQuantum(settlement.Precision, settlement.PrecMode)
	if err != nil {
		return 0, err
	}
	moneyScale := -moneyQuantum.Exponent()
	if moneyScale < 0 || moneyScale > 18 || !moneyQuantum.Equal(dnum.New(1, -moneyScale)) {
		return 0, errors.New("execution: settlement precision is not a supported decimal money scale")
	}
	return moneyScale, nil
}

// banexgOption builds the European option terms of an option market.
func banexgOption(id string, market *banexg.Market, rules BanexgRules) (*ledger.EuropeanOption, error) {
	if !ledger.CanonicalID(rules.UnderlyingID) || rules.UnderlyingID == id {
		return nil, ledger.Unsupported("option without a resolved underlying instrument", id)
	}
	if market.Strike <= 0 || market.Expiry <= 0 || market.OptionType != banexg.OptionCall && market.OptionType != banexg.OptionPut {
		return nil, errors.New("execution: option market needs a strike, an expiry and a call or put type")
	}
	return &ledger.EuropeanOption{UnderlyingID: rules.UnderlyingID, Right: market.OptionType, Strike: dnum.NewFromFloat(market.Strike),
		ExpiryMS: market.Expiry, Exercise: ruleExercise(market.Exercise)}, nil
}

// banexgBond builds the bond terms of a bond market, or nil when they are incomplete: such a bond is still
// tradable as a plain cash instrument whose accrued interest, coupons and redemption are unknown (reported
// by Instrument.Bond == nil).
func banexgBond(market *banexg.Market, rules BanexgRules) *ledger.BondTerms {
	b := market.Bond
	zone := rules.Zone
	if zone == "" {
		zone = market.TimeZone
	}
	terms := ledger.BondTerms{Face: b.FaceValue, Coupon: b.Coupon, Freq: b.CouponFreq, IssueMS: b.IssueTime, MaturityMS: b.Maturity,
		DayCount: b.DayCount, QtyUnit: b.QtyUnit, QuoteMode: b.QuoteMode, Zone: zone}
	if terms.MaturityMS == 0 {
		terms.MaturityMS = market.Expiry
	}
	if terms.IssueMS == 0 {
		terms.IssueMS = market.Created
	}
	if terms.Validate() == nil {
		return &terms
	}
	return nil
}

func fixedStep(value float64, mode int) float64 {
	q, err := fixedPrecisionQuantum(value, mode)
	if err != nil {
		return 0
	}
	return q.InexactFloat64()
}

func fixedPrecisionQuantum(value float64, mode int) (dnum.Dec, error) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return dnum.Zero, errors.New("execution: nonfinite normalized precision")
	}
	switch mode {
	case banexg.PrecModeTickSize:
		if value > 0 {
			return dnum.NewFromFloat(value), nil
		}
	case banexg.PrecModeDecimalPlace:
		if value == math.Trunc(value) && value >= -18 && value <= 18 {
			return dnum.New(1, -int32(value)), nil
		}
	}
	return dnum.Zero, errors.New("execution: normalized precision has no supported fixed quantum")
}

// ruleExercise is the exercise style spelling of the ledger for a banexg style; unknown styles stay "".
func ruleExercise(style string) string {
	switch style {
	case banexg.ExerciseEuropean:
		return ledger.ExerciseEuropean
	case banexg.ExerciseAmerican:
		return ledger.ExerciseAmerican
	case banexg.ExerciseBermudan:
		return ledger.ExerciseBermudan
	}
	return ""
}
