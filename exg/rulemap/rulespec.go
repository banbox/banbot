package rulemap

import (
	"fmt"
	"math"

	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banexg"
)

// RuleScope is the scope an instrument's identity and rules are keyed by: the ISO 10383 MIC of the listing
// exchange (Market.ListingMIC; every banexg adapter fills Market.ExgReal with it), else the venue id for
// instruments without a listing exchange (OTC, crypto, vendor indexes).
func RuleScope(venueID string, market *banexg.Market) string {
	if market != nil {
		if mic := market.ListingMIC(); mic != "" {
			return mic
		}
	}
	return venueID
}

// BaseUnitContract reports a market whose banexg amounts are base-asset units although the venue trades it in
// contracts: a linear crypto perpetual or future (Market.ContractSize only says what one venue contract holds).
func BaseUnitContract(market *banexg.Market) bool {
	return market != nil && market.Contract && !market.Inverse && !market.Option &&
		(market.Asset == "" || market.Asset == banexg.AssetCrypto)
}

// QtyMultiplier is rule.Spec.Multiplier, the value of one quantity unit per unit of price, of a venue contract size.
// banexg amounts of crypto markets (asset "" or "crypto") are base-asset units unless the contract is an inverse
// future or swap (the adapter converts from and to contracts with the contract size, see banexg.Order), so one unit
// is worth one base asset and the contract size must not be applied again. That includes every option, coin-settled
// ones too: the price is the premium of one base unit. Inverse futures and swaps count contracts (their size is the
// face value) and lot-quoted markets (any other asset) count lots: both keep the contract size. An unknown size
// stays 0.
func QtyMultiplier(asset string, inverse, option bool, contractSize float64) float64 {
	if contractSize > 0 && (option || !inverse) && (asset == "" || asset == banexg.AssetCrypto) {
		return 1
	}
	return contractSize
}

// UnitMultiplier is QtyMultiplier of a market: what one banexg amount unit of it is worth.
func UnitMultiplier(market *banexg.Market) float64 {
	return QtyMultiplier(market.Asset, market.Inverse, market.Option, market.ContractSize)
}

// RuleSpec builds the neutral instrument facts the rule package resolves a RuleSet from. Every field is copied
// or derived from what banexg reports about the market; nothing is decided from venue or market names. A fact
// banexg does not report stays unknown (the zero value), which makes the rule profile supply it.
//
//   - Scope: RuleScope. Asset: Market.Asset, "crypto" when empty (banexg's default).
//   - Kind: option, perp (a swap, or any other contract without expiry), future (a dated contract), else spot.
//   - Product of derivatives: Market.Product, the product root in the listing exchange's spelling (Underlying of a
//     listed future is the same string); Market.Underlying when the adapter does not fill Product.
//   - Multiplier: QtyMultiplier of Market.ContractSize. Tick: the price precision as a step; Ticks: Market.Ticks.
//   - QtyStep: the amount precision as a step. For stocks banexg reports the share step there (1, or the
//     fractional step), never the board lot. Lot: StockSpec.LotSize, the board lot; the minimum and increment of
//     buys are MinBuyQty/BuyQtyStep below. MinQty/MaxQty: Limits.Amount; MinNotional: Limits.Cost.Min.
//   - Quote and Settle: as banexg reports them (the venue's real currencies; a contract always has both).
//   - Market.Rules (banexg.TradeRules, with the published rules of the listing exchange already merged in):
//     SellLockDays -> SellLock, ShortSell, PriceLimit and its band, OddLot, MinBuyQty/BuyQtyStep, CloseMode -> Cover
//     (fifo is yesterday_first, the plain flag is close), SettleDays -> CashDays, Delivery, StampDuty/TransferFee.
//   - Market.MakerTaker(): Maker, Taker and RatesKnown, so that a zero rate the venue vouches for is a real zero.
//   - Market.FeeSpec: Items -> Fees (basis "order" is "flat"), Source, Currency.
//   - Market.MarginSpec -> Margin; MarginRate: Market.MarginRate; MaxLeverage: Limits.Leverage.Max.
//   - Status: Market.Status; a market that is not Active without a status is suspended.
//
// Spec.Override is left nil: the instrument's own rule patch is not part of the venue metadata.
func RuleSpec(venueID string, market *banexg.Market) (rule.Spec, error) {
	if market == nil || market.Symbol == "" {
		return rule.Spec{}, fmt.Errorf("rule spec: market with a symbol is required")
	}
	scope := RuleScope(venueID, market)
	if scope == "" {
		return rule.Spec{}, fmt.Errorf("rule spec: market %s has neither a listing exchange nor a venue id", market.Symbol)
	}
	spec := rule.Spec{
		Symbol: market.Symbol, Scope: scope, Asset: market.Asset, Kind: rule.KindSpot,
		Base: market.Base, Quote: market.Quote, Settle: market.Settle, Inverse: market.Inverse,
		Multiplier: QtyMultiplier(market.Asset, market.Inverse, market.Option, market.ContractSize),
		MinQty:     market.Limits.Amount.Min, MaxQty: market.Limits.Amount.Max,
		MinNotional: market.Limits.Cost.Min, MaxLeverage: market.Limits.Leverage.Max,
		MarginRate: market.MarginRate, Status: market.Status,
	}
	spec.Maker, spec.Taker, spec.RatesKnown = market.MakerTaker()
	if spec.Asset == "" {
		spec.Asset = banexg.AssetCrypto
	}
	switch {
	case market.Option:
		spec.Kind = rule.KindOption
	case market.Swap:
		spec.Kind = rule.KindPerp
	case market.Future || (market.Contract && market.Expiry > 0):
		spec.Kind = rule.KindFuture
	case market.Contract:
		spec.Kind = rule.KindPerp
	}
	if spec.Kind != rule.KindSpot {
		if spec.Product = market.Product; spec.Product == "" {
			spec.Product = market.Underlying
		}
	}
	if market.Option {
		spec.Exercise, spec.Underlying = ruleExercises[market.Exercise], market.Underlying
	}
	if b := market.Bond; b != nil {
		// the quantity and quote conventions are the venue's to document: unknown stays unknown
		switch b.QtyUnit {
		case banexg.BondQtyFace:
			spec.QtyUnit = "face"
			if spec.Multiplier == 0 {
				spec.Multiplier = 0.01 // price per 100 of face, quantity in units of face value
			}
		case banexg.BondQtyBonds:
			spec.QtyUnit = "bonds"
			if spec.Multiplier == 0 && b.FaceValue > 0 {
				spec.Multiplier = b.FaceValue / 100 // price per 100 of face, quantity counts bonds of FaceValue
			}
		}
		switch b.QuoteMode {
		case banexg.BondQuoteClean:
			spec.Accrued = rule.Yes
		case banexg.BondQuoteDirty:
			spec.Accrued = rule.No
		}
	}
	if !market.Active && spec.Status == "" {
		spec.Status = rule.StatusSuspended
	}
	if market.Stock != nil {
		spec.Lot, spec.Fractional = market.Stock.LotSize, market.Stock.Fractional
	}
	if p := market.Precision; p != nil {
		spec.Tick, spec.QtyStep = precisionStep(p.Price, p.ModePrice), precisionStep(p.Amount, p.ModeAmount)
	}
	for _, band := range market.Ticks {
		spec.Ticks = append(spec.Ticks, rule.TickBand{Upto: band.Upto, Tick: band.Tick})
	}
	if r := market.Rules; r != nil {
		if n, ok := r.SellLock(); ok {
			spec.SellLock = rule.CountOf(n)
		}
		if n, ok := r.Settle(); ok {
			spec.CashDays = rule.CountOf(n)
		}
		spec.ShortSell, spec.PriceLimit = rule.Tri(r.ShortSell), rule.Tri(r.PriceLimit)
		spec.StampDuty, spec.TransferFee = rule.Tri(r.StampDuty), rule.Tri(r.TransferFee)
		spec.LimitUpPct, spec.LimitDownPct = r.LimitUpPct, r.LimitDownPct
		spec.MinBuyQty, spec.BuyQtyStep = r.MinBuyQty, r.BuyQtyStep
		spec.OddLot, spec.Cover, spec.Delivery = ruleOddLots[r.OddLot], ruleCovers[r.CloseMode], ruleDeliveries[r.Delivery]
	}
	if f := market.FeeSpec; f != nil && len(f.Items) > 0 {
		spec.FeeSource, spec.FeeCurrency = f.Source, f.Currency
		spec.Fees = make([]rule.SpecFee, len(f.Items))
		for i, it := range f.Items {
			fee := rule.SpecFee{Type: it.Type, Basis: it.Basis, Side: it.Side, Rate: it.Rate, Min: it.Min, Max: it.Max, Currency: it.Currency}
			if fee.Basis == banexg.FeeBasisOrder {
				fee.Basis = "flat"
			}
			fee.Close, fee.CloseToday, fee.Maker = optRate(it.Close), optRate(it.CloseToday), optRate(it.Maker)
			spec.Fees[i] = fee
		}
	}
	if m := market.MarginSpec; m != nil {
		spec.Margin = rule.SpecMargin{InitLong: m.InitLong, InitShort: m.InitShort, MaintLong: m.MaintLong, MaintShort: m.MaintShort,
			InitLongAmt: m.InitLongAmt, InitShortAmt: m.InitShortAmt, MaintLongAmt: m.MaintLongAmt, MaintShortAmt: m.MaintShortAmt,
			Currency: m.Currency, Source: m.Source}
	}
	return spec, nil
}

// The spellings of the rule package for the modes of banexg.TradeRules. A value banexg adds later maps to "",
// unknown, until it is listed here.
var (
	ruleOddLots = map[string]string{banexg.OddLotNone: "none", banexg.OddLotCloseAll: "close_all",
		banexg.OddLotSell: "sell", banexg.OddLotAny: "any"}
	ruleCovers = map[string]string{banexg.CloseModeNone: "none", banexg.CloseModeTodayFlag: "close_today",
		banexg.CloseModeFIFO: "yesterday_first", banexg.CloseModeTodayFirst: "today_first", banexg.CloseModeFlag: "close"}
	ruleExercises  = map[string]string{banexg.ExerciseEuropean: "european", banexg.ExerciseAmerican: "american", banexg.ExerciseBermudan: "bermudan"}
	ruleDeliveries = map[string]string{banexg.DeliveryCash: "cash", banexg.DeliveryPhysical: "physical"}
)

func optRate(v *float64) rule.Rate {
	if v == nil {
		return rule.Rate{}
	}
	return rule.RateOf(*v)
}

// precisionStep converts a banexg precision into a step size: a tick size is the step itself, a number of
// decimal places n is 10^-n. Significant digits are not a fixed step, and an unset precision is unknown: 0.
func precisionStep(value float64, mode int) float64 {
	switch mode {
	case banexg.PrecModeTickSize:
		if value > 0 && !math.IsInf(value, 0) {
			return value
		}
	case banexg.PrecModeDecimalPlace:
		if value >= 0 && value <= 18 && value == math.Trunc(value) {
			return math.Pow10(-int(value))
		}
	}
	return 0
}
