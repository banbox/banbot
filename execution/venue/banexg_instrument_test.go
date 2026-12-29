package venue

import (
	"errors"
	"math"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banexg"
)

func TestBanexgNormalizedInstrumentPreservesUnitsAndVersion(t *testing.T) {
	market := &banexg.Market{ID: "BTCUSDTPERP", Symbol: "BTC/USDT:USDT", Contract: true, Linear: true, Swap: true, Settle: "USDT", ContractSize: 2, Precision: &banexg.Precision{Amount: 0.001, ModeAmount: banexg.PrecModeTickSize, Price: 2, ModePrice: banexg.PrecModeDecimalPlace}, Limits: banexg.MarketLimits{Amount: banexg.LimitRange{Min: 0.0015}, Cost: banexg.LimitRange{Min: 5}}}
	currency := &banexg.Currency{Code: "USDT", Precision: 8, PrecMode: banexg.PrecModeDecimalPlace}
	instrument, err := InstrumentFromBanexgMarket("BTC", market, currency, testBanexgRules("crypto"))
	if err != nil || !instrument.QuantityStep.Equal(intentPrice("0.001")) || !instrument.PriceTick.Equal(intentPrice("0.01")) || !instrument.ContractSize.Equal(intentPrice("1")) || instrument.MinSteps != 2 || instrument.MoneyScale != 8 || !instrument.MinNotional.Equal(intentPrice("5")) {
		t.Fatal(instrument, err)
	}
	again, _ := InstrumentFromBanexgMarket("BTC", market, currency, testBanexgRules("crypto"))
	if again.Version != instrument.Version {
		t.Fatal("identical normalized metadata changed version")
	}
	// a linear crypto contract's banexg amounts are base units: the venue contract size is not a multiplier, but a
	// lot-quoted instrument's is
	lots := *market
	lots.Asset = banexg.AssetFuture
	quoted, err := InstrumentFromBanexgMarket("BTC", &lots, currency, testBanexgRules("cn_future"))
	if err != nil || !quoted.ContractSize.Equal(intentPrice("2")) {
		t.Fatal("lot-quoted multiplier", quoted.ContractSize, err)
	}
	finer, precision := *market, *market.Precision
	precision.Amount, finer.Precision = 0.0001, &precision
	changed, _ := InstrumentFromBanexgMarket("BTC", &finer, currency, testBanexgRules("crypto"))
	if changed.Version == instrument.Version {
		t.Fatal("unit change retained metadata version")
	}
	market.Precision.Amount = 0.001
	for _, failure := range []string{"significant", "missing-mode", "nonfinite", "spot", "option", "no-resolver", "settlement", "money-tick"} {
		t.Run(failure, func(t *testing.T) {
			bad, precision, money := *market, *market.Precision, *currency
			bad.Precision = &precision
			switch failure {
			case "significant":
				precision.ModeAmount = banexg.PrecModeSignifDigits
			case "missing-mode":
				precision.ModePrice = 0
			case "nonfinite":
				precision.Amount = math.Inf(1)
			case "spot":
				bad.Spot = true
			case "option":
				bad.Option = true
			case "settlement":
				money.Code = "USD"
			case "money-tick":
				money.Precision, money.PrecMode = 0.05, banexg.PrecModeTickSize
			}
			rules := testBanexgRules("crypto")
			if failure == "no-resolver" {
				rules.Resolve = nil
			}
			if _, err := InstrumentFromBanexgMarket("BTC", &bad, &money, rules); err == nil || failure == "option" && !errors.Is(err, ledger.ErrUnsupported) {
				t.Fatal("unsupported/incomplete normalized metadata guessed")
			}
		})
	}
}

func testBanexgRules(profile string) BanexgRules {
	return BanexgRules{Venue: "testvenue", Calendar: profile, Resolve: func(spec *rule.Spec) (*rule.RuleSet, error) {
		return bookResolver.Resolve(profile, spec)
	}}
}

// Every asset class builds from venue metadata through exg.RuleSpec and the injected resolver; the valuation
// model, lot rules and settlement currency come from the rule set.
func TestBanexgInstrumentForEveryAssetClass(t *testing.T) {
	money := func(code string, places float64) *banexg.Currency {
		return &banexg.Currency{Code: code, Precision: places, PrecMode: banexg.PrecModeDecimalPlace}
	}
	tick := func(amount, price float64) *banexg.Precision {
		return &banexg.Precision{Amount: amount, ModeAmount: banexg.PrecModeTickSize, Price: price, ModePrice: banexg.PrecModeTickSize}
	}
	const expiry = int64(1734710400000)
	cases := []struct {
		name, profile string
		market        *banexg.Market
		currency      *banexg.Currency
		check         func(ledger.Instrument) bool
	}{
		{"a-share", "cn_stock", &banexg.Market{Symbol: "600519.SH", ExgReal: "XSHG", Asset: banexg.AssetStock, Spot: true, Quote: "CNY", Precision: tick(1, 0.01),
			Stock: &banexg.StockSpec{LotSize: 100}}, money("CNY", 2), func(i ledger.Instrument) bool {
			_, why := i.Rules.RoundQty(true, 150, 0)
			q, _ := i.Rules.RoundQty(true, 250, 0)
			return i.Valuation == ledger.ValuationSpot && i.QuantityStep.Equal(bd("1")) && i.SellLockDays() == 1 && !i.ShortAllowed() && why == rule.OK && q == 200 && !i.MarginLiquidates()
		}},
		{"hk-stock", "hk_stock", &banexg.Market{Symbol: "0700.HK", ExgReal: "XHKG", Asset: banexg.AssetStock, Spot: true, Quote: "HKD", Precision: tick(1, 0.001),
			Stock: &banexg.StockSpec{LotSize: 100}}, money("HKD", 2), func(i ledger.Instrument) bool {
			return i.Valuation == ledger.ValuationSpot && i.PriceTick.Equal(bd("0.001")) && i.Rules.TickAt(320) == 0.2
		}},
		{"us-stock-fractional", "us_stock", &banexg.Market{Symbol: "AAPL.US", ExgReal: "XNAS", Asset: banexg.AssetStock, Spot: true, Quote: "USD", Precision: tick(0.0001, 0.01),
			Stock: &banexg.StockSpec{LotSize: 1, Fractional: true}}, money("USD", 2), func(i ledger.Instrument) bool {
			return i.Valuation == ledger.ValuationSpot && i.QuantityStep.Equal(bd("0.0001"))
		}},
		{"cn-future", "cn_future", &banexg.Market{Symbol: "rb2410", ExgReal: "XSGE", Asset: banexg.AssetFuture, Contract: true, Future: true, Linear: true, Quote: "CNY", Settle: "CNY",
			Product: "rb", ContractSize: 10, Expiry: expiry, Precision: tick(1, 1), Rules: &banexg.TradeRules{CloseMode: banexg.CloseModeTodayFlag}}, money("CNY", 2), func(i ledger.Instrument) bool {
			return i.Valuation == ledger.ValuationLinearFuture && i.Hedged() && i.UsesOffsets() && i.Rules.CoverKnown() && i.ExpiryMS == expiry && i.ContractSize.Equal(bd("10")) && i.MarginLiquidates()
		}},
		{"us-future", "us_future", &banexg.Market{Symbol: "ESZ4", ExgReal: "XCME", Asset: banexg.AssetFuture, Contract: true, Future: true, Linear: true, Quote: "USD", Settle: "USD",
			Product: "ES", ContractSize: 50, Expiry: expiry, Precision: tick(1, 0.25)}, money("USD", 2), func(i ledger.Instrument) bool {
			return i.Valuation == ledger.ValuationLinearFuture && !i.Hedged() && !i.UsesOffsets() && i.ContractSize.Equal(bd("50"))
		}},
		{"inverse-perp", "crypto", &banexg.Market{Symbol: "BTC/USD:BTC", Contract: true, Swap: true, Inverse: true, Base: "BTC", Quote: "USD", Settle: "BTC",
			ContractSize: 100, Precision: tick(1, 0.1)}, money("BTC", 8), func(i ledger.Instrument) bool {
			return i.Valuation == ledger.ValuationInversePerpetual && i.SettlementCurrency == "BTC" && i.HasPerpetualFunding()
		}},
		{"inverse-dated", "crypto", &banexg.Market{Symbol: "BTC/USD:BTC-241227", Contract: true, Future: true, Inverse: true, Base: "BTC", Quote: "USD", Settle: "BTC",
			ContractSize: 100, Expiry: expiry, Precision: tick(1, 0.1)}, money("BTC", 8), func(i ledger.Instrument) bool {
			return i.Valuation == ledger.ValuationInverseFuture && !i.HasPerpetualFunding() && i.IsDated()
		}},
		{"forex", "forex", &banexg.Market{Symbol: "EUR/USD", Asset: banexg.AssetForex, Spot: true, Base: "EUR", Quote: "USD", Settle: "USD", Precision: tick(1000, 0.00001)},
			money("USD", 2), func(i ledger.Instrument) bool {
				return i.Valuation == ledger.ValuationLinearPerpetual && !i.HasPerpetualFunding() && i.ShortAllowed() && i.Settlement().Swap
			}},
		{"bond", "bond", &banexg.Market{Symbol: "US10Y", ExgReal: "XNYS", Asset: banexg.AssetBond, Spot: true, Quote: "USD", Precision: tick(1, 0.01)},
			money("USD", 2), func(i ledger.Instrument) bool {
				return i.Valuation == ledger.ValuationSpot && i.ContractSize.Equal(bd("0.01")) && i.Settlement().Accrued
			}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			c.market.Active = true
			inst, err := InstrumentFromBanexgMarket(c.market.Symbol, c.market, c.currency, testBanexgRules(c.profile))
			if err != nil {
				t.Fatal(err)
			}
			if inst.Rules == nil || !inst.RuleBound() || inst.Calendar != c.profile || !c.check(inst) {
				t.Fatalf("derived instrument %+v", inst)
			}
		})
	}
}

// An order on a two-sided instrument names the position it opens or reduces: opening buys long and sells short, a
// reducing order (an offset other than open, or reduce-only) sells long and buys short; other instruments name none.
func TestHedgedPositionSide(t *testing.T) {
	money := func(code string, places float64) *banexg.Currency {
		return &banexg.Currency{Code: code, Precision: places, PrecMode: banexg.PrecModeDecimalPlace}
	}
	tick := func(amount, price float64) *banexg.Precision {
		return &banexg.Precision{Amount: amount, ModeAmount: banexg.PrecModeTickSize, Price: price, ModePrice: banexg.PrecModeTickSize}
	}
	market := &banexg.Market{Symbol: "rb2410", ExgReal: "XSGE", Asset: banexg.AssetFuture, Contract: true, Future: true, Linear: true, Quote: "CNY", Settle: "CNY", Active: true,
		Product: "rb", ContractSize: 10, Precision: tick(1, 1), Rules: &banexg.TradeRules{CloseMode: banexg.CloseModeTodayFlag}}
	hedged, err := InstrumentFromBanexgMarket(market.Symbol, market, money("CNY", 2), testBanexgRules("cn_future"))
	if err != nil || !hedged.Hedged() {
		t.Fatalf("hedged instrument: %v %v", hedged.Hedged(), err)
	}
	net := ledger.Instrument{ID: "x"}
	for _, c := range []struct {
		name   string
		intent ledger.OrderIntent
		want   string
	}{
		{"buy open", ledger.OrderIntent{Instrument: hedged, Side: ledger.Buy, Offset: rule.OffsetOpen}, banexg.PosSideLong},
		{"sell open", ledger.OrderIntent{Instrument: hedged, Side: ledger.Sell, Offset: rule.OffsetOpen}, banexg.PosSideShort},
		{"sell close today", ledger.OrderIntent{Instrument: hedged, Side: ledger.Sell, Offset: rule.OffsetCloseToday}, banexg.PosSideLong},
		{"sell close yesterday", ledger.OrderIntent{Instrument: hedged, Side: ledger.Sell, Offset: rule.OffsetCloseYesterday}, banexg.PosSideLong},
		{"buy close", ledger.OrderIntent{Instrument: hedged, Side: ledger.Buy, Offset: rule.OffsetClose}, banexg.PosSideShort},
		{"reduce-only sell", ledger.OrderIntent{Instrument: hedged, Side: ledger.Sell, ReduceOnly: true}, banexg.PosSideLong},
		{"reduce-only buy", ledger.OrderIntent{Instrument: hedged, Side: ledger.Buy, ReduceOnly: true}, banexg.PosSideShort},
		{"one-way", ledger.OrderIntent{Instrument: net, Side: ledger.Buy}, ""},
	} {
		if got := hedgedPositionSide(c.intent); got != c.want {
			t.Errorf("%s: got %q want %q", c.name, got, c.want)
		}
	}
}
