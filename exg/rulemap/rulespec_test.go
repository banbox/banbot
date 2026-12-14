package rulemap

import (
	"reflect"
	"testing"

	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banexg"
)

func tickPrec(amount, price float64) *banexg.Precision {
	return &banexg.Precision{Amount: amount, Price: price, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize}
}

// The fixtures carry the field values the banexg adapters fill in for these instruments; the published rules of
// the listing exchange are merged in the way banexg does when it loads markets (banexg.ApplyExchangeRules), and a
// board lot without other buy rules is the minimum and increment of buys (the HK fixture carries what banexg
// fills in on loading). Stock amounts are shares: the amount step is 1, the board lot is StockSpec.LotSize.
func ruleSpecFixtures() map[string]*banexg.Market {
	hk := &banexg.Market{Symbol: "0700.HK", Base: "0700", Quote: "HKD", Settle: "HKD", ExgReal: "XHKG", Type: "spot",
		Asset: banexg.AssetStock, Spot: true, Active: true, Precision: tickPrec(1, 0.001),
		Stock: &banexg.StockSpec{LotSize: 100}, Rules: &banexg.TradeRules{MinBuyQty: 100, BuyQtyStep: 100},
		Ticks: []banexg.PriceTick{{Upto: 0.25, Tick: 0.001}, {Upto: 0.5, Tick: 0.005}, {Upto: 10, Tick: 0.01},
			{Upto: 20, Tick: 0.02}, {Upto: 100, Tick: 0.05}, {Upto: 200, Tick: 0.1}, {Upto: 500, Tick: 0.2},
			{Upto: 1000, Tick: 0.5}, {Upto: 2000, Tick: 1}, {Upto: 5000, Tick: 2}, {Tick: 5}}}
	hk.Limits.Amount.Min = 100
	// A commission-free broker: the zero maker/taker rates are vouched for, and it reports maintenance margin.
	us := &banexg.Market{Symbol: "AAPL.US", Base: "AAPL", Quote: "USD", Settle: "USD", ExgReal: "XNAS", Type: "spot",
		Asset: banexg.AssetStock, Spot: true, Active: true, Precision: tickPrec(1e-9, 0.01), MarginRate: 0.3,
		Stock:      &banexg.StockSpec{LotSize: 1, Fractional: true},
		FeeSpec:    &banexg.FeeSpec{RatesKnown: true, Currency: "USD", Source: banexg.FeeSourceVenue},
		MarginSpec: &banexg.MarginSpec{MaintLong: 0.3, MaintShort: 0.4, Source: banexg.MarginSourceVenue}}
	us.Limits.Amount.Min, us.Limits.Cost.Min = 1e-9, 1
	cn := &banexg.Market{Symbol: "600519.SH", Base: "600519", Quote: "CNY", Settle: "CNY", ExgReal: "XSHG", Type: "spot",
		Asset: banexg.AssetStock, Spot: true, Active: true, Status: banexg.StatusRisk, Precision: tickPrec(1, 0.01),
		Stock: &banexg.StockSpec{LotSize: 100, Board: banexg.BoardMain}}
	cn.Limits.Amount.Min = 100
	// STAR board: the lot is the buy increment, the minimum is separate.
	star := &banexg.Market{Symbol: "688981.SH", Base: "688981", Quote: "CNY", Settle: "CNY", ExgReal: "XSHG", Type: "spot",
		Asset: banexg.AssetStock, Spot: true, Active: true, Precision: tickPrec(1, 0.01),
		Stock: &banexg.StockSpec{LotSize: 1, Board: banexg.BoardSTAR}}
	star.Limits.Amount.Min = 200
	etf := &banexg.Market{Symbol: "510300.SH", Base: "510300", Quote: "CNY", Settle: "CNY", ExgReal: "XSHG", Type: "spot",
		Asset: banexg.AssetETF, Spot: true, Active: true, Precision: tickPrec(1, 0.001), Stock: &banexg.StockSpec{LotSize: 100}}
	// An adapter that knows the fee table, the margin rate and the band of the product. The listing exchange is a
	// MIC, the contract is quoted and settled in CNY, Underlying is the product root in the exchange's spelling.
	closeToday := 0.0
	rb := &banexg.Market{Symbol: "rb2601", Base: "rb2601", Quote: "CNY", Settle: "CNY", ExgReal: "XSGE", Type: "linear", Asset: banexg.AssetFuture,
		Future: true, Contract: true, Linear: true, Active: true, ContractSize: 10, Underlying: "rb", Product: "rb", MarginRate: 0.13,
		Expiry: 1768460400000, Precision: tickPrec(1, 1), Futures: &banexg.FutureSpec{DeliveryMonth: 202601},
		Rules: &banexg.TradeRules{PriceLimit: banexg.TriYes, LimitUpPct: 0.07, LimitDownPct: 0.07},
		FeeSpec: &banexg.FeeSpec{Currency: "CNY", Source: banexg.FeeSourceVenue, Items: []banexg.FeeItem{
			{Type: banexg.FeeCommission, Basis: banexg.FeeBasisNotional, Rate: 0.0001, CloseToday: &closeToday}}},
		MarginSpec: &banexg.MarginSpec{InitLong: 0.13, InitShort: 0.13, Currency: "CNY", Source: banexg.MarginSourceVenue}}
	rb.Limits.Amount.Min, rb.Limits.Leverage.Max = 1, 100.0/13
	// An adapter that names the exchange by MIC and quotes margin per lot; the exchange takes one close flag.
	m := &banexg.Market{Symbol: "m2605", Base: "m2605", Quote: "CNY", Settle: "CNY", ExgReal: "XDCE", Type: "linear",
		Asset: banexg.AssetFuture, Future: true, Contract: true, Linear: true, Active: true, ContractSize: 10, Underlying: "m",
		Expiry: 1778828400000, Precision: tickPrec(1, 1),
		FeeSpec: &banexg.FeeSpec{Currency: "CNY", Source: banexg.FeeSourceExchange, Items: []banexg.FeeItem{
			{Type: banexg.FeeExchange, Basis: banexg.FeeBasisContract, Rate: 1.5}, {Type: banexg.FeeOther, Basis: banexg.FeeBasisOrder, Rate: 1}}},
		MarginSpec: &banexg.MarginSpec{InitLongAmt: 2800, InitShortAmt: 3100, Currency: "CNY"}}
	m.Limits.Amount.Min = 1
	spot := &banexg.Market{Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", Type: "spot", Spot: true, Active: true,
		Taker: 0.001, Maker: 0.001, Precision: tickPrec(1e-5, 0.01)}
	spot.Limits.Amount.Min, spot.Limits.Cost.Min = 1e-5, 5
	linear := &banexg.Market{Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT", Type: "linear",
		Swap: true, Contract: true, Linear: true, Active: true, ContractSize: 1, Taker: 0.0005, Maker: 0.0002, Product: "BTC",
		Precision: tickPrec(0.001, 0.1),
		Rules:     &banexg.TradeRules{SellLockDays: banexg.Days(0), ShortSell: banexg.TriYes, PriceLimit: banexg.TriNo}}
	linear.Limits.Amount.Min, linear.Limits.Amount.Max, linear.Limits.Cost.Min = 0.001, 1000, 100
	inverse := &banexg.Market{Symbol: "BTC/USD:BTC", Base: "BTC", Quote: "USD", Settle: "BTC", Type: "inverse",
		Swap: true, Contract: true, Inverse: true, Active: true, ContractSize: 100, Taker: 0.0005, Maker: 0.0001,
		Precision: tickPrec(1, 0.1)}
	inverse.Limits.Amount.Min = 1
	res := map[string]*banexg.Market{"hk": hk, "us": us, "cn": cn, "star": star, "etf": etf, "rb": rb, "m": m, "spot": spot,
		"linear": linear, "inverse": inverse}
	for _, market := range res {
		banexg.ApplyExchangeRules(market)
	}
	return res
}

func TestRuleSpecMapsMarketFacts(t *testing.T) {
	fx := ruleSpecFixtures()
	yes, no := rule.Yes, rule.No
	cases := []struct {
		name, venue string
		want        rule.Spec
	}{
		{"spot", "binance", rule.Spec{Symbol: "BTC/USDT", Scope: "binance", Asset: "crypto", Kind: rule.KindSpot,
			Base: "BTC", Quote: "USDT", QtyStep: 1e-5, Tick: 0.01, MinQty: 1e-5, MinNotional: 5, Maker: 0.001, Taker: 0.001, RatesKnown: true}},
		{"linear", "binance", rule.Spec{Symbol: "BTC/USDT:USDT", Scope: "binance", Asset: "crypto", Kind: rule.KindPerp, Product: "BTC",
			Base: "BTC", Quote: "USDT", Settle: "USDT", Multiplier: 1, QtyStep: 0.001, Tick: 0.1, MinQty: 0.001,
			MaxQty: 1000, MinNotional: 100, Maker: 0.0002, Taker: 0.0005, RatesKnown: true,
			SellLock: rule.CountOf(0), ShortSell: yes, PriceLimit: no}},
		{"inverse", "binance", rule.Spec{Symbol: "BTC/USD:BTC", Scope: "binance", Asset: "crypto", Kind: rule.KindPerp,
			Base: "BTC", Quote: "USD", Settle: "BTC", Inverse: true, Multiplier: 100, QtyStep: 1, Tick: 0.1, MinQty: 1,
			Maker: 0.0001, Taker: 0.0005, RatesKnown: true}},
		// Fractional US stock: the amount step is finer than the one-share lot, so it is passed on. The zero
		// rates are known, the margin figures are carried whatever the account type turns out to be.
		{"us", "alpaca", rule.Spec{Symbol: "AAPL.US", Scope: "XNAS", Asset: "stock", Kind: rule.KindSpot, Base: "AAPL",
			Quote: "USD", Settle: "USD", Lot: 1, QtyStep: 1e-9, Fractional: true, Tick: 0.01, MinQty: 1e-9,
			MinNotional: 1, MarginRate: 0.3, RatesKnown: true, OddLot: "any", SellLock: rule.CountOf(0), PriceLimit: no,
			CashDays: rule.CountOf(1), Margin: rule.SpecMargin{MaintLong: 0.3, MaintShort: 0.4, Source: rule.SourceVenue}}},
		// HK and A-shares: the amount step is one share, the board lot is Lot and the minimum and step of buys.
		{"hk", "longbridge", rule.Spec{Symbol: "0700.HK", Scope: "XHKG", Asset: "stock", Kind: rule.KindSpot, Base: "0700",
			Quote: "HKD", Settle: "HKD", Lot: 100, QtyStep: 1, Tick: 0.001, MinQty: 100, MinBuyQty: 100, BuyQtyStep: 100,
			SellLock: rule.CountOf(0), PriceLimit: no, CashDays: rule.CountOf(2), StampDuty: yes,
			Ticks: []rule.TickBand{{Upto: 0.25, Tick: 0.001}, {Upto: 0.5, Tick: 0.005}, {Upto: 10, Tick: 0.01},
				{Upto: 20, Tick: 0.02}, {Upto: 100, Tick: 0.05}, {Upto: 200, Tick: 0.1}, {Upto: 500, Tick: 0.2},
				{Upto: 1000, Tick: 0.5}, {Upto: 2000, Tick: 1}, {Upto: 5000, Tick: 2}, {Tick: 5}}}},
		{"cn", "tushare", rule.Spec{Symbol: "600519.SH", Scope: "XSHG", Asset: "stock", Kind: rule.KindSpot,
			Base: "600519", Quote: "CNY", Settle: "CNY", Lot: 100, QtyStep: 1, Tick: 0.01, MinQty: 100, Status: rule.StatusRisk,
			MinBuyQty: 100, BuyQtyStep: 100, OddLot: "close_all", SellLock: rule.CountOf(1), ShortSell: no, PriceLimit: yes,
			LimitUpPct: 0.1, LimitDownPct: 0.1, CashDays: rule.CountOf(1), StampDuty: yes, TransferFee: yes}},
		{"star", "tushare", rule.Spec{Symbol: "688981.SH", Scope: "XSHG", Asset: "stock", Kind: rule.KindSpot,
			Base: "688981", Quote: "CNY", Settle: "CNY", Lot: 1, QtyStep: 1, Tick: 0.01, MinQty: 200,
			MinBuyQty: 200, BuyQtyStep: 1, OddLot: "close_all", SellLock: rule.CountOf(1), ShortSell: no, PriceLimit: yes,
			LimitUpPct: 0.2, LimitDownPct: 0.2, CashDays: rule.CountOf(1), StampDuty: yes, TransferFee: yes}},
		// The T+N and the band of a fund depend on its category: they stay unknown.
		{"etf", "tushare", rule.Spec{Symbol: "510300.SH", Scope: "XSHG", Asset: "etf", Kind: rule.KindSpot,
			Base: "510300", Quote: "CNY", Settle: "CNY", Lot: 100, QtyStep: 1, Tick: 0.001,
			MinBuyQty: 100, BuyQtyStep: 100, OddLot: "close_all", ShortSell: no, PriceLimit: yes, StampDuty: no, TransferFee: no}},
		// The scope is the MIC, the product root is the exchange's spelling, quote and settle are the venue's, and
		// the close mode is the exchange's.
		{"rb", "china", rule.Spec{Symbol: "rb2601", Scope: "XSGE", Asset: "future", Kind: rule.KindFuture, Product: "rb",
			Base: "rb2601", Quote: "CNY", Settle: "CNY", Multiplier: 10, QtyStep: 1, Tick: 1, MinQty: 1, MarginRate: 0.13, MaxLeverage: 100.0 / 13,
			SellLock: rule.CountOf(0), ShortSell: yes, PriceLimit: yes, LimitUpPct: 0.07, LimitDownPct: 0.07, Cover: "close_today",
			CashDays: rule.CountOf(0), Delivery: "physical",
			Fees:      []rule.SpecFee{{Type: rule.FeeCommission, Basis: "notional", Rate: 0.0001, CloseToday: rule.RateOf(0)}},
			FeeSource: rule.SourceVenue, FeeCurrency: "CNY",
			Margin: rule.SpecMargin{InitLong: 0.13, InitShort: 0.13, Currency: "CNY", Source: rule.SourceVenue}}},
		// Product falls back to Underlying; DCE takes one close flag and its delivery type is not recorded.
		{"m", "tqsdk", rule.Spec{Symbol: "m2605", Scope: "XDCE", Asset: "future", Kind: rule.KindFuture, Product: "m",
			Base: "m2605", Quote: "CNY", Settle: "CNY", Multiplier: 10, QtyStep: 1, Tick: 1, MinQty: 1,
			SellLock: rule.CountOf(0), ShortSell: yes, PriceLimit: yes, Cover: "close", CashDays: rule.CountOf(0),
			Fees:      []rule.SpecFee{{Type: rule.FeeExchange, Basis: "contract", Rate: 1.5}, {Type: rule.FeeOther, Basis: "flat", Rate: 1}},
			FeeSource: rule.SourceExchange, FeeCurrency: "CNY",
			Margin: rule.SpecMargin{InitLongAmt: 2800, InitShortAmt: 3100, Currency: "CNY"}}},
	}
	for _, tc := range cases {
		got, err := RuleSpec(tc.venue, fx[tc.name])
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s:\n got  %+v\n want %+v", tc.name, got, tc.want)
		}
	}
}

func TestRuleScope(t *testing.T) {
	for _, c := range []struct {
		exgReal, want string
	}{{"XSGE", "XSGE"}, {"CCFX", "CCFX"}, {"XKOS", "XKOS"}, {"XNAS", "XNAS"}, {"", "venue"},
		{"SHFE", "XSGE"},             // a code banexg knows is still read as its MIC
		{"some-otc-pool", "venue"}} { // ExgReal is a MIC by contract: anything else names no listing exchange
		if got := RuleScope("venue", &banexg.Market{Symbol: "X", ExgReal: c.exgReal}); got != c.want {
			t.Errorf("RuleScope(%q) = %q, want %q", c.exgReal, got, c.want)
		}
	}
	if RuleScope("venue", nil) != "venue" {
		t.Error("nil market")
	}
	// Modes banexg may add later are unknown, not an error.
	m := &banexg.Market{Symbol: "X", Rules: &banexg.TradeRules{OddLot: "new_mode", CloseMode: "new_mode", Delivery: "new_mode"}}
	if spec, err := RuleSpec("venue", m); err != nil || spec.OddLot != "" || spec.Cover != "" || spec.Delivery != "" {
		t.Errorf("unknown modes: %+v err=%v", spec, err)
	}
}

func TestRuleSpecKindStatusAndPrecisionModes(t *testing.T) {
	m := &banexg.Market{Symbol: "X", Active: true, Contract: true,
		Precision: &banexg.Precision{Amount: 3, Price: 2, ModeAmount: banexg.PrecModeDecimalPlace, ModePrice: banexg.PrecModeDecimalPlace}}
	spec, err := RuleSpec("venue", m)
	if err != nil || spec.Kind != rule.KindPerp || spec.QtyStep != 0.001 || spec.Tick != 0.01 || spec.Scope != "venue" {
		t.Fatalf("contract without expiry, decimal places: %+v err=%v", spec, err)
	}
	m.Expiry, m.Underlying = 1, "ES"
	m.Precision = &banexg.Precision{Amount: 5, Price: 5, ModeAmount: banexg.PrecModeSignifDigits, ModePrice: banexg.PrecModeSignifDigits}
	if spec, _ = RuleSpec("venue", m); spec.Kind != rule.KindFuture || spec.Product != "ES" || spec.QtyStep != 0 || spec.Tick != 0 {
		t.Fatalf("dated contract, significant digits: %+v", spec)
	}
	m.Option, m.Precision = true, &banexg.Precision{} // unset precision is unknown, not a step of 1
	if spec, _ = RuleSpec("venue", m); spec.Kind != rule.KindOption || spec.QtyStep != 0 || spec.Tick != 0 {
		t.Fatalf("option, unset precision: %+v", spec)
	}
	m.Active = false
	if spec, _ = RuleSpec("venue", m); spec.Status != rule.StatusSuspended {
		t.Fatalf("inactive market without a status must be suspended: %+v", spec)
	}
	m.Status = banexg.StatusDelisting
	if spec, _ = RuleSpec("venue", m); spec.Status != rule.StatusDelisting {
		t.Fatalf("explicit status must win: %+v", spec)
	}
	if _, err := RuleSpec("", &banexg.Market{Symbol: "X"}); err == nil {
		t.Fatal("a market without exchange and venue id has no scope")
	}
	if _, err := RuleSpec("venue", nil); err == nil {
		t.Fatal("nil market accepted")
	}
}

// The specs must be usable as they are: each resolves against the embedded profile of its market.
func TestRuleSpecResolvesAgainstEmbeddedProfiles(t *testing.T) {
	resolver, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	fx := ruleSpecFixtures()
	resolve := func(profile, venue, name string) *rule.RuleSet {
		t.Helper()
		spec, err := RuleSpec(venue, fx[name])
		if err != nil {
			t.Fatal(err)
		}
		rs, err := resolver.Resolve(profile, &spec)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return rs
	}

	hk := resolve("hk_stock", "longbridge", "hk")
	if hk.TickAt(0.3) != 0.005 || hk.TickAt(350) != 0.2 || hk.TickAt(6000) != 5 {
		t.Fatalf("HK tick ladder from the market was not applied: %v %v %v", hk.TickAt(0.3), hk.TickAt(350), hk.TickAt(6000))
	}
	if q, why := hk.RoundQty(true, 250, 0); q != 200 || why != rule.OK {
		t.Fatalf("HK opening quantity = %v (%v), want the 100-share board lot", q, why)
	}
	cn := resolve("cn_stock", "tushare", "cn")
	if q, _ := cn.RoundQty(true, 250, 0); q != 200 {
		t.Fatalf("A-share opening quantity = %v, want 200", q)
	}
	// Selling the whole position may include its odd lot: the amount step is one share, only buys need whole lots.
	if q, why := cn.RoundQty(false, 150, 150); q != 150 || why != rule.OK {
		t.Fatalf("A-share closing all 150 shares = %v (%v)", q, why)
	}
	if band := cn.Tradability(); band.LimitUpPct != 0.1 || cn.SellLockDays() != 1 {
		t.Fatalf("A-share tradability = %+v", band)
	}
	// STAR board: minimum 200 shares, then single shares.
	star := resolve("cn_stock", "tushare", "star")
	if q, why := star.RoundQty(true, 257, 0); q != 257 || why != rule.OK {
		t.Fatalf("STAR opening quantity = %v (%v), want 257", q, why)
	}
	if q, why := star.RoundQty(true, 150, 0); q != 0 || why != rule.BelowMinQty {
		t.Fatalf("STAR opening quantity below 200 = %v (%v)", q, why)
	}
	// The exemption of the fund is reported by the exchange rules; no stamp duty and no transfer fee.
	etf := resolve("cn_stock", "tushare", "etf")
	if res := etf.Fee(rule.Fill{Side: rule.Sell, Price: 4, Qty: 10000}, nil); res.N != 1 || res.Items[0].Name != "commission" {
		t.Fatalf("ETF fee items = %+v", res.List())
	}
	us := resolve("us_stock", "alpaca", "us")
	// A quantity already on the 1e-9 share grid is kept exactly.
	if q, _ := us.RoundQty(true, 1.2345, 0); q != 1.2345 {
		t.Fatalf("fractional US quantity = %v", q)
	}
	// The broker vouches for its zero rates: no commission instead of the profile's default, the market's
	// regulatory fees stay.
	if res := us.Fee(rule.Fill{Side: rule.Sell, Price: 150, Qty: 100}, nil); res.ByType(rule.FeeCommission) != 0 || res.ByType(rule.FeeRegulatory) <= 0 {
		t.Fatalf("commission-free broker: %+v", res.List())
	}
	rb := resolve("cn_future", "china", "rb")
	if rb.Multiplier() != 10 || rb.Notional(3000, 2) != 60000 || rb.Margin().Rate != 0.13 || rb.Position().Cover != "close_today" {
		t.Fatalf("China future: multiplier=%v notional=%v margin=%+v cover=%q", rb.Multiplier(), rb.Notional(3000, 2), rb.Margin(), rb.Position().Cover)
	}
	// The venue's fee table replaces the profile commission: 0.01% of value, closing today's position is free.
	open := rb.Fee(rule.Fill{Side: rule.Buy, Offset: rule.OffsetOpen, Price: 3000, Qty: 2}, nil)
	today := rb.Fee(rule.Fill{Side: rule.Sell, Offset: rule.OffsetCloseToday, Price: 3000, Qty: 2}, nil)
	if open.Total != 6 || open.Currency != "CNY" || today.Total != 0 {
		t.Fatalf("China future fees: open=%+v close today=%+v", open, today)
	}
	legs, n, _ := rb.SplitClose(3, 2, 5)
	if n != 1 || legs[0].Send != rule.OffsetCloseYesterday {
		t.Fatalf("close_today exchange: legs=%+v", legs[:n])
	}
	// Margin per lot, long and short; one close flag whose bucket is not known; the exchange fee is added to the
	// profile's broker commission (the source is the exchange) and the per-order item is charged once.
	m := resolve("cn_future", "tqsdk", "m")
	if m.InitMargin(rule.Buy, 3000, 2, 0) != 5600 || m.InitMargin(rule.Sell, 3000, 2, 0) != 6200 {
		t.Fatalf("margin per lot: long=%v short=%v", m.InitMargin(rule.Buy, 3000, 2, 0), m.InitMargin(rule.Sell, 3000, 2, 0))
	}
	if legs, n, _ = m.SplitClose(3, 2, 5); n != 1 || legs[0] != (rule.CloseLeg{Offset: rule.OffsetClose, Send: rule.OffsetClose, Qty: 3}) || m.CoverKnown() {
		t.Fatalf("plain close flag: legs=%+v", legs[:n])
	}
	fee := m.Fee(rule.Fill{Side: rule.Buy, Offset: rule.OffsetOpen, Price: 3000, Qty: 2}, nil)
	if fee.N != 3 || fee.ByType(rule.FeeCommission) != 6 || fee.ByType(rule.FeeExchange) != 3 || fee.ByType(rule.FeeOther) != 1 {
		t.Fatalf("exchange fee on top of the broker commission: %+v", fee.List())
	}
	linear := resolve("crypto", "binance", "linear")
	if q, _ := linear.RoundQty(true, 0.0129, 0); q != 0.012 {
		t.Fatalf("linear quantity = %v", q)
	}
	inverse := resolve("crypto", "binance", "inverse")
	if !inverse.Inverse() || inverse.Notional(50000, 10) != 10*100/50000.0 {
		t.Fatalf("inverse notional = %v", inverse.Notional(50000, 10))
	}
	spot := resolve("crypto", "binance", "spot")
	if why := spot.CheckNotional(100, 0.01); why != rule.BelowMinNotional {
		t.Fatalf("spot min notional from the market was not applied: %v", why)
	}
}

// Option and bond facts the venue documents become rule facts; what it leaves out stays unknown.
func TestRuleSpecOptionAndBondFacts(t *testing.T) {
	opt := &banexg.Market{Symbol: "AAPL260116C00200000", Base: "AAPL", Quote: "USD", Settle: "USD", ExgReal: "XNAS", Type: "option",
		Asset: banexg.AssetStock, Option: true, Contract: true, Active: true, ContractSize: 100, Strike: 200, OptionType: banexg.OptionCall,
		Expiry: 1768521600000, Underlying: "AAPL", Exercise: banexg.ExerciseAmerican, Precision: tickPrec(1, 0.01),
		Rules: &banexg.TradeRules{Delivery: banexg.DeliveryPhysical}}
	spec, err := RuleSpec("alpaca", opt)
	if err != nil {
		t.Fatal(err)
	}
	if spec.Kind != rule.KindOption || spec.Exercise != "american" || spec.Delivery != "physical" || spec.Underlying != "AAPL" || spec.Multiplier != 100 {
		t.Errorf("option spec: %+v", spec)
	}
	opt.Exercise, opt.Rules = "", nil
	if spec, _ = RuleSpec("alpaca", opt); spec.Exercise != "" || spec.Delivery != "" {
		t.Errorf("a venue that does not say leaves exercise style and delivery unknown: %+v", spec)
	}

	bond := func(b *banexg.BondInfo) rule.Spec {
		m := &banexg.Market{Symbol: "US912810UX42", Base: "912810UX4", Quote: "USD", Settle: "USD", Type: "spot", Asset: banexg.AssetBond,
			Spot: true, Active: true, Precision: tickPrec(1, 0.001), Bond: b}
		s, err := RuleSpec("ust", m)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	face := bond(&banexg.BondInfo{FaceValue: 1000, QtyUnit: banexg.BondQtyFace, QuoteMode: banexg.BondQuoteClean})
	if face.QtyUnit != "face" || face.Multiplier != 0.01 || face.Accrued != rule.Yes {
		t.Errorf("face-quantity clean bond: %+v", face)
	}
	count := bond(&banexg.BondInfo{FaceValue: 1000, QtyUnit: banexg.BondQtyBonds, QuoteMode: banexg.BondQuoteDirty})
	if count.QtyUnit != "bonds" || count.Multiplier != 10 || count.Accrued != rule.No {
		t.Errorf("bond-count dirty bond: a bond of 1000 face at price per 100 is worth 10 per price point: %+v", count)
	}
	unknown := bond(&banexg.BondInfo{FaceValue: 1000})
	if unknown.QtyUnit != "" || unknown.Multiplier != 0 || unknown.Accrued != rule.Unknown {
		t.Errorf("undocumented conventions stay unknown: %+v", unknown)
	}
}
