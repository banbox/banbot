package orm

import (
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/exg/rulemap"
	"github.com/banbox/banbot/rule"
	"github.com/banbox/banbot/rule/profile"
	"github.com/banbox/banexg"
	"reflect"
	"strings"
	"testing"
	"time"
)

func insTickPrec(amount, price float64) *banexg.Precision {
	return &banexg.Precision{Amount: amount, Price: price, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize}
}

// insFixture is a market as a banexg adapter reports it, the venue that reports it and what the master must
// derive from it.
type insFixture struct {
	name    string
	venue   string
	info    *banexg.ExgInfo
	market  *banexg.Market
	scope   string
	asset   string
	kind    string
	legacy  string // exgmarket.MarketTypeOf
	profile string // DefaultRuleProfile
}

// instrumentFixtures has one market of every asset class the master stores. The field values are the ones the
// banexg adapters fill in (see exg/rulespec_test.go); published exchange rules are merged the way banexg does on
// loading markets.
func instrumentFixtures() []insFixture {
	crypto := &banexg.ExgInfo{ID: "binance", FullDay: true}
	spot := &banexg.Market{Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", Type: banexg.MarketSpot, Spot: true, Active: true,
		Taker: 0.001, Maker: 0.001, Precision: insTickPrec(1e-5, 0.01)}
	spot.Limits.Amount.Min, spot.Limits.Cost.Min = 1e-5, 5
	linear := &banexg.Market{Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT", Type: banexg.MarketLinear,
		Swap: true, Contract: true, Linear: true, Active: true, ContractSize: 1, Taker: 0.0005, Maker: 0.0002, Product: "BTC",
		Created: 1567965300000, Precision: insTickPrec(0.001, 0.1),
		Rules: &banexg.TradeRules{SellLockDays: banexg.Days(0), ShortSell: banexg.TriYes, PriceLimit: banexg.TriNo}}
	linear.Limits.Amount.Min, linear.Limits.Amount.Max, linear.Limits.Cost.Min, linear.Limits.Leverage.Max = 0.001, 1000, 100, 125
	inverse := &banexg.Market{Symbol: "BTC/USD:BTC", Base: "BTC", Quote: "USD", Settle: "BTC", Type: banexg.MarketInverse,
		Swap: true, Contract: true, Inverse: true, Active: true, ContractSize: 100, Taker: 0.0005, Maker: 0.0001,
		Precision: insTickPrec(1, 0.1)}
	inverse.Limits.Amount.Min = 1

	// A dated future with per-contract fees, a margin table and the exchange's close mode.
	closeToday, closeRate, makerRate := 0.0, 3.0, 1.0
	future := &banexg.Market{Symbol: "rb2601", Base: "rb2601", Quote: "CNY", Settle: "CNY", ExgReal: "XSGE", Type: banexg.MarketLinear,
		Asset: banexg.AssetFuture, Future: true, Contract: true, Linear: true, Active: true, ContractSize: 10, Underlying: "rb",
		Product: "rb", MarginRate: 0.13, Expiry: 1768460400000, Created: 1736900000000, TimeZone: "Asia/Shanghai",
		Precision: insTickPrec(1, 1), Futures: &banexg.FutureSpec{DeliveryMonth: 202601},
		Rules: &banexg.TradeRules{PriceLimit: banexg.TriYes, LimitUpPct: 0.07, LimitDownPct: 0.07,
			CloseMode: banexg.CloseModeTodayFlag, Delivery: banexg.DeliveryPhysical},
		FeeSpec: &banexg.FeeSpec{Currency: "CNY", Source: banexg.FeeSourceExchange, Items: []banexg.FeeItem{
			{Type: banexg.FeeExchange, Basis: banexg.FeeBasisContract, Rate: 3, Close: &closeRate, CloseToday: &closeToday, Maker: &makerRate},
			{Type: banexg.FeeCommission, Basis: banexg.FeeBasisNotional, Rate: 0.0001, Min: 1, Max: 500},
			{Type: banexg.FeeOther, Basis: banexg.FeeBasisOrder, Side: "sell", Rate: 1, Currency: "CNY"}}},
		MarginSpec: &banexg.MarginSpec{InitLong: 0.13, InitShort: 0.14, MaintLong: 0.1, MaintShort: 0.11,
			InitLongAmt: 4200, InitShortAmt: 4500, MaintLongAmt: 3300, MaintShortAmt: 3600, Currency: "CNY", Source: banexg.MarginSourceVenue}}
	future.Limits.Amount.Min, future.Limits.Leverage.Max = 1, 100.0/13

	// An A-share: board lot, T+1, price limit, stamp duty and a tick ladder.
	stock := &banexg.Market{Symbol: "600519.SH", Base: "600519", Quote: "CNY", Settle: "CNY", ExgReal: "XSHG", Type: banexg.MarketSpot,
		Asset: banexg.AssetStock, Spot: true, Active: true, Status: banexg.StatusRisk, TimeZone: "Asia/Shanghai",
		Precision: insTickPrec(1, 0.01), Stock: &banexg.StockSpec{LotSize: 100, Board: banexg.BoardMain},
		Ticks: []banexg.PriceTick{{Upto: 10, Tick: 0.01}, {Upto: 100, Tick: 0.05}, {Tick: 0.1}},
		Rules: &banexg.TradeRules{SellLockDays: banexg.Days(1), ShortSell: banexg.TriNo, PriceLimit: banexg.TriYes,
			LimitUpPct: 0.1, LimitDownPct: 0.1, OddLot: banexg.OddLotCloseAll, MinBuyQty: 100, BuyQtyStep: 100,
			SettleDays: banexg.Days(1), StampDuty: banexg.TriYes, TransferFee: banexg.TriYes}}
	stock.Limits.Amount.Min = 100
	etf := &banexg.Market{Symbol: "510300.SH", Base: "510300", Quote: "CNY", Settle: "CNY", ExgReal: "XSHG", Type: banexg.MarketSpot,
		Asset: banexg.AssetETF, Spot: true, Active: true, Precision: insTickPrec(1, 0.001), Stock: &banexg.StockSpec{LotSize: 100}}
	// A fractional US share at a commission-free broker: the zero rates are vouched for.
	us := &banexg.Market{Symbol: "AAPL.US", Base: "AAPL", Quote: "USD", Settle: "USD", ExgReal: "XNAS", Type: banexg.MarketSpot,
		Asset: banexg.AssetStock, Spot: true, Active: true, Precision: insTickPrec(1e-9, 0.01), MarginRate: 0.3,
		Stock:      &banexg.StockSpec{LotSize: 1, Fractional: true},
		FeeSpec:    &banexg.FeeSpec{RatesKnown: true, Currency: "USD", Source: banexg.FeeSourceVenue},
		MarginSpec: &banexg.MarginSpec{MaintLong: 0.3, MaintShort: 0.4, Source: banexg.MarginSourceVenue}}
	us.Limits.Amount.Min, us.Limits.Cost.Min = 1e-9, 1

	// OTC instruments have no listing exchange: the scope is the venue.
	forex := &banexg.Market{Symbol: "EUR/USD", Base: "EUR", Quote: "USD", Settle: "USD", Type: banexg.MarketSpot,
		Asset: banexg.AssetForex, Spot: true, Margin: true, Active: true, ContractSize: 100000, MarginRate: 0.0333,
		Precision: insTickPrec(0.01, 0.00001)}
	forex.Limits.Amount.Min, forex.Limits.Leverage.Max = 0.01, 30
	cfd := &banexg.Market{Symbol: "XAU/USD", Base: "XAU", Quote: "USD", Settle: "USD", Type: banexg.MarketSpot,
		Asset: banexg.AssetCFD, Spot: true, Margin: true, Active: true, ContractSize: 100, MarginRate: 0.05,
		Precision: insTickPrec(0.01, 0.01)}
	bond := &banexg.Market{Symbol: "019547.SH", Base: "019547", Quote: "CNY", Settle: "CNY", ExgReal: "XSHG", Type: banexg.MarketSpot,
		Asset: banexg.AssetBond, Spot: true, Active: true, ContractSize: 100, Precision: insTickPrec(10, 0.001)}
	bond.Limits.Amount.Min = 10
	option := &banexg.Market{Symbol: "BTC/USDT:USDT-260327-100000-C", Base: "BTC", Quote: "USDT", Settle: "USDT",
		Type: banexg.MarketOption, Option: true, Contract: true, Linear: true, Active: true, ContractSize: 0.01,
		Expiry: 1774598400000, Strike: 100000, OptionType: "call", Underlying: "BTC/USDT:USDT", Product: "BTC",
		Taker: 0.0003, Maker: 0.0003, Precision: insTickPrec(0.01, 5)}
	option.Limits.Amount.Min = 0.01
	// An index is priced, never traded; it follows the calendar of another exchange.
	index := &banexg.Market{Symbol: "000300.SH", Base: "000300", Quote: "CNY", ExgReal: "XSHG", Calendar: "XSHG",
		Type: banexg.MarketSpot, Asset: banexg.AssetIndex, Spot: true, Active: false, Status: banexg.StatusCloseOnly,
		Precision: insTickPrec(1, 0.0001)}

	fixtures := []insFixture{
		{"crypto spot", "binance", crypto, spot, "binance", "crypto", KindSpot, banexg.MarketSpot, "crypto"},
		{"crypto linear perp", "binance", crypto, linear, "binance", "crypto", KindPerp, banexg.MarketLinear, "crypto"},
		{"crypto inverse perp", "binance", crypto, inverse, "binance", "crypto", KindPerp, banexg.MarketInverse, "crypto"},
		{"dated future", "china", &banexg.ExgInfo{ID: "china"}, future, "XSGE", "future", KindFuture, banexg.MarketLinear, "cn_future"},
		{"a-share", "tushare", &banexg.ExgInfo{ID: "tushare"}, stock, "XSHG", "stock", KindSpot, banexg.MarketSpot, "cn_stock"},
		{"etf", "tushare", &banexg.ExgInfo{ID: "tushare"}, etf, "XSHG", "etf", KindSpot, banexg.MarketSpot, "cn_stock"},
		{"us stock", "alpaca", &banexg.ExgInfo{ID: "alpaca"}, us, "XNAS", "stock", KindSpot, banexg.MarketSpot, "us_stock"},
		{"forex", "oanda", &banexg.ExgInfo{ID: "oanda"}, forex, "oanda", "forex", KindSpot, banexg.MarketSpot, "forex"},
		{"cfd", "oanda", &banexg.ExgInfo{ID: "oanda"}, cfd, "oanda", "cfd", KindSpot, banexg.MarketSpot, "forex"},
		{"bond", "tushare", &banexg.ExgInfo{ID: "tushare"}, bond, "XSHG", "bond", KindSpot, banexg.MarketSpot, "bond"},
		{"option", "binance", crypto, option, "binance", "crypto", KindOption, banexg.MarketOption, "crypto"},
		{"index", "tushare", &banexg.ExgInfo{ID: "tushare"}, index, "XSHG", "index", KindSpot, banexg.MarketSpot, "cn_stock"},
	}
	for _, fx := range fixtures {
		banexg.ApplyExchangeRules(fx.market)
	}
	return fixtures
}

// storedInstrument sends an instrument through the persistence encoding of a backend: instrumentArgs is what
// an INSERT binds, the row a SELECT returns is the same values (ts as UTC microseconds), scanInstrument reads it.
func storedInstrument(t *testing.T, ins *Instrument, quest bool) *Instrument {
	t.Helper()
	var ts any = ins.Ver
	if quest {
		ts = time.UnixMicro(ins.Ver).UTC()
	}
	args, err := instrumentArgs(ins, ts)
	if err != nil {
		t.Fatal(err)
	}
	if len(args) != 36 || len(strings.Split(instrumentColumns, ",")) != 36 || strings.Count(instrumentParams, "$") != 36 {
		t.Fatalf("instrument columns, parameters and arguments disagree: %d args", len(args))
	}
	got, err := scanInstrument(fakeRow{vals: args})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// Every fact of rule.Spec survives persistence: for each asset class, the spec rebuilt from a stored row equals
// rulemap.RuleSpec of the market the row was built from, on both backends, and resolves to the same rules.
func TestInstrumentSpecRoundTripsThroughPersistence(t *testing.T) {
	resolver, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	catalog := NewCatalog()
	for i, fx := range instrumentFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			want, err := rulemap.RuleSpec(fx.venue, fx.market)
			if err != nil {
				t.Fatal(err)
			}
			ins, err := NewInstrument(fx.venue, fx.info, fx.market)
			if err != nil {
				t.Fatal(err)
			}
			if ins.ID != 0 || ins.Ver != 0 {
				t.Fatalf("a new instrument has neither sid nor version: %+v", ins)
			}
			if ins.Scope != fx.scope || ins.Asset != fx.asset || ins.Kind != fx.kind || exgmarket.MarketTypeOf(ins.Kind, ins.Inverse) != fx.legacy ||
				ins.Inverse != fx.market.Inverse || ins.IsContract() != fx.market.Contract {
				t.Fatalf("identity = scope %s asset %s kind %s inverse %v legacy %s", ins.Scope, ins.Asset, ins.Kind, ins.Inverse, exgmarket.MarketTypeOf(ins.Kind, ins.Inverse))
			}
			if ins.Base != fx.market.Base || ins.Quote != fx.market.Quote || ins.Settle != fx.market.Settle {
				t.Fatalf("currencies = %s/%s/%s, want the market's", ins.Base, ins.Quote, ins.Settle)
			}
			if ins.ListMs != fx.market.Created || ins.Expiry != fx.market.Expiry || ins.DelistMs != fx.market.Expiry ||
				ins.Strike != fx.market.Strike || ins.OptType != fx.market.OptionType {
				t.Fatalf("listing facts = %+v", ins)
			}
			if ins.CalendarID == "" || ins.TZ == "" {
				t.Fatalf("calendar reference missing: id=%q tz=%q", ins.CalendarID, ins.TZ)
			}
			// the fallback knows only the asset classes with one profile everywhere; a stock or future takes the
			// profile of its market (here the fixture's), whatever currency it is priced in
			wantDefault := defaultRuleProfileAssets[ins.Asset]
			if ins.Asset == "" {
				wantDefault = "crypto"
			}
			if got := DefaultRuleProfile(ins); got != wantDefault || (wantDefault != "" && got != fx.profile) {
				t.Fatalf("DefaultRuleProfile = %q, want %q (fixture profile %q)", got, wantDefault, fx.profile)
			}
			ins.ID, ins.Ver = int32(i+1), 1_750_000_000_123_456+int64(i)
			for _, quest := range []bool{false, true} {
				got := storedInstrument(t, ins, quest)
				if !reflect.DeepEqual(got, ins) {
					t.Fatalf("quest=%v: stored row differs\n got  %+v\n want %+v", quest, got, ins)
				}
				spec, err := got.Spec()
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(spec, want) {
					t.Fatalf("quest=%v: spec of the stored row differs from rulemap.RuleSpec\n got  %+v\n want %+v", quest, spec, want)
				}
			}

			// the catalog resolves the stored row to the rules the market itself resolves to
			if err := catalog.CacheChecked(storedInstrument(t, ins, true)); err != nil {
				t.Fatal(err)
			}
			fromMarket, err := resolver.Resolve(fx.profile, &want)
			if err != nil {
				t.Fatalf("resolve market spec: %v", err)
			}
			catalog.SetRuleProfiles(nil, func(*Instrument) string { return fx.profile })
			fromCatalog, err := catalog.RuleSet(ins.ID)
			if err != nil {
				t.Fatalf("catalog rule set: %v", err)
			}
			if fromCatalog.Profile() != fromMarket.Profile() || !reflect.DeepEqual(fromCatalog.Spec(), fromMarket.Spec()) {
				t.Fatalf("rule set spec differs: %+v vs %+v", fromCatalog.Spec(), fromMarket.Spec())
			}
			if !reflect.DeepEqual(fromCatalog.Sizing(), fromMarket.Sizing()) || !reflect.DeepEqual(fromCatalog.Margin(), fromMarket.Margin()) ||
				!reflect.DeepEqual(fromCatalog.Tradability(), fromMarket.Tradability()) || !reflect.DeepEqual(fromCatalog.Fees(), fromMarket.Fees()) ||
				fromCatalog.Settlement() != fromMarket.Settlement() || !reflect.DeepEqual(fromCatalog.Position(), fromMarket.Position()) {
				t.Fatalf("resolved rules differ for %s", fx.name)
			}
			const price, qty = 123.4567, 7.0
			if fromCatalog.Multiplier() != fromMarket.Multiplier() || fromCatalog.Inverse() != fromMarket.Inverse() ||
				fromCatalog.TickAt(price) != fromMarket.TickAt(price) || fromCatalog.Notional(price, qty) != fromMarket.Notional(price, qty) ||
				fromCatalog.InitMargin(rule.Buy, price, qty, 3) != fromMarket.InitMargin(rule.Buy, price, qty, 3) ||
				fromCatalog.MaintMargin(rule.Sell, price, qty) != fromMarket.MaintMargin(rule.Sell, price, qty) ||
				fromCatalog.ShortAllowed() != fromMarket.ShortAllowed() || fromCatalog.SellLockDays() != fromMarket.SellLockDays() {
				t.Fatalf("observable rules differ for %s", fx.name)
			}
		})
	}
}

// The facts the fixtures were chosen for really are in the stored columns (a round trip of zero values would
// prove nothing).
func TestInstrumentPersistsRuleFactsOfEachAssetClass(t *testing.T) {
	byName := make(map[string]*Instrument)
	for _, fx := range instrumentFixtures() {
		ins, err := NewInstrument(fx.venue, fx.info, fx.market)
		if err != nil {
			t.Fatalf("%s: %v", fx.name, err)
		}
		ins.ID, ins.Ver = 1, 1
		byName[fx.name] = storedInstrument(t, ins, false)
	}
	fut := byName["dated future"]
	if fut.Product != "rb" || fut.Multiplier != 10 || fut.MarginRate != 0.13 || fut.MaxLeverage != 100.0/13 || fut.Expiry != 1768460400000 ||
		fut.Rules.Cover != "close_today" || fut.Rules.Delivery != "physical" || fut.Rules.LimitUpPct != 0.07 || fut.Rules.PriceLimit != rule.Yes {
		t.Fatalf("future facts = %+v", fut)
	}
	wantFees := []rule.SpecFee{
		{Type: rule.FeeExchange, Basis: "contract", Rate: 3, Close: rule.RateOf(3), CloseToday: rule.RateOf(0), Maker: rule.RateOf(1)},
		{Type: rule.FeeCommission, Basis: "notional", Rate: 0.0001, Min: 1, Max: 500},
		{Type: rule.FeeOther, Basis: "flat", Side: "sell", Rate: 1, Currency: "CNY"},
	}
	if !reflect.DeepEqual(fut.Fees.Items, wantFees) || fut.Fees.Source != rule.SourceExchange || fut.Fees.Currency != "CNY" {
		t.Fatalf("future fees = %+v", fut.Fees)
	}
	if want := (rule.SpecMargin{InitLong: 0.13, InitShort: 0.14, MaintLong: 0.1, MaintShort: 0.11, InitLongAmt: 4200,
		InitShortAmt: 4500, MaintLongAmt: 3300, MaintShortAmt: 3600, Currency: "CNY", Source: rule.SourceVenue}); fut.Margin != want {
		t.Fatalf("future margin = %+v", fut.Margin)
	}
	stock := byName["a-share"]
	if stock.Lot != 100 || stock.MinQty != 100 || stock.Tick != 0.01 || stock.Status != rule.StatusRisk ||
		stock.Rules.SellLock != rule.CountOf(1) || stock.Rules.CashDays != rule.CountOf(1) || stock.Rules.PriceLimit != rule.Yes ||
		stock.Rules.LimitUpPct != 0.1 || stock.Rules.LimitDownPct != 0.1 || stock.Rules.StampDuty != rule.Yes ||
		stock.Rules.TransferFee != rule.Yes || stock.Rules.ShortSell != rule.No || stock.Rules.OddLot != "close_all" ||
		stock.Rules.MinBuyQty != 100 || stock.Rules.BuyQtyStep != 100 || stock.Rules.QtyStep != 1 {
		t.Fatalf("a-share facts = %+v", stock)
	}
	if want := []rule.TickBand{{Upto: 10, Tick: 0.01}, {Upto: 100, Tick: 0.05}, {Tick: 0.1}}; !reflect.DeepEqual(stock.TickLadder, want) {
		t.Fatalf("tick ladder = %+v", stock.TickLadder)
	}
	if us := byName["us stock"]; !us.Fractional || us.Lot != 1 || !us.Fees.RatesKnown || us.Maker != 0 || us.Margin.MaintShort != 0.4 || us.Rules.MinNotional != 1 {
		t.Fatalf("us stock facts = %+v", us)
	}
	if inv := byName["crypto inverse perp"]; !inv.Inverse || inv.Settle != "BTC" || inv.Multiplier != 100 || inv.Maker != 0.0001 || !inv.Fees.RatesKnown {
		t.Fatalf("inverse facts = %+v", inv)
	}
	if lin := byName["crypto linear perp"]; lin.Rules.SellLock != rule.CountOf(0) || lin.Rules.MaxQty != 1000 || lin.MaxLeverage != 125 || lin.ListMs != 1567965300000 {
		t.Fatalf("linear facts = %+v", lin)
	}
	if opt := byName["option"]; opt.Strike != 100000 || opt.OptType != "call" || opt.Expiry != 1774598400000 || opt.Product != "BTC" {
		t.Fatalf("option facts = %+v", opt)
	}
	if idx := byName["index"]; idx.Status != banexg.StatusCloseOnly || idx.CalendarID != "XSHG" || idx.Settle != "" {
		t.Fatalf("index facts = %+v", idx)
	}
	if fx := byName["forex"]; fx.Multiplier != 100000 || fx.MaxLeverage != 30 || fx.Scope != "oanda" {
		t.Fatalf("forex facts = %+v", fx)
	}
	// empty JSON columns are stored as empty strings, not as "{}" or "null"
	args, err := instrumentArgs(byName["crypto spot"], int64(1))
	if err != nil {
		t.Fatal(err)
	}
	if args[13] != "" || args[35] != "" {
		t.Fatalf("empty tick ladder / margin columns = %q / %q, want empty", args[13], args[35])
	}
}

func TestScanInstrumentReadsNullsAsZeroValues(t *testing.T) {
	vals := make([]any, 36)
	vals[0] = int32(9)
	vals[2], vals[3] = "OLD/USDT", "binance"
	got, err := scanInstrument(fakeRow{vals: vals})
	if err != nil {
		t.Fatal(err)
	}
	want := &Instrument{ID: 9, Symbol: "OLD/USDT", Scope: "binance", Asset: banexg.AssetCrypto, Kind: KindSpot}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("row of NULLs = %+v, want %+v", got, want)
	}
	// QuestDB's NULL double is NaN
	nan := 0.0
	nan /= nan
	vals[11], vals[12] = nan, nan
	if got, err = scanInstrument(fakeRow{vals: vals}); err != nil || got.Multiplier != 0 || got.Tick != 0 {
		t.Fatalf("NaN doubles = %+v %v, want zeros", got, err)
	}
	vals[33] = "{broken"
	if _, err := scanInstrument(fakeRow{vals: vals}); err == nil || !strings.Contains(err.Error(), "sid 9 rules") {
		t.Fatalf("broken rules JSON = %v, want an error naming the column", err)
	}
}

func TestInstrumentSameFactsIgnoresIdentityAndDefaults(t *testing.T) {
	base := &Instrument{ID: 1, Ver: 10, Scope: "binance", Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", Tick: 0.01,
		TickLadder: []rule.TickBand{{Upto: 1, Tick: 0.1}}, Fees: InsFees{Items: []rule.SpecFee{{Type: rule.FeeCommission, Rate: 0.001}}}}
	same := base.Clone()
	same.ID, same.Ver, same.Asset, same.Kind = 7, 99, banexg.AssetCrypto, KindSpot
	if !base.SameFacts(same) || !same.SameFacts(base) {
		t.Fatal("sid, version and defaulted identity fields are not facts")
	}
	if sameInstrument(base, same) {
		t.Fatal("sameInstrument must compare the sid")
	}
	same.ID = base.ID
	if !sameInstrument(base, same) {
		t.Fatal("same sid and facts must be the same instrument")
	}
	if base.Asset != "" || base.Kind != "" {
		t.Fatal("SameFacts normalized its receiver")
	}
	empty := base.Clone()
	empty.TickLadder, empty.Fees.Items = nil, nil
	emptySlices := empty.Clone()
	emptySlices.TickLadder, emptySlices.Fees.Items = []rule.TickBand{}, []rule.SpecFee{}
	if !empty.SameFacts(emptySlices) {
		t.Fatal("nil and empty lists are the same fact")
	}
	for name, edit := range map[string]func(*Instrument){
		"scope":     func(s *Instrument) { s.Scope = "okx" },
		"symbol":    func(s *Instrument) { s.Symbol = "ETH/USDT" },
		"kind":      func(s *Instrument) { s.Kind = KindPerp },
		"tick":      func(s *Instrument) { s.Tick = 0.1 },
		"ladder":    func(s *Instrument) { s.TickLadder[0].Tick = 0.2 },
		"fee item":  func(s *Instrument) { s.Fees.Items[0].Rate = 0.002 },
		"rules":     func(s *Instrument) { s.Rules.SellLock = rule.CountOf(0) },
		"margin":    func(s *Instrument) { s.Margin.InitLong = 0.1 },
		"delist":    func(s *Instrument) { s.DelistMs = 5 },
		"agg rules": func(s *Instrument) { s.AggRules = `{"a":"sum"}` },
		"overrides": func(s *Instrument) { s.RuleOverrides = "x" },
		"calendar":  func(s *Instrument) { s.CalendarID = "XNAS" },
	} {
		changed := base.Clone()
		edit(changed)
		if base.SameFacts(changed) {
			t.Fatalf("%s is a persisted fact", name)
		}
	}
	if base.TickLadder[0].Tick != 0.1 || base.Fees.Items[0].Rate != 0.001 {
		t.Fatal("Clone shares its lists")
	}
	var none *Instrument
	if !none.SameFacts(nil) || none.SameFacts(base) || base.SameFacts(nil) || none.Clone() != nil {
		t.Fatal("nil handling")
	}
}

func TestInstrumentIdentityHelpers(t *testing.T) {
	for _, c := range []struct {
		ins      Instrument
		legacy   string
		contract bool
		short    string
	}{
		{Instrument{Symbol: "BTC/USDT", Kind: KindSpot, Base: "BTC", Quote: "USDT"}, banexg.MarketSpot, false, "BTC/USDT"},
		{Instrument{Symbol: "BTC/USDT:USDT", Kind: KindPerp, Base: "BTC", Quote: "USDT", Settle: "USDT"}, banexg.MarketLinear, true, "BTC/USDT.P"},
		{Instrument{Symbol: "BTC/USD:BTC", Kind: KindPerp, Inverse: true, Base: "BTC", Quote: "USD", Settle: "BTC"}, banexg.MarketInverse, true, "BTC/USD:BTC"},
		{Instrument{Symbol: "BTC/USDT:USDT-260327", Kind: KindFuture, Base: "BTC", Quote: "USDT", Settle: "USDT", Expiry: 1774598400000}, banexg.MarketLinear, true, "BTC/USDT.260327"},
		{Instrument{Symbol: "BTC-C", Kind: KindOption, Base: "BTC", Quote: "USDT", Settle: "USDT"}, banexg.MarketOption, true, "BTC-C"},
		{Instrument{Symbol: "CPI_US"}, "", false, "CPI_US"},
	} {
		if got := exgmarket.MarketTypeOf(c.ins.Kind, c.ins.Inverse); got != c.legacy {
			t.Errorf("%s: MarketTypeOf = %q, want %q", c.ins.Symbol, got, c.legacy)
		}
		if got := c.ins.IsContract(); got != c.contract {
			t.Errorf("%s: IsContract = %v", c.ins.Symbol, got)
		}
		if got := c.ins.ToShort(); got != c.short {
			t.Errorf("%s: ToShort = %q, want %q", c.ins.Symbol, got, c.short)
		}
	}
	var none *Instrument
	if none.IsContract() {
		t.Fatal("nil instrument")
	}
	ins := &Instrument{Scope: "XNAS", Symbol: "AAPL", Ver: 1_700_000_000_000_001}
	if ins.Key() != "XNAS:AAPL" || instrumentKey("XNAS", "AAPL") != ins.Key() {
		t.Fatalf("Key = %q", ins.Key())
	}
	if got := ins.VerTime(); got.UnixMicro() != ins.Ver || got.Location() != time.UTC {
		t.Fatalf("VerTime = %v", got)
	}
}

func TestInstrumentSpecCarriesRuleOverrides(t *testing.T) {
	ins := &Instrument{Scope: "binance", Symbol: "BTC/USDT", Asset: banexg.AssetCrypto, Kind: KindSpot}
	spec, err := ins.Spec()
	if err != nil || spec.Override != nil {
		t.Fatalf("spec without overrides = %+v %v", spec, err)
	}
	ins.RuleOverrides = "{not a patch"
	if _, err := ins.Spec(); err == nil || !strings.Contains(err.Error(), "binance:BTC/USDT rule_overrides") {
		t.Fatalf("broken overrides = %v, want an error naming the instrument", err)
	}
}

func TestNewInstrumentRejectsMarketsWithoutIdentity(t *testing.T) {
	if _, err := NewInstrument("binance", nil, &banexg.Market{}); err == nil {
		t.Fatal("a market without a symbol has no identity")
	}
	if _, err := NewInstrument("", nil, &banexg.Market{Symbol: "X"}); err == nil {
		t.Fatal("a market with neither a listing exchange nor a venue has no scope")
	}
	// without venue info no calendar is derived
	ins, err := NewInstrument("binance", nil, &banexg.Market{Symbol: "X/Y", Base: "X", Quote: "Y", Spot: true, Active: true})
	if err != nil || ins.CalendarID != "" || ins.TZ != "" || ins.Scope != "binance" {
		t.Fatalf("NewInstrument without info = %+v %v", ins, err)
	}
}
