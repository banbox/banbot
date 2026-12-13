package orm_test

import (
	"reflect"
	"strings"
	"testing"
	"time"

	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"

	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banexg"
)

// The facts the fixtures were chosen for really are in the stored columns (a round trip of zero values would
// prove nothing).
func TestInstrumentPersistsRuleFactsOfEachAssetClass(t *testing.T) {
	byName := make(map[string]*orm.Instrument)
	for _, fx := range ormtest.InstrumentFixtures() {
		ins, err := orm.NewInstrument(fx.Venue, fx.Info, fx.Market)
		if err != nil {
			t.Fatalf("%s: %v", fx.Name, err)
		}
		ins.ID, ins.Ver = 1, 1
		byName[fx.Name] = ormtest.StoredInstrument(t, ins, false)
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
	args, err := orm.InstrumentArgs(byName["crypto spot"], int64(1))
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
	got, err := orm.ScanInstrument(ormtest.FakeRow{Vals: vals})
	if err != nil {
		t.Fatal(err)
	}
	want := &orm.Instrument{ID: 9, Symbol: "OLD/USDT", Scope: "binance", Asset: banexg.AssetCrypto, Kind: orm.KindSpot}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("row of NULLs = %+v, want %+v", got, want)
	}
	// QuestDB's NULL double is NaN
	nan := 0.0
	nan /= nan
	vals[11], vals[12] = nan, nan
	if got, err = orm.ScanInstrument(ormtest.FakeRow{Vals: vals}); err != nil || got.Multiplier != 0 || got.Tick != 0 {
		t.Fatalf("NaN doubles = %+v %v, want zeros", got, err)
	}
	vals[33] = "{broken"
	if _, err := orm.ScanInstrument(ormtest.FakeRow{Vals: vals}); err == nil || !strings.Contains(err.Error(), "sid 9 rules") {
		t.Fatalf("broken rules JSON = %v, want an error naming the column", err)
	}
}

func TestInstrumentSameFactsIgnoresIdentityAndDefaults(t *testing.T) {
	base := &orm.Instrument{ID: 1, Ver: 10, Scope: "binance", Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", Tick: 0.01,
		TickLadder: []rule.TickBand{{Upto: 1, Tick: 0.1}}, Fees: orm.InsFees{Items: []rule.SpecFee{{Type: rule.FeeCommission, Rate: 0.001}}}}
	same := base.Clone()
	same.ID, same.Ver, same.Asset, same.Kind = 7, 99, banexg.AssetCrypto, orm.KindSpot
	if !base.SameFacts(same) || !same.SameFacts(base) {
		t.Fatal("sid, version and defaulted identity fields are not facts")
	}
	if orm.SameInstrument(base, same) {
		t.Fatal("sameInstrument must compare the sid")
	}
	same.ID = base.ID
	if !orm.SameInstrument(base, same) {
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
	for name, edit := range map[string]func(*orm.Instrument){
		"scope":     func(s *orm.Instrument) { s.Scope = "okx" },
		"symbol":    func(s *orm.Instrument) { s.Symbol = "ETH/USDT" },
		"kind":      func(s *orm.Instrument) { s.Kind = orm.KindPerp },
		"tick":      func(s *orm.Instrument) { s.Tick = 0.1 },
		"ladder":    func(s *orm.Instrument) { s.TickLadder[0].Tick = 0.2 },
		"fee item":  func(s *orm.Instrument) { s.Fees.Items[0].Rate = 0.002 },
		"rules":     func(s *orm.Instrument) { s.Rules.SellLock = rule.CountOf(0) },
		"margin":    func(s *orm.Instrument) { s.Margin.InitLong = 0.1 },
		"delist":    func(s *orm.Instrument) { s.DelistMs = 5 },
		"agg rules": func(s *orm.Instrument) { s.AggRules = `{"a":"sum"}` },
		"overrides": func(s *orm.Instrument) { s.RuleOverrides = "x" },
		"calendar":  func(s *orm.Instrument) { s.CalendarID = "XNAS" },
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
	var none *orm.Instrument
	if !none.SameFacts(nil) || none.SameFacts(base) || base.SameFacts(nil) || none.Clone() != nil {
		t.Fatal("nil handling")
	}
}

func TestInstrumentIdentityHelpers(t *testing.T) {
	for _, c := range []struct {
		ins      orm.Instrument
		legacy   string
		contract bool
		short    string
	}{
		{orm.Instrument{Symbol: "BTC/USDT", Kind: orm.KindSpot, Base: "BTC", Quote: "USDT"}, banexg.MarketSpot, false, "BTC/USDT"},
		{orm.Instrument{Symbol: "BTC/USDT:USDT", Kind: orm.KindPerp, Base: "BTC", Quote: "USDT", Settle: "USDT"}, banexg.MarketLinear, true, "BTC/USDT.P"},
		{orm.Instrument{Symbol: "BTC/USD:BTC", Kind: orm.KindPerp, Inverse: true, Base: "BTC", Quote: "USD", Settle: "BTC"}, banexg.MarketInverse, true, "BTC/USD:BTC"},
		{orm.Instrument{Symbol: "BTC/USDT:USDT-260327", Kind: orm.KindFuture, Base: "BTC", Quote: "USDT", Settle: "USDT", Expiry: 1774598400000}, banexg.MarketLinear, true, "BTC/USDT.260327"},
		{orm.Instrument{Symbol: "BTC-C", Kind: orm.KindOption, Base: "BTC", Quote: "USDT", Settle: "USDT"}, banexg.MarketOption, true, "BTC-C"},
		{orm.Instrument{Symbol: "CPI_US"}, "", false, "CPI_US"},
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
	var none *orm.Instrument
	if none.IsContract() {
		t.Fatal("nil instrument")
	}
	ins := &orm.Instrument{Scope: "XNAS", Symbol: "AAPL", Ver: 1_700_000_000_000_001}
	if ins.Key() != "XNAS:AAPL" || orm.InstrumentKey("XNAS", "AAPL") != ins.Key() {
		t.Fatalf("Key = %q", ins.Key())
	}
	if got := ins.VerTime(); got.UnixMicro() != ins.Ver || got.Location() != time.UTC {
		t.Fatalf("VerTime = %v", got)
	}
}

func TestInstrumentSpecCarriesRuleOverrides(t *testing.T) {
	ins := &orm.Instrument{Scope: "binance", Symbol: "BTC/USDT", Asset: banexg.AssetCrypto, Kind: orm.KindSpot}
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
	if _, err := orm.NewInstrument("binance", nil, &banexg.Market{}); err == nil {
		t.Fatal("a market without a symbol has no identity")
	}
	if _, err := orm.NewInstrument("", nil, &banexg.Market{Symbol: "X"}); err == nil {
		t.Fatal("a market with neither a listing exchange nor a venue has no scope")
	}
	// without venue info no calendar is derived
	ins, err := orm.NewInstrument("binance", nil, &banexg.Market{Symbol: "X/Y", Base: "X", Quote: "Y", Spot: true, Active: true})
	if err != nil || ins.CalendarID != "" || ins.TZ != "" || ins.Scope != "binance" {
		t.Fatalf("NewInstrument without info = %+v %v", ins, err)
	}
}
