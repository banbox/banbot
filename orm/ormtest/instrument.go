package ormtest

import (
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

func InsTickPrec(amount, price float64) *banexg.Precision {
	return &banexg.Precision{Amount: amount, Price: price, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize}
}

// insFixture is a market as a banexg adapter reports it, the venue that reports it and what the master must
// derive from it.
type insFixture struct {
	Name    string
	Venue   string
	Info    *banexg.ExgInfo
	Market  *banexg.Market
	Scope   string
	Asset   string
	Kind    string
	Legacy  string // exgmarket.MarketTypeOf
	Profile string // DefaultRuleProfile
}

// instrumentFixtures has one market of every asset class the master stores. The field values are the ones the
// banexg adapters fill in (see exg/rulespec_test.go); published exchange rules are merged the way banexg does on
// loading markets.
func InstrumentFixtures() []insFixture {
	crypto := &banexg.ExgInfo{ID: "binance", FullDay: true}
	spot := &banexg.Market{Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", Type: banexg.MarketSpot, Spot: true, Active: true,
		Taker: 0.001, Maker: 0.001, Precision: InsTickPrec(1e-5, 0.01)}
	spot.Limits.Amount.Min, spot.Limits.Cost.Min = 1e-5, 5
	linear := &banexg.Market{Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT", Type: banexg.MarketLinear,
		Swap: true, Contract: true, Linear: true, Active: true, ContractSize: 1, Taker: 0.0005, Maker: 0.0002, Product: "BTC",
		Created: 1567965300000, Precision: InsTickPrec(0.001, 0.1),
		Rules: &banexg.TradeRules{SellLockDays: banexg.Days(0), ShortSell: banexg.TriYes, PriceLimit: banexg.TriNo}}
	linear.Limits.Amount.Min, linear.Limits.Amount.Max, linear.Limits.Cost.Min, linear.Limits.Leverage.Max = 0.001, 1000, 100, 125
	inverse := &banexg.Market{Symbol: "BTC/USD:BTC", Base: "BTC", Quote: "USD", Settle: "BTC", Type: banexg.MarketInverse,
		Swap: true, Contract: true, Inverse: true, Active: true, ContractSize: 100, Taker: 0.0005, Maker: 0.0001,
		Precision: InsTickPrec(1, 0.1)}
	inverse.Limits.Amount.Min = 1

	// A dated future with per-contract fees, a margin table and the exchange's close mode.
	closeToday, closeRate, makerRate := 0.0, 3.0, 1.0
	future := &banexg.Market{Symbol: "rb2601", Base: "rb2601", Quote: "CNY", Settle: "CNY", ExgReal: "XSGE", Type: banexg.MarketLinear,
		Asset: banexg.AssetFuture, Future: true, Contract: true, Linear: true, Active: true, ContractSize: 10, Underlying: "rb",
		Product: "rb", MarginRate: 0.13, Expiry: 1768460400000, Created: 1736900000000, TimeZone: "Asia/Shanghai",
		Precision: InsTickPrec(1, 1), Futures: &banexg.FutureSpec{DeliveryMonth: 202601},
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
		Precision: InsTickPrec(1, 0.01), Stock: &banexg.StockSpec{LotSize: 100, Board: banexg.BoardMain},
		Ticks: []banexg.PriceTick{{Upto: 10, Tick: 0.01}, {Upto: 100, Tick: 0.05}, {Tick: 0.1}},
		Rules: &banexg.TradeRules{SellLockDays: banexg.Days(1), ShortSell: banexg.TriNo, PriceLimit: banexg.TriYes,
			LimitUpPct: 0.1, LimitDownPct: 0.1, OddLot: banexg.OddLotCloseAll, MinBuyQty: 100, BuyQtyStep: 100,
			SettleDays: banexg.Days(1), StampDuty: banexg.TriYes, TransferFee: banexg.TriYes}}
	stock.Limits.Amount.Min = 100
	etf := &banexg.Market{Symbol: "510300.SH", Base: "510300", Quote: "CNY", Settle: "CNY", ExgReal: "XSHG", Type: banexg.MarketSpot,
		Asset: banexg.AssetETF, Spot: true, Active: true, Precision: InsTickPrec(1, 0.001), Stock: &banexg.StockSpec{LotSize: 100}}
	// A fractional US share at a commission-free broker: the zero rates are vouched for.
	us := &banexg.Market{Symbol: "AAPL.US", Base: "AAPL", Quote: "USD", Settle: "USD", ExgReal: "XNAS", Type: banexg.MarketSpot,
		Asset: banexg.AssetStock, Spot: true, Active: true, Precision: InsTickPrec(1e-9, 0.01), MarginRate: 0.3,
		Stock:      &banexg.StockSpec{LotSize: 1, Fractional: true},
		FeeSpec:    &banexg.FeeSpec{RatesKnown: true, Currency: "USD", Source: banexg.FeeSourceVenue},
		MarginSpec: &banexg.MarginSpec{MaintLong: 0.3, MaintShort: 0.4, Source: banexg.MarginSourceVenue}}
	us.Limits.Amount.Min, us.Limits.Cost.Min = 1e-9, 1

	// OTC instruments have no listing exchange: the scope is the venue.
	forex := &banexg.Market{Symbol: "EUR/USD", Base: "EUR", Quote: "USD", Settle: "USD", Type: banexg.MarketSpot,
		Asset: banexg.AssetForex, Spot: true, Margin: true, Active: true, ContractSize: 100000, MarginRate: 0.0333,
		Precision: InsTickPrec(0.01, 0.00001)}
	forex.Limits.Amount.Min, forex.Limits.Leverage.Max = 0.01, 30
	cfd := &banexg.Market{Symbol: "XAU/USD", Base: "XAU", Quote: "USD", Settle: "USD", Type: banexg.MarketSpot,
		Asset: banexg.AssetCFD, Spot: true, Margin: true, Active: true, ContractSize: 100, MarginRate: 0.05,
		Precision: InsTickPrec(0.01, 0.01)}
	bond := &banexg.Market{Symbol: "019547.SH", Base: "019547", Quote: "CNY", Settle: "CNY", ExgReal: "XSHG", Type: banexg.MarketSpot,
		Asset: banexg.AssetBond, Spot: true, Active: true, ContractSize: 100, Precision: InsTickPrec(10, 0.001)}
	bond.Limits.Amount.Min = 10
	option := &banexg.Market{Symbol: "BTC/USDT:USDT-260327-100000-C", Base: "BTC", Quote: "USDT", Settle: "USDT",
		Type: banexg.MarketOption, Option: true, Contract: true, Linear: true, Active: true, ContractSize: 0.01,
		Expiry: 1774598400000, Strike: 100000, OptionType: "call", Underlying: "BTC/USDT:USDT", Product: "BTC",
		Taker: 0.0003, Maker: 0.0003, Precision: InsTickPrec(0.01, 5)}
	option.Limits.Amount.Min = 0.01
	// An index is priced, never traded; it follows the calendar of another exchange.
	index := &banexg.Market{Symbol: "000300.SH", Base: "000300", Quote: "CNY", ExgReal: "XSHG", Calendar: "XSHG",
		Type: banexg.MarketSpot, Asset: banexg.AssetIndex, Spot: true, Active: false, Status: banexg.StatusCloseOnly,
		Precision: InsTickPrec(1, 0.0001)}

	fixtures := []insFixture{
		{"crypto spot", "binance", crypto, spot, "binance", "crypto", orm.KindSpot, banexg.MarketSpot, "crypto"},
		{"crypto linear perp", "binance", crypto, linear, "binance", "crypto", orm.KindPerp, banexg.MarketLinear, "crypto"},
		{"crypto inverse perp", "binance", crypto, inverse, "binance", "crypto", orm.KindPerp, banexg.MarketInverse, "crypto"},
		{"dated future", "china", &banexg.ExgInfo{ID: "china"}, future, "XSGE", "future", orm.KindFuture, banexg.MarketLinear, "cn_future"},
		{"a-share", "tushare", &banexg.ExgInfo{ID: "tushare"}, stock, "XSHG", "stock", orm.KindSpot, banexg.MarketSpot, "cn_stock"},
		{"etf", "tushare", &banexg.ExgInfo{ID: "tushare"}, etf, "XSHG", "etf", orm.KindSpot, banexg.MarketSpot, "cn_stock"},
		{"us stock", "alpaca", &banexg.ExgInfo{ID: "alpaca"}, us, "XNAS", "stock", orm.KindSpot, banexg.MarketSpot, "us_stock"},
		{"forex", "oanda", &banexg.ExgInfo{ID: "oanda"}, forex, "oanda", "forex", orm.KindSpot, banexg.MarketSpot, "forex"},
		{"cfd", "oanda", &banexg.ExgInfo{ID: "oanda"}, cfd, "oanda", "cfd", orm.KindSpot, banexg.MarketSpot, "forex"},
		{"bond", "tushare", &banexg.ExgInfo{ID: "tushare"}, bond, "XSHG", "bond", orm.KindSpot, banexg.MarketSpot, "bond"},
		{"option", "binance", crypto, option, "binance", "crypto", orm.KindOption, banexg.MarketOption, "crypto"},
		{"index", "tushare", &banexg.ExgInfo{ID: "tushare"}, index, "XSHG", "index", orm.KindSpot, banexg.MarketSpot, "cn_stock"},
	}
	for _, fx := range fixtures {
		banexg.ApplyExchangeRules(fx.Market)
	}
	return fixtures
}

// storedInstrument sends an instrument through the persistence encoding of a backend: instrumentArgs is what
// an INSERT binds, the row a SELECT returns is the same values (ts as UTC microseconds), scanInstrument reads it.
func StoredInstrument(t *testing.T, ins *orm.Instrument, quest bool) *orm.Instrument {
	t.Helper()
	var ts any = ins.Ver
	if quest {
		ts = time.UnixMicro(ins.Ver).UTC()
	}
	args, err := orm.InstrumentArgs(ins, ts)
	if err != nil {
		t.Fatal(err)
	}
	if len(args) != 36 || len(strings.Split(orm.InstrumentColumns, ",")) != 36 || strings.Count(orm.InstrumentParams, "$") != 36 {
		t.Fatalf("instrument columns, parameters and arguments disagree: %d args", len(args))
	}
	got, err := orm.ScanInstrument(FakeRow{Vals: args})
	if err != nil {
		t.Fatal(err)
	}
	return got
}
