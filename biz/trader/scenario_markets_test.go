package trader

import (
	"github.com/banbox/banbot/strat/engine"
	"reflect"
	"slices"
	"testing"

	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// ---- US stock short sale ----

// US stocks on the us_stock profile (market/rule/profile/profiles/us_stock.yml). The profile is a cash account; the
// instrument carries the override the profile documents for a margin account: short selling allowed and a
// Regulation T margin of 50%. Fees in June 2024:
//   - commission USD 0.005 per share, minimum USD 1.00 per order (cap 1% of the trade value);
//   - SEC fee on sales, USD 27.80 per million from 2024-05-22, rounded up to the cent;
//   - FINRA TAF on sales, USD 0.000166 per share, rounded up to the cent.
func scnUSStock(t *testing.T) *scnEnv {
	cal := scnTemplateCalendar(t, "America/New_York", calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 16 * 60})
	return newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{{Symbol: "AAPL", Asset: banexg.AssetStock, Kind: orm.KindSpot, Base: "AAPL", Quote: "USD", Settle: "USD",
			Multiplier: 1, Lot: 1, CalendarID: "XNYS", TZ: "America/New_York", Rules: orm.InsRules{QtyStep: 1},
			RuleOverrides: `{tradability: {short_allowed: true}, margin: {mode: rate, rate: 0.5}}`}},
		Calendars: map[string]*calendar.Calendar{"XNYS": cal},
		TZ:        "America/New_York", TF: "1h", Base: "USD", Wallet: map[string]float64{"USD": 100_000},
	})
}

func TestScenarioUSStockShortSale(t *testing.T) {
	env := scnUSStock(t)
	l := env.Ledger()
	ins := env.setup.Instruments[0]

	env.feed(scnBar{At: "2024-06-03 10:00", C: 200})
	env.feed(scnBar{At: "2024-06-03 11:00", C: 200})
	// The short entry goes through the order manager's own entry point (the rule set decides whether a short
	// may be opened). StratJob.OpenOrder cannot be used here: see TestScenarioUSStockShortThroughStrategy.
	od, err := env.mgr.EnterOrder(ins, "1h", &strat.EnterReq{Tag: "short", StratName: scnStrat, Short: true, Amount: 100})
	if err != nil || od == nil {
		t.Fatalf("enter short: od=%v err=%v", od, err)
	}
	env.feed(scnBar{At: "2024-06-03 12:00", C: 200})
	if od.Status != ormo.InOutStatusFullEnter {
		t.Fatalf("short not filled: status=%d reject=%q", od.Status, od.Reject())
	}
	scnExact(t, "short quantity", od.Enter.Filled, 100)
	scnExact(t, "short price", od.Enter.Average, 200)
	// sell 100 x 200.00 = 20,000.00: commission max(0.50, 1.00) = 1.00;
	// SEC 20,000 x 0.0000278 = 0.556 -> 0.56; TAF 100 x 0.000166 = 0.0166 -> 0.02; regulatory 0.58
	scnFees(t, "short open fees", od.Ledger().EnterFees, "USD", 1.00, 0, 0, 0, 0.58)
	scnCents(t, "short open fee", od.Enter.Fee, 1.58)
	exp := l.Exposure(1)
	scnExact(t, "short position", exp.Short, 100)
	scnExact(t, "no long position", exp.Long, 0)
	// margined: the sale's value is not credited as cash, only the fee is paid; margin 50% x 20,000 = 10,000
	avail, unsettled, _ := env.cash("USD")
	scnCents(t, "cash after the short", avail+unsettled, 100_000-1.58)
	bal := l.Balances()["USD"]
	scnCents(t, "margin", bal.Margin, 10_000)
	scnCents(t, "equity after the short", env.Equity(), 100_000-1.58)

	// the price falls to 190: unrealised (200 - 190) x 100 = 1,000.00
	env.feedWith(scnBar{At: "2024-06-03 13:00", C: 190}, func(s *strat.StratJob) {
		if err := engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "cover", Dirt: 0}); err != nil {
			t.Fatalf("cover: %v", err.Short())
		}
	})
	scnCents(t, "equity at 190", env.Equity(), 100_000-1.58+1_000)
	scnCents(t, "margin at 190", l.Balances()["USD"].Margin, 9_500)

	env.feed(scnBar{At: "2024-06-03 14:00", C: 190})
	if od.Status != ormo.InOutStatusFullExit {
		t.Fatalf("short not covered: status=%d reject=%q", od.Status, od.Reject())
	}
	// buy 100 x 190.00 = 19,000.00: commission max(0.50, 1.00) = 1.00; SEC fee and TAF are charged on sales only
	scnFees(t, "cover fees", od.Ledger().ExitFees, "USD", 1.00, 0, 0, 0, 0)
	// profit: (200 - 190) x 100 - 1.58 - 1.00 = 997.42
	scnCents(t, "profit", od.Profit, 997.42)
	scnExact(t, "flat", l.Exposure(1).Short, 0)
	avail, unsettled, _ = env.cash("USD")
	scnCents(t, "final cash", avail+unsettled, 100_997.42)
	scnCents(t, "final equity", env.Equity(), 100_997.42)
}

// A strategy must be able to open the same short through OpenOrder: whether a short may be opened is the rule
// set's decision (short_allowed), not the instrument kind's.
func TestScenarioUSStockShortThroughStrategy(t *testing.T) {
	env := scnUSStock(t)
	env.feed(scnBar{At: "2024-06-03 10:00", C: 200})
	env.feedWith(scnBar{At: "2024-06-03 11:00", C: 200}, func(s *strat.StratJob) {
		if err := engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "short", Short: true, Amount: 100}); err != nil {
			t.Errorf("OpenOrder(short) on an instrument whose rules allow short selling: %v", err.Short())
		}
	})
	env.feed(scnBar{At: "2024-06-03 12:00", C: 200})
	scnExact(t, "short position", env.Ledger().Exposure(1).Short, 100)
}

// ---- forex with overnight swap, base currency different from the settlement currency ----

// Margin FX on the forex profile (market/rule/profile/profiles/forex.yml): no commission, margin as a rate of the position
// value (4% reported by the instrument), overnight swap at the daily roll, one net position. The pair
// USD/JPY settles in JPY; the account's base currency is USD. The FX provider converts through the price of
// the catalog instrument quoting USD/JPY, i.e. the pair itself.
func scnForex(t *testing.T, base string, wallet, fx map[string]float64) *scnEnv {
	return newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{{Symbol: "USD/JPY", Asset: banexg.AssetForex, Kind: orm.KindSpot, Base: "USD", Quote: "JPY", Settle: "JPY",
			Multiplier: 1, Tick: 0.001, Lot: 1000, MinQty: 1000, MarginRate: 0.04, Rules: orm.InsRules{QtyStep: 1000}}},
		TF: "1h", Base: base, Wallet: wallet, FxRates: fx,
	})
}

func TestScenarioForexSwapAndBaseCurrency(t *testing.T) {
	env := scnForex(t, "USD", map[string]float64{"USD": 100_000}, nil)
	l := env.Ledger()

	env.feed(scnBar{At: "2024-03-05 20:00", C: 150})
	env.feedWith(scnBar{At: "2024-03-05 21:00", C: 150}, func(s *strat.StratJob) {
		if err := engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "long", Amount: 10_000}); err != nil {
			t.Fatalf("open: %v", err.Short())
		}
	})
	env.feed(scnBar{At: "2024-03-05 22:00", C: 150})
	od := env.oneOpen()
	if od.Status != ormo.InOutStatusFullEnter {
		t.Fatalf("not filled: status=%d reject=%q", od.Status, od.Reject())
	}
	scnExact(t, "quantity", od.Enter.Filled, 10_000)
	if od.Currency() != "JPY" {
		t.Errorf("order currency = %q, want JPY", od.Currency())
	}
	scnCents(t, "no commission", od.Enter.Fee, 0)
	// position value 10,000 x 150.00 = JPY 1,500,000; margin 4% = JPY 60,000
	scnCents(t, "margin in JPY", l.Balances()["JPY"].Margin, 60_000)
	usd, _, _ := env.cash("USD")
	jpy, _, _ := env.cash("JPY")
	scnCents(t, "USD cash", usd, 100_000)
	scnCents(t, "JPY cash", jpy, 0)
	scnCents(t, "equity after open", env.Equity(), 100_000)
	// free funds in the base currency: 100,000 - 60,000 / 150 = 99,600.00
	free, ok := l.FreeFunds()
	if !ok {
		t.Fatal("free funds unavailable")
	}
	scnCents(t, "free funds in USD", free, 99_600)

	// The broker's swap: a long pays JPY 0.012 per unit and night, a short receives JPY 0.005. The back-test
	// has no feed of swap rates yet; they are given to the account's settlement emitter.
	l.Emitter().SetSwap("1", -0.012, 0.005)
	env.feed(scnBar{At: "2024-03-05 23:00", C: 150.5})
	jpy, _, _ = env.cash("JPY")
	scnCents(t, "JPY cash before the roll", jpy, 0)

	// The day rolls at 00:00: 10,000 x -0.012 = JPY -120.00, attributed to the order.
	env.feedWith(scnBar{At: "2024-03-06 00:00", C: 151}, func(s *strat.StratJob) {
		if err := engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "close"}); err != nil {
			t.Fatalf("close: %v", err.Short())
		}
	})
	jpy, _, _ = env.cash("JPY")
	scnCents(t, "JPY cash after the swap", jpy, -120)
	scnCents(t, "swap attributed to the order", od.Ledger().Funding, -120)
	// equity in USD at 151.00: 100,000 + (JPY -120 + (151 - 150) x 10,000) / 151 = 100,000 + 9,880 / 151 = 100,065.43
	scnCents(t, "equity at 151", env.Equity(), 100_065.43)

	env.feed(scnBar{At: "2024-03-06 01:00", C: 151})
	if od.Status != ormo.InOutStatusFullExit {
		t.Fatalf("not closed: status=%d reject=%q", od.Status, od.Reject())
	}
	// profit in the settlement currency: (151 - 150) x 10,000 - 120 = JPY 9,880.00
	scnCents(t, "profit in JPY", od.Profit, 9_880)
	jpy, _, _ = env.cash("JPY")
	usd, _, _ = env.cash("USD")
	scnCents(t, "JPY cash after close", jpy, 9_880)
	scnCents(t, "USD cash after close", usd, 100_000)
	scnCents(t, "equity after close", env.Equity(), 100_065.43)
	// the JPY balance is revalued with the rate: at 152.00, 9,880 / 152 = 65.00
	env.feed(scnBar{At: "2024-03-06 02:00", C: 152})
	scnCents(t, "equity at 152", env.Equity(), 100_065)
	if missing := env.wallets.Unpriced(); len(missing) != 0 {
		t.Errorf("unpriced = %v, want none", missing)
	}
}

// The account's base currency is EUR and nothing prices EUR against JPY (no fx_rates, no instrument quoting
// the pair). An order on USD/JPY cannot be sized from a stake in EUR nor checked against the account's funds:
// it is rejected with a typed code and nothing is booked. A JPY balance in such an account makes its value
// unavailable (never 0), and Unpriced names the missing pair.
func TestScenarioMissingFXRate(t *testing.T) {
	env := scnForex(t, "EUR", map[string]float64{"EUR": 100_000}, nil)
	env.feed(scnBar{At: "2024-03-05 20:00", C: 150})
	env.feedWith(scnBar{At: "2024-03-05 21:00", C: 150}, func(s *strat.StratJob) {
		// sized from a stake in the base currency
		if err := engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "by_cost", LegalCost: 5_000}); err != nil {
			t.Fatalf("open by cost: %v", err.Short())
		}
		// sized by quantity: the margin cannot be compared with funds held in EUR
		if err := engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "by_amount", Amount: 10_000}); err != nil {
			t.Fatalf("open by amount: %v", err.Short())
		}
	})
	env.feed(scnBar{At: "2024-03-05 22:00", C: 150})
	if n := len(env.OpenOrders()); n != 0 {
		t.Fatalf("open orders = %d, want none: both must be rejected", n)
	}
	// the stake-sized request cannot be converted: refused before any order exists, delivered as an event
	if got := env.rejectReasons(); !reflect.DeepEqual(got, []string{account.RejectFXUnavailable, account.RejectValueUnavailable}) {
		t.Errorf("strategy rejections = %v, want [%s %s]", got, account.RejectFXUnavailable, account.RejectValueUnavailable)
	}
	byAmount := scnOrderByTag(t, env, "by_amount")
	if byAmount.Reject() != account.RejectValueUnavailable {
		t.Errorf("quantity-sized order rejection = %q, want %s", byAmount.Reject(), account.RejectValueUnavailable)
	}
	counts := env.mgr.RejectCounts()
	if counts["USD/JPY "+account.RejectValueUnavailable] != 1 {
		t.Errorf("reject counts = %v", counts)
	}
	if all := env.deps.Strategies.RejectCounts(); all[account.RejectFXUnavailable] != 1 || all[account.RejectValueUnavailable] != 1 {
		t.Errorf("strategy reject counts = %v", all)
	}
	for _, od := range []*ormo.InOutOrder{byAmount} {
		if od.Enter.Filled != 0 || od.Profit != 0 {
			t.Errorf("rejected order %s: filled=%v profit=%v", od.EnterTag, od.Enter.Filled, od.Profit)
		}
	}
	exp := env.Ledger().Exposure(1)
	if exp.Long != 0 || exp.Short != 0 {
		t.Errorf("position after the rejections: %+v", exp)
	}
	eur, _, _ := env.cash("EUR")
	scnCents(t, "EUR cash", eur, 100_000)
	// the account itself holds only EUR: its value is known
	scnCents(t, "equity", env.Equity(), 100_000)
	if missing := env.wallets.Unpriced(); len(missing) != 0 {
		t.Errorf("unpriced = %v, want none for an EUR-only account", missing)
	}

	// a JPY balance cannot be valued in EUR
	if err := env.Ledger().Deposit("JPY", 1_600_000, env.ms("2024-03-05 23:00")); err != nil {
		t.Fatal(err)
	}
	v, err := env.wallets.Value()
	if err != nil {
		t.Fatal(err)
	}
	if v.Available {
		t.Fatalf("account value is available without a JPY/EUR rate: equity=%s", v.Equity)
	}
	if !slices.Contains(v.MissingRates, "JPY/EUR") {
		t.Errorf("missing rates = %v, want JPY/EUR", v.MissingRates)
	}
	if missing := env.wallets.Unpriced(); !slices.Equal(missing, []string{"JPY/EUR"}) {
		t.Errorf("Unpriced() = %v, want [JPY/EUR]", missing)
	}
	// the view keeps the last known value (EUR 100,000) and says it is not current; it never shows 0 or the
	// EUR part alone as if it were the total
	if value, known := env.wallets.Equity(); known || value != 100_000 {
		t.Errorf("equity while unavailable = %v known=%v, want the last known 100000 flagged unknown", value, known)
	}
	// an account that cannot be valued is never liquidated: no decision is made
	if due, valued := env.wallets.LiquidationDue(); due || valued {
		t.Errorf("liquidation due=%v valued=%v, want no decision on an unvalued account", due, valued)
	}
}

// With the rate configured (fx_rates EUR/JPY = 160) the same account is valued and the same order is taken.
func TestScenarioFixedFXRate(t *testing.T) {
	env := scnForex(t, "EUR", map[string]float64{"EUR": 100_000, "JPY": 1_600_000}, map[string]float64{"EUR/JPY": 160})
	// EUR 100,000 + JPY 1,600,000 / 160 = EUR 110,000.00
	scnCents(t, "equity", env.Equity(), 110_000)
	env.feed(scnBar{At: "2024-03-05 20:00", C: 150})
	env.feedWith(scnBar{At: "2024-03-05 21:00", C: 150}, func(s *strat.StratJob) {
		// a stake of EUR 9,375 is JPY 1,500,000 of position value: 10,000 units at 150.00
		if err := engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "by_cost", LegalCost: 9_375}); err != nil {
			t.Fatalf("open: %v", err.Short())
		}
	})
	env.feed(scnBar{At: "2024-03-05 22:00", C: 150})
	od := env.oneOpen()
	if od.Status != ormo.InOutStatusFullEnter {
		t.Fatalf("not filled: status=%d reject=%q", od.Status, od.Reject())
	}
	scnExact(t, "quantity", od.Enter.Filled, 10_000)
	env.feed(scnBar{At: "2024-03-05 23:00", C: 151.6})
	// unrealised (151.6 - 150) x 10,000 = JPY 16,000 = EUR 100.00
	scnCents(t, "equity at 151.6", env.Equity(), 110_100)
	if len(env.mgr.RejectCounts()) != 0 {
		t.Errorf("rejects = %v", env.mgr.RejectCounts())
	}
}

// A linear perpetual on the crypto profile: taker fee 0.05% from the instrument's facts, leverage 5, funding
// settled at the funding time on the position value at the mark (longs pay a positive rate) and attributed
// to the order.
func TestScenarioCryptoPerpFunding(t *testing.T) {
	env := newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{{Symbol: "BTC/USDT:USDT", Asset: banexg.AssetCrypto, Kind: orm.KindPerp, Base: "BTC", Quote: "USDT", Settle: "USDT",
			Multiplier: 1, Tick: 0.1, Lot: 0.001, MinQty: 0.001, Fractional: true, Maker: 0.0002, Taker: 0.0005, MaxLeverage: 20,
			Rules: orm.InsRules{QtyStep: 0.001, MinNotional: 5}}},
		TF: "1h", Market: banexg.MarketLinear, Base: "USDT", Wallet: map[string]float64{"USDT": 10_000}, Leverage: 5,
	})
	l := env.Ledger()
	ins := env.setup.Instruments[0]
	funding := func(at string, rate float64) {
		end := env.ms(at)
		env.mgr.RecordFundingSeries(ins.ID, &orm.DataSeries{Ins: ins, Sid: ins.ID, TimeFrame: "8h", TimeMS: end - 8*3600*1000, EndMS: end, Closed: true,
			Values: map[string]any{"rate": rate, "funding_rate": rate}})
	}

	env.feed(scnBar{At: "2024-03-05 04:00", C: 60_000})
	env.feedWith(scnBar{At: "2024-03-05 05:00", C: 60_000}, func(s *strat.StratJob) {
		if err := engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "long", Amount: 0.1}); err != nil {
			t.Fatalf("open: %v", err.Short())
		}
	})
	env.feed(scnBar{At: "2024-03-05 06:00", C: 60_000})
	od := env.oneOpen()
	if od.Status != ormo.InOutStatusFullEnter {
		t.Fatalf("not filled: status=%d reject=%q", od.Status, od.Reject())
	}
	scnExact(t, "quantity", od.Enter.Filled, 0.1)
	scnExact(t, "leverage", od.Leverage, 5)
	// open 0.1 x 60,000 = 6,000.00: taker fee 0.05% = 3.00; margin 6,000 / 5 = 1,200.00
	scnFees(t, "open fees", od.Ledger().EnterFees, "USDT", 3.00, 0, 0, 0, 0)
	scnCents(t, "margin", l.Balances()["USDT"].Margin, 1_200)
	usdt, _, _ := env.cash("USDT")
	scnCents(t, "cash after open", usdt, 9_997)

	env.feed(scnBar{At: "2024-03-05 07:00", C: 61_000})
	// the 08:00 funding point, rate +0.01%, delivered twice (a re-read series): charged once
	funding("2024-03-05 08:00", 0.0001)
	funding("2024-03-05 08:00", 0.0001)
	env.feed(scnBar{At: "2024-03-05 08:00", C: 61_000})
	// 0.1 x 61,000 (the mark: the last close before 08:00) x 0.0001 = 0.61 paid by the long
	usdt, _, _ = env.cash("USDT")
	scnCents(t, "cash after funding", usdt, 9_997-0.61)
	scnCents(t, "funding attributed to the order", od.Ledger().Funding, -0.61)
	scnCents(t, "position funding", l.Book().Position("1").Funding.InexactFloat64(), -0.61)
	// equity: 9,996.39 + (61,000 - 60,000) x 0.1 = 10,096.39
	scnCents(t, "equity after funding", env.Equity(), 10_096.39)

	// a negative rate at 16:00 pays the long: 0.1 x 62,000 x 0.0002 = 1.24
	for _, at := range []string{"09:00", "10:00", "11:00", "12:00", "13:00", "14:00"} {
		env.feed(scnBar{At: "2024-03-05 " + at, C: 61_500})
	}
	env.feed(scnBar{At: "2024-03-05 15:00", C: 62_000})
	funding("2024-03-05 16:00", -0.0002)
	env.feedWith(scnBar{At: "2024-03-05 16:00", C: 62_000}, func(s *strat.StratJob) {
		if err := engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "close"}); err != nil {
			t.Fatalf("close: %v", err.Short())
		}
	})
	scnCents(t, "funding after the second point", od.Ledger().Funding, -0.61+1.24)
	usdt, _, _ = env.cash("USDT")
	scnCents(t, "cash after the second point", usdt, 9_997-0.61+1.24)

	env.feed(scnBar{At: "2024-03-05 17:00", C: 62_000})
	if od.Status != ormo.InOutStatusFullExit {
		t.Fatalf("not closed: status=%d reject=%q", od.Status, od.Reject())
	}
	// close 0.1 x 62,000 = 6,200.00: taker fee 3.10
	scnFees(t, "close fees", od.Ledger().ExitFees, "USDT", 3.10, 0, 0, 0, 0)
	// profit: (62,000 - 60,000) x 0.1 - 3.00 - 3.10 - 0.61 + 1.24 = 194.53
	scnCents(t, "profit", od.Profit, 194.53)
	usdt, _, _ = env.cash("USDT")
	scnCents(t, "final cash", usdt, 10_194.53)
	scnCents(t, "final equity", env.Equity(), 10_194.53)
	// reports read the funding the order paid (positive = paid) from its info
	scnCents(t, "funding info", od.GetInfoFloat64("funding"), -0.63)
}
