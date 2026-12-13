package entry

import (
	"fmt"
	"github.com/banbox/banbot/strat/engine"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// Scenario (f): a listed equity option and a cash bond end to end on both databases (profiles us_stock and bond).
//
// Options (market/rule/profile/profiles/us_stock.yml, class `option`): contract multiplier 100 (ContractSize), premium quoted per
// share, commission USD 0.65 per contract with a USD 1.00 minimum per order, SEC fee on sales (USD 27.80 per
// million from 2024-05-22, rounded UP to the cent), no FINRA TAF on contracts, cash settlement at expiry at the
// intrinsic value of the underlying's close. The underlying AAPL is a spot stock of the venue alpaca, the options are
// the market `uso` of another data venue (a venue session has one market type); they share the listing exchange, so
// the catalog resolves the underlying of each option. Expiry Friday 2024-06-14 16:00 New York; the underlying closes
// at 104.00 until Thursday and at 110.00 on the expiry day.
//
//	C100 long 2 at 3.50: premium 2 x 100 x 3.50 = 700.00, commission max(2 x 0.65, 1.00) = 1.30. Expires in the money:
//	     (110 - 100) x 100 x 2 = 2,000.00. profit 2,000 - 700 - 1.30 = 1,298.70
//	C115 long 1 at 1.00: premium 100.00, commission max(0.65, 1.00) = 1.00. Expires worthless: profit -101.00
//	C105 short 1 at 6.00: premium 600.00, commission 1.00, SEC fee 600 x 0.0000278 = 0.01668 -> 0.02, FINRA TAF on
//	     option sales USD 0.00279 per contract (2024) -> 0.01. Expires in the money: the writer pays (110 - 105) x 100 =
//	     500.00. profit 600 - 500 - 1.03 = 98.97
//	Report: profit 1,298.70 - 101.00 + 98.97 = 1,296.67, fees 1.30 + 1.00 + 1.03 = 3.33, USD 100,000 -> 101,296.67.
//
// Bond (market/rule/profile/profiles/bond.yml): a US Treasury note, quantity in units of face value, price per 100 of face
// (multiplier 0.01), commission 0.2 basis points of the trade value with a USD 5.00 minimum, cash settlement T+1, the
// buyer pays the accrued interest on top of the clean price. 4% semi-annual on 15 February and 15 August, ACT/ACT,
// maturity 2024-08-15; its terms are stored through the production bond_info series writer. USD 100,000 face bought
// on Friday 2024-03-01 at 99.50 settles on Monday 2024-03-04: 18 of the 182 days of the coupon period (15 Feb - 15
// Aug) have accrued, 2,000.00 x 18 / 182 = 197.80.
//
//	cash: 200,000 - 99,500.00 - 197.80 - 5.00 (commission max(1.99, 5.00)) = 100,297.20
//	maturity: the last coupon 2,000.00 and the redemption at par 100,000.00 -> 202,297.20
//	profit (price 500.00 + coupon 2,000.00 - accrued 197.80 - fee 5.00) = 2,297.20.

func nyKey(ms int64) string {
	loc, _ := time.LoadLocation("America/New_York")
	return time.UnixMilli(ms).In(loc).Format("2006-01-02 15:04")
}

func e2eUSOption(env *e2eEnv, symbol, right string, strike float64, expiry int64, underlying string) *banexg.Market {
	return &banexg.Market{ID: symbol + env.Tag, Symbol: symbol + env.Tag, Base: underlying + env.Tag, Quote: "USD", Settle: "USD",
		Type: banexg.MarketOption, Option: true, Contract: true, Asset: banexg.AssetStock, Active: true,
		OptionType: right, Strike: strike, Expiry: expiry, Exercise: banexg.ExerciseEuropean, Underlying: underlying + env.Tag,
		ContractSize: 100, ExgReal: "X" + env.Tag, TimeZone: "America/New_York", Created: 1_500_000_000_000,
		Sessions:  []banexg.SessionSpec{{Kind: "regular", Start: 9*60 + 30, End: 16 * 60}},
		Rules:     &banexg.TradeRules{Delivery: banexg.DeliveryCash},
		Precision: &banexg.Precision{Amount: 1, Price: 0.01, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize},
		Limits:    banexg.MarketLimits{Amount: banexg.LimitRange{Min: 1, Max: 1e9}}}
}

func TestE2EEquityOptions(t *testing.T) {
	e2eRun(t, "options", func(env *e2eEnv) *e2eSetup {
		ny, _ := time.LoadLocation("America/New_York")
		expiry := time.Date(2024, 6, 14, 16, 0, 0, 0, ny).UnixMilli()
		aapl := e2eUSStock(env, "AAPL", false)
		c100 := e2eUSOption(env, "AAPLC100", banexg.OptionCall, 100, expiry, "AAPL")
		c115 := e2eUSOption(env, "AAPLC115", banexg.OptionCall, 115, expiry, "AAPL")
		c105 := e2eUSOption(env, "AAPLC105", banexg.OptionCall, 105, expiry, "AAPL")
		vs := env.Venue("alpaca", banexg.MarketSpot, aapl)
		vo := env.Venue("tiger", banexg.MarketOption, c100, c115, c105)
		env.SeedCalendar(vs, aapl, 20240101, 20241231, []int32{20240619}, nil)
		inss := env.Seed(vs)
		for k, v := range env.Seed(vo) {
			inss[k] = v
		}
		// the options are written on AAPL of another venue: the master stores the link (UnderlyingSid) that
		// the catalog resolves within one scope otherwise
		for _, m := range []*banexg.Market{c100, c115, c105} {
			cur := inss[m.Symbol].Clone()
			cur.UnderlyingSid = inss[aapl.Symbol].ID
			if _, err := env.Catalog.Register(env.Ctx, cur); err != nil {
				t.Fatalf("link the underlying: %v", err)
			}
			inss[m.Symbol] = env.Catalog.Get(cur.Scope, cur.Symbol)
		}
		day := func(ms int64) string { return nyKey(ms)[:10] }
		from, to := nyMS(t, "2024-06-10 00:00"), nyMS(t, "2024-06-19 00:00")
		under := func(ms int64) float64 {
			if day(ms) >= "2024-06-14" {
				return 110
			}
			return 104
		}
		optPrice := map[string][2]float64{c100.Symbol: {3.5, 10}, c115.Symbol: {1, 0.05}, c105.Symbol: {6, 5}}
		for symbol, ins := range inss {
			ins, symbol := ins, symbol
			to2 := to
			if symbol != aapl.Symbol {
				to2 = nyMS(t, "2024-06-15 00:00") // the options stop trading with the expiry day
			}
			bars := env.SessionBars(ins, "1h", from, to2, func(ms int64) (o, h, l, c float64) {
				p := under(ms)
				if pp, ok := optPrice[symbol]; ok {
					p = pp[0]
					if day(ms) >= "2024-06-14" {
						p = pp[1]
					}
				}
				return p, p, p, p
			})
			env.InsertBars(ins, "1h", bars)
		}
		type step struct {
			sym, at string
			do      func(s *strat.StratJob)
		}
		steps := []step{
			{c100.Symbol, "2024-06-12 11:30", func(s *strat.StratJob) { _ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "long_itm", Amount: 2}) }},
			{c115.Symbol, "2024-06-12 11:30", func(s *strat.StratJob) { _ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "long_otm", Amount: 1}) }},
			{c105.Symbol, "2024-06-12 11:30", func(s *strat.StratJob) {
				_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "short_itm", Short: true, Amount: 1})
			}},
		}
		cfg := fmt.Sprintf(`
markets:
  us: {venue: alpaca, type: spot, profile: us_stock, asset: [stock]}
  uso: {data: tiger, type: option, profile: us_stock}
base_currency: USD
wallet_amounts: {USD: 100000}
stake_amount: 10000
accounts: {default: {leverage: 1}}
run_policy:
  - name: e2e:script
    run_timeframes: [1h]
    pairs: [%s]
`, strings.Join([]string{aapl.Symbol, c100.Symbol, c115.Symbol, c105.Symbol}, ", "))
		return &e2eSetup{Config: cfg, TimeStart: "2024-06-11T04:00:00Z", TimeEnd: "2024-06-19T04:00:00Z",
			Script: &strat.TradeStrat{
				Spec: strat.Spec{
					WarmupNum:    1,
					EachMaxLong:  3,
					EachMaxShort: 3,
				},
				Handlers: strat.Handlers{
					OnBar: func(s *strat.StratJob) {
						if s.IsWarmUp() {
							return
						}
						for _, st := range steps {
							if st.sym == s.Ins.Symbol && st.at == nyKey(s.Env.TimeStop) {
								st.do(s)
							}
						}
					},
				},
			},
			Checks: func(t *testing.T, res *e2eResult) { checkOptions(t, env, res) },
		}
	})
}

func checkOptions(t *testing.T, env *e2eEnv, res *e2eResult) {
	t.Helper()
	if len(res.Orders) != 3 {
		t.Fatalf("%d orders, want 3:\n%s", len(res.Orders), res.Dump)
	}
	near := func(name string, got, want float64) {
		t.Helper()
		if math.Abs(got-want) > 1e-9 {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}
	by := map[string]*ormo.InOutOrder{}
	for _, od := range res.Orders {
		by[strings.TrimSuffix(od.Symbol, env.Tag)] = od
	}
	for _, name := range []string{"AAPLC100", "AAPLC115", "AAPLC105"} {
		od := by[name]
		if od == nil {
			t.Fatalf("no order of %s:\n%s", name, res.Dump)
		}
		if od.Status != ormo.InOutStatusFullExit || od.ExitTag != "expiry" {
			t.Errorf("%s: status=%d exit tag %q, want an expiry exit", name, od.Status, od.ExitTag)
		}
	}
	fee := func(name string, got ormo.FeeItems, commission, regulatory float64) {
		t.Helper()
		e2eCents(t, name+" commission", got.Commission, commission)
		e2eCents(t, name+" regulatory", got.Other, regulatory)
		e2eCents(t, name+" tax+transfer", got.Tax+got.Transfer+got.Exchange, 0)
	}
	a, b, c := by["AAPLC100"], by["AAPLC115"], by["AAPLC105"]
	near("C100 contracts", a.Enter.Filled, 2)
	near("C100 premium", a.Enter.Average, 3.5)
	near("C100 settlement (intrinsic value per share)", a.Exit.Average, 10)
	fee("C100 buy", a.Ledger().EnterFees, 1.30, 0)
	e2eCents(t, "C100 profit", a.Profit, 1298.70)
	near("C115 contracts", b.Enter.Filled, 1)
	near("C115 premium", b.Enter.Average, 1)
	near("C115 settlement", b.Exit.Average, 0)
	fee("C115 buy", b.Ledger().EnterFees, 1.00, 0)
	e2eCents(t, "C115 profit", b.Profit, -101)
	if !c.Short {
		t.Errorf("C105 is not a short order")
	}
	near("C105 contracts", c.Enter.Filled, 1)
	near("C105 premium", c.Enter.Average, 6)
	near("C105 settlement", c.Exit.Average, 5)
	fee("C105 sell", c.Ledger().EnterFees, 1.00, 0.03)
	e2eCents(t, "C105 profit", c.Profit, 98.97)
	e2eCents(t, "total profit", res.Num("totProfit"), 1296.67)
	e2eCents(t, "total fee", res.Num("totFee"), 3.33)
	e2eCents(t, "final balance", res.Num("finBalance"), 101_296.67)
}

func TestE2ETreasuryBond(t *testing.T) {
	e2eRun(t, "bond", func(env *e2eEnv) *e2eSetup {
		ny, _ := time.LoadLocation("America/New_York")
		at := func(y int, m time.Month, d int) int64 { return time.Date(y, m, d, 0, 0, 0, 0, ny).UnixMilli() }
		info := &banexg.BondInfo{Symbol: "UST4" + env.Tag, Type: "Note", Currency: "USD", Coupon: 0.04, CouponFreq: 2, FaceValue: 1000,
			IssueTime: at(2023, 2, 15), Maturity: at(2024, 8, 15), DayCount: "ACT/ACT", QtyUnit: banexg.BondQtyFace, QuoteMode: banexg.BondQuoteClean}
		bm := &banexg.Market{ID: "UST4" + env.Tag, Symbol: "UST4" + env.Tag, Base: "UST4" + env.Tag, Quote: "USD", Settle: "USD",
			Type: banexg.MarketSpot, Spot: true, Asset: banexg.AssetBond, Active: true, ExgReal: "X" + env.Tag,
			TimeZone: "America/New_York", Created: 1_500_000_000_000, Bond: info,
			Sessions:  []banexg.SessionSpec{{Kind: "regular", Start: 9*60 + 30, End: 16 * 60}},
			Precision: &banexg.Precision{Amount: 1, Price: 0.001, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize},
			Limits:    banexg.MarketLimits{Amount: banexg.LimitRange{Min: 1, Max: 1e12}}}
		venue := env.Venue("ustreasury", banexg.MarketSpot, bm)
		env.SeedCalendar(venue, bm, 20240101, 20241231, []int32{20240329, 20240527, 20240619, 20240704}, nil)
		bond := env.Seed(venue)[bm.Symbol]
		// the terms through the production bond_info writer
		facts, ferr := refdata.BondFactsOfInfo(info)
		if ferr != nil {
			t.Fatal(ferr)
		}
		store := series.NewSeriesStore(series.NewSeriesRepo(env.Storage))
		sinfo := refdata.NewBondInfoSeriesInfo()
		if err := store.Ensure(env.Ctx, sinfo); err != nil {
			t.Fatalf("ensure bond_info: %v", err)
		}
		if err := store.WriteBatch(env.Ctx, sinfo, bond, []*orm.DataRecord{refdata.BondInfoRecord(bond.ID, facts)}); err != nil {
			t.Fatalf("write bond_info: %v", err)
		}
		from, to := nyMS(t, "2024-02-29 00:00"), nyMS(t, "2024-08-17 00:00")
		bars := env.SessionBars(bond, "1h", from, to, func(ms int64) (o, h, l, c float64) {
			d := nyKey(ms)[:10]
			p := 99.5
			switch {
			case d >= "2024-08-15":
				p = 100
			case d >= "2024-04-15":
				p = 99.8
			}
			return p, p, p, p
		})
		env.InsertBars(bond, "1h", bars)
		cfg := fmt.Sprintf(`
markets:
  ust: {data: ustreasury, type: spot, profile: bond, asset: [bond]}
base_currency: USD
wallet_amounts: {USD: 200000}
stake_amount: 100000
accounts: {default: {leverage: 1}}
run_policy:
  - name: e2e:script
    run_timeframes: [1h]
    pairs: [%s]
`, bond.Symbol)
		return &e2eSetup{Config: cfg, TimeStart: "2024-03-01T05:00:00Z", TimeEnd: "2024-08-17T04:00:00Z",
			Script: &strat.TradeStrat{
				Spec: strat.Spec{
					WarmupNum:    1,
					EachMaxLong:  3,
					EachMaxShort: 3,
				},
				Handlers: strat.Handlers{
					OnBar: func(s *strat.StratJob) {
						if !s.IsWarmUp() && nyKey(s.Env.TimeStop) == "2024-03-01 10:30" {
							_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "carry", Amount: 100_000})
						}
					},
				},
			},
			Checks: func(t *testing.T, res *e2eResult) { checkBond(t, env, res) },
		}
	})
}

func checkBond(t *testing.T, env *e2eEnv, res *e2eResult) {
	t.Helper()
	if len(res.Orders) != 1 {
		t.Fatalf("%d orders, want 1:\n%s", len(res.Orders), res.Dump)
	}
	od := res.Orders[0]
	near := func(name string, got, want float64) {
		t.Helper()
		if math.Abs(got-want) > 1e-9 {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}
	if od.Short || od.Status != ormo.InOutStatusFullExit || od.ExitTag != "redeem" {
		t.Errorf("status=%d exit tag %q short=%v, want a redemption at maturity", od.Status, od.ExitTag, od.Short)
	}
	near("face bought", od.Enter.Filled, 100_000)
	near("clean price", od.Enter.Average, 99.5)
	near("redemption price", od.Exit.Average, 100)
	e2eCents(t, "buy commission", od.Ledger().EnterFees.Commission, 5)
	e2eCents(t, "total fee", res.Num("totFee"), 5)
	e2eCents(t, "total profit", res.Num("totProfit"), 2297.20)
	e2eCents(t, "final balance", res.Num("finBalance"), 202_297.20)
}
