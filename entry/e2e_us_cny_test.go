package entry

// Scenario (b): US stocks in a CNY-base account, end to end on both databases.
//
// The venue is the real alpaca adapter offline (market snapshot); the market is `us_stock` (rule profile
// market/rule/profile/profiles/us_stock.yml) with the stocks' own calendar: America/New_York, regular session 09:30-16:00,
// Juneteenth (2024-06-19) closed, stored as a provider calendar. The account counts in CNY (`base_currency: CNY`,
// `fx_rates: USD/CNY: 7`) and holds CNY 1,000,000 and USD 100,000; the stocks settle in USD, a stake given in CNY
// is converted at 7.00.
//
// Everything below is computed by hand from the profile (commission USD 0.005 per share, min 1.00; SEC fee on
// sales 0.0000278 of the notional rounded UP to the cent (from 2024-05-22); FINRA TAF 0.000166 per share on
// sales rounded UP to the cent), not read back from the program:
//
//	AAPL  whole shares, long over the holiday:  CNY 7,000 = USD 1,000 / 100 = 10 shares bought at 100.00 (Mon 06-17),
//	      sold at 110.00 (Thu 06-20). Buy fee 1.00. Sell: commission 1.00, SEC 1,100 x 0.0000278 = 0.03058 -> 0.04,
//	      TAF 10 x 0.000166 = 0.00166 -> 0.01: 1.05.
//	FRAC  fractional shares: CNY 5,000 = USD 714.2857 / 250 = 2.857142 -> 2.857 shares (step 0.001) at 250.00 (Tue 06-18),
//	      sold at 260.00 (Fri 06-21). Buy fee 1.00. Sell 2.857 x 260 = 742.82: commission 1.00, SEC 0.020650 -> 0.03,
//	      TAF 0.000474 -> 0.01.
//	SHRT  short sale (margin account override: short_allowed, margin 50%): 100 shares sold at 200.00 (Mon 06-17), covered
//	      at 190.00 (Tue 06-18). Sell: commission 1.00, SEC 20,000 x 0.0000278 = 0.556 -> 0.56, TAF 100 x 0.000166 =
//	      0.0166 -> 0.02; cover: commission 1.00.
//	REJ   CNY 100 = USD 14.28 buys 0.14 of a 100.00 share: below the whole-share lot, refused as below_lot.

import (
	"fmt"
	"github.com/banbox/banbot/strat/engine"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// e2eUSStock is the market table entry of a US listed stock on the venue (MIC = the run's own listing exchange).
func e2eUSStock(env *e2eEnv, base string, fractional bool) *banexg.Market {
	amountStep, minQty := 1.0, 1.0
	if fractional {
		amountStep, minQty = 0.001, 0.001
	}
	return &banexg.Market{ID: base + env.Tag, Symbol: base + env.Tag, Base: base + env.Tag, Quote: "USD", Settle: "USD",
		Type: banexg.MarketSpot, Spot: true, Asset: banexg.AssetStock, Active: true, ContractSize: 1,
		ExgReal: "X" + env.Tag, TimeZone: "America/New_York",
		Sessions: []banexg.SessionSpec{{Kind: "regular", Start: 9*60 + 30, End: 16 * 60}},
		Stock:    &banexg.StockSpec{LotSize: 1, Fractional: fractional},
		Created:  1_500_000_000_000,
		Precision: &banexg.Precision{Amount: amountStep, Price: 0.01,
			ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize},
		Limits: banexg.MarketLimits{Amount: banexg.LimitRange{Min: minQty, Max: 1e9}}}
}

func nyMS(t *testing.T, at string) int64 {
	t.Helper()
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	v, err := time.ParseInLocation("2006-01-02 15:04", at, loc)
	if err != nil {
		t.Fatal(err)
	}
	return v.UnixMilli()
}

func TestE2EUSStocksCNYAccount(t *testing.T) {
	e2eRun(t, "us_cny", func(env *e2eEnv) *e2eSetup {
		aapl, frac, shrt := e2eUSStock(env, "AAPL", false), e2eUSStock(env, "FRAC", true), e2eUSStock(env, "SHRT", false)
		venue := env.Venue("alpaca", banexg.MarketSpot, aapl, frac, shrt)
		env.SeedCalendar(venue, aapl, 20240101, 20241231, []int32{20240619}, nil)
		inss := env.Seed(venue)
		// SHRT is a margin-account instrument: the master carries the override market/rule/profile/profiles/us_stock.yml documents
		// (short selling allowed, Regulation T margin 50%)
		cur := inss[shrt.Symbol].Clone()
		cur.RuleOverrides = `{tradability: {short_allowed: true}, margin: {mode: rate, rate: 0.5}}`
		if _, err := env.Catalog.Register(env.Ctx, cur); err != nil {
			t.Fatalf("register override: %v", err)
		}
		inss[shrt.Symbol] = env.Catalog.Get(cur.Scope, cur.Symbol)
		from, to := nyMS(t, "2024-06-14 00:00"), nyMS(t, "2024-06-22 00:00")
		day := func(ms int64) string {
			return time.UnixMilli(ms).In(time.FixedZone("EDT", -4*3600)).Format("2006-01-02")
		}
		prices := map[string]map[string]float64{
			aapl.Symbol: {"2024-06-14": 100, "2024-06-17": 100, "2024-06-18": 100, "2024-06-20": 110, "2024-06-21": 110},
			frac.Symbol: {"2024-06-14": 250, "2024-06-17": 250, "2024-06-18": 250, "2024-06-20": 250, "2024-06-21": 260},
			shrt.Symbol: {"2024-06-14": 200, "2024-06-17": 200, "2024-06-18": 190, "2024-06-20": 190, "2024-06-21": 190},
		}
		for symbol, ins := range inss {
			table := prices[symbol]
			bars := env.SessionBars(ins, "1h", from, to, func(ms int64) (o, h, l, c float64) {
				p, ok := table[day(ms)]
				if !ok {
					t.Fatalf("%s: a bar at %s on a day without a price: the calendar lists a day the scenario did not plan", symbol, day(ms))
				}
				return p, p, p, p
			})
			env.InsertBars(ins, "1h", bars)
		}
		type step struct {
			sym, at string
			do      func(s *strat.StratJob)
		}
		var steps []step
		add := func(sym *banexg.Market, at string, do func(s *strat.StratJob)) {
			steps = append(steps, step{sym.Symbol, at, do})
		}
		add(aapl, "2024-06-17 11:30", func(s *strat.StratJob) { _ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "buy", LegalCost: 7000}) })
		add(shrt, "2024-06-17 11:30", func(s *strat.StratJob) {
			_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "short", Short: true, Amount: 100})
		})
		add(shrt, "2024-06-18 10:30", func(s *strat.StratJob) { _ = engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "cover", Dirt: 0}) })
		add(frac, "2024-06-18 11:30", func(s *strat.StratJob) { _ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "buy", LegalCost: 5000}) })
		add(aapl, "2024-06-18 14:30", func(s *strat.StratJob) { _ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "rej", LegalCost: 100}) })
		add(aapl, "2024-06-20 10:30", func(s *strat.StratJob) { _ = engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "sell", Dirt: 0}) })
		add(frac, "2024-06-21 10:30", func(s *strat.StratJob) { _ = engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "sell", Dirt: 0}) })
		ny, _ := time.LoadLocation("America/New_York")
		cfg := fmt.Sprintf(`
markets:
  us: {venue: alpaca, type: spot, profile: us_stock, asset: [stock]}
base_currency: CNY
fx_rates: {USD/CNY: 7}
wallet_amounts: {CNY: 1000000, USD: 100000}
stake_amount: 7000
bt_gap_bars: 5
bt_gap_min_hours: 24
accounts: {default: {leverage: 1}}
run_policy:
  - name: e2e:script
    run_timeframes: [1h]
    pairs: [%s]
`, strings.Join([]string{aapl.Symbol, frac.Symbol, shrt.Symbol}, ", "))
		return &e2eSetup{Config: cfg, TimeStart: "2024-06-17T04:00:00Z", TimeEnd: "2024-06-22T04:00:00Z",
			Script: &strat.TradeStrat{
				Spec: strat.Spec{
					WarmupNum:    1,
					EachMaxLong:  3,
					EachMaxShort: 3,
				},
				Handlers: strat.Handlers{
					OnBar: func(s *strat.StratJob) {
						key := time.UnixMilli(s.Env.TimeStop).In(ny).Format("2006-01-02 15:04")
						for _, st := range steps {
							if st.sym == s.Ins.Symbol && st.at == key {
								st.do(s)
							}
						}
					},
				},
			},
			Checks: func(t *testing.T, res *e2eResult) { checkUSCNY(t, env, res) },
		}
	})
}

func checkUSCNY(t *testing.T, env *e2eEnv, res *e2eResult) {
	t.Helper()
	if len(res.Orders) != 3 {
		t.Fatalf("%d orders, want 3 (AAPL, FRAC, SHRT)", len(res.Orders))
	}
	order := func(base string) *ormo.InOutOrder {
		for _, od := range res.Orders {
			if od.Symbol == base+env.Tag {
				return od
			}
		}
		t.Fatalf("no order of %s", base)
		return nil
	}
	const net = 15_000 // bt_net_cost 15: a fill lands 15 s after the bar open (the order reaches the venue late)
	check := func(name string, od *ormo.InOutOrder, short bool, qty, in, out, inFee, outFee, profit float64, inAt, outAt int64) {
		t.Helper()
		if od.Short != short || od.Status != ormo.InOutStatusFullExit {
			t.Errorf("%s: short=%v status=%d", name, od.Short, od.Status)
		}
		scnQty := func(what string, got, want float64) {
			if math.Abs(got-want) > 1e-9 {
				t.Errorf("%s %s = %v, want %v", name, what, got, want)
			}
		}
		scnQty("quantity", od.Enter.Filled, qty)
		scnQty("exit quantity", od.Exit.Filled, qty)
		scnQty("entry price", od.Enter.Average, in)
		scnQty("exit price", od.Exit.Average, out)
		e2eCents(t, name+" entry fee", od.Enter.Fee, inFee)
		e2eCents(t, name+" exit fee", od.Exit.Fee, outFee)
		e2eCents(t, name+" profit (USD)", od.Profit, profit)
		if od.EnterAt != inAt || od.ExitAt != outAt {
			t.Errorf("%s: entered/exited at %d/%d, want %d/%d", name, od.EnterAt, od.ExitAt, inAt, outAt)
		}
	}
	// fills at the open of the bar after the signal bar (New York wall time): the entry of AAPL and SHRT on
	// Monday 11:30, FRAC Tuesday 11:30; exits AAPL Thursday 10:30 (after the Juneteenth holiday), SHRT Tuesday
	// 10:30, FRAC Friday 10:30
	aapl, frac, shrt := order("AAPL"), order("FRAC"), order("SHRT")
	check("AAPL", aapl, false, 10, 100, 110, 1.00, 1.05, 97.95, nyMS(t, "2024-06-17 11:30"), nyMS(t, "2024-06-20 10:30")+net)
	check("FRAC", frac, false, 2.857, 250, 260, 1.00, 1.04, 26.53, nyMS(t, "2024-06-18 11:30"), nyMS(t, "2024-06-21 10:30")+net)
	check("SHRT", shrt, true, 100, 200, 190, 1.58, 1.00, 997.42, nyMS(t, "2024-06-17 11:30"), nyMS(t, "2024-06-18 10:30")+net)
	// the fee components of the ledger: broker commission and the regulatory fees (SEC + TAF, rounded up per fee)
	fees := func(name string, got ormo.FeeItems, commission, regulatory float64) {
		t.Helper()
		if got.Currency != "USD" {
			t.Errorf("%s fee currency %q, want USD", name, got.Currency)
		}
		e2eCents(t, name+" commission", got.Commission, commission)
		e2eCents(t, name+" regulatory", got.Other, regulatory)
		e2eCents(t, name+" tax", got.Tax, 0)
	}
	fees("AAPL buy", aapl.Ledger().EnterFees, 1.00, 0)
	fees("AAPL sell", aapl.Ledger().ExitFees, 1.00, 0.05)  // SEC 0.03058 -> 0.04, TAF 0.00166 -> 0.01
	fees("FRAC sell", frac.Ledger().ExitFees, 1.00, 0.04)  // SEC 0.02065 -> 0.03, TAF 0.000474 -> 0.01
	fees("SHRT sell", shrt.Ledger().EnterFees, 1.00, 0.58) // SEC 0.556 -> 0.56, TAF 0.0166 -> 0.02
	fees("SHRT cover", shrt.Ledger().ExitFees, 1.00, 0)
	// the report counts in the base currency: USD 1,121.90 of profit and 6.67 of fees at 7.00; the wallet holds
	// CNY 1,000,000 + USD 100,000 x 7 = 1,700,000 before and 1,707,853.30 after
	e2eCents(t, "total profit (CNY)", res.Num("totProfit"), (97.95+26.53+997.42)*7)
	e2eCents(t, "total fee (CNY)", res.Num("totFee"), (2.05+2.04+2.58)*7)
	e2eCents(t, "final balance (CNY)", res.Num("finBalance"), 1_700_000+7_853.30)
	e2eCents(t, "total investment (CNY)", res.Num("totalInvest"), 1_700_000)
	if got := res.Detail["rejectCounts"]; fmt.Sprint(got) != "map[below_lot:1]" {
		t.Errorf("rejectCounts = %v, want map[below_lot:1]", got)
	}
	if got, ok := res.Detail["fxUnavailable"].([]any); !ok || len(got) != 0 {
		t.Errorf("fxUnavailable = %v: the USD totals were not converted", got)
	}
	if res.Num("gapExits") != 0 || res.Num("delistExits") != 0 {
		t.Errorf("gapExits=%v delistExits=%v: the holiday was taken for a data gap", res.Detail["gapExits"], res.Detail["delistExits"])
	}
	// the calendar: no bar of the closed day
	plots, _ := res.Detail["plots"].(map[string]any)
	labels, _ := plots["labels"].([]any)
	if len(labels) == 0 {
		t.Fatal("no plot labels")
	}
	for _, l := range labels {
		if strings.HasPrefix(fmt.Sprint(l), "2024-06-19") {
			t.Fatalf("the run has a bar on the holiday: %v", l)
		}
	}
}
