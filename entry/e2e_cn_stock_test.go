package entry

// Scenario (c): China A-shares end to end on both databases (profile market/rule/profile/profiles/cn_stock.yml).
//
// The venue is the data-only tushare adapter (the paper venue fills), the market `cn` has the A-share calendar
// (Asia/Shanghai 09:30-11:30 + 13:00-15:00, stored as a provider calendar). 1h bars therefore carry the labels
// 09:30, 10:30, 13:00 and 14:00; an order placed at a bar close fills at the open of the next bar.
//
// The profile (computed by hand below, nothing is read back from the program): lots of 100 shares, T+1
// (sell_lock_days 1), commission 0.025% with a CNY 5 minimum, stamp duty 0.05% on sales only (the rate from
// 2023-08-28), transfer fee 0.001% on both sides (from 2022-04-29), every component rounded to the cent.
//
//	T1 (plain T+1 / lot / stamp duty): CNY 10,550 at 10.00 = 1,055 shares -> 1,000 bought (lot 100) at 10.00 on Monday
//	   03-04. A sale the same afternoon is refused (not_sellable). Sold on Tuesday at 10.40.
//	   buy 10,000.00: commission max(2.50, 5.00) = 5.00, transfer 0.10 -> 5.10
//	   sell 10,400.00: commission 5.00, stamp duty 5.20, transfer 0.104 -> 0.10 -> 10.30; profit 400 - 15.40 = 384.60
//	LU (limit up, dividend, split): a buy limit 11.00 for 600 shares is placed Wednesday 03-06 at 11:30; the 13:00 and
//	   14:00 bars trade at 11.00 = the upper limit of the day (limit_up column): no fill. Thursday the band is 12.10:
//	   it fills at 11.00. buy 6,600.00: commission 5.00, transfer 0.066 -> 0.07 -> 5.07.
//	   Cash dividend 0.50 per share, ex Friday 03-08, paid Monday 03-11: 600 x 0.50 = 300.00. 2-for-1 split ex
//	   Tuesday 03-12: 1,200 shares at an average of 5.50. Sold Tuesday 10:30 at 5.60: 6,720.00: commission 5.00,
//	   stamp duty 3.36, transfer 0.0672 -> 0.07 -> 8.43. profit 6,720 - 6,600 + 300 - 5.07 - 8.43 = 406.50.
//	   The bars are stored raw; corp_action and adj_factors (cumulative backward factor 11/10.5 at the dividend, x2 and
//	   share 2 at the split) are written by the production writers. The strategy sees forward-adjusted prices
//	   (the bar before an ex-date is replayed in the new price space), the orders execute at raw prices.
//	QS (examples:quality_stock, valuation fundamentals through the fin tables): skip_open 90 minutes, stake CNY 10,000.
//	   The report of 03-01 18:00 is good (roe 0.15, pe 20): the bar 10:30 of Monday ends 120 minutes after the open and
//	   buys; 10,000 / 8.00 = 1,250 -> 1,200 shares at 8.00 (Monday 13:00). The shares are T+1 locked on the closing
//	   bar. On Tuesday 03-05 at 12:00 a report with roe 0.04 is published: the 13:00 bar (ends 14:00) sells at the
//	   next bar open 8.50. buy 9,600.00: commission 5.00, transfer 0.096 -> 0.10 -> 5.10. sell 10,200.00:
//	   commission 5.00, stamp 5.10, transfer 0.102 -> 0.10 -> 10.20; profit 600 - 15.30 = 584.70.
//
// Report: profit 384.60 + 406.50 + 584.70 = 1,375.80, fees 15.40 + 13.50 + 15.30 = 44.20; the wallet CNY 1,000,000
// ends at 1,001,375.80 (all sales are settled by the end).

import (
	"fmt"
	"github.com/banbox/banbot/strat/engine"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/adjust"

	"github.com/banbox/banbot/orm"
	ormFin "github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

func e2eCNStock(env *e2eEnv, base string) *banexg.Market {
	return &banexg.Market{ID: base + env.Tag, Symbol: base + env.Tag, Base: base + env.Tag, Quote: "CNY", Settle: "CNY",
		Type: banexg.MarketSpot, Spot: true, Asset: banexg.AssetStock, Active: true, ContractSize: 1,
		ExgReal: "Y" + env.Tag, TimeZone: "Asia/Shanghai",
		Sessions: []banexg.SessionSpec{{Kind: "regular", Start: 9*60 + 30, End: 11*60 + 30}, {Kind: "regular", Start: 13 * 60, End: 15 * 60}},
		Stock:    &banexg.StockSpec{LotSize: 100}, Created: 1_500_000_000_000,
		Precision: &banexg.Precision{Amount: 1, Price: 0.01, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize},
		Limits:    banexg.MarketLimits{Amount: banexg.LimitRange{Min: 100, Max: 1e9}}}
}

var shLoc = func() *time.Location {
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		panic(err)
	}
	return loc
}()

// shMS is the unix ms of a Shanghai wall time "YYYY-MM-DD HH:MM".
func shMS(t *testing.T, at string) int64 {
	t.Helper()
	v, err := time.ParseInLocation("2006-01-02 15:04", at, shLoc)
	if err != nil {
		t.Fatal(err)
	}
	return v.UnixMilli()
}

type cnObs struct {
	endMS int64
	close float64
	warm  bool
}

func TestE2EAShares(t *testing.T) {
	e2eRun(t, "a_shares", func(env *e2eEnv) *e2eSetup {
		t1m, lum, qsm := e2eCNStock(env, "T1"), e2eCNStock(env, "LU"), e2eCNStock(env, "QS")
		venue := env.Venue("tushare", banexg.MarketSpot, t1m, lum, qsm)
		// 2024-03-04 .. 03-13 are all trading days (03-09/10 weekend)
		env.SeedCalendar(venue, t1m, 20240101, 20241231, nil, nil)
		inss := env.Seed(venue)
		t1, lu, qs := inss[t1m.Symbol], inss[lum.Symbol], inss[qsm.Symbol]
		from, to := shMS(t, "2024-02-29 00:00"), shMS(t, "2024-03-14 00:00")
		dayHM := func(ms int64) (string, string) {
			s := time.UnixMilli(ms).In(shLoc).Format("2006-01-02 15:04")
			return s[:10], s[11:]
		}
		type px struct{ p, up, down float64 }
		luTable := map[string]px{ // the day's raw price and its limit band (10% of the previous close)
			"2024-02-29": {10, 11, 9}, "2024-03-01": {10, 11, 9}, "2024-03-04": {10, 11, 9}, "2024-03-05": {10, 11, 9},
			"2024-03-06": {10, 11, 9}, "2024-03-07": {11, 12.1, 9.9}, "2024-03-08": {10.5, 11.55, 9.45},
			"2024-03-11": {10.5, 11.55, 9.45}, "2024-03-12": {5.6, 5.78, 4.73}, "2024-03-13": {5.6, 6.16, 5.04},
		}
		priceOf := func(ins *orm.Instrument) func(ms int64) (o, h, l, c float64) {
			return func(ms int64) (o, h, l, c float64) {
				day, hm := dayHM(ms)
				p := 0.0
				switch ins.Symbol {
				case t1.Symbol:
					p = 10
					if day >= "2024-03-05" {
						p = 10.4
					}
				case lu.Symbol:
					p = luTable[day].p
					if day == "2024-03-06" && hm >= "13:00" {
						p = 11 // locked at the upper limit for the afternoon
					}
					if day == "2024-03-12" && hm == "09:30" {
						p = 5.25 // the first bar after the split
					}
				case qs.Symbol:
					p = 8
					if day == "2024-03-05" && hm == "14:00" || day > "2024-03-05" {
						p = 8.5
					}
				}
				return p, p, p, p
			}
		}
		for _, ins := range []*orm.Instrument{t1, lu, qs} {
			bars := env.SessionBars(ins, "1h", from, to, priceOf(ins))
			if ins.Symbol == lu.Symbol {
				for i := range bars {
					day, _ := dayHM(bars[i].MS)
					bars[i].Extra = map[string]any{"limit_up": luTable[day].up, "limit_down": luTable[day].down}
				}
			}
			env.InsertBars(ins, "1h", bars)
		}
		// the dividend and the split of LU through the production writers
		divEx, divPay, splitEx := shMS(t, "2024-03-08 00:00"), shMS(t, "2024-03-11 00:00"), shMS(t, "2024-03-12 00:00")
		q, release := env.Queries()
		defer release()
		f1 := 11.0 / 10.5
		if _, err := adjust.On(q).AppendAdjFactors(env.Ctx, lu.ID, []orm.AdjPoint{{StartMS: divEx, Factor: f1, Share: 1}, {StartMS: splitEx, Factor: f1 * 2, Share: 2}}); err != nil {
			t.Fatalf("adj factors: %v", err)
		}
		if _, err := adjust.On(q).SaveCorpActions(env.Ctx, []*orm.CorpAction{
			{Sid: lu.ID, ExMS: divEx, Type: "dividend", Cash: 0.5, Currency: "CNY", PayMS: divPay},
			{Sid: lu.ID, ExMS: splitEx, Type: "split", Ratio: 2}}); err != nil {
			t.Fatalf("corp actions: %v", err)
		}
		// fundamentals of QS: a good report before the run, a bad one at noon of Tuesday 03-05
		fin := func(at string, roe, pe float64) *ormFin.FinRow {
			ms := shMS(t, at)
			return &ormFin.FinRow{Sid: qs.ID, PubMS: ms, PeriodEnd: ms, Period: ormFin.FinPeriodDaily, Currency: "CNY", Items: map[string]float64{"roe": roe, "pe_ttm": pe}}
		}
		if _, err := ormFin.On(q).SaveFinReports(env.Ctx, ormFin.FinValuation, qs.ID, []*ormFin.FinRow{fin("2024-03-01 18:00", 0.15, 20), fin("2024-03-05 12:00", 0.04, 20)}, shMS(t, "2024-03-01 18:00")); err != nil {
			t.Fatalf("fin reports: %v", err)
		}

		var obs []cnObs
		key := func(ms int64) string { return time.UnixMilli(ms).In(shLoc).Format("2006-01-02 15:04") }
		type step struct {
			sym, at string
			do      func(s *strat.StratJob)
		}
		steps := []step{
			{t1.Symbol, "2024-03-04 10:30", func(s *strat.StratJob) { _ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "buy", LegalCost: 10_550}) }},
			{t1.Symbol, "2024-03-04 14:00", func(s *strat.StratJob) { _ = engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "same_day", Dirt: 0}) }},
			{t1.Symbol, "2024-03-05 10:30", func(s *strat.StratJob) { _ = engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "next_day", Dirt: 0}) }},
			{lu.Symbol, "2024-03-06 11:30", func(s *strat.StratJob) {
				_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "limit", Limit: 11, Amount: 600})
			}},
			{lu.Symbol, "2024-03-12 10:30", func(s *strat.StratJob) { _ = engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "after_split", Dirt: 0}) }},
		}
		cfg := fmt.Sprintf(`
markets:
  cn: {data: tushare, type: spot, profile: cn_stock}
base_currency: CNY
wallet_amounts: {CNY: 1000000}
stake_amount: 10000
accounts: {default: {leverage: 1}}
run_policy:
  - name: e2e:script
    run_timeframes: [1h]
    pairs: [%s]
  - name: examples:quality_stock
    run_timeframes: [1h]
    pairs: [%s]
    params: {skip_open: 90}
`, strings.Join([]string{t1.Symbol, lu.Symbol}, ", "), qs.Symbol)
		return &e2eSetup{Config: cfg, TimeStart: "2024-03-03T16:00:00Z", TimeEnd: "2024-03-13T16:00:00Z",
			Script: &strat.TradeStrat{
				Spec: strat.Spec{
					WarmupNum:    4,
					EachMaxLong:  3,
					EachMaxShort: 3,
				},
				Handlers: strat.Handlers{
					OnBar: func(s *strat.StratJob) {
						if s.Ins.Symbol == lu.Symbol {
							obs = append(obs, cnObs{endMS: s.Env.TimeStop, close: s.Env.Close.Get(0), warm: s.IsWarmUp()})
						}
						if s.IsWarmUp() {
							return
						}
						for _, st := range steps {
							if st.sym == s.Ins.Symbol && st.at == key(s.Env.TimeStop) {
								st.do(s)
							}
						}
					},
				},
			},
			Checks: func(t *testing.T, res *e2eResult) { checkAShares(t, env, res, obs) },
		}
	})
}

func checkAShares(t *testing.T, env *e2eEnv, res *e2eResult, obs []cnObs) {
	t.Helper()
	if len(res.Orders) != 3 {
		t.Fatalf("%d orders, want 3 (T1, LU, QS)", len(res.Orders))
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
	near := func(name string, got, want float64) {
		t.Helper()
		if math.Abs(got-want) > 1e-9 {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}
	// fill times: the bar label of the fill (+ the simulated latency below one minute)
	at := func(name string, got int64, label string) {
		t.Helper()
		if d := got - shMS(t, label); d < 0 || d >= 60_000 {
			t.Errorf("%s at %s, want %s", name, time.UnixMilli(got).In(shLoc).Format("2006-01-02 15:04:05"), label)
		}
	}
	fees := func(name string, got ormo.FeeItems, commission, stamp, transfer float64) {
		t.Helper()
		if got.Currency != "CNY" {
			t.Errorf("%s fee currency %q", name, got.Currency)
		}
		e2eCents(t, name+" commission", got.Commission, commission)
		e2eCents(t, name+" stamp duty", got.Tax, stamp)
		e2eCents(t, name+" transfer", got.Transfer, transfer)
		e2eCents(t, name+" other", got.Other+got.Exchange, 0)
	}
	t1, lu, qs := order("T1"), order("LU"), order("QS")
	for _, od := range []*ormo.InOutOrder{t1, lu, qs} {
		if od.Short || od.Status != ormo.InOutStatusFullExit {
			t.Errorf("%s: short=%v status=%d", od.Symbol, od.Short, od.Status)
		}
	}
	// T1
	near("T1 quantity", t1.Enter.Filled, 1000)
	near("T1 sold", t1.Exit.Filled, 1000)
	near("T1 buy price", t1.Enter.Average, 10)
	near("T1 sell price", t1.Exit.Average, 10.4)
	fees("T1 buy", t1.Ledger().EnterFees, 5.00, 0, 0.10)
	fees("T1 sell", t1.Ledger().ExitFees, 5.00, 5.20, 0.10)
	e2eCents(t, "T1 buy fee", t1.Enter.Fee, 5.10)
	e2eCents(t, "T1 sell fee", t1.Exit.Fee, 10.30)
	e2eCents(t, "T1 profit", t1.Profit, 384.60)
	at("T1 entry", t1.EnterAt, "2024-03-04 10:30")
	if t1.ExitTag != "next_day" {
		t.Errorf("T1 exit tag %q", t1.ExitTag)
	}
	at("T1 exit", t1.ExitAt, "2024-03-05 10:30")
	// LU: no fill during the lock (Wednesday afternoon), filled on Thursday 03-07 at the first bar
	near("LU quantity", lu.Enter.Amount, 1200) // restated by the split
	near("LU bought (restated)", lu.Enter.Filled, 1200)
	near("LU average (restated)", lu.Enter.Average, 5.5)
	near("LU sold", lu.Exit.Filled, 1200)
	near("LU sell price", lu.Exit.Average, 5.6)
	if lu.Enter.UpdateAt < shMS(t, "2024-03-07 09:30") || lu.Enter.UpdateAt >= shMS(t, "2024-03-07 10:30") {
		t.Errorf("LU entered at %s, want the first bar of 2024-03-07 (limit up lock on 03-06)", time.UnixMilli(lu.Enter.UpdateAt).In(shLoc))
	}
	fees("LU buy", lu.Ledger().EnterFees, 5.00, 0, 0.07)
	fees("LU sell", lu.Ledger().ExitFees, 5.00, 3.36, 0.07)
	e2eCents(t, "LU dividend income", lu.Ledger().Income, 300)
	e2eCents(t, "LU profit", lu.Profit, 406.50)
	at("LU exit", lu.ExitAt, "2024-03-12 10:30")
	// QS
	near("QS quantity", qs.Enter.Filled, 1200)
	near("QS buy price", qs.Enter.Average, 8)
	near("QS sell price", qs.Exit.Average, 8.5)
	fees("QS buy", qs.Ledger().EnterFees, 5.00, 0, 0.10)
	fees("QS sell", qs.Ledger().ExitFees, 5.00, 5.10, 0.10)
	e2eCents(t, "QS profit", qs.Profit, 584.70)
	at("QS entry fill", qs.Enter.UpdateAt, "2024-03-04 13:00")
	at("QS exit", qs.ExitAt, "2024-03-05 14:00")
	if qs.ExitTag != "quality_lost" {
		t.Errorf("QS exit tag %q, want quality_lost", qs.ExitTag)
	}
	// the report
	e2eCents(t, "total profit", res.Num("totProfit"), 1375.80)
	e2eCents(t, "total fee", res.Num("totFee"), 44.20)
	e2eCents(t, "final balance", res.Num("finBalance"), 1_001_375.80)
	if got := fmt.Sprint(res.Detail["rejectCounts"]); !strings.Contains(got, "not_sellable:1") {
		t.Errorf("rejectCounts = %v, want one not_sellable (the same-day sale of T1)", got)
	}
	if res.Num("gapExits") != 0 || res.Num("delistExits") != 0 {
		t.Errorf("gapExits=%v delistExits=%v: a weekend was taken for a data gap", res.Detail["gapExits"], res.Detail["delistExits"])
	}
	// forward-adjusted signals: live bars carry the raw price of the moment, the replay after an ex-date
	// shows the earlier bars in the new price space
	closeOf := func(bar string, warm bool, nth int) float64 {
		end := shMS(t, bar) + 3600_000
		n := 0
		for _, o := range obs {
			if o.endMS == end && o.warm == warm {
				if n == nth {
					return o.close
				}
				n++
			}
		}
		return math.NaN()
	}
	near("live close of 03-07 14:00 (raw)", closeOf("2024-03-07 14:00", false, 0), 11)
	near("replayed close of 03-07 14:00 after the dividend (11 x 10.5/11)", closeOf("2024-03-07 14:00", true, 0), 10.5)
	near("live close of 03-11 14:00 (raw)", closeOf("2024-03-11 14:00", false, 0), 10.5)
	near("replayed close of 03-11 14:00 after the split (10.5 x 0.5)", closeOf("2024-03-11 14:00", true, 0), 5.25)
}
