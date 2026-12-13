package entry

import (
	"fmt"
	"github.com/banbox/banbot/strat/engine"
	"math"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// Scenario (d): China futures with a night session and a continuous contract that rolls automatically, end to end
// on both databases (profile market/rule/profile/profiles/cn_future.yml).
//
// The venue is the data-only tushare adapter, the exchange calendar has the night session 21:00-23:00 (it belongs to
// the NEXT trading day) and the day sessions 09:00-10:15, 10:30-11:30, 13:30-15:00; 1h bars count trading time, so
// the labels of a trading day are 21:00, 22:00 (night), 09:00, 10:00, 11:15 and 14:15. The contracts ag2404 and
// ag2405 and the continuous ag888 are in the market table: multiplier 10 (ContractSize), margin rate 10%, close mode
// close_today, commission per lot CNY 3 to open and to close an earlier day's position, CNY 6 to close today's.
//
// The roll table is derived by the production SyncRollTable from the stored per-contract raw DAILY bars: the
// distribution of volume and open interest has ag2405 leading both from Wednesday 03-06 on (900 > 500 and 800 > 600),
// the decision is taken on that day's close (ag2404 5,000; ag2405 5,100) and takes effect at the first session of
// the next trading day, the night session of 03-06 21:00: the factor of the step is 5000 / 5100.
//
// Run (the strategy signals on ag888; orders, fills and fees live on the actual contract at raw prices):
//
//	Tue 03-05 09:00 bar closes (10:00): 2 lots long, filled at the open of the 10:00 bar: 5,000.
//	Wed 03-06 21:00 (roll bar): the position on ag2404 (yesterday's) is closed at the raw open of that bar 5,002
//	  (exit tag roll, fee 2 x 3 = 6.00); 2 lots open on ag2405 at its raw open 5,100 (fee 6.00).
//	Thu 03-07 09:00 bar closes: the strategy closes; it fills at the 10:00 open 5,120. The position was opened in
//	  the night session of trading day 03-07: close today, fee 2 x 6 = 12.00.
//	ag2404 leg: (5,002 - 5,000) x 10 x 2 = 40.00 - 6 - 6 = 28.00; ag2405 leg: (5,120 - 5,100) x 10 x 2 = 400.00 -
//	6 - 12 = 382.00. Total profit 410.00, fees 30.00, the CNY 1,000,000 wallet ends at 1,000,410.00. (The daily
//	settlement prices of the bars only move cash between the days; the total is unchanged.)

func e2eCNFuture(env *e2eEnv, symbol string, expiry int64, combined bool) *banexg.Market {
	one := 6.0
	return &banexg.Market{ID: symbol + env.Tag, Symbol: symbol + env.Tag, Base: "ag" + env.Tag, Quote: "CNY", Settle: "CNY",
		Type: banexg.MarketLinear, Future: true, Contract: true, Linear: true, Combined: combined, Asset: banexg.AssetFuture, Active: true,
		ContractSize: 10, MarginRate: 0.1, ExgReal: "Z" + env.Tag, TimeZone: "Asia/Shanghai", Product: "ag" + env.Tag,
		Expiry: expiry, Created: 1_500_000_000_000,
		Sessions: []banexg.SessionSpec{{Kind: "night", Start: 21 * 60, End: 23 * 60}, {Kind: "regular", Start: 9 * 60, End: 10*60 + 15},
			{Kind: "regular", Start: 10*60 + 30, End: 11*60 + 30}, {Kind: "regular", Start: 13*60 + 30, End: 15 * 60}},
		Rules: &banexg.TradeRules{CloseMode: banexg.CloseModeTodayFlag},
		FeeSpec: &banexg.FeeSpec{Source: banexg.FeeSourceAccount, Items: []banexg.FeeItem{
			{Type: "commission", Basis: banexg.FeeBasisContract, Rate: 3, CloseToday: &one}}},
		Precision: &banexg.Precision{Amount: 1, Price: 1, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize},
		Limits:    banexg.MarketLimits{Amount: banexg.LimitRange{Min: 1, Max: 1e9}}}
}

func TestE2EChinaFuturesContinuousRoll(t *testing.T) {
	e2eRun(t, "cn_future_roll", func(env *e2eEnv) *e2eSetup {
		am := e2eCNFuture(env, "ag2404", shMS(t, "2024-04-15 15:00"), false)
		bm := e2eCNFuture(env, "ag2405", shMS(t, "2024-05-15 15:00"), false)
		cm := e2eCNFuture(env, "ag888", 0, true)
		venue := env.Venue("tushare", banexg.MarketLinear, am, bm, cm)
		env.SeedCalendar(venue, am, 20240101, 20241231, nil, nil)
		inss := env.Seed(venue)
		a, b, cont := inss[am.Symbol], inss[bm.Symbol], inss[cm.Symbol]
		from, to := shMS(t, "2024-03-01 00:00"), shMS(t, "2024-03-08 00:00")
		day := func(ms int64) string { return time.UnixMilli(ms).In(shLoc).Format("2006-01-02") }
		hm := func(ms int64) string { return time.UnixMilli(ms).In(shLoc).Format("15:04") }
		// raw prices of the contracts by bar label (flat bars except the roll bar)
		type ohlc struct{ o, h, l, c float64 }
		rawPrice := func(ins *orm.Instrument, ms int64) ohlc {
			d, t0 := day(ms), hm(ms)
			p := func(v float64) ohlc { return ohlc{v, v, v, v} }
			if ins.ID == a.ID {
				switch {
				case d < "2024-03-05":
					return p(4990)
				case d == "2024-03-06" && t0 == "21:00":
					return ohlc{5002, 5010, 4995, 5005}
				case d == "2024-03-06" && t0 == "22:00":
					return p(5005)
				case d >= "2024-03-07":
					return p(5010)
				}
				return p(5000)
			}
			switch {
			case d < "2024-03-06" || d == "2024-03-06" && t0 < "21:00":
				return p(5100)
			case d == "2024-03-06" && t0 == "21:00":
				return ohlc{5100, 5110, 5090, 5105}
			case d == "2024-03-06" && t0 == "22:00":
				return p(5105)
			case d == "2024-03-07" && t0 == "09:00":
				return p(5110)
			}
			return p(5120)
		}
		settle := map[string]float64{} // the settlement price of the last bar of a trading day, by contract+label day
		settle[fmt.Sprint(a.ID, "2024-03-05")], settle[fmt.Sprint(a.ID, "2024-03-06")] = 5010, 4995
		for _, ins := range []*orm.Instrument{a, b} {
			bars := env.SessionBars(ins, "1h", from, to, func(ms int64) (o, h, l, c float64) {
				r := rawPrice(ins, ms)
				return r.o, r.h, r.l, r.c
			})
			for i := range bars {
				if hm(bars[i].MS) == "14:15" {
					if s, ok := settle[fmt.Sprint(ins.ID, day(bars[i].MS))]; ok {
						bars[i].Extra = map[string]any{"settle": s}
					}
				}
			}
			env.InsertBars(ins, "1h", bars)
			// daily bars: volume / open interest by day; the close of a day is the day's price
			vol := map[string][2]float64{}
			for _, d := range []string{"2024-03-01", "2024-03-04", "2024-03-05"} {
				vol[d] = map[bool][2]float64{true: {1000, 1000}, false: {400, 400}}[ins.ID == a.ID]
			}
			vol["2024-03-06"] = map[bool][2]float64{true: {500, 600}, false: {900, 800}}[ins.ID == a.ID]
			vol["2024-03-07"] = map[bool][2]float64{true: {300, 300}, false: {1500, 1500}}[ins.ID == a.ID]
			daily := env.SessionBars(ins, "1d", from, to, func(ms int64) (o, h, l, c float64) {
				v := 5000.0
				if ins.ID == b.ID {
					v = 5100
				}
				return v, v, v, v
			})
			for i := range daily {
				v, ok := vol[day(daily[i].MS)]
				if !ok {
					t.Fatalf("no volume planned for the daily bar of %s", day(daily[i].MS))
				}
				daily[i].V, daily[i].Extra = v[0], map[string]any{"oi": v[1]}
			}
			env.InsertBars(ins, "1d", daily)
		}
		// the roll table through the production derivation
		q, release := env.QueriesOn(venue)
		defer release()
		res, serr := download.On(q).SyncRollTable(env.Ctx, cont, orm.RollRule{Kind: orm.RollKindLead, LeadDays: 1})
		if serr != nil {
			t.Fatalf("SyncRollTable: %v", serr)
		}
		if len(res.Added) != 2 || len(res.Conflicts) != 0 {
			t.Fatalf("roll table points = %+v conflicts = %+v", res.Added, res.Conflicts)
		}
		first, second := res.Added[0], res.Added[1]
		if first.SubID != a.ID || first.Factor != 1 {
			t.Errorf("first roll point = %+v, want ag2404 at factor 1", first)
		}
		if want := shMS(t, "2024-03-06 21:00"); second.SubID != b.ID || second.StartMS != want || math.Abs(second.Factor-5000.0/5100.0) > 1e-12 {
			t.Errorf("roll point = %+v, want ag2405 from the night session 2024-03-06 21:00 (%d) at factor 5000/5100", second, want)
		}
		key := func(ms int64) string { return time.UnixMilli(ms).In(shLoc).Format("2006-01-02 15:04") }
		cfg := fmt.Sprintf(`
markets:
  cnf: {data: tushare, type: linear, profile: cn_future, asset: [future], roll: {rule: lead, lead_days: 1}}
base_currency: CNY
wallet_amounts: {CNY: 1000000}
stake_amount: 100000
accounts: {default: {leverage: 1}}
run_policy:
  - name: e2e:script
    run_timeframes: [1h]
    pairs: [%s]
    roll: auto
`, cont.Symbol)
		return &e2eSetup{Config: cfg, TimeStart: "2024-03-04T16:00:00Z", TimeEnd: "2024-03-07T16:00:00Z",
			Script: &strat.TradeStrat{
				Spec: strat.Spec{
					WarmupNum:    3,
					EachMaxLong:  3,
					EachMaxShort: 3,
				},
				Handlers: strat.Handlers{
					OnBar: func(s *strat.StratJob) {
						if s.IsWarmUp() {
							return
						}
						switch key(s.Env.TimeStop) {
						case "2024-03-05 10:00":
							_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "long", Amount: 2})
						case "2024-03-07 10:00":
							_ = engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "exit"})
						}
					},
				},
			},
			Checks: func(t *testing.T, res *e2eResult) { checkCNFutureRoll(t, env, res) },
		}
	})
}

func checkCNFutureRoll(t *testing.T, env *e2eEnv, res *e2eResult) {
	t.Helper()
	if len(res.Orders) != 2 {
		t.Fatalf("%d orders, want 2 (the ag2404 leg and the ag2405 leg):\n%s", len(res.Orders), res.Dump)
	}
	near := func(name string, got, want float64) {
		t.Helper()
		if math.Abs(got-want) > 1e-9 {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}
	atLabel := func(name string, got int64, label string) {
		t.Helper()
		if d := got - shMS(t, label); d < 0 || d >= 60_000 {
			t.Errorf("%s at %s, want %s", name, time.UnixMilli(got).In(shLoc).Format("2006-01-02 15:04:05"), label)
		}
	}
	var old, nw *ormo.InOutOrder
	for _, od := range res.Orders {
		switch od.Symbol {
		case "ag2404" + env.Tag:
			old = od
		case "ag2405" + env.Tag:
			nw = od
		}
	}
	if old == nil || nw == nil {
		t.Fatalf("orders by contract: %v", res.Orders)
	}
	for _, od := range []*ormo.InOutOrder{old, nw} {
		if od.Short || od.Status != ormo.InOutStatusFullExit || od.SignalSymbol() != "ag888"+env.Tag {
			t.Errorf("%s: short=%v status=%d signal=%s", od.Symbol, od.Short, od.Status, od.SignalSymbol())
		}
		if od.EnterTag != "long" {
			t.Errorf("%s enter tag %q", od.Symbol, od.EnterTag)
		}
	}
	fee := func(name string, got ormo.FeeItems, commission float64) {
		t.Helper()
		e2eCents(t, name+" commission", got.Commission, commission)
		e2eCents(t, name+" other", got.Tax+got.Transfer+got.Exchange+got.Other, 0)
	}
	// ag2404 leg
	near("old quantity", old.Enter.Filled, 2)
	near("old entry price", old.Enter.Average, 5000)
	near("old exit price (raw open of the roll bar)", old.Exit.Average, 5002)
	if old.ExitTag != "roll" {
		t.Errorf("old exit tag %q, want roll", old.ExitTag)
	}
	fee("old open", old.Ledger().EnterFees, 6)
	fee("old close (yesterday)", old.Ledger().ExitFees, 6)
	e2eCents(t, "old profit", old.Profit, 28)
	atLabel("old entry fill", old.Enter.UpdateAt, "2024-03-05 10:00")
	atLabel("old exit fill", old.Exit.UpdateAt, "2024-03-06 21:00")
	// ag2405 leg
	near("new quantity", nw.Enter.Filled, 2)
	near("new entry price (raw open of the roll bar)", nw.Enter.Average, 5100)
	near("new exit price", nw.Exit.Average, 5120)
	if nw.ExitTag != "exit" {
		t.Errorf("new exit tag %q, want exit", nw.ExitTag)
	}
	fee("new open", nw.Ledger().EnterFees, 6)
	fee("new close (today)", nw.Ledger().ExitFees, 12)
	e2eCents(t, "new profit", nw.Profit, 382)
	atLabel("new entry fill", nw.Enter.UpdateAt, "2024-03-06 21:00")
	atLabel("new exit fill", nw.Exit.UpdateAt, "2024-03-07 10:00")
	if legs := nw.Ledger().Legs; len(legs) != 2 || legs[0].Offset != "open" || legs[1].Offset != "close_today" {
		t.Errorf("new legs = %+v, want open then close_today", legs)
	}
	if legs := old.Ledger().Legs; len(legs) != 2 || legs[1].Offset != "close_yesterday" {
		t.Errorf("old legs = %+v, want open then close_yesterday", legs)
	}
	e2eCents(t, "total profit", res.Num("totProfit"), 410)
	e2eCents(t, "total fee", res.Num("totFee"), 30)
	e2eCents(t, "final balance", res.Num("finBalance"), 1_000_410)
	if res.Num("gapExits") != 0 || res.Num("delistExits") != 0 {
		t.Errorf("gapExits=%v delistExits=%v", res.Detail["gapExits"], res.Detail["delistExits"])
	}
}
