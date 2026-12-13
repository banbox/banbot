package biz

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/orm"
	ormFin "github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"

	_ "github.com/banbox/banbot/strat/examples"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// ---- the example strategies on the real back-test path ----
//
// ma_cross (strat/examples) runs UNCHANGED on a crypto spot, a US stock and an A-share market: only the
// scenario setup (instrument, calendar, base currency, FX rates, stake) differs, as it would in the
// configuration. The closes below give a golden cross at bar 6 (long entry), a death cross at bar 8 (long
// exit, short entry where short selling is allowed) and a flat tail.

var maCrossCloses = []float64{10, 10, 10, 10, 9, 8, 12, 14, 4, 4, 4, 4}

var maCrossParams = map[string]float64{"fast": 2, "slow": 4}

// cryptoBarTimes are consecutive hours, a stock day has its own bar starts.
func scnBarTimes(days []string, starts []string) []string {
	var out []string
	for _, d := range days {
		for _, s := range starts {
			out = append(out, d+" "+s)
		}
	}
	return out
}

func scnCryptoMA(t *testing.T) *scnEnv {
	return newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{{Symbol: "BTC/USDT", Asset: banexg.AssetCrypto, Kind: orm.KindSpot, Base: "BTC", Quote: "USDT", Settle: "USDT",
			Multiplier: 1, Tick: 0.01, Lot: 0.001, MinQty: 0.001, Fractional: true,
			Rules: orm.InsRules{QtyStep: 0.001, MinNotional: 5}, Fees: orm.InsFees{RatesKnown: true}}},
		TF: "1h", Base: "USDT", Wallet: map[string]float64{"USDT": 10_000}, Stake: 1000,
		Strat: "examples:ma_cross", Params: maCrossParams,
	})
}

// A US stock in a CNY account: USD 2,000 at the fixed rate 7. shortable switches the margin-account override.
func scnUSStockMA(t *testing.T, shortable bool) *scnEnv {
	cal := scnTemplateCalendar(t, "America/New_York", calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 16 * 60})
	ins := &orm.Instrument{Symbol: "AAPL", Asset: banexg.AssetStock, Kind: orm.KindSpot, Base: "AAPL", Quote: "USD", Settle: "USD",
		Multiplier: 1, Lot: 1, CalendarID: "XNYS", TZ: "America/New_York", Rules: orm.InsRules{QtyStep: 1}}
	if shortable {
		ins.RuleOverrides = `{tradability: {short_allowed: true}, margin: {mode: rate, rate: 0.5}}`
	}
	return newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{ins},
		Calendars:   map[string]*calendar.Calendar{"XNYS": cal},
		TZ:          "America/New_York", TF: "1h", Base: "CNY", Stake: 14_000,
		Wallet:  map[string]float64{"CNY": 1_000_000, "USD": 100_000},
		FxRates: map[string]float64{"USD/CNY": 7},
		Strat:   "examples:ma_cross", Params: maCrossParams,
	})
}

func scnAShareMA(t *testing.T, stake float64) *scnEnv {
	cal := scnTemplateCalendar(t, "Asia/Shanghai",
		calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
		calendar.Template{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60})
	return newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{{Symbol: "600000", Asset: banexg.AssetStock, Kind: orm.KindSpot, Base: "600000", Quote: "CNY", Settle: "CNY",
			Multiplier: 1, Tick: 0.01, Lot: 100, CalendarID: "XSHG", TZ: "Asia/Shanghai", Rules: orm.InsRules{QtyStep: 1}}},
		Calendars: map[string]*calendar.Calendar{"XSHG": cal},
		TZ:        "Asia/Shanghai", TF: "1h", Base: "CNY", Wallet: map[string]float64{"CNY": 100_000}, Stake: stake,
		Strat: "examples:ma_cross", Params: maCrossParams,
	})
}

func (e *scnEnv) feedCloses(times []string, closes []float64) {
	e.t.Helper()
	for i, c := range closes {
		e.feed(scnBar{At: times[i], C: c})
	}
}

func TestMACrossCryptoSpotLongOnly(t *testing.T) {
	env := scnCryptoMA(t)
	times := make([]string, len(maCrossCloses))
	start := time.Date(2024, 3, 5, 0, 0, 0, 0, time.UTC)
	for i := range times {
		times[i] = start.Add(time.Duration(i) * time.Hour).Format("2006-01-02 15:04")
	}
	env.feedCloses(times, maCrossCloses)
	// USDT 1,000 at 14.00 = 71.428 (step 0.001); the long exits at the open after the death cross; a spot market
	// does not allow a short: the strategy never sends one, so there is nothing to reject.
	hist := env.history()
	if len(hist) != 1 || len(env.openOrders()) != 0 {
		t.Fatalf("orders: history %d open %d", len(hist), len(env.openOrders()))
	}
	od := hist[0]
	if od.Short || od.Status != ormo.InOutStatusFullExit || od.ExitTag != "ma_down" || od.EnterTag != "ma_up" {
		t.Fatalf("order %+v", od)
	}
	scnExact(t, "quantity", od.Enter.Filled, 71.428)
	scnExact(t, "entry price", od.Enter.Average, 14)
	scnExact(t, "exit price", od.Exit.Average, 4)
	if got := env.rejectReasons(); len(got) != 0 {
		t.Fatalf("rejections %v", got)
	}
}

func TestMACrossUSStockInACNYAccount(t *testing.T) {
	times := scnBarTimes([]string{"2024-06-03", "2024-06-04"}, []string{"10:00", "11:00", "12:00", "13:00", "14:00", "15:00"})
	t.Run("margin account may short", func(t *testing.T) {
		env := scnUSStockMA(t, true)
		env.feedCloses(times, maCrossCloses)
		hist, open := env.history(), env.openOrders()
		if len(hist) != 1 || len(open) != 1 {
			t.Fatalf("orders: history %d open %d", len(hist), len(open))
		}
		// CNY 14,000 = USD 2,000 at 7: 142 shares at 14.00, sold at 4.00
		long := hist[0]
		scnExact(t, "long quantity", long.Enter.Filled, 142)
		scnExact(t, "exit price", long.Exit.Average, 4)
		if long.ExitTag != "ma_down" {
			t.Fatalf("long exit tag %q", long.ExitTag)
		}
		// the death cross also opens the short: USD 2,000 at 4.00 = 500 shares
		short := open[0]
		if !short.Short || short.EnterTag != "ma_down" || short.Status != ormo.InOutStatusFullEnter {
			t.Fatalf("short %+v", short)
		}
		scnExact(t, "short quantity", short.Enter.Filled, 500)
		x := env.ledger().Exposure(1)
		scnExact(t, "ledger short", x.Short, 500)
		scnExact(t, "ledger long", x.Long, 0)
		if got := env.rejectReasons(); len(got) != 0 {
			t.Fatalf("rejections %v", got)
		}
	})
	t.Run("cash account never sends a short", func(t *testing.T) {
		env := scnUSStockMA(t, false)
		env.feedCloses(times, maCrossCloses)
		if hist := env.history(); len(hist) != 1 || len(env.openOrders()) != 0 {
			t.Fatalf("orders: history %d open %d", len(hist), len(env.openOrders()))
		}
		if got := env.rejectReasons(); len(got) != 0 {
			t.Fatalf("rejections %v (the strategy must not try a short where Rules().ShortAllowed is false)", got)
		}
	})
}

func TestMACrossAShareLotsAndT1(t *testing.T) {
	times := scnBarTimes([]string{"2024-03-04", "2024-03-05", "2024-03-06", "2024-03-07"}, []string{"10:00", "13:00", "14:00"})
	t.Run("T+1 refuses the same-day exit, the next day sells", func(t *testing.T) {
		env := scnAShareMA(t, 10_000)
		env.feedCloses(times, maCrossCloses)
		// CNY 10,000 at 14.00 = 714 shares: 700 (lot 100). The golden cross is bar 6 (03-06 10:00), the fill bar 7.
		// Bar 8 (03-06 14:00) is bearish on the buy day: the exit is refused as not_sellable. It is retried
		// on bar 9 (03-07 10:00) and fills at the open of bar 10.
		if got := env.rejectReasons(); !reflect.DeepEqual(got, []string{"not_sellable"}) {
			t.Fatalf("rejections %v, want [not_sellable]", got)
		}
		if r := env.rejections()[0]; r.Enter || r.Short || r.Tag != "ma_up" {
			t.Fatalf("rejection %+v", r)
		}
		hist := env.history()
		if len(hist) != 1 || len(env.openOrders()) != 0 {
			t.Fatalf("orders: history %d open %d", len(hist), len(env.openOrders()))
		}
		od := hist[0]
		scnExact(t, "quantity", od.Enter.Filled, 700)
		scnExact(t, "entry price", od.Enter.Average, 14)
		scnExact(t, "exit price", od.Exit.Average, 4)
		if od.ExitTag != "ma_down" || !scnAt(env, od.Exit.CreateAt, "2024-03-07 13:00") {
			t.Fatalf("exit tag %q created %s", od.ExitTag, time.UnixMilli(od.Exit.CreateAt).In(env.loc))
		}
		if got := env.deps.Strategies.RejectCounts()["not_sellable"]; got != 1 {
			t.Fatalf("RejectCounts %v", env.deps.Strategies.RejectCounts())
		}
	})
	t.Run("a stake below one lot is refused with below_lot", func(t *testing.T) {
		env := scnAShareMA(t, 500) // 500 / 14.00 = 35 shares
		env.feedCloses(times, maCrossCloses)
		if got := env.rejectReasons(); !reflect.DeepEqual(got, []string{"below_lot"}) {
			t.Fatalf("rejections %v, want [below_lot]", got)
		}
		if r := env.rejections()[0]; !r.Enter || r.Cost != 500 {
			t.Fatalf("rejection %+v", r)
		}
		if len(env.history())+len(env.openOrders()) != 0 {
			t.Fatal("an order exists")
		}
	})
}

// ---- quality_stock with a fake fundamentals feed ----

// finFake serves the valuation statement from rows held in memory, like storage.Queries.LoadFinTimelines.
type finFake struct {
	rows map[int32][]*ormFin.FinRow
}

func (f *finFake) valuation(sid int32, at time.Time, roe, pe float64) {
	if f.rows == nil {
		f.rows = map[int32][]*ormFin.FinRow{}
	}
	ms := at.UnixMilli()
	f.rows[sid] = append(f.rows[sid], &ormFin.FinRow{Sid: sid, PubMS: ms, PeriodEnd: ms, Period: ormFin.FinPeriodDaily, Currency: "CNY",
		Items: map[string]float64{"roe": roe, "pe_ttm": pe}})
}

func (f *finFake) load(_ context.Context, opts ormFin.FinLoadOptions) (map[int32]*ormFin.FinTimeline, *errs.Error) {
	out := map[int32]*ormFin.FinTimeline{}
	if opts.Statement != ormFin.FinValuation {
		return out, nil
	}
	for _, sid := range opts.Sids {
		var rows []*ormFin.FinRow
		for _, row := range f.rows[sid] {
			if opts.ToMS == 0 || row.PubMS <= opts.ToMS {
				rows = append(rows, row)
			}
		}
		if len(rows) == 0 {
			continue
		}
		tl, err := ormFin.BuildFinTimeline(sid, opts.Statement, opts.Period, opts.Fields, rows)
		if err != nil {
			return nil, errs.New(errs.CodeRunTime, err)
		}
		out[sid] = tl
	}
	return out, nil
}

func scnQualityAShare(t *testing.T, fin *finFake, params map[string]float64) *scnEnv {
	cal := scnTemplateCalendar(t, "Asia/Shanghai",
		calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
		calendar.Template{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60})
	return newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{{Symbol: "600000", Asset: banexg.AssetStock, Kind: orm.KindSpot, Base: "600000", Quote: "CNY", Settle: "CNY",
			Multiplier: 1, Tick: 0.01, Lot: 100, CalendarID: "XSHG", TZ: "Asia/Shanghai", Rules: orm.InsRules{QtyStep: 1}}},
		Calendars: map[string]*calendar.Calendar{"XSHG": cal},
		TZ:        "Asia/Shanghai", TF: "1h", Base: "CNY", Wallet: map[string]float64{"CNY": 100_000}, Stake: 10_000,
		Strat: "examples:quality_stock", Params: params, FinLoader: fin.load,
	})
}

func shanghai(t *testing.T, s string) time.Time {
	t.Helper()
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	v, err := time.ParseInLocation("2006-01-02 15:04", s, loc)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// scnAt reports whether an order time is the bar boundary `at` plus the simulated order latency (< 1 minute).
func scnAt(e *scnEnv, got int64, at string) bool {
	d := got - e.ms(at)
	return d >= 0 && d < 60_000
}

func eventKinds(e *scnEnv, kind strat.EventKind) int {
	n := 0
	for _, evt := range e.events {
		if evt.Kind == kind {
			n++
		}
	}
	return n
}

var qualityDays = []string{"2024-03-04", "2024-03-05", "2024-03-06"}

func TestQualityStockEntersAfterTheOpenAndLeavesBeforeTheClose(t *testing.T) {
	fin := &finFake{}
	fin.valuation(1, shanghai(t, "2024-03-01 18:00"), 0.15, 20)
	env := scnQualityAShare(t, fin, map[string]float64{"skip_open": 120})
	for _, at := range scnBarTimes(qualityDays, []string{"10:00", "13:00", "14:00"}) {
		env.feed(scnBar{At: at, C: 10})
	}
	hist := env.history()
	open := env.openOrders()
	if len(hist) != 1 || len(open) != 1 {
		t.Fatalf("orders: history %d open %d", len(hist), len(open))
	}
	od := hist[0]
	// 10:00 on 03-04 is 90 minutes after the open (< skip_open 120): no entry. 13:00 passes: the order is
	// created at the close of that bar and fills at the next bar (14:00).
	if !scnAt(env, od.Enter.CreateAt, "2024-03-04 14:00") {
		t.Fatalf("entry at %s", time.UnixMilli(od.Enter.CreateAt).UTC())
	}
	scnExact(t, "quantity", od.Enter.Filled, 1000)
	// the last bar of 03-04 is in the closing window, but the shares are locked by T+1: no refused exit.
	// On 03-05 the 14:00 bar is the last one of the day: pre_close sells the sellable shares.
	if od.ExitTag != "pre_close" || !scnAt(env, od.Exit.CreateAt, "2024-03-06 10:00") {
		t.Fatalf("exit %q at %s", od.ExitTag, time.UnixMilli(od.Exit.CreateAt).UTC())
	}
	// the position is flat again at 03-06 10:00, so the 13:00 bar enters a second time; its shares are T+1 locked
	// in the closing window and are carried over
	if !scnAt(env, open[0].Enter.CreateAt, "2024-03-06 14:00") || open[0].Status != ormo.InOutStatusFullEnter {
		t.Fatalf("second order %+v", open[0])
	}
	if got := env.rejectReasons(); len(got) != 0 {
		t.Fatalf("rejections %v", got)
	}
	if n := eventKinds(env, strat.EvtDayRoll); n != 3 {
		t.Fatalf("day rolls %d", n)
	}
}

func TestQualityStockLeavesWhenTheFundamentalsTurn(t *testing.T) {
	fin := &finFake{}
	fin.valuation(1, shanghai(t, "2024-03-01 18:00"), 0.15, 20)
	fin.valuation(1, shanghai(t, "2024-03-05 12:00"), 0.04, 20) // ROE collapses at noon of day 2
	env := scnQualityAShare(t, fin, map[string]float64{"skip_open": 0})
	for _, at := range scnBarTimes(qualityDays, []string{"10:00", "13:00", "14:00"}) {
		env.feed(scnBar{At: at, C: 10})
	}
	hist := env.history()
	if len(hist) != 1 || len(env.openOrders()) != 0 {
		t.Fatalf("orders: history %d open %d", len(hist), len(env.openOrders()))
	}
	od := hist[0]
	if !scnAt(env, od.Enter.CreateAt, "2024-03-04 11:00") {
		t.Fatalf("entry at %s", time.UnixMilli(od.Enter.CreateAt).UTC())
	}
	// the 13:00 bar of 03-05 is the first whose end (14:00) is after the report: sellable shares are sold, and the
	// failing quality blocks any new entry on the following days.
	if od.ExitTag != "quality_lost" || !scnAt(env, od.Exit.CreateAt, "2024-03-05 14:00") {
		t.Fatalf("exit %q at %s", od.ExitTag, time.UnixMilli(od.Exit.CreateAt).UTC())
	}
}

func TestQualityStockNeverEntersWithoutGoodFundamentals(t *testing.T) {
	cases := map[string]func(*finFake){
		"no report":      func(*finFake) {},
		"too expensive":  func(f *finFake) { f.valuation(1, shanghai(t, "2024-03-01 18:00"), 0.2, 80) },
		"low ROE":        func(f *finFake) { f.valuation(1, shanghai(t, "2024-03-01 18:00"), 0.02, 10) },
		"negative PE":    func(f *finFake) { f.valuation(1, shanghai(t, "2024-03-01 18:00"), 0.2, -5) },
		"published late": func(f *finFake) { f.valuation(1, shanghai(t, "2024-03-06 10:30"), 0.2, 10) },
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			fin := &finFake{}
			setup(fin)
			env := scnQualityAShare(t, fin, map[string]float64{"skip_open": 0})
			for _, at := range scnBarTimes(qualityDays[:2], []string{"10:00", "13:00", "14:00"}) {
				env.feed(scnBar{At: at, C: 10})
			}
			if n := len(env.history()) + len(env.openOrders()); n != 0 {
				t.Fatalf("%d orders without good fundamentals", n)
			}
		})
	}
}

func TestQualityStockPartialT1ExitAndCorporateAction(t *testing.T) {
	fin := &finFake{}
	fin.valuation(1, shanghai(t, "2024-03-01 18:00"), 0.15, 20)
	env := scnQualityAShare(t, fin, map[string]float64{"skip_open": 0, "exit_before_close": 0})
	env.feed(scnBar{At: "2024-03-04 10:00", C: 10})
	env.feed(scnBar{At: "2024-03-04 13:00", C: 10})
	env.feed(scnBar{At: "2024-03-04 14:00", C: 10})
	sid := env.setup.Instruments[0].ID
	env.deps.Strategies.ApplyAdjEvent(&orm.AdjEvent{Sid: sid, TimeMS: env.ms("2024-03-05 00:00"), Kind: orm.AdjEventCorpAction, PriceRatio: 0.5, ShareRatio: 2, LevelRatio: 0.5})
	if n := eventKinds(env, strat.EvtCorpAction); n != 1 {
		t.Fatalf("corporate action events %d", n)
	}
}

func TestQualityStockUSStockSameDayRoundTrip(t *testing.T) {
	cal := scnTemplateCalendar(t, "America/New_York", calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 16 * 60})
	fin := &finFake{}
	fin.valuation(1, time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC), 0.3, 25)
	env := newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{{Symbol: "AAPL", Asset: banexg.AssetStock, Kind: orm.KindSpot, Base: "AAPL", Quote: "USD", Settle: "USD",
			Multiplier: 1, Lot: 1, CalendarID: "XNYS", TZ: "America/New_York", Rules: orm.InsRules{QtyStep: 1}}},
		Calendars: map[string]*calendar.Calendar{"XNYS": cal},
		TZ:        "America/New_York", TF: "1h", Base: "USD", Wallet: map[string]float64{"USD": 100_000}, Stake: 5_000,
		Strat: "examples:quality_stock", FinLoader: fin.load,
	})
	for _, at := range scnBarTimes([]string{"2024-06-03"}, []string{"10:00", "11:00", "12:00", "13:00", "14:00", "15:00"}) {
		env.feed(scnBar{At: at, C: 100})
	}
	env.feed(scnBar{At: "2024-06-04 10:00", C: 100})
	hist := env.history()
	if len(hist) != 1 {
		t.Fatalf("history %d open %d", len(hist), len(env.openOrders()))
	}
	od := hist[0]
	// default skip_open 30: the first bar (90 minutes after the open) already enters; T+0: the last bar of the
	// day sells the same shares without any refusal.
	if !scnAt(env, od.Enter.CreateAt, "2024-06-03 11:00") || od.ExitTag != "pre_close" {
		t.Fatalf("enter %s exit %q", time.UnixMilli(od.Enter.CreateAt).UTC(), od.ExitTag)
	}
	scnExact(t, "quantity", od.Enter.Filled, 50)
	if got := env.rejectReasons(); len(got) != 0 {
		t.Fatalf("rejections %v", got)
	}
}
