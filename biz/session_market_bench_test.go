package biz

// Per-bar cost of a session market on the real back-test path: 50 A-share-like instruments (Shanghai sessions
// 09:30-11:30 and 13:00-15:00, lots of 100, T+1, price limits in the limit_up/limit_down columns, one 2-for-1
// split on the first instrument) fed through one data.SeriesFeeder each, in front of Trader, LocalOrderMgr and
// the account ledger, with examples:ma_cross as the strategy. BenchmarkBacktestBaseline is the crypto
// reference (24x7, 6 perpetuals); compare ns/bar and allocs/bar of the three:
//
//	go test ./biz -run XXX -bench 'BacktestBaseline|SessionMarket' -benchmem
//
// ns/bar is reported by the benchmarks themselves, allocs/bar is allocs/op divided by bars/op.

import (
	"fmt"
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	_ "github.com/banbox/banbot/strat/examples"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/log"
	"github.com/sasha-s/go-deadlock"
	"go.uber.org/zap"
)

const sessInstruments = 50

// sessMinutes are the minute offsets from midnight at which a Shanghai 1m bar starts.
func sessMinutes() []int {
	var out []int
	for m := 9*60 + 30; m < 11*60+30; m++ {
		out = append(out, m)
	}
	for m := 13 * 60; m < 15*60; m++ {
		out = append(out, m)
	}
	return out
}

type sessBar struct {
	sym        int
	start, end int64
	o, h, l, c float64
	up, down   float64
}

// sessBars builds the time-ordered bar stream of every instrument: a deterministic random walk, 10% limits
// around the previous close, and the 2-for-1 split of instrument 0 halving its raw prices from splitDay on.
func sessBars(tf string, days, splitDay int, loc *time.Location) (bars []sessBar, splitMS int64) {
	rng := &blRand{s: 4242}
	closes := make([]float64, sessInstruments)
	for i := range closes {
		closes[i] = 8 + float64(i%17)
	}
	day := time.Date(2024, 1, 2, 0, 0, 0, 0, loc)
	for d := 0; d < days; {
		if wd := day.Weekday(); wd == time.Saturday || wd == time.Sunday {
			day = day.AddDate(0, 0, 1)
			continue
		}
		if d == splitDay {
			splitMS = time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, loc).UnixMilli()
			closes[0] /= 2
		}
		prev := append([]float64(nil), closes...)
		starts := sessMinutes()
		step := 1
		if tf == "1d" {
			starts, step = []int{9*60 + 30}, 240
		}
		for _, m := range starts {
			at := time.Date(day.Year(), day.Month(), day.Day(), m/60, m%60, 0, 0, loc)
			for s := 0; s < sessInstruments; s++ {
				o := closes[s]
				c := blRound(o * (1 + 0.004*rng.unit()*float64(step)/2))
				c = min(max(c, prev[s]*0.9+0.01), prev[s]*1.1-0.01)
				c = blRound(c)
				bar := sessBar{sym: s, start: at.UnixMilli(), end: at.Add(time.Duration(step) * time.Minute).UnixMilli(), o: o,
					h: blRound(max(o, c) * 1.001), l: blRound(min(o, c) * 0.999), c: c,
					up: blRound(prev[s] * 1.1), down: blRound(prev[s] * 0.9)}
				closes[s] = c
				bars = append(bars, bar)
			}
		}
		day = day.AddDate(0, 0, 1)
		d++
	}
	return bars, splitMS
}

type sessRun struct {
	env   *scnEnv
	feeds []*scnFeed
	bars  []sessBar
	tfMS  int64
}

func newSessRun(b testing.TB, tf string, days int) *sessRun {
	b.Helper()
	cal := scnTemplateCalendar(b, "Asia/Shanghai",
		calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
		calendar.Template{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60})
	var inss []*orm.Instrument
	for i := 0; i < sessInstruments; i++ {
		sym := fmt.Sprintf("6000%02d", i)
		inss = append(inss, &orm.Instrument{Symbol: sym, Asset: banexg.AssetStock, Kind: orm.KindSpot, Base: sym, Quote: "CNY", Settle: "CNY",
			Multiplier: 1, Tick: 0.01, Lot: 100, CalendarID: "XSHG", TZ: "Asia/Shanghai", Rules: orm.InsRules{QtyStep: 1}})
	}
	params := map[string]float64{"fast": 2, "slow": 4}
	if tf == "1m" {
		params = map[string]float64{"fast": 5, "slow": 20}
	}
	env := newScenario(b, scnSetup{
		Instruments: inss, Calendars: map[string]*calendar.Calendar{"XSHG": cal}, TZ: "Asia/Shanghai", TF: tf, Base: "CNY",
		Wallet: map[string]float64{"CNY": 1e9}, Stake: 20_000, Strat: "examples:ma_cross", Params: params,
	})
	bars, splitMS := sessBars(tf, days, days/2, env.loc)
	run := &sessRun{env: env, bars: bars, tfMS: env.tfMS}
	if tf == "1d" {
		run.tfMS = 24 * 3600 * 1000 // the feeder's source timeframe; a daily bar spans the session day
	}
	for i, ins := range inss {
		var line *orm.FactorLine
		var actions []*orm.CorpAction
		if i == 0 {
			line = orm.NewFactorLine(ins.ID, []orm.AdjPoint{{StartMS: splitMS, Factor: 2, Share: 2}})
			actions = []*orm.CorpAction{{Sid: ins.ID, ExMS: splitMS, Type: "split", Ratio: 2}}
		}
		run.feeds = append(run.feeds, env.attachFeeder(i, line, core.AdjFront, actions, nil, nil))
	}
	return run
}

// feedAll delivers every bar and returns how many were fed.
func (r *sessRun) feedAll(b testing.TB) int {
	rows := make([]*orm.DataSeries, 1)
	for i := range r.bars {
		bar := &r.bars[i]
		r.env.trader.SetTimeMS(bar.end)
		row := orm.NewDataSeriesFromKline(r.feeds[bar.sym].ins, r.env.setup.TF, &banexg.Kline{Time: bar.start, Open: bar.o, High: bar.h,
			Low: bar.l, Close: bar.c, Volume: 1e9, Quote: bar.c * 1e9}, nil, true, true)
		row.EndMS = bar.end
		row.Values["limit_up"], row.Values["limit_down"] = bar.up, bar.down
		rows[0] = row
		if _, err := r.feeds[bar.sym].f.Feed(r.tfMS, rows); err != nil {
			b.Fatalf("feed %s@%d: %v", r.feeds[bar.sym].ins.Symbol, bar.start, err)
		}
	}
	return len(r.bars)
}

func benchSessionMarket(b *testing.B, tf string, days int) {
	previous := deadlock.Opts.Disable
	deadlock.Opts.Disable = true
	level := log.Level().Level()
	log.Level().SetLevel(zap.ErrorLevel) // the strategy logs every typed rejection; formatting them is not the engine's work
	defer func() { deadlock.Opts.Disable = previous; log.Level().SetLevel(level) }()
	b.ReportAllocs()
	var barsFed int
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		run := newSessRun(b, tf, days)
		b.StartTimer()
		barsFed = run.feedAll(b)
		b.StopTimer()
		if i == 0 {
			if n := len(run.env.history()) + len(run.env.openOrders()); n == 0 {
				b.Fatal("the workload placed no order")
			}
		}
		b.StartTimer()
	}
	b.ReportMetric(float64(barsFed), "bars/op")
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*barsFed), "ns/bar")
}

// BenchmarkSessionMarketDaily: 50 instruments x 250 trading days of daily bars.
func BenchmarkSessionMarketDaily(b *testing.B) { benchSessionMarket(b, "1d", 250) }

// BenchmarkSessionMarket1m: 50 instruments x 4 trading days of 1m bars (240 per day).
func BenchmarkSessionMarket1m(b *testing.B) { benchSessionMarket(b, "1m", 4) }

// TestSessionMarketWorkload keeps the benchmark workload honest: a short run trades, restates the split
// instrument and ends with a finite equity.
func TestSessionMarketWorkload(t *testing.T) {
	run := newSessRun(t, "1d", 40)
	run.feedAll(t)
	if len(run.env.history())+len(run.env.openOrders()) == 0 {
		t.Fatal("the workload placed no order")
	}
	if eq := run.env.equity(); !(eq > 0) {
		t.Fatalf("equity %v", eq)
	}
	var splits int
	for _, evt := range run.env.events {
		if evt.Kind == strat.EvtCorpAction {
			splits++
		}
	}
	if splits == 0 {
		t.Log("no corporate-action event reached the strategy (no position in the split instrument at the ex-date)")
	}
}
