package trader

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// bt_intrabar_adverse_tf: the pessimistic window of the adverse ruling is the bar of that period that holds the
// entry. The fixture is a buy Stop 104 with SL 96 and TP 108 in a rising bar O100 H110 L94 C108, whose synthetic
// path goes to the low first: the legacy order fills the take-profit, the whole bar the stop-loss.

const abSubMS = int64(5 * 60 * 1000)

type abRig struct {
	od     *ormo.InOutOrder
	reads  int
	stats  [2]int // windows, fallbacks
	exitPx float64
}

// abSub is a flat 5m bar around price unless it is one of the special bars.
func abSub(btc *orm.Instrument, i int, o, h, l, c float64) *orm.SeriesOHLCV {
	t := dtfStart + int64(i)*abSubMS
	return &orm.SeriesOHLCV{Sid: btc.ID, Ins: btc, Time: t, EndMS: t + abSubMS, TimeFrame: "5m", Open: o, High: h, Low: l, Close: c, Closed: true}
}

type abBar struct{ low, high float64 }

// abSubs builds the 5m bars of the 4h bar (48 of them): flat at 100 except the ranges in special.
func abSubs(btc *orm.Instrument, special map[int]abBar) []*orm.SeriesOHLCV {
	subs := make([]*orm.SeriesOHLCV, 0, 48)
	for i := 0; i < 48; i++ {
		lo, hi := 100.0, 100.0
		if r, ok := special[i]; ok {
			lo, hi = r.low, r.high
		}
		subs = append(subs, abSub(btc, i, 100, hi, lo, 100))
	}
	return subs
}

// abRun enters the fixture order on a bar of period barTF and feeds the bar. subs (nil: no stored bars) are what the
// 5m reader returns.
func abRun(t *testing.T, cfg config.Config, barTF string, barMS int64, c ibpCase, subs []*orm.SeriesOHLCV) *abRig {
	t.Helper()
	return abRunSrc(t, cfg, barTF, barMS, c, func(tf string) []*orm.SeriesOHLCV {
		if tf == "5m" {
			return subs
		}
		return nil
	})
}

// abRunSrc is abRun with the stored bars per period.
func abRunSrc(t *testing.T, cfg config.Config, barTF string, barMS int64, c ibpCase, src func(tf string) []*orm.SeriesOHLCV) *abRig {
	t.Helper()
	btc := ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	cfg.Leverage, cfg.BTNetCost = 2, 15
	rig := newLedgerRigForTest(t, &cfg, btc)
	out := &abRig{}
	rig.mgr.SubBars = func(ins *orm.Instrument, tf string, startMS, endMS int64) ([]*orm.SeriesOHLCV, error) {
		out.reads++
		return src(tf), nil
	}
	rig.at(dtfStart, btc, c.open)
	od, err := rig.mgr.EnterOrder(btc, barTF, &strat.EnterReq{Tag: "e", StratName: "rig", Short: c.short, Stop: c.stop, Amount: 1, StopLoss: c.sl, TakeProfit: c.tp, CallbackPct: c.callback, ActivationPrice: c.activation})
	if err != nil || od == nil {
		t.Fatalf("enter: %v %v", od, err)
	}
	dtfBar(t, rig, btc, barTF, dtfStart, barMS, c.open, c.high, c.low, c.closeVal)
	out.od = od
	out.stats[0], out.stats[1] = rig.mgr.AdverseWindowStats()
	if od.Exit != nil && od.Status == ormo.InOutStatusFullExit {
		out.exitPx = od.Exit.Average
	}
	return out
}

var abCase = ibpCase{stop: 104, sl: 96, tp: 108, open: 100, high: 110, low: 94, closeVal: 108}

// entrySub finds the 5m bar that holds the entry of the fixture order (from a run without the ruling).
func entrySub(t *testing.T) int {
	t.Helper()
	r := abRun(t, config.Config{BTIntrabarPolicy: "legacy"}, "4h", dtf4h, abCase, nil)
	if r.od.Enter == nil || r.od.Enter.Filled == 0 {
		t.Fatal("fixture: the entry did not fill")
	}
	e := int((r.od.Enter.UpdateAt - dtfStart) / abSubMS)
	if e < 4 || e > 40 {
		t.Fatalf("fixture: entry in sub-bar %d, want it away from the bar edges", e)
	}
	return e
}

func TestAdverseTFEntryBarLowBeforeEntryDoesNotStop(t *testing.T) {
	e := entrySub(t)
	btc := ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	// the low (94) and the high (110) of the bar lie in other 5m bars than the entry bar [103.5, 105]
	subs := abSubs(btc, map[int]abBar{e - 3: {94, 100}, e: {103.5, 105}, e + 2: {100, 110}})
	cfg := config.Config{} // adverse, 5m
	r := abRun(t, cfg, "4h", dtf4h, abCase, subs)
	if r.od.Status != ormo.InOutStatusFullExit || r.exitPx < 107.9 {
		t.Fatalf("exit=%v status=%d, want the take-profit 108: the low formed before the entry", r.exitPx, r.od.Status)
	}
	if r.reads != 1 || r.stats != [2]int{1, 0} {
		t.Fatalf("reads=%d windows/fallbacks=%v, want one read and one window", r.reads, r.stats)
	}
	// the whole bar as the window (A = bar) stops it out
	w := abRun(t, config.Config{BTIntrabarAdverseTF: "bar"}, "4h", dtf4h, abCase, subs)
	if w.od.Status != ormo.InOutStatusFullExit || w.exitPx > 96.01 || w.reads != 0 {
		t.Fatalf("A=bar: exit=%v reads=%d, want the stop-loss 96 without reading bars", w.exitPx, w.reads)
	}
	z := abRun(t, config.Config{BTIntrabarAdverseTF: "0"}, "4h", dtf4h, abCase, subs)
	if z.exitPx > 96.01 || z.reads != 0 {
		t.Fatalf("A=0: exit=%v reads=%d, want the whole bar", z.exitPx, z.reads)
	}
}

func TestAdverseTFEntryBarRangeIsPessimistic(t *testing.T) {
	e := entrySub(t)
	btc := ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	// the 5m bar of the entry itself reaches the stop-loss: its whole range counts as after the entry
	subs := abSubs(btc, map[int]abBar{e - 3: {94, 100}, e: {95, 105}, e + 2: {100, 110}})
	r := abRun(t, config.Config{}, "4h", dtf4h, abCase, subs)
	if r.od.Status != ormo.InOutStatusFullExit || r.exitPx > 96.01 {
		t.Fatalf("exit=%v, want the stop-loss 96", r.exitPx)
	}
	if r.od.ExitAt < r.od.Enter.UpdateAt || r.od.ExitAt >= dtfStart+int64(e+1)*abSubMS+1000 {
		t.Fatalf("exit at %d, want it in the entry sub-bar after the entry %d", r.od.ExitAt, r.od.Enter.UpdateAt)
	}
}

func TestAdverseTFLaterSubBarsFollowRealOrder(t *testing.T) {
	e := entrySub(t)
	btc := ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	// take-profit bar first, stop-loss bar after: the take-profit fills
	tpFirst := abSubs(btc, map[int]abBar{e: {103.5, 105}, e + 1: {100, 110}, e + 2: {94, 101}})
	r := abRun(t, config.Config{}, "4h", dtf4h, abCase, tpFirst)
	if r.od.Status != ormo.InOutStatusFullExit || r.exitPx < 107.9 {
		t.Fatalf("tp first: exit=%v, want the take-profit", r.exitPx)
	}
	// stop-loss bar first
	slFirst := abSubs(btc, map[int]abBar{e: {103.5, 105}, e + 1: {94, 101}, e + 2: {100, 110}})
	r = abRun(t, config.Config{}, "4h", dtf4h, abCase, slFirst)
	if r.od.Status != ormo.InOutStatusFullExit || r.exitPx > 96.01 {
		t.Fatalf("sl first: exit=%v, want the stop-loss", r.exitPx)
	}
	// nothing reached after the entry: the order stays open (both extremes formed before it)
	none := abSubs(btc, map[int]abBar{e - 5: {105, 110}, e - 3: {94, 100}, e: {103.5, 105}})
	r = abRun(t, config.Config{}, "4h", dtf4h, abCase, none)
	if r.od.Status >= ormo.InOutStatusFullExit {
		t.Fatalf("exit=%v status=%d, want the order still open", r.exitPx, r.od.Status)
	}
}

func TestAdverseTFNoStoredBarsFallsBackToWholeBar(t *testing.T) {
	r := abRun(t, config.Config{}, "4h", dtf4h, abCase, nil)
	if r.od.Status != ormo.InOutStatusFullExit || r.exitPx > 96.01 {
		t.Fatalf("exit=%v, want the whole bar (stop-loss 96) without stored bars", r.exitPx)
	}
	if r.stats != [2]int{0, 1} {
		t.Fatalf("windows/fallbacks=%v, want one fallback", r.stats)
	}
	// stored bars that do not rebuild the extremes of the bar (partial data) fall back too
	e := entrySub(t)
	btc := ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	partial := abSubs(btc, map[int]abBar{e: {103.5, 105}})
	r = abRun(t, config.Config{}, "4h", dtf4h, abCase, partial)
	if r.exitPx > 96.01 || r.stats != [2]int{0, 1} {
		t.Fatalf("partial bars: exit=%v windows/fallbacks=%v, want the whole-bar fallback", r.exitPx, r.stats)
	}
}

func TestAdverseTFFinerOrEqualBars(t *testing.T) {
	// T < A: no ruling, the legacy order (take-profit), and nothing is read
	fine := abRun(t, config.Config{}, "1m", dtf1m, abCase, nil)
	leg := abRun(t, config.Config{BTIntrabarPolicy: "legacy"}, "1m", dtf1m, abCase, nil)
	if fine.exitPx < 107.9 || fine.exitPx != leg.exitPx || fine.od.ExitAt != leg.od.ExitAt || fine.reads != 0 {
		t.Fatalf("1m bar: exit=%v at %d, legacy %v at %d, reads=%d, want the legacy result", fine.exitPx, fine.od.ExitAt, leg.exitPx, leg.od.ExitAt, fine.reads)
	}
	// T == A: the whole bar, as before
	eq := abRun(t, config.Config{}, "5m", abSubMS, abCase, nil)
	bar := abRun(t, config.Config{BTIntrabarAdverseTF: "bar"}, "5m", abSubMS, abCase, nil)
	if eq.exitPx > 96.01 || eq.exitPx != bar.exitPx || eq.od.ExitAt != bar.od.ExitAt || eq.reads != 0 {
		t.Fatalf("5m bar: exit=%v, A=bar %v, reads=%d, want the whole bar", eq.exitPx, bar.exitPx, eq.reads)
	}
	// A = 15m on a 5m bar is a finer bar: no ruling
	coarseA := abRun(t, config.Config{BTIntrabarAdverseTF: "15m"}, "5m", abSubMS, abCase, nil)
	if coarseA.exitPx < 107.9 {
		t.Fatalf("5m bar with A=15m: exit=%v, want the legacy result", coarseA.exitPx)
	}
}

func TestAdverseTFLegacyAndCompatUnchanged(t *testing.T) {
	e := entrySub(t)
	btc := ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	subs := abSubs(btc, map[int]abBar{e - 3: {94, 100}, e: {95, 105}, e + 2: {100, 110}})
	for name, cfg := range map[string]config.Config{
		"legacy": {BTIntrabarPolicy: "legacy"},
		"compat": {BTCompat: config.BtCompatV09},
	} {
		r := abRun(t, cfg, "4h", dtf4h, abCase, subs)
		if r.exitPx < 107.9 || r.reads != 0 {
			t.Fatalf("%s: exit=%v reads=%d, want the colour path (take-profit) and no read", name, r.exitPx, r.reads)
		}
	}
}

func TestAdverseTFNoReadWithoutReachableProtection(t *testing.T) {
	e := entrySub(t)
	btc := ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	subs := abSubs(btc, map[int]abBar{e - 3: {94, 100}, e: {103.5, 105}, e + 2: {100, 110}})
	// the stop-loss (90) and take-profit (120) lie outside the bar: the bar's sub-bars are never read
	c := abCase
	c.sl, c.tp = 90, 120
	r := abRun(t, config.Config{}, "4h", dtf4h, c, subs)
	if r.reads != 0 || r.od.Status >= ormo.InOutStatusFullExit {
		t.Fatalf("reads=%d status=%d, want no read and an open order", r.reads, r.od.Status)
	}
}

func TestAdverseTFTrailingArmedInEntrySubBar(t *testing.T) {
	e := entrySub(t)
	btc := ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	c := ibpCase{stop: 104, tp: 108, open: 100, high: 110, low: 94, closeVal: 108, callback: 0.5, activation: 106}
	// the activation price (106) is reached after the entry bar: the trailing stop is not armed in the entry window
	subs := abSubs(btc, map[int]abBar{e - 3: {94, 100}, e: {103.5, 105}, e + 2: {100, 110}})
	r := abRun(t, config.Config{}, "4h", dtf4h, c, subs)
	if r.od.Status != ormo.InOutStatusFullExit || r.exitPx < 107.9 {
		t.Fatalf("exit=%v, want the take-profit", r.exitPx)
	}
	// the whole bar as the window arms it at 106 less 0.5%
	w := abRun(t, config.Config{BTIntrabarAdverseTF: "bar"}, "4h", dtf4h, c, subs)
	if want := 106 * 0.995; w.exitPx > want+0.01 || w.exitPx < want-0.5 {
		t.Fatalf("A=bar: exit=%v, want the trailing stop near %v", w.exitPx, want)
	}
}

// The entry window is found on the stored bars (the first whose range contains the entry price), not at the time
// the synthetic path gives the entry: the real stop-loss may lie before that time.
func TestAdverseTFWindowDoesNotDependOnSyntheticTime(t *testing.T) {
	e := entrySub(t)
	btc := ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	// an earlier bar already contains the entry price 104 and reaches the stop-loss 96; the bar at the synthetic
	// entry time does not reach it
	subs := abSubs(btc, map[int]abBar{e - 4: {94, 105}, e: {103.5, 105}, e + 2: {100, 110}})
	r := abRun(t, config.Config{}, "4h", dtf4h, abCase, subs)
	if r.od.Status != ormo.InOutStatusFullExit || r.exitPx > 96.01 {
		t.Fatalf("exit=%v status=%d, want the stop-loss 96 of the first bar that contains the entry price", r.exitPx, r.od.Status)
	}
	// no stored bar contains the entry price: the whole bar, counted as a fallback
	none := abSubs(btc, map[int]abBar{e - 3: {94, 100}, e: {105, 106}, e + 2: {105, 110}})
	r = abRun(t, config.Config{}, "4h", dtf4h, abCase, none)
	if r.exitPx > 96.01 || r.stats[1] != 1 {
		t.Fatalf("exit=%v windows/fallbacks=%v, want the whole bar and one fallback", r.exitPx, r.stats)
	}
}

// fineOf splits each 5m bar into five 1m bars whose aggregate is the 5m bar (open first, close last, the high in
// the second minute and the low in the fourth).
func fineOf(btc *orm.Instrument, subs []*orm.SeriesOHLCV, skip map[int64]bool) []*orm.SeriesOHLCV {
	var out []*orm.SeriesOHLCV
	for _, s := range subs {
		for k := int64(0); k < 5; k++ {
			tm := s.Time + k*60_000
			if skip[tm] {
				continue
			}
			o, h, l, c := s.Open, s.Open, s.Open, s.Open
			switch k {
			case 1:
				h = s.High
			case 3:
				l = s.Low
			case 4:
				c = s.Close
			}
			out = append(out, &orm.SeriesOHLCV{Sid: btc.ID, Ins: btc, Time: tm, EndMS: tm + 60_000, TimeFrame: "1m", Open: o, High: max(o, h, c), Low: min(o, l, c), Close: c, Volume: 1, Closed: true})
		}
	}
	return out
}

func TestAdverseTFRebuildsMissingBarsFrom1m(t *testing.T) {
	e := entrySub(t)
	btc := ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	for name, special := range map[string]map[int]abBar{
		"tp":         {e - 3: {94, 100}, e: {103.5, 105}, e + 2: {100, 110}},
		"sl":         {e - 3: {94, 100}, e: {95, 105}, e + 2: {100, 110}},
		"tp then sl": {e: {103.5, 105}, e + 1: {100, 110}, e + 2: {94, 101}},
	} {
		subs := abSubs(btc, special)
		direct := abRun(t, config.Config{}, "4h", dtf4h, abCase, subs)
		// no 5m data at all: everything is rebuilt
		rebuilt := abRunSrc(t, config.Config{}, "4h", dtf4h, abCase, func(tf string) []*orm.SeriesOHLCV {
			if tf == "1m" {
				return fineOf(btc, subs, nil)
			}
			return nil
		})
		// a hole in the 5m data: only that bar is rebuilt
		var holey []*orm.SeriesOHLCV
		for i, s := range subs {
			if i != e && i != e+1 {
				holey = append(holey, s)
			}
		}
		patched := abRunSrc(t, config.Config{}, "4h", dtf4h, abCase, func(tf string) []*orm.SeriesOHLCV {
			if tf == "1m" {
				return fineOf(btc, subs, nil)
			}
			return holey
		})
		for what, got := range map[string]*abRig{"rebuilt": rebuilt, "patched": patched} {
			if got.stats != [2]int{1, 0} || got.exitPx != direct.exitPx || got.od.ExitAt != direct.od.ExitAt || got.od.Status != direct.od.Status {
				t.Fatalf("%s/%s: exit=%v at %d status=%d stats=%v, direct exit=%v at %d status=%d", name, what, got.exitPx, got.od.ExitAt, got.od.Status, got.stats, direct.exitPx, direct.od.ExitAt, direct.od.Status)
			}
		}
	}
}

func TestAdverseTFIncompleteRebuildFallsBack(t *testing.T) {
	e := entrySub(t)
	btc := ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	subs := abSubs(btc, map[int]abBar{e - 3: {94, 100}, e: {103.5, 105}, e + 2: {100, 110}})
	// one minute of the 5m bar holding the high is missing: the bucket is not rebuilt, the window falls back
	skip := map[int64]bool{subs[e+2].Time + 60_000: true}
	r := abRunSrc(t, config.Config{}, "4h", dtf4h, abCase, func(tf string) []*orm.SeriesOHLCV {
		if tf == "1m" {
			return fineOf(btc, subs, skip)
		}
		return nil
	})
	if r.stats != [2]int{0, 1} || r.exitPx > 96.01 {
		t.Fatalf("exit=%v stats=%v, want the whole-bar fallback", r.exitPx, r.stats)
	}
}
