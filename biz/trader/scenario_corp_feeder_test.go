package trader

import (
	"github.com/banbox/banbot/strat/engine"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// An A-share held through a cash dividend and a 2-for-1 split, run through the real data path: raw bars and stored
// corp_action / adj_factors go into a data.SeriesFeeder, which re-anchors at each ex-date (events, price levels,
// warm-up replay) in front of Trader, SimBroker and the account ledger. The only path from the ex-date to the
// ledger is the feeder's AdjEvent: the position is restated and the dividend booked exactly once.
func TestCorpActionsEndToEndThroughFeeder(t *testing.T) {
	env := scnAShare(t)
	sid := env.setup.Instruments[0].ID
	divEx, divPay := env.ms("2024-03-08 00:00"), env.ms("2024-03-11 00:00")
	splitEx := env.ms("2024-03-12 00:00")
	// raw prices: the stock closes at 11.00, falls to 10.50 on the dividend ex-date (11.00 - 0.50) and halves to
	// 5.25 on the split ex-date
	day := func(date string, c float64) []scnBar {
		var out []scnBar
		for _, hm := range []string{"10:00", "13:00", "14:00"} {
			out = append(out, scnBar{At: date + " " + hm, C: c})
		}
		return out
	}
	var history []scnBar // stored before the run
	history = append(history, day("2024-02-29", 9.5)...)
	history = append(history, day("2024-03-01", 9.8)...)
	// factors: cumulative backward factor, 1 before the dividend; share factor 2 after the split
	f1 := 11.0 / 10.5
	line := orm.NewFactorLine(sid, []orm.AdjPoint{
		{StartMS: divEx, Factor: f1, Share: 1},
		{StartMS: splitEx, Factor: f1 * 2, Share: 2},
	})
	actions := []*orm.CorpAction{
		{Sid: sid, ExMS: divEx, Type: "dividend", Cash: 0.5, PayMS: divPay},
		{Sid: sid, ExMS: splitEx, Type: "split", Ratio: 2},
	}
	run := []scnBar{}
	for _, d := range []struct {
		date string
		c    float64
	}{{"2024-03-04", 10}, {"2024-03-05", 10.5}, {"2024-03-06", 11}, {"2024-03-07", 11}, {"2024-03-08", 10.5},
		{"2024-03-11", 10.5}, {"2024-03-12", 5.25}, {"2024-03-13", 5.25}} {
		run = append(run, day(d.date, d.c)...)
	}
	feed := env.attachFeeder(0, line, core.AdjFront, actions, history, nil)
	var warmCloses []float64
	env.script = func(job *strat.StratJob) {
		if job.IsWarmUp() {
			warmCloses = append(warmCloses, job.Env.Close.Get(0))
		}
	}
	feed.warm("2024-03-04 10:00", 5)

	step := func(bar scnBar) {
		t.Helper()
		feed.feed(bar)
	}
	bars := map[string]scnBar{}
	for _, b := range run {
		bars[b.At] = b
	}
	at := func(s string) scnBar { return bars[s] }
	// day 1: buy 600 shares with a stop-loss of 9.00; the order fills at the next bar open (10.00)
	feed.feedWith(at("2024-03-04 10:00"), func(e *scnEnv) {
		job := e.deps.Strategies.CollectJobs()[0]
		engine.Of(job).Eng().SetOrderExtreme(1, 9)
		if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "buy", LegalCost: 6_000, StopLoss: 9}); err != nil {
			t.Fatalf("open: %v", err.Short())
		}
	})
	for _, hm := range []string{"13:00", "14:00"} {
		step(at("2024-03-04 " + hm))
	}
	od := env.oneOpen()
	scnExact(t, "bought", od.Enter.Filled, 600)
	scnExact(t, "buy price", od.Enter.Average, 10)
	cash0, _, _ := env.cash("CNY")
	for _, d := range []string{"2024-03-05", "2024-03-06", "2024-03-07"} {
		for _, hm := range []string{"10:00", "13:00", "14:00"} {
			step(at(d + " " + hm))
		}
	}
	if len(warmCloses) == 0 {
		t.Fatal("the initial warm-up delivered no bars")
	}
	initialWarm := len(warmCloses)
	eqBefore := env.Equity() // 03-07 14:00 close 11.00
	scnCents(t, "equity before the dividend", eqBefore, cash0+600*11)
	job := env.deps.Strategies.CollectJobs()[0]
	scnNear(t, "job stop before", engine.Of(job).Eng().OrderExtreme(1), 9, 1e-9)
	scnNear(t, "order stop before", od.GetStopLoss().Price, 9, 1e-9)
	events0 := len(env.events)

	// ---- cash dividend: ex 03-08, paid 03-11 ----
	step(at("2024-03-08 10:00"))
	if len(warmCloses) <= initialWarm {
		t.Fatal("the warm-up window was not replayed after the ex-date")
	}
	ratio := 10.5 / 11.0
	scnNear(t, "job stop after the dividend", engine.Of(job).Eng().OrderExtreme(1), 9*ratio, 1e-9)
	scnNear(t, "order stop after the dividend", od.GetStopLoss().Price, 9*ratio, 1e-9)
	avail, _, recv := env.cash("CNY")
	scnCents(t, "receivable on the ex-date", recv, 300)
	scnCents(t, "cash on the ex-date", avail, cash0)
	scnCents(t, "dividend on the order", od.Ledger().Income, 300)
	// no phantom profit: price fell by exactly the dividend, equity is what it was
	scnCents(t, "equity across the dividend ex-date", env.Equity(), eqBefore)
	scnExact(t, "quantity after the dividend", env.Ledger().Exposure(1).Long, 600)
	n := 0
	for _, evt := range env.events[events0:] {
		if evt.Kind == strat.EvtCorpAction {
			n++
		}
	}
	if n != 1 {
		t.Errorf("EvtCorpAction delivered %d times for the dividend, want 1", n)
	}
	for _, hm := range []string{"13:00", "14:00"} {
		step(at("2024-03-08 " + hm))
	}
	step(at("2024-03-11 10:00")) // pay date
	avail, _, recv = env.cash("CNY")
	scnCents(t, "receivable after the pay date", recv, 0)
	scnCents(t, "cash after the pay date", avail, cash0+300)
	for _, hm := range []string{"13:00", "14:00"} {
		step(at("2024-03-11 " + hm))
	}
	scnCents(t, "dividend booked once", func() float64 { a, _, _ := env.cash("CNY"); return a }(), cash0+300)
	eqSplit := env.Equity() // 03-11 14:00 close 10.50
	scnCents(t, "equity before the split", eqSplit, cash0+300+600*10.5)

	// ---- 2-for-1 split: ex 03-12 ----
	costBefore := env.Ledger().Book().Position("1").Long.Cost.InexactFloat64()
	warmBefore := len(warmCloses)
	step(at("2024-03-12 10:00"))
	exp := env.Ledger().Exposure(1)
	scnExact(t, "quantity after the split", exp.Long, 1200)
	scnExact(t, "order amount after the split", od.Enter.Filled, 1200)
	scnExact(t, "order average after the split", od.Enter.Average, 5)
	scnCents(t, "position cost unchanged by the split", env.Ledger().Book().Position("1").Long.Cost.InexactFloat64(), costBefore)
	scnNear(t, "job stop after the split", engine.Of(job).Eng().OrderExtreme(1), 9*ratio*0.5, 1e-9)
	scnNear(t, "order stop after the split", od.GetStopLoss().Price, 9*ratio*0.5, 1e-9)
	scnCents(t, "equity across the split ex-date", env.Equity(), eqSplit)
	// the replay rebuilt the window in the new price space: the bar before the ex-date closes at 5.25
	if len(warmCloses) <= warmBefore {
		t.Fatal("no warm-up replay after the split")
	}
	scnNear(t, "last replayed close", warmCloses[len(warmCloses)-1], 5.25, 1e-9)
	scnCents(t, "cash after the split", func() float64 { a, _, _ := env.cash("CNY"); return a }(), cash0+300)
	for _, hm := range []string{"13:00", "14:00"} {
		step(at("2024-03-12 " + hm))
	}
	step(at("2024-03-13 10:00"))
	scnCents(t, "equity after the run", env.Equity(), cash0+300+1200*5.25)
	corp := 0
	for _, evt := range env.events {
		if evt.Kind == strat.EvtCorpAction {
			corp++
		}
	}
	if corp != 2 {
		t.Errorf("EvtCorpAction delivered %d times, want 2 (dividend, split)", corp)
	}
	if od.Status >= ormo.InOutStatusFullExit {
		t.Errorf("the position was closed by an ex-date: status=%d", od.Status)
	}
}
