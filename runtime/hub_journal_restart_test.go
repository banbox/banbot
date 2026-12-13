package runtime

import (
	"testing"
	"time"

	ords "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
)

// restart closes the fixture's manager and rebuilds it from the same journal file (the journalCommitter's
// durable state), as a crashed and restarted robot would.
func (f *hubTSFixture) restart(t *testing.T) *ords.TSOrderMgr {
	t.Helper()
	if e := f.manager.CleanUp(); e != nil {
		t.Fatal(e)
	}
	m, err := ords.NewTSOrderMgr(f.rt.BizDeps(), f.bridge, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.CleanUp() })
	f.manager = m
	return m
}

// Category (b), from TestSharedAdmissionRestoresStrategyLimitsWithoutMetadata: the admission counters of the
// current bar round are journaled with the accepted entry, so a restart inside the round cannot give the
// robot a second set of slots.
func TestJournalRestartKeepsAdmissionRoundCounters(t *testing.T) {
	r := newHubAdmissionRig(t, &config.Config{MaxSimulOpen: 1})
	if !r.enter(t, "1m", "first") {
		t.Fatal("round slot free but robot refused")
	}
	r.f.manager = r.manager
	r.manager = r.f.restart(t)
	if r.enter(t, "1m", "second") {
		t.Fatal("restart inside the bar round reset the max_simul_open counter")
	}
}

// Category (b), from TestSharedDistinctTimeframeJobsOwnProjectionCallbacksAndRestore: after a restart the jobs
// of different timeframes are rebound and an exit of a restored order reaches only the job that owns it.
func TestJournalRestartRoutesExitCallbackToOwningJob(t *testing.T) {
	f := newHubTSFixture(t, nil)
	var seen []string
	build := func(tf string) *strat.StratJob {
		j := &strat.StratJob{Strat: &strat.TradeStrat{Spec: strat.Spec{Name: "legacy"}}, Ins: endSymbol, TimeFrame: tf, Account: "default", CloseLong: true, CloseShort: true}
		engine.Of(j).BindRuntimeState(f.rt.Strategies, f.rt.Core, f.rt.Clock)
		engine.Of(j).BindRuntimeMarket(f.rt.Market.Prices, f.rt.Clock)
		j.Strat.OnOrderChange = func(_ *strat.StratJob, od *ormo.InOutOrder, kind int) {
			if kind == strat.OdChgExitFill {
				if od.Timeframe != tf {
					t.Errorf("job %s received %s order", tf, od.Timeframe)
				}
				seen = append(seen, tf)
			}
		}
		return j
	}
	fast, slow := build("1m"), build("5m")
	if err := f.manager.BindJobs([]*strat.StratJob{fast, slow}); err != nil {
		t.Fatal(err)
	}
	var fastOrder *ormo.InOutOrder
	for _, j := range []*strat.StratJob{fast, slow} {
		if err := j.Orders().Open(&strat.EnterReq{Tag: j.TimeFrame, Amount: 1}); err != nil {
			t.Fatal(err)
		}
		rows, _, err := f.manager.ProcessOrders(j)
		if err != nil || len(rows) != 1 {
			t.Fatal(rows, err)
		}
		if j == fast {
			fastOrder = rows[0]
		}
	}
	m := f.restart(t)
	fast, slow = build("1m"), build("5m")
	if err := m.BindJobs([]*strat.StratJob{fast, slow}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.ExitOpenOrders("BTC", &strat.ExitReq{StratName: "legacy", OrderID: fastOrder.ID, Tag: "fast-exit"}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		_ = m.UpdateByDataSeries(nil, nil)
		time.Sleep(20 * time.Millisecond)
	}
	if len(seen) != 1 || seen[0] != "1m" {
		t.Fatal("exit callback of a restored order went to the wrong job", seen)
	}
}

// Category (c), replacing TestSharedConstructorMigratesLegacyFeedCountdownWithoutRestartReset: the StopBars
// countdown of a resting entry lives with the owner and the journal knows the lot, so a robot restart between
// two bars neither resets nor duplicates the expiry.
func TestJournalRestartKeepsStopBarsCountdown(t *testing.T) {
	f := hubEndFixture(t)
	ends := hubRecordEnds(f)
	od, e := f.manager.EnterOrder(endSymbol, "1m", &strat.EnterReq{CommandID: "countdown", Tag: "x", Amount: 1, OrderType: core.OrderTypeLimit, Limit: 50, StopBars: 3})
	if e != nil || od == nil {
		t.Fatal(od, e)
	}
	hubExpireFeed(t, f, 1)
	hubIdle(t, f)
	if n := len(ends.exitFills(od.ID)); n != 0 {
		t.Fatal("expired one bar early", n)
	}
	f.restart(t)
	hubExpireFeed(t, f, 2)
	hubWaitExitFill(t, f, ends, od.ID)
	if n := len(ends.exitFills(od.ID)); n != 1 {
		t.Fatal("expiry delivered", n)
	}
}

// Category (c), replacing TestSharedPriorCheckpointSeedsAccountPendingProtectionOnRestart (the prior-version
// facade checkpoint of the removed replay-only manager): a protected lot of a restarted robot is restored from the
// journal without sending anything, the account still owns its stop-loss, and the stop closes the restored order.
func TestJournalRestartKeepsProtectedLotWithoutResending(t *testing.T) {
	f := newHubTSFixture(t, nil)
	od, e := f.manager.EnterOrder(endSymbol, "ws", &strat.EnterReq{CommandID: "protected", Tag: "protected", Amount: 1, StopLoss: 90})
	if e != nil || od == nil {
		t.Fatal(od, e)
	}
	held := hubHeld(t, f)
	if held == 0 {
		t.Fatal("entry did not fill")
	}
	fills := f.owner.adapter.Metrics().Fills
	m := f.restart(t)
	if err := m.UpdateByDataSeries(nil, nil); err != nil {
		t.Fatal(err)
	}
	if hubHeld(t, f) != held || f.owner.adapter.Metrics().Fills != fills {
		t.Fatal("restart must restore without sending", hubHeld(t, f), f.owner.adapter.Metrics())
	}
	restored := hubTSOrder(t, f, od.ID)
	if restored.Enter == nil || restored.Enter.Filled != 1 {
		t.Fatal("restored order lost its fill", restored)
	}
	hubSettle(t, f, 89, "stop-loss after restart", func() bool { return hubHeld(t, f) == 0 })
	restored = hubTSOrder(t, f, od.ID)
	if restored.Exit == nil || restored.Exit.Filled != 1 || restored.ExitTag != core.ExitTagStopLoss {
		t.Fatalf("restored protection did not close the order: %+v tag=%q", restored.Exit, restored.ExitTag)
	}
}
