package trader

import (
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/strat/engine"

	"context"
	"fmt"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

func TestLiveFakeVenueRefusedEntryIsNotRetried(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice("BTC/USDT:USDT", 100)
	rt := w.start()
	defer rt.Stop()
	v := w.venues["fv-crypto"]
	v.setMode(func(fvCreate) fvMode { return fvRefuse })
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 08:00", 100, nil)
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 09:00", 100, func(job *strat.StratJob) {
		_ = engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "btc", Amount: 1})
	})
	// the refusal reaches the strategy once, typed, as the next bar starts
	// "no open order" is also true before the order exists, so wait for the typed refusal itself: the projection
	// counts it just before it queues EvtOrderRejected for the next bar.
	fvEventually(t, "the refusal to reach the strategy state", func() bool {
		return len(v.createLog()) >= 1 && rt.env.deps.Strategies.RejectCounts()[exacct.RejectVenueRefused] >= 1
	})
	fvEventually(t, "the refused entry to end", func() bool {
		return len(fvOpenOrders(rt, fvAccCrypt)) == 0 || fvOpenOrders(rt, fvAccCrypt)[0].Status >= ormo.InOutStatusFullExit
	})
	time.Sleep(1500 * time.Millisecond)
	if n := len(v.createLog()); n != 1 {
		t.Fatalf("a refused entry was sent %d times", n)
	}
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 10:00", 100, nil)
	rejected := fvRejections(rt)
	if len(rejected) != 1 || rejected[0].Reason != exacct.RejectVenueRefused || !rejected[0].Enter {
		t.Fatalf("typed rejections: %+v", rejected)
	}
	if n := len(v.createLog()); n != 1 {
		t.Fatalf("creates after the next bar: %d", n)
	}
}

func fvRejections(rt *fvRuntime) []strat.Rejection {
	var out []strat.Rejection
	fvEnvMu.Lock()
	defer fvEnvMu.Unlock()
	for _, evt := range rt.env.events {
		if evt.Kind == strat.EvtOrderRejected && evt.Reject != nil {
			out = append(out, *evt.Reject)
		}
	}
	return out
}

// A rate limit is retried a bounded number of times under the same client id; when the venue keeps throttling the
// entry ends with one typed venue_throttled rejection and the venue saw only the bounded attempts.
func TestLiveFakeVenueThrottledEntryIsBoundedThenTyped(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice("BTC/USDT:USDT", 100)
	w.guard = exacct.SubmitGuardConfig{ThrottleBase: 5 * time.Millisecond, ThrottleCap: 20 * time.Millisecond, ThrottleTotal: time.Second, ThrottleAttempts: 4}
	rt := w.start()
	defer rt.Stop()
	v := w.venues["fv-crypto"]
	v.setMode(func(fvCreate) fvMode { return fvThrottle })
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 08:00", 100, nil)
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 09:00", 100, func(job *strat.StratJob) {
		_ = engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "btc", Amount: 1})
	})
	fvEventually(t, "the bounded attempts", func() bool { return len(v.createLog()) >= 4 })
	time.Sleep(time.Second)
	creates := v.createLog()
	if len(creates) != 4 {
		t.Fatalf("a throttled entry was sent %d times, want exactly the 4 bounded attempts", len(creates))
	}
	for _, c := range creates {
		if c.Client != creates[0].Client {
			t.Fatalf("a throttle retry changed the client order id: %+v", creates)
		}
	}
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 10:00", 100, nil)
	if got := fvRejections(rt); len(got) != 1 || got[0].Reason != exacct.RejectVenueThrottled {
		t.Fatalf("typed rejections: %+v", got)
	}
}

// The order-rate guard stops a runaway: with a tiny limit the account trips to a visible halted state and the
// venue sees no more orders.
func TestLiveFakeVenueOrderRateGuardHaltsTheAccount(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice("BTC/USDT:USDT", 100)
	// the guard counts sends on the wall clock: the window must outlast the test however starved the machine is
	w.guard = exacct.SubmitGuardConfig{MaxOrders: 2, Window: time.Hour}
	rt := w.start()
	defer rt.Stop()
	v := w.venues["fv-crypto"]
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 08:00", 100, nil)
	for i, at := range []string{"2030-03-06 09:00", "2030-03-06 10:00", "2030-03-06 11:00", "2030-03-06 12:00"} {
		_ = fvBarErr(rt, "BTC/USDT:USDT", at, 100, func(job *strat.StratJob) {
			_ = engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: fmt.Sprintf("btc%d", i), Amount: 1})
		})
		// the simulated clock runs ahead of real time: let the sender apply this bar's command before the next bar
		rt.account(fvAccCrypt).mgr.FlushSends(5 * time.Second)
	}
	time.Sleep(300 * time.Millisecond)
	a := rt.account(fvAccCrypt)
	if h := a.service.OrderHalt(); !h.Halted || h.Limit != 2 {
		t.Fatalf("the account must be visibly halted: %+v", h)
	}
	if n := len(v.createLog()); n != 2 {
		t.Fatalf("a halted account sent %d orders, want the 2 allowed", n)
	}
	if err := a.service.ResetOrderHalt(context.Background(), "test"); err != nil {
		t.Fatal(err)
	}
	if a.service.OrderHalt().Halted {
		t.Fatal("reset must clear the halted state")
	}
}

// A refused exit is final for that request: one create at the venue, one typed rejection, the position stays open
// (the strategy decides what to do next), and the tick cadence never repeats it.
func TestLiveFakeVenueRefusedExitIsNotRetried(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice("BTC/USDT:USDT", 100)
	rt := w.start()
	defer rt.Stop()
	v := w.venues["fv-crypto"]
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 08:00", 100, nil)
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 09:00", 100, fvOpenLong(t, "btc", 1))
	fvEventually(t, "the entry fill", func() bool {
		ods := fvOpenOrders(rt, fvAccCrypt)
		return len(ods) == 1 && ods[0].Enter.Filled == 1
	})
	v.setMode(func(c fvCreate) fvMode { return fvRefuse })
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 10:00", 100, func(job *strat.StratJob) {
		if err := engine.Of(job).SubmitExit(&strat.ExitReq{Tag: "test", Dirt: core.OdDirtLong}); err != nil {
			t.Errorf("close: %v", err.Short())
		}
	})
	time.Sleep(1500 * time.Millisecond)
	if n := len(v.createLog()); n != 2 {
		t.Fatalf("a refused exit was sent %d times (entry + exit = 2)", n)
	}
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 11:00", 100, nil)
	got := fvRejections(rt)
	if len(got) != 1 || got[0].Enter || got[0].Reason != exacct.RejectVenueRefused {
		t.Fatalf("typed rejections: %+v", got)
	}
	if v.position("BTC/USDT:USDT") != 1 {
		t.Fatalf("position %v", v.position("BTC/USDT:USDT"))
	}
}

// The old leg of a contract roll is refused by the venue (a limit lock): it is not resent at millisecond cadence.
// The close is one create per roll attempt, the strategy hears one typed rejection, and later bars repeat nothing
// at the venue for the same refused command.
func TestLiveFakeVenueRollOldLegRefusedIsNotResentInALoop(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice("ag2404", 5000)
	w.setPrice("ag2405", 5100)
	rt := w.start()
	defer rt.Stop()
	r := fvStartRoll(t, w, rt, true)
	fvEventually(t, "the entry fill", func() bool {
		ods := fvOpenOrders(rt, fvAccFut)
		return len(ods) == 1 && ods[0].Enter.Filled == 2
	})
	r.fut.setMode(func(c fvCreate) fvMode {
		if c.Symbol == "ag2404" && c.Side == "sell" {
			return fvRefuse
		}
		return fvFill
	})
	r.bar("2030-03-06 14:00", 5100, nil)
	r.bar("2030-03-06 15:00", 5100, nil)
	time.Sleep(1500 * time.Millisecond)
	sells := 0
	for _, c := range r.fut.createsOf("ag2404") {
		if c.Side == "sell" {
			sells++
		}
	}
	if sells > 2 {
		t.Fatalf("a refused old-leg close was resent %d times within the roll bars", sells)
	}
}

// A lot the manager created right after submitting an entry has no owner event yet, and a projection page fetched
// before the submission can still be applied after it. Such a page shows no pending definition for the lot, which
// must not read as an ended entry (it would end the order with a generic cause and hide the typed refusal).
func TestHubProvisionalLotIsNotAnEndedEntry(t *testing.T) {
	m := &orders.TSOrderMgr{Pending: map[string]ledger.PendingDefinition{}}
	lot := &orders.HubProjectedLot{Provisional: true}
	if m.EntryEndedLocked("k", lot, 0) || m.MarkEntryEndLocked("k", lot, 0) || lot.EndNotified {
		t.Fatalf("a provisional lot was reported ended: %+v", lot)
	}
	lot.Provisional = false
	if !m.EntryEndedLocked("k", lot, 0) {
		t.Fatal("a replayed lot without a pending definition and without fills is an ended entry")
	}
}
