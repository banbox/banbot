package trader

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
)

// A robot of env: test runs the production code path on the venue's test environment: entry, fill, software
// protection and exit are sent and persisted like in production, the account is the testnet identity (never the
// production one), and a restart recovers the open position without resending.
func TestLiveFakeVenueTestnetLifecycleAndRestart(t *testing.T) {
	w := newFVWorld(t, fvSpecs()[:1])
	w.env = core.RunEnvTest
	w.setPrice("BTC/USDT:USDT", 100)
	rt := w.start()
	t.Cleanup(rt.Stop)
	v := w.venues["fv-crypto"]
	a := rt.account(fvAccCrypt)
	if got := rt.env.deps.Core.EnvKind(); got != core.EnvTest || !rt.env.deps.Core.IsReal() {
		t.Fatalf("runtime env %v real=%v, want the test environment as a real account", got, rt.env.deps.Core.IsReal())
	}
	if a.key.VenueSessionIdentity != "fv-crypto/fake/test" {
		t.Fatalf("testnet account identity %q", a.key.VenueSessionIdentity)
	}

	// entry with a stop-loss: the entry is sent and filled, the position is in the ledger
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 08:00", 100, nil)
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 09:00", 100, func(job *strat.StratJob) {
		if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "btc", Amount: 1, StopLoss: 95}); err != nil {
			t.Fatalf("enter: %v", err.Short())
		}
	})
	fvEventually(t, "the entry at the venue", func() bool { return len(v.createLog()) == 1 && v.position("BTC/USDT:USDT") == 1 })
	if c := v.createLog()[0]; c.Side != "buy" || c.Amount != 1 || c.Client == "" {
		t.Fatalf("entry sent as %+v", c)
	}
	fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool {
		return len(s.ActualPositions) == 1 && s.ActualPositions[0].SignedSteps == 10
	})

	// restart in the middle of the position: recovered from the persisted state, nothing is resent
	sent := fvCreateKeys(v)
	rt.Stop()
	rt = w.start()
	t.Cleanup(rt.Stop)
	a = rt.account(fvAccCrypt)
	snap := fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool {
		return len(s.ActualPositions) == 1 && s.ActualPositions[0].SignedSteps == 10
	})
	_ = snap
	if open := fvOpenOrders(rt, fvAccCrypt); len(open) != 1 || open[0].Symbol != "BTC/USDT:USDT" {
		t.Fatalf("the open round trip of the testnet account was not recovered at the restart: %v", open)
	}
	if got := fvCreateKeys(v); strings.Join(got, ";") != strings.Join(sent, ";") {
		t.Fatalf("the restart resent orders: %v -> %v", sent, got)
	}
	if got := rt.env.deps.Core.EnvKind(); got != core.EnvTest {
		t.Fatalf("restarted runtime env %v", got)
	}

	// protection: the price falls through the stop, the software stop-loss exits the position at the venue
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 10:00", 90, nil)
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 11:00", 90, nil)
	fvEventually(t, "the protective exit at the venue", func() bool { return len(v.createLog()) == 2 && v.position("BTC/USDT:USDT") == 0 })
	if c := v.createLog()[1]; c.Side != "sell" || c.Amount != 1 {
		t.Fatalf("protective exit sent as %+v", c)
	}
	fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvSteps(s, "BTC/USDT:USDT") == 0 })
	fvEventually(t, "the round trip to close by the stop-loss", func() bool {
		open := fvOpenOrders(rt, fvAccCrypt)
		return len(open) == 1 && open[0].Status >= ormo.InOutStatusFullExit && open[0].ExitTag == "stop_loss"
	})
}
