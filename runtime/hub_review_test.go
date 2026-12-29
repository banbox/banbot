package runtime

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// What ai_advice.review.apply needs of the order manager of a trading run: a dry_run runtime with a Hub over a socket
// and the asynchronous command sender.

// slowOwner makes the owner take its time with edits, as a Hub across a network does.
type slowOwner struct{ exacct.HubPort }

func (s slowOwner) ApplyPendingCommand(ctx context.Context, key ledger.AccountKey, c exacct.PendingCommand) (int64, error) {
	if c.Action != exacct.PendingCreate {
		time.Sleep(100 * time.Millisecond)
	}
	return s.HubPort.ApplyPendingCommand(ctx, key, c)
}

// hubReviewRun holds one long order of 2 with a stop at 90 and a take-profit at 120.
func hubReviewRun(t *testing.T) (*hubTSFixture, func() *ormo.InOutOrder) {
	t.Helper()
	f := newHubTSFixtureWith(t, func(bridge *biz.HubOrderBridgeConfig) {
		bridge.SyncSend = false
		bridge.Client = slowOwner{bridge.Client}
	})
	f.rt.Orders.SetSoftwareEditListener(f.manager.EditOrder)
	od, err := f.manager.EnterOrder(&orm.Instrument{ID: 1, Symbol: "BTC"}, "ws",
		&strat.EnterReq{CommandID: "open", Tag: "r", Amount: 2, StopLoss: 90, TakeProfit: 120})
	if err != nil || od == nil {
		t.Fatal(od, err)
	}
	id := od.ID
	current := func() *ormo.InOutOrder {
		t.Helper()
		if !f.manager.FlushSends(10 * time.Second) {
			t.Fatal("commands stay unsent")
		}
		if err := f.manager.Poll(false); err != nil {
			t.Fatal(err)
		}
		rows, lock := f.rt.Orders.GetOpenODs("default")
		lock.Lock()
		defer lock.Unlock()
		if rows[id] == nil {
			t.Fatal("the order is gone")
		}
		return rows[id]
	}
	waitFor(t, "the entry to fill", 10*time.Second, func() bool { return current().Enter.Filled == 2 })
	return f, current
}

// A second cut takes its rate of what is left, and a finished partial exit is not a pending one.
func TestHubReviewExitPendingAfterPartialExit(t *testing.T) {
	f, current := hubReviewRun(t)
	for i, left := range []float64{1, 0.5} {
		od := current()
		if f.manager.ExitPending(od) {
			t.Fatalf("cut %d: an exit is pending before it: %+v", i, od.Exit)
		}
		if _, err := f.manager.ExitOrder(od, &strat.ExitReq{CommandID: "cut" + string(rune('a'+i)), Tag: "ai_review", ExitRate: 0.5}); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the cut to fill", 10*time.Second, func() bool { return current().HoldAmount() == left })
	}
	od := current()
	if f.manager.ExitPending(od) {
		t.Fatalf("finished cuts count as pending: tag %q exit %+v", od.ExitTag, od.Exit)
	}
	if _, err := f.manager.ExitOrder(od, &strat.ExitReq{CommandID: "rest", Tag: "tp", ExitRate: 0.5, OrderType: 2, Limit: 200}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the resting exit", 10*time.Second, func() bool { current(); return f.manager.ExitPending(current()) })
}

// The stop of a review and the strategy's take-profit edit of the same bar both reach the owner.
func TestHubReviewStopWithStrategyEdit(t *testing.T) {
	f, current := hubReviewRun(t)
	for bar := range 3 {
		od := current()
		if err := od.SetTakeProfit(&ormo.ExitTrigger{Price: 121 + float64(bar)}); err != nil {
			t.Fatal(err)
		}
		stop := 95 + float64(bar)
		if err := f.manager.SetReviewStop(od, &ormo.ExitTrigger{Price: stop, Tag: "ai_review"}, 100); err != nil {
			t.Fatal(err)
		}
		od = current()
		if sl, tp := od.GetStopLoss(), od.GetTakeProfit(); sl == nil || sl.Price != stop || tp == nil || tp.Price != 121+float64(bar) {
			t.Fatalf("bar %d: stop %+v take profit %+v", bar, sl, tp)
		}
	}
}

// A stop of a review the owner does not take is reported as an error, is not sent again later, and leaves the
// strategy's edit of the same bar in force.
func TestHubReviewStopNotTaken(t *testing.T) {
	for name, c := range map[string]struct {
		sync   bool
		refuse error
	}{
		"refused":     {refuse: ledger.Rejected(ledger.RejectLimitOffTick, "refused by the test")},
		"unconfirmed": {sync: true, refuse: exacct.ErrHubOperationFailed},
	} {
		t.Run(name, func(t *testing.T) {
			r := newEditRig(t, c.sync, nil)
			od := r.order(t)
			r.owner.mu.Lock()
			r.owner.refuse = func(cmd exacct.PendingCommand) error {
				for _, s := range cmd.Protections {
					if s.Kind == ledger.StopLossProtection && s.Level.InexactFloat64() == 96 {
						return c.refuse
					}
				}
				return nil
			}
			r.owner.mu.Unlock()
			setProfit(t, od, 110)
			if err := r.f.manager.SetReviewStop(od, &ormo.ExitTrigger{Price: 96, Tag: "ai_review"}, 100); err == nil {
				t.Fatal("a stop the owner does not hold was confirmed")
			}
			r.owner.mu.Lock()
			r.owner.refuse = nil
			r.owner.mu.Unlock()
			setProfit(t, r.order(t), 115)
			r.check(t, 90, 115)
		})
	}
}
