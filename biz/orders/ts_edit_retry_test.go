package orders

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat/engine"
)

type unreadablePending struct {
	account.HubPort
	reads atomic.Int32
	fail  int32
}

func (p *unreadablePending) PendingOrders(context.Context, ledger.AccountKey) ([]ledger.PendingDefinition, error) {
	if p.reads.Add(1) <= p.fail {
		return nil, account.ErrHubRequestFailed
	}
	return nil, nil
}

func stopEditFailed() bool {
	for _, condition := range botstatus.Conditions() {
		if condition.Code == botstatus.StopEditFailed && condition.Key == "7" && condition.ResolvedMS == 0 {
			return true
		}
	}
	return false
}

func TestUnreadableStopEditIsRetriedThenReported(t *testing.T) {
	old := hubEditRetryDelays
	hubEditRetryDelays = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	defer func() { hubEditRetryDelays = old }()
	botstatus.Clear(botstatus.StopEditFailed, "7")

	var reported atomic.Int64 // the rule journal hears it through this subscription
	run := func(fail int32) (*unreadablePending, *TSOrderMgr) {
		client := &unreadablePending{fail: fail}
		m := &TSOrderMgr{Ctx: context.Background(), Config: biz.HubOrderBridgeConfig{Client: client, Bridge: biz.SharedOrderBridgeConfig{
			Strategies: map[string]biz.SharedStrategyBinding{"s": {ID: "s"}}}}}
		m.Deps = &biz.RuntimeDeps{Env: &rtenv.Env{Core: &core.State{}}, Strategies: engine.NewState(), DefaultAccount: "main"}
		m.Deps.Strategies.AddStopEditFailSub("main", func(_ string, f core.StopEditFailure) { reported.Store(f.OrderID) })
		m.Journal.Lots = map[string]*HubProjectedLot{hubLotKey("s", "lot"): {}}
		od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 7, Strategy: "s"}, Info: map[string]any{"shared_lot": "lot",
			ormo.OdInfoStopLoss: &ormo.TriggerState{ExitTrigger: &ormo.ExitTrigger{Price: 90}}}}
		m.retryEdit(editSnapshot(od), ormo.OdInfoStopLoss, "7/stop", m.edits.next("7/stop"), account.ErrHubRequestFailed)
		return client, m
	}
	wait := func(reason string, done func() bool) {
		t.Helper()
		for deadline := time.Now().Add(30 * time.Second); !done(); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal(reason)
			}
		}
	}

	client, _ := run(100)
	wait("the edit was never reported as failed", stopEditFailed)
	wait("the failure was not offered to the order's rules", func() bool { return reported.Load() == 7 })
	if got := client.reads.Load(); got != 3 {
		t.Fatalf("%d reads", got)
	}

	// the read recovers and the definition is gone: the retry ends quietly
	botstatus.Clear(botstatus.StopEditFailed, "7")
	client, _ = run(1)
	wait("the edit was not retried", func() bool { return client.reads.Load() == 2 })
	time.Sleep(20 * time.Millisecond)
	if client.reads.Load() != 2 || stopEditFailed() {
		t.Fatalf("%d reads, failed=%v", client.reads.Load(), stopEditFailed())
	}
}

func TestEditSnapshotKeepsTheRequestedStop(t *testing.T) {
	trigger := &ormo.ExitTrigger{Price: 90}
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1}, Info: map[string]any{ormo.OdInfoStopLoss: &ormo.TriggerState{ExitTrigger: trigger}}}
	snapshot := editSnapshot(od)
	trigger.Price = 80
	if got := snapshot.GetStopLoss().Price; got != 90 {
		t.Fatalf("stop %v", got)
	}
}

// One condition per order: a protective failure is the one described, a change of another kind does not clear it,
// and a failure still standing keeps its correlation id.
func TestStopEditFailuresAreTrackedPerKind(t *testing.T) {
	t.Cleanup(func() { botstatus.Clear(botstatus.StopEditFailed, "7") })
	m := &TSOrderMgr{}
	m.Deps = &biz.RuntimeDeps{Env: &rtenv.Env{Core: &core.State{}}, Strategies: engine.NewState(), DefaultAccount: "main"}
	var seen []core.StopEditFailure
	m.Deps.Strategies.AddStopEditFailSub("main", func(_ string, f core.StopEditFailure) { seen = append(seen, f) })
	params := func() map[string]any {
		for _, c := range botstatus.Conditions() {
			if c.Code == botstatus.StopEditFailed && c.Key == "7" && c.ResolvedMS == 0 {
				return c.Params
			}
		}
		return nil
	}
	refused := errors.New("refused")
	m.editFailed(7, ormo.OdInfoStopLoss, refused)
	m.editFailed(7, ormo.OdInfoTakeProfit, refused)
	m.editFailed(7, ormo.OdInfoStopLoss, refused)
	if len(seen) != 3 || !seen[0].Protective || seen[1].Protective || seen[0].CorrelationID != seen[2].CorrelationID ||
		seen[0].CorrelationID == seen[1].CorrelationID {
		t.Fatalf("failures %+v", seen)
	}
	if p := params(); p["action"] != "stop_loss" || p["protective"] != true || p["correlation_id"] != seen[0].CorrelationID {
		t.Fatalf("params %v", p)
	}
	m.editApplied(7, ormo.OdInfoStopLoss)
	if p := params(); p["action"] != "take_profit" || p["protective"] != false {
		t.Fatalf("params %v", p)
	}
	m.editApplied(7, ormo.OdInfoTakeProfit)
	if p := params(); p != nil {
		t.Fatalf("still open %v", p)
	}
}
