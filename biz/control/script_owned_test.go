package control

import (
	"errors"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
)

// realRuleFixture is a real-money account with the pre-authorization store open and no rule in it.
func realRuleFixture(t *testing.T) (*ruleFixture, *ScriptPreAuthGuard, *core.KillSwitch) {
	f := newRuleFixture(t, core.EnvProd, 1)
	kill := &core.KillSwitch{}
	g, err := OpenScriptPreAuthGuard(kill, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = g.Close() })
	g.AllowRealAccount = func() bool { return true }
	BindScriptPreAuth(f.deps.Trading, g)
	return f, g, kill
}

func (f *ruleFixture) add(id int64, strategy string) *ormo.InOutOrder {
	od := &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: id, Symbol: "BTC/USDT", Strategy: strategy, Status: ormo.InOutStatusFullEnter, InitPrice: 100},
		Enter:  &ormo.ExOrder{Side: banexg.OdSideBuy, Filled: 1, Average: 100},
	}
	open, lock := f.deps.Orders.GetOpenODs("a")
	lock.Lock()
	open[id] = od
	lock.Unlock()
	od.BindState(f.deps.Orders)
	return od
}

// Q-014: a rule's exits and stops on the positions it opened need no live pre-authorization.
func TestProtectiveActionsOutliveThePreAuthorization(t *testing.T) {
	f, g, kill := realRuleFixture(t)
	f.add(8, "demo") // someone else's order under the same carrier
	exit := RemoteScript{Symbol: "BTC/USDT", OrderID: 7, Rule: true, Hash: "h"}
	stop := RemoteScript{Symbol: "BTC/USDT", OrderID: 7, StopPrice: 95, Rule: true, Hash: "h"}
	wantErr(t, f.run(RemoteActionScriptExit, exit), "blocked")

	if err := g.recordOwned("a", "rule:r", "cmd-7"); err != nil {
		t.Fatal(err)
	}
	if err := g.setOwned("a", "cmd-7", 7); err != nil {
		t.Fatal(err)
	}
	if err := f.run(RemoteActionScriptSetStop, stop); err != nil {
		t.Fatal(err)
	}
	if stopOf(f.order) != 95 {
		t.Fatal(stopOf(f.order))
	}
	if err := f.run(RemoteActionScriptExit, exit); err != nil {
		t.Fatal(err)
	}
	if err := f.run(RemoteActionScriptExit, RemoteScript{Symbol: "BTC/USDT", Carrier: "demo", Rule: true, Hash: "h"}); err != nil {
		t.Fatal(err)
	}
	if len(f.mgr.exits) != 2 || f.mgr.exits[1].OrderID != 7 {
		t.Fatalf("a symbol exit without pre-authorization must close owned orders only: %+v", f.mgr.exits)
	}
	// not the other script's, not the other order, and opening stays forbidden
	wantErr(t, f.run(RemoteActionScriptExit, RemoteScript{ID: "other", Symbol: "BTC/USDT", OrderID: 7, Rule: true}), "blocked")
	wantErr(t, f.run(RemoteActionScriptExit, RemoteScript{Symbol: "BTC/USDT", OrderID: 8, Rule: true}), "blocked")
	wantErr(t, f.run(RemoteActionScriptEnter, RemoteScript{Symbol: "BTC/USDT", Side: "long", Carrier: "demo", Cost: 10, Rule: true}), "blocked")
	// the kill switch still stops everything
	kill.Trip("stop", "test")
	if f.run(RemoteActionScriptExit, exit) == nil {
		t.Fatal("exit under the kill switch")
	}
}

// Q-015: an order named by id is judged by its own strategy.
func TestExitByIDChecksTheOrdersStrategy(t *testing.T) {
	f, g, _ := realRuleFixture(t)
	now := time.Now()
	if _, err := g.Create(ScriptPreAuth{Script: "r", Hash: "h", Account: "a", Carrier: "mine", Symbols: []string{"BTC/USDT"},
		MaxCost: 100, DailyMaxNotional: 1000, DailyMaxCount: 5, ValidFromMS: now.Add(-time.Minute).UnixMilli(),
		ValidUntilMS: now.Add(time.Hour).UnixMilli()}, "human"); err != nil {
		t.Fatal(err)
	}
	// the order belongs to strategy demo, the activation's carrier is mine
	wantErr(t, f.run(RemoteActionScriptExit, RemoteScript{Symbol: "BTC/USDT", OrderID: 7, Carrier: "mine", Rule: true, Hash: "h"}), "carrier")
	if len(f.mgr.exits) != 0 {
		t.Fatal(f.mgr.exits)
	}
}

type ownerMgr struct {
	*ruleExitMgr
	held  float64
	fail  error
	moved []float64
}

func (m *ownerMgr) ProtectedStops() (func(string, string) float64, error) {
	return func(string, string) float64 { return m.held }, nil
}

func (m *ownerMgr) MoveStop(_ int64, _, _, _ string, trigger ormo.ExitTrigger) error {
	if m.fail == nil {
		m.moved = append(m.moved, trigger.Price)
		m.held = trigger.Price
	}
	return m.fail
}

// Q-011, Q-012: where another owner holds the stop, its answer is the result and the shared order is not written.
func TestSetStopReportsTheOwnersAnswer(t *testing.T) {
	f := newRuleFixture(t, core.EnvDryRun, 1)
	owner := &ownerMgr{ruleExitMgr: f.mgr, held: 80, fail: errors.New("the order owner refused the stop")}
	f.deps.Trading.SetOrderManager("a", owner)
	f.order.SetInfo("shared_lot", "lot-7")
	set := func(price float64) error {
		return f.run(RemoteActionScriptSetStop, RemoteScript{Symbol: "BTC/USDT", OrderID: 7, StopPrice: price, Rule: true})
	}
	wantErr(t, set(90), "refused")
	owner.fail = nil
	if err := set(90); err != nil {
		t.Fatal(err)
	}
	if err := set(85); err != nil || len(owner.moved) != 1 {
		t.Fatal("a loosening price must not reach the owner", err, owner.moved)
	}
	if f.edits != 0 || stopOf(f.order) != 0 {
		t.Fatal("the shared order view was written", f.edits, stopOf(f.order))
	}
}
