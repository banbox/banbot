package runtime

import (
	"context"
	"testing"
	"time"

	ctl "github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/script"
	scriptsignal "github.com/banbox/banbot/script/signal"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

func rulesOf(t *testing.T, e *sigEnv) ctl.RuleController {
	t.Helper()
	c := ctl.RuleControllerOf(e.deps.Trading)
	if c == nil || c.Account() != "acc" {
		t.Fatal("no rule host bound")
	}
	return c
}

func syncRule(t *testing.T, c ctl.RuleController, src string, act scriptsignal.Activation) scriptsignal.RuleSpec {
	t.Helper()
	p, err := script.Compile("r", src, script.SlotSignal)
	if err != nil {
		t.Fatal(err)
	}
	rule := scriptsignal.RuleSpec{ID: "r", Version: 3, Hash: p.Hash, Source: src, Activation: act}
	st, err := c.Sync(scriptsignal.DesiredSet{Rules: []scriptsignal.RuleSpec{rule}})
	if err != nil || len(st.Rules) != 1 || st.Rules[0].SyncState != scriptsignal.SyncRunning {
		t.Fatal(st, err)
	}
	return rule
}

func eventsUntil(t *testing.T, e *sigEnv, c ctl.RuleController, kind string, advance bool) scriptsignal.Event {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		page, err := c.Events(0, 100)
		if err != nil {
			t.Fatal(err)
		}
		for _, ev := range page.Events {
			if ev.Kind == kind {
				return ev
			}
		}
		if advance {
			e.bar()
		}
		time.Sleep(15 * time.Millisecond)
	}
	page, _ := c.Events(0, 100)
	t.Fatalf("no %s event: %+v", kind, page.Events)
	return scriptsignal.Event{}
}

// A synced rule reaches the order manager through the same audited command path as scripts, with its stop.
func TestRuleEntryGoesThroughTheCommandService(t *testing.T) {
	e, mgr := enterFixture(t, `{side:'long', stopLossPct:0.03}`)
	c := rulesOf(t, e)
	syncRule(t, c, `const meta={name:'r',slot:'signal',capabilities:['notify','trade']};
function onBar(ctx){ ctx.enter({side:'short', stopLossPct:0.02, tag:'brk'}); }`, scriptsignal.Activation{
		Pairs: []string{"BTC/USDT"}, TimeFrames: []string{"1h"}, Carrier: "demo", MaxCost: 10, Confirmed: true,
		ExpiresMS: e.clock.Load() + 3600_000*24,
	})
	ev := eventsUntil(t, e, c, scriptsignal.EventSubmitted, true)
	if ev.Rule != "r" || ev.Version != 3 || ev.Account != "acc" {
		t.Fatalf("%+v", ev)
	}
	found := false
	for _, req := range mgr.list() {
		if req.Short {
			found = req.LegalCost == 10 && req.StopLoss > 101.9 && req.StopLoss < 102.1 && req.Tag == "brk"
		}
	}
	if !found {
		t.Fatalf("the rule's entry did not arrive with its cost, stop and tag: %+v", mgr.list())
	}
	if _, err := c.Kill("test"); err != nil || !c.State().Killed {
		t.Fatal(err)
	}
}

func TestRuleSeesOrderFillsAndReplays(t *testing.T) {
	e, _ := enterFixture(t, `{side:'long'}`)
	c := rulesOf(t, e)
	rule := syncRule(t, c, `const meta={name:'r',slot:'signal',capabilities:['notify']};
function onOrder(ctx){ ctx.notify('info', ctx.change + ' ' + ctx.order.id + ' ' + ctx.order.stopPrice); }`,
		scriptsignal.Activation{OrderEvents: []string{scriptsignal.OrderEnterFill}})
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 42, Symbol: "BTC/USDT", Status: ormo.InOutStatusFullEnter},
		Enter: &ormo.ExOrder{Side: banexg.OdSideBuy, Filled: 1, Average: 100}}
	e.deps.Strategies.FireOdChange("acc", od, strat.OdChgNew)
	e.deps.Strategies.FireOdChange("acc", od, strat.OdChgEnterFill)
	if ev := eventsUntil(t, e, c, scriptsignal.EventNotice, false); ev.Message != "enter_fill 42 0" {
		t.Fatalf("%+v", ev)
	}
	e.waitText("enter_fill 42 0")

	rule.Source = `const meta={name:'r',slot:'signal',capabilities:['notify']}; function onBar(ctx){ ctx.notify('info','x'); }`
	p, err := script.Compile("r", rule.Source, script.SlotSignal)
	if err != nil {
		t.Fatal(err)
	}
	rule.Hash, rule.Activation = p.Hash, scriptsignal.Activation{Pairs: []string{"BTC/USDT"}, TimeFrames: []string{"1h"}}
	res, err := c.Replay(context.Background(), scriptsignal.ReplayRequest{Rule: rule, FromMS: e.clock.Load() - 5*sigHour, ToMS: e.clock.Load()})
	if err != nil || res.Evaluations != 5 || res.Fires != 5 {
		t.Fatal(res, err)
	}
	// a replay leaves the journal and the running rules alone
	page, _ := c.Events(0, 100)
	if len(page.Events) != 1 {
		t.Fatalf("%+v", page.Events)
	}
}

// The close of an order reaches the rule host with its reason, price and realised result.
func TestRuleOrderEventCarriesTheOutcome(t *testing.T) {
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 9, Symbol: "BTC/USDT", Short: true, Status: ormo.InOutStatusFullExit,
		ExitTag: core.ExitTagStopLoss, Profit: -0.4, ProfitRate: -0.04},
		Enter: &ormo.ExOrder{Filled: 0.1, Average: 100}, Exit: &ormo.ExOrder{Filled: 0.1, Average: 102}}
	ev, ok := orderEvent("acc", od, strat.OdChgExitFill)
	if !ok || ev.Change != scriptsignal.OrderExitFill || ev.ExitTag != core.ExitTagStopLoss || ev.ExitPrice != 102 ||
		ev.Order.Profit != -0.4 || ev.Order.ProfitRate == nil || *ev.Order.ProfitRate != -0.04 {
		t.Fatalf("%+v %v", ev, ok)
	}
}
