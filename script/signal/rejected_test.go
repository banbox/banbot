package signal_test

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/signal"
)

// openOnce records an entry it asked for and forgets it when the engine says it was refused.
const openOnce = `function onTick(ctx){
  if (ctx.state.opened) return;
  ctx.enter({side:'long', stopLossPct:0.03});
  ctx.state.opened = true;
}
function onOrder(ctx){
  if (ctx.change !== 'enter_rejected') return;
  ctx.state.opened = false;
  ctx.notify('info', 'retry later: ' + ctx.order.reason);
}`

func TestARejectedEntryReachesTheScriptThatSubmittedIt(t *testing.T) {
	e := newEnv(t)
	e.sink.ids = []int64{41}
	e.one("o", openOnce, func(a *signal.Activation) { a.OrderEvents = []string{signal.OrderEnterRejected} })
	e.step(1000, 1)
	rejected := signal.OrderEvent{Account: "main", Change: signal.OrderEnterRejected,
		Order: script.Position{ID: 41, Symbol: btc, Strategy: "carrier", Reason: "venue_minimum"}}
	before := e.runs()
	e.h.OnOrder(rejected)
	e.h.OnOrder(rejected) // delivered once
	wait(t, "onOrder", func() bool { return e.runs() > before && e.count(signal.EventNotice) == 1 })
	var failed, notice signal.Event
	for _, ev := range e.events() {
		switch ev.Kind {
		case signal.EventFailed:
			failed = ev
		case signal.EventNotice:
			notice = ev
		}
	}
	if failed.OrderID != 41 || !strings.Contains(failed.Message, "venue_minimum") || e.count(signal.EventFailed) != 1 {
		t.Fatalf("failed event: %+v", e.events())
	}
	if !strings.Contains(notice.Message, "retry later: venue_minimum") {
		t.Fatalf("notice: %+v", notice)
	}
	e.step(16*60_000, 1) // ctx.state was reset, so the script opens again
	if n := len(e.sink.list()); n != 2 {
		t.Fatalf("entries %d: %v", n, e.kinds())
	}
}

func TestARejectionIsRecordedForRulesWithoutOnOrderAndOnlyForTheirOwnEntry(t *testing.T) {
	e := newEnv(t)
	e.sink.ids = []int64{41}
	e.one("o", `function onTick(ctx){ if (!ctx.state.done) { ctx.enter({side:'long'}); ctx.state.done = true; } }`, nil)
	e.step(1000, 1)
	e.h.OnOrder(signal.OrderEvent{Account: "main", Change: signal.OrderEnterRejected, Order: script.Position{ID: 40, Symbol: btc}})
	e.h.OnOrder(signal.OrderEvent{Account: "main", Change: signal.OrderEnterRejected, Order: script.Position{ID: 41, Symbol: btc, Reason: "r"}})
	wait(t, "failed event", func() bool { return e.count(signal.EventFailed) == 1 })
	if ev := e.events()[len(e.events())-1]; ev.OrderID != 41 {
		t.Fatalf("%+v", ev)
	}
}

func TestTheStopGuardOfAnEntryOnlyWatchesItsOrder(t *testing.T) {
	e := newEnv(t)
	e.sink.ids = []int64{41}
	e.one("g", `function onTick(ctx){ if (!ctx.state.done) { ctx.enter({side:'long', stopLossPct:0.03}); ctx.state.done = true; } }`, nil)
	e.step(1000, 1)
	// the entry was dropped; a later order of the carrier strategy without a stop is not this rule's
	e.book.set(position(99, 0, 45000, 0))
	for i := 0; i < 4; i++ {
		e.step(3000, 1)
	}
	for _, c := range e.sink.list()[1:] {
		t.Fatalf("the guard acted on another order: %+v", c.Intent)
	}
}

func TestLeverageAboveTheRuleMaximumIsBlocked(t *testing.T) {
	e := newEnv(t)
	e.one("l", `function onTick(ctx){ ctx.enter({side:'long', leverage:3}); }`, func(a *signal.Activation) { a.Limits.MaxLeverage = 2 })
	e.step(1000, 1)
	if len(e.sink.list()) != 0 || e.count(signal.EventBlocked) != 1 {
		t.Fatal(e.kinds())
	}
}
