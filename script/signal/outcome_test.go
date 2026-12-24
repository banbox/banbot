package signal_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/signal"
)

// exitFill is the engine's report that an order closed for the given reason.
func (e *env) exitFill(id int64, tag string, price, profit float64) {
	rate := profit / 1000
	e.h.OnOrder(signal.OrderEvent{Account: "main", Change: signal.OrderExitFill, ExitTag: tag, ExitPrice: price,
		Order: script.Position{ID: id, Symbol: btc, Strategy: "carrier", EnterPrice: 45000, Profit: profit, ProfitRate: &rate}})
}

func (e *env) closed() []signal.Event {
	var out []signal.Event
	for _, ev := range e.events() {
		if ev.Kind == signal.EventClosed {
			out = append(out, ev)
		}
	}
	return out
}

func (e *env) waitClosed(n int) []signal.Event {
	e.t.Helper()
	wait(e.t, "closed events", func() bool { return len(e.closed()) >= n })
	time.Sleep(20 * time.Millisecond)
	got := e.closed()
	if len(got) != n {
		e.t.Fatalf("want %d closed events, got %+v", n, got)
	}
	return got
}

// A position closed by a rule's stop, its exit, its entry's stop or the stop guard is recorded with the result.
func TestCloseCausedByARuleIsRecorded(t *testing.T) {
	const setStop = `function onTick(ctx){ for (const p of ctx.query.positions()) ctx.setStop({orderId: p.id, price: 44000}); }`
	positions := func(a *signal.Activation) { a.Pairs = []string{signal.PairsPositions} }
	t.Run("stop moved by a rule", func(t *testing.T) {
		e := newEnv(t)
		e.book.set(position(5, 0, 45000, 0))
		e.one("trail", setStop, positions)
		e.step(1000, 1)
		e.exitFill(5, "exit_signal", 46000, 10) // the strategy's own exit is not the rule's doing
		e.book.set()
		e.exitFill(5, "script_stop", 44000, -12.5)
		ev := e.waitClosed(1)[0]
		if ev.Rule != "trail" || ev.OrderID != 5 || ev.Symbol != btc || ev.Level != "warn" ||
			ev.Detail["reason"] != "script_stop" || ev.Detail["profit"] != -12.5 || ev.Detail["exit_price"] != 44000.0 ||
			!strings.Contains(ev.Message, "-12.5") {
			t.Fatalf("%+v", ev)
		}
		e.exitFill(5, "script_stop", 44000, -12.5) // delivered again after a restart
		time.Sleep(50 * time.Millisecond)
		e.waitClosed(1)
	})
	t.Run("a stop change that could not be applied", func(t *testing.T) {
		e := newEnv(t)
		e.book.set(position(5, 0, 45000, 0))
		e.one("trail", setStop, positions)
		e.step(1000, 1)
		e.h.OnStopEditFailed("main", core.StopEditFailure{OrderID: 5, Action: core.StopActionStopLoss, Protective: true,
			CorrelationID: "stop_edit-5", Reason: "the order owner refused it"})
		e.h.OnStopEditFailed("main", core.StopEditFailure{OrderID: 6, Reason: "not an order of any rule"})
		find := func() (out []signal.Event) {
			for _, ev := range e.events() {
				if ev.Kind == signal.EventStopEditFailed {
					out = append(out, ev)
				}
			}
			return
		}
		wait(t, "stop_edit_failed", func() bool { return len(find()) > 0 })
		if d := find()[0].Detail; d["action"] != "stop_loss" || d["protective"] != true || d["correlation_id"] != "stop_edit-5" {
			t.Fatalf("detail %v", d)
		}
		if got := find(); len(got) != 1 || got[0].Rule != "trail" || got[0].OrderID != 5 || got[0].Symbol != btc ||
			got[0].Level != "error" || got[0].Detail["reason"] != "the order owner refused it" {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("the stop outlives its rule and a restart", func(t *testing.T) {
		e := newEnv(t)
		e.book.set(position(5, 0, 45000, 0))
		e.one("trail", setStop, positions)
		e.step(1000, 1)
		e.sync() // the rule is disabled; the stop stays on the order
		e.h.Stop()
		e.open()
		e.exitFill(5, "script_stop", 44000, -12.5)
		if ev := e.waitClosed(1)[0]; ev.Rule != "trail" {
			t.Fatalf("%+v", ev)
		}
	})
	t.Run("rule exit", func(t *testing.T) {
		e := newEnv(t)
		e.book.set(position(5, -0.1, 45000, 0))
		e.one("cut", `function onTick(ctx){ for (const p of ctx.query.positions()) ctx.exit({orderId: p.id, tag: 'loss_cut'}); }`, positions)
		e.step(1000, 1)
		e.exitFill(5, "loss_cut", 41000, -40)
		if ev := e.waitClosed(1)[0]; ev.Rule != "cut" || ev.Detail["reason"] != "loss_cut" {
			t.Fatalf("%+v", ev)
		}
	})
	t.Run("stop of an entry of the rule", func(t *testing.T) {
		e := newEnv(t)
		e.sink.ids = []int64{7}
		e.one("open", `function onTick(ctx){ ctx.enter({side:'long', stopLossPct:0.03}); }`, nil)
		e.step(1000, 1)
		e.exitFill(7, "stop_loss", 43650, -30)
		if ev := e.waitClosed(1)[0]; ev.Rule != "open" || ev.OrderID != 7 {
			t.Fatalf("%+v", ev)
		}
	})
	t.Run("dry run records nothing", func(t *testing.T) {
		e := newEnv(t)
		e.book.set(position(5, 0, 45000, 0))
		e.one("trail", setStop, func(a *signal.Activation) { positions(a); a.DryRun = true })
		e.step(1000, 1)
		e.exitFill(5, "script_stop", 44000, -1)
		time.Sleep(50 * time.Millisecond)
		e.waitClosed(0)
	})
}

// A call that runs out of time while waiting (slow venue, loaded host) is not the script's fault: it does not count
// toward auto-disable, and a protecting rule that keeps being skipped says so.
func TestStarvedCallsDoNotDisableARule(t *testing.T) {
	e := newEnv(t, func(e *env) { e.timeout = 40 * time.Millisecond })
	e.market.delay.Store(int64(90 * time.Millisecond))
	e.one("slow", `function onTick(ctx){ ctx.data.ticker(); for (let i=0;i<1000;i++){} }`, nil)
	for i := 0; i < 7; i++ {
		e.step(61_000, 0)
		wait(t, "the call", func() bool { return e.h.Status()[0].Skipped > int64(i) })
	}
	st := e.h.Status()
	if len(st) != 1 || st[0].Failures != 0 || e.count(signal.EventAutoDisabled) != 0 {
		t.Fatalf("%+v %v", st, e.kinds())
	}
	lost := 0
	for _, ev := range e.events() {
		if ev.Kind == signal.EventProtectionLost {
			lost++
			if ev.Detail["reason"] != "starved" || ev.Level != "error" {
				t.Fatalf("%+v", ev)
			}
		}
	}
	if lost != 1 {
		t.Fatalf("one notice per episode, got %d: %v", lost, e.kinds())
	}
}

// A script that uses its budget on the CPU is still disabled.
func TestASlowScriptIsStillDisabled(t *testing.T) {
	e := newEnv(t, func(e *env) { e.timeout = 40 * time.Millisecond })
	e.one("spin", `function onTick(ctx){ for(;;){} }`, nil)
	// on a loaded host the first calls may get too little CPU to be told apart from waiting ones: they are skipped
	// until their CPU time adds up, and then count
	for deadline := time.Now().Add(patience); e.count(signal.EventAutoDisabled) == 0 && time.Now().Before(deadline); {
		before := e.calls()
		e.clk.Add(61_000) // not step: the removed rule takes its counts with it
		e.h.Tick()
		wait(t, "the call", func() bool { return e.calls() > before || e.count(signal.EventAutoDisabled) == 1 })
		time.Sleep(5 * time.Millisecond)
	}
	wait(t, "auto disable", func() bool { return e.count(signal.EventAutoDisabled) == 1 })
}

// A replay says what it could not evaluate, so that a test that saw nothing does not pass for one.
func TestReplayReportsWhatItDidNotEvaluate(t *testing.T) {
	bars := loadBars(t)
	first, end := bars.span()
	run := func(body string, from, to int64, pos *signal.SyntheticPosition, mod func(*signal.Activation)) *signal.ReplayResult {
		t.Helper()
		act := signal.Activation{Pairs: []string{btc}, Capabilities: allCaps, TimeFrames: []string{"15m"}}
		if mod != nil {
			mod(&act)
		}
		spec, err := signal.CompileRule("main", ruleOf(t, "r", src("r", body), act))
		if err != nil {
			t.Fatal(err)
		}
		res, err := signal.Replay(context.Background(), signal.ReplayInput{Spec: spec, Bars: bars, FromMS: from, ToMS: to, Position: pos})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	const nop = `function onBar(ctx){}`
	if res := run(nop, first+2*86400_000, end, nil, nil); res.Evaluations == 0 || len(res.Incomplete) != 0 {
		t.Fatalf("complete data: %+v", res)
	}
	// nothing recorded for the window: the newest bar is missing
	if res := run(nop, end, end+2*86400_000, nil, nil); res.Evaluations != 0 || len(res.Incomplete) == 0 {
		t.Fatalf("no data: %+v", res)
	}
	// a third of the window is older than the data
	if res := run(nop, first-(end-first)/2, end, nil, nil); len(res.Incomplete) == 0 {
		t.Fatalf("partial data: %+v", res)
	}
	// a position without a price starts at the first price of the window
	res := run(`function onBar(ctx){ const p = ctx.query.positions()[0]; ctx.notify('info', String(p.enterPrice)) }`,
		first+2*86400_000, end, &signal.SyntheticPosition{Side: "long"}, nil)
	if len(res.Errors) != 0 || res.Position == nil || res.Position.EntryPrice <= 0 || res.Position.Symbol != btc || res.Fires == 0 {
		t.Fatalf("synthetic position: %+v", res)
	}
	// an order rule listening for a close runs even when the position survives the window
	res = run(`function onOrder(ctx){ ctx.notify('info', ctx.change) }`, first+2*86400_000, end,
		&signal.SyntheticPosition{Side: "long"}, func(a *signal.Activation) {
			a.TimeFrames, a.OrderEvents = nil, []string{signal.OrderExitFill}
		})
	if res.Evaluations != 1 || res.Fires != 1 {
		t.Fatalf("exit_fill only: %+v", res)
	}
	// an error names its line
	res = run("function onBar(ctx){\n  const a = null;\n  a.here();\n}", first+2*86400_000, end, nil, nil)
	if len(res.Errors) == 0 || !strings.Contains(res.Errors[0], "(line ") {
		t.Fatalf("%v", res.Errors)
	}
}
