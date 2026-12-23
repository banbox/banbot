package signal_test

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/script/signal"
)

func stateEvents(e *env) []signal.Event {
	var out []signal.Event
	for _, ev := range e.events() {
		if ev.Kind == signal.EventState {
			out = append(out, ev)
		}
	}
	return out
}

func TestStoppingAndReturningAreReportedWhileAStopIsOpen(t *testing.T) {
	e := newEnv(t)
	e.book.set(position(5, 0, 46000, 44000))
	e.one("p", `function onTick(ctx){}`, nil)
	e.step(1000, 1)
	e.h.Stop()
	got := stateEvents(e)
	if len(got) != 1 || got[0].Detail["state"] != "stopping" || !strings.Contains(got[0].Message, "stops of 1 open position") {
		t.Fatalf("stopping: %+v", got)
	}
	e.clk.Add(10 * 60_000)
	// the price dipped below the stop while the bot was away and came back
	var rows []map[string]any
	for ts := e.clk.Load() - e.clk.Load()%60_000 - 15*60_000; ts < e.clk.Load(); ts += 60_000 {
		rows = append(rows, map[string]any{"time": ts, "open": 45000.0, "high": 45100.0, "low": 43000.0, "close": 45000.0, "volume": 1.0})
	}
	e.bars["1m"] = rows
	e.open()
	e.h.Tick()
	wait(t, "restart report", func() bool { return len(stateEvents(e)) == 2 })
	ev := stateEvents(e)[1]
	if ev.Level != "error" || ev.Detail["state"] != "restarted" || !strings.Contains(ev.Message, "WAS CROSSED") ||
		ev.Detail["down_ms"].(float64) != 600_000 {
		t.Fatalf("restart: %+v", ev)
	}
}

func TestNothingIsReportedWithoutArmedRulesOrStops(t *testing.T) {
	e := newEnv(t)
	e.one("n", `function onTick(ctx){}`, func(a *signal.Activation) { a.DryRun = true })
	e.step(1000, 1)
	e.h.Stop()
	e.open()
	e.h.Tick()
	e.step(1000, 0)
	if got := stateEvents(e); len(got) != 0 {
		t.Fatalf("%+v", got)
	}
}
