package signal_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/signal"
)

// Q-018: a protecting rule never goes away silently, and a rejected new version does not remove the old protection.
func TestProtectionLossIsExplicit(t *testing.T) {
	const guardBody = `function onTick(ctx){ ctx.enter({side:'long'}); ctx.exit({orderId:5}) }`
	lost := func(e *env, reason string, exitsOnly bool) {
		t.Helper()
		wait(t, "protection_lost", func() bool { return e.count(signal.EventProtectionLost) > 0 })
		for _, ev := range e.events() {
			if ev.Kind == signal.EventProtectionLost && ev.Detail["reason"] == reason && ev.Detail["exits_only"] == exitsOnly {
				return
			}
		}
		t.Fatal(e.events())
	}
	trading := func(e *env) signal.RuleSpec { return ruleOf(t, "p", src("p", guardBody), e.ticking(nil)) }
	t.Run("rejected version keeps protecting", func(t *testing.T) {
		e := newEnv(t)
		e.book.set(position(5, 0, 45000, 0))
		old := trading(e)
		e.sync(old)
		broken := old
		broken.Source, broken.Hash = old.Source+"\n// v2", "wrong"
		st := e.sync(broken)
		if st.Rules[0].SyncState != signal.SyncError {
			t.Fatal(st)
		}
		lost(e, "version_rejected", true)
		e.step(1000, 1)
		if got := e.sinkActions(); len(got) != 1 || got[0] != script.ActionExit {
			t.Fatalf("%v", got)
		}
		e.h.Stop() // the protection survives a restart
		e.open()
		e.step(61_000, 1)
		if got := e.sinkActions(); len(got) != 2 || got[1] != script.ActionExit {
			t.Fatalf("%v", got)
		}
		e.sync(old)
		e.step(61_000, 1)
		if got := e.sinkActions(); len(got) != 4 {
			t.Fatalf("an accepted version trades again: %v", got)
		}
	})
	t.Run("removed", func(t *testing.T) {
		e := newEnv(t)
		e.sync(trading(e))
		e.sync()
		lost(e, "removed", false)
	})
	t.Run("auto disabled", func(t *testing.T) {
		e := newEnv(t)
		e.one("p", `function onTick(ctx){ throw new Error('boom') }`, nil)
		for i := 0; i < 4; i++ {
			e.step(61_000, 1)
		}
		e.clk.Add(61_000) // the fifth removes the rule, and its run count with it
		e.h.Tick()
		lost(e, "auto_disabled", false)
	})
}

// Q-017: a replay is bounded in symbols and timeframes.
func TestReplayIsBounded(t *testing.T) {
	bars := loadBars(t)
	first, end := bars.span()
	var pairs []string
	for i := range 21 {
		pairs = append(pairs, fmt.Sprintf("C%d/USDT", i))
	}
	rule := ruleOf(t, "r", src("r", `function onBar(ctx){}`), signal.Activation{Pairs: pairs, TimeFrames: []string{"15m"}})
	spec, err := signal.CompileRule("main", rule)
	if err != nil {
		t.Fatal(err)
	}
	_, err = signal.Replay(context.Background(), signal.ReplayInput{Spec: spec, Bars: bars, FromMS: first + 1, ToMS: end})
	if err == nil || !strings.Contains(err.Error(), "at most 20 symbols") {
		t.Fatal(err)
	}
}
