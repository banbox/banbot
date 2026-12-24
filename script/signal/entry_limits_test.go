package signal_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/signal"
)

// Q-008: every entry of one call counts against the limits, by the symbol of the order.
func TestSeveralEntriesInOneCallAreLimited(t *testing.T) {
	const three = `function onTick(ctx){ ctx.enter({side:'long'}); ctx.enter({side:'long'}); ctx.enter({side:'long'}); }`
	for name, c := range map[string]struct {
		lim  signal.Limits
		want int
	}{
		"once":      {signal.Limits{Once: true}, 1},
		"max_fires": {signal.Limits{MaxFires: 1, FireWindowSec: 3600}, 1},
		"two":       {signal.Limits{MaxFires: 2, FireWindowSec: 3600}, 2},
		"cooldown":  {signal.Limits{CooldownSec: 100}, 1},
		"none":      {signal.Limits{}, 3},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.one("m", three, func(a *signal.Activation) { a.Limits = c.lim })
			e.step(1000, 1)
			if got := len(e.sink.list()); got != c.want {
				t.Fatalf("submitted %d entries, want %d", got, c.want)
			}
		})
	}
}

// Q-008: the cooldown belongs to the symbol that is ordered, not to the one that triggered.
func TestCooldownIsKeyedOnTheOrderedSymbol(t *testing.T) {
	e := newEnv(t)
	e.one("c", `function onTick(ctx){ ctx.enter({symbol:'ETH/USDT', side:'long'}) }`, func(a *signal.Activation) {
		a.Pairs, a.Limits = []string{btc, "ETH/USDT"}, signal.Limits{CooldownSec: 3600}
		a.TimeFrames = []string{"15m"}
	})
	e.step(1000, 2) // one call per symbol, both order ETH
	if got := len(e.sink.list()); got != 1 {
		t.Fatalf("submitted %d entries of one symbol within its cooldown", got)
	}
}

// Q-009: a refused entry must not make the script forget the one that was placed.
func TestRefusedSecondEntryKeepsTheFirst(t *testing.T) {
	e := newEnv(t)
	e.sink.fail = func(c signal.IntentCall) error {
		if c.Intent.Side == "short" {
			return errRefused
		}
		return nil
	}
	e.one("p", `function onTick(ctx){
  if (ctx.state.done) return;
  ctx.enter({side:'long'}); ctx.enter({side:'short'}); ctx.state.done = true; }`, nil)
	e.step(1000, 1)
	e.step(61_000, 1)
	longs := 0
	for _, c := range e.sink.list() {
		if c.Intent.Side == "long" {
			longs++
		}
	}
	if longs != 1 {
		t.Fatalf("the placed entry was sent %d times", longs)
	}
}

// Q-010: an entry is recorded before it is sent, so neither a crash nor a failed save repeats it.
func TestEntryIsRecordedBeforeItIsSent(t *testing.T) {
	t.Run("crash after submit", func(t *testing.T) {
		e := newEnv(t)
		crashed := false
		e.sink.fail = func(signal.IntentCall) error {
			if !crashed {
				crashed = true
				panic("process died")
			}
			return nil
		}
		e.one("w", enterAlways, func(a *signal.Activation) { a.Limits = signal.Limits{Once: true} })
		e.step(1000, 0)
		wait(t, "the crash", func() bool { return e.count(signal.EventFailed) > 0 })
		e.h.Stop()
		e.open()
		e.step(61_000, 1)
		if got := len(e.sink.list()); got != 1 {
			t.Fatalf("sent %d times", got)
		}
	})
	t.Run("unwritable limits", func(t *testing.T) {
		e := newEnv(t)
		e.one("w", enterAlways, nil)
		ledger := filepath.Join(e.dir, "ledger")
		if err := os.MkdirAll(ledger, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(ledger, 0o500); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(ledger, 0o755)
		e.step(1000, 1)
		if len(e.sink.list()) != 0 {
			t.Fatal("an entry was sent although it could not be recorded")
		}
		if e.count(signal.EventBlocked) == 0 {
			t.Fatal(e.kinds())
		}
	})
}

// Q-010: a new version keeps the entry of the current bar done.
func TestNewVersionDoesNotRepeatTheBarsEntry(t *testing.T) {
	e := newEnv(t)
	with := func(a *signal.Activation) { a.TimeFrames = []string{"15m"} }
	e.one("v", enterAlways, with)
	e.step(1000, 1)
	e.one("v", `// v2
`+enterAlways, with)
	e.step(2000, 1)
	if got := len(e.sink.list()); got != 1 {
		t.Fatalf("sent %d times in one bar", got)
	}
}

// Q-013: an entry without an order id is never guarded by adopting whatever matches.
func TestGuardNeverAdoptsAnotherOrder(t *testing.T) {
	e := newEnv(t)
	e.one("g", enterOnTick, func(a *signal.Activation) { a.TickMS = 3_600_000 })
	e.step(1000, 1) // the sink names no order
	wait(t, "guard idle", e.h.GuardIdle)
	other := position(99, 0, 45000, 0) // someone else's order of the same symbol, side and carrier, without a stop
	other.EnterAt = e.clk.Load()
	e.book.set(other)
	for i := 0; i < 3; i++ {
		e.guardStep(3000, 1)
	}
}

// A guarded entry is found by its command once the engine knows the order.
func TestGuardFindsItsOrderByCommand(t *testing.T) {
	e := newEnv(t)
	e.sink.resolve = map[int]int64{}
	e.one("g", enterOnTick, func(a *signal.Activation) { a.TickMS = 3_600_000 })
	e.step(1000, 1)
	wait(t, "guard idle", e.h.GuardIdle)
	mine, other := position(12, 0, 45000, 0), position(99, 0, 45000, 0)
	mine.EnterAt, other.EnterAt = e.clk.Load(), e.clk.Load()
	e.book.set(mine, other)
	e.guardStep(3000, 1) // not resolved yet: nothing happens
	e.sink.setResolve(0, 12)
	e.guardStep(3000, 2)
	if in := e.sink.list()[1].Intent; in.OrderID != 12 || in.Action != script.ActionSetStop {
		t.Fatalf("%+v", in)
	}
}

func TestEventsCarryTheSharedLot(t *testing.T) {
	e := newEnv(t)
	p := position(5, 0, 45000, 44000)
	p.SharedLot = "lot-5"
	e.book.set(p)
	e.one("s", `function onTick(ctx){ ctx.setStop({orderId:5, price:44500}) }`, nil)
	e.step(1000, 1)
	for _, ev := range e.events() {
		if ev.Kind == signal.EventSubmitted && ev.SharedLot == "lot-5" {
			return
		}
	}
	t.Fatal(e.events())
}

// Q-014: on a real account without a pre-authorization the script's own positions are still closed and protected,
// and nothing is opened.
func TestProtectiveIntentsNeedNoPreAuthorization(t *testing.T) {
	e := newEnv(t, func(e *env) { e.testEnv = signal.Env{Real: true} })
	e.sink.protects.Store(true)
	e.book.set(position(5, 0, 45000, 44000))
	e.one("p", `function onTick(ctx){ ctx.enter({side:'long'}); ctx.setStop({orderId:5, price:44500}); ctx.exit({orderId:5}) }`, nil)
	e.step(1000, 1)
	got := e.sinkActions()
	if len(got) != 2 || got[0] != script.ActionSetStop || got[1] != script.ActionExit {
		t.Fatalf("%v %v", got, e.kinds())
	}
	if e.count(signal.EventBlocked) != 1 {
		t.Fatal(e.kinds())
	}
}
