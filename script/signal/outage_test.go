package signal_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/signal"
)

const readsPositions = `function onTick(ctx){ ctx.query.positions() }`

// outage makes the account's order service unreachable, the way the live querier reports it.
func (e *env) outage(down bool) {
	var err error
	if down {
		err = fmt.Errorf("positions are unavailable: cannot read the orders' stops: %w", script.ErrHostUnavailable)
	}
	e.book.mu.Lock()
	e.book.err = err
	e.book.mu.Unlock()
}

// call moves the clock and waits for one call to end, counted or not.
func (e *env) call(ms int64) {
	e.t.Helper()
	before := e.calls()
	e.clk.Add(ms)
	e.h.Tick()
	wait(e.t, "rule call", func() bool { return e.calls() > before })
	time.Sleep(5 * time.Millisecond)
}

// A rule that cannot run because the account's order service is away is suspended, not switched off, and goes on
// by itself once the service is back; the owner hears of each once.
func TestAnOutageSuspendsARuleInsteadOfDisablingIt(t *testing.T) {
	e := newEnv(t)
	rule := ruleOf(t, "o", src("o", readsPositions), e.ticking(nil))
	e.sync(rule)
	e.call(1000)
	e.outage(true)
	for range 12 {
		e.call(5000)
	}
	if e.count(signal.EventAutoDisabled) != 0 || e.count(signal.EventSuspended) != 1 || e.count(signal.EventFailed) != 0 {
		t.Fatal(e.kinds())
	}
	if st := e.h.State().Rules[0]; st.SyncState != signal.SyncError || st.Error != signal.SuspendedText {
		t.Fatalf("%+v", st)
	}

	// a restart of the bot during the outage does not tell the owner again
	e.h.Stop()
	e.open()
	e.call(5000)
	if n := e.count(signal.EventSuspended); n != 1 {
		t.Fatal(n, e.kinds())
	}

	e.outage(false)
	for range 12 {
		e.call(5000)
	}
	if e.count(signal.EventResumed) != 1 || e.count(signal.EventSuspended) != 1 {
		t.Fatal(e.kinds())
	}
	if st := e.h.State().Rules[0]; st.SyncState != signal.SyncRunning || st.Error != "" {
		t.Fatalf("%+v", st)
	}
}

// Any failure while the order service is known to be away is not the script's: a refused stop change, say.
func TestFailuresDuringAKnownOutageAreNotCounted(t *testing.T) {
	e := newEnv(t)
	e.sync(ruleOf(t, "p", src("p", `function onTick(ctx){ throw new Error('boom') }`), e.ticking(nil)))
	e.down.Store(true)
	for range 8 {
		e.call(1000)
	}
	if e.count(signal.EventAutoDisabled) != 0 || e.count(signal.EventSuspended) != 1 {
		t.Fatal(e.kinds())
	}
	// the script's own error counts again once the service is back
	e.down.Store(false)
	for range 4 {
		e.call(10_000)
	}
	e.clk.Add(1000)
	e.h.Tick()
	wait(t, "removal", func() bool { return len(e.h.Status()) == 0 })
	if e.count(signal.EventAutoDisabled) != 1 {
		t.Fatal(e.kinds())
	}
}

// A rule switched off for failing can be turned on again once its owner has taken it out: the site pauses it, and
// turning it on sends the same version.
func TestADisabledRuleGetsAnotherChanceAfterItWasTurnedOff(t *testing.T) {
	e := newEnv(t)
	bad := errors.New("boom")
	e.book.mu.Lock()
	e.book.err = bad
	e.book.mu.Unlock()
	rule := ruleOf(t, "q", src("q", readsPositions), e.ticking(nil))
	e.sync(rule)
	for range 4 {
		e.step(1000, 1)
	}
	e.clk.Add(1000)
	e.h.Tick()
	wait(t, "removal", func() bool { return len(e.h.Status()) == 0 })
	if st := e.sync(rule).Rules[0]; !strings.Contains(st.Error, "auto-disabled") {
		t.Fatalf("%+v", st)
	}
	e.sync()
	if st := e.sync(rule).Rules[0]; st.SyncState != signal.SyncRunning {
		t.Fatalf("%+v", st)
	}
}
