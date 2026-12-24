package trader

import (
	"context"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/core"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg/errs"
)

// faultyEntryPort is a Hub whose entry commands fail: lose=false never reaches the owner, lose=true reaches it
// and loses the answer. Every other command passes.
type faultyEntryPort struct {
	exacct.HubPort
	mu       sync.Mutex
	on, lose bool
	attempts int
}

func (p *faultyEntryPort) InProcess() {}

func (p *faultyEntryPort) set(on, lose bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.on, p.lose = on, lose
}

func (p *faultyEntryPort) tries() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.attempts
}

func (p *faultyEntryPort) ApplyPendingCommand(ctx context.Context, key ledger.AccountKey, c exacct.PendingCommand) (int64, error) {
	p.mu.Lock()
	on, lose := p.on && c.Action == exacct.PendingCreate, p.lose
	if on {
		p.attempts++
	}
	p.mu.Unlock()
	if !on {
		return p.HubPort.ApplyPendingCommand(ctx, key, c)
	}
	if lose {
		if revision, err := p.HubPort.ApplyPendingCommand(ctx, key, c); err != nil {
			return revision, err
		}
	}
	return 0, exacct.ErrHubRequestFailed
}

func fvLaneWorld(t *testing.T) (*fvRuntime, *faultyEntryPort, *fvVenue) {
	t.Helper()
	prev := orders.HubRetryBase
	orders.HubRetryBase = 15 * time.Millisecond
	t.Cleanup(func() { orders.HubRetryBase = prev })
	w := newFVWorld(t, fvSpecs())
	w.setPrice("BTC/USDT:USDT", 100)
	fault := &faultyEntryPort{}
	w.wrapPort = func(port exacct.HubPort) exacct.HubPort {
		if fault.HubPort == nil { // the first account is the crypto one
			fault.HubPort = port
			return fault
		}
		return port
	}
	rt := w.start()
	t.Cleanup(rt.Stop)
	v := w.venues["fv-crypto"]
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 08:00", 100, nil)
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 09:00", 100, fvOpenLong(t, "held", 1))
	fvEventually(t, "the entry fill", func() bool {
		ods := fvOpenOrders(rt, fvAccCrypt)
		return len(ods) == 1 && ods[0].Enter.Filled == 1
	})
	return rt, fault, v
}

func fvCloseTag(t *testing.T, tag string) func(*strat.StratJob) {
	return func(job *strat.StratJob) {
		if err := engine.Of(job).SubmitExit(&strat.ExitReq{Tag: "close", EnterTag: tag, Dirt: core.OdDirtLong}); err != nil {
			t.Errorf("close: %v", err.Short())
		}
	}
}

// An entry command that keeps failing does not hold back the exit of a held position: the exit reaches the venue,
// the never-opened entry gets no exit order, and it is abandoned instead of being sent once the Hub answers again.
func TestLiveFakeVenueFailingEntryDoesNotHoldBackExits(t *testing.T) {
	rt, fault, v := fvLaneWorld(t)
	fault.set(true, false)
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 10:00", 100, fvOpenLong(t, "stuck", 1))
	fvEventually(t, "the failing entry to be retried", func() bool { return fault.tries() >= 3 })
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 11:00", 100, fvCloseTag(t, "held"))
	fvEventually(t, "the exit to reach the venue", func() bool { return v.position("BTC/USDT:USDT") == 0 })
	// an exit aimed at the entry that never opened sends nothing
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 11:00", 100, fvCloseTag(t, "stuck"))
	fault.set(false, false)
	a := rt.account(fvAccCrypt)
	if !a.mgr.FlushSends(30 * time.Second) {
		t.Fatal("the failing entry was never settled")
	}
	creates := v.createLog()
	if len(creates) != 2 || creates[1].Side != "sell" {
		t.Fatalf("want one entry and one exit at the venue, got %+v", creates)
	}
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 12:00", 100, nil)
	if got := fvRejections(rt); len(got) != 1 || !got[0].Enter || got[0].Reason != exacct.RejectStaleEntry {
		t.Fatalf("the abandoned entry must be reported once: %+v", got)
	}
}

// An entry that cannot be confirmed within its validity window is abandoned: never sent once its signal is stale.
func TestLiveFakeVenueStaleEntryIsAbandonedNotResent(t *testing.T) {
	rt, fault, v := fvLaneWorld(t)
	fault.set(true, false)
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 10:00", 100, fvOpenLong(t, "stuck", 1))
	fvEventually(t, "the failing entry to be retried", func() bool { return fault.tries() >= 1 })
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 15:00", 100, nil)
	before := fault.tries()
	fault.set(false, false)
	if !rt.account(fvAccCrypt).mgr.FlushSends(30 * time.Second) {
		t.Fatal("the stale entry was never settled")
	}
	if n := len(v.createLog()); n != 1 || fault.tries() != before {
		t.Fatalf("a stale entry was sent again: venue creates %d, attempts %d -> %d", n, before, fault.tries())
	}
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 16:00", 100, nil)
	if got := fvRejections(rt); len(got) != 1 || got[0].Reason != exacct.RejectStaleEntry {
		t.Fatalf("typed rejections: %+v", got)
	}
}

// An entry the owner accepted but whose answer was lost is confirmed from the owner, sent once, and an exit
// behind it closes the position it opened.
func TestLiveFakeVenueLostEntryAnswerIsNotDuplicated(t *testing.T) {
	rt, fault, v := fvLaneWorld(t)
	fault.set(true, true)
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 10:00", 100, fvOpenLong(t, "lost", 1))
	fvEventually(t, "the accepted entry at the venue", func() bool { return v.position("BTC/USDT:USDT") == 2 })
	fvEventually(t, "the retries", func() bool { return fault.tries() >= 3 })
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 11:00", 100, fvCloseTag(t, "lost"))
	fvEventually(t, "the exit of the accepted entry", func() bool { return v.position("BTC/USDT:USDT") == 1 })
	fault.set(false, false)
	if !rt.account(fvAccCrypt).mgr.FlushSends(30 * time.Second) {
		t.Fatal("the entry was never confirmed")
	}
	if creates := v.createLog(); len(creates) != 3 {
		t.Fatalf("an accepted entry was sent again: %+v", creates)
	}
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 12:00", 100, nil)
	if got := fvRejections(rt); len(got) != 0 {
		t.Fatalf("typed rejections: %+v", got)
	}
}

// skewedQuotePort fails the owner's quote reads made while marking held positions for a new entry, as a Hub whose
// venue books stop matching the host clock does.
type skewedQuotePort struct{ exacct.HubPort }

func (p *skewedQuotePort) InProcess() {}

func (p *skewedQuotePort) VisibleQuote(ctx context.Context, key ledger.AccountKey, id string) (ledger.VisibleQuote, error) {
	pc := make([]uintptr, 32)
	frames := runtime.CallersFrames(pc[:runtime.Callers(2, pc)])
	for {
		frame, more := frames.Next()
		if strings.HasSuffix(frame.Function, ".admitEntryLocked") {
			return ledger.VisibleQuote{}, exacct.NewHubFailure(errs.CodeNetFail)
		}
		if !more {
			return p.HubPort.VisibleQuote(ctx, key, id)
		}
	}
}

// A quote that cannot be judged (clock skew) with a position open refuses the new entry, wherever in building it
// the read fails, and the robot goes on: the exit still reaches the venue.
func TestLiveFakeVenueQuoteFaultWithAPositionRefusesTheEntry(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice("BTC/USDT:USDT", 100)
	port := &skewedQuotePort{}
	w.wrapPort = func(p exacct.HubPort) exacct.HubPort {
		if port.HubPort == nil {
			port.HubPort = p
			return port
		}
		return p
	}
	rt := w.start()
	t.Cleanup(rt.Stop)
	v := w.venues["fv-crypto"]
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 09:00", 100, fvOpenLong(t, "held", 1))
	fvEventually(t, "the entry fill", func() bool { return v.position("BTC/USDT:USDT") == 1 })
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 10:00", 100, fvOpenLong(t, "more", 1))
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 11:00", 100, fvCloseTag(t, "held"))
	fvEventually(t, "the exit to reach the venue", func() bool { return v.position("BTC/USDT:USDT") == 0 })
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 12:00", 100, nil)
	if got := fvRejections(rt); len(got) != 1 || !got[0].Enter || got[0].Reason != exacct.RejectAccountNotReady {
		t.Fatalf("the refused entry must be reported once: %+v", got)
	}
}
