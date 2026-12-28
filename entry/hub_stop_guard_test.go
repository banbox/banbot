package entry

import (
	"context"
	"encoding/json"

	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/orm/ormo"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/script"
	scriptsignal "github.com/banbox/banbot/script/signal"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// guardExchange is the fake broker with the public tickers the rule runner reads; it answers the price of the book.
type guardExchange struct{ *inprocExchange }

func (e guardExchange) FetchTicker(symbol string, _ map[string]interface{}) (*banexg.Ticker, *errs.Error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.prices[symbol]
	return &banexg.Ticker{Symbol: symbol, Last: p, Bid: p, Ask: p, TimeStamp: time.Now().UnixMilli()}, nil
}

func (e guardExchange) FetchTickers(_ []string, params map[string]interface{}) ([]*banexg.Ticker, *errs.Error) {
	t, err := e.FetchTicker(guardSymbol, params)
	return []*banexg.Ticker{t}, err
}

func (e guardExchange) setPrice(symbol string, price float64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.prices[symbol] = price
}

const guardSymbol = "ASSET1/USD:USD"

// guardRun is a plain dry_run `trade` whose entry comes from an account rule with a stop, over the real runner,
// command service, order manager, Hub and paper venue.
type guardRun struct {
	*inprocRun
	broker guardExchange
	paper  atomic.Pointer[venue.PaperAdapter]
	events string
	deps   atomic.Pointer[biz.RuntimeDeps]
}

// runStopGuard starts the run with faults injected into the paper venue and hands it to drive.
func runStopGuard(t *testing.T, faults venue.PaperFaults, drive func(*guardRun, func(contains string, within time.Duration))) {
	t.Helper()
	runGuard(t, faults, nil, "ctx.state.n === 3", drive)
}

// runGuard is runStopGuard with the rule's entry condition, and a hook that may wrap the broker before the run.
func runGuard(t *testing.T, faults venue.PaperFaults, wrap func(*guardRun), when string, drive func(*guardRun, func(contains string, within time.Duration))) {
	t.Helper()
	runGuardWith(t, faults, "", wrap, when, drive)
}

// runGuardWith is runGuard with further configuration text.
func runGuardWith(t *testing.T, faults venue.PaperFaults, extra string, wrap func(*guardRun), when string, drive func(*guardRun, func(contains string, within time.Duration))) {
	t.Helper()
	r := &guardRun{inprocRun: newInprocRun(t, "dry_run", extra)}
	r.broker = guardExchange{r.exchange}
	r.byName = map[string]banexg.Venue{"binance": r.broker}
	if wrap != nil {
		wrap(r)
	}
	// the run's strategy only carries the script's orders
	r.noEntry.Store(true)
	// an account rule, restored from the data directory as a restart restores the rules a site synced
	ruleDir := filepath.Join(config.ResolveScriptDir(r.dataDir), "signal", "rules", "default")
	r.events = filepath.Join(ruleDir, "events.jsonl")
	src := `const meta={name:'guarded',slot:'signal',version:1,capabilities:['notify','trade']};
function onBar(ctx){ ctx.state.n = (ctx.state.n || 0) + 1; if (` + when + `) { ctx.enter({side:'long', stopLossPct:0.02}); } }`
	prog, err := script.Compile("guarded", src, script.SlotSignal)
	if err != nil {
		t.Fatal(err)
	}
	host, err := json.Marshal(map[string]any{"account": "default", "desired": scriptsignal.DesiredSet{Rules: []scriptsignal.RuleSpec{{
		ID: "guarded", Hash: prog.Hash, Source: src, Activation: scriptsignal.Activation{Pairs: []string{guardSymbol}, Cron: "*/2 * * * * *",
			Capabilities: []script.Capability{script.CapNotify, script.CapTrade}, Carrier: r.strategy, MaxCost: 100, Confirmed: true,
			ExpiresMS: time.Now().Add(time.Hour).UnixMilli()}}}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(ruleDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ruleDir, "host.json"), host, 0o600); err != nil {
		t.Fatal(err)
	}
	env := r.env()
	// The fixture has no kline stream, so the robot's price table is fed here, from the broker's price, as the
	// market data of a real robot feeds it.
	stopPrices := make(chan struct{})
	t.Cleanup(func() { close(stopPrices) })
	open := env.openRobot
	env.openRobot = func(ctx context.Context, spec *config.Spec) (*explicitEntrySession, *config.Spec, *errs.Error) {
		session, snapshot, err := open(ctx, spec)
		if err == nil {
			session.hooks.StartWeb = func(_ runtimepkg.ShellLifecycle, deps *biz.RuntimeDeps) (runtimepkg.SeriesPublisher, *errs.Error) {
				r.deps.Store(deps)
				go r.feedPrices(deps, stopPrices)
				return nil, nil
			}
		}
		return session, snapshot, err
	}
	env.hubSeams.Paper = func(p *venue.PaperAdapter) {
		p.InjectFaults(faults)
		r.paper.Store(p)
	}
	ctx, cancel := context.WithTimeout(context.Background(), inprocStartup+4*time.Minute)
	done := make(chan error, 1)
	go func() { done <- runLive(ctx, env) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(60 * time.Second):
			t.Error("the run did not shut down")
		}
	}()
	wait := func(contains string, within time.Duration) {
		t.Helper()
		deadline := time.After(within)
		for {
			// the host's journal: what a site shows as the rule's events
			raw, _ := os.ReadFile(filepath.Join(ruleDir, "events.jsonl"))
			journal := string(raw)
			if strings.Contains(journal, contains) {
				return
			}
			select {
			case err := <-done:
				done <- err
				t.Fatalf("the run ended early: %v; journal:\n%s", err, journal)
			case <-deadline:
				t.Fatalf("no %q within %s; journal:\n%s", contains, within, journal)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	// the waits below are for a running robot: they start once it is up, however long the start took
	for start := time.Now(); r.deps.Load() == nil || r.bars.Load() == 0; time.Sleep(20 * time.Millisecond) {
		select {
		case err := <-done:
			done <- err
			t.Fatalf("the run ended during its start: %v", err)
		default:
		}
		if time.Since(start) > inprocStartup {
			t.Fatalf("the run did not start within %s", inprocStartup)
		}
	}
	drive(r, wait)
}

// held is the quantity the robot's open orders still hold.
func (r *guardRun) held() float64 {
	deps := r.deps.Load()
	if deps == nil {
		return 0
	}
	orders, lock := deps.Orders.GetOpenODs("default")
	lock.Lock()
	defer lock.Unlock()
	total := 0.0
	for _, od := range orders {
		if od.Status < ormo.InOutStatusFullExit {
			total += od.HoldAmount()
		}
	}
	return total
}

func (r *guardRun) waitHeld(want bool, within time.Duration) {
	r.t.Helper()
	deadline := time.Now().Add(within)
	for (r.held() > 0) != want {
		if time.Now().After(deadline) {
			r.t.Fatalf("held = %v, want a position: %v; journal:\n%s", r.held(), want, r.journal())
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (r *guardRun) journal() string {
	raw, _ := os.ReadFile(r.events)
	return string(raw)
}

const (
	setStopEvent = "stop guard: set_stop"
	// a stop the owner does not hold is reported as failed, never as moved
	lostStopEvent = "stop guard: set_stop failed: "
	noStopEvent   = "no stop could be set on the order, closing it"
	beyondEvent   = "the price is beyond the stop and the order is still open, closing it"
)

// Without faults the order's own stop closes it and the guard stays quiet: what the fault runs below observe is
// the guard's doing.
func TestStopGuardIsQuietWhileTheStopWorks(t *testing.T) {
	runStopGuard(t, venue.PaperFaults{}, func(r *guardRun, wait func(string, time.Duration)) {
		wait("submitted", 40*time.Second)
		r.waitHeld(true, 20*time.Second)
		time.Sleep(3 * time.Second)
		r.broker.setPrice(guardSymbol, 90)
		r.waitHeld(false, 30*time.Second)
		if journal := r.journal(); strings.Contains(journal, "stop guard") || strings.Contains(journal, beyondEvent) {
			t.Fatalf("the guard acted on a working stop:\n%s", journal)
		}
	})
}

// The stop is lost after the fill: the guard sets it three times and then closes the order.
func TestStopGuardClosesAnOrderThatCannotHoldAStop(t *testing.T) {
	runStopGuard(t, venue.PaperFaults{LoseStops: true}, func(r *guardRun, wait func(string, time.Duration)) {
		wait(noStopEvent, 60*time.Second)
		r.waitHeld(false, 20*time.Second)
		before, _, _ := strings.Cut(r.journal(), noStopEvent)
		if got := strings.Count(before, `"message":"`+setStopEvent+`"`); got != 0 {
			t.Fatalf("a lost stop was reported as set %d times:\n%s", got, r.journal())
		}
		if got := strings.Count(before, `"message":"`+lostStopEvent); got != 3 {
			t.Fatalf("stop set %d times before closing, want 3:\n%s", got, r.journal())
		}
	})
}

// The venue refuses the stop's exit: the price stays beyond the stop, the guard closes after a minute and keeps
// trying while the venue refuses.
func TestStopGuardClosesWhenTheStopExitIsRefused(t *testing.T) {
	runStopGuard(t, venue.PaperFaults{RefuseExits: true}, func(r *guardRun, wait func(string, time.Duration)) {
		wait("submitted", 40*time.Second)
		r.waitHeld(true, 20*time.Second)
		time.Sleep(3 * time.Second)
		moved := time.Now()
		r.broker.setPrice(guardSymbol, 90)
		wait(beyondEvent, 100*time.Second)
		if after := time.Since(moved); after < 60*time.Second {
			t.Fatalf("closed %s after the price moved, want a minute", after)
		}
		if r.held() <= 0 {
			t.Fatal("the refused exit closed the order")
		}
		r.paper.Load().InjectFaults(venue.PaperFaults{})
		r.waitHeld(false, 40*time.Second)
	})
}

func (r *guardRun) feedPrices(deps *biz.RuntimeDeps, stop <-chan struct{}) {
	ins := deps.Symbols.BySID(deps.SymbolSid(guardSymbol))
	if ins == nil {
		return
	}
	for {
		t, _ := r.broker.FetchTicker(guardSymbol, nil)
		deps.Market.Prices.SetBarPriceAt(deps.Clock.TimeMS(), ins, t.Last)
		select {
		case <-stop:
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
}
