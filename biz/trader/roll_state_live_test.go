package trader

import (
	"fmt"
	"github.com/banbox/banbot/strat/engine"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/biz/rolls"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

// rollSeq renders the roll related events of a run the same way for the back-test and the live harness:
// contract_roll, roll_close/<stage>/<reason>/<try> and the typed rejections.
func rollSeq(events []strat.Event) []string {
	var out []string
	for _, ev := range events {
		switch {
		case ev.Kind == strat.EvtContractRoll:
			out = append(out, "contract_roll")
		case ev.Kind == strat.EvtRollClose && ev.Roll != nil:
			out = append(out, fmt.Sprintf("roll_close/%s/%s/%d", ev.Roll.Stage, ev.Roll.Reason, ev.Roll.Try))
		case ev.Kind == strat.EvtOrderRejected && ev.Reject != nil && !ev.Reject.Enter:
			out = append(out, "rejected/"+ev.Reject.Reason)
		}
	}
	return out
}

func fvEvents(rt *fvRuntime) []strat.Event {
	fvEnvMu.Lock()
	defer fvEnvMu.Unlock()
	return append([]strat.Event(nil), rt.env.events...)
}

func fvLiveRoll(rt *fvRuntime) *rolls.LiveRoll {
	return rt.account(fvAccFut).mgr.RollBook().Exec.(*rolls.LiveRoll)
}

// fvControl is the controllable market of the old contract of a live roll test: a limit lock against the
// closing side, a suspension, and a counter of the quotes asked.
type fvControl struct {
	locked, suspended atomic.Bool
}

func (c *fvControl) quote(*orm.Instrument, int64) ledger.LiveQuote {
	q := ledger.LiveQuote{Last: 5000, LimitUp: 5300, LimitDown: 4800}
	if c.locked.Load() {
		q.Last = 4800
	}
	if c.suspended.Load() {
		q.Status = "suspended"
	}
	return q
}

func fvSellsOf(v *fvVenue, symbol string) int {
	n := 0
	for _, c := range v.createsOf(symbol) {
		if c.Side == "sell" {
			n++
		}
	}
	return n
}

// fvRollAt is fvStartRoll with the roll on the 10:00 bar of 2030-03-06: the bars 10:00 and 13:00 end inside a
// tradable session of the SHFE calendar, so that the live session pre-check (which looks at the time the close
// would reach the venue, the end of the bar) does not defer for the session; 14:00 ends at the close of the day
// session.
func fvRollAt(t *testing.T, w *fvWorld, rt *fvRuntime) *fvRoll {
	r := &fvRoll{w: w, rt: rt, fut: w.venues["fv-cnfut"]}
	a, b := rt.byIns["ag2404"], rt.byIns["ag2405"]
	line := orm.NewFactorLine(rt.byIns["ag888"].ID, []orm.AdjPoint{
		{StartMS: w.ms("2030-03-01 00:00"), Factor: 1, Share: 1, SubID: a.ID, Ins: a},
		{StartMS: w.ms("2030-03-06 10:00"), Factor: 5000.0 / 5100.0, Share: 1, SubID: b.ID, Ins: b},
	})
	history := []scnBar{{At: "2030-03-04 13:00", C: 4990}, {At: "2030-03-04 14:00", C: 4995}}
	r.feed = rt.env.attachFeeder(1, line, core.AdjFront, nil, history, nil)
	r.feed.warm("2030-03-05 09:00", 2)
	for _, acc := range rt.accounts {
		if host := acc.mgr.SettleHost(); host != nil && acc.spec.Name == fvAccFut {
			if err := host.Tick(w.ms("2030-03-06 08:30")); err != nil {
				t.Fatal(err)
			}
		}
	}
	r.bar("2030-03-06 09:00", 5000, func(job *strat.StratJob) {
		if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "long", Amount: 2}); err != nil {
			t.Fatalf("open: %v", err.Short())
		}
	})
	fvEventually(t, "the entry fill", func() bool {
		ods := fvOpenOrders(rt, fvAccFut)
		return len(ods) == 1 && ods[0].Enter.Filled == 2
	})
	fvSettleRollJob(t, rt)
	return r
}

// fvSettleRollJob lifts the in-bar confirmation wait of the live roll to a minute: it is a wall-clock bound, and
// CPU starvation of the harness must not turn "confirmed within the bar" into "pending".
func fvSettleRollJob(t *testing.T, rt *fvRuntime) {
	t.Helper()
	fvLiveRoll(rt).ConfirmWait = time.Minute
}

func fvRollWorld(t *testing.T) (*fvWorld, *fvRuntime, *fvRoll) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice("ag2404", 5000)
	w.setPrice("ag2405", 5100)
	rt := w.start()
	t.Cleanup(rt.Stop)
	return w, rt, fvRollAt(t, w, rt)
}

// While the old contract is known to be locked against the closing side, nothing is sent to the venue; the bar
// counts as one attempt each; when the lock lifts the close goes out, is confirmed within the bar and the entry on
// the new contract follows in the same bar.
func TestLiveRollLimitLockDefersWithoutSending(t *testing.T) {
	_, rt, r := fvRollWorld(t)
	ctl := &fvControl{}
	fvLiveRoll(rt).Quote = ctl.quote
	ctl.locked.Store(true)
	r.bar("2030-03-06 10:00", 5100, nil)
	// a close sent in spite of the lock is a command frozen in the journal inside the bar; draining the sender
	// proves that none exists (a fixed pause only proved that none had arrived yet)
	if !rt.account(fvAccFut).mgr.FlushSends(30 * time.Second) {
		t.Fatalf("the sender did not drain")
	}
	if n := fvSellsOf(r.fut, "ag2404"); n != 0 {
		t.Fatalf("a locked old leg reached the venue: %d sells", n)
	}
	if n := len(r.fut.createsOf("ag2405")); n != 0 {
		t.Fatalf("the new leg opened before the old leg closed: %d", n)
	}
	ctl.locked.Store(false)
	r.bar("2030-03-06 13:00", 5100, nil)
	// the entry of the new leg is frozen inside the bar but sent by the account's sender afterwards: wait for the
	// state the roll ends in
	fvEventually(t, "both legs done within the bar that closed", func() bool {
		return r.fut.position("ag2404") == 0 && r.fut.position("ag2405") == 2
	})
	got := rollSeq(fvEvents(rt))
	t.Logf("events: %v", got)
}

// rollScenario is a market of the old contract bar by bar after the roll bar: what blocks the close.
type rollScenario struct {
	name    string
	blocked []string // per bar after (and including) the roll bar: "", "lock" or "suspended"
	retries int      // markets.<label>.roll.close_retry_bars (0 = default)
}

// runBacktestRoll runs the scenario on the back-test order manager: the old contract's raw bars come from the
// store; returns the roll event sequence and the quantity held on each contract.
func runBacktestRoll(t *testing.T, sc rollScenario) (seq []string, a, b float64) {
	env, feed, inss, _ := rollSetup(t, "auto")
	if sc.retries != 0 {
		rollRetries(env, sc.retries)
	}
	store := newRollRawStore(env)
	ats := []string{"2024-03-06 21:00", "2024-03-06 22:00", "2024-03-07 09:00", "2024-03-07 10:30"}
	for i, at := range ats {
		bar := scnBar{At: at, C: 5002}
		switch sc.blocked[min(i, len(sc.blocked)-1)] {
		case "lock":
			bar = scnBar{At: at, C: 4800, Values: map[string]any{"limit_up": 5300.0, "limit_down": 4800.0}}
		case "suspended":
			bar.Values = map[string]any{"status": "suspended"}
		}
		store.add(inss[1], bar)
	}
	for _, at := range ats {
		feed.feed(scnBar{At: at, C: 5100})
	}
	events := make([]strat.Event, len(env.events))
	copy(events, env.events)
	a, b = rollHeld(env, inss)
	return rollSeq(events), a, b
}

// runLiveRoll runs the scenario on the Hub account manager over the fake venue: the market of the old contract is
// the controllable quote; bars 10:00 (roll bar) and 13:00 end inside the session.
func runLiveRoll(t *testing.T, sc rollScenario) (seq []string, a, b float64) {
	_, rt, r := fvRollWorld(t)
	if sc.retries != 0 {
		cfg := rt.env.deps.Strategies.ConfigView()
		if cfg.Markets == nil {
			cfg.Markets = map[string]*config.MarketConfig{}
		}
		if cfg.Markets["cnfut"] == nil {
			cfg.Markets["cnfut"] = &config.MarketConfig{}
		}
		cfg.Markets["cnfut"].Roll = &config.RollConfig{CloseRetryBars: sc.retries}
	}
	ctl := &fvControl{}
	fvLiveRoll(rt).Quote = ctl.quote
	for i, at := range []string{"2030-03-06 10:00", "2030-03-06 13:00"} {
		ctl.locked.Store(false)
		ctl.suspended.Store(false)
		switch sc.blocked[min(i, len(sc.blocked)-1)] {
		case "lock":
			ctl.locked.Store(true)
		case "suspended":
			ctl.suspended.Store(true)
		}
		r.bar(at, 5100, nil)
	}
	// the fill of the new leg is reported to the venue's report worker after the bar returned: wait for the state
	// the scenarios end in (the caller compares it to the back-test and fails with both side by side if it never
	// comes) instead of a fixed pause
	deadline := time.Now().Add(30 * time.Second)
	for (r.fut.position("ag2404") != 0 || r.fut.position("ag2405") != 2) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	return rollSeq(fvEvents(rt)), r.fut.position("ag2404"), r.fut.position("ag2405")
}

func TestRollBacktestAndLiveProduceTheSameEventsAndPositions(t *testing.T) {
	for _, sc := range []rollScenario{
		{name: "no block", blocked: []string{""}},
		{name: "locked on the roll bar", blocked: []string{"lock", ""}},
		{name: "suspended on the roll bar", blocked: []string{"suspended", ""}},
	} {
		t.Run(sc.name, func(t *testing.T) {
			bs, ba, bb := runBacktestRoll(t, sc)
			ls, la, lb := runLiveRoll(t, sc)
			if fmt.Sprint(bs) != fmt.Sprint(ls) {
				t.Fatalf("event sequences differ:\n back-test: %v\n live:      %v", bs, ls)
			}
			if ba != la || bb != lb {
				t.Fatalf("final positions differ: back-test %v/%v live %v/%v", ba, bb, la, lb)
			}
			if la != 0 || lb != 2 {
				t.Fatalf("final positions: %v/%v want 0/2", la, lb)
			}
			t.Logf("%s: %v", sc.name, ls)
		})
	}
}

// Live exhaustion: the close is never sent while the lock is known; after the bound the position stays on the old
// contract, the strategy hears roll_close_failed and nothing is opened on the new contract.
func TestLiveRollExhaustionHoldsThePosition(t *testing.T) {
	seq, a, b := func() ([]string, float64, float64) {
		return runLiveRoll(t, rollScenario{blocked: []string{"lock"}, retries: 1})
	}()
	want := []string{"contract_roll", "roll_close/deferred/limit_down/1", "roll_close/deferred/limit_down/2", "roll_close/failed/limit_down/2", "rejected/roll_close_failed"}
	if fmt.Sprint(seq) != fmt.Sprint(want) {
		t.Fatalf("events: %v want %v", seq, want)
	}
	if a != 2 || b != 0 {
		t.Fatalf("positions ag2404=%v ag2405=%v want 2/0", a, b)
	}
}

// A venue refusal that can pass (the generic business refusal price limits arrive as) is retried on the next bar
// under a new command identity and the roll completes; the entry follows the confirmed close and is placed once.
func TestLiveRollRetryableRefusalIsRetriedNextBar(t *testing.T) {
	_, rt, r := fvRollWorld(t)
	var refused atomic.Bool
	r.fut.setMode(func(c fvCreate) fvMode {
		if c.Symbol == "ag2404" && c.Side == "sell" && refused.CompareAndSwap(false, true) {
			return fvRefuse
		}
		return fvFill
	})
	fvLiveRoll(rt).Quote = (&fvControl{}).quote
	r.bar("2030-03-06 10:00", 5100, nil)
	if n := fvSellsOf(r.fut, "ag2404"); n != 1 || len(r.fut.createsOf("ag2405")) != 0 {
		t.Fatalf("after the refusal: sells=%d new-leg creates=%d", n, len(r.fut.createsOf("ag2405")))
	}
	r.bar("2030-03-06 13:00", 5100, nil)
	fvEventually(t, "both legs", func() bool { return r.fut.position("ag2404") == 0 && r.fut.position("ag2405") == 2 })
	if n := fvSellsOf(r.fut, "ag2404"); n != 2 {
		t.Fatalf("sells %d want 2 (one refused, one filled)", n)
	}
	if n := len(r.fut.createsOf("ag2405")); n != 1 {
		t.Fatalf("the new leg was sent %d times", n)
	}
	a := rt.account(fvAccFut)
	oldID := fvOpenOrders(rt, fvAccFut)[0].ID
	for _, od := range fvOpenOrders(rt, fvAccFut) {
		if od.Symbol == "ag2404" {
			oldID = od.ID
		}
	}
	if fvCommand(a, "exit", rolls.RollExitCommand(oldID, 0)) == nil || fvCommand(a, "exit", rolls.RollExitCommand(oldID, 1)) == nil {
		t.Fatalf("each attempt must carry its own command identity")
	}
	t.Logf("events: %v", rollSeq(fvEvents(rt)))
}

// A refusal that never passes ends the roll at once: one send, the position stays, no entry.
func TestLiveRollNonRetryableRefusalFailsFast(t *testing.T) {
	_, rt, r := fvRollWorld(t)
	r.fut.setMode(func(c fvCreate) fvMode {
		if c.Symbol == "ag2404" && c.Side == "sell" {
			return fvRefuseReduceOnly
		}
		return fvFill
	})
	fvLiveRoll(rt).Quote = (&fvControl{}).quote
	r.bar("2030-03-06 10:00", 5100, nil)
	r.bar("2030-03-06 13:00", 5100, nil)
	time.Sleep(300 * time.Millisecond)
	if n := fvSellsOf(r.fut, "ag2404"); n != 1 || len(r.fut.createsOf("ag2405")) != 0 || r.fut.position("ag2404") != 2 {
		t.Fatalf("sells=%d new-leg creates=%d position=%v", n, len(r.fut.createsOf("ag2405")), r.fut.position("ag2404"))
	}
	seq := rollSeq(fvEvents(rt))
	t.Logf("events: %v", seq)
	failed := false
	for _, s := range seq {
		if s == "roll_close/failed/venue_reduce_only/0" {
			failed = true
		}
	}
	if !failed {
		t.Fatalf("no typed failure: %v", seq)
	}
}

// fvRestartAt tears the runtime down and builds it again over the same stores and journals, replaying the bars up to
// the roll bar (2030-03-06 10:00) as warm-up.
func fvRestartAt(t *testing.T, w *fvWorld, rt *fvRuntime, next string) (*fvRuntime, *fvRoll) {
	t.Helper()
	rt.Stop()
	nrt := w.start()
	t.Cleanup(nrt.Stop)
	r := &fvRoll{w: w, rt: nrt, fut: w.venues["fv-cnfut"]}
	a, b := nrt.byIns["ag2404"], nrt.byIns["ag2405"]
	line := orm.NewFactorLine(nrt.byIns["ag888"].ID, []orm.AdjPoint{
		{StartMS: w.ms("2030-03-01 00:00"), Factor: 1, Share: 1, SubID: a.ID, Ins: a},
		{StartMS: w.ms("2030-03-06 10:00"), Factor: 5000.0 / 5100.0, Share: 1, SubID: b.ID, Ins: b},
	})
	history := []scnBar{{At: "2030-03-04 13:00", C: 4990}, {At: "2030-03-04 14:00", C: 4995}, {At: "2030-03-06 09:00", C: 5000}, {At: "2030-03-06 10:00", C: 5100}}
	r.feed = nrt.env.attachFeeder(1, line, core.AdjFront, nil, history, nil)
	r.feed.warm(next, 4)
	fvLiveRoll(nrt).ConfirmWait = time.Minute
	return nrt, r
}

// A restart while the old leg is deferred resumes the same record: the attempt count survives, the close is sent
// once when the lock lifts, the entry once after it, and a further restart repeats nothing.
func TestLiveRollRestartWhileDeferredResumesTheRecord(t *testing.T) {
	w, rt, r := fvRollWorld(t)
	ctl := &fvControl{}
	fvLiveRoll(rt).Quote = ctl.quote
	ctl.locked.Store(true)
	r.bar("2030-03-06 10:00", 5100, nil)
	if l := rt.account(fvAccFut).mgr.RollBook().Legs(); len(l) != 1 || l[0].Phase() != rolls.RollStatePendingClose || l[0].Tries != 1 {
		t.Fatalf("record before the restart: %+v", l)
	}
	rt, r = fvRestartAt(t, w, rt, "2030-03-06 13:00")
	legs := rt.account(fvAccFut).mgr.RollBook().Legs()
	if len(legs) != 1 || legs[0].Tries != 1 || legs[0].Phase() != rolls.RollStatePendingClose {
		t.Fatalf("record after the restart: %+v", legs)
	}
	if fvSellsOf(r.fut, "ag2404") != 0 {
		t.Fatalf("the restart sent the locked close")
	}
	fvLiveRoll(rt).Quote = (&fvControl{}).quote
	r.bar("2030-03-06 13:00", 5100, nil)
	fvEventually(t, "both legs", func() bool { return r.fut.position("ag2404") == 0 && r.fut.position("ag2405") == 2 })
	keys := fvCreateKeys(r.fut)
	if l := rt.account(fvAccFut).mgr.RollBook().Legs(); len(l) != 1 || l[0].Phase() != rolls.RollStateDone {
		t.Fatalf("record after the roll: %+v", l)
	}
	rt, r = fvRestartAt(t, w, rt, "2030-03-06 13:00")
	fvLiveRoll(rt).Quote = (&fvControl{}).quote
	r.bar("2030-03-06 13:00", 5100, nil)
	time.Sleep(300 * time.Millisecond)
	if got := fvCreateKeys(r.fut); fmt.Sprint(got) != fmt.Sprint(keys) {
		t.Fatalf("a restart after the roll sent orders: %v -> %v", keys, got)
	}
}

// The roll decision reads the account's committed order state, not a job view that may lag a fill the account has
// acknowledged: with the job's view emptied (the state a fill is in between its commit and the publication to the
// jobs) the roll bar still moves the whole position, on the bar that carries the roll.
func TestLiveRollReadsCommittedOrdersNotALaggingJobView(t *testing.T) {
	_, rt, r := fvRollWorld(t)
	fvLiveRoll(rt).Quote = (&fvControl{}).quote
	engine.Of(rt.job(fvAccFut, "ag888")).SetProjectedOrders(nil, nil)
	if got := rt.job(fvAccFut, "ag888").Orders().On("ag2404"); len(got) != 0 {
		t.Fatalf("the harness failed to blank the job view: %d", len(got))
	}
	r.bar("2030-03-06 10:00", 5100, nil)
	r.bar("2030-03-06 13:00", 5100, nil)
	fvEventually(t, "both legs", func() bool { return r.fut.position("ag2404") == 0 && r.fut.position("ag2405") == 2 })
	if got := rollSeq(fvEvents(rt)); len(got) == 0 || got[0] != "contract_roll" {
		t.Fatalf("events: %v", got)
	}
}
