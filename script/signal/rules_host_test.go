package signal_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/signal"
)

func src(name, body string) string {
	return `const meta = {name:'` + name + `', slot:'signal', capabilities:['data.read','query','notify','trade','kv'], params:{x:1}};
` + body
}

// enterOnTick opens on every tick and records that it did.
const enterOnTick = `function onTick(ctx){
  if (ctx.state.opened) { ctx.notify('info', 'already open'); return; }
  ctx.enter({side:'long', stopLossPct:0.03});
  ctx.state.opened = true;
}`

const enterAlways = `function onTick(ctx){ ctx.enter({side:'long'}); }`

func (e *env) ticking(mod func(*signal.Activation)) signal.Activation {
	return e.act(func(a *signal.Activation) {
		a.TickMS = 1000
		if mod != nil {
			mod(a)
		}
	})
}

func (e *env) one(name, body string, mod func(*signal.Activation)) signal.RulesState {
	e.t.Helper()
	return e.sync(ruleOf(e.t, name, src(name, body), e.ticking(mod)))
}

func (e *env) sinkActions() []string {
	var out []string
	for _, c := range e.sink.list() {
		out = append(out, c.Intent.Action)
	}
	return out
}

func TestSyncRefusesWhatItWouldNotEnforce(t *testing.T) {
	e := newEnv(t)
	now := e.clk.Load()
	many := make([]string, 21)
	for i := range many {
		many[i] = "C" + strconv.Itoa(i) + "/USDT"
	}
	good := ruleOf(t, "good", src("good", `function onTick(ctx){}`), e.ticking(nil))
	bad := map[string]func(*signal.RuleSpec){
		"hash":       func(r *signal.RuleSpec) { r.Hash = "0" },
		"name":       func(r *signal.RuleSpec) { r.ID = "other" },
		"account":    func(r *signal.RuleSpec) { r.Activation.Account = "second" },
		"expires":    func(r *signal.RuleSpec) { r.Activation.ExpiresMS = 0 },
		"30 days":    func(r *signal.RuleSpec) { r.Activation.ExpiresMS = now + 31*86400_000 },
		"confirmed":  func(r *signal.RuleSpec) { r.Activation.Confirmed = false },
		"20 symbols": func(r *signal.RuleSpec) { r.Activation.Pairs = many },
		"tick_ms":    func(r *signal.RuleSpec) { r.Activation.TickMS = 999 },
		"go together": func(r *signal.RuleSpec) {
			r.Activation.OrderEvents = []string{signal.OrderEnterFill}
		},
		"unknown param": func(r *signal.RuleSpec) { r.Activation.Params = map[string]any{"y": 1} },
	}
	for want, mod := range bad {
		rule := good
		mod(&rule)
		st := e.sync(rule)
		if st.Rules[0].SyncState != signal.SyncError || !strings.Contains(st.Rules[0].Error, want) {
			t.Errorf("%s: %+v", want, st.Rules[0])
		}
		if len(e.h.Status()) != 0 {
			t.Errorf("%s: the rule runs anyway", want)
		}
	}
	if st := e.sync(good, good); len(st.Rules) != 2 || len(e.h.Status()) != 1 {
		t.Fatalf("a duplicate runs once: %+v", st)
	}
	e.sync()
	if len(e.h.Status()) != 0 {
		t.Fatal("unlisted rules are stopped")
	}
}

func TestOnTickNeedsTickAndRunsAtItsInterval(t *testing.T) {
	e := newEnv(t)
	if st := e.one("t", `function onTick(ctx){}`, func(a *signal.Activation) { a.TickMS = 0; a.TimeFrames = []string{"15m"} }); st.Rules[0].SyncState != signal.SyncError {
		t.Fatal("onTick without tick_ms accepted")
	}
	e.one("t", `function onTick(ctx){ ctx.state.n = (ctx.state.n||0)+1; ctx.notify('info', String(ctx.state.n)) }`, func(a *signal.Activation) { a.TickMS = 5000 })
	e.step(1000, 1)
	for i := 0; i < 4; i++ {
		e.step(1000, 0)
	}
	if e.runs() != 1 {
		t.Fatalf("runs %d before the interval passed", e.runs())
	}
	e.step(1000, 1)
}

func TestExpiredRuleIsNotRun(t *testing.T) {
	e := newEnv(t)
	e.one("x", enterAlways, func(a *signal.Activation) { a.ExpiresMS = e.clk.Load() + 500 })
	e.step(1000, 0)
	e.step(1000, 0)
	if e.runs() != 0 || e.count(signal.EventState) != 1 {
		t.Fatal(e.runs(), e.kinds())
	}
	if st := e.h.State(); st.Rules[0].Error != "expired" {
		t.Fatalf("%+v", st)
	}
}

func TestRealAccountNeedsPreAuthorizationTestnetDoesNot(t *testing.T) {
	for _, c := range []struct {
		name    string
		env     signal.Env
		preAuth bool
		want    int
	}{
		{"real without rule", signal.Env{Real: true}, false, 0},
		{"real with rule", signal.Env{Real: true}, true, 1},
		{"testnet", signal.Env{Real: true, Testnet: true}, false, 1},
		{"read only", signal.Env{DryRun: true, ReadOnly: true}, false, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t, func(e *env) { e.testEnv = c.env })
			e.preAuth.Store(c.preAuth)
			e.one("r", enterAlways, nil)
			e.step(1000, 1)
			if len(e.sink.list()) != c.want {
				t.Fatalf("submitted %d: %v", len(e.sink.list()), e.events())
			}
			if c.want == 0 && e.count(signal.EventBlocked) != 1 {
				t.Fatalf("no blocked event: %v", e.kinds())
			}
		})
	}
}

func TestKillSwitchBlocksActionsUntilResumeAndSurvivesRestart(t *testing.T) {
	e := newEnv(t)
	rule := ruleOf(t, "k", src("k", `function onTick(ctx){ ctx.enter({side:'long'}); ctx.notify('info','seen') }`), e.ticking(nil))
	e.sync(rule)
	if _, err := e.h.Kill("tester"); err != nil {
		t.Fatal(err)
	}
	e.step(1000, 1)
	if len(e.sink.list()) != 0 || e.count(signal.EventNotice) != 1 || e.count(signal.EventBlocked) != 1 {
		t.Fatal(e.kinds())
	}
	e.h.Stop()
	e.open()
	if st := e.sync(rule); !st.Killed {
		t.Fatal("a sync without resume must keep the kill switch")
	}
	st, err := e.h.Sync(signal.DesiredSet{Rules: []signal.RuleSpec{rule}, Resume: true})
	if err != nil || st.Killed {
		t.Fatal(st, err)
	}
	e.step(60_000, 1)
	if len(e.sink.list()) != 1 {
		t.Fatal(e.kinds())
	}
}

func TestCooldownOnceAndMaxFiresHoldNoticesAndEntriesButNotExits(t *testing.T) {
	const body = `function onTick(ctx){ ctx.notify('info','n'); ctx.enter({side:'long'});
  for (const od of ctx.query.positions()) ctx.exit({orderId: od.id}); }`
	for name, c := range map[string]struct {
		lim  signal.Limits
		want int // entries after 3 ticks 61s apart
	}{
		"none":      {signal.Limits{}, 3},
		"cooldown":  {signal.Limits{CooldownSec: 100}, 2},
		"once":      {signal.Limits{Once: true}, 1},
		"max_fires": {signal.Limits{MaxFires: 2, FireWindowSec: 3600}, 2},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.book.set(position(5, 0, 45000, 0))
			e.one("l", body, func(a *signal.Activation) { a.Limits = c.lim })
			for i := 0; i < 3; i++ {
				e.step(61_000, 1)
			}
			enters, exits := 0, 0
			for _, a := range e.sinkActions() {
				if a == script.ActionEnter {
					enters++
				} else {
					exits++
				}
			}
			// the position stays open, so the exit is retried every time: limits never hold it
			if enters != c.want || exits != 3 || e.count(signal.EventNotice) != c.want {
				t.Fatalf("enters %d exits %d notices %d", enters, exits, e.count(signal.EventNotice))
			}
		})
	}
}

func TestAccountDailyLimits(t *testing.T) {
	for name, c := range map[string]struct {
		lim  *signal.AccountLimits
		want int
	}{
		"default notional 5 x max_cost": {nil, 5},
		"entries":                       {&signal.AccountLimits{MaxEntriesPerDay: 2}, 2},
		"notional":                      {&signal.AccountLimits{MaxDailyNotional: 300}, 3},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			rule := ruleOf(t, "d", src("d", enterAlways), e.ticking(nil))
			if _, err := e.h.Sync(signal.DesiredSet{Rules: []signal.RuleSpec{rule}, AccountLimits: c.lim}); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 8; i++ {
				e.step(61_000, 1)
			}
			if len(e.sink.list()) != c.want || e.count(signal.EventBlocked) == 0 {
				t.Fatalf("submitted %d want %d", len(e.sink.list()), c.want)
			}
		})
	}
}

func TestOneEntryPerBarAndOneExitPerOrder(t *testing.T) {
	e := newEnv(t)
	e.book.set(position(5, 0, 45000, 0))
	e.one("d", `function onTick(ctx){ ctx.enter({side:'long'}); ctx.exit({orderId:5}) }`, func(a *signal.Activation) { a.TimeFrames = []string{"15m"} })
	for i := 0; i < 3; i++ {
		e.step(1000, 1)
	}
	if got := e.sinkActions(); len(got) != 2 {
		t.Fatalf("repeated within a bar: %v", got)
	}
	e.step(61_000, 1) // still open: the exit is submitted again
	if got := e.sinkActions(); len(got) != 3 || got[2] != script.ActionExit {
		t.Fatalf("%v", got)
	}
	ids := map[string]bool{}
	for _, c := range e.sink.list() {
		ids[c.CommandID()] = true
	}
	if len(ids) != 3 {
		t.Fatal("command ids repeat", ids)
	}
}

func TestStateIsDroppedWhenAnIntentFails(t *testing.T) {
	e := newEnv(t)
	e.sink.fail = func(signal.IntentCall) error { return errRefused }
	e.one("s", enterOnTick, nil)
	e.step(1000, 1)
	e.step(1000, 1)
	if len(e.sink.list()) != 2 || e.count(signal.EventFailed) == 0 {
		t.Fatalf("the refused entry is not retried: %v", e.sinkActions())
	}
	e.sink.fail = nil
	e.step(1000, 1)
	e.step(1000, 1)
	if len(e.sink.list()) != 3 || e.count(signal.EventSubmitted) != 1 || e.count(signal.EventNotice) != 1 {
		t.Fatalf("%v %v", e.sinkActions(), e.kinds())
	}
}

func TestSetStopOnlyTightensAndKeepsStateWhenRefused(t *testing.T) {
	e := newEnv(t)
	e.sink.fail = func(signal.IntentCall) error { return errRefused }
	e.book.set(position(5, 0, 45000, 44000))
	e.one("s", `function onTick(ctx){ ctx.state.n=(ctx.state.n||0)+1; ctx.notify('info', 'n='+ctx.state.n);
  ctx.setStop({orderId:5, price: ctx.state.n === 1 ? 43000 : 44500}) }`, nil)
	e.step(1000, 1) // loosening: nothing is submitted
	if len(e.sink.list()) != 0 {
		t.Fatal(e.sinkActions())
	}
	e.step(61_000, 1) // refused by the venue
	e.step(61_000, 1)
	if len(e.sink.list()) != 2 {
		t.Fatal("a refused stop is asked again", e.sinkActions())
	}
	last := e.events()
	if !strings.Contains(last[len(last)-2].Message+last[len(last)-1].Message, "n=3") {
		t.Fatal("state lost after a refused set_stop", last)
	}
}

func TestPositionsScopeAndOrderFilter(t *testing.T) {
	e := newEnv(t)
	other := position(6, 0, 45000, 0)
	other.Strategy = "manual"
	e.book.set(position(5, 0, 45000, 0), other)
	e.one("f", `function onTick(ctx){ ctx.notify('info', ctx.query.positions().map(o=>o.id).join()); ctx.exit({orderId:6}); ctx.enter({side:'long'}) }`,
		func(a *signal.Activation) {
			a.Pairs, a.OrderFilter = []string{signal.PairsPositions}, &signal.OrderFilter{Strategy: "carrier"}
		})
	e.step(1000, 1)
	if len(e.sink.list()) != 0 || e.events()[0].Message != "5" || e.count(signal.EventBlocked) != 2 {
		t.Fatalf("%v", e.events())
	}
}

func TestOnOrderFiresOncePerFill(t *testing.T) {
	e := newEnv(t)
	body := `function onOrder(ctx){ ctx.notify('info', ctx.change + ' ' + ctx.order.id + ' ' + ctx.trigger) }`
	e.one("o", body, func(a *signal.Activation) {
		a.TickMS, a.OrderEvents, a.OrderFilter = 0, []string{signal.OrderExitFill}, &signal.OrderFilter{Side: "long"}
	})
	ev := signal.OrderEvent{Account: "main", Change: signal.OrderExitFill, Order: position(5, 0, 45000, 0)}
	short := ev
	short.Order.ID, short.Order.Short = 6, true
	enter := ev
	enter.Change = signal.OrderEnterFill
	foreign := ev
	foreign.Account = "second"
	for _, x := range []signal.OrderEvent{ev, ev, short, enter, foreign} {
		e.h.OnOrder(x)
	}
	wait(t, "call", func() bool { return e.runs() == 1 })
	time.Sleep(20 * time.Millisecond)
	if e.runs() != 1 || e.events()[0].Message != "exit_fill 5 order" {
		t.Fatal(e.runs(), e.events())
	}
}

func TestRuleIsDisabledAfterFiveFailuresUntilANewVersion(t *testing.T) {
	e := newEnv(t)
	rule := ruleOf(t, "b", src("b", `function onTick(ctx){ throw new Error('boom') }`), e.ticking(nil))
	e.sync(rule)
	for i := 0; i < 4; i++ {
		e.step(1000, 1)
	}
	e.clk.Add(1000)
	e.h.Tick()
	wait(t, "removal", func() bool { return len(e.h.Status()) == 0 })
	if e.count(signal.EventAutoDisabled) != 1 || !strings.Contains(e.h.State().Rules[0].Error, "auto-disabled") {
		t.Fatal(e.kinds(), e.h.State())
	}
	e.h.Stop()
	e.open()
	if st := e.sync(rule); st.Rules[0].SyncState != signal.SyncError || len(e.h.Status()) != 0 {
		t.Fatal("the disable is forgotten after a restart", st)
	}
	if st := e.one("b", `function onTick(ctx){}`, nil); st.Rules[0].SyncState != signal.SyncRunning {
		t.Fatal(st)
	}
}

// ---------------------------------------------------------------- stop guard

// guarded opens one order with a stop and then shows it filled.
func guarded(t *testing.T, stop float64) *env {
	e := newEnv(t)
	e.sink.ids = []int64{11}
	e.one("g", enterOnTick, func(a *signal.Activation) { a.TickMS = 3_600_000 })
	e.step(1000, 1)
	wait(t, "guard idle", e.h.GuardIdle)
	p := position(11, 0, 45000, stop)
	p.EnterAt = e.clk.Load()
	e.book.set(p)
	return e
}

func (e *env) guardStep(ms int64, calls int) {
	e.t.Helper()
	wait(e.t, "guard idle", e.h.GuardIdle)
	e.clk.Add(ms)
	e.h.Tick()
	wait(e.t, "guard round", e.h.GuardIdle)
	if len(e.sink.list()) != calls {
		e.t.Fatalf("want %d intents: %v", calls, e.sinkActions())
	}
}

func TestStopGuardSetsAMissingStopThenClosesTheOrder(t *testing.T) {
	e := guarded(t, 0)
	e.sink.fail = func(c signal.IntentCall) error {
		if c.Intent.Action == script.ActionSetStop {
			return errRefused
		}
		return nil
	}
	for i := 0; i < 3; i++ {
		e.guardStep(3000, 2+i)
	}
	if in := e.sink.list()[1].Intent; in.Action != script.ActionSetStop || in.OrderID != 11 || in.Price != 45000*0.97 {
		t.Fatalf("%+v", in)
	}
	e.h.Stop() // pending guards survive a restart
	e.open()
	e.guardStep(3000, 5)
	if in := e.sink.list()[4].Intent; in.Action != script.ActionExit || in.OrderID != 11 {
		t.Fatalf("%+v", in)
	}
	e.book.set()
	e.guardStep(60_000, 5)
	if e.count(signal.EventFailed) == 0 || e.count(signal.EventState) == 0 {
		t.Fatal(e.kinds())
	}
}

func TestStopGuardClosesAnOrderLeftBeyondItsStop(t *testing.T) {
	e := guarded(t, 43650)
	e.market.set(43000)
	e.guardStep(3000, 1)
	e.guardStep(30_000, 1)
	e.guardStep(31_000, 2)
	if e.sink.list()[1].Intent.Action != script.ActionExit {
		t.Fatal(e.sinkActions())
	}
}

func TestStopGuardDoesNothingUnderTheKillSwitch(t *testing.T) {
	e := guarded(t, 0)
	if _, err := e.h.Kill("t"); err != nil {
		t.Fatal(err)
	}
	e.guardStep(3000, 1)
	wait(t, "blocked", func() bool { return e.count(signal.EventBlocked) == 1 })
}

// ---------------------------------------------------------------- journal and replay

func TestJournalSequencesSurviveRestartAndTornLines(t *testing.T) {
	dir := t.TempDir()
	clock := func() int64 { return 1000 }
	j, err := signal.OpenFileJournal(dir, clock)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err = j.Append(signal.Event{Rule: "r"}); err != nil {
			t.Fatal(err)
		}
	}
	f, _ := os.OpenFile(filepath.Join(dir, "events.jsonl"), os.O_APPEND|os.O_WRONLY, 0)
	_, _ = f.WriteString(`{"seq":99,"ru`)
	f.Close()
	if j, err = signal.OpenFileJournal(dir, clock); err != nil {
		t.Fatal(err)
	}
	seq, err := j.Append(signal.Event{Rule: "r"})
	if err != nil || seq != 1003 {
		t.Fatal(seq, err)
	}
	got, _ := j.After(1001, 0)
	if len(got) != 2 || got[0].Seq != 1002 || got[1].Seq != 1003 {
		t.Fatal(got)
	}
	big := strings.Repeat("x", 1<<20)
	for i := 0; i < 20; i++ {
		if _, err = j.Append(signal.Event{Message: big}); err != nil {
			t.Fatal(err)
		}
	}
	files, _ := filepath.Glob(filepath.Join(dir, "events*"))
	if got, _ = j.After(0, 1000); len(files) != 3 || len(got) == 0 || len(got) > 15 || got[len(got)-1].Seq != 1023 {
		t.Fatal(files, len(got))
	}
}

func TestEventPages(t *testing.T) {
	e := newEnv(t)
	e.one("p", `function onTick(ctx){ ctx.notify('info','n') }`, nil)
	e.step(61_000, 1)
	e.step(61_000, 1)
	page, err := e.h.Events(0, 1)
	if err != nil || len(page.Events) != 1 || page.Next != page.Events[0].Seq || page.Latest != page.Next+1 {
		t.Fatalf("%+v %v", page, err)
	}
	if page, _ = e.h.Events(page.Latest, 10); len(page.Events) != 0 || page.Next != page.Latest {
		t.Fatalf("%+v", page)
	}
}

func TestReplayCronOrderAndRefusals(t *testing.T) {
	bars := loadBars(t)
	first, end := bars.span()
	in := func(name, body string, mod func(*signal.Activation)) signal.ReplayInput {
		t.Helper()
		act := signal.Activation{Pairs: []string{btc}, Capabilities: allCaps, TimeFrames: []string{"15m"}}
		mod(&act)
		spec, err := signal.CompileRule("main", ruleOf(t, name, src(name, body), act))
		if err != nil {
			t.Fatal(err)
		}
		return signal.ReplayInput{Spec: spec, Bars: bars, FromMS: first + 86400_000, ToMS: end}
	}
	run := func(x signal.ReplayInput) *signal.ReplayResult {
		t.Helper()
		res, err := signal.Replay(context.Background(), x)
		if err != nil || len(res.Errors) != 0 {
			t.Fatal(res, err)
		}
		return res
	}
	cron := in("c", `function onBar(ctx){ ctx.notify('info', ctx.trigger) }`, func(a *signal.Activation) { a.Cron = "0 0 0 * * *" })
	cron.MaxEvaluations = 3
	if res := run(cron); res.Evaluations != 3 || !res.Truncated {
		t.Fatalf("%+v", res)
	}
	order := in("o", `function onOrder(ctx){ ctx.notify('info', ctx.change) }`, func(a *signal.Activation) {
		a.OrderEvents = []string{signal.OrderEnterFill, signal.OrderExitFill}
	})
	// the stop guard of the replay is the simulated position: a stop set on it closes it
	order.Position = &signal.SyntheticPosition{Side: "long", EntryPrice: 45000, EntryAt: first + 2*86400_000}
	if res := run(order); res.Fires != 1 {
		t.Fatalf("%+v", res)
	}
	scoped := in("s", `function onTick(ctx){}`, func(a *signal.Activation) { a.TickMS, a.Pairs = 1000, []string{signal.PairsPositions} })
	if _, err := signal.Replay(context.Background(), scoped); err == nil {
		t.Fatal("$positions without a position")
	}
	funding := in("n", `function onBar(ctx){ ctx.data.funding() }`, func(*signal.Activation) {})
	if res := run(funding); len(res.Notes) == 0 || !strings.Contains(res.Notes[len(res.Notes)-1], "funding") {
		t.Fatalf("%+v", res.Notes)
	}
}

func TestOversizedStateFailsTheCall(t *testing.T) {
	e := newEnv(t)
	e.one("big", `function onTick(ctx){ ctx.state.s = 'x'.repeat(100000); ctx.enter({side:'long'}); }`, nil)
	e.step(1000, 0)
	e.step(1000, 0)
	waitUntil := time.Now().Add(5 * time.Second)
	for e.count(signal.EventFailed) == 0 && time.Now().Before(waitUntil) {
		time.Sleep(5 * time.Millisecond)
	}
	if e.count(signal.EventFailed) == 0 || len(e.sink.list()) != 0 {
		t.Fatal(e.kinds(), e.sinkActions())
	}
}

// A replay says which requested actions were accepted and which were refused, so that a host does not count a rule
// whose every exit was refused as tested.
func TestReplayCountsAcceptedAndRefusedActions(t *testing.T) {
	bars := loadBars(t)
	first, end := bars.span()
	run := func(body string) *signal.ReplayResult {
		t.Helper()
		act := signal.Activation{Pairs: []string{btc}, Capabilities: allCaps, TimeFrames: []string{"15m"}, OrderFilter: &signal.OrderFilter{}}
		spec, err := signal.CompileRule("main", ruleOf(t, "a", src("a", body), act))
		if err != nil {
			t.Fatal(err)
		}
		res, err := signal.Replay(context.Background(), signal.ReplayInput{Spec: spec, Bars: bars, FromMS: first + 86400_000, ToMS: end,
			Position: &signal.SyntheticPosition{Side: "long", EntryPrice: 45000, EntryAt: first + 2*86400_000}})
		if err != nil || len(res.Errors) != 0 {
			t.Fatal(res, err)
		}
		return res
	}
	// with an order_filter an exit needs the order id: this one never closes anything
	res := run(`function onBar(ctx){ ctx.exit() }`)
	if got := res.Actions[script.ActionExit]; got.Accepted != 0 || got.Refused == 0 || len(got.Reasons) == 0 {
		t.Fatalf("refused exits: %+v", res.Actions)
	}
	if i := slices.IndexFunc(res.Events, func(e signal.Event) bool { return e.Kind == signal.EventBlocked }); i < 0 || res.Events[i].Detail["code"] != "exit_needs_order_id" {
		t.Fatalf("blocked events carry no code: %+v", res.Events)
	}
	res = run(`function onBar(ctx){ for (const p of ctx.query.positions()) ctx.exit({orderId: p.id}) }`)
	if got := res.Actions[script.ActionExit]; got.Accepted != 1 || got.Refused != 0 {
		t.Fatalf("accepted exit: %+v", res.Actions)
	}
}
