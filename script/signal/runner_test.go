package signal

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/script"
	"github.com/banbox/cron/v3"
)

type callFn func(ctx context.Context, in script.CallInput) (*script.Result, error)

func (f callFn) Call(ctx context.Context, in script.CallInput, dry bool) (*script.Result, error) {
	return f(ctx, in)
}

type fakeReader struct{ notReady atomic.Int32 }

func (f *fakeReader) ClosedBars(_ context.Context, pair, tf string, open int64, limit int) ([]map[string]any, error) {
	if f.notReady.Add(-1) >= 0 {
		return nil, ErrDataNotReady
	}
	return []map[string]any{{"time": open, "close": 1.5}}, nil
}

type fakeSched struct {
	mu  sync.Mutex
	fns []func()
}

func (s *fakeSched) AddFunc(spec string, cmd func()) (cron.EntryID, error) {
	if spec == "bad" {
		return 0, errors.New("bad spec")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fns = append(s.fns, cmd)
	return cron.EntryID(len(s.fns)), nil
}
func (s *fakeSched) Start()                {}
func (s *fakeSched) Stop() context.Context { return context.Background() }
func (s *fakeSched) fire(i int)            { s.mu.Lock(); f := s.fns[i]; s.mu.Unlock(); f() }

type sinkRec struct {
	mu    sync.Mutex
	calls []IntentCall
	err   error
}

func (s *sinkRec) SubmitIntent(_ context.Context, c IntentCall) (IntentResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, c)
	return IntentResult{Submitted: s.err == nil}, s.err
}
func (s *sinkRec) n() int { s.mu.Lock(); defer s.mu.Unlock(); return len(s.calls) }

type msgRec struct {
	mu   sync.Mutex
	msgs []Message
}

func (m *msgRec) send(x Message) { m.mu.Lock(); m.msgs = append(m.msgs, x); m.mu.Unlock() }
func (m *msgRec) list() []Message {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]Message(nil), m.msgs...)
}

type failRec struct {
	mu       sync.Mutex
	fails    []error
	rolled   bool
	succ     int
	rollback atomic.Int32
}

func (f *failRec) ReportFailure(id, hash string, err error) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fails = append(f.fails, err)
	return f.rolled
}
func (f *failRec) ReportSuccess(id, hash string) { f.mu.Lock(); f.succ++; f.mu.Unlock() }
func (f *failRec) nf() int                       { f.mu.Lock(); defer f.mu.Unlock(); return len(f.fails) }

type clock struct{ ms atomic.Int64 }

func (c *clock) now() int64 { return c.ms.Load() }

const hour = int64(3600_000)

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second) // a backstop against a hang only
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func newRunner(t *testing.T, mod func(*Options)) (*Runner, *clock) {
	t.Helper()
	clk := &clock{}
	clk.ms.Store(100 * hour)
	opt := Options{Clock: clk.now, TickInterval: -1, DelayMS: 3000, DataRetry: time.Millisecond, DataWait: 50 * time.Millisecond,
		RunTimeout: time.Second, Reader: &fakeReader{}, NotifyInterval: time.Minute}
	if mod != nil {
		mod(&opt)
	}
	r, err := New(opt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Stop)
	return r, clk
}

func okCall(res *script.Result) callFn {
	return func(context.Context, script.CallInput) (*script.Result, error) {
		if res == nil {
			return &script.Result{}, nil
		}
		return res, nil
	}
}

func sigSpec(id, hash string, prog Caller, mod func(*Spec)) Spec {
	s := Spec{ID: id, Hash: hash, Prog: prog, Meta: script.Meta{Name: id, Slot: script.SlotSignal, Version: 1},
		Act: Activation{Pairs: []string{"BTC/USDT"}, TimeFrames: []string{"1h"},
			Capabilities: []script.Capability{script.CapDataRead, script.CapNotify}}}
	if mod != nil {
		mod(&s)
	}
	return s
}

// advance moves the clock past the next 1h boundary plus the grace delay.
func advance(r *Runner, clk *clock, bars int) {
	clk.ms.Add(int64(bars)*hour + 3500)
	r.tick(clk.now())
}

func TestBarTriggerOncePerBarAndNoBackfill(t *testing.T) {
	var runs atomic.Int32
	var lastOpen atomic.Int64
	r, clk := newRunner(t, nil)
	clk.ms.Store(100*hour + 10_000)
	prog := callFn(func(_ context.Context, in script.CallInput) (*script.Result, error) {
		runs.Add(1)
		lastOpen.Store(in.Input["barTime"].(int64))
		if in.AsOfMS != in.Input["barEnd"].(int64) {
			t.Errorf("asof must be bar end")
		}
		return &script.Result{}, nil
	})
	if err := r.Apply(sigSpec("a", "h1", prog, nil)); err != nil {
		t.Fatal(err)
	}
	r.tick(clk.now())
	r.tick(clk.now())
	time.Sleep(20 * time.Millisecond)
	if runs.Load() != 0 {
		t.Fatal("must not fire for bars closed before activation")
	}
	advance(r, clk, 1)
	waitFor(t, "run", func() bool { return runs.Load() == 1 })
	r.tick(clk.now()) // same bar again: no second run
	time.Sleep(20 * time.Millisecond)
	if runs.Load() != 1 {
		t.Fatalf("runs=%d", runs.Load())
	}
	if want := 100 * hour; lastOpen.Load() != want {
		t.Fatalf("open=%d want %d", lastOpen.Load(), want)
	}
}

func TestDelayGraceBeforeFiring(t *testing.T) {
	var runs atomic.Int32
	r, clk := newRunner(t, nil)
	clk.ms.Store(100*hour + 10_000)
	_ = r.Apply(sigSpec("a", "h", okCounter(&runs), nil))
	clk.ms.Store(101*hour + 1000) // closed 1s ago, inside the 3s grace
	r.tick(clk.now())
	time.Sleep(20 * time.Millisecond)
	if runs.Load() != 0 {
		t.Fatal("fired before DelayBatchMS grace")
	}
	clk.ms.Store(101*hour + 3000)
	r.tick(clk.now())
	waitFor(t, "run after grace", func() bool { return runs.Load() == 1 })
}

func okCounter(n *atomic.Int32) callFn {
	return func(context.Context, script.CallInput) (*script.Result, error) {
		n.Add(1)
		return &script.Result{}, nil
	}
}

func TestDataNotReadyRetriesThenSkipsWithoutFailure(t *testing.T) {
	var runs atomic.Int32
	rd := &fakeReader{}
	rd.notReady.Store(3)
	fr := &failRec{}
	r, clk := newRunner(t, func(o *Options) { o.Reader = rd; o.Failures = fr })
	_ = r.Apply(sigSpec("a", "h", okCounter(&runs), nil))
	advance(r, clk, 1)
	waitFor(t, "run after retries", func() bool { return runs.Load() == 1 })

	rd.notReady.Store(1 << 20) // never ready
	advance(r, clk, 1)
	waitFor(t, "skip", func() bool { return r.Status()[0].Skipped == 1 })
	if fr.nf() != 0 {
		t.Fatal("missing data must not count as a script failure")
	}
}

func TestScriptsAreIsolatedAndEachSerial(t *testing.T) {
	gate := make(chan struct{})
	var slowRunning, slowMax, fastRuns atomic.Int32
	slow := callFn(func(ctx context.Context, _ script.CallInput) (*script.Result, error) {
		n := slowRunning.Add(1)
		for {
			m := slowMax.Load()
			if n <= m || slowMax.CompareAndSwap(m, n) {
				break
			}
		}
		defer slowRunning.Add(-1)
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return &script.Result{}, nil
	})
	r, clk := newRunner(t, func(o *Options) { o.MaxConcurrent = 2 })
	if err := r.Apply(sigSpec("slow", "h", slow, func(s *Spec) { s.Act.Pairs = []string{"A", "B"} })); err != nil {
		t.Fatal(err)
	}
	if err := r.Apply(sigSpec("fast", "h", okCounter(&fastRuns), nil)); err != nil {
		t.Fatal(err)
	}
	advance(r, clk, 1)
	waitFor(t, "fast ran while slow blocked", func() bool { return fastRuns.Load() == 1 && slowRunning.Load() == 1 })
	advance(r, clk, 1)
	waitFor(t, "fast second run", func() bool { return fastRuns.Load() == 2 })
	close(gate)
	waitFor(t, "slow drained", func() bool { return r.Status()[1].Runs == 4 })
	if slowMax.Load() != 1 {
		t.Fatalf("a script must be serial, saw %d concurrent calls", slowMax.Load())
	}
}

func TestGlobalConcurrencyCap(t *testing.T) {
	var cur, peak atomic.Int32
	gate := make(chan struct{})
	prog := callFn(func(ctx context.Context, _ script.CallInput) (*script.Result, error) {
		n := cur.Add(1)
		for {
			m := peak.Load()
			if n <= m || peak.CompareAndSwap(m, n) {
				break
			}
		}
		<-gate
		cur.Add(-1)
		return &script.Result{}, nil
	})
	r, clk := newRunner(t, func(o *Options) { o.MaxConcurrent = 2 })
	for _, id := range []string{"a", "b", "c", "d"} {
		_ = r.Apply(sigSpec(id, "h", prog, nil))
	}
	advance(r, clk, 1)
	waitFor(t, "two running", func() bool { return cur.Load() == 2 })
	time.Sleep(30 * time.Millisecond)
	if cur.Load() != 2 {
		t.Fatalf("cap exceeded: %d", cur.Load())
	}
	close(gate)
	waitFor(t, "all done", func() bool {
		n := int64(0)
		for _, s := range r.Status() {
			n += s.Runs
		}
		return n == 4
	})
	if peak.Load() > 2 {
		t.Fatalf("peak=%d", peak.Load())
	}
}

func TestNotifyThrottlePerScriptAndSymbol(t *testing.T) {
	msgs := &msgRec{}
	res := &script.Result{Notices: []script.Notice{{Level: "info", Message: "x"}}}
	r, clk := newRunner(t, func(o *Options) { o.Notify = msgs.send })
	spec := sigSpec("a", "h", okCall(res), func(s *Spec) { s.Act.Pairs = []string{"BTC/USDT", "ETH/USDT"} })
	_ = r.Apply(spec)
	advance(r, clk, 1)
	waitFor(t, "first pair+symbol msgs", func() bool { return len(msgs.list()) == 2 })
	for i := 0; i < 3; i++ { // same minute: suppressed
		clk.ms.Add(1000)
		_ = i
	}
	r.tick(clk.now())
	advance(r, clk, 1) // an hour later: window reopened, carries suppressed count 0
	waitFor(t, "second window", func() bool { return len(msgs.list()) == 4 })
	// within one window the second notice of the same key is suppressed
	r2, clk2 := newRunner(t, func(o *Options) { o.Notify = msgs.send; o.NotifyInterval = time.Hour * 24 })
	_ = r2.Apply(sigSpec("b", "h", okCall(res), nil))
	before := len(msgs.list())
	advance(r2, clk2, 1)
	advance(r2, clk2, 1)
	advance(r2, clk2, 1)
	waitFor(t, "runs", func() bool { return r2.Status()[0].Runs == 3 })
	if got := len(msgs.list()) - before; got != 1 {
		t.Fatalf("expected 1 delivered notice, got %d", got)
	}
	if st := r2.Status()[0]; st.Suppressed != 2 || st.Notices != 3 {
		t.Fatalf("status=%+v", st)
	}
}

func TestNoticeNeedsNotifyCapabilityGrant(t *testing.T) {
	msgs := &msgRec{}
	res := &script.Result{Notices: []script.Notice{{Level: "info", Message: "x"}}}
	r, clk := newRunner(t, func(o *Options) { o.Notify = msgs.send })
	_ = r.Apply(sigSpec("a", "h", okCall(res), func(s *Spec) { s.Act.Capabilities = []script.Capability{script.CapDataRead} }))
	advance(r, clk, 1)
	waitFor(t, "run", func() bool { return r.Status()[0].Runs == 1 })
	if len(msgs.list()) != 0 {
		t.Fatal("notice delivered without notify grant")
	}
}

func tradeRes(n int) *script.Result {
	res := &script.Result{}
	for i := 0; i < n; i++ {
		res.Intents = append(res.Intents, script.Intent{Action: "enter", Side: "long"})
	}
	return res
}

func tradeSpec(prog Caller, confirmed bool) Spec {
	return sigSpec("t", "abcdef0123456789", prog, func(s *Spec) {
		s.Act.Capabilities = append(s.Act.Capabilities, script.CapTrade)
		s.Act.Confirmed = confirmed
		s.Act.Account = "acc"
	})
}

func TestTradeBlockedMatrix(t *testing.T) {
	cases := []struct {
		name      string
		env       Env
		confirmed bool
		confirm   func(script.Operation) script.ConfirmDecision
		want      int
	}{
		{"real blocked even when confirmed", Env{Real: true}, true, func(script.Operation) script.ConfirmDecision { return script.ConfirmDecision{} }, 0},
		{"read-only blocked", Env{DryRun: true, ReadOnly: true}, true, nil, 0},
		{"dry run unconfirmed blocked", Env{DryRun: true}, false, nil, 0},
		{"dry run confirmed ok", Env{DryRun: true}, true, nil, 1},
		{"policy blocked", Env{DryRun: true}, true, func(script.Operation) script.ConfirmDecision {
			return script.ConfirmDecision{Blocked: true, BlockedWhy: "no"}
		}, 0},
		{"policy requires but unconfirmed", Env{DryRun: true}, false, func(script.Operation) script.ConfirmDecision { return script.ConfirmDecision{Required: true} }, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			sink := &sinkRec{}
			msgs := &msgRec{}
			r, clk := newRunner(t, func(o *Options) {
				o.Env, o.Intents, o.Notify, o.Confirm = c.env, sink, msgs.send, c.confirm
			})
			_ = r.Apply(tradeSpec(okCall(tradeRes(1)), c.confirmed))
			advance(r, clk, 1)
			waitFor(t, "run", func() bool { return r.Status()[0].Runs == 1 })
			if sink.n() != c.want {
				t.Fatalf("submitted=%d want %d", sink.n(), c.want)
			}
			if c.want == 0 {
				if st := r.Status()[0]; st.Blocked != 1 || st.CanTrade {
					t.Fatalf("status=%+v", st)
				}
				if len(msgs.list()) != 1 {
					t.Fatal("blocked intent must tell the user")
				}
			}
		})
	}
}

func TestRealAccountTradeNeedsPreAuthAndPause(t *testing.T) {
	cases := []struct {
		name      string
		preAuth   func(Spec) (bool, string)
		paused    string
		confirmed bool
		sinkErr   error
		want      int
	}{
		{"no wiring blocks", nil, "", true, nil, 0},
		{"no rule blocks", func(Spec) (bool, string) { return false, "" }, "", true, nil, 0},
		{"rule but unconfirmed", func(Spec) (bool, string) { return true, "r1" }, "", false, nil, 0},
		{"rule and confirmed passes", func(Spec) (bool, string) { return true, "r1" }, "", true, nil, 1},
		{"paused blocks despite rule", func(Spec) (bool, string) { return true, "r1" }, "kill switch", true, nil, 0},
		{"sink denial is blocked, not a failure", func(Spec) (bool, string) { return true, "r1" }, "", true, errors.New("denied (no_rule)"), 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			sink := &sinkRec{err: c.sinkErr}
			msgs := &msgRec{}
			fail := &failRec{}
			r, clk := newRunner(t, func(o *Options) {
				o.Env, o.Intents, o.Notify, o.Confirm, o.PreAuth, o.Failures = Env{Real: true}, sink, msgs.send, script.Confirm, c.preAuth, fail
				o.Paused = func() string { return c.paused }
			})
			_ = r.Apply(tradeSpec(okCall(tradeRes(1)), c.confirmed))
			advance(r, clk, 1)
			waitFor(t, "run", func() bool { return r.Status()[0].Runs == 1 })
			if c.sinkErr == nil && sink.n() != c.want {
				t.Fatalf("submitted=%d want %d", sink.n(), c.want)
			}
			st := r.Status()[0]
			if c.want == 0 && (st.Blocked != 1 || st.Failures != 0) {
				t.Fatalf("status=%+v", st)
			}
			if fail.nf() != 0 {
				t.Fatal("a refused intent must not count as a script failure")
			}
		})
	}
}

func TestIntentCommandIDAndLimits(t *testing.T) {
	sink := &sinkRec{}
	res := tradeRes(5)
	res.Intents[1].Symbol = "DOGE/USDT" // outside activated pairs
	r, clk := newRunner(t, func(o *Options) { o.Env, o.Intents, o.MaxIntentsPerRun = Env{DryRun: true}, sink, 2 })
	_ = r.Apply(tradeSpec(okCall(res), true))
	advance(r, clk, 1)
	waitFor(t, "run", func() bool { return r.Status()[0].Runs == 1 })
	if sink.n() != 2 {
		t.Fatalf("submitted=%d want 2 (cap)", sink.n())
	}
	ids := map[string]bool{}
	for _, c := range sink.calls {
		ids[c.CommandID()] = true
		if c.Symbol != "BTC/USDT" {
			t.Fatalf("symbol=%s", c.Symbol)
		}
	}
	if len(ids) != 2 {
		t.Fatal("command ids must differ per sequence")
	}
	want := "script/t/abcdef012345/" + itoa64(100*hour) + "/0/BTC/USDT"
	if _, ok := ids[want]; !ok {
		t.Fatalf("ids=%v want %s", ids, want)
	}
	if st := r.Status()[0]; st.Blocked != 3 || st.Intents != 2 {
		t.Fatalf("status=%+v", st)
	}
}

func itoa64(n int64) string { return time64(n) }

func time64(n int64) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

func TestCronRunsOnWorkerAndGatesOverlap(t *testing.T) {
	sch := &fakeSched{}
	gate := make(chan struct{})
	var runs atomic.Int32
	sink := &sinkRec{}
	prog := callFn(func(ctx context.Context, in script.CallInput) (*script.Result, error) {
		runs.Add(1)
		if in.Input["trigger"] != "cron" {
			t.Errorf("trigger=%v", in.Input["trigger"])
		}
		<-gate
		return tradeRes(1), nil
	})
	r, _ := newRunner(t, func(o *Options) { o.Scheduler, o.Intents, o.Env = sch, sink, Env{DryRun: true} })
	spec := tradeSpec(prog, true)
	spec.Act.TimeFrames, spec.Act.Cron = nil, "0 */5 * * * *"
	if err := r.Apply(spec); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { sch.fire(0); close(done) }()
	select {
	case <-done: // cron goroutine returns without waiting for the script
	case <-time.After(time.Second):
		t.Fatal("cron callback must only enqueue")
	}
	waitFor(t, "cron run started", func() bool { return runs.Load() == 1 })
	sch.fire(0) // previous run still busy: skipped by the gate
	sch.fire(0)
	close(gate)
	waitFor(t, "intent from cron", func() bool { return sink.n() == 1 })
	if st := r.Status()[0]; st.Skipped != 2 || runs.Load() != 1 {
		t.Fatalf("status=%+v runs=%d", st, runs.Load())
	}
	// gate released: a later fire runs again
	waitFor(t, "gate release", func() bool {
		sch.fire(0)
		return runs.Load() == 2
	})
}

func TestCronInvalidSpecAndRemovalDisarms(t *testing.T) {
	sch := &fakeSched{}
	var runs atomic.Int32
	r, _ := newRunner(t, func(o *Options) { o.Scheduler = sch })
	bad := sigSpec("a", "h", okCounter(&runs), func(s *Spec) { s.Act.Cron = "bad" })
	if err := r.Apply(bad); err == nil {
		t.Fatal("expected cron error")
	}
	r.Remove("a")
	good := sigSpec("b", "h", okCounter(&runs), func(s *Spec) { s.Act.Cron = "0 * * * * *"; s.Act.TimeFrames = nil })
	if err := r.Apply(good); err != nil {
		t.Fatal(err)
	}
	r.Remove("b")
	sch.fire(len(sch.fns) - 1) // callback of a removed script is a no-op
	time.Sleep(20 * time.Millisecond)
	if runs.Load() != 0 {
		t.Fatal("removed script ran from cron")
	}
	noScheduler, _ := newRunner(t, nil)
	if err := noScheduler.Apply(good); err == nil {
		t.Fatal("cron without scheduler must be rejected")
	}
}

func TestHotUpdateKeepsWorkerAndSwitchesVersion(t *testing.T) {
	var v1, v2 atomic.Int32
	r, clk := newRunner(t, nil)
	_ = r.Apply(sigSpec("a", "h1", okCounter(&v1), nil))
	advance(r, clk, 1)
	waitFor(t, "v1", func() bool { return v1.Load() == 1 })
	e := r.entries["a"]
	_ = r.Apply(sigSpec("a", "h2", okCounter(&v2), nil))
	if r.entries["a"] != e {
		t.Fatal("hot update must not recreate the entry")
	}
	advance(r, clk, 1)
	waitFor(t, "v2", func() bool { return v2.Load() == 1 })
	if v1.Load() != 1 || r.Status()[0].Hash != "h2" {
		t.Fatal("old version still running")
	}
	// adding a script while another runs
	var other atomic.Int32
	_ = r.Apply(sigSpec("b", "h", okCounter(&other), nil))
	advance(r, clk, 1)
	waitFor(t, "b", func() bool { return other.Load() == 1 && v2.Load() == 2 })
}

func TestFailureReportAndRollbackHook(t *testing.T) {
	fr := &failRec{rolled: true}
	msgs := &msgRec{}
	var hook atomic.Int32
	boom := callFn(func(context.Context, script.CallInput) (*script.Result, error) {
		return nil, &script.ScriptError{Kind: "runtime", Message: "boom"}
	})
	r, clk := newRunner(t, func(o *Options) {
		o.Failures, o.Notify, o.OnRollback = fr, msgs.send, func() { hook.Add(1) }
	})
	var good atomic.Int32
	_ = r.Apply(sigSpec("bad", "h", boom, nil))
	_ = r.Apply(sigSpec("good", "h", okCounter(&good), nil))
	advance(r, clk, 1)
	waitFor(t, "failure", func() bool { return fr.nf() == 1 && hook.Load() == 1 })
	waitFor(t, "good ran", func() bool { return good.Load() == 1 })
	if len(msgs.list()) != 1 || msgs.list()[0].Level != "error" {
		t.Fatalf("msgs=%v", msgs.list())
	}
	st := r.Status()
	if st[0].ID != "bad" || st[0].Failures != 1 || st[0].LastOK || st[1].Failures != 0 {
		t.Fatalf("status=%+v", st)
	}
}

func TestPanicInScriptIsContained(t *testing.T) {
	fr := &failRec{}
	boom := callFn(func(context.Context, script.CallInput) (*script.Result, error) { panic("x") })
	var ok atomic.Int32
	r, clk := newRunner(t, func(o *Options) { o.Failures = fr })
	_ = r.Apply(sigSpec("p", "h", boom, nil))
	_ = r.Apply(sigSpec("q", "h", okCounter(&ok), nil))
	advance(r, clk, 1)
	waitFor(t, "failure", func() bool { return fr.nf() == 1 && ok.Load() == 1 })
}

func TestStatePersistsOnSuccessOnly(t *testing.T) {
	store := NewMemStateStore()
	n := 0
	prog := callFn(func(_ context.Context, in script.CallInput) (*script.Result, error) {
		n++
		in.State["count"] = float64(n)
		if n == 2 {
			return nil, &script.ScriptError{Kind: "runtime", Message: "late failure"}
		}
		return &script.Result{}, nil
	})
	r, clk := newRunner(t, func(o *Options) { o.State = store })
	_ = r.Apply(sigSpec("s", "h", prog, nil))
	advance(r, clk, 1)
	waitFor(t, "first", func() bool { return r.Status()[0].Runs == 1 })
	advance(r, clk, 1)
	waitFor(t, "second fails", func() bool { return r.Status()[0].Failures == 1 })
	if got := store.Load("s", "BTC/USDT|1h", 0)["count"]; got != float64(1) {
		t.Fatalf("failed call must not persist its state, got %v", got)
	}
	if store.Load("s", "BTC/USDT|1h", 7)["count"] != nil {
		t.Fatal("stateVersion change must discard state")
	}
}

func TestSyncAddsUpdatesRemoves(t *testing.T) {
	r, _ := newRunner(t, nil)
	var n atomic.Int32
	if errs := r.Sync([]Spec{sigSpec("a", "1", okCounter(&n), nil), sigSpec("b", "1", okCounter(&n), nil)}); len(errs) != 0 {
		t.Fatal(errs)
	}
	if errs := r.Sync([]Spec{sigSpec("b", "2", okCounter(&n), nil), sigSpec("c", "1", okCounter(&n), func(s *Spec) { s.Act.Pairs = nil })}); len(errs) != 1 {
		t.Fatalf("c has no trigger, errs=%v", errs)
	}
	st := r.Status()
	if len(st) != 1 || st[0].ID != "b" || st[0].Hash != "2" {
		t.Fatalf("status=%+v", st)
	}
}

func TestStopLeavesNoGoroutines(t *testing.T) {
	base := runtime.NumGoroutine()
	gate := make(chan struct{})
	blocked := callFn(func(ctx context.Context, _ script.CallInput) (*script.Result, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-gate:
			return &script.Result{}, nil
		}
	})
	clk := &clock{}
	clk.ms.Store(100 * hour)
	r, err := New(Options{Clock: clk.now, TickInterval: 5 * time.Millisecond, DelayMS: 3000, Reader: &fakeReader{}})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b", "c"} {
		_ = r.Apply(sigSpec(id, "h", blocked, nil))
	}
	clk.ms.Add(hour + 3500)
	waitFor(t, "running", func() bool {
		n := 0
		for _, s := range r.Status() {
			if s.LastRunMS == 0 {
				n++
			}
		}
		return n == 3
	})
	time.Sleep(20 * time.Millisecond)
	done := make(chan struct{})
	go func() { r.Stop(); r.Stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Stop did not return")
	}
	if err := r.Apply(sigSpec("late", "h", blocked, nil)); err == nil {
		t.Fatal("Apply after Stop must fail")
	}
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > base+1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > base+1 {
		t.Fatalf("goroutine leak: base=%d now=%d", base, n)
	}
}

func TestQueueOverflowDropsInsteadOfBlocking(t *testing.T) {
	gate := make(chan struct{})
	prog := callFn(func(ctx context.Context, _ script.CallInput) (*script.Result, error) {
		<-gate
		return &script.Result{}, nil
	})
	r, clk := newRunner(t, func(o *Options) { o.QueueSize = 1 })
	_ = r.Apply(sigSpec("a", "h", prog, func(s *Spec) { s.Act.Pairs = []string{"A", "B", "C", "D"} }))
	advance(r, clk, 1)
	waitFor(t, "dropped", func() bool { return r.Status()[0].Dropped >= 2 })
	close(gate)
}

func TestActivationStoreRoundTrip(t *testing.T) {
	path := t.TempDir() + "/sub/act.json"
	s, err := OpenActivationStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Put("a", Activation{Pairs: []string{"BTC/USDT"}, Confirmed: true}); err != nil {
		t.Fatal(err)
	}
	s2, err := OpenActivationStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if a, ok := s2.Get("a"); !ok || !a.Confirmed || a.Pairs[0] != "BTC/USDT" {
		t.Fatalf("a=%+v ok=%v", a, ok)
	}
	_ = s2.Remove("a")
	s3, _ := OpenActivationStore(path)
	if len(s3.All()) != 0 {
		t.Fatal("remove not persisted")
	}
}

func TestFileStateStore(t *testing.T) {
	s := NewFileStateStore(t.TempDir())
	if err := s.Save("x/y", "k", "h1", 1, map[string]any{"n": 1.0}); err != nil {
		t.Fatal(err)
	}
	if s.Load("x/y", "k", 1)["n"] != 1.0 || len(s.Load("x/y", "k", 2)) != 0 || len(s.Load("x/y", "other", 1)) != 0 {
		t.Fatal("state round trip")
	}
	_ = s.Delete("x/y")
	if len(s.Load("x/y", "k", 1)) != 0 {
		t.Fatal("delete")
	}
}

type errReader struct{}

func (errReader) ClosedBars(context.Context, string, string, int64, int) ([]map[string]any, error) {
	return nil, errors.New("db down")
}

func TestReaderInfrastructureErrorIsNotAScriptFailure(t *testing.T) {
	fr := &failRec{}
	var runs atomic.Int32
	r, clk := newRunner(t, func(o *Options) { o.Reader = errReader{}; o.Failures = fr })
	_ = r.Apply(sigSpec("a", "h", okCounter(&runs), nil))
	advance(r, clk, 1)
	waitFor(t, "skipped", func() bool { return r.Status()[0].Skipped == 1 })
	if fr.nf() != 0 || runs.Load() != 0 {
		t.Fatal("storage errors must not roll a script back")
	}
}

// Every executed trigger reports, successful or not, so the host can keep a run record.
func TestOnRunReportsEveryExecutedTrigger(t *testing.T) {
	var mu sync.Mutex
	var got []RunReport
	r, clk := newRunner(t, func(o *Options) { o.OnRun = func(rep RunReport) { mu.Lock(); got = append(got, rep); mu.Unlock() } })
	var calls atomic.Int32
	prog := callFn(func(context.Context, script.CallInput) (*script.Result, error) {
		if calls.Add(1) == 2 {
			return nil, &script.ScriptError{Kind: "runtime", Message: "boom"}
		}
		return &script.Result{Logs: []script.LogLine{{Level: "info", Text: "hi"}}}, nil
	})
	if err := r.Apply(sigSpec("a", "h1", prog, nil)); err != nil {
		t.Fatal(err)
	}
	reports := func() int { mu.Lock(); defer mu.Unlock(); return len(got) }
	for i := 1; i <= 2; i++ {
		advance(r, clk, 1)
		waitFor(t, "report", func() bool { return reports() == i })
	}
	mu.Lock()
	defer mu.Unlock()
	if got[0].Name != "a" || got[0].Hash != "h1" || got[0].Err != nil || got[0].Result == nil || got[0].TimeMS != 101*hour+3500 {
		t.Fatalf("first = %+v", got[0])
	}
	if got[1].Err == nil || got[1].Result != nil {
		t.Fatalf("second = %+v", got[1])
	}
}
