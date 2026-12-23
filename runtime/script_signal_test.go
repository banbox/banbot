package runtime

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ctl "github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/script"
	scriptsignal "github.com/banbox/banbot/script/signal"
	"github.com/banbox/banexg"
)

const sigHour = int64(3600_000)

type sigRows struct{}

func (sigRows) ClosedBars(_ context.Context, _, _ string, open int64, limit int) ([]map[string]any, error) {
	rows := make([]map[string]any, limit)
	for i := range rows {
		rows[i] = map[string]any{"time": open - int64(limit-1-i)*sigHour, "open": 1.0, "high": 1.0, "low": 1.0, "close": 1.0, "volume": 1.0}
	}
	return rows, nil
}

type sigEnv struct {
	t     *testing.T
	dir   string
	store script.Store
	reg   *script.Registry
	clock atomic.Int64
	mu    sync.Mutex
	msgs  []map[string]interface{}
	sig   *ScriptSignal
	svc   *ctl.RemoteCommandService
	deps  *biz.RuntimeDeps
	wire  func() // extends deps before the runner starts
}

func newSigEnv(t *testing.T) *sigEnv {
	e := &sigEnv{t: t, dir: t.TempDir()}
	e.store = script.NewFileStore(e.dir + "/store")
	e.clock.Store(1_700_000_000_000 - 1_700_000_000_000%sigHour + 10_000)
	e.start()
	return e
}

func (e *sigEnv) start() {
	e.reg = script.NewRegistry(e.store, script.RegistryOptions{MaxFailures: 2})
	e.deps = &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithEnv(core.EnvDryRun))},

		Trading:  biz.NewTradingState(),
		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"acc": {}}), DefaultAccount: "acc",
	}
	if e.wire != nil {
		e.wire()
	}
	sig, err := newScriptSignal(e.deps, ScriptSignalOptions{
		Registry: e.reg, Store: e.store, Dir: e.dir + "/sig",
		Send: func(m map[string]interface{}) { e.mu.Lock(); e.msgs = append(e.msgs, m); e.mu.Unlock() },
		Runner: scriptsignal.Options{TickInterval: 5 * time.Millisecond, NotifyInterval: time.Millisecond,
			DataRetry: time.Millisecond, DataWait: 20 * time.Millisecond},
	}, scriptSignalParts{clock: e.clock.Load, reader: sigRows{}, newData: func() script.DataReader { return nil }})
	if err != nil {
		e.t.Fatal(err)
	}
	e.sig = sig
	e.svc = ctl.NewRemoteCommandService(e.deps)
}

// put stores a version and returns its compiled program hash (what the
// runner and the notifications show).
func (e *sigEnv) put(src string) string {
	if _, _, err := e.store.Put("sig", src, "", "test"); err != nil {
		e.t.Fatal(err)
	}
	p, err := script.Compile("sig", src, "")
	if err != nil {
		e.t.Fatal(err)
	}
	return p.Hash
}

func (e *sigEnv) run(action string, sc ctl.RemoteScript) error {
	_, err := e.svc.Run(ctl.RemoteCommand{Source: ctl.RemoteSourceWeb, Actor: "agent", Account: "acc", Action: action, Script: &sc})
	if err != nil {
		return err
	}
	return nil
}

func (e *sigEnv) bar() {
	e.clock.Add(sigHour)
	// after the grace delay, bar boundary passed
}

func (e *sigEnv) texts() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []string
	for _, m := range e.msgs {
		out = append(out, fmt.Sprint(m["text"]))
	}
	return out
}

func (e *sigEnv) waitText(substr string) {
	e.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for _, x := range e.texts() {
			if strings.Contains(x, substr) {
				return
			}
		}
		e.bar()
		time.Sleep(15 * time.Millisecond)
	}
	e.t.Fatalf("no message containing %q, got %v", substr, e.texts())
}

func (e *sigEnv) waitHash(want string) {
	e.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if st := e.sig.runner.Status(); len(st) == 1 && st[0].Hash == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	e.t.Fatalf("runner never reached hash %s: %+v", want, e.sig.runner.Status())
}

// waitText2 waits for substr in a message after the first skip ones.
func (e *sigEnv) waitText2(skip int, substr string) {
	e.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if texts := e.texts(); len(texts) > skip {
			for _, x := range texts[skip:] {
				if strings.Contains(x, substr) {
					return
				}
			}
		}
		e.bar()
		time.Sleep(15 * time.Millisecond)
	}
	e.t.Fatalf("no new message containing %q, got %v", substr, e.texts())
}

const sigSrcA = `const meta={name:'sig',slot:'signal',version:1,capabilities:['notify']};
function onBar(ctx){ ctx.notify('info','alpha '+ctx.symbol+' '+ctx.tf); }`
const sigSrcB = `const meta={name:'sig',slot:'signal',version:2,capabilities:['notify']};
function onBar(ctx){ ctx.notify('info','beta '+ctx.symbol); }`
const sigSrcBad = `const meta={name:'sig',slot:'signal',version:3,capabilities:['notify']};
function onBar(ctx){ throw new Error('boom'); }`

func activateReq(hash string) ctl.RemoteScript {
	return ctl.RemoteScript{ID: "sig", Hash: hash, Pairs: []string{"BTC/USDT"}, TimeFrames: []string{"1h"}}
}

func TestScriptSignalLifecycle(t *testing.T) {
	e := newSigEnv(t)
	defer func() { e.sig.Stop() }()
	hashA := e.put(sigSrcA)
	if err := e.run(ctl.RemoteActionScriptActivate, activateReq(hashA)); err != nil {
		t.Fatal(err)
	}
	e.waitText("alpha BTC/USDT 1h")
	e.mu.Lock()
	m := e.msgs[0]
	e.mu.Unlock()
	if m["type"] != "script_notify" || m["script"] != "sig" || m["hash"] != hashA[:8] || m["account"] != "acc" {
		t.Fatalf("message=%v", m)
	}

	// hot update to B while running: no stop, same entry, new behaviour
	hashB := e.put(sigSrcB)
	time.Sleep(110 * time.Millisecond) // per-script control gap
	if err := e.run(ctl.RemoteActionScriptActivate, activateReq(hashB)); err != nil {
		t.Fatal(err)
	}
	e.waitHash(hashB)
	e.waitText("beta BTC/USDT")

	// rollback goes back to A
	time.Sleep(110 * time.Millisecond) // per-script control gap
	if err := e.run(ctl.RemoteActionScriptRollback, ctl.RemoteScript{ID: "sig"}); err != nil {
		t.Fatal(err)
	}
	e.waitHash(hashA)

	// Telegram path: list + disable (audited remote command)
	items := e.sig.ListScripts("acc")
	if len(items) != 1 || items[0].ID != "sig" || items[0].Hash != hashA {
		t.Fatalf("items=%+v", items)
	}
	time.Sleep(110 * time.Millisecond)
	if err := e.sig.DisableScript("acc", "sig", "telegram:1"); err != nil {
		t.Fatal(err)
	}
	if len(e.sig.runner.Status()) != 0 || e.reg.Get("sig") != nil || len(e.sig.acts.All()) != 0 {
		t.Fatal("disable must stop the script everywhere")
	}
	if err := e.sig.DisableScript("acc", "sig", "telegram:1"); err == nil {
		t.Fatal("disabling twice must report that the script is not enabled")
	}
}

func TestScriptSignalAutoRollbackFollowsRegistry(t *testing.T) {
	e := newSigEnv(t)
	defer func() { e.sig.Stop() }()
	hashA := e.put(sigSrcA)
	if err := e.run(ctl.RemoteActionScriptActivate, activateReq(hashA)); err != nil {
		t.Fatal(err)
	}
	e.waitText("alpha")
	hashBad := e.put(sigSrcBad)
	time.Sleep(110 * time.Millisecond)
	if err := e.run(ctl.RemoteActionScriptActivate, activateReq(hashBad)); err != nil {
		t.Fatal(err)
	}
	// MaxFailures=2 consecutive failures -> registry rolls back -> runner follows
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if st := e.sig.runner.Status(); len(st) == 1 && st[0].Hash == hashA && e.reg.Version("sig") == 1 {
			break
		}
		e.bar()
		time.Sleep(15 * time.Millisecond)
	}
	st := e.sig.runner.Status()
	if len(st) != 1 || st[0].Hash != hashA {
		t.Fatalf("runner did not follow the auto rollback: %+v", st)
	}
	found := false
	for _, x := range e.texts() {
		found = found || strings.Contains(x, "script failed")
	}
	if !found {
		t.Fatalf("failure must be reported to the user: %v", e.texts())
	}
}

func TestScriptSignalRestoresAfterRestart(t *testing.T) {
	e := newSigEnv(t)
	hashA := e.put(sigSrcA)
	if err := e.run(ctl.RemoteActionScriptActivate, activateReq(hashA)); err != nil {
		t.Fatal(err)
	}
	e.sig.Stop()
	e.start() // new registry, new runner, same directories
	defer func() { e.sig.Stop() }()
	e.waitHash(hashA)
	e.waitText("alpha")
}

func TestScriptSignalRejectsBadActivations(t *testing.T) {
	e := newSigEnv(t)
	defer func() { e.sig.Stop() }()
	hashA := e.put(sigSrcA)
	research := `const meta={name:'sig',slot:'research'}; function run(ctx){ return {}; }`
	hashR := e.put(research)
	req := activateReq(hashA)
	req.Capabilities = []script.Capability{script.CapNotify, script.CapTrade}
	req.Carrier, req.MaxCost = "s", 5
	if err := e.run(ctl.RemoteActionScriptActivate, req); err == nil {
		t.Fatal("a capability that meta does not declare must be rejected")
	}
	time.Sleep(110 * time.Millisecond)
	if err := e.run(ctl.RemoteActionScriptActivate, activateReq(hashR)); err == nil {
		t.Fatal("a non-signal script must be rejected")
	}
	time.Sleep(110 * time.Millisecond)
	bad := activateReq(hashA)
	bad.TimeFrames = []string{"7x"}
	if err := e.run(ctl.RemoteActionScriptActivate, bad); err == nil {
		t.Fatal("invalid timeframe must be rejected")
	}
	if len(e.sig.runner.Status()) != 0 || e.reg.Get("sig") != nil || len(e.sig.acts.All()) != 0 {
		t.Fatal("a rejected activation must leave nothing behind")
	}
}

func TestScriptSignalStopLeavesNoGoroutines(t *testing.T) {
	base := runtime.NumGoroutine()
	e := newSigEnv(t)
	hashA := e.put(sigSrcA)
	if err := e.run(ctl.RemoteActionScriptActivate, activateReq(hashA)); err != nil {
		t.Fatal(err)
	}
	e.waitText("alpha")
	e.sig.Stop()
	e.sig.Stop()
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > base+2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > base+2 {
		t.Fatalf("goroutine leak: base=%d now=%d", base, n)
	}
}

type fakeLocal struct {
	rows  []map[string]any
	err   error
	calls atomic.Int32
}

func (f *fakeLocal) Series(context.Context, script.SeriesReq) (*script.SeriesResult, error) {
	f.calls.Add(1)
	if f.err != nil {
		return nil, f.err
	}
	return &script.SeriesResult{Rows: f.rows}, nil
}
func (f *fakeLocal) Symbols(context.Context, script.SymbolsReq) ([]script.SymbolInfo, error) {
	return nil, nil
}
func (f *fakeLocal) RankByVolume(context.Context, script.RankReq) ([]script.RankRow, error) {
	return nil, nil
}

func TestScriptBarReaderLocalFirstThenRestOncePerBar(t *testing.T) {
	const open = int64(1_700_000_000_000 - 1_700_000_000_000%3600_000)
	local := &fakeLocal{err: &script.ScriptError{Kind: "data_missing"}}
	var restCalls atomic.Int32
	rest := func(_ context.Context, pair, tf string, start, end int64) ([]*banexg.Kline, error) {
		restCalls.Add(1)
		return []*banexg.Kline{{Time: open - 3600_000, Close: 1}, {Time: open, Close: 2}}, nil
	}
	now := time.Unix(1000, 0)
	r := newScriptBarReader(func() script.DataReader { return local }, rest)
	r.now = func() time.Time { return now }
	r.fetchAfter = 5 * time.Second

	if _, err := r.ClosedBars(context.Background(), "BTC/USDT", "1h", open, 2); err == nil {
		t.Fatal("expected not ready")
	}
	if restCalls.Load() != 0 {
		t.Fatal("must wait for the spider before using REST")
	}
	now = now.Add(6 * time.Second)
	rows, err := r.ClosedBars(context.Background(), "BTC/USDT", "1h", open, 2)
	if err != nil || len(rows) != 2 || rows[1]["close"] != 2.0 || rows[1]["time"] != open {
		t.Fatalf("rows=%v err=%v", rows, err)
	}
	if _, err = r.ClosedBars(context.Background(), "BTC/USDT", "1h", open, 2); err == nil {
		t.Fatal("REST must be attempted once per bar")
	}
	if restCalls.Load() != 1 {
		t.Fatalf("rest calls=%d", restCalls.Load())
	}

	// local data present: no REST at all, and bookkeeping is cleared
	local.err, local.rows = nil, []map[string]any{{"time": open, "close": 3.0}}
	rows, err = r.ClosedBars(context.Background(), "ETH/USDT", "1h", open, 1)
	if err != nil || rows[0]["close"] != 3.0 || restCalls.Load() != 1 {
		t.Fatalf("rows=%v err=%v rest=%d", rows, err, restCalls.Load())
	}
	// stale local data (older bar) is not "ready"
	local.rows = []map[string]any{{"time": open - 3600_000, "close": 3.0}}
	if _, err = r.ClosedBars(context.Background(), "SOL/USDT", "1h", open, 1); err == nil {
		t.Fatal("older bar must not satisfy the trigger")
	}
}
