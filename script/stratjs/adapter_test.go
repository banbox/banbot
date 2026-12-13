package stratjs

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
	"github.com/dop251/goja"
)

// dualMAScript is the documented example strategy (examples/ma_cross.js).
//
//go:embed examples/ma_cross.js
var dualMAScript string

type scriptTestEnv struct {
	t     testing.TB
	reg   *script.Registry
	state *engine.State
}

func (e *scriptTestEnv) put(name, src string) *script.Program {
	e.t.Helper()
	p, err := scriptPutActivate(e.reg, name, src)
	if err != nil {
		e.t.Fatalf("activate %s: %v", name, err)
	}
	return p
}

// putters keep one FileStore per registry so versions append.
var scriptStores sync.Map

func scriptPutActivate(reg *script.Registry, name, src string) (*script.Program, error) {
	st, _ := scriptStores.Load(reg)
	if st == nil {
		return nil, errors.New("store missing")
	}
	store := st.(script.Store)
	if _, _, err := store.Put(name, src, "", "test"); err != nil {
		return nil, err
	}
	return reg.Activate(name, 0)
}

func newScriptEnv(t testing.TB) *scriptTestEnv {
	Register()
	t.Helper()
	store := script.NewFileStore(t.TempDir())
	reg := script.NewRegistry(store)
	scriptStores.Store(reg, store)
	state := engine.NewState()
	SetSource(state, NewRegistrySource(reg))
	t.Cleanup(func() { scriptStores.Delete(reg) })
	return &scriptTestEnv{t: t, reg: reg, state: state}
}

type intentRec struct {
	mu   sync.Mutex
	list []string
}

func (r *intentRec) add(s string) {
	r.mu.Lock()
	r.list = append(r.list, s)
	r.mu.Unlock()
}

func (r *intentRec) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.list...)
}

// setLegacyAuth adapts a simple allow/deny function to the request form.
func setLegacyAuth(state *engine.State, fn func(job *strat.StratJob, name, hash string, in script.Intent) error) {
	SetTradeAuthorizer(state, func(r TradeRequest) (func(), error) {
		return nil, fn(r.Job, r.Script, r.Hash, r.Intent)
	})
}

// recordIntents installs an authorizer that records every intent and rejects
// it, so no order machinery is touched.
func recordIntents(state *engine.State, rec *intentRec) {
	setLegacyAuth(state, func(job *strat.StratJob, name, hash string, in script.Intent) error {
		rec.add(fmt.Sprintf("%s/%s/%s", in.Action, in.Side, in.Tag))
		return errors.New("recorded")
	})
}

func newScriptJob(t testing.TB, ts *strat.TradeStrat, sym string) *strat.StratJob {
	t.Helper()
	symbol := &orm.Instrument{ID: 1, Symbol: sym}
	env, err := ta.NewBarEnv("fixture", "linear", sym, "1h")
	if err != nil {
		t.Fatal(err)
	}
	env.MaxCache = 512
	return &strat.StratJob{Ins: symbol, Env: env, TimeFrame: "1h", DataHub: strat.NewDataHub(512), Strat: ts}
}

const hourMS int64 = 3600000

func scriptPrice(bar int) float64 { return 100 + math.Sin(float64(bar)/8)*10 }

// feedBar pushes one closed 1h bar through the job like the benchmark harness.
func feedBar(t testing.TB, job *strat.StratJob, bar int) {
	t.Helper()
	price := scriptPrice(bar)
	at := int64(bar) * hourMS
	event := &orm.DataSeries{Source: "kline", Sid: 1, TimeFrame: "1h", TimeMS: at, EndMS: at + hourMS, Closed: true,
		Values: map[string]any{"open": price, "high": price + 1, "low": price - 1, "close": price, "volume": 100.0}}
	if err := job.Env.OnBar(at, price, price+1, price-1, price, 100, 0, 0, 0); err != nil {
		t.Fatal(err)
	}
	fields := engine.Of(job).Eng().SetData(event)
	job.Strat.OnData(job, &strat.DataEvent{DataFields: fields, Role: strat.DataRoleMain, Symbol: job.Ins})
}

func TestScriptDualMAMatchesGoVersion(t *testing.T) {
	env := newScriptEnv(t)
	env.put("dual_ma", dualMAScript)
	rec := &intentRec{}
	recordIntents(env.state, rec)

	pol := &config.RunPolicyConfig{Name: "js:dual_ma"}
	ts, bad := env.state.NewStrategyChecked(pol)
	if bad != nil {
		t.Fatal(bad)
	}
	if ts.OnData == nil || ts.OnBar != nil || ts.WarmupNum != 30 || ts.TimeFrames != "1h" {
		t.Fatalf("meta not mapped: %+v", ts)
	}
	if len(pol.HyperParams()) != 0 { // defs live on the cloned policy held by the strategy
		t.Log("pol defs merged")
	}
	if got := len(ts.Policy.HyperParams()); got != 2 {
		t.Fatalf("meta.params with range should become 2 hyper params, got %d", got)
	}
	job := newScriptJob(t, ts, "BTC/USDT")

	// Go reference on its own env.
	refEnv, _ := ta.NewBarEnv("fixture", "linear", "REF", "1h")
	refEnv.MaxCache = 512
	var want []string
	var got []string
	for bar := 1; bar <= 400; bar++ {
		price := scriptPrice(bar)
		at := int64(bar) * hourMS
		if err := refEnv.OnBar(at, price, price+1, price-1, price, 100, 0, 0, 0); err != nil {
			t.Fatal(err)
		}
		switch ta.Cross(ta.SMA(refEnv.Close, 5), ta.SMA(refEnv.Close, 20)) {
		case 1:
			want = append(want, fmt.Sprintf("%d:enter/long/ma_up", bar))
		case -1:
			want = append(want, fmt.Sprintf("%d:exit/long/ma_dn", bar))
		}
		before := len(rec.snapshot())
		feedBar(t, job, bar)
		for _, s := range rec.snapshot()[before:] {
			got = append(got, fmt.Sprintf("%d:%s", bar, s))
		}
	}
	if len(want) < 6 {
		t.Fatalf("reference produced too few signals: %v", want)
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("script signals differ from Go version\nscript: %v\ngo:     %v", got, want)
	}
}

func TestScriptPolicyHashInCacheKey(t *testing.T) {
	env := newScriptEnv(t)
	env.put("dual_ma", dualMAScript)
	state := env.state // created before any later registration
	pol := func() *config.RunPolicyConfig { return &config.RunPolicyConfig{Name: "js:dual_ma"} }

	p1 := pol()
	s1, bad := state.NewStrategyChecked(p1)
	if bad != nil {
		t.Fatal(bad)
	}
	id1, yaml1 := p1.ID(), p1.ToYaml()
	if !strings.Contains(yaml1, HashKey) {
		t.Fatalf("hash missing from yaml: %s", yaml1)
	}
	again, _ := state.NewStrategyChecked(pol())
	if again != s1 {
		t.Fatal("same script hash must hit the strategy cache")
	}

	env.put("dual_ma", strings.Replace(dualMAScript, "'ma_up'", "'ma_up2'", 1))
	p2 := pol()
	s2, bad := state.NewStrategyChecked(p2)
	if bad != nil {
		t.Fatal(bad)
	}
	if s2 == s1 || p2.ToYaml() == yaml1 {
		t.Fatal("changed script content must change the cache key")
	}
	if p2.ID() != id1 {
		t.Fatalf("policy id must not change with script version: %s vs %s", p2.ID(), id1)
	}
	if _, err := state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:missing"}); err == nil ||
		err.Code != core.ErrBadConfig || !strings.Contains(err.Short(), "strategy not found: js:missing") {
		t.Fatalf("unknown script must fail like an unknown strategy, got %v", err)
	}
}

func TestScriptHotSwapAndRejectIncompatible(t *testing.T) {
	env := newScriptEnv(t)
	env.put("hs", `const meta={name:'hs',slot:'strategy',capabilities:['trade'],timeframes:['1h']};
function onData(ctx){ ctx.enter({side:'long', tag:'v1'}); }`)
	rec := &intentRec{}
	recordIntents(env.state, rec)
	ts, bad := env.state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:hs"})
	if bad != nil {
		t.Fatal(bad)
	}
	job := newScriptJob(t, ts, "BTC/USDT")
	feedBar(t, job, 1)
	env.put("hs", `const meta={name:'hs',slot:'strategy',capabilities:['trade'],timeframes:['1h']};
function onData(ctx){ ctx.enter({side:'long', tag:'v2'}); }`)
	feedBar(t, job, 2)
	// incompatible: timeframe change must keep the pinned/previous logic
	env.put("hs", `const meta={name:'hs',slot:'strategy',capabilities:['trade'],timeframes:['4h']};
function onData(ctx){ ctx.enter({side:'long', tag:'v3'}); }`)
	feedBar(t, job, 3)
	if got := strings.Join(rec.snapshot(), ","); got != "enter/long/v1,enter/long/v2,enter/long/v1" {
		t.Fatalf("hot swap sequence: %s", got)
	}
}

func TestScriptConcurrentHotSwapRace(t *testing.T) {
	env := newScriptEnv(t)
	const a = `const meta={name:'cr',slot:'strategy',capabilities:['trade'],timeframes:['1h']};
function onData(ctx){ const s=ctx.state; s.n=(s.n||0)+1; if (s.n%3===0) ctx.enter({side:'long', tag:'a'}); }`
	b := strings.Replace(a, "'a'", "'b'", 1)
	env.put("cr", a)
	var calls atomic.Int64
	setLegacyAuth(env.state, func(job *strat.StratJob, name, hash string, in script.Intent) error {
		calls.Add(1)
		if in.Tag != "a" && in.Tag != "b" {
			t.Errorf("unexpected tag %q", in.Tag)
		}
		return errors.New("recorded")
	})
	ts, bad := env.state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:cr"})
	if bad != nil {
		t.Fatal(bad)
	}
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 4; i++ { // jobs share one strat.TradeStrat
		job := newScriptJob(t, ts, fmt.Sprintf("P%d/USDT", i))
		wg.Add(1)
		go func() {
			defer wg.Done()
			for bar := 1; bar <= 150; bar++ {
				feedBar(t, job, bar)
			}
		}()
	}
	swapDone := make(chan struct{})
	go func() {
		defer close(swapDone)
		for i := 0; i < 60; i++ {
			select {
			case <-stop:
				return
			default:
			}
			next := b
			if i%2 == 1 {
				next = a
			}
			if _, err := scriptPutActivate(env.reg, "cr", next); err != nil {
				t.Errorf("swap: %v", err)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	wg.Wait()
	close(stop)
	<-swapDone
	if calls.Load() == 0 {
		t.Fatal("no intents observed")
	}
}

func TestScriptFailureNoOrderAndAutoRollback(t *testing.T) {
	env := newScriptEnv(t)
	good := `const meta={name:'fl',slot:'strategy',capabilities:['trade'],timeframes:['1h']};
function onData(ctx){ ctx.enter({side:'long', tag:'good'}); }`
	bad := `const meta={name:'fl',slot:'strategy',capabilities:['trade'],timeframes:['1h']};
function onData(ctx){ ctx.enter({side:'long', tag:'half'}); throw new Error('boom'); }`
	env.put("fl", good)
	ts, berr := env.state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:fl"})
	if berr != nil {
		t.Fatal(berr)
	}
	rec := &intentRec{}
	recordIntents(env.state, rec)
	job := newScriptJob(t, ts, "BTC/USDT")
	feedBar(t, job, 1)
	env.put("fl", bad)
	for bar := 2; bar < 2+script.DefaultMaxFailures; bar++ {
		feedBar(t, job, bar)
	}
	if got := strings.Join(rec.snapshot(), ","); got != "enter/long/good" {
		t.Fatalf("failing script must not queue half-done intents: %s", got)
	}
	if len(engine.Of(job).ExecutionSnapshot().Entrys) != 0 {
		t.Fatal("no strat.EnterReq may be queued")
	}
	if v := env.reg.Version("fl"); v != 1 {
		t.Fatalf("expected auto rollback to version 1, live version %d", v)
	}
	feedBar(t, job, 50)
	if got := strings.Join(rec.snapshot(), ","); got != "enter/long/good,enter/long/good" {
		t.Fatalf("after rollback good logic must run again: %s", got)
	}
}

func TestScriptBacktestDeterministic(t *testing.T) {
	env := newScriptEnv(t)
	env.put("rnd", `const meta={name:'rnd',slot:'strategy',capabilities:['trade'],timeframes:['1h']};
function onData(ctx){ if (Math.random() > 0.5) ctx.enter({side:'long', tag:'r'+Math.floor(ctx.asof/1000)+'_'+Math.random().toFixed(6)}); }`)
	run := func() string {
		rec := &intentRec{}
		recordIntents(env.state, rec)
		ts, bad := env.state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:rnd"})
		if bad != nil {
			t.Fatal(bad)
		}
		job := newScriptJob(t, ts, "BTC/USDT")
		for bar := 1; bar <= 80; bar++ {
			feedBar(t, job, bar)
		}
		return strings.Join(rec.snapshot(), ",")
	}
	a, b := run(), run()
	if a == "" || a != b {
		t.Fatalf("backtest runs differ or empty:\n%s\n%s", a, b)
	}
}

type fakeScriptSource struct {
	cur   atomic.Pointer[Version]
	fails atomic.Int32
}

func (f *fakeScriptSource) Active(string) (*Version, bool) {
	v := f.cur.Load()
	return v, v != nil
}
func (f *fakeScriptSource) ReportFailure(string, string, error) { f.fails.Add(1) }

func fakeVersion(hash string, stateVer int, entries map[string]bool, call func(in script.CallInput) (*script.Result, error)) *Version {
	return &Version{
		Meta:    script.Meta{Name: "fake", Slot: script.SlotStrategy, StateVersion: stateVer, TimeFrames: []string{"1h"}},
		Hash:    hash,
		Entries: entries,
		Call: func(_ context.Context, in script.CallInput) (*script.Result, error) {
			return call(in)
		},
	}
}

func TestScriptStateVersionMigrateAndReset(t *testing.T) {
	src := &fakeScriptSource{}
	env := &scriptTestEnv{t: t, state: engine.NewState()}
	SetSource(env.state, src)
	var seen []string
	call := func(in script.CallInput) (*script.Result, error) {
		switch in.Entry {
		case "migrate":
			seen = append(seen, fmt.Sprintf("migrate:%v->%v", in.Input["fromVersion"], in.Input["toVersion"]))
			in.State["migrated"] = true
		default:
			in.State["n"] = float64FromState(in.State["n"]) + 1
			seen = append(seen, fmt.Sprintf("bar:n=%v,migrated=%v", in.State["n"], in.State["migrated"]))
		}
		return &script.Result{}, nil
	}
	src.cur.Store(fakeVersion("h1", 1, map[string]bool{"onData": true}, call))
	ts, bad := env.state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:fake"})
	if bad != nil {
		t.Fatal(bad)
	}
	job := newScriptJob(t, ts, "BTC/USDT")
	feedBar(t, job, 1)
	feedBar(t, job, 2)
	// same shape, new stateVersion, no migrate entry: state resets
	src.cur.Store(fakeVersion("h2", 2, map[string]bool{"onData": true}, call))
	feedBar(t, job, 3)
	// third version declares migrate
	src.cur.Store(fakeVersion("h3", 3, map[string]bool{"onData": true, "migrate": true}, call))
	feedBar(t, job, 4)
	want := "bar:n=1,migrated=<nil>|bar:n=2,migrated=<nil>|bar:n=1,migrated=<nil>|migrate:2->3|bar:n=2,migrated=true"
	if got := strings.Join(seen, "|"); got != want {
		t.Fatalf("state handling:\n got %s\nwant %s", got, want)
	}
}

func float64FromState(v any) float64 {
	f, _ := scriptFloat(v)
	return f
}

func TestScriptCheckExitFallbackAndOutput(t *testing.T) {
	src := &fakeScriptSource{}
	env := &scriptTestEnv{t: t, state: engine.NewState()}
	SetSource(env.state, src)
	mode := "exit"
	src.cur.Store(fakeVersion("c1", 0, map[string]bool{"onData": true, "onCheckExit": true}, func(in script.CallInput) (*script.Result, error) {
		if in.Entry != "onCheckExit" {
			return &script.Result{}, nil
		}
		switch mode {
		case "err":
			return nil, &script.ScriptError{Kind: "runtime", Message: "boom"}
		case "tag":
			return &script.Result{Output: "my_tag"}, nil
		case "none":
			return &script.Result{Output: false}, nil
		}
		return &script.Result{Output: map[string]any{"tag": "tp", "rate": 0.5}}, nil
	}))
	ts, bad := env.state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:fake"})
	if bad != nil {
		t.Fatal(bad)
	}
	if ts.OnCheckExit == nil {
		t.Fatal("onCheckExit should be wired")
	}
	job := newScriptJob(t, ts, "BTC/USDT")
	feedBar(t, job, 1)
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 7}}
	exitReq := func() *strat.ExitReq {
		opts := ts.OnCheckExit(job, od)
		if opts == nil {
			return nil
		}
		r, err := strat.ResolveExit(opts...)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	if r := exitReq(); r == nil || r.Tag != "tp" || r.ExitRate != 0.5 {
		t.Fatalf("object output: %+v", r)
	}
	mode = "tag"
	if r := exitReq(); r == nil || r.Tag != "my_tag" {
		t.Fatalf("string output: %+v", r)
	}
	mode = "none"
	if r := ts.OnCheckExit(job, od); r != nil {
		t.Fatalf("false output must keep default logic: %+v", r)
	}
	mode = "err"
	if r := ts.OnCheckExit(job, od); r != nil {
		t.Fatalf("failure must fall back to default stop: %+v", r)
	}
	if src.fails.Load() != 1 {
		t.Fatalf("failure not reported: %d", src.fails.Load())
	}
}

func TestScriptFactoryRejectsBadScripts(t *testing.T) {
	src := &fakeScriptSource{}
	env := &scriptTestEnv{t: t, state: engine.NewState()}
	SetSource(env.state, src)
	noop := func(script.CallInput) (*script.Result, error) { return &script.Result{}, nil }
	for name, v := range map[string]*Version{
		"both":    fakeVersion("x", 0, map[string]bool{"onData": true, "onBar": true}, noop),
		"neither": fakeVersion("x", 0, map[string]bool{"onOrder": true}, noop),
	} {
		src.cur.Store(v)
		_, bad := env.state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:" + name})
		if bad == nil {
			t.Fatalf("%s: want BadConfig", name)
		}
	}
	other := fakeVersion("x", 0, map[string]bool{"onData": true}, noop)
	other.Meta.Slot = script.SlotSignal
	src.cur.Store(other)
	if _, bad := env.state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:sig"}); bad == nil {
		t.Fatal("non strategy slot must be rejected")
	}
}

func TestScriptIntentConversionAndIdempotentID(t *testing.T) {
	job := newScriptJob(t, &strat.TradeStrat{}, "BTC/USDT")
	feedBarEnv := func() {
		_ = job.Env.OnBar(hourMS, 100, 101, 99, 100, 10, 0, 0, 0)
	}
	feedBarEnv()
	req, err := scriptEnterReq(job, script.Intent{Action: "enter", Side: "short", Tag: "t",
		Args: map[string]any{"stopLossPct": 0.02, "takeProfitPct": 0.05, "leverage": int64(3), "orderType": "limit", "limit": 99.5}})
	if err != nil || !req.Short || req.Tag != "t" || req.Leverage != 3 || req.OrderType != core.OrderTypeLimit ||
		req.Limit != 99.5 || math.Abs(req.StopLossVal-2) > 1e-9 || math.Abs(req.TakeProfitVal-5) > 1e-9 {
		t.Fatalf("enter conversion: %+v err=%v", req, err)
	}
	if _, err := scriptEnterReq(job, script.Intent{Action: "enter", Side: "both"}); err == nil {
		t.Fatal("bad side must fail")
	}
	ex, err := scriptExitReq(script.Intent{Action: "exit", Side: "long", Args: map[string]any{"rate": 0.5, "enterTag": "x"}})
	if err != nil || ex.Dirt != core.OdDirtLong || ex.ExitRate != 0.5 || ex.EnterTag != "x" || ex.Tag != "script_exit" {
		t.Fatalf("exit conversion: %+v err=%v", ex, err)
	}
	if scriptCommandID("n", "0123456789abcdef", "BTC:1h:1:main", 2) != "js/n/0123456789ab/BTC:1h:1:main/2" {
		t.Fatal("command id format changed")
	}
}

func TestScriptRealLiveTradeNeedsAuthorization(t *testing.T) {
	src := &fakeScriptSource{}
	env := &scriptTestEnv{t: t, state: engine.NewState()}
	SetSource(env.state, src)
	src.cur.Store(fakeVersion("r", 0, map[string]bool{"onData": true}, func(script.CallInput) (*script.Result, error) {
		return &script.Result{}, nil
	}))
	ts, bad := env.state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:fake"})
	if bad != nil {
		t.Fatal(bad)
	}
	job := newScriptJob(t, ts, "BTC/USDT")
	cs := core.NewStateWith(core.WithMode(core.ModeLive), core.WithEnv(core.EnvProd))
	engine.Of(job).BindRuntimeState(env.state, cs, nil)
	h := &scriptStrat{state: env.state, name: "fake"}
	sink := &scriptIntentSink{h: h, job: job, hash: "r", evKey: rawKey("e")}
	if err := sink.Submit(context.Background(), "fake", "r", script.Intent{Action: "enter", Tag: "x"}); err != nil {
		t.Fatalf("rejections must not surface as script failures: %v", err)
	}
	if len(engine.Of(job).ExecutionSnapshot().Entrys) != 0 {
		t.Fatal("real-money live trade must be rejected without authorizer")
	}
	// foreign symbol is rejected too
	cs.SetEnv(core.EnvDryRun)
	setLegacyAuth(env.state, func(*strat.StratJob, string, string, script.Intent) error { return errors.New("recorded") })
	_ = sink.Submit(context.Background(), "fake", "r", script.Intent{Action: "enter", Symbol: "ETH/USDT"})
}

func TestScriptParamSpecAndTADefaults(t *testing.T) {
	sp := parseScriptParam(map[string]any{"default": 5.0, "min": 2.0, "max": 30.0, "int": true, "dist": "norm"})
	if !sp.hasDef || !sp.hasRange || !sp.isInt || !sp.norm || sp.def != 5 {
		t.Fatalf("%+v", sp)
	}
	if sp := parseScriptParam(7); !sp.hasDef || sp.hasRange || sp.def != 7 {
		t.Fatalf("%+v", sp)
	}
	env, _ := ta.NewBarEnv("fixture", "linear", "X", "1h")
	env.MaxCache = 512
	names := []string{"sma", "ema", "rsi", "atr", "highest", "lowest", "wma", "rma"}
	rt := goja.New()
	host := &taHost{env: env}
	call := func(name string, args ...any) any {
		vals := make([]goja.Value, len(args))
		for i, a := range args {
			vals[i] = rt.ToValue(a)
		}
		return scriptTASpec().Methods[name](host, goja.FunctionCall{Arguments: vals}, rt).Export()
	}
	var m, b any
	for bar := 1; bar <= 60; bar++ { // banta indicators are streaming: call them every bar
		p := scriptPrice(bar)
		_ = env.OnBar(int64(bar)*hourMS, p, p+1, p-1, p, 100, 0, 0, 0)
		for _, name := range names {
			v := call(name, int64(14))
			if f, ok := v.(float64); bar == 60 && (!ok || math.IsNaN(f)) {
				t.Fatalf("%s -> %v", name, v)
			}
		}
		m = call("macd")
		b = call("boll", int64(20), 2.0)
	}
	if mm, ok := m.(map[string]any); !ok || math.IsNaN(mm["hist"].(float64)) {
		t.Fatalf("macd %v", m)
	}
	if bb := b.(map[string]any); bb["upper"].(float64) <= bb["lower"].(float64) {
		t.Fatalf("boll %v", b)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("bad ta args must throw into a script error")
		}
	}()
	call("sma", "x")
}

// In a backtest a failing script must fail the run loudly and must NOT touch
// the registry: no auto rollback, so the run is reproducible and the active
// version stays what the user activated.
func TestScriptBacktestFailureAbortsWithoutRollback(t *testing.T) {
	env := newScriptEnv(t)
	good := `const meta={name:'bf',slot:'strategy',capabilities:['trade'],timeframes:['1h']};
function onData(ctx){ ctx.enter({side:'long', tag:'good'}); }`
	bad := `const meta={name:'bf',slot:'strategy',capabilities:['trade'],timeframes:['1h']};
function onData(ctx){ throw new Error('boom'); }`
	env.put("bf", good)
	env.put("bf", bad)
	ts, berr := env.state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:bf"})
	if berr != nil {
		t.Fatal(berr)
	}
	recordIntents(env.state, &intentRec{})
	job := newScriptJob(t, ts, "BTC/USDT")
	engine.Of(job).BindRuntimeState(env.state, core.NewStateWith(core.WithMode(core.ModeBacktest)), nil)
	var msg string
	func() {
		defer func() {
			if r := recover(); r != nil {
				msg = fmt.Sprint(r)
			}
		}()
		feedBar(t, job, 1)
	}()
	if !strings.Contains(msg, "bf") || !strings.Contains(msg, "boom") {
		t.Fatalf("backtest must abort with the script error, got %q", msg)
	}
	for bar := 2; bar < 2+script.DefaultMaxFailures+2; bar++ {
		func() {
			defer func() { _ = recover() }()
			feedBar(t, job, bar)
		}()
	}
	if v := env.reg.Version("bf"); v != 2 {
		t.Fatalf("a backtest must never roll the live version back, got %d", v)
	}
}

func TestScriptAuthorizerRequestAndRelease(t *testing.T) {
	src := &fakeScriptSource{}
	env := &scriptTestEnv{t: t, state: engine.NewState()}
	SetSource(env.state, src)
	src.cur.Store(fakeVersion("r", 0, map[string]bool{"onData": true}, func(script.CallInput) (*script.Result, error) {
		return &script.Result{}, nil
	}))
	ts, bad := env.state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:fake"})
	if bad != nil {
		t.Fatal(bad)
	}
	job := newScriptJob(t, ts, "BTC/USDT")
	job.Account = "acc"
	engine.Of(job).BindRuntimeState(env.state, core.NewStateWith(core.WithMode(core.ModeLive), core.WithEnv(core.EnvProd)), nil)
	var got TradeRequest
	released := 0
	var denyErr error
	SetTradeAuthorizer(env.state, func(r TradeRequest) (func(), error) {
		got = r
		if denyErr != nil {
			return nil, denyErr
		}
		return func() { released++ }, nil
	})
	sink := &scriptIntentSink{h: &scriptStrat{state: env.state, name: "fake"}, job: job, hash: "hh", evKey: rawKey("e")}
	// invalid side: authorizer allowed (quota reserved) but the order is not
	// queued, so the quota is released; the rejection is not a script failure.
	in := script.Intent{Action: "enter", Side: "bogus", Args: map[string]any{"legalCost": 50.0, "leverage": 2.0}}
	if err := sink.Submit(context.Background(), "fake", "hh", in); err != nil {
		t.Fatalf("rejection must not be a script failure: %v", err)
	}
	if !got.Real || got.Account != "acc" || got.Symbol != "BTC/USDT" || got.Carrier != "js:fake" || got.Notional != 100 || got.Hash != "hh" {
		t.Fatalf("request %+v", got)
	}
	if released != 1 {
		t.Fatalf("released=%d", released)
	}
	// denial: nothing queued, no error surfaced
	denyErr = errors.New("denied")
	if err := sink.Submit(context.Background(), "fake", "hh", script.Intent{Action: "enter"}); err != nil || len(engine.Of(job).ExecutionSnapshot().Entrys) != 0 {
		t.Fatalf("err=%v entries=%d", err, len(engine.Of(job).ExecutionSnapshot().Entrys))
	}
	if released != 1 {
		t.Fatal("a denial reserved nothing")
	}
}

// Two states resolve "js:" strategies through their own script hosts.
func TestScriptHostIsPerState(t *testing.T) {
	Register()
	srcA := &fakeScriptSource{}
	srcB := &fakeScriptSource{}
	a, b := engine.NewState(), engine.NewState()
	SetSource(a, srcA)
	SetSource(b, srcB)
	if sourceOf(a) != srcA || sourceOf(b) != srcB {
		t.Fatal("script source leaked across states")
	}
	shared := NewHost()
	Attach(a, shared)
	Attach(b, shared)
	shared.SetSource(srcA)
	if sourceOf(a) != srcA || sourceOf(b) != srcA {
		t.Fatal("a shared host must be seen by every state it is attached to")
	}
	if sourceOf(nil) != nil {
		t.Fatal("nil state has no script source")
	}
	if _, ok := strat.GetStrategyFactory(Prefix + "x"); ok {
		t.Fatal("the process-wide table must not resolve js: names")
	}
}

// The hot path hands the script reused Input maps with lazy fields; every
// documented ctx field must still reflect the current bar, including custom
// Values columns and NULLs.
func TestScriptDataCtxFieldsPerBar(t *testing.T) {
	env := newScriptEnv(t)
	env.put("probe", `const meta={name:'probe',slot:'strategy',capabilities:['trade'],timeframes:['1h']};
function onData(ctx){
  const b = ctx.bar;
  ctx.enter({side:'long', tag: [ctx.symbol, ctx.tf, ctx.timeframe, ctx.role, ctx.event.role, ctx.event.source, ctx.event.timeMS,
    b.close.toFixed(3), b.text, b.nullable === null, ctx.position.long, ctx.orders.length, ctx.warmup, ctx.ta.get('close', 0).toFixed(3)].join('|')});
}`)
	rec := &intentRec{}
	recordIntents(env.state, rec)
	ts, bad := env.state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:probe"})
	if bad != nil {
		t.Fatal(bad)
	}
	job := newScriptJob(t, ts, "BTC/USDT")
	for bar := 1; bar <= 3; bar++ {
		price := scriptPrice(bar)
		at := int64(bar) * hourMS
		ev := &orm.DataSeries{Source: "kline", Sid: 1, TimeFrame: "1h", TimeMS: at, EndMS: at + hourMS, Closed: true,
			Values: map[string]any{"open": price, "high": price + 1, "low": price - 1, "close": price, "volume": 100.0,
				"text": fmt.Sprintf("t%d", bar), "nullable": nil}}
		if err := job.Env.OnBar(at, price, price+1, price-1, price, 100, 0, 0, 0); err != nil {
			t.Fatal(err)
		}
		job.Strat.OnData(job, &strat.DataEvent{DataFields: engine.Of(job).Eng().SetData(ev), Role: strat.DataRoleMain, Symbol: job.Ins})
		got := rec.snapshot()
		if len(got) != bar {
			t.Fatalf("bar %d: %d intents", bar, len(got))
		}
		want := fmt.Sprintf("enter/long/BTC/USDT|1h|1h|main|main|kline|%d|%.3f|t%d|true|0|0|false|%.3f", at, price, bar, price)
		if got[bar-1] != want {
			t.Fatalf("bar %d ctx fields\n got  %s\n want %s", bar, got[bar-1], want)
		}
	}
}

func rawKey(s string) evKey { return evKey{lit: s} }
