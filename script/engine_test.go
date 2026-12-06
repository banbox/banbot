package script

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func mustCompile(t testing.TB, src string) *Program {
	t.Helper()
	p, err := Compile("t", src, "")
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	return p
}

func asScriptErr(t testing.TB, err error) *ScriptError {
	t.Helper()
	var se *ScriptError
	if !errors.As(err, &se) {
		t.Fatalf("want ScriptError, got %T %v", err, err)
	}
	return se
}

type fakeData struct{ rows []map[string]any }

func (f fakeData) Series(ctx context.Context, r SeriesReq) (*SeriesResult, error) {
	if r.Symbol == "MISSING" {
		return nil, DataMissing(r.Symbol, r.TimeFrame, r.StartMS, r.EndMS)
	}
	if r.EndMS > r.AsOfMS && r.AsOfMS > 0 {
		return nil, fmt.Errorf("PIT violated: end=%d asof=%d", r.EndMS, r.AsOfMS)
	}
	return &SeriesResult{Rows: f.rows}, nil
}
func (f fakeData) Symbols(ctx context.Context, r SymbolsReq) ([]SymbolInfo, error) {
	return []SymbolInfo{{Exchange: "binance", Symbol: "BTC/USDT"}}, nil
}
func (f fakeData) RankByVolume(ctx context.Context, r RankReq) ([]RankRow, error) {
	return []RankRow{{Symbol: "BTC/USDT", Value: 9, Rank: 1}}, nil
}

type rec struct {
	mu      sync.Mutex
	notices []Notice
	intents []Intent
	ui      []UICmd
	kv      map[string]any
}

func (r *rec) Notify(ctx context.Context, n Notice) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.notices = append(r.notices, n)
	return nil
}
func (r *rec) Submit(ctx context.Context, name, hash string, in Intent) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.intents = append(r.intents, in)
	return nil
}
func (r *rec) Push(ctx context.Context, c UICmd) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ui = append(r.ui, c)
	return nil
}
func (r *rec) Get(ctx context.Context, k string) (any, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.kv[k]
	return v, ok, nil
}
func (r *rec) Set(ctx context.Context, k string, v any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.kv == nil {
		r.kv = map[string]any{}
	}
	r.kv[k] = v
	return nil
}
func (r *rec) Delete(ctx context.Context, k string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.kv, k)
	return nil
}

func providers(r *rec) Providers {
	return Providers{Data: fakeData{rows: []map[string]any{{"close": 1.5, "x": nil}, {"close": 2.5, "x": "a"}}},
		Notify: r, Intents: r, UI: r, KV: r}
}

const researchSrc = `
const meta = {name:'r1', slot:'research', capabilities:['data.read'], params:{n:2}};
function run(ctx){
  const r = ctx.data.series({symbol:'BTC/USDT', tf:'1h', end: ctx.asof + 999999});
  const rows = r.rows.map(x => [x.close, x.x === null]);
  return {columns:['close','isnull'], rows, notes:'n=' + ctx.params.n};
}`

func TestResearchBasic(t *testing.T) {
	p := mustCompile(t, researchSrc)
	res, err := p.Call(context.Background(), CallInput{Slot: SlotResearch, AsOfMS: 1000,
		Providers: providers(&rec{}), Granted: []Capability{CapDataRead}, Params: map[string]any{"n": 5}}, true)
	if err != nil {
		t.Fatal(err)
	}
	out := res.Output.(map[string]any)
	if out["notes"].([]any)[0] != "n=5" {
		t.Fatalf("params override: %v", out["notes"])
	}
	rows := out["rows"].([]any)
	if len(rows) != 2 || rows[0].([]any)[1] != true || rows[1].([]any)[1] != false {
		t.Fatalf("NULL semantics lost: %v", rows)
	}
	if res.Hash != p.Hash || !res.DryRun {
		t.Fatal("hash/dryrun")
	}
}

func TestCapabilityNotGranted(t *testing.T) {
	p := mustCompile(t, researchSrc)
	// host grants nothing
	_, err := p.Call(context.Background(), CallInput{AsOfMS: 1000, Providers: providers(&rec{})}, true)
	se := asScriptErr(t, err)
	if se.Kind != "capability" || !strings.Contains(se.Message, "capability not granted: data.read") || se.Hint == "" || se.Line == 0 {
		t.Fatalf("%+v", se)
	}
	// declared in meta but undeclared: notify not in meta
	p2 := mustCompile(t, `const meta={name:'x',slot:'signal',capabilities:['data.read']};
function onBar(ctx){ ctx.notify('info','hi'); }`)
	_, err = p2.Call(context.Background(), CallInput{Granted: []Capability{CapNotify, CapDataRead}, Providers: providers(&rec{})}, true)
	se = asScriptErr(t, err)
	if se.Kind != "capability" || !strings.Contains(se.Hint, "meta.capabilities") {
		t.Fatalf("%+v", se)
	}
	// trade property access on ungranted module object
	p3 := mustCompile(t, `const meta={name:'x',slot:'research'};
function run(ctx){ return ctx.kv.get('a'); }`)
	_, err = p3.Call(context.Background(), CallInput{Granted: []Capability{CapKV}}, true)
	if se = asScriptErr(t, err); se.Kind != "capability" {
		t.Fatalf("%+v", se)
	}
}

func TestSlotCeilingAtCompile(t *testing.T) {
	_, err := Compile("t", `const meta={name:'x',slot:'research',capabilities:['trade']}; function run(ctx){}`, "")
	se := asScriptErr(t, err)
	if se.Kind != "capability" || se.Hint == "" {
		t.Fatalf("%+v", se)
	}
	_, err = Compile("t", `const meta={name:'x',slot:'portfolio',capabilities:['notify']}; function build(ctx){}`, "")
	if asScriptErr(t, err).Kind != "capability" {
		t.Fatal("portfolio must not allow notify")
	}
}

func TestMetaErrors(t *testing.T) {
	cases := []struct {
		name, src, kind, contains string
		hint                      Slot
	}{
		{"syntax", "function run(ctx { }", "syntax", "", ""},
		{"nometa", "function run(ctx){}", "meta", "missing", ""},
		{"badname", `const meta={name:'Bad Name',slot:'research'}; function run(){}`, "meta", "invalid meta.name", ""},
		{"noslot", `const meta={name:'a'}; function run(){}`, "meta", "slot is required", ""},
		{"unknownslot", `const meta={name:'a',slot:'zzz'}; function run(){}`, "meta", "unknown meta.slot", ""},
		{"unknownfield", `const meta={name:'a',slot:'research',foo:1}; function run(){}`, "meta", "unknown field", ""},
		{"noentry", `const meta={name:'a',slot:'research'}; function other(){}`, "meta", "missing entry function run", ""},
		{"strategyboth", `const meta={name:'a',slot:'strategy'}; function onBar(){} function onData(){}`, "meta", "both", ""},
		{"strategynone", `const meta={name:'a',slot:'strategy'}; function onOrder(){}`, "meta", "needs onBar", ""},
		{"hintmismatch", `const meta={name:'a',slot:'research'}; function run(){}`, "meta", "does not match", SlotFilter},
		{"badcap", `const meta={name:'a',slot:'research',capabilities:['root']}; function run(){}`, "capability", "unknown capability", ""},
		{"toploop", `const meta={name:'a',slot:'research'}; while(true){} function run(){}`, "timeout", "top level", ""},
		{"topctx", `const meta={name:'a',slot:'research'}; ctx.data; function run(){}`, "runtime", "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Compile("t", c.src, c.hint)
			se := asScriptErr(t, err)
			if se.Kind != c.kind || !strings.Contains(se.Message, c.contains) {
				t.Fatalf("got %+v", se)
			}
			if se.Hint == "" {
				t.Fatal("hint must be actionable")
			}
		})
	}
	_, err := Compile("t", "function run(ctx {\n}", "")
	if se := asScriptErr(t, err); se.Line != 1 || se.Col == 0 {
		t.Fatalf("syntax position %+v", se)
	}
}

func TestMetaParse(t *testing.T) {
	p := mustCompile(t, `
const meta = {name:'ma-cross_1', version:3, slot:'strategy', capabilities:['trade','data.read'], timeframes:['1h','4h'],
  warmup:50, params:{fast:5, nested:{a:[1,2]}}, subs:[{pair:'ETH/USDT', tf:'1h', warmup:10}]};
const onBar = (ctx) => {};
function onOrder(ctx){}`)
	m := p.Meta
	if m.Name != "ma-cross_1" || m.Version != 3 || m.Warmup != 50 || len(m.Subs) != 1 || m.Subs[0].Pair != "ETH/USDT" ||
		len(m.TimeFrames) != 2 || m.Params["fast"].(float64) != 5 {
		t.Fatalf("%+v", m)
	}
	if len(p.Hash) != 64 {
		t.Fatal("hash")
	}
	p2 := mustCompile(t, strings.ReplaceAll(`
const meta = {name:'ma-cross_1', version:3, slot:'strategy', capabilities:['trade','data.read'], timeframes:['1h','4h'],
  warmup:50, params:{fast:5, nested:{a:[1,2]}}, subs:[{pair:'ETH/USDT', tf:'1h', warmup:10}]};
const onBar = (ctx) => {};
function onOrder(ctx){}`, "\n", "\r\n"))
	if p.Hash != p2.Hash {
		t.Fatal("hash must ignore CRLF")
	}
	// onOrder absent entry is a no-op
	p3 := mustCompile(t, `const meta={name:'a',slot:'strategy'}; function onBar(ctx){}`)
	if _, err := p3.Call(context.Background(), CallInput{Entry: "onOrder"}, true); err != nil {
		t.Fatal(err)
	}
}

func TestTimeout(t *testing.T) {
	p := mustCompile(t, `const meta={name:'a',slot:'research'}; function run(ctx){ while(true){} }`)
	st := time.Now()
	_, err := p.Call(context.Background(), CallInput{Timeout: 50 * time.Millisecond}, true)
	se := asScriptErr(t, err)
	if se.Kind != "timeout" || time.Since(st) > 2*time.Second {
		t.Fatalf("%+v %v", se, time.Since(st))
	}
	// the program stays usable afterwards
	p2 := mustCompile(t, `const meta={name:'a',slot:'research'}; let n=0; function run(ctx){ if(ctx.params.loop) while(true){} return {notes:'ok'}; }`)
	_, _ = p2.Call(context.Background(), CallInput{Timeout: 30 * time.Millisecond, Params: map[string]any{"loop": true}}, true)
	if _, err := p2.Call(context.Background(), CallInput{}, true); err != nil {
		t.Fatal(err)
	}
}

func TestRuntimeErrorAndPanic(t *testing.T) {
	p := mustCompile(t, `const meta={name:'a',slot:'research'};
function run(ctx){
  if (ctx.params.p === 'throw') throw new Error('boom');
  if (ctx.params.p === 'null') return ctx.nothing.x;
  if (ctx.params.p === 'rec') { const f = (n) => f(n+1) + 1; return f(0); }
  if (ctx.params.p === 'eval') return eval('1+1');
  if (ctx.params.p === 'fn') return new Function('return 1')();
  if (ctx.params.p === 'fnctor') return (function(){}).constructor('return 1')();
  return {};
}`)
	for _, c := range []struct{ p, kind, msg string }{
		{"throw", "runtime", "boom"}, {"null", "runtime", ""}, {"rec", "limit", "stack"},
		{"eval", "runtime", "disabled"}, {"fn", "runtime", "disabled"}, {"fnctor", "runtime", "disabled"},
	} {
		_, err := p.Call(context.Background(), CallInput{Params: map[string]any{"p": c.p}}, true)
		se := asScriptErr(t, err)
		if se.Kind != c.kind || !strings.Contains(se.Message, c.msg) {
			t.Fatalf("%s: %+v", c.p, se)
		}
		if c.p == "throw" && se.Line != 3 {
			t.Fatalf("line: %+v", se)
		}
	}
	// host panic is recovered
	pp := mustCompile(t, `const meta={name:'a',slot:'research',capabilities:['data.read']}; function run(ctx){ return ctx.data.symbols({}); }`)
	_, err := pp.Call(context.Background(), CallInput{Granted: []Capability{CapDataRead}, Providers: Providers{Data: panicData{}}}, true)
	if se := asScriptErr(t, err); se.Kind != "runtime" {
		t.Fatalf("%+v", se)
	}
	// still works afterwards
	if _, err := pp.Call(context.Background(), CallInput{Granted: []Capability{CapDataRead}, Providers: providers(&rec{})}, true); err != nil {
		t.Fatal(err)
	}
}

type panicData struct{ fakeData }

func (panicData) Symbols(context.Context, SymbolsReq) ([]SymbolInfo, error) { panic("host bug") }

func TestDataMissingPassthrough(t *testing.T) {
	p := mustCompile(t, `const meta={name:'a',slot:'research',capabilities:['data.read']};
function run(ctx){ return ctx.data.series({symbol:'MISSING', tf:'1h'}); }`)
	_, err := p.Call(context.Background(), CallInput{Granted: []Capability{CapDataRead}, Providers: providers(&rec{})}, true)
	if se := asScriptErr(t, err); se.Kind != "data_missing" || !se.Retry {
		t.Fatalf("%+v", se)
	}
}

func TestDeterminism(t *testing.T) {
	p := mustCompile(t, `const meta={name:'a',slot:'research'};
function run(ctx){ return {rows:[[Math.random(), Math.random(), Date.now(), new Date().getTime()]]}; }`)
	in := CallInput{Seed: 42, AsOfMS: 1700000000000, Backtest: true}
	r1, err := p.Call(context.Background(), in, true)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ { // different pooled runtime instances, same result
		r2, err := p.Call(context.Background(), in, true)
		if err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(r1.Output) != fmt.Sprint(r2.Output) {
			t.Fatalf("%v != %v", r1.Output, r2.Output)
		}
	}
	row := r1.Output.(map[string]any)["rows"].([]any)[0].([]any)
	if row[2].(int64) != 1700000000000 || row[3].(int64) != 1700000000000 {
		t.Fatalf("clock %v", row)
	}
	r3, _ := p.Call(context.Background(), CallInput{Seed: 43, AsOfMS: 1700000000000}, true)
	if fmt.Sprint(r3.Output) == fmt.Sprint(r1.Output) {
		t.Fatal("different seed should differ")
	}
}

const effectSrc = `const meta={name:'e',slot:'signal',capabilities:['notify','trade','ui','kv'].filter(x=>x!=='ui')};
function onBar(ctx){
  ctx.log('hello', {a:1});
  console.warn('w');
  ctx.kv.set('k', {v:1});
  ctx.notify('warn', 'msg', {x:1});
  ctx.enter({symbol:'BTC/USDT', side:'long', tag:'t', stopLossPct:0.02});
  ctx.exit({side:'long'});
  if (ctx.params.fail) throw new Error('late');
  return undefined;
}`

func TestDryRunVsDispatch(t *testing.T) {
	p := mustCompile(t, effectSrc)
	granted := []Capability{CapNotify, CapTrade, CapKV, CapDataRead}
	// dry run: nothing dispatched
	r := &rec{}
	res, err := p.Call(context.Background(), CallInput{Granted: granted, Providers: providers(r), Input: map[string]any{"symbol": "ETH/USDT"}}, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.notices)+len(r.intents)+len(r.kv) != 0 {
		t.Fatalf("dry run dispatched: %+v", r)
	}
	if len(res.Notices) != 1 || len(res.Intents) != 2 || len(res.Logs) != 2 {
		t.Fatalf("%+v", res)
	}
	if res.Intents[1].Symbol != "ETH/USDT" || res.Intents[0].Args["stopLossPct"].(float64) != 0.02 {
		t.Fatalf("%+v", res.Intents)
	}
	if res.Logs[0].Text != `hello {"a":1}` || res.Logs[1].Level != "warn" {
		t.Fatalf("%+v", res.Logs)
	}
	// real run: dispatched after success
	res, err = p.Call(context.Background(), CallInput{Granted: granted, Providers: providers(r)}, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.notices) != 1 || len(r.intents) != 2 || r.kv["k"] == nil {
		t.Fatalf("dispatch missing: %+v", r)
	}
	// failing script dispatches nothing
	r2 := &rec{}
	_, err = p.Call(context.Background(), CallInput{Granted: granted, Providers: providers(r2), Params: map[string]any{"fail": true}}, false)
	if asScriptErr(t, err).Kind != "runtime" {
		t.Fatal("want runtime error")
	}
	if len(r2.notices)+len(r2.intents)+len(r2.kv) != 0 {
		t.Fatalf("failed call dispatched: %+v", r2)
	}
	// provider missing on a real run -> capability error
	_, err = p.Call(context.Background(), CallInput{Granted: granted, Providers: Providers{}}, false)
	if asScriptErr(t, err).Kind != "capability" {
		t.Fatal("want capability error without sink")
	}
}

func TestEffectLimits(t *testing.T) {
	p := mustCompile(t, `const meta={name:'a',slot:'signal',capabilities:['notify']};
function onBar(ctx){ for (let i=0;i<150;i++) { try { ctx.notify('info','m'+i); } catch(e) {} } }`)
	_, err := p.Call(context.Background(), CallInput{Granted: []Capability{CapNotify}}, true)
	if se := asScriptErr(t, err); se.Kind != "limit" {
		t.Fatalf("limit must not be swallowable: %+v", se)
	}
	p2 := mustCompile(t, `const meta={name:'a',slot:'signal'};
function onBar(ctx){ for (let i=0;i<1000;i++) console.log('line ' + i); }`)
	res, err := p2.Call(context.Background(), CallInput{}, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Logs) > maxLogLines+1 || res.Logs[len(res.Logs)-1].Text != "...log truncated" {
		t.Fatalf("logs %d", len(res.Logs))
	}
	p3 := mustCompile(t, `const meta={name:'a',slot:'research'};
function run(ctx){ return {notes:'x'.repeat(2<<20)}; }`)
	_, err = p3.Call(context.Background(), CallInput{}, true)
	if se := asScriptErr(t, err); se.Kind != "limit" {
		t.Fatalf("%+v", se)
	}
}

func TestPureSlotsDropLogs(t *testing.T) {
	p := mustCompile(t, `const meta={name:'a',slot:'entry_filter'};
function allow(ctx){ console.log('x'); ctx.log('y'); return ctx.params.v === undefined; }`)
	res, err := p.Call(context.Background(), CallInput{}, true)
	if err != nil || len(res.Logs) != 0 || res.Output != true {
		t.Fatalf("%v %+v", err, res)
	}
	p = mustCompile(t, `const meta={name:'a',slot:'entry_filter'}; function allow(ctx){ return 1; }`)
	_, err = p.Call(context.Background(), CallInput{}, true)
	if asScriptErr(t, err).Kind != "output" {
		t.Fatal("want output error")
	}
}

func TestOutputNormalization(t *testing.T) {
	run := func(slot, src string) (*Result, error) {
		p := mustCompile(t, fmt.Sprintf(`const meta={name:'a',slot:'%s'}; %s`, slot, src))
		return p.Call(context.Background(), CallInput{}, true)
	}
	res, err := run("filter", `function filter(ctx){ return ['A','B']; }`)
	if err != nil || len(res.Output.([]ScoredSymbol)) != 2 {
		t.Fatalf("%v %+v", err, res)
	}
	res, _ = run("filter", `function filter(ctx){ return [{symbol:'A',score:1.5},{symbol:'B'}]; }`)
	o := res.Output.([]ScoredSymbol)
	if !o[0].Scored || o[0].Score != 1.5 || o[1].Scored {
		t.Fatalf("%+v", o)
	}
	for _, src := range []string{`function filter(){ return 'x'; }`, `function filter(){ return [1]; }`,
		`function filter(){ return [{symbol:'A',score:NaN}]; }`, `function filter(){ return [{score:1}]; }`} {
		if _, err := run("filter", src); asScriptErr(t, err).Kind != "output" {
			t.Fatal(src)
		}
	}
	res, err = run("portfolio", `function build(ctx){ return {weights:{A:0.5,B:0.5}}; }`)
	if err != nil || res.Output.(*PortfolioWeights).Weights["A"] != 0.5 {
		t.Fatalf("%v %+v", err, res)
	}
	for _, src := range []string{`function build(){ return {weights:{A:Infinity}}; }`, `function build(){ return {weights:{A:'x'}}; }`,
		`function build(){ return {}; }`, `function build(){}`} {
		if _, err := run("portfolio", src); asScriptErr(t, err).Kind != "output" {
			t.Fatal(src)
		}
	}
	res, err = run("research", `function run(){ return [{b:1,a:2}]; }`)
	if err != nil || fmt.Sprint(res.Output.(map[string]any)["columns"]) != "[a b]" {
		t.Fatalf("%v %+v", err, res)
	}
	if _, err = run("research", `function run(){ return {bogus:1}; }`); asScriptErr(t, err).Kind != "output" {
		t.Fatal("unknown field")
	}
	if _, err = run("research", `function run(){ return {notes:NaN, rows:[[NaN]]}; }`); err == nil {
		t.Fatal("NaN in output must fail")
	}
	if _, err = run("signal", `function onBar(){}`); err != nil {
		t.Fatal(err)
	}
}

func TestStatePersistsAndInputMaps(t *testing.T) {
	p := mustCompile(t, `const meta={name:'a',slot:'strategy'};
function onBar(ctx){ ctx.state.n = (ctx.state.n||0) + 1; ctx.state.last = ctx.bar.close; ctx.state.extra = ctx.bar.custom; ctx.state.obj = {z:[1,2]}; }`)
	st := map[string]any{}
	for i := 0; i < 3; i++ {
		_, err := p.Call(context.Background(), CallInput{State: st, Input: map[string]any{"bar": map[string]any{"close": 2.5, "custom": nil}}}, true)
		if err != nil {
			t.Fatal(err)
		}
	}
	if st["n"].(int64) != 3 || st["last"].(float64) != 2.5 || st["extra"] != nil {
		t.Fatalf("%v", st)
	}
	if _, ok := st["obj"].(map[string]any); !ok {
		t.Fatalf("state must hold plain Go values: %T", st["obj"])
	}
}

func TestPITClamp(t *testing.T) {
	p := mustCompile(t, researchSrc)
	_, err := p.Call(context.Background(), CallInput{AsOfMS: 1000, Granted: []Capability{CapDataRead}, Providers: providers(&rec{})}, true)
	if err != nil { // fake reader errors if end>asof; script asks for asof+999999
		t.Fatal(err)
	}
}

func TestConcurrentCalls(t *testing.T) {
	p := mustCompile(t, `const meta={name:'a',slot:'research'}; function run(ctx){ let s=0; for(let i=0;i<1000;i++) s+=i; return {notes: String(s + ctx.params.i)}; }`)
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, err := p.Call(context.Background(), CallInput{Params: map[string]any{"i": i}}, true)
			if err != nil {
				t.Error(err)
				return
			}
			if got := res.Output.(map[string]any)["notes"].([]any)[0]; got != fmt.Sprint(499500+i) {
				t.Errorf("got %v", got)
			}
		}(i)
	}
	wg.Wait()
}

func TestCtxStaleAndCancel(t *testing.T) {
	p := mustCompile(t, `const meta={name:'a',slot:'research'}; function run(ctx){ while(true){} }`)
	c, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(30 * time.Millisecond); cancel() }()
	_, err := p.Call(c, CallInput{Timeout: 5 * time.Second}, true)
	if se := asScriptErr(t, err); se.Message != "call canceled" {
		t.Fatalf("%+v", se)
	}
}

func TestKVOverlayAndDelete(t *testing.T) {
	p := mustCompile(t, `const meta={name:'a',slot:'research',capabilities:['kv']};
function run(ctx){ ctx.kv.set('a', 1); const x = ctx.kv.get('a'); ctx.kv.delete('b'); return {notes:String(x)+String(ctx.kv.get('b'))}; }`)
	r := &rec{kv: map[string]any{"b": 7.0}}
	res, err := p.Call(context.Background(), CallInput{Granted: []Capability{CapKV}, Providers: providers(r)}, false)
	if err != nil {
		t.Fatal(err)
	}
	if res.Output.(map[string]any)["notes"].([]any)[0] != "1undefined" {
		t.Fatalf("%v", res.Output)
	}
	if _, ok := r.kv["b"]; ok || r.kv["a"] == nil {
		t.Fatalf("%v", r.kv)
	}
}

func TestSpecs(t *testing.T) {
	if len(Specs()) != 7 {
		t.Fatal("7 slots")
	}
	for _, s := range Specs() {
		if s.Entry == "" || s.Timeout <= 0 || s.NormalizeOutput == nil || s.InputDoc == "" || s.OutputDoc == "" || len(s.Allowed) == 0 {
			t.Fatalf("incomplete %s", s.Slot)
		}
		if s.Pure && (s.allows(CapNotify) || s.allows(CapTrade) || s.allows(CapKV)) {
			t.Fatalf("pure slot %s too powerful", s.Slot)
		}
	}
	if _, ok := Spec("nope"); ok {
		t.Fatal("unknown slot")
	}
}

// Every OutputDoc example must compile and run (docs never drift from code).
func TestDocExamplesCompile(t *testing.T) {
	for _, s := range Specs() {
		i := strings.Index(s.OutputDoc, "const meta")
		if i < 0 {
			t.Fatalf("%s lacks example", s.Slot)
		}
		src := s.OutputDoc[i:]
		if _, err := Compile("ex", src, s.Slot); err != nil {
			t.Fatalf("%s example: %v\n%s", s.Slot, err, src)
		}
	}
}

func BenchmarkStrategyOnBar(b *testing.B) {
	p := mustCompile(b, `const meta={name:'a',slot:'strategy',capabilities:['trade']};
function onBar(ctx){ const s = ctx.state; s.n = (s.n||0)+1; if (ctx.bar.close > 1e12) ctx.enter({side:'long'}); }`)
	in := CallInput{State: map[string]any{}, Input: map[string]any{"bar": map[string]any{"close": 2.5, "volume": 10.0}},
		Granted: []Capability{CapTrade}}
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := p.Call(ctx, in, true); err != nil {
			b.Fatal(err)
		}
	}
}
