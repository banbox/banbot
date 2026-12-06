package scriptmcp

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/mcp"
)

const (
	alertSrc = `const meta = {name: 'alert', slot: 'signal', capabilities: ['notify'], params: {below: 1}};
function onBar(ctx) { if (ctx.bar && ctx.bar.close < ctx.params.below) ctx.notify('info', 'low ' + ctx.symbol); }`
	researchSrc = `const meta = {name: 'plain', slot: 'research'};
function run(ctx) { return {columns: ['a'], rows: [[1], [2]]}; }`
	strategySrc = `const meta = {name: 'strat', slot: 'strategy', capabilities: ['trade'], timeframes: ['1h']};
function onBar(ctx) {}`
)

type testEnv struct {
	env *Env
	reg *mcp.Registry
}

func newTestEnv(t *testing.T, mutate func(*Env)) *testEnv {
	t.Helper()
	b := NewBackend(script.NewFileStore(t.TempDir()), nil)
	env := &Env{Kind: "dev", Store: b, Registry: b, DryRunEnv: true, Audit: func(context.Context, AuditEvent) {}}
	if mutate != nil {
		mutate(env)
	}
	reg := mcp.NewRegistry("test", "UTC")
	Register(reg, func() *Env { return env })
	t.Cleanup(func() { SetTaskSubmitter(nil) })
	return &testEnv{env, reg}
}

func (te *testEnv) call(level mcp.Level, tool string, args any) mcp.Result {
	raw, _ := json.Marshal(args)
	return te.reg.Call(context.Background(), level, tool, raw)
}

func (te *testEnv) ok(t *testing.T, level mcp.Level, tool string, args any) map[string]any {
	t.Helper()
	res := te.call(level, tool, args)
	if res.Error != nil {
		t.Fatalf("%s: %+v", tool, res.Error)
	}
	return toMap(res.Data)
}

func (te *testEnv) fail(t *testing.T, level mcp.Level, tool string, args any, code string) *mcp.ToolError {
	t.Helper()
	res := te.call(level, tool, args)
	if res.Error == nil || res.Error.Code != code {
		t.Fatalf("%s: want %s, got %+v", tool, code, res.Error)
	}
	return res.Error
}

func put(t *testing.T, te *testEnv, name, src, key string) map[string]any {
	t.Helper()
	return te.ok(t, mcp.Edit, "put_script", map[string]any{"name": name, "source": src, "idempotency_key": key})
}

func TestLevelsAndRegistration(t *testing.T) {
	te := newTestEnv(t, nil)
	wantLevel := map[string]mcp.Level{"script_run": mcp.Run, "put_script": mcp.Edit, "activate_script": mcp.Edit,
		"rollback_script": mcp.Edit, "disable_script": mcp.Edit}
	for _, tool := range ToolNames {
		want, ok := wantLevel[tool]
		if !ok {
			want = mcp.Read
		}
		if !IsReadTool(tool) != (want != mcp.Read) {
			t.Errorf("%s: read-only whitelist disagrees with level", tool)
		}
		if slices.ContainsFunc(te.reg.List(want-1+boolInt(want == mcp.Read)), func(x mcp.Tool) bool { return x.Name == tool }) && want != mcp.Read {
			t.Errorf("%s visible below its level", tool)
		}
		if !slices.ContainsFunc(te.reg.List(want), func(x mcp.Tool) bool { return x.Name == tool && x.Level == want }) {
			t.Errorf("%s not registered at level %d", tool, want)
		}
	}
	// Unauthorized levels get a structured forbidden, never a result.
	te.fail(t, mcp.Read, "script_run", map[string]any{"source": researchSrc}, mcp.CodeForbidden)
	te.fail(t, mcp.Run, "put_script", map[string]any{"name": "x", "source": researchSrc, "idempotency_key": "k"}, mcp.CodeForbidden)
	for _, tool := range []string{"activate_script", "rollback_script", "disable_script"} {
		te.fail(t, mcp.Run, tool, map[string]any{"name": "x", "idempotency_key": "k"}, mcp.CodeForbidden)
	}
}

func boolInt(b bool) mcp.Level {
	if b {
		return 1
	}
	return 0
}

func TestUnavailableWithoutEnv(t *testing.T) {
	reg := mcp.NewRegistry("t", "UTC")
	Register(reg, func() *Env { return nil })
	res := reg.Call(context.Background(), mcp.Edit, "list_scripts", nil)
	if res.Error == nil || res.Error.Code != mcp.CodeUnavailable {
		t.Fatalf("got %+v", res.Error)
	}
	// The reference does not need storage.
	if res := reg.Call(context.Background(), mcp.Read, "script_api_ref", nil); res.Error != nil {
		t.Fatalf("api_ref: %+v", res.Error)
	}
}

func TestAPIRefFollowsSpecs(t *testing.T) {
	te := newTestEnv(t, nil)
	out := te.ok(t, mcp.Read, "script_api_ref", map[string]any{})
	slots := out["slots"].([]any)
	specs := script.Specs()
	if len(slots) != len(specs) {
		t.Fatalf("slots %d specs %d", len(slots), len(specs))
	}
	common, _ := out["ctx_common"].(string)
	if common == "" {
		t.Fatal("common ctx documentation was not hoisted")
	}
	for i, s := range specs {
		got := slots[i].(map[string]any)
		if got["slot"] != string(s.Slot) || got["entry"] != s.Entry {
			t.Errorf("slot %d: %v", i, got)
		}
		if common+got["input"].(string) != s.InputDoc {
			t.Errorf("%s input does not round trip", s.Slot)
		}
		for _, c := range s.Allowed {
			if capabilityDocs[c] == "" {
				t.Errorf("capability %s lacks documentation", c)
			}
		}
	}
	one := te.ok(t, mcp.Read, "script_api_ref", map[string]any{"slot": "filter"})
	if _, hoisted := one["ctx_common"]; hoisted || len(one["slots"].([]any)) != 1 || one["examples"] == nil {
		t.Errorf("single slot ref: %v", one)
	}
	te.fail(t, mcp.Read, "script_api_ref", map[string]any{"slot": "nope"}, mcp.CodeInvalidArgument)
}

func TestExamplesCompile(t *testing.T) {
	seen := map[script.Slot]bool{}
	for _, ex := range Examples {
		p, err := script.Compile(ex.Name, ex.Source, ex.Slot)
		if err != nil {
			t.Fatalf("example %s: %v", ex.Name, err)
		}
		if se := checkCapabilities(realEngine{}, p); se != nil {
			t.Errorf("example %s: %v", ex.Name, se)
		}
		seen[ex.Slot] = true
	}
	if len(seen) < 4 {
		t.Errorf("examples cover only %d slots", len(seen))
	}
}

func TestValidate(t *testing.T) {
	te := newTestEnv(t, nil)
	ok := te.ok(t, mcp.Read, "script_validate", map[string]any{"source": alertSrc})
	if ok["ok"] != true || ok["slot"] != "signal" || ok["hash"] == "" {
		t.Fatalf("%v", ok)
	}
	bad := te.ok(t, mcp.Read, "script_validate", map[string]any{"source": "const meta = {name:'x', slot:'research'};\nfunction run(ctx) { return ; }}"})
	if bad["ok"] != false || bad["suggestion"] == "" || toMap(bad["error"])["kind"] == nil {
		t.Fatalf("%v", bad)
	}
	over := te.ok(t, mcp.Read, "script_validate", map[string]any{"source": "const meta = {name:'x', slot:'research', capabilities:['trade']};\nfunction run(ctx) {}"})
	if over["ok"] != false || toMap(over["error"])["kind"] != "capability" {
		t.Fatalf("capability above the slot ceiling must fail: %v", over)
	}
	te.fail(t, mcp.Read, "script_validate", map[string]any{"source": " "}, mcp.CodeInvalidArgument)
}

func TestRunDryRunCapturesEffects(t *testing.T) {
	te := newTestEnv(t, nil)
	out := te.ok(t, mcp.Run, "script_run", map[string]any{"source": alertSrc,
		"input": map[string]any{"symbol": "BTC/USDT", "bar": map[string]any{"close": 0.5}}})
	if out["ok"] != true || out["dry_run"] != true {
		t.Fatalf("%v", out)
	}
	if n, _ := out["notices"].([]any); len(n) != 1 {
		t.Fatalf("notice was not captured: %v", out["notices"])
	}
	if !strings.Contains(out["summary"].(string), "nothing sent") {
		t.Errorf("summary %v", out["summary"])
	}
	// Stored scripts run by name and are pinned by hash.
	v := put(t, te, "alert", alertSrc, "k1")
	byName := te.ok(t, mcp.Run, "script_run", map[string]any{"name": "alert"})
	if byName["hash"] != v["hash"] || byName["version"].(float64) != 1 {
		t.Fatalf("%v", byName)
	}
	te.fail(t, mcp.Run, "script_run", map[string]any{"name": "alert", "hash": "deadbeef"}, mcp.CodeConflict)
	te.fail(t, mcp.Run, "script_run", map[string]any{"name": "missing"}, mcp.CodeNotFound)
	te.fail(t, mcp.Run, "script_run", map[string]any{}, mcp.CodeInvalidArgument)
	te.fail(t, mcp.Run, "script_run", map[string]any{"source": researchSrc, "idempotency_key": "has space"}, mcp.CodeInvalidArgument)
}

func TestRunFailuresCarryHints(t *testing.T) {
	te := newTestEnv(t, nil)
	syn := te.ok(t, mcp.Run, "script_run", map[string]any{"source": "const meta = {name:'x', slot:'research'};\nfunction run(ctx) { return ; }}"})
	if syn["ok"] != false || syn["stage"] != "compile" || syn["suggestion"] == "" || toMap(syn["retry"])["tool"] != "script_run" {
		t.Fatalf("%v", syn)
	}
	bad := te.ok(t, mcp.Run, "script_run", map[string]any{"source": "const meta = {name:'x', slot:'research'};\nfunction run(ctx) { return 5; }"})
	if bad["ok"] != false || toMap(bad["error"])["kind"] != "output" || bad["suggestion"] == "" {
		t.Fatalf("output contract violation: %v", bad)
	}
	// Failed runs are logged for get_script_runs.
	runs := te.ok2(t, mcp.Read, "get_script_runs", map[string]any{"status": "failed"})
	if len(runs) == 0 {
		t.Error("failed run was not recorded")
	}
}

func (te *testEnv) ok2(t *testing.T, level mcp.Level, tool string, args any) []any {
	t.Helper()
	res := te.call(level, tool, args)
	if res.Error != nil {
		t.Fatalf("%s: %+v", tool, res.Error)
	}
	raw, _ := json.Marshal(res.Data)
	var out []any
	_ = json.Unmarshal(raw, &out)
	return out
}

type slowEngine struct {
	Engine
	err    error
	output any
}

func (s slowEngine) Call(ctx context.Context, p *script.Program, in script.CallInput, dry bool) (*script.Result, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &script.Result{Output: s.output, Hash: p.Hash, DryRun: true, Duration: time.Millisecond}, nil
}

func TestRunLimitConvertsToTask(t *testing.T) {
	te := newTestEnv(t, func(e *Env) {
		e.Engine = slowEngine{Engine: realEngine{}, err: &script.ScriptError{Kind: "timeout", Message: "budget exceeded"}}
	})
	// Without a submitter the limit is reported as unavailable with the details.
	te.env.Engine = slowEngine{Engine: realEngine{}, err: &script.ScriptError{Kind: "timeout", Message: "budget exceeded"}}
	e := te.fail(t, mcp.Run, "script_run", map[string]any{"source": researchSrc}, mcp.CodeUnavailable)
	if details, _ := e.Details.(map[string]any); details["limit"] == nil {
		t.Errorf("missing limit details: %+v", e)
	}
	var got RunRequest
	SetTaskSubmitter(func(_ context.Context, req RunRequest) (string, error) { got = req; return "42", nil })
	res := te.call(mcp.Run, "script_run", map[string]any{"source": researchSrc})
	out := toMap(res.Data)
	if res.Error != nil || out["task_id"] != "42" || toMap(out["limit"])["kind"] != "timeout" || out["ok"] != false {
		t.Fatalf("%+v %v", res.Error, out)
	}
	if res.Source.TaskID == nil || *res.Source.TaskID != 42 {
		t.Errorf("source task id: %v", res.Source.TaskID)
	}
	if got.Source != researchSrc || got.Hash == "" || got.IdempotencyKey == "" || got.AsOfMS == 0 || got.Slot != "research" {
		t.Errorf("task request is not self-contained: %+v", got)
	}
	// A timeout of a production-budget slot is a plain failure, never a task.
	te.env.Engine = slowEngine{Engine: realEngine{}, err: &script.ScriptError{Kind: "timeout", Message: "slow"}}
	slow := te.ok(t, mcp.Run, "script_run", map[string]any{"source": alertSrc})
	if slow["ok"] != false || slow["task_id"] != nil {
		t.Errorf("signal timeout must not become a task: %v", slow)
	}
}

func TestRunOversizedResultAndAsync(t *testing.T) {
	big := strings.Repeat("x", MaxResultBytes+10)
	te := newTestEnv(t, func(e *Env) { e.Engine = slowEngine{Engine: realEngine{}, output: map[string]any{"notes": big}} })
	te.fail(t, mcp.Run, "script_run", map[string]any{"source": researchSrc}, mcp.CodeUnavailable)
	SetTaskSubmitter(func(context.Context, RunRequest) (string, error) { return "7", nil })
	out := te.ok(t, mcp.Run, "script_run", map[string]any{"source": researchSrc})
	if out["task_id"] != "7" || toMap(out["limit"])["kind"] != "result_size" {
		t.Fatalf("%v", out)
	}
	async := te.ok(t, mcp.Run, "script_run", map[string]any{"source": researchSrc, "async": true})
	if async["task_id"] != "7" || async["ok"] != true || async["limit"] != nil {
		t.Fatalf("%v", async)
	}
	SetTaskSubmitter(func(context.Context, RunRequest) (string, error) { return "", errors.New("boom") })
	te.fail(t, mcp.Run, "script_run", map[string]any{"source": researchSrc, "async": true}, mcp.CodeUnavailable)
}

func TestPutIdempotencyAndValidation(t *testing.T) {
	te := newTestEnv(t, nil)
	a := put(t, te, "alert", alertSrc, "k1")
	if a["version"].(float64) != 1 || a["created"] != true {
		t.Fatalf("%v", a)
	}
	if again := put(t, te, "alert", alertSrc, "k1"); again["version"] != a["version"] || again["hash"] != a["hash"] {
		t.Fatalf("replay differs: %v", again)
	}
	te.fail(t, mcp.Edit, "put_script", map[string]any{"name": "alert", "source": researchSrc, "idempotency_key": "k1"}, mcp.CodeConflict)
	same := put(t, te, "alert", alertSrc, "k2")
	if same["created"] != false || same["version"].(float64) != 1 {
		t.Fatalf("identical source must not append: %v", same)
	}
	v2 := put(t, te, "alert", strings.Replace(alertSrc, "below: 1", "below: 2", 1), "k3")
	if v2["version"].(float64) != 2 {
		t.Fatalf("%v", v2)
	}
	for name, args := range map[string]map[string]any{
		"bad name":    {"name": "Bad Name", "source": alertSrc, "idempotency_key": "k"},
		"no key":      {"name": "ok", "source": alertSrc},
		"huge":        {"name": "ok", "source": strings.Repeat("//", MaxSourceBytes), "idempotency_key": "k"},
		"long note":   {"name": "ok", "source": alertSrc, "note": strings.Repeat("n", 501), "idempotency_key": "k"},
		"blank space": {"name": "ok", "source": alertSrc, "idempotency_key": "a b"},
	} {
		res := te.call(mcp.Edit, "put_script", args)
		if name == "huge" {
			if toMap(res.Data)["ok"] != false {
				t.Errorf("%s: oversized source must fail: %v", name, res.Data)
			}
			continue
		}
		if res.Error == nil || res.Error.Code != mcp.CodeInvalidArgument {
			t.Errorf("%s: %+v", name, res.Error)
		}
	}
	// A compile failure reports a hint and frees the key for the corrected source.
	broken := te.ok(t, mcp.Edit, "put_script", map[string]any{"name": "fix", "source": "const meta = {", "idempotency_key": "kf"})
	if broken["ok"] != false || broken["suggestion"] == "" {
		t.Fatalf("%v", broken)
	}
	if fixed := put(t, te, "fix", researchSrc, "kf"); fixed["version"].(float64) != 1 {
		t.Fatalf("%v", fixed)
	}
	if h := te.ok2(t, mcp.Read, "get_script_history", map[string]any{"name": "alert"}); len(h) != 2 {
		t.Fatalf("history %v", h)
	}
}

func TestReadTools(t *testing.T) {
	te := newTestEnv(t, nil)
	for i, n := range []string{"b-two", "a-one", "c-three"} {
		put(t, te, n, strings.Replace(researchSrc, "plain", n, 1), "k"+n)
		_ = i
	}
	res := te.call(mcp.Read, "list_scripts", map[string]any{"limit": 2})
	if items := toMapSlice(res.Data); len(items) != 2 || items[0]["name"] != "a-one" || res.Source.NextCursor != "b-two" {
		t.Fatalf("%v cursor %v", res.Data, res.Source.NextCursor)
	}
	if items := te.ok2(t, mcp.Read, "list_scripts", map[string]any{"cursor": "b-two"}); len(items) != 1 {
		t.Fatalf("%v", items)
	}
	if items := te.ok2(t, mcp.Read, "list_scripts", map[string]any{"query": "three"}); len(items) != 1 {
		t.Fatalf("%v", items)
	}
	got := te.ok(t, mcp.Read, "get_script", map[string]any{"name": "a-one"})
	if !strings.Contains(got["source"].(string), "a-one") || got["version"].(float64) != 1 {
		t.Fatalf("%v", got)
	}
	te.fail(t, mcp.Read, "get_script", map[string]any{"name": "zzz"}, mcp.CodeNotFound)
	te.fail(t, mcp.Read, "get_script_history", map[string]any{"name": "zzz"}, mcp.CodeNotFound)
	te.fail(t, mcp.Read, "get_script_runs", map[string]any{"status": "weird"}, mcp.CodeInvalidArgument)
}

func toMapSlice(v any) []map[string]any {
	raw, _ := json.Marshal(v)
	var out []map[string]any
	_ = json.Unmarshal(raw, &out)
	return out
}

func TestRunLogPaging(t *testing.T) {
	te := newTestEnv(t, nil)
	for range 5 {
		te.ok(t, mcp.Run, "script_run", map[string]any{"source": researchSrc})
	}
	res := te.call(mcp.Read, "get_script_runs", map[string]any{"limit": 2})
	page := toMapSlice(res.Data)
	if len(page) != 2 || page[0]["id"].(float64) != 5 || res.Source.NextCursor != int64(4) {
		t.Fatalf("%v cursor %v (%T)", page, res.Source.NextCursor, res.Source.NextCursor)
	}
	rest := te.ok2(t, mcp.Read, "get_script_runs", map[string]any{"before": 4})
	if len(rest) != 3 {
		t.Fatalf("%v", rest)
	}
	if none := te.ok2(t, mcp.Read, "get_script_runs", map[string]any{"name": "other"}); len(none) != 0 {
		t.Fatalf("%v", none)
	}
}

func TestDefinedEntriesReportsActualStrategyCallbacks(t *testing.T) {
	src := `const meta = {name:"e1", version:1, slot:"strategy", timeframes:["1h"], warmup:10, capabilities:["data.read"]};
function onData(ctx) {}
function onOrder(ctx) {}`
	p, err := script.Compile("e1", src, "")
	if err != nil {
		t.Fatal(err)
	}
	if got := primaryEntry(p, "onBar"); got != "onData" {
		t.Fatalf("primary entry of an onData strategy must be onData, got %q", got)
	}
	if got := definedEntries(p, "onBar"); len(got) != 2 || got[0] != "onData" || got[1] != "onOrder" {
		t.Fatalf("defined entries: %v", got)
	}
}
