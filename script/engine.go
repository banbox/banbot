package script

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/dop251/goja"
	"github.com/dop251/goja/file"
	"github.com/dop251/goja/parser"
)

const (
	maxSourceBytes   = 256 << 10
	maxResultBytes   = 1 << 20
	maxEffects       = 100 // per kind: intents / notices / ui commands
	maxLogLines      = 200
	maxLogBytes      = 16 << 10
	maxLogLineBytes  = 2 << 10
	maxKVValueBytes  = 64 << 10
	maxRowsPerCall   = 500_000
	maxCallStack     = 1000
	topLevelBudget   = 200 * time.Millisecond
	maxPoolInstances = 8
)

// TopLevelBudget is the CPU time the top level of a script may use when it is loaded.
const TopLevelBudget = topLevelBudget

// topLevelWalls are the wall limits of the attempts to run a top level: a longer one only follows an attempt in which
// the thread got less than half the budget, so a script is not refused for the load of its host. topLevelClock is the
// CPU clock that tells (ok=false: none, and every timeout is the script's).
var (
	topLevelWalls = []time.Duration{topLevelBudget, time.Second, 2 * time.Second}
	topLevelClock = threadCPU
)

var nameRe = regexp.MustCompile(`^[a-z0-9_\-]{1,64}$`)

// programImpl is the immutable compiled state plus the runtime pool.
type programImpl struct {
	prog       *goja.Program
	spec       SlotSpec
	srcName    string
	entries    []string // entry names defined by the script
	capMask    capMask  // meta.capabilities as a bit set
	defEntry   string   // entry used when CallInput.Entry is empty
	params     map[string]any
	maxPool    int
	sem        chan struct{}
	idle       chan *instance
	scriptName string
}

// DataMissing builds the structured data_missing error for DataReader
// implementations (scripts see it unchanged).
func DataMissing(pair, tf string, startMS, endMS int64) *ScriptError {
	return &ScriptError{
		Kind:    "data_missing",
		Message: fmt.Sprintf("data missing: pair=%s tf=%s range=[%d,%d]", pair, tf, startMS, endMS),
		Hint:    "本地缺少该区间数据，脚本不会触发下载；请先另行发起数据下载任务，完成后重试",
		Retry:   true,
	}
}

func normalizeSource(src string) string {
	src = strings.ReplaceAll(src, "\r\n", "\n")
	lines := strings.Split(src, "\n")
	for i, l := range lines {
		lines[i] = strings.TrimRight(l, " \t")
	}
	return strings.TrimRight(strings.Join(lines, "\n"), "\n")
}

func findLine(src, pat string) int {
	re, err := regexp.Compile(pat)
	if err != nil {
		return 0
	}
	loc := re.FindStringIndex(src)
	if loc == nil {
		return 0
	}
	return strings.Count(src[:loc[0]], "\n") + 1
}

func metaErr(src, msg, hint string) *ScriptError {
	return &ScriptError{Kind: "meta", Message: msg, Hint: hint, Line: findLine(src, `\bmeta\b`)}
}

// HasEntry reports whether the script defines the named top-level entry
// function (optional strategy callbacks such as onCheckExit/migrate/onInfoBar).
func (p *Program) HasEntry(name string) bool {
	if p == nil || p.impl == nil {
		return false
	}
	for _, n := range p.impl.entries {
		if n == name {
			return true
		}
	}
	return false
}

// Compile parses, compiles and reads meta WITHOUT running any host code: the
// top level runs once in a bare runtime (no ctx, tiny time budget). Script top
// levels must only define `const meta` and functions; mutable globals are not
// supported, persist state in ctx.state.
func Compile(name, source string, slotHint Slot) (*Program, error) {
	if len(source) > maxSourceBytes {
		return nil, &ScriptError{Kind: "limit", Message: fmt.Sprintf("source too large: %d bytes (max %d)", len(source), maxSourceBytes),
			Hint: "拆分或精简脚本"}
	}
	srcName := name
	if srcName == "" {
		srcName = "script"
	}
	// slot is unknown until meta is read; the trailer probes all entry names of
	// every slot so a single compile suffices.
	trailer := buildTrailerAll()
	prog, err := goja.Compile(srcName, source+trailer, true)
	if err != nil {
		return nil, syntaxError(err, source)
	}
	impl := &programImpl{prog: prog, srcName: srcName, scriptName: name}
	inst, err := impl.newInstance()
	if err != nil {
		return nil, topLevelError(err, impl, source)
	}
	metaVal := inst.metaVal
	inst.metaVal = nil
	if metaVal == nil || goja.IsUndefined(metaVal) || goja.IsNull(metaVal) {
		return nil, metaErr(source, "missing top-level `const meta = {...}`",
			"在脚本顶层添加 const meta = {name:'my_script', slot:'research', capabilities:['data.read']};")
	}
	raw := metaVal.Export()
	if _, ok := raw.(map[string]any); !ok {
		return nil, metaErr(source, "meta must be an object literal", "写成 const meta = {name:'x', slot:'research'};")
	}
	js, err := json.Marshal(raw)
	if err != nil {
		return nil, metaErr(source, "meta is not JSON-serializable: "+err.Error(), "meta 只能包含字符串、数字、布尔、数组和普通对象")
	}
	var meta Meta
	dec := json.NewDecoder(bytes.NewReader(js))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&meta); err != nil {
		return nil, metaErr(source, "invalid meta: "+err.Error(),
			"允许的 meta 字段：name, version, stateVersion, slot, doc, capabilities, params, timeframes, warmup, subs[{pair,tf,warmup}]")
	}
	if meta.Name == "" {
		meta.Name = name
	}
	if !nameRe.MatchString(meta.Name) {
		return nil, metaErr(source, fmt.Sprintf("invalid meta.name %q", meta.Name),
			"name 只能含小写字母、数字、下划线、连字符，长度 1~64")
	}
	if meta.Slot == "" {
		return nil, metaErr(source, "meta.slot is required",
			"slot 取值：research, ui, filter, signal, strategy, entry_filter, portfolio")
	}
	spec, ok := Spec(meta.Slot)
	if !ok {
		return nil, metaErr(source, fmt.Sprintf("unknown meta.slot %q", meta.Slot),
			"slot 取值：research, ui, filter, signal, strategy, entry_filter, portfolio")
	}
	if slotHint != "" && slotHint != meta.Slot {
		return nil, metaErr(source, fmt.Sprintf("meta.slot=%q does not match expected slot %q", meta.Slot, slotHint),
			fmt.Sprintf("把 meta.slot 改为 %q，或改用对应 slot 的入口", slotHint))
	}
	var seen capMask
	for _, c := range meta.Capabilities {
		if !validCap(c) {
			return nil, &ScriptError{Kind: "capability", Message: fmt.Sprintf("unknown capability %q", c),
				Hint: "合法能力：data.read, query, notify, trade, ui, kv, net", Line: findLine(source, `\bcapabilities\b`)}
		}
		if !spec.allows(c) {
			return nil, &ScriptError{Kind: "capability",
				Message: fmt.Sprintf("capability %q is not allowed in slot %q", c, meta.Slot),
				Hint:    fmt.Sprintf("slot %s 的能力上限是 %v；从 meta.capabilities 删除 '%s' 或换用允许该能力的 slot", meta.Slot, spec.Allowed, c),
				Line:    findLine(source, `\bcapabilities\b`)}
		}
		seen |= capBit(c)
	}
	// entry functions
	defined := map[string]bool{}
	var entries []string
	for _, n := range spec.Entries() {
		if _, ok := inst.fns[n]; ok {
			defined[n] = true
			entries = append(entries, n)
		}
	}
	if meta.Slot == SlotStrategy {
		if defined["onBar"] && defined["onData"] {
			return nil, metaErr(source, "strategy defines both onBar and onData", "onBar 与 onData 互斥，只保留一个")
		}
		if !defined["onBar"] && !defined["onData"] {
			return nil, &ScriptError{Kind: "meta", Message: "strategy needs onBar(ctx) or onData(ctx)",
				Hint: "添加 function onBar(ctx){...}；入口必须是顶层 function 声明或 const 函数"}
		}
	} else if meta.Slot == SlotSignal {
		if len(entries) == 0 {
			return nil, &ScriptError{Kind: "meta", Message: "missing entry function: a signal script needs onBar(ctx), onTick(ctx) or onOrder(ctx)",
				Hint: "添加 function onBar(ctx) { ... }（或 onTick/onOrder）"}
		}
	} else if !defined[spec.Entry] {
		return nil, &ScriptError{Kind: "meta", Message: fmt.Sprintf("missing entry function %s(ctx) for slot %s", spec.Entry, meta.Slot),
			Hint: fmt.Sprintf("添加 function %s(ctx) { ... }", spec.Entry)}
	}
	// hash
	mj, _ := json.Marshal(meta)
	h := sha256.New()
	h.Write([]byte(normalizeSource(source)))
	h.Write([]byte{0})
	h.Write(mj)

	impl.spec = spec
	impl.entries = entries
	impl.capMask = seen
	impl.defEntry = spec.Entry
	if spec.Slot == SlotStrategy {
		impl.defEntry = entries[0]
		for _, n := range entries {
			if n == "onBar" || n == "onData" {
				impl.defEntry = n
			}
		}
	}
	if spec.Slot == SlotSignal {
		impl.defEntry = entries[0]
	}
	impl.params = meta.Params
	impl.maxPool = min(runtime.GOMAXPROCS(0), maxPoolInstances)
	if impl.maxPool < 1 {
		impl.maxPool = 1
	}
	impl.sem = make(chan struct{}, impl.maxPool)
	impl.idle = make(chan *instance, impl.maxPool)
	impl.idle <- inst
	return &Program{Meta: meta, Hash: hex.EncodeToString(h.Sum(nil)), Source: source, impl: impl}, nil
}

func buildTrailerAll() string {
	list := allEntries
	var b strings.Builder
	b.WriteString("\n;globalThis.__meta = (typeof meta === 'undefined') ? undefined : meta;\n")
	b.WriteString("globalThis.__fns = {")
	for i, n := range list {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, "%s:(typeof %s === 'function') ? %s : undefined", n, n, n)
	}
	b.WriteString("};\n")
	return b.String()
}

func validCap(c Capability) bool {
	switch c {
	case CapDataRead, CapQuery, CapNotify, CapTrade, CapUI, CapKV, CapNet:
		return true
	}
	return false
}

func syntaxError(err error, src string) *ScriptError {
	se := &ScriptError{Kind: "syntax", Message: err.Error(),
		Hint: "修复语法错误；脚本是严格模式的 ES2020 脚本，不支持 import/export/require/顶层 await"}
	var pe *parser.Error
	var el parser.ErrorList
	var cse *goja.CompilerSyntaxError
	set := func(f *file.File, off int, msg string) {
		se.Message = msg
		if f != nil {
			p := f.Position(off)
			se.Line, se.Col = p.Line, p.Column
		}
	}
	switch {
	case errors.As(err, &el) && len(el) > 0:
		set(el[0].File, el[0].Offset, el[0].Message)
	case errors.As(err, &pe):
		set(pe.File, pe.Offset, pe.Message)
	case errors.As(err, &cse):
		set(cse.File, cse.Offset, cse.Message)
	}
	if regexp.MustCompile(`(?m)^\s*(import|export)\s`).MatchString(src) || strings.Contains(src, "require(") {
		se.Hint = "不支持 import/export/require，脚本必须是单文件；所有能力通过 ctx 提供"
	}
	return se
}

func topLevelError(err error, impl *programImpl, src string) *ScriptError {
	se := convertErr(err, impl, nil)
	if se.Kind == "timeout" && se.Starved {
		se.Message = "the host was too busy to run the top level of the script within " + topLevelBudget.String() + "; try again"
		se.Hint = ""
		return se
	}
	if se.Kind == "timeout" {
		se.Message = "top level of the script did not finish within " + topLevelBudget.String()
		se.Retry = false
		se.Hint = "顶层只能定义 const meta 和函数，不要在顶层做循环/计算，把逻辑放进入口函数"
		return se
	}
	if se.Kind == "runtime" {
		se.Hint = "顶层只能定义 const meta 和函数，不能访问 ctx 或宿主能力；把逻辑放进入口函数"
	}
	return se
}

// ---------------------------------------------------------------- instances

type kvVal struct {
	val any
	del bool
}

type callState struct {
	in       CallInput
	prog     *Program
	parent   context.Context
	deadline time.Time
	cctxv    context.Context
	cancel   context.CancelFunc
	dry      bool
	eff      capMask
	rng      *rand.Rand
	asof     int64
	logs     []LogLine
	logB     int
	notes    []Notice
	ints     []Intent
	uis      []UICmd
	kvOps    []KVOp
	kvOver   map[string]kvVal
	rows     int
	fatal    *ScriptError
	hosts    []modHost // Module receivers of this call
}

// modHost is the per-call receiver of one Module input.
type modHost struct {
	spec *ModuleSpec
	host any
}

// cctx is the context handed to host providers: parent bounded by the call
// deadline. Built lazily because most calls never touch a provider.
func (cs *callState) cctx() context.Context {
	if cs.cctxv == nil {
		cs.cctxv, cs.cancel = context.WithDeadline(cs.parent, cs.deadline)
	}
	return cs.cctxv
}

type instance struct {
	rt      *goja.Runtime
	impl    *programImpl
	fns     map[string]goja.Callable
	cur     *callState
	mod     *modSet
	defRng  *rand.Rand
	metaVal goja.Value

	csv  callState // reused per call; the instance is owned by one call at a time
	view *ctxView  // the reusable ctx object

	modObjs map[*ModuleSpec]*goja.Object // runtime-wide objects of Module inputs

	// call timer, reused across calls (see armTimer)
	tmMu       sync.Mutex
	tm         *time.Timer
	tmDeadline time.Time
	tmFinished bool
	tmTimedOut bool
}

// newInstance loads a runtime of the script. A top level that does not finish is a *ScriptError of kind timeout,
// Starved when the host did not give it the CPU time of its budget in any attempt.
func (p *programImpl) newInstance() (*instance, error) {
	var used time.Duration
	for attempt := 0; ; attempt++ {
		inst, cpu, timed, err := p.loadInstance(topLevelWalls[attempt])
		var stop *goja.InterruptedError
		if !errors.As(err, &stop) {
			return inst, err
		}
		used += cpu
		starved := timed && cpu < topLevelBudget/2 && used < 2*topLevelBudget
		if starved && attempt+1 < len(topLevelWalls) {
			continue
		}
		se := convertErr(err, p, nil)
		se.Starved, se.CPU, se.Budget = starved, used, topLevelBudget
		return nil, se
	}
}

// loadInstance is one attempt: a new runtime whose top level runs within wall. cpu is what it used on its thread.
func (p *programImpl) loadInstance(wall time.Duration) (_ *instance, cpu time.Duration, timed bool, _ error) {
	rt := goja.New()
	inst := &instance{rt: rt, impl: p, defRng: rand.New(rand.NewSource(0))}
	rt.SetMaxCallStackSize(maxCallStack)
	rt.SetTimeSource(func() time.Time {
		if c := inst.cur; c != nil && c.asof > 0 {
			return time.UnixMilli(c.asof)
		} else if c != nil && c.in.Backtest {
			return time.UnixMilli(0)
		} else if c != nil {
			return time.Now()
		}
		return time.UnixMilli(0)
	})
	rt.SetRandSource(func() float64 {
		if c := inst.cur; c != nil {
			if c.rng == nil { // seeding is costly: only when the script uses Math.random
				seed := c.in.Seed
				if c.in.SeedFunc != nil {
					seed = c.in.SeedFunc()
				}
				c.rng = rand.New(rand.NewSource(seed))
			}
			return c.rng.Float64()
		}
		return inst.defRng.Float64()
	})
	if err := sandboxRuntime(rt); err != nil {
		return nil, 0, false, err
	}
	inst.installConsole()
	runtime.LockOSThread()
	before, ok := topLevelClock()
	err := runBudget(rt, wall, func() error {
		_, err := rt.RunProgram(p.prog)
		return err
	})
	after, ok2 := topLevelClock()
	runtime.UnlockOSThread()
	if ok && ok2 {
		cpu, timed = after-before, true
	}
	if err != nil {
		return nil, cpu, timed, err
	}
	inst.fns = map[string]goja.Callable{}
	g := rt.GlobalObject()
	if fo, ok := g.Get("__fns").(*goja.Object); ok {
		for _, k := range fo.Keys() {
			if fn, ok := goja.AssertFunction(fo.Get(k)); ok {
				inst.fns[k] = fn
			}
		}
	}
	inst.metaVal = g.Get("__meta")
	_ = g.Delete("__fns")
	_ = g.Delete("__meta")
	return inst, cpu, timed, nil
}

// runBudget runs f with an Interrupt-based wall-clock budget.
func runBudget(rt *goja.Runtime, d time.Duration, f func() error) error {
	t := time.AfterFunc(d, func() { rt.Interrupt("timeout") })
	err := f()
	if !t.Stop() {
		time.Sleep(time.Millisecond) // let a firing Interrupt land before clearing
	}
	rt.ClearInterrupt()
	return err
}

// The bounded wrappers stop the single native calls that would allocate or recurse without ever reaching an
// interrupt check. Memory is otherwise bounded by the watchdog (limits.go).
const sandboxJS = `(function(g){
 var bound = function(obj, name, size, max){
  var f = obj[name];
  obj[name] = function(){ "use strict";
   if (size(this, arguments) > max) throw new RangeError(name + " exceeds the sandbox size limit " + max);
   return f.apply(this, arguments); };
 };
 var len = function(v){ return v != null && typeof v.length === "number" ? v.length : 0; };
 bound(g.String.prototype, "repeat", function(s,a){ return len(String(s)) * Number(a[0]); }, 4194304);
 bound(g.String.prototype, "padStart", function(s,a){ return Number(a[0]); }, 4194304);
 bound(g.String.prototype, "padEnd", function(s,a){ return Number(a[0]); }, 4194304);
 bound(g.Array.prototype, "fill", len, 1048576);
 bound(g.Array.prototype, "join", len, 1048576);
 bound(g.Array, "from", function(s,a){ return len(a[0]); }, 1048576);
 ["ArrayBuffer","Int8Array","Uint8Array","Uint8ClampedArray","Int16Array","Uint16Array","Int32Array","Uint32Array","Float32Array","Float64Array","BigInt64Array","BigUint64Array"].forEach(function(n){ delete g[n]; });
 var J = g.JSON, stringify = J.stringify, parse = J.parse;
 J.stringify = function stringify_(v, r, sp){ "use strict";
  var nodes = 0, bytes = 0, depth = new Map(), user = typeof r === "function" ? r : null;
  var count = function(k, x){
   if (user) x = user.call(this, k, x);
   var d = (depth.get(this) || 0) + 1;
   if (x !== null && typeof x === "object") depth.set(x, d);
   bytes += k.length + (typeof x === "string" ? x.length : 8);
   if (++nodes > 200000 || bytes > 8388608 || d > 200) throw new RangeError("JSON.stringify exceeds the sandbox size limit");
   return x; };
  if (Array.isArray(r)) { stringify.call(J, v, count); return stringify.call(J, v, r, sp); }
  return stringify.call(J, v, count, sp); };
 J.parse = function parse_(text, reviver){ "use strict";
  if (typeof text === "string" && text.length > 4194304) throw new RangeError("JSON.parse exceeds the sandbox size limit 4194304");
  return parse.call(J, text, reviver); };
 var thrower = function(){ throw new TypeError("eval/Function constructor is disabled in the script sandbox"); };
 var FP = Function.prototype;
 Object.defineProperty(thrower, 'prototype', {value: FP, writable: false});
 Object.defineProperty(FP, 'constructor', {value: thrower, configurable: true, writable: true});
 g.Function = thrower;
 g.eval = thrower;
})(globalThis);`

func sandboxRuntime(rt *goja.Runtime) error {
	if _, err := rt.RunString(sandboxJS); err != nil {
		return err
	}
	// async / generator function constructors (best effort, depends on goja support)
	for _, src := range []string{
		`Object.defineProperty(Object.getPrototypeOf(async function(){}), 'constructor', {value: Function, configurable: true, writable: true});`,
		`Object.defineProperty(Object.getPrototypeOf(function*(){}), 'constructor', {value: Function, configurable: true, writable: true});`,
	} {
		_, _ = rt.RunString(src)
	}
	return nil
}

func (p *programImpl) acquire(ctx context.Context, timeout time.Duration) (*instance, error) {
	select {
	case p.sem <- struct{}{}:
	default:
		wctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		select {
		case p.sem <- struct{}{}:
		case <-wctx.Done():
			return nil, wctx.Err()
		}
	}
	select {
	case inst := <-p.idle:
		return inst, nil
	default:
	}
	inst, err := p.newInstance()
	if err != nil {
		<-p.sem
		return nil, err
	}
	return inst, nil
}

func (p *programImpl) release(inst *instance, discard bool) {
	if !discard {
		select {
		case p.idle <- inst:
		default:
		}
	}
	<-p.sem
}

// ---------------------------------------------------------------- Call

func cloneAny(v any) any {
	switch x := v.(type) {
	case map[string]any:
		m := make(map[string]any, len(x))
		for k, e := range x {
			m[k] = cloneAny(e)
		}
		return m
	case []any:
		s := make([]any, len(x))
		for i, e := range x {
			s[i] = cloneAny(e)
		}
		return s
	}
	return v
}

// canon converts Go-typed slices/maps that scripts may hand back (wrapped host
// values such as []map[string]any) into plain []any / map[string]any.
func canon(v any) any {
	switch x := v.(type) {
	case nil, string, bool, float64, int64, int:
		return v
	case map[string]any: // copy: the map may alias host-owned input/state
		m := make(map[string]any, len(x))
		for k, e := range x {
			m[k] = canon(e)
		}
		return m
	case []any:
		s := make([]any, len(x))
		for i, e := range x {
			s[i] = canon(e)
		}
		return s
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		out := make([]any, rv.Len())
		for i := range out {
			out[i] = canon(rv.Index(i).Interface())
		}
		return out
	case reflect.Map:
		if rv.Type().Key().Kind() == reflect.String {
			out := make(map[string]any, rv.Len())
			for _, k := range rv.MapKeys() {
				out[k.String()] = canon(rv.MapIndex(k).Interface())
			}
			return out
		}
	}
	return v
}

// effectiveCaps = Granted ∩ Slot.Allowed ∩ Meta.Capabilities.
func (p *Program) effectiveCaps(granted []Capability) capMask {
	var eff capMask
	for _, c := range granted {
		if b := capBit(c); p.impl.spec.allowMask&b != 0 && p.impl.capMask&b != 0 {
			eff |= b
		}
	}
	return eff
}

// armTimer starts the per-call time budget on the instance's reusable timer.
func (inst *instance) armTimer(d time.Duration, now time.Time) {
	inst.tmMu.Lock()
	inst.tmFinished, inst.tmTimedOut = false, false
	inst.tmDeadline = now.Add(d)
	inst.tmMu.Unlock()
	if inst.tm == nil {
		inst.tm = time.AfterFunc(d, inst.onTimer)
	} else {
		inst.tm.Reset(d)
	}
}

// onTimer fires on budget expiry. A stale firing from an earlier call (the
// timer was re-armed meanwhile) sees a later deadline and does nothing.
func (inst *instance) onTimer() {
	inst.tmMu.Lock()
	if !inst.tmFinished && !time.Now().Before(inst.tmDeadline) {
		inst.tmTimedOut = true
		inst.rt.Interrupt("timeout")
	}
	inst.tmMu.Unlock()
}

// cancelCall interrupts the running call because its context ended.
func (inst *instance) cancelCall() { inst.interrupt("canceled") }

// interrupt stops the running call with why; a call that already finished is left alone.
func (inst *instance) interrupt(why string) {
	inst.tmMu.Lock()
	if !inst.tmFinished {
		inst.rt.Interrupt(why)
	}
	inst.tmMu.Unlock()
}

// finishTimer ends the budget window; the result of timedOut says whether it expired.
func (inst *instance) finishTimer() {
	inst.tmMu.Lock()
	inst.tmFinished = true
	inst.tmMu.Unlock()
	inst.tm.Stop()
}

func (inst *instance) timedOut(deadline time.Time) bool {
	inst.tmMu.Lock()
	defer inst.tmMu.Unlock()
	return inst.tmTimedOut || time.Now().After(deadline)
}

type invocation struct {
	val   goja.Value
	err   error
	panic any
	cpu   time.Duration // CPU time of the call
	timed bool          // cpu is known
}

// invoke runs the entry. A guarded slot runs on its own goroutine, so that a call stuck in native code (which no
// interrupt reaches) is given up on: gone is true and the instance must be discarded.
func (inst *instance) invoke(ctx context.Context, fn goja.Callable, this goja.Value, timeout time.Duration) (val goja.Value, err error, gone, starved bool, cpu time.Duration) {
	if !guardedSlot(inst.impl.spec.Slot) {
		val, err = fn(goja.Undefined(), this)
		return val, err, false, false, 0
	}
	started, haveProcess := processCPU()
	done := make(chan invocation, 1)
	goroutine.Detached("script.Program.Call", func() {
		out := invocation{}
		defer func() {
			out.panic = recover()
			done <- out
		}()
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		before, ok := threadCPU()
		defer func() {
			if after, ok2 := threadCPU(); ok && ok2 {
				out.cpu, out.timed = after-before, true
			}
		}()
		out.val, out.err = fn(goja.Undefined(), this)
	})
	limit := time.NewTimer(timeout + abandonGrace)
	defer limit.Stop()
	cancelled := ctx.Done()
	for {
		select {
		case out := <-done:
			if out.panic != nil {
				panic(out.panic)
			}
			return out.val, out.err, false, out.timed && out.cpu < timeout/2, out.cpu
		case <-cancelled:
			cancelled = nil
			limit.Reset(abandonGrace)
		case <-limit.C:
			inst.interrupt("canceled")
			// the thread of a stuck call cannot be asked: the process's CPU time bounds what it can have used
			now, ok := processCPU()
			return nil, nil, true, haveProcess && ok && now-started < timeout/2, 0
		}
	}
}

// Call runs one entry of the program. dryRun=true captures effects into the
// Result only; otherwise effects are dispatched to Providers after the script
// returned successfully (a failing call dispatches nothing).
func (p *Program) Call(ctx context.Context, in CallInput, dryRun bool) (res *Result, err error) {
	start := time.Now()
	impl := p.impl
	if impl == nil {
		return nil, &ScriptError{Kind: "runtime", Message: "program not compiled by script.Compile"}
	}
	if in.Slot != "" && in.Slot != p.Meta.Slot {
		return nil, &ScriptError{Kind: "meta", Message: fmt.Sprintf("program slot is %q, call asked for %q", p.Meta.Slot, in.Slot),
			Hint: "使用与脚本 meta.slot 一致的 slot"}
	}
	entry := in.Entry
	if entry == "" {
		entry = impl.defEntry
	} else if !impl.spec.IsEntry(entry) {
		return nil, &ScriptError{Kind: "meta", Message: fmt.Sprintf("entry %q is not valid for slot %s", entry, p.Meta.Slot),
			Hint: fmt.Sprintf("可用入口：%v", impl.spec.Entries())}
	}
	if !slices.Contains(impl.entries, entry) { // optional callbacks (onOrder) may be absent
		return &Result{Hash: p.Hash, DryRun: dryRun, Duration: time.Since(start)}, nil
	}
	timeout := in.Timeout
	if timeout <= 0 {
		timeout = impl.spec.Timeout
	}
	inst, aerr := impl.acquire(ctx, timeout)
	if aerr != nil {
		if ctx.Err() != nil {
			return nil, &ScriptError{Kind: "runtime", Message: "call canceled while waiting for a runtime: " + ctx.Err().Error()}
		}
		if errors.Is(aerr, context.DeadlineExceeded) {
			return nil, &ScriptError{Kind: "timeout", Message: "timed out waiting for a free runtime", Retry: true, Starved: true}
		}
		return nil, convertErr(aerr, impl, nil)
	}
	discard, abandoned := false, false
	cs := &inst.csv
	*cs = callState{in: in, prog: p, parent: ctx, deadline: start.Add(timeout), dry: dryRun, asof: in.AsOfMS,
		eff: p.effectiveCaps(in.Granted)}
	inst.cur = cs
	defer func() {
		if !abandoned {
			inst.cur = nil
			if cs.cancel != nil {
				cs.cancel()
			}
			*cs = callState{} // drop references to host inputs while the instance idles in the pool
		}
		if r := recover(); r != nil {
			discard = true
			res = nil
			err = &ScriptError{Kind: "runtime", Message: fmt.Sprintf("panic in host/runtime: %v", r),
				Hint: "这是宿主侧错误，请把脚本与输入反馈给开发者"}
		}
		impl.release(inst, discard)
	}()

	callable, ok := inst.fns[entry]
	if !ok {
		discard = true
		return nil, &ScriptError{Kind: "meta", Message: "entry function not found: " + entry}
	}

	// interrupt on timeout / cancellation (one reusable timer is far cheaper than a context per call)
	rt := inst.rt
	inst.armTimer(timeout, start)
	var stopCtx func() bool
	if ctx.Done() != nil {
		stopCtx = context.AfterFunc(ctx, inst.cancelCall)
	}

	var watch *watched
	if guardedSlot(impl.spec.Slot) {
		watch = watchMemory(inst, HeapLimit())
	}
	val, jerr, gone, starved, cpu := inst.invoke(ctx, callable, inst.bindCtx(cs), timeout)
	overMemory := watch.done()

	inst.finishTimer()
	if stopCtx != nil {
		stopCtx()
	}
	if gone {
		// The goroutine still runs this instance: nothing of it is touched or reused.
		discard, abandoned = true, true
		return nil, &ScriptError{Kind: "timeout", Message: "script did not return after its time budget and was abandoned", Retry: true, Starved: starved, Budget: timeout,
			Hint: "脚本卡在单个原生操作里（超大数组遍历、超大字符串处理等）；缩小数据规模"}
	}
	rt.ClearInterrupt()
	if overMemory {
		runtime.GC() // release what the script built before the next call runs
		discard = true
		return nil, &ScriptError{Kind: "limit", Message: fmt.Sprintf("memory limit exceeded: the call grew the heap by more than %d MiB", HeapLimit()>>20),
			Hint: "减少脚本构造的数组/字符串/对象规模"}
	}

	if cs.fatal != nil {
		return nil, cs.fatal
	}
	if jerr != nil {
		to := inst.timedOut(cs.deadline)
		se := convertErr(jerr, impl, cs)
		if to && ctx.Err() == nil && se.Kind != "timeout" {
			se = &ScriptError{Kind: "timeout", Message: "script exceeded its time budget", Retry: true, Line: se.Line, Col: se.Col,
				Hint: "减少循环/数据量；宿主数据读取同样计入超时"}
		}
		if se.Kind == "timeout" {
			se.Starved, se.CPU, se.Budget = starved, cpu, timeout
		}
		if se.Kind == "timeout" || se.Kind == "limit" && se.Message == "call stack overflow" {
			discard = true
		}
		return nil, se
	}
	var raw any
	if val != nil && !goja.IsUndefined(val) && !goja.IsNull(val) {
		raw = canon(val.Export())
	}
	out, nerr := impl.spec.NormalizeOutput(raw)
	if nerr != nil {
		var se *ScriptError
		if !errors.As(nerr, &se) {
			se = &ScriptError{Kind: "output", Message: nerr.Error()}
		}
		return nil, se
	}
	if out != nil {
		b, merr := json.Marshal(out)
		if merr != nil {
			return nil, &ScriptError{Kind: "output", Message: "output is not JSON-serializable: " + merr.Error(),
				Hint: "输出不能含 NaN/Infinity/函数/循环引用"}
		}
		if len(b) > maxResultBytes {
			return nil, &ScriptError{Kind: "limit", Message: fmt.Sprintf("result too large: %d bytes (max %d)", len(b), maxResultBytes),
				Hint: "只返回需要的行/列，或在脚本里先聚合再返回"}
		}
	}
	res = &Result{Output: out, Logs: cs.logs, Notices: cs.notes, Intents: cs.ints, UI: cs.uis, KV: cs.kvOps,
		Hash: p.Hash, DryRun: dryRun}
	if !dryRun {
		if derr := dispatch(ctx, cs, p); derr != nil {
			res.Duration = time.Since(start)
			return res, derr
		}
	}
	res.Duration = time.Since(start)
	return res, nil
}

func dispatch(ctx context.Context, cs *callState, p *Program) error {
	pv := cs.in.Providers
	var first error
	keep := func(e error) {
		if e != nil && first == nil {
			first = &ScriptError{Kind: "runtime", Message: "effect dispatch failed: " + e.Error(), Retry: true,
				Unavailable: errors.Is(e, ErrHostUnavailable)}
		}
	}
	if pv.KV != nil {
		for _, op := range cs.kvOps {
			if op.Delete {
				keep(pv.KV.Delete(ctx, op.Key))
			} else {
				keep(pv.KV.Set(ctx, op.Key, op.Value))
			}
		}
	}
	if pv.Notify != nil {
		for _, n := range cs.notes {
			keep(pv.Notify.Notify(ctx, n))
		}
	}
	if pv.Intents != nil {
		for _, it := range cs.ints {
			keep(pv.Intents.Submit(ctx, p.Meta.Name, p.Hash, it))
		}
	}
	if pv.UI != nil {
		for _, u := range cs.uis {
			keep(pv.UI.Push(ctx, u))
		}
	}
	return first
}

// convertErr maps goja errors to a structured ScriptError.
func convertErr(err error, impl *programImpl, cs *callState) *ScriptError {
	var se *ScriptError
	var ex *goja.Exception
	if errors.As(err, &ex) {
		line, col := excPos(ex, impl)
		if errors.As(err, &se) {
			cp := *se
			if cp.Line == 0 {
				cp.Line, cp.Col = line, col
			}
			return &cp
		}
		msg := err.Error()
		if ex.Value() != nil {
			msg = ex.Value().String()
		}
		out := &ScriptError{Kind: "runtime", Message: msg, Line: line, Col: col, Unavailable: errors.Is(err, ErrHostUnavailable),
			Hint: "检查脚本逻辑；错误位置见 line/col，ctx 字段可能为 null（缺失值），访问前先判断"}
		return out
	}
	if errors.As(err, &se) {
		cp := *se
		return &cp
	}
	var ie *goja.InterruptedError
	if errors.As(err, &ie) {
		line, col := 0, 0
		for _, f := range ie.Stack() {
			if f.SrcName() == impl.srcName {
				p := f.Position()
				line, col = p.Line, p.Column
				break
			}
		}
		if s, _ := ie.Value().(string); s == "timeout" {
			return &ScriptError{Kind: "timeout", Message: "script exceeded its time budget", Line: line, Col: col, Retry: true,
				Hint: "减少循环/数据量，或在 meta 中降低处理规模；死循环会被强制中断"}
		}
		return &ScriptError{Kind: "runtime", Message: "call canceled", Line: line, Col: col}
	}
	var so *goja.StackOverflowError
	if errors.As(err, &so) {
		return &ScriptError{Kind: "limit", Message: "call stack overflow",
			Hint: "递归过深（上限 " + fmt.Sprint(maxCallStack) + "），改为循环"}
	}
	return &ScriptError{Kind: "runtime", Message: err.Error()}
}

func excPos(ex *goja.Exception, impl *programImpl) (int, int) {
	for _, f := range ex.Stack() {
		if f.SrcName() == impl.srcName {
			p := f.Position()
			return p.Line, p.Column
		}
	}
	return 0, 0
}
