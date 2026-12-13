package stratjs

import (
	"context"
	"fmt"
	"hash/fnv"
	"math"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/log"
	ta "github.com/banbox/banta"
	"go.uber.org/zap"
)

// Script strategies ("js:<name>") adapt a script.SlotStrategy program to a
// time_series TradeStrat. The TradeStrat callbacks are FIXED closures; the
// script version is resolved through Source on every call, so one
// TradeStrat shared by many StratJobs can hot-switch logic without data races
// on its function fields. Subscriptions, timeframes, warmup and the set of
// callbacks are pinned at construction and cannot be hot-swapped.

const (
	// Prefix is the run_policy name prefix of script strategies.
	Prefix = "js:"
	// HashKey is the RunPolicyConfig.More key stamped with the active script
	// hash so that pol.ID()+pol.ToYaml() (the strategy cache key and the research
	// fingerprint input) changes with the script content. It never changes pol.ID().
	HashKey = "script_hash"
)

// Version is one immutable script version as seen by the adapter.
type Version struct {
	Meta    script.Meta
	Hash    string
	Source  string
	Entries map[string]bool // defined entry functions; nil derives onData/onBar/onOrder from Source
	prog    *script.Program // set by NewVersion; used for failure attribution
	Call    func(ctx context.Context, in script.CallInput) (*script.Result, error)
}

// NewVersion wraps a compiled program. If the program exposes
// HasEntry(string) bool it is used, otherwise entries are derived from source.
func NewVersion(p *script.Program) *Version {
	if p == nil {
		return nil
	}
	v := &Version{Meta: p.Meta, Hash: p.Hash, Source: p.Source, prog: p,
		Call: func(ctx context.Context, in script.CallInput) (*script.Result, error) {
			return p.Call(ctx, in, false)
		}}
	if he, ok := any(p).(interface{ HasEntry(string) bool }); ok {
		v.Entries = map[string]bool{}
		for _, n := range script.StrategyEntries() {
			v.Entries[n] = he.HasEntry(n)
		}
	}
	return v
}

func (v *Version) has(entry string) bool {
	if v == nil {
		return false
	}
	if v.Entries != nil {
		return v.Entries[entry]
	}
	// Without an engine-provided entry table only the entries the engine
	// itself recognises are derived from source; optional host entries
	// (onCheckExit/onInfoBar/migrate) stay off rather than risk "invalid entry".
	if entry != "onData" && entry != "onBar" && entry != "onOrder" {
		return false
	}
	re := regexp.MustCompile(`(?m)(^|\s)(function\s+` + entry + `\s*\(|(const|let|var)\s+` + entry + `\s*=)`)
	return re.MatchString(v.Source)
}

// Source is the live script version table (script.Registry adapts to it).
type Source interface {
	// Active returns the live version of a script name (without the js: prefix).
	Active(name string) (*Version, bool)
	// ReportFailure is called for every failed call; the source decides when N
	// consecutive failures roll the script back.
	ReportFailure(name, hash string, err error)
}

// SuccessReporter is optionally implemented by a Source to reset
// its consecutive failure counter.
type SuccessReporter interface {
	ReportSuccess(name, hash string)
}

// Notifier delivers ctx.notify messages. It is injected by the host
// (e.g. a closure over rpc.SendMsg); strat must not import biz/rpc.
type Notifier func(ctx context.Context, scriptName string, job *strat.StratJob, n script.Notice) error

// TradeRequest is one trade intent awaiting authorization.
type TradeRequest struct {
	Job     *strat.StratJob
	Script  string
	Hash    string
	Intent  script.Intent
	Account string
	Symbol  string // the job's symbol
	Carrier string // "js:<script>": the strategy that carries the order
	Real    bool   // real-money live account
	// Notional is the estimated order notional in quote currency (legalCost,
	// or amount*price, times leverage); 0 when the intent does not bound it.
	Notional float64
}

// TradeAuthorizer decides whether one trade intent may be queued. A
// nil error allows it; the optional release function returns reserved quota
// when the order is then not queued. A refusal is never a script failure.
type TradeAuthorizer func(req TradeRequest) (release func(), err error)

// Host is the script wiring one engine.State resolves "js:" strategies through: the version source, the
// ctx.notify delivery and the trade pre-authorization. A host is shared by reference, so every State it is
// attached to (State.SetScriptHost) sees later setter calls; two States with different hosts are fully isolated.
type Host struct {
	mu         sync.RWMutex
	src        Source
	notifier   Notifier
	authorizer TradeAuthorizer
}

// NewHost creates an empty host; without a source no "js:" strategy resolves.
func NewHost() *Host { return &Host{} }

// SetSource installs the script version source.
func (h *Host) SetSource(src Source) {
	h.mu.Lock()
	h.src = src
	h.mu.Unlock()
}

// SetNotifier injects the ctx.notify delivery function.
func (h *Host) SetNotifier(fn Notifier) {
	h.mu.Lock()
	h.notifier = fn
	h.mu.Unlock()
}

// SetTradeAuthorizer injects the pre-authorization check. Without one, script trade intents are rejected on
// real-money live accounts (decision D1) and allowed in backtest, paper/dry_run.
func (h *Host) SetTradeAuthorizer(fn TradeAuthorizer) {
	h.mu.Lock()
	h.authorizer = fn
	h.mu.Unlock()
}

func (h *Host) source() Source {
	if h == nil {
		return nil
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.src
}

func (h *Host) notify() Notifier {
	if h == nil {
		return nil
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.notifier
}

func (h *Host) authorize() TradeAuthorizer {
	if h == nil {
		return nil
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.authorizer
}

type hostKey struct{}

// Attach binds a host to a State (nil detaches it).
func Attach(s *engine.State, h *Host) {
	if s != nil {
		s.SetExt(hostKey{}, h)
	}
}

// HostOf returns the host attached to the State, creating an empty one on first use.
func HostOf(s *engine.State) *Host {
	if s == nil {
		return nil
	}
	if h, _ := s.Ext(hostKey{}).(*Host); h != nil {
		return h
	}
	h, _ := s.LoadOrStoreExt(hostKey{}, NewHost()).(*Host)
	return h
}

// hostOrNil is the attached script wiring (nil when none; its readers are nil-safe).
func hostOrNil(s *engine.State) *Host {
	if s == nil {
		return nil
	}
	h, _ := s.Ext(hostKey{}).(*Host)
	return h
}

// SetSource installs the script version source of a State.
func SetSource(s *engine.State, src Source) { HostOf(s).SetSource(src) }

// SetNotifier injects the ctx.notify delivery function of a State.
func SetNotifier(s *engine.State, fn Notifier) { HostOf(s).SetNotifier(fn) }

// SetTradeAuthorizer injects the pre-authorization check of a State.
func SetTradeAuthorizer(s *engine.State, fn TradeAuthorizer) { HostOf(s).SetTradeAuthorizer(fn) }

func sourceOf(s *engine.State) Source {
	if s == nil {
		return nil
	}
	return hostOrNil(s).source()
}

// Register installs the "js:" strategy resolver in the process-wide strategy table. Registering again replaces the same entry; the entry
// point and Runtime call it, the table the resolver consults belongs to the State asking.
func Register() {
	strat.RegisterStrategyResolver(Prefix, strat.StrategyResolver{
		Resolve: func(host strat.Host, name string) (strat.FuncMakeStrat, bool) {
			state, _ := host.(*engine.State)
			return resolveScriptStrategy(state, name)
		},
		Prepare: func(host strat.Host, pol *config.RunPolicyConfig) {
			state, _ := host.(*engine.State)
			prepareScriptPolicy(state, pol)
		},
	})
}

func resolveScriptStrategy(state *engine.State, name string) (strat.FuncMakeStrat, bool) {
	src := sourceOf(state)
	if src == nil {
		return nil, false
	}
	sname := strings.TrimPrefix(name, Prefix)
	if _, ok := src.Active(sname); !ok {
		return nil, false
	}
	return newScriptStratFactory(state, sname), true
}

func prepareScriptPolicy(state *engine.State, pol *config.RunPolicyConfig) {
	src := sourceOf(state)
	if src == nil {
		return
	}
	v, ok := src.Active(strings.TrimPrefix(pol.Name, Prefix))
	if !ok || v == nil {
		return
	}
	if cur, _ := pol.More[HashKey].(string); cur == v.Hash {
		return
	}
	if pol.More == nil {
		pol.More = make(map[string]interface{})
	}
	pol.More[HashKey] = v.Hash
}

type scriptParamSpec struct {
	def      float64
	hasDef   bool
	min, max float64
	hasRange bool
	isInt    bool
	norm     bool
}

func scriptFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int32:
		return float64(x), true
	case int64:
		return float64(x), true
	case uint64:
		return float64(x), true
	}
	return 0, false
}

// parseScriptParam reads meta.params[k]: a bare number is the default; an
// object is {default|def, min, max, int, dist:"norm"|"uniform"}.
func parseScriptParam(raw any) scriptParamSpec {
	var sp scriptParamSpec
	if f, ok := scriptFloat(raw); ok {
		sp.def, sp.hasDef = f, true
		return sp
	}
	m, ok := raw.(map[string]any)
	if !ok {
		return sp
	}
	for _, k := range []string{"default", "def", "value"} {
		if f, ok := scriptFloat(m[k]); ok {
			sp.def, sp.hasDef = f, true
			break
		}
	}
	lo, okLo := scriptFloat(m["min"])
	hi, okHi := scriptFloat(m["max"])
	if okLo && okHi && hi > lo {
		sp.min, sp.max, sp.hasRange = lo, hi, true
	}
	sp.isInt, _ = m["int"].(bool)
	sp.norm = m["dist"] == "norm"
	return sp
}

// scriptStrat is the per-TradeStrat adapter state shared by all its jobs.
type scriptStrat struct {
	state  *engine.State
	name   string
	pol    *config.RunPolicyConfig
	pinned *Version
	cur    atomic.Pointer[Version]
	warned sync.Map // hash -> struct{}, rejected hot updates already logged

	mu   sync.Mutex
	jobs map[*strat.StratJob]*scriptJobState

	params atomic.Pointer[scriptParamCache]
}

type scriptParamCache struct {
	hash string
	vals map[string]any
}

type scriptJobState struct {
	mu       sync.Mutex
	state    map[string]any
	stateVer int
	started  bool
}

// scriptIncompatible reports why next cannot replace pinned in a running
// TradeStrat. Empty means hot-swappable (logic and params only).
func scriptIncompatible(pinned, next *Version) string {
	pm, nm := pinned.Meta, next.Meta
	if strings.Join(pm.TimeFrames, ",") != strings.Join(nm.TimeFrames, ",") {
		return fmt.Sprintf("timeframes changed %v -> %v", pm.TimeFrames, nm.TimeFrames)
	}
	if pm.Warmup != nm.Warmup {
		return fmt.Sprintf("warmup changed %d -> %d", pm.Warmup, nm.Warmup)
	}
	if fmt.Sprint(pm.Subs) != fmt.Sprint(nm.Subs) {
		return "subs changed"
	}
	for _, e := range script.StrategyEntries() {
		if e == "migrate" {
			continue
		}
		if pinned.has(e) != next.has(e) {
			return fmt.Sprintf("entry %s added/removed", e)
		}
	}
	return ""
}

func newScriptStratFactory(state *engine.State, sname string) strat.FuncMakeStrat {
	return func(pol *config.RunPolicyConfig) *strat.TradeStrat {
		src := sourceOf(state)
		pol.Require(src != nil, "script source is not configured")
		v, ok := src.Active(sname)
		pol.Requiref(ok && v != nil, "script strategy %q is not active", sname)
		pol.Requiref(v.Meta.Slot == script.SlotStrategy, "script %q slot is %q, strategy expected", sname, v.Meta.Slot)
		hasData, hasBar := v.has("onData"), v.has("onBar")
		pol.Requiref(!(hasData && hasBar), "script %q defines both onData and onBar; they are mutually exclusive", sname)
		pol.Requiref(hasData || hasBar, "script %q needs onData(ctx) or onBar(ctx)", sname)
		h := &scriptStrat{state: state, name: sname, pol: pol, pinned: v, jobs: make(map[*strat.StratJob]*scriptJobState)}
		for k, raw := range v.Meta.Params {
			sp := parseScriptParam(raw)
			if !sp.hasRange {
				continue
			}
			p := &core.Param{Min: sp.min, Max: sp.max}
			if sp.norm {
				p.VType = core.VTypeNorm
			} else {
				p.VType = core.VTypeUniform
			}
			if sp.isInt {
				pol.DefInt(k, int(math.Round(sp.def)), p)
			} else {
				pol.Def(k, sp.def, p)
			}
		}
		ts := &strat.TradeStrat{
			Spec: strat.Spec{
				Version:    v.Meta.Version,
				WarmupNum:  v.Meta.Warmup,
				TimeFrames: strings.Join(v.Meta.TimeFrames, ","),
			},
			Handlers: strat.Handlers{
				OnShutDown: h.onShutDown,
			},
		}
		if len(v.Meta.Subs) > 0 {
			subs := make([]*strat.PairSub, 0, len(v.Meta.Subs))
			for _, s := range v.Meta.Subs {
				subs = append(subs, &strat.PairSub{Pair: s.Pair, TimeFrame: s.TimeFrame, WarmupNum: s.Warmup})
			}
			ts.OnPairInfos = func(*strat.StratJob) []*strat.PairSub { return subs }
		}
		if hasData {
			ts.OnData = h.onData
		} else {
			ts.OnBar = h.onBar
			if len(v.Meta.Subs) > 0 && v.has("onInfoBar") {
				ts.OnData = h.onInfoData
			}
		}
		if v.has("onCheckExit") {
			ts.OnCheckExit = h.onCheckExit
		}
		if v.has("onOrder") {
			ts.OnOrderChange = h.onOrderChange
		}
		return ts
	}
}

// resolve returns the version to run now: the registry's active version when
// it is hot-swappable against the pinned one, otherwise the pinned version.
func (h *scriptStrat) resolve() *Version {
	src := sourceOf(h.state)
	if src == nil {
		return h.pinned
	}
	v, ok := src.Active(h.name)
	if !ok || v == nil || v.Hash == h.pinned.Hash {
		return h.pinned
	}
	if c := h.cur.Load(); c != nil && c.Hash == v.Hash {
		return c
	}
	if reason := scriptIncompatible(h.pinned, v); reason != "" {
		if _, seen := h.warned.LoadOrStore(v.Hash, struct{}{}); !seen {
			log.Warn(fmt.Sprintf("script %s: hot update to %s rejected (%s); subscription/timeframe/warmup/callback changes need a restart or policy reload, keeping %s",
				h.name, v.Hash, reason, h.pinned.Hash))
		}
		return h.pinned
	}
	h.cur.Store(v)
	return v
}

func (h *scriptStrat) paramsFor(v *Version) map[string]any {
	if c := h.params.Load(); c != nil && c.hash == v.Hash {
		return c.vals
	}
	vals := make(map[string]any, len(v.Meta.Params))
	for k, raw := range v.Meta.Params {
		sp := parseScriptParam(raw)
		if sp.hasDef {
			val := h.pol.Param(k, sp.def)
			if sp.isInt {
				val = math.Round(val)
			}
			vals[k] = val
		}
	}
	for k, val := range h.pol.Params { // run_policy params override even when not declared
		if _, ok := v.Meta.Params[k]; ok {
			vals[k] = val
		}
	}
	h.params.Store(&scriptParamCache{hash: v.Hash, vals: vals})
	return vals
}

func (h *scriptStrat) jobState(job *strat.StratJob) *scriptJobState {
	h.mu.Lock()
	defer h.mu.Unlock()
	st := h.jobs[job]
	if st == nil {
		st = &scriptJobState{state: map[string]any{}}
		h.jobs[job] = st
	}
	return st
}

func (h *scriptStrat) onShutDown(job *strat.StratJob) {
	h.mu.Lock()
	delete(h.jobs, job)
	h.mu.Unlock()
}

func scriptSeed(parts ...any) int64 {
	hh := fnv.New64a()
	for _, p := range parts {
		fmt.Fprint(hh, p, "|")
	}
	return int64(hh.Sum64() >> 1)
}

func jobSymbol(job *strat.StratJob) string {
	if job != nil && job.Ins != nil {
		return job.Ins.Symbol
	}
	return ""
}

func (h *scriptStrat) baseInput(job *strat.StratJob, env *ta.BarEnv, tf string) map[string]any {
	in := map[string]any{
		"symbol":    jobSymbol(job),
		"tf":        tf,
		"timeframe": tf,
		"account":   job.Account,
		"warmup":    job.IsWarmUpState(),
		"backtest":  job.IsBacktest(),
		"live":      job.IsLive(),
		"position": map[string]any{
			"long":  job.GetOrderNum(1),
			"short": job.GetOrderNum(-1),
		},
		"ta": buildScriptTA(env),
	}
	return in
}

func (h *scriptStrat) onData(job *strat.StratJob, ev *strat.DataEvent) {
	env := ev.BarEnv()
	if env == nil {
		env = job.Env
	}
	tf := job.TimeFrame
	var values map[string]any
	var asOf, barMS int64
	if ev.DataFields != nil {
		if ev.TimeFrame != "" {
			tf = ev.TimeFrame
		}
		values = ev.RawValues()
		asOf, barMS = ev.DoneMS, ev.TimeMS
	}
	if values == nil {
		values = map[string]any{}
	}
	if asOf <= 0 {
		asOf = barMS
	}
	in := h.baseInput(job, env, tf)
	in["bar"] = values
	role := map[strat.DataRole]string{strat.DataRoleMain: "main", strat.DataRoleInfo: "info", strat.DataRoleCustom: "custom", strat.DataRoleDerived: "derived"}[ev.Role]
	src := ""
	if ev.DataFields != nil {
		src = ev.Source
	}
	in["event"] = map[string]any{"role": role, "source": src, "timeMS": barMS, "doneMS": asOf}
	in["role"] = role
	in["orders"] = scriptOrders(job)
	evKey := fmt.Sprintf("%s:%s:%d:%s", jobSymbol(job), tf, barMS, role)
	h.invoke(job, "onData", in, evKey, asOf, nil)
}

func scriptBarValues(env *ta.BarEnv) map[string]any {
	if env == nil || env.Close == nil {
		return map[string]any{}
	}
	return map[string]any{
		"time": env.TimeStart, "open": env.Open.Get(0), "high": env.High.Get(0), "low": env.Low.Get(0),
		"close": env.Close.Get(0), "volume": env.Volume.Get(0),
	}
}

func (h *scriptStrat) onBar(job *strat.StratJob) {
	in := h.baseInput(job, job.Env, job.TimeFrame)
	in["bar"] = scriptBarValues(job.Env)
	in["orders"] = scriptOrders(job)
	var asOf int64
	if job.Env != nil {
		asOf = job.Env.TimeStop
	}
	evKey := fmt.Sprintf("%s:%s:%d:main", jobSymbol(job), job.TimeFrame, asOf)
	h.invoke(job, "onBar", in, evKey, asOf, nil)
}

// onInfoData routes the auxiliary K-line events of an onBar script to its onInfoBar entry.
func (h *scriptStrat) onInfoData(job *strat.StratJob, ev *strat.DataEvent) {
	if ev.Role != strat.DataRoleInfo || ev.Env == nil || ev.Symbol == nil {
		return
	}
	tf := ev.Env.TimeFrame
	if ev.DataFields != nil && ev.DataFields.TimeFrame != "" {
		tf = ev.DataFields.TimeFrame
	}
	h.onInfoBar(job, ev.Env, ev.Symbol.Symbol, tf)
}

func (h *scriptStrat) onInfoBar(job *strat.StratJob, e *ta.BarEnv, pair, tf string) {
	in := h.baseInput(job, e, tf)
	in["bar"] = scriptBarValues(e)
	in["pair"] = pair
	in["orders"] = scriptOrders(job)
	var asOf int64
	if e != nil {
		asOf = e.TimeStop
	}
	evKey := fmt.Sprintf("%s:%s:%d:info:%s", jobSymbol(job), tf, asOf, pair)
	h.invoke(job, "onInfoBar", in, evKey, asOf, nil)
}

func scriptOrderMap(od *ormo.InOutOrder) map[string]any {
	if od == nil || od.IOrder == nil {
		return nil
	}
	m := map[string]any{
		"id": od.ID, "symbol": od.Symbol, "short": od.Short, "status": od.Status, "enterTag": od.EnterTag,
		"exitTag": od.ExitTag, "enterAt": od.EnterAt, "exitAt": od.ExitAt, "profitRate": od.ProfitRate,
		"profit": od.Profit, "leverage": od.Leverage, "strategyVersion": od.StgVer,
	}
	if od.Enter != nil {
		m["enterPrice"], m["amount"] = od.Enter.Average, od.Enter.Filled
	}
	if od.Exit != nil {
		m["exitPrice"] = od.Exit.Average
	}
	return m
}

func scriptOrders(job *strat.StratJob) []any {
	ods := job.GetOrders(0)
	res := make([]any, 0, len(ods))
	for _, od := range ods {
		if m := scriptOrderMap(od); m != nil {
			res = append(res, m)
		}
	}
	return res
}

var odChgNames = map[int]string{strat.OdChgNew: "new", strat.OdChgEnter: "enter", strat.OdChgEnterFill: "enter_fill",
	strat.OdChgExit: "exit", strat.OdChgExitFill: "exit_fill", strat.OdChgOrderChanged: "changed"}

func (h *scriptStrat) onOrderChange(job *strat.StratJob, od *ormo.InOutOrder, chgType int) {
	env := job.Env
	in := h.baseInput(job, env, job.TimeFrame)
	in["order"] = scriptOrderMap(od)
	in["change"] = odChgNames[chgType]
	asOf := job.NowMS()
	var id int64
	if od != nil && od.IOrder != nil {
		id = od.ID
	}
	h.invoke(job, "onOrder", in, fmt.Sprintf("%s:order:%d:%d:%d", jobSymbol(job), id, chgType, asOf), asOf, nil)
}

// onCheckExit asks the script whether an open order should exit. Any script
// failure returns nil so the order falls back to the default stop-loss/exit rules.
// Output: falsy -> keep; true -> exit; string -> exit with tag; object
// {exit?, tag?, rate?, force?, limit?} -> exit.
func (h *scriptStrat) onCheckExit(job *strat.StratJob, od *ormo.InOutOrder) *strat.ExitReq {
	in := h.baseInput(job, job.Env, job.TimeFrame)
	in["order"] = scriptOrderMap(od)
	var asOf int64
	if job.Env != nil {
		asOf = job.Env.TimeStop
	}
	evKey := fmt.Sprintf("%s:%s:%d:checkexit:%d", jobSymbol(job), job.TimeFrame, asOf, odID(od))
	var out any
	if !h.invoke(job, "onCheckExit", in, evKey, asOf, func(r *script.Result) { out = r.Output }) {
		return nil
	}
	return exitReqFromOutput(out, od)
}

func odID(od *ormo.InOutOrder) int64 {
	if od == nil || od.IOrder == nil {
		return 0
	}
	return od.ID
}

func exitReqFromOutput(out any, od *ormo.InOutOrder) *strat.ExitReq {
	req := &strat.ExitReq{Tag: "script_exit", OrderID: odID(od)}
	switch x := out.(type) {
	case nil:
		return nil
	case bool:
		if !x {
			return nil
		}
	case string:
		if x == "" {
			return nil
		}
		req.Tag = x
	case map[string]any:
		if b, ok := x["exit"].(bool); ok && !b {
			return nil
		}
		if s, _ := x["tag"].(string); s != "" {
			req.Tag = s
		}
		if f, ok := scriptFloat(x["rate"]); ok {
			req.ExitRate = f
		}
		if f, ok := scriptFloat(x["limit"]); ok {
			req.Limit = f
		}
		req.Force, _ = x["force"].(bool)
	default:
		return nil
	}
	return req
}

// invoke runs one script entry for job. It reports whether the call succeeded.
func (h *scriptStrat) invoke(job *strat.StratJob, entry string, input map[string]any, evKey string, asOf int64, onOK func(*script.Result)) (ok bool) {
	v := h.resolve()
	if v == nil || v.Call == nil {
		return false
	}
	st := h.jobState(job)
	st.mu.Lock()
	defer st.mu.Unlock()
	if !st.started || st.stateVer != v.Meta.StateVersion {
		if st.started && v.has("migrate") {
			if _, err := h.call(job, v, "migrate", map[string]any{"fromVersion": st.stateVer, "toVersion": v.Meta.StateVersion}, st, asOf, "", false); err != nil {
				st.state = map[string]any{}
			}
		} else if st.started {
			st.state = map[string]any{}
		}
		st.started, st.stateVer = true, v.Meta.StateVersion
	}
	res, err := h.call(job, v, entry, input, st, asOf, evKey, true)
	if err != nil {
		return false
	}
	if onOK != nil {
		onOK(res)
	}
	return true
}

func (h *scriptStrat) call(job *strat.StratJob, v *Version, entry string, input map[string]any, st *scriptJobState,
	asOf int64, evKey string, effects bool) (res *script.Result, err error) {
	in := script.CallInput{
		Slot: script.SlotStrategy, Entry: entry, Input: input, State: st.state, Params: h.paramsFor(v),
		AsOfMS: asOf, Seed: scriptSeed(h.name, jobSymbol(job), job.TimeFrame, asOf, entry),
		Backtest: job.IsBacktest(), Granted: []script.Capability{script.CapTrade, script.CapNotify},
	}
	if effects {
		in.Providers = script.Providers{
			Intents: &scriptIntentSink{h: h, job: job, hash: v.Hash, evKey: evKey, warmup: job.IsWarmUpState()},
			Notify:  &scriptNotifySink{state: h.state, job: job, name: h.name, warmup: job.IsWarmUpState()},
		}
	}
	defer func() {
		if r := recover(); r != nil {
			res, err = nil, fmt.Errorf("script %s panic: %v", h.name, r)
		}
		if err != nil {
			log.Warn(fmt.Sprintf("script strategy call failed: %v", err), zap.String("script", h.name),
				zap.String("hash", v.Hash), zap.String("entry", entry), zap.String("pair", jobSymbol(job)))
			if job.IsBacktest() {
				// A backtest must be reproducible: a broken script fails the run
				// (like a panicking Go strategy) instead of silently producing no
				// signals, and it never reports to the registry, so the active
				// version is neither rolled back nor swapped mid-run.
				panic(fmt.Errorf("script %s (hash %.12s) failed in backtest at %s %s: %w",
					h.name, v.Hash, jobSymbol(job), job.TimeFrame, err))
			}
			if src := sourceOf(h.state); src != nil {
				src.ReportFailure(h.name, v.Hash, err)
			}
		} else if src, okSrc := sourceOf(h.state).(SuccessReporter); okSrc {
			src.ReportSuccess(h.name, v.Hash)
		}
	}()
	return v.Call(context.Background(), in)
}

// scriptNotifySink forwards ctx.notify to the injected Notifier.
type scriptNotifySink struct {
	state  *engine.State
	job    *strat.StratJob
	name   string
	warmup bool
}

func (n *scriptNotifySink) Notify(ctx context.Context, msg script.Notice) error {
	if n.warmup {
		return nil
	}
	if fn := hostOrNil(n.state).notify(); fn != nil {
		return fn(ctx, n.name, n.job, msg)
	}
	log.Info("script notify", zap.String("script", n.name), zap.String("level", msg.Level), zap.String("msg", msg.Message))
	return nil
}

// scriptIntentSink turns intents into queued EnterReq/ExitReq. It never
// returns errors for rejected orders (a rejection is not a script failure and
// must not trigger auto-rollback); rejections are logged.
type scriptIntentSink struct {
	h      *scriptStrat
	job    *strat.StratJob
	hash   string
	evKey  string
	warmup bool
	seq    int
}

func (k *scriptIntentSink) Submit(ctx context.Context, scriptName, hash string, in script.Intent) error {
	if k.warmup {
		return nil
	}
	job := k.job
	reject := func(reason string) error {
		log.Warn("script intent rejected: "+reason, zap.String("script", k.h.name), zap.String("action", in.Action),
			zap.String("pair", jobSymbol(job)), zap.String("tag", in.Tag))
		return nil
	}
	if in.Symbol != "" && in.Symbol != jobSymbol(job) {
		return reject("script strategy can only trade its own symbol " + jobSymbol(job))
	}
	real := scriptRealLive(job)
	var release func()
	if auth := hostOrNil(k.h.state).authorize(); auth != nil {
		fn, err := auth(TradeRequest{
			Job: job, Script: k.h.name, Hash: k.hash, Intent: in, Account: job.Account, Symbol: jobSymbol(job),
			Carrier: Prefix + k.h.name, Real: real, Notional: scriptNotional(job, in),
		})
		if err != nil {
			return reject("not authorized: " + err.Error())
		}
		release = fn
	} else if real {
		return reject("script trade on a real-money live account needs a pre-authorization rule (SetScriptTradeAuthorizer)")
	}
	k.seq++
	cmdID := scriptCommandID(k.h.name, k.hash, k.evKey, k.seq)
	// failed releases the reserved quota: the order never reached the manager.
	failed := func(reason string) error {
		if release != nil {
			release()
		}
		return reject(reason)
	}
	switch in.Action {
	case "enter":
		req, err := scriptEnterReq(job, in)
		if err != nil {
			return failed(err.Error())
		}
		req.CommandID = cmdID
		if err := job.OpenOrder(req); err != nil {
			return failed(err.Short())
		}
	case "exit":
		req, err := scriptExitReq(in)
		if err != nil {
			return failed(err.Error())
		}
		req.CommandID = cmdID
		if err := job.CloseOrders(req); err != nil {
			return failed(err.Short())
		}
	default:
		return failed("unknown action " + in.Action)
	}
	return nil
}

// scriptNotional bounds the notional of an entry intent: legalCost, else
// amount*price, scaled by leverage. 0 means the intent does not bound it.
func scriptNotional(job *strat.StratJob, in script.Intent) float64 {
	if in.Action != "enter" {
		return 0
	}
	n := argFloat(in.Args, "legalCost")
	if n <= 0 {
		if amt := argFloat(in.Args, "amount"); amt > 0 && job != nil && job.Env != nil && job.Env.Close != nil {
			n = amt * job.Env.Close.Get(0)
		}
	}
	if lev := argFloat(in.Args, "leverage"); n > 0 && lev > 1 {
		n *= lev
	}
	if n < 0 || math.IsNaN(n) || math.IsInf(n, 0) {
		return 0
	}
	return n
}

// scriptCommandID derives the idempotent request identity from script name,
// version hash, source event and the per-event intent ordinal.
func scriptCommandID(name, hash, evKey string, seq int) string {
	return fmt.Sprintf("js/%s/%s/%s/%d", name, shortHash(hash), evKey, seq)
}

func shortHash(h string) string {
	if len(h) > 12 {
		return h[:12]
	}
	return h
}

func scriptRealLive(job *strat.StratJob) bool {
	return job.IsRealLive()
}

func argFloat(args map[string]any, key string) float64 {
	f, _ := scriptFloat(args[key])
	return f
}

func scriptEnterReq(job *strat.StratJob, in script.Intent) (*strat.EnterReq, error) {
	req := &strat.EnterReq{Tag: in.Tag, Log: true}
	if req.Tag == "" {
		req.Tag = "script"
	}
	switch in.Side {
	case "", "long":
	case "short":
		req.Short = true
	default:
		return nil, fmt.Errorf("side must be long|short, got %q", in.Side)
	}
	a := in.Args
	req.CostRate, req.LegalCost, req.RiskRate = argFloat(a, "costRate"), argFloat(a, "legalCost"), argFloat(a, "riskRate")
	req.Leverage, req.Amount = argFloat(a, "leverage"), argFloat(a, "amount")
	req.Limit, req.Stop = argFloat(a, "limit"), argFloat(a, "stop")
	req.StopBars = int(argFloat(a, "stopBars"))
	switch t, _ := a["orderType"].(string); t {
	case "market":
		req.OrderType = core.OrderTypeMarket
	case "limit":
		req.OrderType = core.OrderTypeLimit
	}
	if job != nil && job.Env != nil && job.Env.Close != nil {
		price := job.Env.Close.Get(0)
		if pct := argFloat(a, "stopLossPct"); pct > 0 && price > 0 {
			req.StopLossVal = price * pct
		}
		if pct := argFloat(a, "takeProfitPct"); pct > 0 && price > 0 {
			req.TakeProfitVal = price * pct
		}
	}
	return req, nil
}

func scriptExitReq(in script.Intent) (*strat.ExitReq, error) {
	req := &strat.ExitReq{Tag: in.Tag, Dirt: core.OdDirtBoth, Log: true}
	if req.Tag == "" {
		req.Tag = "script_exit"
	}
	switch in.Side {
	case "":
	case "long":
		req.Dirt = core.OdDirtLong
	case "short":
		req.Dirt = core.OdDirtShort
	default:
		return nil, fmt.Errorf("side must be long|short, got %q", in.Side)
	}
	req.ExitRate = argFloat(in.Args, "rate")
	req.Limit = argFloat(in.Args, "limit")
	req.EnterTag, _ = in.Args["enterTag"].(string)
	req.Force, _ = in.Args["force"].(bool)
	return req, nil
}

// ---- ctx.ta ---------------------------------------------------------------

// TAFunc computes one indicator on env. Return float64/bool/string/map/slice.
type TAFunc func(env *ta.BarEnv, args []any) (any, error)

var (
	scriptTAMu    sync.RWMutex
	scriptTAFuncs = map[string]TAFunc{}
)

// RegisterTA exposes an indicator to scripts as ctx.ta.<name>(...args).
// Indicator state lives in the job's ta.BarEnv, so the same call each bar is
// incremental. Extend by registering more banta wrappers; names are global.
func RegisterTA(name string, fn TAFunc) {
	scriptTAMu.Lock()
	scriptTAFuncs[name] = fn
	scriptTAMu.Unlock()
}

func buildScriptTA(env *ta.BarEnv) map[string]any {
	if env == nil {
		return map[string]any{}
	}
	scriptTAMu.RLock()
	defer scriptTAMu.RUnlock()
	res := make(map[string]any, len(scriptTAFuncs))
	for name, fn := range scriptTAFuncs {
		res[name] = func(args ...any) any {
			v, err := fn(env, args)
			if err != nil {
				panic(fmt.Sprintf("ctx.ta.%s: %v", name, err))
			}
			return v
		}
	}
	return res
}

func taField(env *ta.BarEnv, name string) (*ta.Series, error) {
	var s *ta.Series
	switch name {
	case "", "close":
		s = env.Close
	case "open":
		s = env.Open
	case "high":
		s = env.High
	case "low":
		s = env.Low
	case "volume":
		s = env.Volume
	case "quote":
		s = env.Quote
	case "buy_volume":
		s = env.BuyVolume
	case "trade_num":
		s = env.TradeNum
	default:
		return nil, fmt.Errorf("unknown field %q", name)
	}
	if s == nil {
		return nil, fmt.Errorf("field %q unavailable", name)
	}
	return s, nil
}

func taInt(args []any, i, def int) (int, error) {
	if i >= len(args) || args[i] == nil {
		return def, nil
	}
	f, ok := scriptFloat(args[i])
	if !ok || f != math.Trunc(f) || f < 1 {
		return 0, fmt.Errorf("argument %d must be a positive integer", i+1)
	}
	return int(f), nil
}

func taFloat(args []any, i int, def float64) (float64, error) {
	if i >= len(args) || args[i] == nil {
		return def, nil
	}
	f, ok := scriptFloat(args[i])
	if !ok {
		return 0, fmt.Errorf("argument %d must be a number", i+1)
	}
	return f, nil
}

func taStr(args []any, i int) string {
	if i < len(args) {
		s, _ := args[i].(string)
		return s
	}
	return ""
}

// taSeriesSpec resolves ["sma",20] / ["ema",9,"high"] / "close" / number.
func taSeriesSpec(env *ta.BarEnv, spec any) (any, error) {
	switch x := spec.(type) {
	case string:
		return taField(env, x)
	case []any:
		if len(x) == 0 {
			return nil, fmt.Errorf("empty series spec")
		}
		name, _ := x[0].(string)
		scriptTAMu.RLock()
		fn := scriptTAFuncs[name]
		scriptTAMu.RUnlock()
		if fn == nil || name == "cross" {
			return nil, fmt.Errorf("unknown series spec %q", name)
		}
		return taSeriesOf(env, name, x[1:])
	}
	if f, ok := scriptFloat(spec); ok {
		return f, nil
	}
	return nil, fmt.Errorf("invalid series spec %v", spec)
}

func taSeriesOf(env *ta.BarEnv, name string, args []any) (*ta.Series, error) {
	period, err := taInt(args, 0, 14)
	if err != nil {
		return nil, err
	}
	src, err := taField(env, taStr(args, 1))
	if err != nil {
		return nil, err
	}
	switch name {
	case "sma":
		return ta.SMA(src, period), nil
	case "ema":
		return ta.EMA(src, period), nil
	case "rma":
		return ta.RMA(src, period), nil
	case "wma":
		return ta.WMA(src, period), nil
	case "rsi":
		return ta.RSI(src, period), nil
	case "highest":
		return ta.Highest(src, period), nil
	case "lowest":
		return ta.Lowest(src, period), nil
	case "atr":
		return ta.ATR(env.High, env.Low, env.Close, period), nil
	}
	return nil, fmt.Errorf("%q is not a single-series indicator", name)
}

func init() {
	for _, name := range []string{"sma", "ema", "rma", "wma", "rsi", "highest", "lowest", "atr"} {
		name := name
		RegisterTA(name, func(env *ta.BarEnv, args []any) (any, error) {
			s, err := taSeriesOf(env, name, args)
			if err != nil {
				return nil, err
			}
			return s.Get(0), nil
		})
	}
	RegisterTA("get", func(env *ta.BarEnv, args []any) (any, error) { // get(field, back=0)
		s, err := taField(env, taStr(args, 0))
		if err != nil {
			return nil, err
		}
		back, err := taFloat(args, 1, 0)
		if err != nil || back < 0 {
			return nil, fmt.Errorf("back must be >= 0")
		}
		return s.Get(int(back)), nil
	})
	RegisterTA("macd", func(env *ta.BarEnv, args []any) (any, error) { // macd(fast=12, slow=26, signal=9, field)
		fast, err := taInt(args, 0, 12)
		if err != nil {
			return nil, err
		}
		slow, err := taInt(args, 1, 26)
		if err != nil {
			return nil, err
		}
		sig, err := taInt(args, 2, 9)
		if err != nil {
			return nil, err
		}
		src, err := taField(env, taStr(args, 3))
		if err != nil {
			return nil, err
		}
		m, s := ta.MACD(src, fast, slow, sig)
		return map[string]any{"macd": m.Get(0), "signal": s.Get(0), "hist": m.Get(0) - s.Get(0)}, nil
	})
	RegisterTA("boll", func(env *ta.BarEnv, args []any) (any, error) { // boll(period=20, std=2, field)
		period, err := taInt(args, 0, 20)
		if err != nil {
			return nil, err
		}
		std, err := taFloat(args, 1, 2)
		if err != nil {
			return nil, err
		}
		src, err := taField(env, taStr(args, 2))
		if err != nil {
			return nil, err
		}
		up, mid, lo := ta.BBANDS(src, period, std, std)
		return map[string]any{"upper": up.Get(0), "mid": mid.Get(0), "lower": lo.Get(0)}, nil
	})
	// cross(a, b): 1 when a crosses above b on this bar, -1 below, 0 otherwise;
	// a is a series spec (["sma",5] or "close"), b a series spec or a number.
	RegisterTA("cross", func(env *ta.BarEnv, args []any) (any, error) {
		if len(args) != 2 {
			return nil, fmt.Errorf("cross(a, b) needs 2 arguments")
		}
		a, err := taSeriesSpec(env, args[0])
		if err != nil {
			return nil, err
		}
		sa, ok := a.(*ta.Series)
		if !ok {
			return nil, fmt.Errorf("first argument must be a series spec")
		}
		b, err := taSeriesSpec(env, args[1])
		if err != nil {
			return nil, err
		}
		return float64(sa.Cross(b)), nil
	})
}

// RegistrySource adapts script.Registry to Source (with automatic
// rollback through Registry.ReportFailureFor). Use
// strat.SetScriptSource(strat.NewRegistrySource(reg)).
type RegistrySource struct {
	reg   *script.Registry
	cache sync.Map // name -> *Version
}

func NewRegistrySource(reg *script.Registry) *RegistrySource {
	return &RegistrySource{reg: reg}
}

func (r *RegistrySource) Active(name string) (*Version, bool) {
	p := r.reg.Get(name)
	if p == nil {
		return nil, false
	}
	if c, ok := r.cache.Load(name); ok {
		if v := c.(*Version); v.prog == p {
			return v, true
		}
	}
	v := NewVersion(p)
	r.cache.Store(name, v)
	return v, true
}

func (r *RegistrySource) ReportFailure(name, hash string, _ error) {
	if p := r.reg.Get(name); p != nil && p.Hash == hash {
		r.reg.ReportFailureFor(name, p)
	}
}

func (r *RegistrySource) ReportSuccess(name, hash string) {
	if p := r.reg.Get(name); p != nil && p.Hash == hash {
		r.reg.ReportSuccess(name)
	}
}
