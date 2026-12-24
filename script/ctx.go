package script

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/dop251/goja"
)

// modSet holds the per-runtime host modules. They are built once per runtime
// and read the current call from instance.cur, so they are only valid while a
// call is running (stale references throw).
type modSet struct {
	data, query, ui, kv *goja.Object
	notify, enter, exit goja.Value
	setStop             goja.Value
	log                 goja.Value
	signalOnly          goja.Value
	denied              map[string]goja.Value // name -> accessor getter / stub that throws
}

var capByName = map[string]Capability{
	"data": CapDataRead, "query": CapQuery, "notify": CapNotify,
	"enter": CapTrade, "exit": CapTrade, "setStop": CapTrade, "ui": CapUI, "kv": CapKV,
}

func (inst *instance) throw(err error) {
	panic(inst.rt.NewGoError(err))
}

func (inst *instance) typeErr(msg string) {
	panic(inst.rt.NewTypeError(msg))
}

// capErr builds the "capability not granted" error with a cause-specific hint.
func (inst *instance) capErr(c Capability, noProvider bool) *ScriptError {
	se := &ScriptError{Kind: "capability", Message: "capability not granted: " + string(c)}
	cs := inst.cur
	switch {
	case cs == nil:
		se.Message = "ctx is only valid while the call is running"
		se.Hint = "不要把 ctx 或其模块保存到顶层变量供以后使用；状态请写入 ctx.state"
	case !inst.impl.spec.allows(c):
		se.Hint = fmt.Sprintf("slot %s 不允许能力 %s（上限 %v），无法使用", inst.impl.spec.Slot, c, inst.impl.spec.Allowed)
	case inst.impl.capMask&capBit(c) == 0:
		se.Hint = fmt.Sprintf("在 meta.capabilities 中声明 '%s'", c)
	case noProvider:
		se.Message += " (no provider configured in this environment)"
		se.Hint = "当前运行环境没有提供该能力的后端；换到支持的环境或去掉对它的调用"
	default:
		se.Hint = fmt.Sprintf("宿主没有授予 '%s'，需要用户/管理员授权后才能使用", c)
	}
	return se
}

func (inst *instance) need(c Capability) *callState {
	cs := inst.cur
	if cs == nil || cs.eff&capBit(c) == 0 {
		inst.throw(inst.capErr(c, false))
	}
	return cs
}

func (inst *instance) fatal(se *ScriptError) {
	if inst.cur != nil && inst.cur.fatal == nil {
		inst.cur.fatal = se
	}
	inst.throw(se)
}

func limitErr(what string, n int) *ScriptError {
	return &ScriptError{Kind: "limit", Message: fmt.Sprintf("too many %s: limit %d per call", what, n),
		Hint: "合并或减少产生的 " + what}
}

func (inst *instance) argMap(call goja.FunctionCall, i int) map[string]any {
	a := call.Argument(i)
	if a == nil || goja.IsUndefined(a) || goja.IsNull(a) {
		return map[string]any{}
	}
	m, ok := a.Export().(map[string]any)
	if !ok {
		inst.typeErr(fmt.Sprintf("argument %d must be an object", i+1))
	}
	return m
}

func strOf(m map[string]any, k string) string {
	s, _ := m[k].(string)
	return s
}

func int64Of(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case float64:
		return int64(n)
	case int:
		return int64(n)
	}
	return 0
}

func (inst *instance) inputStr(k string) string {
	if inst.cur == nil {
		return ""
	}
	s, _ := inst.cur.in.Input[k].(string)
	return s
}

func (inst *instance) buildMods() *modSet {
	rt := inst.rt
	m := &modSet{denied: map[string]goja.Value{}}
	mk := func(f func(goja.FunctionCall) goja.Value) goja.Value { return rt.ToValue(f) }

	// ---- data
	m.data = rt.NewObject()
	_ = m.data.Set("series", mk(inst.dataSeries))
	_ = m.data.Set("symbols", mk(inst.dataSymbols))
	_ = m.data.Set("rankByVolume", mk(inst.dataRank))
	_ = m.data.Set("ticker", mk(inst.dataTicker))
	_ = m.data.Set("funding", mk(inst.dataFunding))
	// ---- query
	m.query = rt.NewObject()
	_ = m.query.Set("positions", mk(func(c goja.FunctionCall) goja.Value {
		cs := inst.need(CapQuery)
		q := cs.in.Providers.Query
		if q == nil {
			inst.throw(inst.capErr(CapQuery, true))
		}
		rows, err := q.Positions(cs.cctx(), inst.accountArg(c))
		if err != nil {
			inst.throw(err)
		}
		return rt.ToValue(rows)
	}))
	_ = m.query.Set("orders", mk(func(c goja.FunctionCall) goja.Value {
		cs := inst.need(CapQuery)
		q := cs.in.Providers.Query
		if q == nil {
			inst.throw(inst.capErr(CapQuery, true))
		}
		rows, err := q.Orders(cs.cctx(), inst.argMap(c, 0))
		if err != nil {
			inst.throw(err)
		}
		return rt.ToValue(rows)
	}))
	_ = m.query.Set("balance", mk(func(c goja.FunctionCall) goja.Value {
		cs := inst.need(CapQuery)
		q := cs.in.Providers.Query
		if q == nil {
			inst.throw(inst.capErr(CapQuery, true))
		}
		row, err := q.Balance(cs.cctx(), inst.accountArg(c))
		if err != nil {
			inst.throw(err)
		}
		return rt.ToValue(row)
	}))
	// ---- effects
	m.notify = mk(inst.notifyFn)
	m.enter = mk(func(c goja.FunctionCall) goja.Value { return inst.intentFn(c, "enter") })
	m.exit = mk(func(c goja.FunctionCall) goja.Value { return inst.intentFn(c, "exit") })
	m.setStop = mk(func(c goja.FunctionCall) goja.Value { return inst.intentFn(c, ActionSetStop) })
	// ---- ui
	m.ui = rt.NewObject()
	for _, op := range []string{"navigate", "setWatchlist", "addOverlay", "highlight", "clear"} {
		op := op
		_ = m.ui.Set(op, mk(func(c goja.FunctionCall) goja.Value { return inst.uiFn(c, op) }))
	}
	// ---- kv
	m.kv = rt.NewObject()
	_ = m.kv.Set("get", mk(inst.kvGet))
	_ = m.kv.Set("set", mk(inst.kvSet))
	_ = m.kv.Set("delete", mk(inst.kvDelete))
	m.log = mk(func(c goja.FunctionCall) goja.Value { inst.addLog("info", c); return goja.Undefined() })

	m.signalOnly = mk(func(goja.FunctionCall) goja.Value {
		inst.typeErr("ctx.setStop is only available in signal scripts")
		return nil
	})
	for name, cp := range capByName {
		cp := cp
		m.denied[name] = mk(func(goja.FunctionCall) goja.Value {
			inst.throw(inst.capErr(cp, false))
			return nil
		})
	}
	return m
}

func (inst *instance) accountArg(c goja.FunctionCall) string {
	if a := c.Argument(0); a != nil && !goja.IsUndefined(a) && !goja.IsNull(a) {
		return a.String()
	}
	return inst.inputStr("account")
}

// ctxView is the script-visible ctx object: ONE goja dynamic object per
// runtime instance, re-pointed at each call's state instead of building a fresh
// object (and converting every input field) per call. Fields are materialized
// lazily on first access and cached for the rest of the call; script writes go
// to an overlay that is dropped when the next call starts. Fixed fields
// (params, state, asof, ..., granted modules) win over same-named Input keys.
type ctxView struct {
	inst    *instance
	obj     *goja.Object
	cache   map[string]goja.Value // converted object-valued fields of this call
	over    map[string]goja.Value // script writes (nil value = deleted)
	params  goja.Value
	state   goja.Value
	script  goja.Value
	slotV   goja.Value
	noopLog goja.Value
}

var fixedKeys = []string{"params", "state", "asof", "backtest", "slot", "script", "log"}

func (inst *instance) bindCtx(cs *callState) *goja.Object {
	if inst.mod == nil {
		inst.mod = inst.buildMods()
	}
	v := inst.view
	if v == nil {
		v = &ctxView{inst: inst, cache: map[string]goja.Value{}}
		v.obj = inst.rt.NewDynamicObject(v)
		v.slotV = inst.rt.ToValue(string(inst.impl.spec.Slot))
		v.noopLog = inst.rt.ToValue(func(goja.FunctionCall) goja.Value { return goja.Undefined() })
		inst.view = v
	}
	clear(v.cache)
	clear(v.over)
	v.params, v.state, v.script = nil, nil, nil
	return v.obj
}

func isEffectFn(k string) bool {
	return k == "notify" || k == "enter" || k == "exit" || k == "setStop"
}

func isModuleKey(k string) bool { _, ok := capByName[k]; return ok }

func (v *ctxView) moduleVal(key string) goja.Value {
	inst := v.inst
	cp := capByName[key]
	if key == "setStop" && inst.impl.spec.Slot != SlotSignal {
		return inst.mod.signalOnly
	}
	if inst.cur.eff&capBit(cp) == 0 {
		if isEffectFn(key) {
			return inst.mod.denied[key] // a function that throws when called
		}
		inst.throw(inst.capErr(cp, false)) // module getters throw on access
	}
	switch key {
	case "data":
		return inst.mod.data
	case "query":
		return inst.mod.query
	case "notify":
		return inst.mod.notify
	case "enter":
		return inst.mod.enter
	case "exit":
		return inst.mod.exit
	case "setStop":
		return inst.mod.setStop
	case "ui":
		return inst.mod.ui
	}
	return inst.mod.kv
}

func (v *ctxView) Get(key string) goja.Value {
	inst := v.inst
	cs := inst.cur
	if cs == nil {
		return nil
	}
	if v.over != nil {
		if x, ok := v.over[key]; ok {
			return x
		}
	}
	rt := inst.rt
	switch key {
	case "params":
		if v.params == nil {
			p := cs.prog
			params := make(map[string]any, len(p.Meta.Params)+len(cs.in.Params))
			for k, x := range cs.in.Params { // call params win: clone each value once
				params[k] = cloneAny(x)
			}
			for k, x := range p.Meta.Params {
				if _, over := params[k]; !over {
					params[k] = cloneAny(x)
				}
			}
			v.params = rt.ToValue(params)
		}
		return v.params
	case "state":
		if v.state == nil {
			st := cs.in.State
			if st == nil {
				st = map[string]any{}
			}
			v.state = rt.ToValue(st)
		}
		return v.state
	case "asof":
		return rt.ToValue(cs.asof)
	case "backtest":
		return rt.ToValue(cs.in.Backtest)
	case "slot":
		return v.slotV
	case "script":
		if v.script == nil {
			p := cs.prog
			v.script = rt.ToValue(map[string]any{"name": p.Meta.Name, "version": p.Meta.Version, "hash": p.Hash})
		}
		return v.script
	case "log":
		if inst.impl.spec.Pure {
			return v.noopLog
		}
		return inst.mod.log
	case "data", "query", "notify", "enter", "exit", "setStop", "ui", "kv":
		return v.moduleVal(key)
	}
	raw, ok := cs.in.Input[key]
	if !ok {
		return nil
	}
	switch x := raw.(type) {
	case nil:
		return goja.Null()
	case string, bool, float64, int64, int:
		return rt.ToValue(x)
	}
	if c, ok := v.cache[key]; ok {
		return c
	}
	var val goja.Value
	switch x := raw.(type) {
	case Lazy:
		r := x()
		if r == nil {
			return goja.Null()
		}
		val = rt.ToValue(r)
	case *Module:
		val = inst.moduleObj(x)
	default:
		val = rt.ToValue(raw)
	}
	v.cache[key] = val
	return val
}

// moduleObj returns the runtime-wide object of m.Spec and records m.Host as
// the receiver of this call.
func (inst *instance) moduleObj(m *Module) goja.Value {
	cs := inst.cur
	found := false
	for i := range cs.hosts {
		if cs.hosts[i].spec == m.Spec {
			cs.hosts[i].host, found = m.Host, true
		}
	}
	if !found {
		cs.hosts = append(cs.hosts, modHost{m.Spec, m.Host})
	}
	if o, ok := inst.modObjs[m.Spec]; ok {
		return o
	}
	if inst.modObjs == nil {
		inst.modObjs = map[*ModuleSpec]*goja.Object{}
	}
	if len(inst.modObjs) >= 8 { // specs are process-wide singletons; drop rebuilt generations
		clear(inst.modObjs)
	}
	rt := inst.rt
	o := rt.NewObject()
	spec := m.Spec
	for name, fn := range spec.Methods {
		_ = o.Set(name, func(call goja.FunctionCall) goja.Value {
			cs := inst.cur
			if cs == nil {
				panic(rt.NewTypeError("ctx modules are only valid while the call is running"))
			}
			var host any
			for i := range cs.hosts {
				if cs.hosts[i].spec == spec {
					host = cs.hosts[i].host
				}
			}
			return fn(host, call, rt)
		})
	}
	inst.modObjs[spec] = o
	return o
}

func (v *ctxView) Has(key string) bool {
	cs := v.inst.cur
	if cs == nil {
		return false
	}
	if v.over != nil {
		if x, ok := v.over[key]; ok {
			return x != nil
		}
	}
	for _, k := range fixedKeys {
		if k == key {
			return true
		}
	}
	if isModuleKey(key) {
		return true
	}
	_, ok := cs.in.Input[key]
	return ok
}

func (v *ctxView) Set(key string, val goja.Value) bool {
	if v.inst.cur == nil || isModuleKey(key) && !v.inst.moduleWritable(key) {
		return false
	}
	if v.over == nil {
		v.over = map[string]goja.Value{}
	}
	v.over[key] = val
	return true
}

// moduleWritable: granted modules and the effect functions were plain data
// properties (assignable); denied accessor modules had no setter.
func (inst *instance) moduleWritable(key string) bool {
	if isEffectFn(key) {
		return true
	}
	return inst.cur.eff&capBit(capByName[key]) != 0
}

func (v *ctxView) Delete(key string) bool {
	if v.inst.cur == nil {
		return false
	}
	if v.over == nil {
		v.over = map[string]goja.Value{}
	}
	v.over[key] = nil
	return true
}

func (v *ctxView) Keys() []string {
	cs := v.inst.cur
	if cs == nil {
		return nil
	}
	seen := make(map[string]bool, len(cs.in.Input)+16)
	var keys []string
	add := func(k string) {
		if !seen[k] {
			seen[k] = true
			keys = append(keys, k)
		}
	}
	for k := range cs.in.Input {
		add(k)
	}
	for _, k := range fixedKeys {
		add(k)
	}
	for k, cp := range capByName {
		// denied data/query/ui/kv accessors were non-enumerable
		if k == "setStop" && v.inst.impl.spec.Slot != SlotSignal {
			continue
		}
		if cs.eff&capBit(cp) != 0 || isEffectFn(k) {
			add(k)
		}
	}
	for k, x := range v.over {
		if x != nil {
			add(k)
		}
	}
	out := keys[:0]
	for _, k := range keys {
		if x, ok := v.over[k]; ok && x == nil {
			continue
		}
		out = append(out, k)
	}
	return out
}

// ---------------------------------------------------------------- data

func (inst *instance) dataSeries(c goja.FunctionCall) goja.Value {
	cs := inst.need(CapDataRead)
	dr := cs.in.Providers.Data
	if dr == nil {
		inst.throw(inst.capErr(CapDataRead, true))
	}
	a := inst.argMap(c, 0)
	req := SeriesReq{Source: strOf(a, "source"), Exchange: strOf(a, "exchange"), Market: strOf(a, "market"),
		Symbol: strOf(a, "symbol"), TimeFrame: strOf(a, "tf"), StartMS: int64Of(a["start"]), EndMS: int64Of(a["end"]),
		Limit: int(int64Of(a["limit"])), AsOfMS: cs.asof}
	if req.Source == "" {
		req.Source = "kline"
	}
	if req.Exchange == "" {
		req.Exchange = inst.inputStr("exchange")
	}
	if req.Market == "" {
		req.Market = inst.inputStr("market")
	}
	if req.Symbol == "" {
		req.Symbol = inst.inputStr("symbol")
	}
	if req.TimeFrame == "" {
		req.TimeFrame = inst.inputStr("tf")
	}
	if req.Symbol == "" || req.TimeFrame == "" {
		inst.throw(&ScriptError{Kind: "runtime", Message: "ctx.data.series needs symbol and tf",
			Hint: "例如 ctx.data.series({symbol:'BTC/USDT', tf:'1h', limit:200})"})
	}
	if cs.asof > 0 && (req.EndMS == 0 || req.EndMS > cs.asof) {
		req.EndMS = cs.asof // point-in-time: never read beyond asof
	}
	if req.Limit <= 0 || req.Limit > 100000 {
		req.Limit = 100000
	}
	if fs, ok := a["fields"].([]any); ok {
		for _, f := range fs {
			if s, ok := f.(string); ok {
				req.Fields = append(req.Fields, s)
			}
		}
	}
	res, err := dr.Series(cs.cctx(), req)
	if err != nil {
		inst.throw(err)
	}
	if res == nil {
		res = &SeriesResult{}
	}
	cs.rows += len(res.Rows)
	if cs.rows > maxRowsPerCall {
		inst.fatal(&ScriptError{Kind: "limit", Message: fmt.Sprintf("too many rows read in one call (max %d)", maxRowsPerCall),
			Hint: "缩小时间范围/limit，或先聚合"})
	}
	rows := res.Rows
	if rows == nil {
		rows = []map[string]any{}
	}
	return inst.rt.ToValue(map[string]any{"rows": rows, "truncated": res.Truncated, "next_cursor": res.NextCursor})
}

func (inst *instance) dataSymbols(c goja.FunctionCall) goja.Value {
	cs := inst.need(CapDataRead)
	dr := cs.in.Providers.Data
	if dr == nil {
		inst.throw(inst.capErr(CapDataRead, true))
	}
	a := inst.argMap(c, 0)
	req := SymbolsReq{Exchange: strOf(a, "exchange"), Market: strOf(a, "market"), Quote: strOf(a, "quote"), Limit: int(int64Of(a["limit"]))}
	if req.Exchange == "" {
		req.Exchange = inst.inputStr("exchange")
	}
	if req.Market == "" {
		req.Market = inst.inputStr("market")
	}
	list, err := dr.Symbols(cs.cctx(), req)
	if err != nil {
		inst.throw(err)
	}
	out := make([]map[string]any, len(list))
	for i, s := range list {
		out[i] = map[string]any{"exchange": s.Exchange, "market": s.Market, "symbol": s.Symbol, "sid": s.SID}
	}
	return inst.rt.ToValue(out)
}

func (inst *instance) dataRank(c goja.FunctionCall) goja.Value {
	cs := inst.need(CapDataRead)
	dr := cs.in.Providers.Data
	if dr == nil {
		inst.throw(inst.capErr(CapDataRead, true))
	}
	a := inst.argMap(c, 0)
	req := RankReq{Exchange: strOf(a, "exchange"), Market: strOf(a, "market"), Days: int(int64Of(a["days"])),
		TopN: int(int64Of(a["topN"])), AsOfMS: cs.asof}
	if req.Exchange == "" {
		req.Exchange = inst.inputStr("exchange")
	}
	if req.Market == "" {
		req.Market = inst.inputStr("market")
	}
	if req.Days <= 0 {
		req.Days = 30
	}
	list, err := dr.RankByVolume(cs.cctx(), req)
	if err != nil {
		inst.throw(err)
	}
	out := make([]map[string]any, len(list))
	for i, r := range list {
		out[i] = map[string]any{"symbol": r.Symbol, "value": r.Value, "rank": r.Rank}
	}
	return inst.rt.ToValue(out)
}

// marketArgs resolves the reader and instrument of ctx.data.ticker/funding.
func (inst *instance) marketArgs(c goja.FunctionCall) (*callState, MarketReader, MarketQuery) {
	cs := inst.need(CapDataRead)
	mr := cs.in.Providers.Market
	if mr == nil {
		inst.throw(inst.capErr(CapDataRead, true))
	}
	q := MarketQuery{Exchange: inst.inputStr("exchange"), Market: inst.inputStr("market"), Symbol: inst.inputStr("symbol")}
	if a := c.Argument(0); a != nil && !goja.IsUndefined(a) && !goja.IsNull(a) {
		q.Symbol = a.String()
	}
	if q.Symbol == "" {
		inst.typeErr("ctx.data.ticker/funding needs a symbol")
	}
	return cs, mr, q
}

func (inst *instance) dataTicker(c goja.FunctionCall) goja.Value {
	cs, mr, q := inst.marketArgs(c)
	t, err := mr.Ticker(cs.cctx(), q)
	if err != nil {
		inst.throw(err)
	}
	return inst.rt.ToValue(map[string]any{"last": t.Last, "bid": t.Bid, "ask": t.Ask, "ts": t.TS})
}

func (inst *instance) dataFunding(c goja.FunctionCall) goja.Value {
	cs, mr, q := inst.marketArgs(c)
	f, err := mr.Funding(cs.cctx(), q)
	if err != nil {
		inst.throw(err)
	}
	if f == nil {
		return goja.Null()
	}
	return inst.rt.ToValue(map[string]any{"rate": f.Rate, "nextFundingMs": f.NextFundingMS})
}

// ---------------------------------------------------------------- effects

func (inst *instance) notifyFn(c goja.FunctionCall) goja.Value {
	cs := inst.need(CapNotify)
	if !cs.dry && cs.in.Providers.Notify == nil {
		inst.throw(inst.capErr(CapNotify, true))
	}
	level := c.Argument(0).String()
	switch level {
	case "info", "warn", "error":
	default:
		inst.typeErr("ctx.notify level must be 'info'|'warn'|'error'")
	}
	msg := strings.TrimSpace(c.Argument(1).String())
	if msg == "" || goja.IsUndefined(c.Argument(1)) {
		inst.typeErr("ctx.notify message must be a non-empty string")
	}
	if len(msg) > 4096 {
		msg = msg[:4096]
	}
	n := Notice{Level: level, Message: msg}
	if f := c.Argument(2); f != nil && !goja.IsUndefined(f) && !goja.IsNull(f) {
		m, ok := f.Export().(map[string]any)
		if !ok {
			inst.typeErr("ctx.notify fields must be an object")
		}
		n.Fields = m
		inst.capFields("ctx.notify fields", m)
	}
	if len(cs.notes) >= maxEffects {
		inst.fatal(limitErr("notifications", maxEffects))
	}
	cs.notes = append(cs.notes, n)
	return goja.Undefined()
}

// capFields refuses what a script attaches to an effect when its encoding is too large.
func (inst *instance) capFields(what string, m map[string]any) {
	if len(m) == 0 {
		return
	}
	b, err := json.Marshal(m)
	if err != nil {
		inst.typeErr(what + " must be JSON-serializable: " + err.Error())
	}
	if len(b) > maxEffectFieldBytes {
		inst.fatal(&ScriptError{Kind: "limit", Message: fmt.Sprintf("%s too large (%d bytes, max %d)", what, len(b), maxEffectFieldBytes)})
	}
}

func (inst *instance) intentFn(c goja.FunctionCall, action string) goja.Value {
	cs := inst.need(CapTrade)
	if !cs.dry && cs.in.Providers.Intents == nil {
		inst.throw(inst.capErr(CapTrade, true))
	}
	a := inst.argMap(c, 0)
	it := Intent{Action: action, Symbol: strOf(a, "symbol"), Side: strOf(a, "side"), Tag: strOf(a, "tag")}
	if v, ok := a["orderId"]; ok && v != nil {
		id, isNum := toFinite(v)
		if !isNum || id <= 0 || id != math.Trunc(id) || id > 1<<53 || action == ActionEnter || inst.impl.spec.Slot != SlotSignal {
			inst.typeErr("orderId must be a positive integer order id, on ctx.exit or ctx.setStop of a signal script")
		}
		it.OrderID = int64(id)
	}
	if v, ok := a["price"]; ok && v != nil {
		price, isNum := toFinite(v)
		if !isNum || price <= 0 || action != ActionSetStop {
			inst.typeErr("price must be a positive number, on ctx.setStop only")
		}
		it.Price = price
	}
	if action == ActionSetStop && (it.OrderID == 0 || it.Price == 0) {
		inst.typeErr("ctx.setStop needs {orderId, price}")
	}
	// an intent addressing one order takes the symbol of that order, not of the trigger
	if it.Symbol == "" && it.OrderID == 0 {
		it.Symbol = inst.inputStr("symbol")
	}
	switch it.Side {
	case "", "long", "short":
	default:
		inst.typeErr("side must be 'long' or 'short'")
	}
	if action == "enter" && it.Side == "" {
		inst.typeErr("ctx.enter needs side: 'long' | 'short'")
	}
	for k, v := range a {
		if k == "symbol" || k == "side" || k == "tag" || k == "orderId" || k == "price" {
			continue
		}
		if it.Args == nil {
			it.Args = map[string]any{}
		}
		it.Args[k] = v
	}
	inst.capFields("ctx."+action+" arguments", it.Args)
	if len(cs.ints) >= maxEffects {
		inst.fatal(limitErr("trade intents", maxEffects))
	}
	cs.ints = append(cs.ints, it)
	return goja.Undefined()
}

func (inst *instance) uiFn(c goja.FunctionCall, op string) goja.Value {
	cs := inst.need(CapUI)
	if !cs.dry && cs.in.Providers.UI == nil {
		inst.throw(inst.capErr(CapUI, true))
	}
	cmd := UICmd{Op: op}
	arg := c.Argument(0)
	switch op {
	case "setWatchlist":
		if arg == nil || goja.IsUndefined(arg) {
			inst.typeErr("setWatchlist needs a symbols array")
		}
		switch v := arg.Export().(type) {
		case []any:
			cmd.Args = map[string]any{"symbols": v}
		case map[string]any:
			cmd.Args = v
		default:
			inst.typeErr("setWatchlist needs a symbols array or {symbols:[...]}")
		}
	default:
		cmd.Args = inst.argMap(c, 0)
	}
	if len(cs.uis) >= maxEffects {
		inst.fatal(limitErr("ui commands", maxEffects))
	}
	cs.uis = append(cs.uis, cmd)
	return goja.Undefined()
}

// ---------------------------------------------------------------- kv

func (inst *instance) kvKey(c goja.FunctionCall) string {
	a := c.Argument(0)
	if a == nil || goja.IsUndefined(a) {
		inst.typeErr("kv key must be a non-empty string")
	}
	k := a.String()
	if k == "" || len(k) > 128 {
		inst.typeErr("kv key must be 1..128 bytes")
	}
	return k
}

func (inst *instance) kvGet(c goja.FunctionCall) goja.Value {
	cs := inst.need(CapKV)
	k := inst.kvKey(c)
	if ov, ok := cs.kvOver[k]; ok {
		if ov.del {
			return goja.Undefined()
		}
		return inst.rt.ToValue(cloneAny(ov.val))
	}
	kv := cs.in.Providers.KV
	if kv == nil {
		if cs.dry {
			return goja.Undefined()
		}
		inst.throw(inst.capErr(CapKV, true))
	}
	v, ok, err := kv.Get(cs.cctx(), k)
	if err != nil {
		inst.throw(err)
	}
	if !ok {
		return goja.Undefined()
	}
	return inst.rt.ToValue(v)
}

func (inst *instance) kvSet(c goja.FunctionCall) goja.Value {
	cs := inst.need(CapKV)
	k := inst.kvKey(c)
	if !cs.dry && cs.in.Providers.KV == nil {
		inst.throw(inst.capErr(CapKV, true))
	}
	var v any
	if a := c.Argument(1); a != nil && !goja.IsUndefined(a) {
		v = a.Export()
	}
	b, err := json.Marshal(v)
	if err != nil {
		inst.typeErr("kv value must be JSON-serializable: " + err.Error())
	}
	if len(b) > maxKVValueBytes {
		inst.fatal(&ScriptError{Kind: "limit", Message: fmt.Sprintf("kv value too large (%d bytes, max %d)", len(b), maxKVValueBytes)})
	}
	if len(cs.kvOps) >= maxEffects {
		inst.fatal(limitErr("kv writes", maxEffects))
	}
	var clean any
	_ = json.Unmarshal(b, &clean)
	if cs.kvOver == nil {
		cs.kvOver = map[string]kvVal{}
	}
	cs.kvOver[k] = kvVal{val: clean}
	cs.kvOps = append(cs.kvOps, KVOp{Key: k, Value: clean})
	return goja.Undefined()
}

func (inst *instance) kvDelete(c goja.FunctionCall) goja.Value {
	cs := inst.need(CapKV)
	k := inst.kvKey(c)
	if !cs.dry && cs.in.Providers.KV == nil {
		inst.throw(inst.capErr(CapKV, true))
	}
	if len(cs.kvOps) >= maxEffects {
		inst.fatal(limitErr("kv writes", maxEffects))
	}
	if cs.kvOver == nil {
		cs.kvOver = map[string]kvVal{}
	}
	cs.kvOver[k] = kvVal{del: true}
	cs.kvOps = append(cs.kvOps, KVOp{Key: k, Delete: true})
	return goja.Undefined()
}

// ---------------------------------------------------------------- logging

func (inst *instance) installConsole() {
	rt := inst.rt
	con := rt.NewObject()
	for _, lv := range []string{"log", "info", "warn", "error", "debug"} {
		level := lv
		if level == "log" || level == "debug" {
			level = "info"
		}
		_ = con.Set(lv, func(c goja.FunctionCall) goja.Value { inst.addLog(level, c); return goja.Undefined() })
	}
	_ = rt.GlobalObject().Set("console", con)
}

func (inst *instance) addLog(level string, c goja.FunctionCall) {
	cs := inst.cur
	if cs == nil || inst.impl.spec.Pure {
		return
	}
	if len(cs.logs) >= maxLogLines || cs.logB >= maxLogBytes {
		if len(cs.logs) == maxLogLines || cs.logB >= maxLogBytes {
			if n := len(cs.logs); n == 0 || cs.logs[n-1].Text != "...log truncated" {
				cs.logs = append(cs.logs, LogLine{Level: "warn", Text: "...log truncated"})
			}
		}
		return
	}
	parts := make([]string, len(c.Arguments))
	for i, a := range c.Arguments {
		parts[i] = fmtLogValue(a)
	}
	text := strings.Join(parts, " ")
	if len(text) > maxLogLineBytes {
		text = text[:maxLogLineBytes] + "..."
	}
	cs.logB += len(text)
	cs.logs = append(cs.logs, LogLine{Level: level, Text: text})
}

func fmtLogValue(v goja.Value) string {
	if v == nil || goja.IsUndefined(v) {
		return "undefined"
	}
	if goja.IsNull(v) {
		return "null"
	}
	ex := v.Export()
	switch x := ex.(type) {
	case string:
		return x
	case map[string]any, []any:
		if b, err := json.Marshal(x); err == nil {
			return string(b)
		}
	}
	return v.String()
}
