package script

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/dop251/goja"
)

// modSet holds the per-runtime host modules. They are built once per runtime
// and read the current call from instance.cur, so they are only valid while a
// call is running (stale references throw).
type modSet struct {
	data, query, ui, kv *goja.Object
	notify, enter, exit goja.Value
	log                 goja.Value
	denied              map[string]goja.Value // name -> accessor getter / stub that throws
}

var capByName = map[string]Capability{
	"data": CapDataRead, "query": CapQuery, "notify": CapNotify,
	"enter": CapTrade, "exit": CapTrade, "ui": CapUI, "kv": CapKV,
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
	case !inst.impl.capSet[c]:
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
	if cs == nil || !cs.eff[c] {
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

func (inst *instance) buildCtx(cs *callState, p *Program) *goja.Object {
	rt := inst.rt
	if inst.mod == nil {
		inst.mod = inst.buildMods()
	}
	m := inst.mod
	ctx := rt.NewObject()
	for k, v := range cs.in.Input {
		_ = ctx.Set(k, v)
	}
	params := map[string]any{}
	for k, v := range p.Meta.Params {
		params[k] = cloneAny(v)
	}
	for k, v := range cs.in.Params {
		params[k] = cloneAny(v)
	}
	state := cs.in.State
	if state == nil {
		state = map[string]any{}
	}
	_ = ctx.Set("params", params)
	_ = ctx.Set("state", state)
	_ = ctx.Set("asof", cs.asof)
	_ = ctx.Set("backtest", cs.in.Backtest)
	_ = ctx.Set("slot", string(p.Meta.Slot))
	_ = ctx.Set("script", map[string]any{"name": p.Meta.Name, "version": p.Meta.Version, "hash": p.Hash})
	if inst.impl.spec.Pure {
		_ = ctx.Set("log", rt.ToValue(func(goja.FunctionCall) goja.Value { return goja.Undefined() }))
	} else {
		_ = ctx.Set("log", m.log)
	}
	bind := func(name string, v goja.Value) {
		if cs.eff[capByName[name]] {
			_ = ctx.Set(name, v)
			return
		}
		if name == "notify" || name == "enter" || name == "exit" {
			_ = ctx.Set(name, m.denied[name])
			return
		}
		_ = ctx.DefineAccessorProperty(name, m.denied[name], nil, goja.FLAG_FALSE, goja.FLAG_TRUE)
	}
	bind("data", m.data)
	bind("query", m.query)
	bind("notify", m.notify)
	bind("enter", m.enter)
	bind("exit", m.exit)
	bind("ui", m.ui)
	bind("kv", m.kv)
	return ctx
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
	}
	if len(cs.notes) >= maxEffects {
		inst.fatal(limitErr("notifications", maxEffects))
	}
	cs.notes = append(cs.notes, n)
	return goja.Undefined()
}

func (inst *instance) intentFn(c goja.FunctionCall, action string) goja.Value {
	cs := inst.need(CapTrade)
	if !cs.dry && cs.in.Providers.Intents == nil {
		inst.throw(inst.capErr(CapTrade, true))
	}
	a := inst.argMap(c, 0)
	it := Intent{Action: action, Symbol: strOf(a, "symbol"), Side: strOf(a, "side"), Tag: strOf(a, "tag")}
	if it.Symbol == "" {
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
		if k == "symbol" || k == "side" || k == "tag" {
			continue
		}
		if it.Args == nil {
			it.Args = map[string]any{}
		}
		it.Args[k] = v
	}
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
	cs.kvOps = append(cs.kvOps, kvOp{key: k, val: clean})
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
	cs.kvOps = append(cs.kvOps, kvOp{key: k, delete: true})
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
