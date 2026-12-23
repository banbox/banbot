package script

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"time"
)

// ScoredSymbol is one item of a normalized filter result. Scored=false means
// the script returned a plain string list and the order is the ranking.
type ScoredSymbol struct {
	Symbol string  `json:"symbol"`
	Score  float64 `json:"score,omitempty"`
	Scored bool    `json:"scored,omitempty"`
}

// PortfolioWeights is the normalized output of the portfolio slot.
type PortfolioWeights struct {
	Weights map[string]float64 `json:"weights"`
}

const ctxCommonDoc = `通用 ctx 字段（所有 slot）：
- ctx.params：meta.params 被调用方 params 覆盖后的只读副本（可随意读，修改不会持久）。
- ctx.state：宿主为该脚本实例持久化的普通对象；脚本要跨调用保存状态只能写这里，禁止依赖顶层 let/var（池化运行时之间不共享，也不保证复用）。
- ctx.asof：逻辑时钟（毫秒）。Date.now()/new Date() 与之相同；Math.random 是确定性的（由宿主 seed 决定）。
- ctx.log(...) / console.log(...)：收集到返回的 logs（有条数/字节上限；entry_filter/portfolio 为纯函数，日志被丢弃）。
- 未获授权的模块访问会抛出 "capability not granted: xxx"；有效能力 = 宿主授予 ∩ slot 上限 ∩ meta.capabilities，务必在 meta.capabilities 中声明所需能力。
- 脚本为严格模式，eval 与 Function 构造器被禁用，没有 require/import/网络/文件/定时器。
模块（按能力出现）：
- data.read：ctx.data.series({symbol?, tf, source?, exchange?, market?, start?, end?, limit?, fields?}) → {rows:[{...}], truncated, next_cursor}（行为 map，自定义字段与 null 原样保留；end 被宿主钳制到 asof，不会触发下载，缺数据抛 data_missing）；ctx.data.symbols({exchange?,market?,quote?,limit?}) → [{exchange,market,symbol,sid}]；ctx.data.rankByVolume({exchange?,market?,days,topN}) → [{symbol,value,rank}]。
- query：ctx.query.positions(account?) / ctx.query.orders({...}) / ctx.query.balance(account?)，均只读。
- notify：ctx.notify(level, msg, fields?)，level 为 info|warn|error。
- trade：ctx.enter({symbol?, side:'long'|'short', tag?, stopLossPct?, takeProfitPct?, leverage?, ...}) 与 ctx.exit({symbol?, side?, tag?, ...}) 只产生"交易意图"，由宿主决定是否执行。
- ui：ctx.ui.navigate({symbol,tf,ts?}) / setWatchlist(symbols[]) / addOverlay({...}) / highlight({...}) / clear({id?})。
- kv：ctx.kv.get(key) / set(key,value) / delete(key)，每个脚本独立持久化；调用成功后才真正写入。
`

// StrategyEntries returns the callbacks of the strategy slot, the single list of entry names: the engine looks
// them up in a program and the strategy adapter (script/stratjs) binds the ones a program defines.
func StrategyEntries() []string { return slices.Clone(strategyEntries) }

var strategyEntries = []string{"onData", "onBar", "onInfoBar", "onCheckExit", "onOrder", "migrate"}

var slotSpecs = buildSlotSpecs()

// slotOrder is the stable listing order of slots (Specs, trailer probe list).
var slotOrder = []Slot{SlotResearch, SlotUI, SlotFilter, SlotSignal, SlotStrategy, SlotEntryFilter, SlotPortfolio}

// allEntries is the union of every slot's entry names in slotOrder order.
var allEntries = func() []string {
	var list []string
	seen := map[string]bool{}
	for _, sl := range slotOrder {
		for _, n := range slotSpecs[sl].Entries() {
			if !seen[n] {
				seen[n] = true
				list = append(list, n)
			}
		}
	}
	return list
}()

// Entries returns every entry function name a program of this slot may define:
// the strategy callbacks for the strategy slot, otherwise the single Entry.
func (s SlotSpec) Entries() []string {
	if s.Slot == SlotStrategy {
		return strategyEntries
	}
	return []string{s.Entry}
}

// IsEntry reports whether name is a valid entry of the slot.
func (s SlotSpec) IsEntry(name string) bool {
	if s.Slot == SlotStrategy {
		return slices.Contains(strategyEntries, name)
	}
	return name == s.Entry
}

func buildSlotSpecs() map[Slot]SlotSpec {
	m := map[Slot]SlotSpec{}
	add := func(s SlotSpec) {
		for _, c := range s.Allowed {
			s.allowMask |= capBit(c)
		}
		m[s.Slot] = s
	}
	add(SlotSpec{
		Slot: SlotResearch, Entry: "run", Timeout: 10 * time.Second,
		Allowed: []Capability{CapDataRead, CapQuery, CapKV},
		InputDoc: ctxCommonDoc + `research 入口：function run(ctx)，一次性分析。
ctx 另含调用方给的输入字段（如 ctx.input 等，由宿主决定）。`,
		OutputDoc: `返回统一结果协议对象（均可选）：{columns:[string], rows:[[..]|{..}], series:[{name,points|values}], symbols:[string|{symbol,..}], markers:[{..}], overlays:[{..}], notes:string|[string]}。
也可直接返回对象数组（自动作为 rows，columns 取首行键的字典序）。必须可 JSON 序列化，结果上限 1MiB。
最小示例：
const meta = {name:'top_vol', slot:'research', capabilities:['data.read']};
function run(ctx){ const r = ctx.data.rankByVolume({days:30, topN:5}); return {columns:['symbol','value'], rows:r.map(x=>[x.symbol,x.value])}; }`,
		NormalizeOutput: normalizeResultProtocol,
	})
	add(SlotSpec{
		Slot: SlotUI, Entry: "run", Timeout: 5 * time.Second,
		Allowed:  []Capability{CapDataRead, CapQuery, CapUI},
		InputDoc: ctxCommonDoc + `ui 入口：function run(ctx)，一次性运行，结果与 ctx.ui.* 命令推送到页面。`,
		OutputDoc: `同 research 的结果协议（columns/rows/series/symbols/markers/overlays/notes）。
最小示例：
const meta = {name:'mark_low', slot:'ui', capabilities:['data.read','ui']};
function run(ctx){ ctx.ui.navigate({symbol:'BTC/USDT', tf:'1h'}); return {markers:[{ts:ctx.asof, text:'here'}]}; }`,
		NormalizeOutput: normalizeResultProtocol,
	})
	add(SlotSpec{
		Slot: SlotFilter, Entry: "filter", Timeout: 5 * time.Second,
		Allowed:  []Capability{CapDataRead, CapQuery},
		InputDoc: ctxCommonDoc + `filter 入口：function filter(ctx)。ctx.pairs（候选品种数组，元素为字符串或对象）由宿主提供。同一 ctx.asof 必须输出确定。`,
		OutputDoc: `返回 string[]（顺序即排名）或 [{symbol:string, score:number}]（score 为有限数值）。
最小示例：
const meta = {name:'keep_btc', slot:'filter'};
function filter(ctx){ return ctx.pairs.filter(p => String(p.symbol||p).startsWith('BTC')).map(p => p.symbol||p); }`,
		NormalizeOutput: normalizeFilter,
	})
	add(SlotSpec{
		Slot: SlotSignal, Entry: "onBar", Timeout: 2 * time.Second,
		Allowed: []Capability{CapDataRead, CapQuery, CapNotify, CapTrade, CapKV},
		InputDoc: ctxCommonDoc + `signal 入口：function onBar(ctx)，在 bar 收盘后周期触发。ctx.symbol/ctx.tf/ctx.bar/ctx.bars 等由宿主提供，只含已收盘数据；ctx.bars 的根数为 meta.warmup（<=1000）。
- ctx.enter 只接受 symbol、side、tag(忽略)、cost(不超过 max_cost)、limit、stopLoss/takeProfit(价格)、stopLossPct/takeProfitPct(相对限价或现价的价格幅度，0~1，不能与对应价格同时给出)；ctx.exit 只接受 symbol、side、tag。其他参数（如 leverage）使该意图被拒绝；止损无法设置时不开仓。
- ctx.ta：方法与策略脚本相同（sma/ema/rsi/atr/macd/boll/cross/get…），在 ctx.bars 上计算末根的值，历史不足返回 NaN（按需调大 meta.warmup）。
- ctx.query（能力 query，仅本账户）：positions() → [{id,symbol,short,strategy,enterPrice,amount,enterAt,profitRate(含杠杆，未成交为 null),profit,leverage,stopPrice(0 表示无)}]；orders({...})；balance() → {account,base,items:[{currency,total,free,used}]}。
- ctx.kv（能力 kv）：按脚本持久化，热更新与重启后保留，停用脚本时删除；最多 1000 个键。`,
		OutputDoc: `可返回 undefined；效应通过 ctx.notify / ctx.enter / ctx.exit 产生。
最小示例：
const meta = {name:'rsi_alert', slot:'signal', capabilities:['notify']};
function onBar(ctx){ if (ctx.bar && ctx.bar.close < 1) ctx.notify('info', 'low price ' + ctx.symbol); }`,
		NormalizeOutput: passThrough,
	})
	add(SlotSpec{
		Slot: SlotStrategy, Entry: "onBar", Timeout: 500 * time.Millisecond,
		Allowed:  []Capability{CapDataRead, CapQuery, CapNotify, CapTrade, CapKV},
		InputDoc: ctxCommonDoc + `strategy 入口：onBar(ctx) 或 onData(ctx)（二选一，互斥），可选 onOrder(ctx)（ctx.order 为订单变化）。ctx.bar 为当前 K 线 map（自定义列保留，缺失为 null），ctx.symbol/ctx.tf 由宿主提供；ctx.ta 可由宿主注入指标函数。`,
		OutputDoc: `返回 undefined；开平仓用 ctx.enter / ctx.exit 产生意图；状态只放 ctx.state。
最小示例：
const meta = {name:'ma_cross', slot:'strategy', capabilities:['trade'], timeframes:['1h'], warmup:30};
function onBar(ctx){ const s = ctx.state; s.n = (s.n||0)+1; if (s.n === 1) ctx.enter({side:'long', tag:'first'}); }`,
		NormalizeOutput: passThrough,
	})
	add(SlotSpec{
		Slot: SlotEntryFilter, Entry: "allow", Timeout: 200 * time.Millisecond, Pure: true,
		Allowed:  []Capability{CapDataRead},
		InputDoc: ctxCommonDoc + `entry_filter 入口：function allow(ctx)，统计套利入场前过滤，纯函数（无日志/通知/交易/kv/net）。ctx 含 pair 与统计量，由宿主提供。`,
		OutputDoc: `必须返回 boolean：true 允许入场。
最小示例：
const meta = {name:'allow_all', slot:'entry_filter'};
function allow(ctx){ return true; }`,
		NormalizeOutput: normalizeBool,
	})
	add(SlotSpec{
		Slot: SlotPortfolio, Entry: "build", Timeout: time.Second, Pure: true,
		Allowed:  []Capability{CapDataRead},
		InputDoc: ctxCommonDoc + `portfolio 入口：function build(ctx)，多因子组合构建，纯函数，必须确定性。ctx.scores/ctx.universe 等由宿主提供。`,
		OutputDoc: `返回 {weights:{symbol:number}}，权重必须为有限数值。
最小示例：
const meta = {name:'equal_w', slot:'portfolio'};
function build(ctx){ const w = {}; (ctx.universe||[]).forEach(s => w[s] = 1/ctx.universe.length); return {weights:w}; }`,
		NormalizeOutput: normalizePortfolio,
	})
	return m
}

// Spec returns the fixed contract of a slot.
func Spec(s Slot) (SlotSpec, bool) {
	sp, ok := slotSpecs[s]
	return sp, ok
}

// Specs returns all slot contracts in a stable order.
func Specs() []SlotSpec {
	out := make([]SlotSpec, 0, len(slotOrder))
	for _, s := range slotOrder {
		out = append(out, slotSpecs[s])
	}
	return out
}

func (s SlotSpec) allows(c Capability) bool {
	return s.allowMask&capBit(c) != 0
}

// capMask is a bit set of Capabilities; the per-call effective set is a mask so
// the hot path allocates no map.
type capMask uint8

func capBit(c Capability) capMask {
	switch c {
	case CapDataRead:
		return 1 << 0
	case CapQuery:
		return 1 << 1
	case CapNotify:
		return 1 << 2
	case CapTrade:
		return 1 << 3
	case CapUI:
		return 1 << 4
	case CapKV:
		return 1 << 5
	case CapNet:
		return 1 << 6
	}
	return 0
}

func outErr(msg, hint string) error {
	return &ScriptError{Kind: "output", Message: msg, Hint: hint}
}

func passThrough(raw any) (any, error) { return raw, nil }

func normalizeBool(raw any) (any, error) {
	b, ok := raw.(bool)
	if !ok {
		return nil, outErr(fmt.Sprintf("allow must return boolean, got %s", typeName(raw)), "改为 return true 或 return false")
	}
	return b, nil
}

func normalizeFilter(raw any) (any, error) {
	arr, ok := raw.([]any)
	if !ok {
		return nil, outErr(fmt.Sprintf("filter must return an array, got %s", typeName(raw)),
			"返回 string[] 或 [{symbol, score}]")
	}
	out := make([]ScoredSymbol, 0, len(arr))
	for i, it := range arr {
		switch v := it.(type) {
		case string:
			if v == "" {
				return nil, outErr(fmt.Sprintf("item %d is an empty string", i), "品种名不能为空")
			}
			out = append(out, ScoredSymbol{Symbol: v})
		case map[string]any:
			sym, _ := v["symbol"].(string)
			if sym == "" {
				return nil, outErr(fmt.Sprintf("item %d has no string 'symbol'", i), "元素形如 {symbol:'BTC/USDT', score:1.2}")
			}
			sc, hasScore := v["score"]
			if !hasScore || sc == nil {
				out = append(out, ScoredSymbol{Symbol: sym})
				continue
			}
			f, ok := toFinite(sc)
			if !ok {
				return nil, outErr(fmt.Sprintf("item %d score is not a finite number", i), "score 必须是有限数值（非 NaN/Infinity）")
			}
			out = append(out, ScoredSymbol{Symbol: sym, Score: f, Scored: true})
		default:
			return nil, outErr(fmt.Sprintf("item %d must be string or {symbol,score}, got %s", i, typeName(it)), "返回 string[] 或 [{symbol, score}]")
		}
	}
	return out, nil
}

func normalizePortfolio(raw any) (any, error) {
	m, ok := raw.(map[string]any)
	if !ok {
		return nil, outErr(fmt.Sprintf("build must return an object, got %s", typeName(raw)), "返回 {weights:{symbol:number}}")
	}
	wr, ok := m["weights"].(map[string]any)
	if !ok {
		return nil, outErr("missing object field 'weights'", "返回 {weights:{'BTC/USDT':0.5}}")
	}
	keys := make([]string, 0, len(wr))
	for k := range wr {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	w := make(map[string]float64, len(wr))
	for _, k := range keys {
		f, ok := toFinite(wr[k])
		if !ok {
			return nil, outErr(fmt.Sprintf("weight of %q is not a finite number", k), "权重必须是有限数值（非 NaN/Infinity/null）")
		}
		w[k] = f
	}
	return &PortfolioWeights{Weights: w}, nil
}

var resultProtocolKeys = map[string]string{
	"columns": "array", "rows": "array", "series": "array", "symbols": "array",
	"markers": "array", "overlays": "array", "notes": "notes",
}

func normalizeResultProtocol(raw any) (any, error) {
	if arr, ok := raw.([]any); ok { // shorthand: array of objects -> rows
		cols := map[string]struct{}{}
		for _, it := range arr {
			if m, ok := it.(map[string]any); ok {
				for k := range m {
					cols[k] = struct{}{}
				}
			}
		}
		names := make([]string, 0, len(cols))
		for k := range cols {
			names = append(names, k)
		}
		sort.Strings(names)
		raw = map[string]any{"columns": toAnySlice(names), "rows": arr}
	}
	m, ok := raw.(map[string]any)
	if !ok {
		return nil, outErr(fmt.Sprintf("run must return an object or array, got %s", typeName(raw)),
			"返回 {columns, rows, series, symbols, markers, overlays, notes}")
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		kind, known := resultProtocolKeys[k]
		if !known {
			return nil, outErr(fmt.Sprintf("unknown result field %q", k),
				"允许的字段：columns, rows, series, symbols, markers, overlays, notes")
		}
		if v == nil {
			continue
		}
		switch kind {
		case "array":
			if _, ok := v.([]any); !ok {
				return nil, outErr(fmt.Sprintf("field %q must be an array, got %s", k, typeName(v)), "把 "+k+" 改为数组")
			}
		case "notes":
			switch n := v.(type) {
			case string:
				v = []any{n}
			case []any:
			default:
				return nil, outErr("field \"notes\" must be string or string[]", "notes 用字符串或字符串数组")
			}
		}
		out[k] = v
	}
	if cols, ok := out["columns"].([]any); ok {
		for _, c := range cols {
			if _, ok := c.(string); !ok {
				return nil, outErr("columns must be strings", "columns 形如 ['symbol','value']")
			}
		}
	}
	return out, nil
}

func toAnySlice(ss []string) []any {
	out := make([]any, len(ss))
	for i, s := range ss {
		out[i] = s
	}
	return out
}

func toFinite(v any) (float64, bool) {
	var f float64
	switch n := v.(type) {
	case float64:
		f = n
	case float32:
		f = float64(n)
	case int:
		f = float64(n)
	case int32:
		f = float64(n)
	case int64:
		f = float64(n)
	default:
		return 0, false
	}
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

func typeName(v any) string {
	switch v.(type) {
	case nil:
		return "undefined/null"
	case bool:
		return "boolean"
	case string:
		return "string"
	case float64, int64, int, float32, int32:
		return "number"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	}
	return fmt.Sprintf("%T", v)
}
