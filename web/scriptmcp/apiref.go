package scriptmcp

import (
	"context"
	"strings"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/mcp"
)

// capabilityDocs explains each capability. A test asserts every capability
// used by a slot ceiling is described, so a new capability cannot ship silent.
var capabilityDocs = map[script.Capability]string{
	script.CapDataRead: "read-only series, symbols and volume rankings (clamped to ctx.asof, never downloading); signal scripts also get the public ticker and funding rate",
	script.CapQuery:    "read-only positions, orders and balance",
	script.CapNotify:   "send notifications (ctx.notify); captured, not sent, in script_run",
	script.CapTrade:    "submit trade INTENTS (ctx.enter/ctx.exit, and ctx.setStop in signal scripts); never executes directly and needs confirmation to activate",
	script.CapUI:       "display commands (navigate, watchlist, overlays); never trades",
	script.CapKV:       "per-script persistent key/value",
	script.CapNet:      "allow-listed HTTP; never granted by script_run",
}

type apiRefArgs struct {
	Slot            string `json:"slot,omitempty" jsonschema:"Only this slot; also includes its examples"`
	IncludeExamples bool   `json:"include_examples,omitempty" jsonschema:"Include runnable examples for all slots"`
}

func (t toolset) apiRef(_ context.Context, a apiRefArgs, _ *mcp.Source) (any, error) {
	eng := Engine(realEngine{})
	if e := t.get(); e != nil {
		eng = e.engine()
	}
	specs := eng.Specs()
	if a.Slot != "" {
		var one []script.SlotSpec
		for _, s := range specs {
			if string(s.Slot) == a.Slot {
				one = append(one, s)
			}
		}
		if len(one) == 0 {
			return nil, invalid("slot", "unknown slot "+a.Slot)
		}
		specs = one
	}
	common := ""
	if len(specs) > 1 {
		common = commonPrefix(specs)
	}
	slots := make([]map[string]any, 0, len(specs))
	caps := map[script.Capability]bool{}
	for _, s := range specs {
		for _, c := range s.Allowed {
			caps[c] = true
		}
		slots = append(slots, map[string]any{
			"slot": s.Slot, "entry": s.Entry, "allowed_capabilities": s.Allowed,
			"default_timeout_ms": s.Timeout.Milliseconds(), "pure": s.Pure,
			"input": strings.TrimPrefix(s.InputDoc, common), "output": s.OutputDoc,
		})
	}
	capList := []map[string]any{}
	for _, c := range []script.Capability{script.CapDataRead, script.CapQuery, script.CapNotify, script.CapTrade, script.CapUI, script.CapKV, script.CapNet} {
		if caps[c] {
			capList = append(capList, map[string]any{"capability": c, "doc": capabilityDocs[c]})
		}
	}
	out := map[string]any{
		"api_version":  "script/v1",
		"slots":        slots,
		"capabilities": capList,
		"limits": map[string]any{"sync_budget_ms": SyncBudget.Milliseconds(), "max_result_bytes": MaxResultBytes,
			"max_source_bytes": MaxSourceBytes, "max_log_lines": maxLogLines, "agent_tool_calls_per_request": 12},
		"rules": []string{
			"Declare `const meta = {name, slot, capabilities, params}` with literal values; capabilities must be a subset of the slot ceiling.",
			"Define the slot's fixed entry function globally. No require/import, files, timers, eval or network.",
			"Keep cross-call state in ctx.state, never in top-level variables.",
			"script_run is a dry run: notifications, intents and UI commands are captured, never sent.",
			"State changes (put_script, activate_script, rollback_script, disable_script) need an idempotency_key; activation may return confirmation_required or forbidden. On a live bot activating a signal script starts it (symbols+timeframes or cron; carrier and max_cost when it trades; tick_ms for onTick, order_events for onOrder).",
			"Stops of signal scripts are software stops of the bot: they do not protect a position while the bot is down.",
		},
		"workflow": []string{
			"1. script_api_ref (once)  2. script_run with source (validates and trial-runs)  3. fix using error.hint and re-run",
			"4. put_script  5. activate_script (follow confirmation_required if returned)  6. get_script_runs to watch it",
		},
	}
	if common != "" {
		out["ctx_common"] = common
	}
	if a.Slot != "" || a.IncludeExamples {
		out["examples"] = examplesFor(a.Slot)
	}
	return out, nil
}

// commonPrefix returns the longest shared InputDoc prefix ending at a line
// boundary, so the common ctx description is sent once.
func commonPrefix(specs []script.SlotSpec) string {
	p := specs[0].InputDoc
	for _, s := range specs[1:] {
		n := 0
		for n < len(p) && n < len(s.InputDoc) && p[n] == s.InputDoc[n] {
			n++
		}
		p = p[:n]
	}
	if i := strings.LastIndex(p, "\n"); i >= 0 {
		return p[:i+1]
	}
	return ""
}

// Example is one runnable script.
type Example struct {
	Slot        script.Slot `json:"slot"`
	Name        string      `json:"name"`
	Description string      `json:"description"`
	Source      string      `json:"source"`
}

func examplesFor(slot string) []Example {
	if slot == "" {
		return Examples
	}
	var out []Example
	for _, e := range Examples {
		if string(e.Slot) == slot {
			out = append(out, e)
		}
	}
	return out
}

// Examples are compiled by tests against the real engine so they cannot rot.
var Examples = []Example{
	{Slot: script.SlotResearch, Name: "top_volume", Description: "Top 5 symbols by 30 day quote volume",
		Source: `const meta = {name: 'top_volume', slot: 'research', capabilities: ['data.read'], params: {days: 30, topN: 5}};
function run(ctx) {
  const ranked = ctx.data.rankByVolume({days: ctx.params.days, topN: ctx.params.topN});
  return {columns: ['rank', 'symbol', 'volume'], rows: ranked.map(r => [r.rank, r.symbol, r.value])};
}`},
	{Slot: script.SlotResearch, Name: "rsi_below", Description: "Mark bars where a 14 period RSI falls below a threshold",
		Source: `const meta = {name: 'rsi_below', slot: 'research', capabilities: ['data.read'], params: {symbol: 'BTC/USDT', tf: '1h', n: 14, low: 30}};
function run(ctx) {
  const p = ctx.params;
  const rows = ctx.data.series({symbol: p.symbol, tf: p.tf, limit: 500}).rows;
  const hits = [];
  let gain = 0, loss = 0;
  for (let i = 1; i < rows.length; i++) {
    const d = rows[i].close - rows[i - 1].close;
    gain = (gain * (p.n - 1) + Math.max(d, 0)) / p.n;
    loss = (loss * (p.n - 1) + Math.max(-d, 0)) / p.n;
    const rsi = loss === 0 ? 100 : 100 - 100 / (1 + gain / loss);
    if (i >= p.n && rsi < p.low) hits.push({time: rows[i].time, rsi: Math.round(rsi * 10) / 10});
  }
  return {columns: ['time', 'rsi'], rows: hits.map(h => [h.time, h.rsi]), notes: hits.length + ' bars below ' + p.low};
}`},
	{Slot: script.SlotFilter, Name: "keep_btc_eth", Description: "Keep only BTC and ETH quoted pairs, ranked by name",
		Source: `const meta = {name: 'keep_btc_eth', slot: 'filter'};
function filter(ctx) {
  const names = ctx.pairs.map(p => (typeof p === 'string' ? p : p.symbol));
  return names.filter(s => s.startsWith('BTC/') || s.startsWith('ETH/')).sort();
}`},
	{Slot: script.SlotSignal, Name: "price_alert", Description: "Notify when the closed bar is below a price (notify only, no trading)",
		Source: `const meta = {name: 'price_alert', slot: 'signal', capabilities: ['notify'], params: {below: 1}};
function onBar(ctx) {
  if (ctx.bar && ctx.bar.close < ctx.params.below) {
    ctx.notify('info', ctx.symbol + ' closed at ' + ctx.bar.close);
  }
}`},
	{Slot: script.SlotEntryFilter, Name: "allow_all", Description: "Pure statarb entry filter that allows every entry",
		Source: `const meta = {name: 'allow_all', slot: 'entry_filter'};
function allow(ctx) { return true; }`},
}
