# banbot Script Engine Reference (AI Edition)

Banbot embeds a sandboxed JavaScript engine (goja) so a user or Agent can run small pieces of logic without recompiling. Every integration point is a **slot** with a fixed entry function, input/output contract and capability ceiling. The Go host grants capabilities; a script can never raise its own.

## 0. Agent workflow (fits the 12 tool calls per browser request)
1. `script_api_ref` once (or `get_kb script`) for the current slot contracts.
2. `script_run` with `source`: validates AND trial-runs in one call (dry run: notifications, trade intents and UI commands are captured, never sent). On failure read `error.hint` and `suggestion`, fix, and resend the complete source.
3. `put_script {name, source, idempotency_key}` appends an immutable version and returns `version` and `hash`.
4. `activate_script`. The response may be `confirmation_required` (show the preview to the user, then repeat with `confirm_fingerprint` on research nodes) or `forbidden` with `blocked_why`. On live nodes a confirmation-required change becomes a pending approval (`approval_id`) that only a human can approve in the dashboard with a password; you cannot approve it. Never retry with new keys to get around it. A signal script is activated with its triggers: `symbols`+`timeframes` (default meta.timeframes/subs) or `cron` (`onBar`), `tick_ms` >= 1000 (`onTick`), `order_events` (`enter_fill`/`exit_fill`/`enter_rejected`, `onOrder`); entries and triggers must match one to one. A trading script also takes `carrier` and `max_cost`. On a live node a paired key also needs an approval rule that allows `script_change`.
5. `get_script_runs` to watch results. `rollback_script {to_version}` or `disable_script` to back out.
Use `script_validate` only for a static check, `list_scripts` / `get_script` / `get_script_history` to inspect.

## 1. Script shape
```js
const meta = {name: 'my_script', slot: 'research', capabilities: ['data.read'], params: {days: 30}};
function run(ctx) { /* ... */ }
```
- `meta` is a top-level `const` with literal values only (read without running host code). Fields: `name`, `slot`, `capabilities`, `params`, `doc`, `timeframes`, `warmup`, `subs`, `version`, `stateVersion`.
- Declare every needed capability in `meta.capabilities`; the effective set is host grant ∩ slot ceiling ∩ meta.
- Keep cross-call state in `ctx.state`; top-level variables are not shared between pooled runtimes.

## 2. Slot and ctx API reference (generated from the engine)
<!-- script-api-ref -->

## 3. Sandbox limits and forbidden items
- Strict mode; `eval`, `Function` constructor, `require`/`import`, files, processes, environment, timers and direct network access are unavailable. There is no SQL handle.
- Per-call time budget by slot (see table). `script_run` runs research/ui scripts for up to about 8 s and 1 MiB of result; larger runs return a structured `limit` and a `task_id` (or `unavailable` when task mode is missing). Use `async: true` to force a task.
- Effects (notifications, intents, UI commands, KV writes) are limited to 100 per call; logs to 200 lines / 16 KiB. Source is limited to 256 KiB, results to 1 MiB.
- signal/research/ui/filter also have a memory limit (process heap growth, 256 MiB by default; exceeding it returns `limit`). Signal entries pass the robot's AI advice gate too; a refusal arrives as `enter_rejected` in `onOrder`.
- Data reads are clamped to `ctx.asof` (no look-ahead), never trigger downloads, and fail with `data_missing` when local data is absent: download via `submit_data_download`, wait, rerun.
- `Math.random` is deterministic per seed and `Date.now()` equals `ctx.asof`. Never use them to derive real-time behavior.
- `trade` only produces intents. dry_run/paper needs confirmation; on a **real account** it is blocked (`forbidden` with `blocked_why`) unless a human-approved pre-authorization rule covers the exact script hash (activation still needs confirmation), `api_server.mcp.allow_real_account` is true and the kill switch is off.
- Pre-authorization flow: `put_script` -> `script_run` -> `propose_script_preauth {script, hash, symbols, carrier, max_cost, daily_max_notional, daily_max_count, valid_hours (<=168), reduce_only?}`. It only creates a pending proposal. Restate the script, hash, symbols, per-order and daily limits and validity to the user, ask an administrator to approve it in the dashboard (password), then wait. Only afterwards call `activate_script`, which again needs human approval. `list_script_preauth` shows rules and today's usage; `revoke_script_preauth` revokes at any time. A changed script hash invalidates the rule (propose again). Refused or over-limit intents are not script failures and never trigger a rollback; after a kill switch trip script trading stays paused until a human resumes it in the dashboard.

## 4. Runnable examples
Research: top 5 symbols by 30 day volume.
```js
const meta = {name: 'top_volume', slot: 'research', capabilities: ['data.read'], params: {days: 30, topN: 5}};
function run(ctx) {
  const ranked = ctx.data.rankByVolume({days: ctx.params.days, topN: ctx.params.topN});
  return {columns: ['rank', 'symbol', 'volume'], rows: ranked.map(r => [r.rank, r.symbol, r.value])};
}
```
Research: bars where RSI falls below a threshold.
```js
const meta = {name: 'rsi_below', slot: 'research', capabilities: ['data.read'], params: {symbol: 'BTC/USDT', tf: '1h', n: 14, low: 30}};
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
}
```
Filter: keep BTC and ETH pairs.
```js
const meta = {name: 'keep_btc_eth', slot: 'filter'};
function filter(ctx) {
  const names = ctx.pairs.map(p => (typeof p === 'string' ? p : p.symbol));
  return names.filter(s => s.startsWith('BTC/') || s.startsWith('ETH/')).sort();
}
```
Signal: notify when a closed bar is below a price (notify only).
```js
const meta = {name: 'price_alert', slot: 'signal', capabilities: ['notify'], params: {below: 1}};
function onBar(ctx) {
  if (ctx.bar && ctx.bar.close < ctx.params.below) {
    ctx.notify('info', ctx.symbol + ' closed at ' + ctx.bar.close);
  }
}
```
Entry filter (pure): allow every entry.
```js
const meta = {name: 'allow_all', slot: 'entry_filter'};
function allow(ctx) { return true; }
```

## 5. Common errors and fixes
| `error.kind` | Meaning | Fix |
|---|---|---|
| `syntax` | Parse error at `line`/`col` | Fix and resend the whole source |
| `meta` | `const meta` missing, not literal, wrong slot or entry | Declare `const meta = {...}` with literals and define the slot entry function |
| `capability` | Capability outside the slot ceiling, or used but not declared | Declare it in `meta.capabilities`, or remove it if the slot does not allow it |
| `output` | Return value violates the slot output contract | Return the shape in the slot table above |
| `timeout` | Exceeded the time budget | Reduce range or per-bar work; research may use `async: true` |
| `data_missing` | Local data absent for symbol/timeframe/range | Download, wait for the task, rerun |
| `limit` | Too many rows, effects, logs or result bytes | Aggregate in the script; narrow the range |
| `runtime` | Exception in the script | Read `message`/`line`, guard `null` fields (custom columns may be NULL) |
Tool errors: `forbidden` = level too low or blocked operation; `conflict` = idempotency key reused with different parameters; `unavailable` = feature or approval path not configured on this node.
