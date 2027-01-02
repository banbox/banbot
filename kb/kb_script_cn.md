# banbot 脚本引擎参考（AI 版）

banbot 内嵌沙箱化的 JavaScript 引擎（goja），用户或 Agent 无需重新编译即可运行小段逻辑。每个接入点是一个**槽位（slot）**，有固定入口函数、输入输出契约和能力上限。能力由 Go 宿主授予，脚本不能自行提权。

## 0. Agent 工作流（适配浏览器助手单请求最多 12 次工具调用）
1. 调一次 `script_api_ref`（或 `get_kb script`）获取最新槽位契约。
2. `script_run` 传 `source`：一次完成校验和试跑（dry run：通知、交易意图、UI 命令只捕获不发送）。失败时读 `error.hint` 与 `suggestion`，修正后重发完整源码。
3. `put_script {name, source, idempotency_key}` 追加不可变版本，返回 `version` 与 `hash`。
4. `activate_script`。可能返回 `confirmation_required`（把预览展示给用户，研究端经用户同意后带 `confirm_fingerprint` 重发）或带 `blocked_why` 的 `forbidden`。实盘上需要确认的操作会生成待批准项（返回 `approval_id`），只有人在 dashboard 输入密码才能批准，你不能自批；不要换新 key 绕过。signal 槽启用须带触发器：`symbols`+`timeframes`（缺省 meta.timeframes/subs）或 `cron`（`onBar`）、`tick_ms`≥1000（`onTick`）、`order_events`（`enter_fill`/`exit_fill`/`enter_rejected`，`onOrder`），入口与触发器须一一匹配；交易脚本另带 `carrier`、`max_cost`。实盘上配对密钥还需允许 `script_change` 的审批规则。
5. `get_script_runs` 观察结果；`rollback_script {to_version}` 或 `disable_script` 回退。
`script_validate` 仅做静态检查；`list_scripts` / `get_script` / `get_script_history` 用于查看。

## 1. 脚本结构
```js
const meta = {name: 'my_script', slot: 'research', capabilities: ['data.read'], params: {days: 30}};
function run(ctx) { /* ... */ }
```
- `meta` 是顶层 `const`，只能写字面量（读取时不执行宿主代码）。字段：`name`、`slot`、`capabilities`、`params`、`doc`、`timeframes`、`warmup`、`subs`、`version`、`stateVersion`。
- 所需能力必须写进 `meta.capabilities`；有效能力 = 宿主授予 ∩ 槽位上限 ∩ meta。
- 跨调用状态只放 `ctx.state`，顶层变量在池化运行时间不共享。

## 2. 槽位与 ctx API 参考（由引擎生成）
<!-- script-api-ref -->

## 3. 沙箱限制与禁用项
- 严格模式；没有 `eval`、`Function` 构造器、`require`/`import`、文件、进程、环境变量、定时器和直接网络访问，也拿不到 SQL 连接。
- 单次调用时间预算按槽位（见上表）。`script_run` 对 research/ui 最多同步约 8 秒、结果约 1 MiB；超限返回结构化 `limit` 与 `task_id`（无任务通道时为 `unavailable`），可用 `async: true` 直接转任务。
- 效应（通知、意图、UI 命令、KV 写）每次最多 100 条；日志最多 200 行 / 16 KiB；源码上限 256 KiB，结果上限 1 MiB。
- signal/research/ui/filter 另有内存上限（进程堆增长默认 256 MiB，超出返回 `limit`）。signal 开仓同样经机器人的 AI 建议闸门，被拒走 `onOrder` 的 `enter_rejected`。
- 数据读取被钳制到 `ctx.asof`（无前视），不会触发下载，本地缺数据抛 `data_missing`：用 `submit_data_download` 下载，等任务完成后重跑。
- `Math.random` 由 seed 决定，`Date.now()` 等于 `ctx.asof`。
- `trade` 只产生意图。dry_run/paper 激活需确认；**真实账户**默认禁止（`forbidden` + `blocked_why`），仅当人工批准的预授权规则覆盖该脚本哈希时才可激活（仍需确认），且 `api_server.mcp.allow_real_account` 须为 true、熔断未触发。
- 预授权流程：`put_script` -> `script_run` 试跑 -> `propose_script_preauth {script, hash, symbols, carrier, max_cost, daily_max_notional, daily_max_count, valid_hours(<=168), reduce_only?}`。它只生成待批准提案；你必须向用户复述脚本、哈希、品种、单笔/每日限额与有效期，请用户（管理员）在 dashboard 的脚本审批页输入密码批准，然后等待。批准后再 `activate_script`，其确认同样要人在 dashboard 批准。`list_script_preauth` 查看规则与当日用量，`revoke_script_preauth` 可随时撤销（降权）。脚本改动后哈希变化，规则自动失效，需要重新提案。超限或被拒的意图不算脚本失败，也不会触发回滚；熔断触发后脚本交易暂停，复位后仍需人在 dashboard 恢复。

## 4. 可运行样例
研究：30 天成交额前 5 的品种。
```js
const meta = {name: 'top_volume', slot: 'research', capabilities: ['data.read'], params: {days: 30, topN: 5}};
function run(ctx) {
  const ranked = ctx.data.rankByVolume({days: ctx.params.days, topN: ctx.params.topN});
  return {columns: ['rank', 'symbol', 'volume'], rows: ranked.map(r => [r.rank, r.symbol, r.value])};
}
```
研究：RSI 低于阈值的 K 线。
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
品种过滤：只保留 BTC 与 ETH。
```js
const meta = {name: 'keep_btc_eth', slot: 'filter'};
function filter(ctx) {
  const names = ctx.pairs.map(p => (typeof p === 'string' ? p : p.symbol));
  return names.filter(s => s.startsWith('BTC/') || s.startsWith('ETH/')).sort();
}
```
信号：收盘价低于阈值时通知（仅通知）。
```js
const meta = {name: 'price_alert', slot: 'signal', capabilities: ['notify'], params: {below: 1}};
function onBar(ctx) {
  if (ctx.bar && ctx.bar.close < ctx.params.below) {
    ctx.notify('info', ctx.symbol + ' closed at ' + ctx.bar.close);
  }
}
```
入场过滤（纯函数）：允许全部入场。
```js
const meta = {name: 'allow_all', slot: 'entry_filter'};
function allow(ctx) { return true; }
```

## 5. 常见报错与修复
| `error.kind` | 含义 | 修复 |
|---|---|---|
| `syntax` | `line`/`col` 处语法错误 | 修正后重发完整源码 |
| `meta` | 缺少 `const meta`、非字面量、槽位或入口函数不对 | 用字面量声明 `const meta = {...}` 并定义槽位入口函数 |
| `capability` | 能力超出槽位上限，或使用但未声明 | 写进 `meta.capabilities`；槽位不允许则删除 |
| `output` | 返回值不符合槽位输出契约 | 按上表槽位的输出格式返回 |
| `timeout` | 超出时间预算 | 缩小范围或减少逐 bar 计算；research 可用 `async: true` |
| `data_missing` | 本地缺品种/周期/区间数据 | 下载，等任务完成，重跑 |
| `limit` | 行数、效应、日志或结果过大 | 脚本内先聚合；缩小范围 |
| `runtime` | 脚本异常 | 看 `message`/`line`，对 `null` 字段做保护（自定义列可为 NULL） |
工具错误：`forbidden` = 权限级别不足或操作被禁止；`conflict` = 幂等键被不同参数复用；`unavailable` = 本节点未配置该功能或审批通道。
