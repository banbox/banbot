# banbot 脚本引擎参考（AI 版）

banbot 内嵌沙箱化的 JavaScript 引擎（goja），用户或 Agent 无需重新编译即可运行小段逻辑。每个接入点是一个**槽位（slot）**，有固定入口函数、输入输出契约和能力上限。能力由 Go 宿主授予，脚本不能自行提权。

## 0. Agent 工作流（适配浏览器助手单请求最多 12 次工具调用）
1. 调一次 `script_api_ref`（或 `get_kb script`）获取最新槽位契约。
2. `script_run` 传 `source`：一次完成校验和试跑（dry run：通知、交易意图、UI 命令只捕获不发送）。失败时读 `error.hint` 与 `suggestion`，修正后重发完整源码。
3. `put_script {name, source, idempotency_key}` 追加不可变版本，返回 `version` 与 `hash`。
4. `activate_script`。可能返回 `confirmation_required`（把预览展示给用户，研究端经用户同意后带 `confirm_fingerprint` 重发）或带 `blocked_why` 的 `forbidden`。实盘需要操作员审批，无审批通道时返回 `unavailable`，不要换新 key 绕过。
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
- 数据读取被钳制到 `ctx.asof`（无前视），不会触发下载，本地缺数据抛 `data_missing`：用 `submit_data_download` 下载，等任务完成后重跑。
- `Math.random` 由 seed 决定，`Date.now()` 等于 `ctx.asof`。
- `trade` 只产生意图。真实账户激活含 `trade` 的脚本在预授权规则落地前被禁止；dry_run/paper 需确认。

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
