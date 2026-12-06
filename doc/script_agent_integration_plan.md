# 脚本引擎全项目接入与 Agent 优先改造方案

> 状态：设计与实施方案。P0~P4 主体已落地（内核、MCP/skills/KB、研究数据面与任务档、`js:` 策略、实盘 Signal Runner、UI 通道、因子/套利钩子）；实现细节以 `script/README.md` 与 `doc/project/` 为准。2026-12-06。前置阅读：[script_strategy_research.md](script_strategy_research.md)（引擎选型：goja，纯 Go JS）。
> 依据：5 个并发调研角色（MCP/Agent、实盘远程控制、数据研究、WebUI、策略/因子/统计套利）读文档并核对代码的结论。带 file:line 的为“已核实”，标“推测”的为设计建议。

## 1. 总体思路

脚本引擎不是“一个新策略类型”，而是**给 Agent 用的通用自由度层**。同一套 `script/` 内核（goja Runtime、能力宿主、版本库、沙箱），按“宿主 profile”暴露不同的 `ctx`：

| profile | 触发方式 | 能力上限 | 典型一句话需求 |
|---|---|---|---|
| `research` | 一次性（同步/任务） | 只读数据 | “过去 30 天成交额排名前 20 的品种” |
| `ui` | 一次性，结果推送到页面 | 只读 + 展示 | “在这张 K 线上标出 RSI<20 的位置” |
| `filter` | 品种筛选流水线 | 只读 | “实盘只做 30 天波动率最高的 50 个” |
| `signal` | 周期（bar 收盘/cron） | 只读 + 通知（可选交易） | “BTC 4h RSI 低于 25 时通知我” |
| `strategy` | 策略 Job 的 bar 回调 | 只读 + 交易 + 通知 | “帮我把这个双均线跑起来” |
| `portfolio` / `statarb` | 因子引擎回调 | 只读（纯函数） | “配对入场前加一个波动过滤” |

**Agent 优先的三条硬规则**
1. 每个 profile 都有对应 MCP 工具、skill 和 KB；没有 Agent 入口的模块不接脚本。
2. 写脚本必须一次调用就能“校验 + 试跑”，因为浏览器助手单请求最多 12 次工具调用、8 轮模型调用（`doc/project/08:502`），多步迭代会被截断。
3. 能力由 Go 宿主在绑定时授予，Agent 不能通过改脚本自我提权；提权走审批。

## 2. 调研的关键事实（影响设计）

| # | 事实 | 出处 | 影响 |
|---|---|---|---|
| F1 | MCP 工具用 `mcp.Register[Input]` 注册，分级 Read<Operate<Trade，越权返回结构化 `forbidden` | `web/mcp/registry.go:13-120` | 新工具按级别注册即可 |
| F2 | 只读 MCP 与 Agent 外发各有一份硬编码白名单 | `entry/mcp.go:99-118`、`web/agent/privacy.go:40` | 漏改则工具在只读模式/助手里“消失” |
| F3 | 写审批只在 **dry_run 且非真实账户**启用；`DispatchApprovedMCP` 要求 `RunEnv==DryRun && !EnvReal`；TTL 仅 2 分钟 | `web/live/approval.go:130-132`、`biz/remote_command_approval.go:53` | **真实账户上没有可用的审批通道**，见 §3 决策 D1 |
| F4 | Telegram 与 Web/CLI/MCP 共用 `biz.RemoteCommandService`（幂等、限频每秒 1 次、审计）；Telegram 只有固定命令与单 chat_id 白名单，无审批原语、无自然语言入口 | `biz/remote_command.go:26-287`、`rpc/telegram.go:590-1098` | 脚本动作做成新 `RemoteAction*`；Telegram 对话由 Agent 在 MCP/Web 侧完成，Telegram 仅做预览+确认按钮 |
| F5 | 实盘 pair 在启动时固定：`PairUpdateManager.Apply` 的 `SubWarmPairs` hook 只在回测安装；`LoadStratJobs` 是整体重载 | `strat/pair_update.go:~172`、`strat/main.go:90-185` | **实盘不能不重启新增策略 Job 或新订阅**，见 §4.3 |
| F6 | 策略缓存键 `pol.ID()+ToYaml()` 不含脚本内容；各 `State` 在创建时拷贝工厂表，后注册的 `js:xxx` 看不到 | `strat/state.go:933,103,583` | 脚本哈希写入 `RunPolicyConfig.More`；工厂须在 Runtime 创建前或经新增的 `State.RegisterFactory` 注册 |
| F7 | 多个 Job 共享同一个克隆后的 `TradeStrat` 指针，热改回调字段有数据竞争 | `strat/state.go:1028` | 回调永远指向固定闭包，内部读 `atomic.Pointer[scriptVersion]` |
| F8 | 多因子与统计套利都不走 `TradeStrat`，是 `engine: factor` 下的 `runner` 定义；自定义 `PortfolioBuilder` / `PortfolioPolicy` / `EntryFilter` 是现成扩展点 | `factor/runner/policy_registry.go:18`、`definition.go:17`、`kb_statarb_cn.md §2.1` | 因子侧接入点与时序侧完全不同 |
| F9 | `goods.RegisterFilter` 已支持自定义过滤器，但实例只在配置解析时创建 | `goods/types.go:187,208` | 做固定名 `ScriptFilter`，内部原子切脚本版本 |
| F10 | 现成只读数据面：`base.QuerySeries`、`goods.GetSymbolVolsWithRuntimeDeps`、`ormo.GetOrdersContext`（有行数保护）、回测/试验读取 | `web/base/service_series.go:31`、`goods/filters.go:306`、`orm/ormo/order.go:1679` | `ctx.data/ctx.orders/ctx.backtest` 直接封装；需绑 `RuntimeDeps`，禁止暴露全局和 SQL 连接 |
| F11 | `FastBulkOHLCV` 可能触发下载；下载后读取须等 WAL 可见 | `orm/kdata.go:1097-1108`、`orm/kline.go:831-1805`、`banbot/AGENTS.md` WAL 规则 | 脚本只读面禁止触发下载；下载走任务，完成后再读 |
| F12 | 浏览器助手与 MCP 共用 `mcp.Registry`；SSE 事件只有 text/tool_call/tool_result/status/error/done；**没有 UI 命令通道**；前端已有 overlay 注册表与 `/kline/hist` 的 `overlays` 回传路径；WS 通道已存在（dev `/api/dev/ws`、实盘 `/api/bot/ws`） | `web/agent/agent.go:56-155`、`web/ui/.../Chart.svelte:30,141`、`overlays/index.ts` | 新增 `ui_cmd` 事件；结果协议复用 overlay/PickList 格式 |
| F13 | 实盘只读网关只暴露 7 个固定读工具 + `list_nodes` | `web/mcp/gateway/tools.go:12-80` | 网关默认不加脚本工具 |
| F14 | 任务中心 mode 白名单 `data_download\|data_import\|build\|backtest\|optimize`，已有游标分页 | `web/dev/task_center.go:18,52,60` | 加 `script_run` mode；大结果落盘+分页 |

## 3. 需要你拍板的决策

**D1：真实账户上脚本如何被授权（F3，最关键）。** 现有审批无法覆盖真实账户，而“实盘脚本下单”恰恰是核心场景。建议**分级授权**，按风险递增：
- `notify`/`data.read` 能力的脚本：**无需审批**，可由 Agent 直接启用/更新/回滚（只会读和通知）。
- 含 `trade` 能力的脚本：启用时必须有一次**人工确认**，并绑定一条“脚本预授权规则”：允许的品种/周期、单笔与累计名义金额上限、每日下单次数、有效期。运行期间脚本只能在规则内下单；超出规则的意图被拒绝并通知。
- 为此需要：把审批扩展到真实账户（需另行验收，a4 自述真实账户未验收），或新增“预授权规则”专用确认流；Telegram 需补“申请人/审批人分离、过期、二次认证”或限定为仅预览，由 Web 审批。
- 推荐：先只开放 `notify` 与 dry_run/paper 的 `trade`，真实账户 `trade` 在预授权规则验收后再开。

**D2：实盘“一句话新增定期信号”如何不重启（F5）。** 采用 §4.3 的双层结构；若你希望所有脚本都具备完整策略语义，则必须接受“新增订阅需重启”。

**D3：Agent 外发隐私。** 脚本产出的结果是否可进入模型上下文，沿用 `share_trading_data` 开关（`web/agent/agent.go:106-113`）。默认遵守，不另设。

## 4. 各接入点方案

### 4.1 MCP / Agent 层（第一优先）

**新增工具**（研究端 `web/dev`，实盘端 `web/live`，共享实现放 `script/mcp` 包，分别注册）：

| 工具 | 级别 | 说明 |
|---|---|---|
| `script_api_ref` / `get_kb(script)` | Read | API 与样例；`get_kb` 增加 `script` 主题（`kb/kb.go:23-60`） |
| `script_run` | Run | **校验 + 试跑一步完成**：入参 `profile, source, params, range/asof`；同步档（≤5~10s、≤约 1MB），超限返回 `task_id` 转任务档 |
| `script_validate` | Read | 纯静态：语法、meta、能力清单、API 引用 |
| `put_script` / `get_script` / `list_scripts` | Edit/Read | 只追加版本；返回哈希；带 `idempotency_key` |
| `activate_script` / `rollback_script` / `disable_script` | Edit（研究）/ Trade（实盘） | 实盘按 D1 走确认；复用 `mcpWrite` 与 `approvalFingerprint`，指纹覆盖脚本哈希+触发器+能力清单+预授权规则 |
| `get_script_runs` | Read | 运行日志与最近输出，游标分页 |
| `ui_*`（见 4.5） | Run | 展示类，不触发交易 |

要点：
- 同步/任务两档复用 `get_task`、`cancel_task` 与幂等索引（`web/dev/mcp_research_tasks.go`）。
- 同步修改 `entry/mcp.go` 只读白名单与 `web/agent/privacy.go:40` 外发白名单，并加测试断言（F2）。
- 实盘网关默认不暴露脚本工具（F13）；如需，仅加 `list_scripts/get_script_runs` 的只读快照，并走 `api_server.mcp.gateway_read` 类的节点侧白名单。
- Skill：新增 `banbot-script-write`（`get_kb script` → `script_run` → 迭代 → `put_script` → 启用）、`banbot-script-ops`（启用/回滚/看日志/审批）；`kb/skills/*.md` 经 embed，`packaging/mcp` 生成插件时有漂移检查，需同步重新生成。
- KB：`kb_script_cn/en.md`，含 API 签名表（由 Go 侧反射生成，同 `get_config_schema` 思路，避免文档与代码漂移）、禁用项、沙箱限制、3~5 个可运行样例、常见报错与修复。
- Prompt：`script_authoring`；资源：`banbot://script/v1/api`、`banbot://script/v1/{name}`。

### 4.2 研究阶段（`research` profile）

- `ctx.data.series(source, pair, tf, {limit, asof})` → `base.QuerySeries`；`ctx.data.symbols()` → `ListSymbols`；`ctx.data.rankByVolume(days, topN)` → `goods.GetSymbolVolsWithRuntimeDeps`；`ctx.orders.query(...)` → `GetOrdersContext`；`ctx.backtest.compare/trials` → 现有 MCP 实现。
- **强制 PIT**：宿主把 `end <= ctx.asof` 写死，不信任脚本入参；实盘 asof=当前时钟，回测=回测时钟。
- **只读面禁止下载**：不暴露 `FastBulkOHLCV` 的下载分支；缺数据返回结构化 `data_missing{pair,tf,range}`，由 Agent 另调 `download` 任务，完成后再重跑（F11）。
- 读库用 `Queries.WithReadContext(ctx)`，与 `vm.Interrupt` 联动，超时同时取消查询；单次总行数、单脚本并发读设上限。
- 结果协议 `{columns, rows, series[], symbols[], markers[], notes, next_cursor}`；大结果落盘为任务产物，只回前 N 行；单个工具结果上限 64KB（`agent.go:22`）。
- 品种筛选：`goods` 注册固定名 `ScriptFilter`（`IFilter`+`RuntimeFilter`），yaml 里只写脚本名与参数，内部 `atomic.Pointer` 切版本；同一 `timeMS` 输出必须确定。回测超参的 `opt.RegisterPairPicker` 也可由脚本提供（`opt/reports.go:503`）。
- 研究任务进任务中心：`taskCenterModes` 增加 `script_run`（`web/dev/task_center.go:18,52`）。
- 因子研究：脚本可读 `research.Report` 做二次汇总；**不得**生成标签（`ReturnLabel` 要求 `available` 时间，PIT 校验在 Go 内）。

### 4.3 实盘阶段（`signal` 与 `strategy`）

**双层结构**（回应 F5）：

- **Signal Runner（新，独立于策略 Job）**：服务“一句话新增定期信号”。按 `{品种, 周期}` 在 bar 收盘后（沿用 `DelayBatchMS` 语义）或 `com.Scheduler` 定时触发，通过数据读取层取已收盘 K 线，运行脚本；输出 `notify` 与（获授权时）`intent`。可随时增删，**无需重启**，不依赖策略订阅。
  - 触发为 bar 时只读已收盘数据，保证与回测一致；cron 触发的脚本只能入队意图或通知，不能改 runtime（`live/runtime_cron.go:25-26` 的约束）。
  - 通知：`ctx.notify` → `rpc.SendMsg`，新增 `type: script_notify` 模板；脚本侧按脚本+品种节流，防刷屏（`rpc/notify.go:217-261`）。
  - 交易意图：**不直接下单**，转成 `RemoteCommand` 新动作（经 D1 的预授权规则检查）→ 走现有幂等/限频/审计与 `force_enter` 式路径（`biz/remote_command_enter.go:22-82`），`CommandID` 由 `script/版本/事件/序号` 派生。
  - **待核实（阻塞项）**：实盘数据层能否在运行时为任意 {pair,tf} 读取最新已收盘 K 线（通过 spider/watcher 或交易所 K 线拉取），以及对限频、订阅的影响。阶段 2 开工第一件事是验证。
- **Script Strategy（`TradeStrat`）**：完整策略语义（持仓、`OnCheckExit`、订单回调、回测）。逻辑/参数可热更新；订阅、周期、预热变化实盘仍需重启（F5，与现状一致）。
  - 注册：`strat.RegisterStrategy("js:<name>", factory)`，必须在 Runtime 创建前，或为 `State` 新增带锁的 `RegisterFactory`（F6）。
  - 缓存键：脚本哈希写入 `RunPolicyConfig.More`，进入 `ToYaml`；`run_policy[].id` 是订单归属，**不得随版本变化**；预算沿用 `capital_weight`。
  - 回调包装：`OnData/OnCheckExit/OnOrderChange` 指向固定闭包，内部读 `atomic.Pointer[scriptVersion]`（F7）。
  - Inspect：`meta` 静态声明 `TimeFrames/WarmupNum/RefineTF/WsSubs` 与订阅；工厂与 Inspect 阶段不执行带副作用的 JS；`OnData` 与 `OnBar` 互斥在校验期报错。
  - 状态：Go 侧按 Job 保存；**待核实**检查点是否持久化 `StratJob.More`（`strat/types.go:146`），否则脚本状态需要经订单 `Info` 或新增检查点字段；脚本版本哈希必须进检查点，防止重启后新代码解释旧状态。
- 账户归属：单账户 job 绑定；接管/只读账户（`biz/hub_order_takeover.go`）与 paper/drill 模式下的行为待核实，默认接管账户禁用 `trade`。

**Telegram / 一句话流程**：
1. 用户在 Telegram/Web/MCP 对 Agent 说需求；Agent 调 `script_run` 在历史数据上试跑，给出触发点预览。
2. 用户确认 → `activate_script`；`notify`-only 直接生效，含 `trade` 按 D1 走确认/审批（Telegram 只发预览与“去 Web 确认”链接，直到 Telegram 补齐审批原语）。
3. 之后每次触发走 `rpc.SendMsg`，消息带脚本名/版本，可一键回复“停用”。
- Telegram 本身不加自然语言入口（现状是固定命令+内联按钮，`rpc/telegram.go:590-620`）；对话由 Agent 层承担，Telegram 新增 `/scripts`、`/script_off <id>` 两个命令即可。
- 新增 `RemoteActionScript*`：幂等键用“脚本 id + 版本哈希”，且需单独的限频（现有每秒 1 次会限制 Agent 连续更新）。

### 4.4 多因子与统计套利（`portfolio` / `statarb`）

按风险从低到高：
1. **统计套利 `EntryFilter`**：`PairsSpec.EntryFilter(PairFilterContext) bool`，只拦截新开仓、不阻塞平仓、无前视，最适合作为第一个脚本点。
2. **多因子 `PortfolioBuilder`**：`runner.RegisterPortfolioFactory("js-xxx-v1", ...)`，无状态、读冻结 Frame，不碰 Batch 内核。
3. **`PortfolioPolicy`**：有状态，状态经 `NextState` 进检查点（有大小上限，`policy_run.go:151`），要求确定性并透传 `StateVersion/LedgerCursor`。
4. 不做：脚本标量因子（破坏 `Plan.Batch` 向量化与 PIT）、脚本自写退场（退场由状态机决定）。`factor/expr` 继续负责因子列。
- 注册名需带 `-v` 版本后缀（`policy_registry.go:18`），脚本版本变化 → 新哈希新版本名，旧持仓按旧版本名恢复，避免状态错配。

### 4.5 WebUI / K 线

- **结果协议**（复用现有渲染）：`{kind:"markers"|"overlay"|"series"|"symbols"|"table"}`；`markers` 映射到 `barSignal` overlay（`extendData:{postion,text,bgColor}`，注意字段名 `postion` 为既有拼写），`overlay` 直接用 `overlayMap` 名称，`series` 参照 `cloudInds.ts:makeCsvIndicator`，`symbols` 对应 `PickList`（`exchange/market/ticker`）。
- **UI 命令通道**（F12）：
  - 有页面时：`ui.navigate{symbol,tf,range}`、`ui.setWatchlist`、`ui.addOverlay`、`ui.highlight`、`ui.clear` 由 agent 层注入，新增 SSE 事件 `ui_cmd{id,op,args}`；`AgentPanel` 执行并回传结果。
  - 纯 MCP（无浏览器）：返回 `{applied:false, reason:"no_ui_session"}`，或经 `/api/dev/ws`（dev）/`/api/bot/ws`（实盘，`banbot.events.v1`）入队，页面连接后消费。
  - 约束：`ui.*` 只做展示，不得触发交易；实盘页保持只读；遵守 `share_trading_data`。
  - 前后端版本协商：旧前端包不识别 `ui_cmd`，后端需能力协商；前端变更需重新打包并更新 `UIVersion`（`core/data.go:58`、`web/ui/run.go:39-59`、`AGENTS.md:25`）。
- **指标脚本化**：默认**服务端 goja 计算**，经 `calc_ind` 路径或新接口返回 series（脚本与策略同一份，沙箱可控）。不在浏览器执行 Agent 生成的 JS（JWT 在 localStorage，存在外泄风险）；确需前端执行时必须放 Web Worker + 严格 CSP。
- **脚本管理页**：dev 新增 `(dev)/script`（编辑器、版本、diff、试跑、回滚）；`CodeMirror.svelte` 加 `@codemirror/lang-javascript`；实盘 `dash` 只放只读列表与审批入口，审批复用 `dash/approvals` 组件，diff/版本页自建。

### 4.6 回测与超参

- 脚本策略走 `opt.BacktestFactory`（`opt/runtime_factory.go:12`），无需新通道；超参并行按 worker 独立 Runtime，子进程模式下各自加载并校验同一哈希。
- `meta.params` 映射为 `core.Param`（Min/Max/IsInt/VType）并经 `RunPolicyConfig.Def` 声明（`config/biz.go:1136`），超参优化器才看得到。
- 可复现：脚本源码快照与 `sha256(源码+meta+params 规范化)` 并入 `strategyVersion` / 研究指纹（`web/dev/research_report.go:21-43`、`opt/repro/artifacts.go:187`）；任务产物保存源码而非路径。
- 确定性：`Math.random` 用种子、`Date.now` 用 `btime`，禁用 `net`。

## 5. 安全与治理

- 能力表：`data.read` / `trade` / `notify` / `query` / `net` / `kv`，Go 侧绑定时校验，meta 声明仅用于审批展示。
- 沙箱：单次回调时间预算（默认 50ms，研究档单独设置并联动读库取消）、递归深度、结果与日志大小、单次读取总行数；goja 无内存上限，故 Agent 产出代码必经 `script_run` 试跑；极端风险可后续选项做进程外隔离。
- 审计：脚本 put/activate/rollback/运行异常/越权拒绝写入现有审计（`entry/audit.go`、`biz/remote_audit.go`）；所有版本与 diff 永久保留。
- 失败保护：新版本连续 N 次异常/超时自动回滚并通知；`OnCheckExit` 异常时回退到策略默认止损。
- 禁止：脚本直接拿 SQL 连接、文件/进程/环境变量、反射任意宿主对象。

## 6. 实施路线（按 Agent 价值与风险排序）

| 阶段 | 内容 | 验收 |
|---|---|---|
| **P0 内核** | `script/`：`Engine` 接口 + goja、能力宿主、版本库、沙箱、结果协议；只读 `ctx.data`；`script_run`/`script_validate`/`get_kb script` | 单测：超时、越权、PIT 强制、确定性；`-race` |
| **P1 研究与 UI** | `script_run` 同步/任务两档、`script_run` mode 入任务中心；`ScriptFilter`；`ui_cmd` 与 `ui_*` 工具；overlay/symbols 渲染；CodeMirror JS；skill+KB；白名单同步 | 一句话“30 天排名前 20”“在图上标 RSI<20”端到端；Agent 12 次调用内完成 |
| **P2 实盘信号** | 先验证实盘任意 {pair,tf} 已收盘 K 线可读；Signal Runner、`script_notify`、`RemoteActionScript*`、Telegram `/scripts`；D1 的 `notify` 级无审批路径 | 热增删信号不重启；节流；重启恢复 |
| **P3 脚本策略** | `js:` 工厂、哈希入缓存键、固定闭包+原子切换、meta 声明式订阅、回测/超参、检查点持久化；D1 的 `trade` 预授权规则（先 dry_run/paper） | 双均线与 Go 版成交一致；并发热切换压测；回滚演练 |
| **P4 因子/套利** | `EntryFilter` → `PortfolioBuilder` → `PortfolioPolicy` | 与现有 factor 集成测试、PIT 与确定性测试 |
| **P5 评估** | 真实账户 `trade`、Yaegi/sobek 备选、进程外隔离 | 同一脚本契约下对比 |

P0 ~ P1 不触碰交易路径，风险最低、Agent 价值最直接，建议先做。

## 7. 文档同步清单（`AGENTS.md` 要求同次改动）

`doc/project/04_strategy_runtime.md`（脚本策略与缓存键）、`07_factor_engine.md`（因子/套利扩展点）、`08_entry_opt_web_rpc.md`（MCP 工具、UI 通道、审批）、`03_exchange_goods.md`（ScriptFilter）、`02_data_storage.md`（脚本只读面）、`kb/kb_ts_*`、`kb/kb_factor_*`、`kb/kb_statarb_*`、新增 `kb/kb_script_*`、`kb/skills/*`、`bandoc` 用户文档；`strat/readme.md` 历史调研段加指向。

## 8. 必须在开工前核实的未知点

1. 实盘数据层能否为任意 {pair,tf} 读取最新已收盘 K 线（Signal Runner 前提）。
2. `StratJob.More` 是否被检查点保存（脚本状态持久化方案取决于此）。
3. `GetSeries` 在 orm 层的独立行数上限；多个脚本并发读时 `Storage.Conn` 池是否被占满。
4. `/kline/hist` 的 `overlays` 在 Go 侧的结构体，`calc_ind` 入参，dev WS 是否支持服务端主动推送自定义消息。
5. 审批 `approvalCommand` 为封闭结构，新增动作对 `approvalActionLevel/approvalFingerprint`（`web/live/approval.go:164`）的影响；真实账户审批的验收缺口（a4 未完成项：`dispatching` 中断不自动转终态且占并发额度）。
6. 接管账户、paper/drill 模式下脚本 `trade` 的行为；多账户时脚本按账户还是按 job 实例化。
7. 回测结果有无统一“策略来源”字段可挂脚本哈希。
8. 本调研未逐行读取：`doc/project/05/06`、`factor_live_trading.md`、`live_trading.md` 的全部内容，以及 `execution` 的 `PortfolioTarget` 接口（不推荐绕开 StratJob 归属，已按此设计）。
