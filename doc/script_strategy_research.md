# 脚本化策略（热更新）技术调研与实施方案

> 状态：选型调研稿（已按 [script_agent_integration_plan.md](script_agent_integration_plan.md) 落地，当前实现见 `script/README.md` 与 `doc/project/`）。调研日期 2026-12-06。文中“实测”数据来自本机（darwin/arm64，Go 1.27.3）的微基准，代码在会话临时目录，不在仓库内。
> 说明：本次只有 WebSearch 与 `gh` 可用，Exa / X Search 不可用；社区口碑类结论没有覆盖 X，生态活跃度数据来自 GitHub API。

## 1. 结论（先看这里）

**主方案：嵌入 JavaScript 引擎 [goja](https://github.com/dop251/goja)（纯 Go，无 cgo），脚本只做“编排/决策”，重计算（指标、数据访问、下单）全部回调现有 Go 能力。**

| 要求 | 为什么选它 |
|---|---|
| 灵活性第一 | 完整的通用语言（闭包/对象/正则/JSON/try-catch/ES6 大部分语法）；Go 的 `map[string]any`、struct、函数可直接反射暴露，天然契合 `DataSeries.Values map[string]any`；LLM Agent 写 JS 的质量与稳定性最高 |
| 性能 | 实测每 bar 约 2µs（3 次宿主调用 + 30 次循环），远低于 bar 周期；热点（指标）仍是原生 Go |
| 轻量 | 二进制增量约 +9MB（当前 `bot` 约 85MB，约 +10%），无 cgo、无外部工具链；可用 build tag 剔除 |
| 热更新 | `goja.Compile` 产出的 `*Program` 与 Runtime 解耦，新版本编译成功后在 bar 边界原子切换；状态放在 Go 侧，换脚本不丢状态 |
| 安全 | 默认无文件/网络/进程能力，只有宿主显式注入的 API；`vm.Interrupt` 支持单次回调超时 |

**不选的方案**与原因见 §3；**保留的演进位**：JS 引擎放在薄接口 `script.Engine` 之后，必要时可换 [grafana/sobek](https://github.com/grafana/sobek)（goja 分支，k6 使用，ES 特性推进更快，API 同源，需实测兼容）或观察中的纯 Go QuickJS 移植 [go-quickjs](https://github.com/go-quickjs/go-quickjs)（带可选 JIT，但项目极新，仅 40★，暂不能用于实盘）。

## 2. 旧资料回顾

`strat/readme.md` 的“历史调研”给出过：goloader、Go plugin、WebAssembly（wazero/wasmer/wasmtime…）、tengo、hashicorp go-plugin(gRPC)。当时选 goloader，目标是“性能=原生”。现在需求变了：**用户/Agent 实时写简单脚本、秒级生效、体积小**，上述方案的共同问题是都需要一个编译步骤（Go/TinyGo/Rust 工具链）或需要与主程序版本、依赖完全一致，不适合“Agent 随手改一段策略”。仅 tengo 属解释型脚本，但实测在本场景最慢（见 §3）。

另外仓库内已有两个“半脚本”能力，方案要与它们分工而不是重复：
- `factor/expr`：受限因子表达式（启动时编译为原生节点，不逐 bar 解释，且明确“不执行任意 Go 或脚本”）。**保留，继续负责因子列计算。**
- MCP / `llm/` / 审批流（`entry/mcp*.go`、`doc/ui-research/result-a4-live-approval.md`）：Agent 修改脚本的入口与审批可复用。

## 3. 候选对比

### 3.1 活跃度（GitHub API，2026-12-06）

| 项目 | ★ | 最近提交 | 说明 |
|---|---|---|---|
| dop251/goja | 7.2k | 2026-12-03 | ES5.1 + 大部分 ES6+，纯 Go，活跃 |
| grafana/sobek | 0.4k | 2026-11-25 | goja 分支，k6 采用，补 ES2023 数组方法、ESM |
| traefik/yaegi | 8.5k | 2026-12-04 | 解释执行 Go，需导出符号表 |
| google/starlark-go | 2.8k | 2026-12-04 | Python 方言，确定性、可冻结，能力受限 |
| yuin/gopher-lua | 7.0k | 2026-04-01 | Lua 5.1，更新放缓 |
| d5/tengo | 3.9k | 2026-11-08 | 自研语法，生态小 |
| expr-lang/expr | 8.1k | 2026-11-25 | 表达式（非语句），极快 |
| wazero | 6.5k | 2026-11-30 | wasm 运行时，需把脚本编译成 wasm |
| fastschema/qjs | 0.6k | 2025-12-22 | QuickJS-wasm + wazero，体积/启动较重 |
| go-quickjs/go-quickjs | 40 | 2026-12-06 | 纯 Go QuickJS，声称 JIT 快 11x（自报，未验证） |
| risor / vibescript / golua v2 | — | 2026 | 新兴小众，Agent 友好但生态与稳定性未经验证 |

### 3.2 实测：每 bar 一次回调

负载：`onBar` 内 3 次宿主调用（`close()`、`ind(5)`、`ind(20)`）+ 30 次浮点循环 + 条件下发 `signal`。20 万次调用取平均，单线程，均为解释执行（未启用任何 JIT）。

| 引擎 | µs/bar | 二进制增量（vs 1.5MB hello） | 语言 | 备注 |
|---|---|---|---|---|
| 原生 Go | 0.01 | — | Go | 基线 |
| expr | 0.06 | +2.4MB | 单表达式 | 无语句/循环，不是脚本语言 |
| gopher-lua | 0.57 | +1.0MB | Lua 5.1 | 最快的完整语言；LLM 熟悉度一般 |
| starlark | 1.21 | +1.1MB | Python 方言 | 无 while/类/递归默认关闭，灵活性受限 |
| **goja** | **2.03** | **+8.9MB** | **JS (ES5.1+)** | 最灵活，反射绑定最强 |
| yaegi | 2.16 | +3.6MB（不含导出符号表） | Go | 与现有 Go 策略同语法，但见 §3.3 |
| tengo | 8.10 | +0.6MB | 自研 | 最慢，旧资料对它估计偏乐观 |
| wazero 空运行时 | — | +0.9MB | wasm | 需要把脚本编译成 wasm，不适合 |
| qjs（QuickJS-wasm） | — | +4.6MB | JS | 沙箱更强，但宿主调用跨 wasm 边界、启动重 |
| sobek | — | +9.1MB | JS | 与 goja 同量级 |

注意：这是微基准。宿主调用次数（跨边界）和脚本复杂度才是决定因素；真实策略预计在 5~30µs/bar。1000 个品种 × 1m 周期 = 约 17 次回调/秒，实盘完全不是瓶颈。回测规模较大时（如 100 品种 × 5 年 1m ≈ 2.6 亿 bar）单核累计耗时会到分钟~小时级，需要并行（§4.4）或把成熟策略“晋升”为 Go。

### 3.3 为什么不是 Yaegi（最强的对手）

Yaegi 与现有 Go 策略同语法，性能与 goja 相当，理论上能让 Agent 直接写 `TradeStrat`。但：
1. 需要用 `yaegi extract` 为 banbot / banta / banexg 的类型生成符号表，类型多、体积和编译时间增长，且每次 API 改动都要重新生成；
2. 解释器仍有语言特性缺口和已知 bug（泛型、部分接口/嵌入场景），“灵活性第一”反而会踩坑；
3. 没有真正沙箱：能 import 的包取决于导出表，goroutine 内 panic 可能带崩进程；
4. Agent 写 Go 的编译错误信息、类型约束比 JS 更容易让“简单脚本”变复杂。

结论：作为**第二后端**保留（阶段 4 评估），不作为首选。

### 3.4 淘汰项

- goloader / Go plugin / 编译成 wasm：需要编译工具链、版本绑定，违背“Agent 随时改、立即生效、包小”。
- go-plugin(gRPC)：进程隔离好，但每 bar 跨进程、部署重，仅适合第三方不可信代码。
- tengo / expr 单独作为主引擎：前者慢且生态小，后者只能表达式，无法承载“多个片段 + 调用各类能力”。expr 继续用于过滤类小表达式即可。
- Starlark / Lua：体积更小，但灵活性与 LLM 熟悉度弱于 JS。**若“包体积”未来被定为硬约束，降级方案是 gopher-lua（+1MB，最快）**，因为 API 通过 `script.Engine` 抽象，业务层脚本契约（§4.2）不变。

## 4. 架构设计

### 4.1 总体

```mermaid
flowchart LR
    A[Agent/MCP/UI/文件] -->|put/validate| S[script.Store 版本库]
    S --> C[Compile + Lint + 能力校验]
    C --> D[dry-run 回放]
    D --> P[审批(实盘)]
    P -->|原子切换@bar边界| R[scriptVersion 指针]
    R --> AD[strat 适配器: TradeStrat.OnData/OnCheckExit/OnBatchJobs...]
    AD --> H[Host API: ctx.data / ctx.ta / ctx.enter / ctx.exit / ctx.notify / ctx.query]
    H --> E[现有引擎: StratJob → EnterReq/ExitReq → 风控 → 订单]
    H --> N[通知通道 / 内部查询 / kv]
```

核心原则：**脚本 = 另一种 `TradeStrat` 的来源**，不新建调度器、不新开下单路径；信号仍是只入队的 `EnterReq`/`ExitReq`（带按来源事件派生的稳定 `CommandID`，保证幂等），全部风控、账户、批量执行与回测/实盘语义不变。

### 4.2 脚本契约（给 Agent 写的 JS）

一个文件 = 一个“片段（fragment）”= 一个策略；可同时启用很多片段，每个片段在自己订阅的 bar 收盘时各被调用一次。

```js
// meta 必须是纯字面量，宿主不执行脚本即可读取，用于订阅计划/校验
const meta = {
  name: "rsi_cross", version: 3, stateVersion: 1,
  mode: "trade",                       // "trade" | "signal"(只能 notify，不能下单)
  timeframes: ["15m"], warmup: 100,
  subs: [{ pair: "BTC/USDT:USDT", tf: "1h" }],   // 辅助订阅，声明式，不在运行时命令式订阅
  params: { n: 14, low: 30, high: 70 },
  capabilities: ["data.read", "trade", "notify"], // 需用户/审批确认
};

function onBar(ctx) {                  // 每根 bar 收盘调用一次
  const rsi = ctx.ta.rsi(ctx.close, ctx.params.n);
  if (rsi < ctx.params.low && ctx.position().long === 0)
    ctx.enter({ side: "long", tag: "rsi_low", stopLossPct: 0.02 });
  if (rsi > ctx.params.high)
    ctx.exit({ side: "long", tag: "rsi_high" });
  if (rsi > 90) ctx.notify("warn", `${ctx.symbol} RSI=${rsi.toFixed(1)}`);
}
function onData(ctx, ev) {}            // 可选：自定义序列/辅助周期，ev.values 即 DataSeries.Values
function onOrder(ctx, od, evt) {}      // 可选
function onBatch(ctx, jobs) {}         // 可选：跨品种，返回目标权重 → RebalanceBatchWeights
function migrate(oldState, oldVer) {}  // 可选：stateVersion 变化时迁移状态
```

约束与取舍：
- 订阅、周期、预热必须**声明式**（`meta`）。`runtimeplan` 在不连交易所/不下单的 Inspect 模式下收集订阅计划，脚本策略因此无需执行就能给出 `RequirementV1`，热更新时能直接比较新旧需求。
- 数据对象直接包装 Go 的 `map[string]any`，**不做 typed OHLCV 快速路径**，自定义字段与 NULL 语义原样可见（符合 `AGENTS.md` 的 `DataSeries.Values` 兼容性规约）。
- `Math.random`/`Date.now` 在回测下被替换为确定性实现（种子/`btime`），保证回测可复现。
- 脚本全局可变状态禁止：状态只能放 `ctx.state`（Go 侧 `map` 按 StratJob 保存）。原因是 Runtime 池里多个实例不共享全局变量。

### 4.3 能力模型（“能调用所有能力”但可控）

宿主 API 按能力分级，**在 Go 侧绑定时校验**，不信任脚本自述：

| 能力 | API 示例 | 说明 |
|---|---|---|
| `data.read` | `ctx.close/open/..`、`ctx.series(name)`、`ctx.kline(pair,tf,n)`、`ctx.ta.*`（由 banta 函数表生成绑定） | 只读；跨品种/周期经 `DataHub`，遵守 PIT |
| `trade` | `ctx.enter/exit/updateOrders/setStop` | 映射 `EnterReq/ExitReq`，走原有风控；`mode:"signal"` 的片段不授予 |
| `notify` | `ctx.notify(level, msg, {channel})` | 对接现有通知通道；仅发信号/通知是最低权限 |
| `query` | `ctx.position()/orders()/balance()/equity()`、内部 RPC 只读白名单 | 同进程直接读，不走网络 |
| `net` | `ctx.http.get(url)` | 默认关闭；域名白名单 + 超时 + 禁止在回测中使用 |
| `kv` | `ctx.kv.get/set` | 片段私有持久化（Go 侧存储） |

不暴露：文件系统、进程、环境变量、任意反射 `reflect`、对象原型污染到宿主对象。Agent 若需要新能力，走“修改 Go 宿主 API”，而不是放开脚本权限。

### 4.4 执行与并发

- 每个 `scriptVersion` 持有一份 `*goja.Program`（编译一次）和一个 Runtime 池（大小 ≤ GOMAXPROCS）。goja 的 Runtime 不是并发安全的：每次回调从池中取一个实例，执行结束归还；回调内用 `time.AfterFunc` + `vm.Interrupt` 实现单次预算（默认 50ms，可配置），超时/panic 被回收并计入失败计数。
- Go 值进出 JS 优先用 goja 的零拷贝包装（`map`/struct 直接 `ToValue`），避免每 bar 序列化。
- 回测并行时每个 worker 使用独立 Runtime；要求确定性的回测可把池大小固定为 1 且禁用全局可变状态。
- 重计算（指标、窗口统计）永远在 Go 里；脚本只做编排。**性能口径：脚本的价值是灵活，成熟策略经“晋升”转写成 Go 策略获取原生性能**，这与现有“Go 策略 + goloader”的路线互补，不冲突。

### 4.5 热更新流水线

1. **提交**：文件目录 `scripts/*.js` + 版本库（新版本只追加，不覆盖），入口为 MCP 工具/CLI/Web 编辑器（前端已有 `web/ui/src/lib/dev/CodeMirror.svelte` 可复用）。
2. **校验**：编译、`meta` schema 校验、能力声明与 `mode` 一致性、静态 lint（禁止顶层可变状态、未知 `ctx` 成员）。
3. **dry-run**：用最近 N 根 bar 在回放环境空跑（Inspect 同款 effect 钩子，禁止真实下单），检查异常与超时。
4. **需求比对**：新旧 `RequirementV1` 完全一致（仅逻辑/参数变化）→ 可立即热切换；订阅/周期/预热变化 → 标记“需重装载”，走 `PairUpdateManager` 等已有路径或要求用户确认（阶段 3 实现，当前先拒绝并给出原因）。
5. **审批**：实盘 + 含 `trade`/`net` 能力的变更进入现有审批流；仅 `notify` 的片段可配置免审批。
6. **切换**：`atomic.Pointer[scriptVersion]` 在 bar 边界切换，已在执行中的回调用旧版本跑完；`stateVersion` 不变则状态保留，变化则调用 `migrate`，失败则拒绝切换。
7. **守护**：新版本连续 N 次异常/超时 → 自动回滚到上一个健康版本并通知；所有版本、diff、回滚事件写入审计（`entry/audit.go`）。
8. **订单连续性**：已开订单属于策略名而非版本；`OnCheckExit` 等回调在下一次触发时使用当前版本，不影响已挂交易所止损单。

### 4.6 与三个策略引擎的衔接

| 引擎 | 脚本接入点 | 说明 |
|---|---|---|
| 持续（时序） | `TradeStrat.OnData`/`OnBar`、`OnCheckExit`、`OnOrderChange` | 阶段 1 主目标；`strat.RegisterStrategy("js:<name>", factory)` 动态注册 |
| 多因子 | 自定义 `PortfolioBuilder`（`runner.RegisterPortfolioFactory`，无状态）；其后是 `PortfolioPolicy`（`NextState` 进检查点） | 不把脚本塞进 `factor` 向量化内核；因子列仍用 `factor/expr`。多因子与统计套利都不走 `strat.TradeStrat`，由 `factor/runner` 承载 |
| 统计套利 | `PairsSpec.EntryFilter`（只拦截新开仓、无前视）、`ExtraFeatures` | 统计套利是 `engine: factor` 下的 `Register*` 定义，不是独立引擎；退场由内置状态机决定 |

> 上表已按 [script_agent_integration_plan.md](script_agent_integration_plan.md) 的核实结果更正（原稿误以为统计套利走 `OnData`）。

## 5. 实施路线

| 阶段 | 内容 | 验收 |
|---|---|---|
| 0 原型（1~2 天） | `script/` 包：`Engine` 接口 + goja 实现，`ctx` 最小子集（close/ta/enter/notify），适配成 `TradeStrat`，跑通回测 | 用脚本重写 `strat/architecture_dualma_benchmark_test.go` 里的双均线，与 Go 版成交一致 |
| 1 MVP | 完整 `meta` 与 `ctx` 数据/交易/通知；超时与 panic 回收；Runtime 池；`bot script validate/backtest`；仅 `notify` 的“信号片段”模式；`build tag` 可剔除 | 回测确定性测试、`-race`、能力越权拒绝测试 |
| 2 热更新 | 版本库、dry-run、原子切换、状态迁移、自动回滚、MCP 工具、审批与审计对接、Web 编辑器 | 并发热切换压测（回调进行中切换）、回滚演练 |
| 3 扩展 | `onBatch` 接多因子/组合、统计套利对接、订阅变更热重装载、`kv`/`net` 能力 | 与对应引擎的集成测试 |
| 4 评估 | Yaegi 第二后端、sobek 替换、go-quickjs JIT 成熟度复测、gopher-lua 降级包 | 同一脚本契约下对比性能与体积 |

需同步更新的文档（按 `AGENTS.md`）：`doc/project/04_strategy_runtime.md`、`kb/kb_ts_cn.md`/`kb_ts_en.md`、`bandoc` 用户文档；`strat/readme.md` 的历史调研段落加上指向本文的说明。

## 6. 风险与对策

| 风险 | 对策 |
|---|---|
| goja 无内存上限，恶意/失误脚本可吃光内存 | 单次回调时间预算 + 递归深度限制；Agent 产出的代码走 dry-run 与审批；极端情况下按片段做进程外隔离（后续选项） |
| 脚本异常导致不开单/漏平仓 | 连续失败自动回滚并通知；失败计数接入现有 `AddAccFailOpen` 类统计；`OnCheckExit` 异常时回退到策略默认止损 |
| 回测不可复现 | 禁用/替换非确定性内置函数；Runtime 池大小可固定为 1；脚本哈希写入回测产物 |
| ES 特性不全（goja 仅 ES5.1 + 部分 ES6+） | 在文档中固定“支持的语法子集”，lint 提前报错；需要时切 sobek |
| 包体积 +9MB | build tag 剔除；若成硬约束则降级 gopher-lua（+1MB） |
| 热更新改订阅 | 阶段 2 只允许“逻辑/参数”级热更新，需求变化给出明确拒绝原因 |
| 基准外推不准 | 阶段 0 用真实策略再测一次；本文数字只用于选型排序 |

## 7. 参考来源

- fastschema/qjs README（goja 与 QuickJS-wasm 对比）：https://github.com/fastschema/qjs
- go-quickjs（纯 Go QuickJS + 可选 JIT）：https://github.com/go-quickjs/go-quickjs
- grafana/sobek（goja 分支，k6 采用）：https://github.com/grafana/sobek
- Scriggo 基准页（含 Yaegi 对比，较旧）：https://scriggo.com/benchmarks
- traefik/yaegi：https://github.com/traefik/yaegi
- tx7do/go-scripts（多脚本引擎统一接口，可参考抽象方式）：https://github.com/tx7do/go-scripts
- 内部：`strat/readme.md`（历史调研）、`doc/project/04_strategy_runtime.md`、`doc/factor_expression_architecture.md`
