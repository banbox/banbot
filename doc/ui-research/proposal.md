# banbot UI 与 Agent 接入改进方案

> 依据：`current-state.md`、`ref-lean.md`、`ref-nautilus.md`、`ref-vectorbt.md`、`ref-hikyuu.md`，以及 `doc/project/README.md`、`08_entry_opt_web_rpc.md`、`web/ui/src`、`web/dev`、`web/live`、`biz/remote_command.go` 的现状。
> 本文是方案，不是实现记录。标注「实现前核实」的条目是写作时没有在源码里确认的假设。

> **状态更新**：第 0 节与文中「状态」「实际实现/偏离」小注是对照 `result-wp1.md`..`result-wp9.md` 并抽查源码后补记的实施情况；其余为原方案文字，未删改。

## 0. 实施状态总览

口径：**已完成**=方案功能已落地且有自动化测试；**部分完成**=主体落地但方案内有功能缺口；**偏离方案**=实现方式或范围与方案不同；**未完成**=未落地。
共同前提（适用于所有条目）：全部改动仍是工作区未提交状态；验证以单元测试、本地模拟 API 和 Chrome 模拟为主，**没有任何一项连接过真实交易账户、真实模型供应商，也没有用真实行情库跑完一次 Web 优化**；前端未做真实后端下的人工点测；`core/data.go` 的 `Version`(v0.8.8)、`UIVersion`(v0.8.7) 未改，未打 tag。

### 0.1 按改进点

| # | 状态 | 依据 |
| --- | --- | --- |
| A1 回测取消与重跑 | 已完成 | `web/dev/bt_ext.go` 的 `cancel_backtest`、`rerun_backtest`、`backtest_snapshot`；取消状态独立，报告接口跳过（WP1、WP9） |
| A2 指标并排对比 | 已完成 | `GET /api/dev/compare_metrics` 与 `(dev)/backtest/compare`；统一因子报告缺同口径指标时留空（WP1） |
| A3 参数网格 | 已完成（范围收窄） | `run_backtest_grid` 上限 64、同事务登记、按批次折叠；只支持 `run_policy[].params` 的时序数值参数（WP1） |
| A4 优化页 | 已完成（验收未实测） | `web/dev/optimize*.go`、`opt/web_trials.go`、`(dev)/optimize`，菜单已开放；只支持时序策略；「试验行数与 CLI 一致」未在真实库上核对（WP2） |
| B1 修复 `/forceenter` | 已完成 | `POST /api/bot/force_enter` → `RemoteActionForceEnter` → `StratJob.OpenOrder`；前端已无旧路径调用（WP3） |
| B2 任务参数与启停 | 已完成 | `set_job_params`（经 `OnPostApi`，仅声明的数值参数，需策略回调确认）、`set_job_enabled`（只控制新入场）（WP3） |
| B3 配置在线修改 | 部分完成／偏离方案 | 只实现账户入场暂停与恢复（新增动作 `set_entry_pause`）；YAML 白名单键在线修改未实现，配置页仍是脱敏只读（WP3） |
| B4 操作审计页 | 已完成 | `biz/remote_audit.go` 写 `logs/remote-audit-<hash>.jsonl`，`GET /api/bot/remote_audit`，`/dash/audit`（WP3） |
| C1 实时推送 | 部分完成 | `web/live/events_ws.go` 鉴权 WebSocket、五个主题；推送是周期性刷新提示（订单与执行 2 秒、余额与任务 6 秒），未接逐笔交易事件；订单、任务、日志页已接入（WP4、WP9） |
| C2 状态条 | 部分完成 | `dash/board` 四项状态已有；点击只跳 `/dash/log` 或 `/dash/exec`，没有预设筛选（WP4） |
| C3 execution / Hub 状态页 | 部分完成 | `exec_status`、`/dash/exec`、`execution/dashboard_status.go`；Hub 下缺 sender PID、带时间的对账结果、熔断历史；交易所订单、流水、下载页未改成「不持有凭据」说明（WP4） |
| C4 风控面板 | 已完成 | `risk_summary`、`/dash/risk`，缺失字段返回空（WP4） |
| D1 因子策略视图 | 部分完成 | 报告再平衡时间线、`factor_state`、`/dash/factor` 已有；Hub 当前目标与统计套利配对状态拿不到，显示不可用（WP5） |
| E1 MCP dev 工具 | 已完成（传输偏离） | 方案 3.2 的 25 个工具全部注册（抽查 `web/dev/mcp_*.go`、`agent_api.go`）；HTTP 走独立 `net/http` 端口 `127.0.0.1:8001`，不是挂在开发 Web 上（WP6、WP9） |
| E2 MCP live 受控工具 | 已完成（传输偏离） | 10 读 6 写、三级权限、预览加确认、必填幂等键；无会话 JSON 响应，无 SSE（WP7） |
| E3 Agent 面板与 skills | 已完成（一项未做） | `web/agent/`、`src/lib/agent/`、`kb/skills/` 三篇；第 6 节提出的「订单与余额数据外发显式开关」抽查未见实现（WP8） |

### 0.2 按工作包

| 工作包 | 状态 | 依据 |
| --- | --- | --- |
| WP1 | 已完成 | `result-wp1.md`；路由与测试文件存在 |
| WP2 | 已完成（验收未实测，有偏离） | `result-wp2.md`；改了 `opt/hyper_opt.go`、`opt/common.go`（方案要求不改优化行为，汇报称保留原日志与明细）；优化调度独立启动 |
| WP3 | 部分完成 | `result-wp3.md`；B3 的 YAML 键修改未做，其余完成 |
| WP4 | 部分完成 | `result-wp4.md`；见 C1 到 C3 的缺口 |
| WP5 | 部分完成 | `result-wp5.md`；Hub 目标与配对状态缺 |
| WP6 | 已完成（传输偏离） | `result-wp6.md`；第二批工具由 WP9 补齐 |
| WP7 | 已完成（传输偏离） | `result-wp7.md`；`web/mcp/stateless.go` |
| WP8 | 已完成 | `result-wp8.md`；下载任务没有详情页可跳转 |
| WP9（方案 5.3 的第二批收尾项，原方案未编号） | 已完成 | `result-wp9.md`；补注册 4 个 MCP 工具、统一取消、三页接入事件、修掉 14 条前端类型错误 |
| 集成（5.3） | 未完成 | 未提交、未统一菜单顺序、未打包前端、未改版本号、未打 tag |

### 0.3 WP12–WP18 实施状态

下表补充同一工作区的后续验收记录。第 0.1、0.2 节保留 WP1–WP9 的阶段口径。相关包的具体测试与限制见各自报告及 [WP20 偏差复核](result-wp20-review.md)。

| 工作包 | 状态 | 当前实现与剩余边界 |
| --- | --- | --- |
| WP12 鉴权加固 | 已完成，兼容默认值 | 图表和 CSV 默认鉴权，WebSocket 按 JWT 到期断开，支持 bcrypt，非回环开发 Web 要求密码。旧写路由分级默认关闭，可按部署启用。见 [WP12](result-wp12-auth.md)。 |
| WP13 Hub 与因子只读状态 | 部分完成 | Hub 导出 sender PID、最近成功对账、最近一次熔断及带订单桥机器人的因子目标。更长历史、余额读取器模式的完整状态和统计套利配对仍缺。见 [WP13](result-wp13-hubstate.md)。 |
| WP14 逐笔事件与平仓重试 | 已完成，保留周期兜底 | 订单和余额通知按账户分发，跳号或重连重新读取 HTTP 快照。平仓执行边界后的同键重试回放原结果。事件历史与命令幂等跨进程仍有限。见 [WP14](result-wp14-events.md)。 |
| WP15 UI 与 Agent 收尾 | 已完成 | 交易数据外发配置、Hub 凭据提示、状态筛选跳转、下载详情、stdio 宿主提示和本地 MCP 冒烟均落地。见 [WP15](result-wp15-uiagent.md)。 |
| WP16 订单生命周期与平仓预览 | 已完成，受现有订单字段限制 | 有记录的事件可定位 K 线，平仓有只读影响预览，Hub 私有订单和持仓显示凭据说明。独立信号、委托确认和逐笔成交证据仍有限。见 [WP16](result-wp16-order.md)。 |
| WP17 研究体验 | 已完成，真实库全流程待验收 | 覆盖预检、持有基准、运行信息、资产及 K 线联动、试验和数据回测草稿入口已落地。因子寻优、历史完整输入身份和试验逐笔订单仍在范围外。见 [WP17](result-wp17-research.md)。 |
| WP18 配置白名单 | 部分完成，有偏离 | 管理员可预览并保存展示时区和通知语言的重启覆盖。入场暂停即时生效。现有启动源文件、热重载和自动重启保持原流程，配置审计写入覆盖文件。见 [WP18](result-wp18-config.md)。 |
| WP10、WP11 | 未完成 | 发布动作与真实环境验收分别跟踪。第 7 节原拟 WP16 的配置工作由 WP18 承接，因子优化仍未排入实际交付。 |

## 1. 目标与原则

**目标**

1. 研究闭环留在 Web 内：回测可取消、重跑、按指标对比、按参数网格批量提交；优化从 CLI 进入 `/optimize`。
2. 实盘单节点面板能回答「现在是否可用、风险在哪、我能做什么」，并修掉已知的坏入口（`/forceenter`）。
3. 给 Agent 一个正式入口：Go 侧 MCP server，Web、CLI、Agent 共用同一套任务 ID、校验和授权。

**原则（来自 `AGENTS.md`，所有工作包都适用）**

- **banexg 边界**：UI、MCP 工具、状态页只消费 banexg 统一能力和 banbot 运行时状态，不新增 `if exchange == ...`。交易所能力差异以「能力字段」呈现，由后端统一给出。
- **DataSeries 任意时序**：新接口和工具返回时序时原样透传 `DataSeries.Values map[string]any`，保留自定义字段、类型和 NULL，不新增只含 OHLCV 的返回结构。图表可以选择展示哪些字段，传输层不裁剪。
- **文档同步**：每个工作包在同一次改动里更新 `doc/project/` 对应文档（主要是 `08`，实盘动作涉及 `05`，执行状态涉及 `06`，因子视图涉及 `07`），必要时同步 `doc/help_ui.md`、`doc/config.yml`、`bandoc/`。只写当前实现，不写流水账。
- **QuestDB WAL**：凡是「写后读」的新逻辑（数据工具、MCP 触发的下载或导入）必须等待可见性，不凭一次即时读取做破坏性操作。本方案的 MCP 默认不暴露 purge、correct 这类破坏性数据动作。
- **实盘写操作只有一条路**：一律经 `biz.RemoteCommandService`（幂等键、限频、审计），不绕过 `OrderMgr` 和 `execution.SharedAccount`。
- **不做的事**：不引入托管 Notebook、云端 IDE、多节点调度（Lean）；不引入 typed Bar 或数组化数据模型（Nautilus、VectorBT）；不提供任意代码执行或远程仓库动态导入类工具（Hikyuu Hub、VectorBT `run_code`）。

## 2. 改进点一览

优先级：P0 是坏入口或 Agent 接入的前置条件，P1 价值高，P2 可延后。

| # | 改进点 | 借鉴 | 当前缺口 | 优先级 | 工作包 | 状态 |
| --- | --- | --- | --- | --- | --- | --- |
| A1 | 回测取消与重跑 | Lean 回测历史表与「Code」页；Hikyuu 复制 Notebook 换输入 | `runningBtTasks` 持有 `*exec.Cmd` 但没有取消路由；没有「用此配置新建」 | P0 | WP1 | 已完成 |
| A2 | 多任务指标并排对比 | Nautilus tear sheet 首屏「运行信息 + 统计表」；VectorBT Dash 的 Stats 表 | 只有 `compare_assets` 资产曲线 HTML | P1 | WP1 | 已完成 |
| A3 | 参数网格批量提交 | VectorBT 参数面；Nautilus `BacktestNode` 接收一组 RunConfig | 一次只能提交一个任务 | P1 | WP1 | 已完成（范围收窄） |
| A4 | 优化页 `/optimize` | VectorBT 双参数热力图与 WFO 窗口下钻；Lean `lean optimize` 的目标与约束 | 占位页，后端没有任何优化路由 | P1 | WP2 | 已完成（验收未实测） |
| B1 | 修复 `/forceenter` | Lean Holdings 页手工下单（独立确认） | `dash/order` 调 `POST /forceenter`，后端没有这条路由 | P0 | WP3 | 已完成 |
| B2 | 策略任务参数编辑与任务启停 | Nautilus `Controller` 启停策略；Hikyuu 状态与操作相邻 | 参数弹窗只读；`strat_call` 没有 UI 入口；启停只在 Telegram | P1 | WP3 | 已完成 |
| B3 | 配置在线修改（白名单） | Lean 部署向导把通知、重启选项做成表单 | `/dash/setting` 只读 | P2 | WP3 | 部分完成／偏离 |
| B4 | 操作审计页 | Lean 组织授权；Nautilus 事件存储可审计 | 审计只打日志（`remote command audit`），没有查询入口 | P1 | WP3 | 已完成 |
| C1 | 实盘节点实时推送 | Lean `LiveTradingResultHandler` 增量推送；Nautilus 消息总线外发 | 只有 OHLCV WebSocket，其余靠轮询或手动刷新 | P1 | WP4 | 部分完成 |
| C2 | 总览「是否可用」状态条 | Nautilus「传输已连接」与「已同步可交易」分字段；Hikyuu 各项独立状态 | 看不出行情滞后、执行断连、对账结果 | P1 | WP4 | 部分完成 |
| C3 | execution / Hub 状态页 | Nautilus 对账与在途订单检查 | 账本、VirtualLot、对账、Hub 连接、sender lease 都没有页面 | P1 | WP4 | 部分完成 |
| C4 | 风控面板（只读） | Lean Framework 的 Risk Management 可视化；Nautilus `RiskEngine` | 没有敞口、保证金、回撤视图 | P2 | WP4 | 已完成 |
| D1 | 因子策略视图 | Hikyuu MultiFactor 评分与组合；Lean Insights 页 | 目标持仓、因子值、再平衡、配对状态不可见 | P2 | WP5 | 部分完成 |
| E1 | MCP server（dev 研究工具） | QuantConnect MCP 的异步作业 ID；VectorBT PRO 的检索与 skills 工具；Hikyuu `PartRegistry.to_json()` | 没有 MCP，没有机器可读 schema | P0 | WP6 | 已完成（传输偏离） |
| E2 | MCP live 受控工具 | QuantConnect 把 stop 和 liquidate 拆成独立工具并做组织授权 | 没有 | P1 | WP7 | 已完成（传输偏离） |
| E3 | UI 内 Agent 面板与 skills | Lean Ask Mia 侧栏；VectorBT `list_skills`/`get_skill` | `llm` 包没有上层调用 | P2 | WP8 | 已完成（一项未做） |

**按价值不纳入本轮**：多账户机器人仪表盘、服务端多节点汇总、编辑器 LSP 与 git diff、数据质量总览、告警渠道管理页、登录密码哈希化。这些各自独立，等本轮的任务与授权底座落地后再排。

> 状态：「当前缺口」列是方案写作时的情况，各项依据见 0.1；不纳入本轮的六项仍未做。

## 3. Agent 接入（重点）

### 3.1 总体结构

```
Claude Code / Codex / 其它 MCP 客户端            浏览器 Agent 面板
        │ stdio 或 Streamable HTTP                    │ SSE
        ▼                                             ▼
   web/mcp（协议适配：会话、工具注册、schema）    web/agent（llm + eino 工具循环）
        │                                             │ 进程内直接调用
        └───────────────┬─────────────────────────────┘
                        ▼
        工具注册表  web/mcp.Registry（name、JSON Schema、级别、handler）
            ├─ web/dev/mcp_tools.go   研究类工具 → DevServer 已有服务函数
            └─ web/live/mcp_tools.go  实盘工具   → apiHandlers 只读函数 / RemoteCommandService
```

- MCP 只是协议适配层。工具 handler 调用与 HTTP 处理器相同的内部函数（需要把 `web/dev`、`web/live` 处理器里的业务逻辑抽成不依赖 `fiber.Ctx` 的函数），不做 HTTP 自调用，这样校验、路径约束（`pathWithin`）和账户校验只有一份。
- UI 内 Agent 面板与外部 MCP 客户端共用同一个注册表和同一套授权，区别只在传输方式。
- 依赖选型：优先官方 `modelcontextprotocol/go-sdk`；备选 `mark3labs/mcp-go`。两者都要在 WP6 开头做一次小验证（实现前核实：与 fiber/fasthttp 适配后 Streamable HTTP 的流式响应是否正常。不正常就让 MCP 用独立的 `net/http` 监听端口）。

> 状态：已完成。实际实现/偏离：选用官方 `modelcontextprotocol/go-sdk`。核实结论：两个 SDK 经 Fiber 适配都能打开 SSE 流，但客户端断开后处理器不及时退出，所以 dev 端改用独立 `net/http` 监听。live 端仍挂在 Fiber 上，但只用无会话 JSON 响应（`web/mcp/stateless.go`），不走流式。

### 3.2 dev 端：研究类工具

入口：

- `banbot web --mcp` 把 MCP 挂到开发 Web（默认路径 `/api/mcp`，沿用 `--password` 的 basic auth 和默认 `127.0.0.1` 绑定）。
- `banbot mcp`（stdio）供本机 Claude Code、Codex 直接拉起，复用 `newDevWebServer` 的装配，不监听端口。

> 状态：已完成（传输偏离）。实际实现：`banbot web --mcp` 另开 `127.0.0.1:8001/api/mcp`（`--mcp-port` 可改），复用开发 Web 的 Basic Auth，不是挂在开发 Web 同一端口。stdio 提交的任务由该 `banbot mcp` 进程执行，客户端要在任务结束前保持进程存活。

工具清单（首版）：

| 组 | 工具 | 说明 |
| --- | --- | --- |
| 策略 | `list_strategies`、`get_strategy_source`、`get_strategy_params` | 来自 `strategy_catalog` 与文件树。参数定义带类型、默认值、范围，UI 表单与 Agent 读同一份 |
| 策略（写） | `save_strategy_source`、`build` | 需要 `--mcp-write` 才注册；路径经 `pathWithin` 校验 |
| 回测 | `backtest_preflight`、`submit_backtest`、`get_task`、`cancel_task`、`list_backtests`、`get_backtest_summary`、`get_backtest_orders`、`search_backtest_logs`、`compare_backtests` | 提交立即返回任务 ID；订单和日志分页；对比返回指标差值与输入差异 |
| 优化 | `submit_optimize`、`get_optimize_trials` | 依赖 WP2 |
| 数据 | `list_symbols`、`get_series_schema`、`query_series`、`get_data_coverage`、`submit_data_download` | `query_series` 原样返回 `Values`（含自定义字段与 NULL），有行数上限并分页；不暴露 purge、correct、import |
| 知识 | `get_kb`、`list_skills`、`get_skill`、`get_config_schema` | `get_kb` 直接用 `kb.GetKB`；skills 见 3.5 |

契约约定（借鉴 QuantConnect MCP 的异步作业、Nautilus 的结果来源标注）：

- 长任务一律「提交 → 任务 ID → 轮询」，不依赖会话上下文。Web、CLI、Agent 看到的是同一个 `ormu.Task` ID。
- 提交类工具接受 `idempotency_key`，相同键返回同一个任务。
- 每个返回值带来源信息：banbot 版本、任务 ID、时间范围（Unix 毫秒）、时区、分页游标。失败返回结构化错误（阶段、字段、原因），不返回整段日志。
- 预检失败返回字段级诊断，复用 `InspectBacktestRunSpec`。

> 状态：已完成。上表 25 个工具都已注册（优化、取消、对比由 WP9 补，`list_skills`/`get_skill` 由 WP8 补）。边界：`get_strategy_params` 只覆盖已注册的时序策略，因子策略的参数信息来自预检；`submit_data_download` 只下载 K 线。相同幂等键加相同参数返回原任务，参数变了返回冲突。

### 3.3 live 端：受控工具

入口：实盘 API 服务器上的 `/api/mcp`，放在 JWT 鉴权分组内，沿用 `X-Authorization` 与 `X-Account`、`wrapAccount` 的账户校验。不提供 stdio，不挂到 `/api/kline`、`/api/ws` 这些无鉴权分组。

分级与开关（默认全关）：

| 级别 | 工具 | 开关 |
| --- | --- | --- |
| `read`（默认） | `get_bot_info`、`get_balance`、`list_orders`、`get_performance`、`list_strat_jobs`、`get_config`（脱敏）、`tail_log`、`get_exec_status`、`get_risk_summary`、`query_series` | `api_server.mcp.enable: true` |
| `operate` | `set_trading_switch`（暂停或延迟入场）、`close_order`（单笔） | 另需 `api_server.mcp.level: operate` |
| `trade` | `close_all_orders`、`force_enter`、`set_job_params`、`set_job_enabled` | 另需 `api_server.mcp.level: trade`，且每次调用带 `confirm: true` |
| 不提供 | `close_exg_pos`、配置修改、进程启停、凭据相关 | 无 |

配置键（新增，需同步 `config/types.go`、`doc/config.yml`、`01`、`08`）：

```yaml
api_server:
  mcp:
    enable: false        # 总开关
    level: read          # read | operate | trade，全局上限
  users:
    - username: ops
      mcp_level: read    # 用户级上限，实际级别取两者较低者
```

写操作规则：

- 全部经 `biz.RemoteCommandService.Run`，新增 `RemoteSourceMCP = "mcp"`。`Actor` 取 JWT 用户名加客户端名，使现有的「来源:操作者:动作」每秒一次限频对 Agent 单独生效。
- `idempotency_key` 对写工具是必填项（HTTP 侧是可选的 `Idempotency-Key` 头，MCP 侧收紧）。
- 两段式确认：不带 `confirm` 时只返回影响预览（账户、订单数、名义金额），不执行；带 `confirm: true` 才执行。`close_all_orders` 对应现有的 `Confirmed` 字段。
- 沿用已有拒绝语义：`NoTrade` 账户、Hub 机器人不持凭据、因子-only Hub 机器人只读（`errNoOrderManager`）在 MCP 侧返回同样的错误，不另开旁路。
- 低于所需级别的工具不出现在 `tools/list` 里，Agent 看不到也调不到。
- 现有 `acc_roles` 角色字符串是否已在服务端按动作校验需要实现前核实；本方案不依赖它，以 `mcp_level` 为准。

> 状态：已完成（传输偏离）。实际实现：10 个读工具、6 个写工具，级别划分与上表一致（抽查 `web/live/mcp_writes.go`）；`close_exg_pos` 未暴露；带 `Origin` 头的请求一律拒绝。偏离：无会话 JSON 响应，无 SSE；预览金额是估算，执行时按当时状态重新校验；平仓部分失败后的重试结果沿用远程命令服务现有规则，未单独定义。`acc_roles` 核实结论：WP3 新增的四条写路由要求账户 `admin` 角色（`web/live/ops_api.go`），原有写路由（`exit_order`、`close_exg_pos`、`delay_entry` 等）抽查未见按角色校验。未连接真实账户联调。

### 3.4 UI 内 Agent 面板

- **位置**：dev 布局右上角与日志抽屉并列的「助手」抽屉；dash 布局顶栏同样位置。抽屉不遮挡主内容，可带入当前页面上下文（当前回测任务 ID、当前账户、当前品种与时间窗）。
- **后端**：新包 `web/agent`。用 `llm` 包已有的 `ToolCallingChatModel`（GLM 与 OpenAI 兼容）加 eino 的工具调用循环，工具来自 3.1 的注册表，进程内调用。`POST /api/dev/agent/chat` 与 `POST /api/bot/agent/chat` 以 SSE 流式返回文本、工具调用和工具结果。模型取自 `llm_models.*`，未配置时面板显示配置指引，不报错。
- **权限**：面板里的 Agent 与外部 MCP 客户端同级。dev 端默认可提交回测；live 端受 `api_server.mcp.level` 限制，写工具在面板内渲染为确认卡片（展示影响预览，用户点确认后才带 `confirm: true` 再调一次）。模型自己不能完成确认。
- **会话**：首版只存浏览器本地；工具调用结果以任务 ID、订单 ID 引用，点击跳到对应页面。不做服务端会话库。
- **不做**：面板不提供任意代码执行；不把含凭据的配置原文发给模型（只发脱敏配置）。

> 状态：已完成。实际实现：live 端另有 `POST /api/bot/agent/confirm`，确认用绑定用户、账户、动作和参数的一次性凭证，模型给出的 `confirm` 字段会被移除；两端各有 `GET .../agent/status`。边界：下载任务没有详情页可跳；只用本地测试数据和 Chrome 模拟验证过，未调用真实模型供应商。

### 3.5 skills 与 AGENTS 使用说明

交付物（WP8）：仓库内 `kb/skills/` 下的 Markdown（随 `kb` 嵌入，经 `list_skills`/`get_skill` 提供），以及 `bandoc` 的一页接入说明。

- `banbot-research`：研究流程。先 `get_kb` 读对应引擎知识库 → `list_strategies`/`get_strategy_params` → `get_data_coverage` 确认数据 → `backtest_preflight` → `submit_backtest` → 轮询 `get_task` → `get_backtest_summary`、`compare_backtests`。写明成本口径、预热、样本外验证、时间一律 Unix 毫秒、自定义字段与 NULL 的含义。
- `banbot-optimize`：参数空间怎么定、何时用滚动优化、怎么读窗口结果、避免过拟合的检查项。
- `banbot-live-ops`：只读巡检顺序（`get_bot_info` → `get_exec_status` → `get_risk_summary` → `list_orders` → `tail_log`），写操作必须先拿预览、再由人确认，以及各类拒绝错误的含义。

给策略项目的 `AGENTS.md` 片段（写进 bandoc，用户复制到自己的策略仓库）：

```markdown
## banbot Agent 接入
- 研究：MCP server `banbot`（本机执行 `banbot mcp --datadir <数据目录>`，或连接 `http://127.0.0.1:8000/api/mcp`）。
- 开始前调用 `list_skills`，按 `banbot-research` 的步骤做；回测结论必须引用任务 ID。
- 长任务提交后轮询 `get_task`，不要重复提交；重试时带同一个 `idempotency_key`。
- 实盘 MCP 默认只读。任何写操作先取预览并等人确认，不要自行带 `confirm: true`。
- 不要让 Agent 读取或输出含 API key 的配置文件。
```

客户端配置示例同样放在 bandoc（stdio 与 HTTP 各一段），本文不重复。

> 状态：已完成。`kb/skills/` 下三篇已嵌入，`bandoc/{zh-CN,en-US}/advanced/mcp.md` 含客户端示例与 AGENTS.md 片段。片段里的 HTTP 地址应以实际端口 8001 为准（上面原文写的是 8000）。

## 4. 其它 UI 完善

### 4.1 回测：取消、重跑、对比、网格（WP1）

- **方案**
  - `POST /api/dev/cancel_backtest`：对 `runningBtTasks[id]` 的子进程先发中断、超时后强杀，排队中的任务直接标记取消。任务状态新增「已取消」，与「失败」分开（Hikyuu 的教训：终止与成功要有各自的状态和文案）。
  - `POST /api/dev/rerun_backtest`：按原任务的配置快照新建任务；前端「用此配置新建」跳到 `/backtest/new` 并预填，突出与原任务不同的项。
  - `GET /api/dev/compare_metrics?ids=`：返回各任务的指标表、输入摘要（策略版本、时间窗、数据源、费用）与差异字段。新页面 `/backtest/compare`：上方输入差异，中间指标并排（差值着色），下方复用现有资产曲线对比。
  - `POST /api/dev/run_backtest_grid`：接收参数名到取值列表的映射，展开为多个任务并归入同一个批次 ID，有数量上限。列表页按批次折叠，可一键进入对比页。
- **验收**：运行中任务取消后子进程在限定时间内退出，状态为已取消，报告目录不被当作成功结果读取；重跑任务与原任务参数一致；选 2 到 8 个任务能看到指标并排与输入差异；网格提交 N 个组合生成 N 个任务且同批次。
- **注意**：`task.Args` 以空格切分的限制继续存在，网格参数通过配置文件覆盖传递，不拼进命令行。

> 状态：A1、A2、A3 已完成。实际实现：中断后 3 秒强杀；网格上限 64，只接受 `run_policy[].params` 的时序数值参数；超过 8 项的批次进对比页默认选前 8 项；另有 `backtest_snapshot`、`backtest_batch` 两条读路由。边界：旧报告缺快照时版本与成本字段留空。

### 4.2 优化页 `/optimize`（WP2）

- **方案**
  - 后端沿用回测任务的做法：`POST /api/dev/run_optimize` 写入任务，调度器以子进程执行 `banbot optimize` 或 `bt-opt`，解析进度；`GET /api/dev/opt_trials` 读取输出目录里的试验结果（参数、得分、指标）。任务类型与回测区分，共用调度器与并发上限。
  - 前端三块：新建表单（策略、参数范围、采样器、轮数、并发、目标）；试验表（排序、筛选，点一行打开对应明细）；双参数热力图（选两个参数作轴，其余维度用筛选器固定，可切换收益、最大回撤、交易数；缺失格区分未跑、失败、样本不足）。滚动优化额外显示每个窗口的训练区间、测试区间、入选参数与测试结果。
  - 恢复 dev 顶栏里被注释的「优化」菜单项。
- **验收**：从页面发起一次优化并看到进度；完成后试验表行数与 CLI 输出一致；热力图单元格可跳到对应明细；可取消（复用 WP1 的取消机制）。
- **依赖说明**：试验结果的落盘格式需要实现前核实（`hyper_opt.go` 当前写日志与 `detail` JSON）。若现有输出不足以还原试验表，WP2 在 `opt` 里补一个结构化试验文件，并同步 `08` 的 4.5 节。

> 状态：已完成（验收未实测）。核实结论：现有输出不足，新增 `opt/web_trials.go`，由 CLI 子进程为工作台试验写结构化结果。偏离：改动了 `opt/hyper_opt.go`、`opt/common.go`（汇报称保留原日志与明细）；优化调度独立启动并给回测留一个并发名额；取消终止整个进程树；路由多出 `opt_options`、`opt_tasks`、`opt_trial_detail`、`cancel_optimize`。只支持时序策略。未验证：浏览器用模拟 API 测的，没有连真实行情库跑完一次并核对试验行数。

### 4.3 实盘写操作补齐（WP3）

- **`/forceenter`**：在 `remote_command.go` 新增 `RemoteActionForceEnter` 与 runner，由指定的策略任务（策略、品种、周期）经订单管理器发起入场，不直接向交易所下单；`web/live` 新增 `POST /api/bot/force_enter`，前端改调新路径并补确认框（展示账户、品种、方向、金额）。因子-only Hub 机器人和 `NoTrade` 账户返回明确拒绝，前端据此隐藏按钮。实现前核实：execution 路径下时序订单管理器是否支持策略回调之外的入场请求；若不支持，本条改为「移除开仓按钮并在 `05` 支持矩阵写明」，不留坏入口。
- **策略任务**：`set_job_params`（把现有只读弹窗改为可提交，走 `strat_call` 已有的策略回调机制或新增动作，二选一后只保留一条路径）与 `set_job_enabled`（对应 Telegram 的 `/disable`、`/enable` 到任务粒度）。参数校验用策略自己的参数定义。
- **配置在线修改**：只做白名单键（实现前逐个核实运行时是否真能热生效，不能热生效的不进白名单），表单编辑，不提供整份 YAML 在线保存。修改经 `RemoteCommandService` 审计，页面标明哪些键需要重启。
- **审计**：把 `auditLocked` 的记录同时写入持久化存储（实现前核实落在 `ormu` 还是独立 JSONL），新增 `GET /api/bot/remote_audit` 与 `/dash/audit` 页面，按来源（web、telegram、cli、mcp）、操作者、动作筛选。
- **验收**：订单页开仓不再 404，重复提交同一幂等键只成交一次；参数修改后任务表显示新值且有审计记录；只读角色或只读机器人下写按钮不出现；每个新动作都有幂等、限频、拒绝路径的测试。

> 状态：B1、B2、B4 已完成，B3 部分完成／偏离。核实结论：execution 路径下可经 `StratJob.OpenOrder` 和账户订单管理器发起策略回调之外的入场，所以 B1 走「补路由」；审计落独立 JSONL，不进 `ormu`；配置键里只核实了账户入场开关可热生效，因此 B3 只做了入场暂停 1 到 168 小时与恢复（新增动作 `set_entry_pause`），YAML 白名单键修改未做。参数修改走 `OnPostApi`，只有一条路径。未验证：真实交易所成交、浏览器实盘联调。

### 4.4 实时推送与状态页（WP4）

- **推送**：在实盘 API 新增鉴权的事件 WebSocket `/api/bot/ws`（不复用无鉴权的 `/api/ws/ohlcv`），主题为订单变动、余额、任务状态、日志尾部、执行状态。事件只作提示，页面收到后按主题重新拉取对应接口，状态仍以查询接口为准（Nautilus：流式交付与状态恢复分开）。断线自动重连，重连后全量刷新一次；WebSocket 不可用时回退到现有轮询。
- **总览状态条**（`/dash/board`）：四个独立字段，各带更新时间：进程阶段、行情新鲜度（最近一次收数）、执行连通（Hub 或内嵌 provider）、最近对账结果。每项有正常、停滞、异常、未知四态，点击跳到带筛选的日志或订单页。
- **execution / Hub 状态页**（`/dash/exec`）：新增只读接口 `GET /api/bot/exec_status`，展示账本权益与可用额、VirtualLot 列表、在途与未确认订单、最近对账与恢复结果、Hub 连接状态、sender lease 持有者。Hub 机器人下原本被拒绝的页面（交易所订单、流水、成交下载）改为显示「该机器人不持有凭据」的说明，不再报错。
- **风控面板**（`/dash/risk`，只读）：`GET /api/bot/risk_summary` 返回总敞口、按品种与方向的名义金额、保证金占用、当日与累计回撤、入场开关状态。字段全部来自 banbot 账本与 banexg 统一接口，交易所不提供的字段返回空并在页面标注，不写交易所分支。
- **验收**：成交后订单页在数秒内自动更新，无需手动刷新；断开行情后状态条的行情项变为停滞而其它项不受影响；Hub 机器人、内嵌机器人、dry_run 三种情况下状态页都能正常渲染；未登录连接事件 WebSocket 被拒绝。

> 状态：C4 已完成，C1、C2、C3 部分完成。偏离与缺口：推送是周期性刷新提示，不是交易生命周期的逐笔事件；状态条链接没有预设筛选；Hub RPC 不提供远端 sender PID、带时间的对账结果和熔断历史，只绑定 `HubAccountReader` 的机器人只显示余额类指标；「不持有凭据」说明只在执行页，原交易所订单、流水、下载页未接入。订单、任务、日志页的订阅由 WP9 接入。未验证：「成交后数秒内自动更新」只在 Chrome 模拟 WebSocket 下看过，没有真实账户成交。

### 4.5 因子策略视图（WP5）

- **方案**：dev 端在 `UnifiedReport` 增加目标持仓时间线、再平衡记录、因子值快照（数据取自已有的 `resolved.json`、`events.jsonl`、`run.json`）；dash 端新增 `/dash/factor`：当前目标持仓与实际持仓对照、最近一次再平衡、统计套利配对状态。只读，新增 `GET /api/bot/factor_state`。因子值按 `Values` 原样展示，字段名不写死。
- **验收**：因子回测报告能定位到任一再平衡时刻的目标权重与对应事件；因子实盘机器人的 `/dash/factor` 显示目标与实际持仓差异；时序-only 机器人下该菜单隐藏。

> 状态：部分完成。已有：报告内再平衡定位、截断 `events.jsonl` 的容错、`factor_state` 与 `/dash/factor`、时序-only 时菜单隐藏。缺口：Hub 当前目标和策略内部的统计套利配对状态在现有账本查询里拿不到；最新账户计划里没有可识别的因子决策时再平衡时间为空。未连接真实账户验证。

## 5. 工作包拆分

### 5.1 共享文件与合并规则

各包尽量只新增文件。必须改动的共享文件按下表执行，避免并行冲突：

| 共享文件 | 规则 |
| --- | --- |
| `web/dev/api_dev.go` 的 `RegAPI` | 每个包把自己的路由写在自己的新文件里（如 `func (s *DevServer) regBtExtAPI(api)`），`RegAPI` 末尾只加一行调用。不改已有行 |
| `web/live/biz.go` 的 `regApiBiz` | 同上：各包在自己的文件里定义 `regXxxAPI`，`regApiBiz` 末尾各加一行 |
| `biz/remote_command.go` | 只有 WP3 改动（新增动作常量、`switch` 分支、审计落盘）。runner 实现放在新文件 `biz/remote_command_*.go`。WP7 只新增 `RemoteSourceMCP` 常量，由 WP3 代为加入 |
| `(dev)/+layout.svelte`、`dash/+layout.svelte` 的 `menuItems` | 每个包只追加自己的一行菜单项，不调整顺序；最终顺序由集成者统一排 |
| `web/ui/messages/{zh-CN,en-US}.json` | 键名带包前缀（`bt_`、`opt_`、`live_`、`exec_`、`factor_`、`mcp_`、`agent_`），只在文件末尾追加，中英文同时加；不改已有键 |
| `web/ui/src/lib/netio.ts` | 不改。各包的请求函数放在自己的 `src/lib/<模块>/api.ts`，调用已有的 `getApi`、`postApi`、`getAccApi`、`postAccApi` |
| `config/types.go`、`doc/config.yml` | 只有 WP7 新增 `api_server.mcp.*` 与 `users[].mcp_level`；WP3 的白名单不新增配置键 |
| `doc/project/08_entry_opt_web_rpc.md` | 各包只改自己对应的小节（路由清单 2.3.1、对应流程 4.x、扩展指南 7.x），并在自己的包里完成；`README.md` 摘要由集成者最后统一回写 |
| `core/data.go` 的 `Version`、`UIVersion` | 所有包都不改，发版时由集成者统一处理 |
| `go.mod` | 只有 WP6 新增 MCP 依赖 |

> 实际执行情况：大体按表执行。出入有三处：WP9 为清掉类型错误改了 `src/lib/kline/` 多个已有文件；WP7 改了 `web/live/auth.go`、`biz.go`、`main.go` 的鉴权与共用查询，不止一处挂载；WP2 改了 `opt/hyper_opt.go`。另外前端工具自动改了 `web/ui/project.inlang/.gitignore`，提交前需确认是否保留。

### 5.2 工作包

**WP1 回测任务生命周期与对比**
- 目标：A1、A2、A3（4.1 节）。
- 文件：新增 `web/dev/bt_ext.go`、`web/dev/bt_ext_test.go`；改 `web/dev/common.go`（任务状态与取消）；前端 `(dev)/backtest/+page.svelte`、`(dev)/backtest/item/+page.svelte`、`(dev)/backtest/new/+page.svelte`，新增 `(dev)/backtest/compare/+page.svelte`、`src/lib/backtest/`。
- 依赖：无。
- 测试：取消运行中与排队中任务；取消后不读取半成品报告；重跑参数一致；网格展开数量与上限；对比接口在任务缺失指标时的返回。
- 文档：`08` 的 2.3.1、4.6；`doc/help_ui.md`。
- 状态：已完成（`result-wp1.md`）。

**WP2 优化工作台**
- 目标：A4（4.2 节）。
- 文件：新增 `web/dev/optimize.go`、`web/dev/optimize_test.go`；必要时在 `opt/` 新增结构化试验输出文件（不改 `hyper_opt.go` 的优化行为）；前端 `(dev)/optimize/+page.svelte`、新增 `src/lib/optimize/`。
- 依赖：无（取消功能可先用自己的最小实现，WP1 合入后改为复用）。
- 测试：任务提交与进度解析；试验结果读取（含失败试验）；路径约束。
- 文档：`08` 的 2.2、2.3.1、4.5；`doc/usage.md` 与 bandoc 的优化章节。
- 状态：已完成，验收未实测（`result-wp2.md`）。取消已在 WP9 改为与回测共用所有权检查和状态转换。

**WP3 实盘写操作与审计**
- 目标：B1、B2、B3、B4（4.3 节）。
- 文件：`biz/remote_command.go`、新增 `biz/remote_command_enter.go`、`biz/remote_command_job.go`、`biz/remote_audit.go` 及测试；新增 `web/live/ops_api.go` 及测试；前端 `dash/order/+page.svelte`、`dash/strat_job/+page.svelte`、`dash/setting/+page.svelte`，新增 `dash/audit/+page.svelte`、`src/lib/dash/ops.ts`。
- 依赖：无。
- 测试：每个新动作的幂等、并发重复、限频、`NoTrade` 与只读机器人拒绝；审计记录落盘与查询；`web/live` 路由的鉴权与账户校验。
- 文档：`05`（远程命令、支持矩阵）、`08` 的 4.7 与第 8 节。
- 状态：部分完成（`result-wp3.md`）。B3 只做入场开关；测试文件实际是 `biz/remote_ops_test.go`、`web/live/ops_api_test.go`。

**WP4 实盘实时推送与状态页**
- 目标：C1、C2、C3、C4（4.4 节）。
- 文件：新增 `web/live/events_ws.go`、`web/live/status_api.go` 及测试；`live/` 与 `execution/` 里只新增只读的状态快照导出函数（新文件）；前端 `dash/board/+page.svelte`，新增 `dash/exec/+page.svelte`、`dash/risk/+page.svelte`、`src/lib/dash/events.ts`。
- 依赖：无。与 WP3 都涉及 `dash` 目录但页面文件不重叠；`dash/order` 的自动刷新由 WP4 提供 `events.ts`，订单页的接入放在 WP3 合入后的第二批收尾。
- 测试：事件 WebSocket 鉴权、订阅、断开清理；三种机器人形态下状态接口的返回；风控字段缺失时返回空而不报错。
- 文档：`08` 的 4.7；`05`、`06`（状态快照导出）。
- 状态：部分完成（`result-wp4.md`）。缺口见 4.4 小注；订单页接入已由 WP9 完成。

**WP5 因子策略视图**
- 目标：D1（4.5 节）。
- 文件：`web/dev/unified_backtest_report.go`、`src/lib/results/`（`UnifiedReport.svelte`、`report.ts`）；新增 `web/live/factor_api.go` 及测试、`dash/factor/+page.svelte`。
- 依赖：无。
- 测试：报告解析（含不完整的 `events.jsonl`）；`report.test.mjs` 增补；因子状态接口在时序-only 机器人下的返回。
- 文档：`07`、`08` 的 2.3。
- 状态：部分完成（`result-wp5.md`）。Hub 目标与配对状态缺。

**WP6 MCP 核心与 dev 工具**
- 目标：E1（3.1、3.2 节）。
- 文件：新增 `web/mcp/`（注册表、传输、schema、测试）、`web/dev/mcp_tools.go` 及测试、`entry/mcp.go`（`mcp` 命令与 `web --mcp` 参数）；`go.mod`。为复用而从 `web/dev` 处理器抽出的服务函数放在 `web/dev/service_*.go` 新文件，原处理器只改为调用它们。
- 依赖：无。首批工具只覆盖已有能力（策略、回测、数据、知识）；`cancel_task`、`compare_backtests`、优化工具在 WP1、WP2 合入后的第二批补注册。
- 测试：工具 schema 与参数校验；`tools/list` 按写开关过滤；提交回测的幂等；`query_series` 保留自定义字段与 NULL；路径穿越被拒；stdio 与 HTTP 各一条端到端用例。
- 文档：`08`（新增 MCP 小节、CLI 参数）、`README.md` 模块地图、bandoc 接入页。
- 状态：已完成，传输偏离（`result-wp6.md`）。HTTP 用独立端口；第二批工具已由 WP9 补齐。

**WP7 MCP live 受控工具**
- 目标：E2（3.3 节）。
- 文件：新增 `web/live/mcp_tools.go`、`web/live/mcp_auth.go` 及测试；`config/types.go`、`doc/config.yml`；`web/live/main.go` 仅加一处挂载。
- 依赖：WP6（注册表与传输）、WP3（写动作与审计）、WP4（`get_exec_status`、`get_risk_summary`）。只读工具中不依赖 WP4 的部分可在 WP6 合入后先做。
- 测试：默认关闭时端点不存在；各级别下 `tools/list` 的可见集合；用户级上限低于全局上限时取较低者；写工具缺幂等键被拒、不带 `confirm` 只返回预览；限频对 `mcp` 来源生效；Hub 只读机器人的拒绝语义与 HTTP 一致。
- 文档：`01`（配置键）、`05`、`08` 第 5、7、8 节，`doc/config.yml`。
- 状态：已完成，传输偏离（`result-wp7.md`）。无会话 JSON，无 SSE；写工具实现在 `web/live/mcp_writes.go`。

**WP8 Agent 面板与 skills**
- 目标：E3（3.4、3.5 节）。
- 文件：新增 `web/agent/`（对话循环、SSE、测试）、`kb/skills/*.md` 与 `kb` 的读取函数；前端新增 `src/lib/agent/`（抽屉、消息流、确认卡片），两个布局各加一个入口按钮；bandoc 接入说明页。
- 依赖：WP6（注册表）。live 面板的写操作确认卡片依赖 WP7。
- 测试：工具循环的最大步数与超时；模型未配置时的降级；确认卡片必须由用户触发（模型输出的 `confirm` 被忽略）；skills 读取。
- 文档：`08`（`llm` 小节改为描述实际调用方、新增 `web/agent`）、`README.md` 的 `kb` 行、bandoc。
- 状态：已完成（`result-wp8.md`）。未接真实模型；数据外发开关未做。

### 5.3 推荐并行批次

| 批次 | 工作包 | 说明 |
| --- | --- | --- |
| 第一批（无依赖，可同时开工） | WP1、WP2、WP3、WP4、WP5、WP6 | 六个包文件所有权互不重叠，共享文件按 5.1 只追加。WP6 先做依赖验证，再铺工具 |
| 第二批（依赖第一批） | WP7、WP8，以及收尾项 | WP7 依赖 WP3、WP4、WP6；WP8 依赖 WP6（live 确认卡片依赖 WP7，可排在 WP7 之后）。收尾项：WP6 补注册取消、对比、优化工具；订单页接入 WP4 的事件刷新；WP2 改为复用 WP1 的取消 |
| 集成 | 集成者 | 统一菜单顺序、回写 `doc/project/README.md` 摘要、前端编译打包、更新 `Version` 与 `UIVersion`、`git tag` |

> 状态：第一批、第二批已完成，第二批的三项收尾由 WP9 完成（`result-wp9.md`）。集成行未完成：改动未提交，版本号未改，未打 tag；菜单顺序与前端打包未见处理。

若人手不足，优先顺序为：WP3 中的 `/forceenter`（坏入口）→ WP1 → WP6 → WP4 → WP2 → WP7 → WP8 → WP5。

## 6. 风险与待核实项

- **手动开仓的可行性**：execution 路径下是否允许策略回调之外的入场，决定 B1 是「补路由」还是「移除按钮」。WP3 开工第一步核实。
- **MCP 与 fiber 的流式适配**：不通则改用独立监听端口，工具层不受影响。
- **优化试验的落盘格式**：决定 WP2 是否需要在 `opt` 里补结构化输出。
- **配置热生效范围**：白名单宁小勿大，未核实能热生效的键一律标为「需重启」，不提供在线修改。
- **鉴权现状**：`/api/kline`、`/api/ws`、CSV 上传仍无鉴权，登录仍是明文密码比较。新增的 MCP 与事件 WebSocket 都放在鉴权分组内；开放实盘 MCP 写级别前，建议部署在 `127.0.0.1` 或带认证的反向代理之后，并在 `08` 的已知限制里写明。
- **Agent 的数据外发**：面板会把页面上下文和工具结果发给外部模型。默认只发脱敏配置，是否允许发送订单与余额数据做成面板内的显式开关。

> 状态（核实结论）：
> - 手动开仓：可行，B1 已补路由。
> - MCP 与 fiber：流能打开但断开后处理器不退出，dev 端改用独立端口；live 端用无会话 JSON 绕开。
> - 优化落盘：现有输出不足，已补结构化试验文件。
> - 配置热生效：只核实了账户入场开关，其余键未核实，未提供在线修改。
> - 鉴权现状：未变。`/api/kline`、`/api/ws/ohlcv`、CSV 上传、明文密码比较都不在本轮范围；新增的 MCP 与事件 WebSocket 在鉴权分组内。
> - Agent 数据外发：显式开关抽查未见实现；脱敏配置与确认凭证已有。

## 7. 剩余工作与建议

### 7.1 未完成项与已知限制

按价值排序。「改核心」指是否要动 `web/`、`kb/`、文档以外的包：**不需要**=只动 Web 层与前端；**增量**=在 `biz`、`execution`、`live`、`opt`、Hub RPC 等处新增只读导出或钩子，不改现有交易行为。

| 优先级 | 事项 | 来源 | 改核心 |
| --- | --- | --- | --- |
| P0 | 真实环境验收：测试网或小额账户上走一遍 `force_enter`、平仓、任务启停、事件推送、实盘 MCP 写工具的预览与确认；真实行情库跑完一次 Web 优化并核对试验行数；真实模型供应商下的工具循环 | WP2、3、4、5、7、8、9 的「未验证」 | 不需要 |
| P0 | 前端人工点测：各包只做过模拟 API、Chrome 模拟或 HTTP 200 冒烟，没有接真实后端逐页点过 | WP2、4、5、8、9 | 不需要 |
| P0 | 集成发版：提交工作区改动、统一菜单顺序、编译打包前端、更新 `Version` 与 `UIVersion`、打 tag；确认 `project.inlang/.gitignore` 的自动改动 | 5.3 集成行、WP5 | 不需要 |
| P1 | 原有实盘写路由补角色校验：只有 WP3 新增的四条要求 `admin`，`exit_order`、`close_exg_pos`、`delay_entry` 等抽查未见校验 | 3.3「实现前核实」 | 不需要 |
| P1 | Hub 状态补齐：远端 sender PID、带时间的对账结果、熔断历史 | WP4 | 增量（Hub RPC 加只读字段） |
| P1 | 因子实盘状态：Hub 当前目标、统计套利配对状态 | WP5 | 增量（因子实盘入口输出只读状态或事件） |
| P1 | 推送接入逐笔交易事件，替代 2 秒与 6 秒的周期提示 | WP4 | 增量（订单管理器或 execution 加事件钩子） |
| P1 | 平仓部分失败后的重试语义：现在由远程命令服务的幂等结果规则决定，没有明确定义和测试 | WP7 | 增量（`biz/remote_command.go`） |
| P1 | Agent 数据外发显式开关（是否把订单与余额发给外部模型） | 第 6 节 | 不需要 |
| P2 | B3 的 YAML 白名单键在线修改：先逐键核实热生效，核实不了就维持现状 | WP3 | 增量（视键而定，可能涉及配置重载） |
| P2 | Hub 机器人下交易所订单、流水、下载页改为「不持有凭据」说明；状态条链接带预设筛选 | WP4 | 不需要 |
| P2 | 优化工作台、网格、`get_strategy_params` 支持因子策略与非数值参数 | WP1、2、6 | 增量（`opt`、策略参数定义） |
| P2 | 实盘 MCP 的 SSE 或会话：当前无会话 JSON 对工具调用够用，有长任务或进度通知需求再做。stdio 按方案本来就不提供 | WP7 | 不需要 |
| P2 | 下载任务详情页；清理 15 条前端类型警告；旧报告缺快照时对比字段留空的提示 | WP1、8、9 | 不需要 |

### 7.2 尚未覆盖但值得做的新点

| 优先级 | 事项 | 理由 | 改核心 |
| --- | --- | --- | --- |
| P1 | 鉴权加固：`/api/kline`、`/api/ws/ohlcv`、CSV 上传加鉴权，登录密码哈希化 | 第 6 节已列为现状风险；开放实盘 MCP 写级别前应先做 | 不需要 |
| P1 | MCP 与 Agent 的端到端冒烟脚本（起服务 → `tools/list` → 提交回测 → 轮询 → 取消），可进 CI | 现在只有单元级协议往返测试，偏离都出在传输层 | 不需要 |
| P2 | 审计 JSONL 的轮转与保留期；只读 MCP 调用是否记审计 | 文件只追加，长期运行会增长；现在只有写操作留痕 | 增量（`biz/remote_audit.go`） |
| P2 | stdio 模式的任务脱离宿主进程，或在工具返回里提示「进程退出任务即停」 | WP6 的已知限制，Agent 容易踩 | 不需要 |
| P2 | 方案第 2 节「不纳入本轮」的六项（多账户仪表盘、多节点汇总、数据质量总览、告警渠道管理等） | 授权与任务底座已有，可重新排期 | 视项目而定 |

### 7.3 建议的下一批工作包

| 工作包 | 内容 | 依赖 | 改核心 |
| --- | --- | --- | --- |
| WP10 集成与发版 | 提交、菜单顺序、前端打包、版本号、tag、回写 `doc/project/README.md` | 无，先做 | 不需要 |
| WP11 真实环境验收 | 7.1 的两条 P0 验收，按 4.1 到 4.5 的验收条目逐条记录结果，问题回流到对应包 | WP10 | 不需要 |
| WP12 鉴权加固 | 原有写路由角色校验、无鉴权分组收口、密码哈希化 | 无 | 不需要 |
| WP13 Hub 与因子只读状态 | Hub RPC 补 sender、对账、熔断字段；因子实盘输出目标与配对状态；`/dash/exec`、`/dash/factor` 接入 | 无 | 增量 |
| WP14 逐笔事件推送 | 订单与余额变动事件钩子接到 `/api/bot/ws`，保留周期提示作兜底；顺带定义平仓部分失败的重试语义 | 无 | 增量 |
| WP15 UI 与 Agent 收尾 | 数据外发开关、Hub 无凭据说明页、状态条筛选链接、下载任务详情、MCP 端到端冒烟脚本 | WP10 | 不需要 |
| WP16 配置白名单与因子优化 | B3 的键核实与表单；优化与网格支持因子策略 | WP11 的结论 | 增量 |

WP10、WP12、WP13、WP14 互不重叠，可并行；WP11 应在放开实盘 MCP `operate` 或 `trade` 级别之前完成。

### 7.4 后续工作状态

| 第 7.1–7.3 节事项 | 当前状态 |
| --- | --- |
| 真实环境验收、真实后端的人工点测、集成发版 | 继续保留。WP15 使用本地 TimescaleDB 完成 MCP 冒烟与任务取消。真实交易账户、真实模型供应商和完整 Web 优化未验收。 |
| 角色、图表鉴权和登录凭据 | WP12 交付。旧写路由分级需显式启用，图表兼容开关也涵盖 CSV 上传。 |
| Hub 状态、因子目标 | WP13 交付 sender PID、最近成功对账、最近一次熔断及有订单桥的因子目标。余额读取器机器人、配对状态与完整历史仍有缺口。 |
| 逐笔交易提示及同键平仓重试 | WP14 交付。周期刷新与断线轮询继续作为兜底。历史回放需持久事件数据。 |
| 助手数据外发、Hub 凭据说明、带筛选的状态跳转、下载详情、MCP 冒烟和 stdio 提示 | WP15 交付。外发设置是模型配置，Hub 私有订单和持仓页签由 WP16 补齐。 |
| 订单生命周期、平仓预览、研究联动和旧快照提示 | WP16–WP17 交付。独立信号时间、逐笔成交、完整输入指纹和历史试验逐笔明细需要额外证据。 |
| 配置白名单 | WP18 交付两个需重启的键。自动回写实际启动源、自动重启和统一审计页仍缺。 |
| 因子优化与网格、非数值参数、审计轮转、实盘 MCP 会话/SSE、多账户及其它扩展 | 保持待排期。前端静态构建和类型告警见综合复核报告。 |
