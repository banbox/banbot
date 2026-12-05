# NautilusTrader 调研

调研对象为官方开源仓库的 `develop` 分支，通过 `git clone --depth 1` 克隆至 `/tmp/ref-nautilus`。
源码固定在 `b3cfb5b7fca74937732dd393b5ae716ea74d5188`（2026 年 12 月 4 日），该快照的 Python 包版本为 `2.0.0rc11`。
下文以 Rust-native v2 候选版为准。上游 README 记录的稳定 Python 1.x 有不同的 API。本文依据源码、示例和文档，未运行交易节点或渲染报告。[仓库 README][readme] · [Python 包配置][python]

## 1. 整体架构与研究到实盘的流程

### 引擎结构

NautilusTrader 以单个节点为运行边界。`NautilusKernel` 装配时钟、消息总线、缓存、组合、数据引擎、风控、执行和 `Trader`，并管理生命周期。
核心交易循环在 Rust 内运行，Python 经 PyO3 编写策略、配置和编排，也可以全程使用 Rust。[架构文档][architecture] · [内核 `crates/system/src/kernel.rs`][kernel]

| 组件 | 负责的工作 |
| --- | --- |
| DataClient／ExecutionClient | 经 adapter 接收市场数据与执行回报，或将通用订单命令转发给场所。 |
| `DataEngine` | 管理订阅与请求响应，处理行情和自定义数据。报价、成交和 Bar 尝试入缓存后再发布，盘口有独立的更新路径。 |
| `MessageBus`／`Cache` | 总线传递事件、请求与命令，缓存提供订单、持仓、账户和品种等状态的索引。可选外部消息传输和持久化各有配置。 |
| `Trader`／`DataActor`／`Strategy` | Trader 管理组件生命周期。Actor 适合数据派生、监测和报告，Strategy 处理交易回调，另可注册执行算法。 |
| `RiskEngine`／`ExecutionEngine`／`Portfolio` | 校验订单和限频、路由与更新订单状态、根据事件维护余额、敞口及盈亏。 |

典型链路是行情适配器 → `DataEngine` → 总线 → 策略回调，以及策略订单 → 风控 → 执行引擎 → 执行客户端 → 回报与状态更新。
回调期间读取的缓存可能领先于当前事件。复盘界面需要保存事件自己的时间和状态，才能重现当时的判断依据。[架构图与事件流][architecture] · [Actor 概念][actors]

### 日常研究与回测

1. **研究数据。** Quickstart 在脚本里定义 EMA 交叉策略、生成合成 EUR/USD 分钟 Bar，再换成实际历史数据。团队可将报价、成交、Bar、盘口和注册后的自定义类型写入 `ParquetDataCatalog`，按品种、类型、时间范围加载。[Quickstart][quickstart] · [数据目录][catalog] · [自定义数据][custom]
2. **快速迭代。** 低层 `BacktestEngine` 由调用者依次配置模拟场所、品种、策略和数据，然后 `run()`。适合内存数据、调试回调、试参数。大数据可以手动分批运行并在末尾 `end()`。[低层教程][low] · [运行语义][backrun]
3. **配置化复跑。** 高层 `BacktestNode` 接收一组 `BacktestRunConfig`，把场所、数据目录、引擎、时间范围和分块参数组织为每次运行的输入。示例先 `build()`，再按配置 ID 注册策略并 `run()`，返回结构化结果。[高层教程][high] · [节点 `crates/backtest/src/node.rs`][bt-node]
4. **核查执行。** 模拟场所显式配置账户、盘口级别、手续费和撮合模型。多数据流按 `ts_init` 回放，同一时间戳跨流按注册顺序，在流内按输入顺序。对依赖同刻自定义信号的 bar 回调，实际可得时间是研究输入的一部分。[回放顺序][backrun] · [撮合流程][btexec]
5. **解释结果。** `BacktestResult` 提供运行标识、区间、事件／订单／持仓数量、分币种盈亏和收益序列。账户、订单、逐笔成交、持仓等报告可导出为 DataFrame，再用 tear sheet 或自编分析解释偏差。[结果 `crates/backtest/src/result.rs`][bt-result] · [报告][reports]

独立试验可创建新节点，反复试参也可按规则重置低层引擎并复用加载的数据。上游建议隔离需要并行的工作进程，同一进程内并发运行多个回测或实盘节点不受支持。[运行与复用][backrun] · [入门文档][getting]

### 沙箱与实盘

| 运行模式 | 数据 | 执行 |
| --- | --- | --- |
| `Backtest` | 历史数据与仿真时钟 | 模拟场所撮合 |
| `Sandbox` | 实时市场数据 | 本地模拟执行 |
| `Live` | 实时市场数据 | 场所执行客户端，可接纸面账户或真实账户，视场所能力而定 |

三种模式共享内核和策略机制。实盘仍需处理异步回报、断连、拒单、部分成交和启动对账。沙箱可检验实时数据、订阅与策略流程，场所回报路径需用相应测试环境验证。[环境与公共内核][architecture] · [实盘差异][live] · [沙箱示例][sandbox]

实盘入口是配置脚本或 Rust 程序。选择运行环境，添加数据和执行客户端工厂，登记策略，再调用 `LiveNode.run()`。场所测试网等选择属于客户端配置，节点环境和执行环境应分别识别。[配置指南][live-how] · [Binance 示例][binance] · [Rust 实盘指南][live-rust]

节点启动依次恢复配置启用的缓存、连接行情并准备品种、连接执行、按配置执行启动对账，最后启动策略。运行期可检查在途订单及订单、持仓一致性。
停止时节点处理剩余事件并断开客户端。未在停机窗口确认的提交可返回带订单 ID 的错误，已确认提交的订单仍须另外核实撤单或仓位情况。[节点生命周期与停机恢复][live] · [对账与运行期检查][reconcile]

## 2. 用户如何交互

### 入口与功能分工

开源路线图将完整前端和仪表盘列为范围之外，定位为单节点研究及交易引擎。仓库实际提供 JupyterLab 示例环境、Python/Rust API、独立回测报告和维护 CLI。[开源范围][roadmap] · [入门文档][getting]

| 入口 | 交互与界面 | 适合的任务 |
| --- | --- | --- |
| JupyterLab／Jupytext | 浏览器打开 JupyterLab，以教程的 `# %%` 为单元，顺序执行策略、数据、引擎、报告代码。表格和 Plotly 图形显示在相应单元的输出区。 | 探索数据、调参、核对成交，保留叙述与计算过程。 |
| Python 脚本／Rust 程序 | 在代码里显式装配节点和组件，从进程日志追踪启动、运行与退出。 | 可版本化复跑、后台任务、实盘进程。官方配置指南建议实盘使用独立脚本或进程。 |
| `nautilus` CLI | Clap 命令树公开 `database` 和 `catalog`。后者的 `migrate-parquet` 支持 `--dry-run` 验证输入 schema。 | PostgreSQL 维护、Parquet 目录迁移。回测与实盘的常规启动入口在 SDK 和示例脚本。 |
| HTML tear sheet | 运行结束生成一张 Plotly 交互式报告，在浏览器打开或在 Notebook 展示，可悬停查看数值和缩放图表。 | 快速浏览收益、风险与季节性，分享或归档一次回测。 |
| 报表 API | `ReportProvider` 可从回测缓存或实盘缓存生成表格，分别查看订单生命周期、逐笔成交、持仓和账户。 | 代码核对、CSV 等下游导出，或在运行节点内用 Actor 定时报表。 |

依据：[教程索引][tutorials] · [JupyterLab 镜像构建][docker] · [实盘配置指南][live-how] · [CLI 命令定义 `crates/cli/src/opt.rs`][cli] · [可视化][viz] · [报告生成][reports]

### 回测报告的实际布局与操作

- **首屏上下文。** 默认左上是运行信息，展示运行 ID、回测窗口、迭代与事件等数量，数据可用时展示各币种期初和期末余额。右上是统计表，按 PnL、收益和通用指标组织。[运行信息与统计表][viz]
- **结果与风险。** 默认依次排布累计收益、回撤、月收益热图、收益分布、滚动 Sharpe、年度收益。默认八个区块用两列四行，支持调整图表顺序、布局和主题，可提供基准收益序列叠加比较。[默认图表与 `GridLayout`][viz-config] · [可用图表][viz]
- **交易核查。** `bars_with_fills` 是可选图，可对指定品种与 Bar 在蜡烛图标出买卖成交。订单、成交和持仓表由独立 API 给出，可在 Notebook 按标识和时间继续核对。[价格与成交叠图][viz] · [报表接口 `analysis/reporter.py`][report-src]
- **离线与明细。** 可以仅用 `BacktestResult` 渲染报告，也可以从预计算数据离线出图。需要高层节点缓存的余额或成交叠图时，应保留对应运行的节点状态，文档示例设 `dispose_on_completion=False`。[结果输入与离线分析][viz] · [报告生成 `analysis/tearsheet.py`][tear-src]

研究教程采用「全局行情 → 局部信号 → PnL → 分布」或多面板时间线帮助理解原因。它们是按课题组织的脚本和图件，可借鉴阅读顺序，实盘订单和策略控制需由使用者构建界面。[外汇 Bar 教程][fx] · [dYdX 做市教程][grid] · [开源范围][roadmap]

## 3. Agent、AI、MCP 与自动化

本次检查的官方源码快照、CLI 命令和文档中，未发现随 NautilusTrader 发布的 MCP server、Agent 工具协议或内置 LLM 工作流。
`AI_POLICY.md` 约束 AI 辅助的项目贡献，路线图将内置 AI/ML 工具和集成超参优化列在范围之外。`FinFeed` 文档提到的 MCP 属于该供应商的产品，并明确排除在 Nautilus adapter 范围之外。[AI 政策][ai] · [路线图][roadmap] · [FinFeed 集成][finfeed] · [CLI 命令定义][cli]

| 已有接入点 | 可用于什么 | 边界 |
| --- | --- | --- |
| `BacktestNode`、`BacktestRunConfig`、`BacktestResult` | 从脚本传入数据和策略参数，批量复跑、提取指标及报告。 | 任务排队、权限、试验参数寻优及产物留存由调用端承担。 |
| Rust `CanonicalBacktestResult` | 用带版本的确定性结果投影做回归比对，记录首个差异的 JSON Pointer 和两侧值。 | 属于引擎的结果契约，工具发现、会话管理和身份控制由外层提供。 |
| `DataActor`、策略回调、`Controller` | 在节点内订阅数据与事件，定时报表，按程序调用启动、停止、移除策略等操作。 | 属于应用内组件或消息面，外部 Agent 需要独立的入口和授权。 |
| 外部消息总线 | 可选 Redis Streams，或 Rust 注入进出站实现。指定类型可序列化输出或经配置流入，`add_stream_processor` 可注册处理器。 | 流式交付与状态恢复分开。部分运维事件只在进程内发布，外层需要显式采集。 |
| 事件存储 | 可记录命令、原始场所报告、对账输出和运行事件。按 run 存放文件和 manifest，可用于审计与恢复。 | 流式市场观测仍在数据目录。持久事件、现场日志和分析报表有各自的数据来源。 |

依据：[回测运行 API][backrun] · [确定性结果源码][bt-result] · [Controller 源码][controller] · [外部消息总线][bus] · [实盘队列监测][live] · [事件存储与 manifest][event]

## 4. 对 banbot 的设计建议

以下是基于 NautilusTrader 工作流的推导。落点使用 banbot 已有的开发 Web、单节点实盘面板及运行产物。[banbot 入口与 Web 文档][ban-web]

### 日常研究

1. **在回测预检展示可复跑的输入。** 在现有「新建回测 → 预检 → 提交」里集中显示策略版本、解析后配置、数据来源与覆盖、时区和起止时刻、手续费及撮合假设。对数据缺口和可得时间给出可展开明细。历史结果提供「复制参数」复跑入口。[Nautilus 回测配置][backrun] · [banbot 回测表单][ban-backtest] · [banbot Web API][ban-web]
2. **报告先交代口径，再解释收益。** 在详情页顶部并排放运行信息和主要指标，下方展示权益、回撤与周期热图。单击订单或异常区间跳到同一时间窗口的价格、成交、策略信号；保留品种、策略、币种筛选与时间上下文。[Nautilus 可视化][viz] · [banbot 回测详情][ban-detail]
3. **让比较视图指出输入差异。** 利用现有 `compare_assets` 和运行产物，选两次 run 后显示策略、时间窗、数据范围、费用、配置差异及缺失口径。相同窗口基准可叠图，详情可导出 HTML 或结构化表格。因子和混合回测可从已有 `run.json`、`resolved.json` 和 `events.jsonl` 提取元信息。[离线报告与基准][viz] · [确定性结果源码][bt-result] · [banbot 回测产物][ban-web]

### 实盘单节点 UI

1. **在现有总览呈现可解释的运行状态。** 按当前 bot 和账户，分别显示进程阶段、行情新鲜度、执行连通性和最近一次对账结果，附更新时间和受影响范围。「传输已连接」与「已同步可交易」用独立字段表示。[Nautilus 生命周期及连接语义][live] · [banbot 实盘总览][ban-board]
2. **从异常摘要进入事件证据。** 只在有数据时展示未确认提交、对账差异、积压等摘要。点击跳至现有订单或日志页并应用筛选，展开时区、账户、策略、内部订单 ID、场所 ID 和最后观察。参考队列监测的触发及恢复双阈值，减少状态抖动。[Nautilus 队列状态][live] · [对账文档][reconcile] · [banbot 实盘导航][ban-dash]
3. **把停止过程和交易结果显示为不同进度。** 节点停机、撤单、订单最终状态和仓位核实各自记录时间与结果。页面保留待确认订单的链接，便于回到场所回报判定。沿用 banbot 的账户鉴权和订单管理路径。[Nautilus 停机提交恢复][live] · [banbot 实盘 API][ban-web]

### Agent 接入

1. **优先复用预检和可查询的运行产物。** 建议提供描述清楚的只读工具，如列出可用策略、查看数据覆盖、预检配置、获取回测摘要及指定时间的事件。若开放回测提交，以结构化参数发起并返回任务 ID，后续轮询任务和产物。浏览器与 Agent 共用服务端校验。[Nautilus 配置化运行][backrun] · [banbot 开发 API][ban-web]
2. **给工具返回值附带来源。** 返回版本、运行 ID、账户范围、单位、时区、新鲜度和分页信息。查询结果引用具体产物或事件编号，让 Agent 能解释「哪一次运行、依据哪条事件」。将敏感配置和交易凭证留在原运行环境中。[Nautilus 运行清单][event] · [banbot 回测产物与实盘账户范围][ban-web]
3. **让外部工具与交易回调解耦。** MCP 可以作为现有 API 的外层适配。实盘首期提供账户范围内的只读摘要，事件流用于提示，状态查询及审计记录提供核实依据。若后续开放实盘写操作，沿用鉴权、账户权限和执行风控，按幂等请求记录操作人、命令和最终结果。[Nautilus 外部消息传输][bus] · [banbot 实盘鉴权][ban-web]

### 不适用之处

- **Notebook 只适合借鉴研究操作。** 它依赖执行顺序和内核状态，用户协作、回测任务跟踪与实盘控制继续由 banbot 的 Web 路由和 Go 服务承载。Nautilus 的开源范围也没有完整的实盘页面设计可供复刻。[实盘配置指南][live-how] · [路线图][roadmap]
- **保留 banbot 的时序模型。** Nautilus 的类型注册、Arrow schema、专用 `Bar` 及纳秒回放约定服务于其引擎。banbot 的时序接口需要保留 `orm.DataSeries.Values map[string]any` 的任意字段、类型、缺失键和 NULL 语义。图表及结果导出可选择展示字段，统一数据链路继续传递完整数据。[Nautilus 自定义数据][custom] · [banbot 时序模型][ban-series]
- **保留 banexg 的适配边界。** 可借鉴标准化连接和对账的状态含义，场所特有报文、参数和路由仍由 banexg 封装。页面按统一状态和能力呈现。[Nautilus 适配端口][architecture] · [banbot 交易所模块][ban-exg]
- **沿用已有执行及存储基础。** 单节点 UI 可先用现有服务与任务表承载，依现有执行事件和报告生成视图。Nautilus 的 Redis、redb、进程单例约束及 Parquet 目录是其实现选择。优化工具和实盘页面仍有 banbot 自身的使用场景。[Nautilus 运行与复用][backrun] · [事件存储][event] · [banbot 入口与 Web 文档][ban-web]

## 来源索引

源码链接固定到本次浅克隆快照。官网概念页面便于导航，递进示例、默认值和实现细节以固定提交为准。

[readme]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/README.md
[python]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/python/pyproject.toml
[architecture]: https://nautilustrader.io/docs/latest/concepts/architecture/
[kernel]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/crates/system/src/kernel.rs
[actors]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/concepts/actors.md
[quickstart]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/getting_started/quickstart.py
[low]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/getting_started/backtest_low_level.py
[high]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/getting_started/backtest_high_level.py
[backrun]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/concepts/backtesting/apis-and-runs.md
[btexec]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/concepts/backtesting/execution-flow.md
[bt-node]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/crates/backtest/src/node.rs
[bt-result]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/crates/backtest/src/result.rs
[catalog]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/concepts/data/catalog.md
[custom]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/concepts/custom_data.md
[getting]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/getting_started/index.md
[live]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/concepts/live.md
[live-how]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/how_to/configure_live_trading.md
[live-rust]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/how_to/run_rust_live_trading.md
[binance]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/examples/live/binance/exec_tester.py
[sandbox]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/examples/live/sandbox/exec_tester.py
[reconcile]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/concepts/execution/reconciliation.md
[roadmap]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/ROADMAP.md#open-source-scope
[tutorials]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/tutorials/index.md
[docker]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/.docker/jupyterlab.dockerfile
[cli]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/crates/cli/src/opt.rs
[viz]: https://nautilustrader.io/docs/latest/concepts/visualization/
[viz-config]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/python/nautilus_trader/analysis/config.py
[tear-src]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/python/nautilus_trader/analysis/tearsheet.py
[reports]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/concepts/reports.md
[report-src]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/python/nautilus_trader/analysis/reporter.py
[fx]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/tutorials/backtest_fx_bars.py
[grid]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/tutorials/grid_market_maker_dydx.md
[ai]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/AI_POLICY.md
[finfeed]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/integrations/finfeed.md
[controller]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/crates/system/src/controller.rs
[bus]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/concepts/message_bus.md#external-egress-and-ingress
[event]: https://github.com/nautechsystems/nautilus_trader/blob/b3cfb5b7fca74937732dd393b5ae716ea74d5188/docs/concepts/event_sourcing.md#run-files-and-manifests
[ban-web]: ../project/08_entry_opt_web_rpc.md
[ban-backtest]: <../../web/ui/src/routes/(dev)/backtest/new/+page.svelte>
[ban-detail]: <../../web/ui/src/routes/(dev)/backtest/item/+page.svelte>
[ban-board]: ../../web/ui/src/routes/dash/board/+page.svelte
[ban-dash]: ../../web/ui/src/routes/dash/+layout.svelte
[ban-series]: ../../orm/readme.md
[ban-exg]: ../project/03_exchange_goods.md

## 5. 借鉴落地情况与后续工作

依据 `proposal.md`、`result-wp1.md` 至 `result-wp9.md` 和当前工作区源码抽查。「已落地」指代码在工作区内且有单元测试；各 WP 均未做真实账户、真实模型供应商或真实行情库联调，下表不再逐条重复这一点。

### 5.1 借鉴点落地对照

| 借鉴点（§4） | 状态 | 依据 |
| --- | --- | --- |
| 研究 1：预检展示策略版本、解析后配置、时区与起止、费用假设 | 部分 | 预检返回 `resolved`、`origins`、`effective_config`（`web/dev/preflight.go`，新建页可展开）。策略版本和费用只出现在对比接口的输入摘要，预检页没有独立呈现。 |
| 研究 1：数据来源与覆盖、缺口和可得时间明细 | 未落地 | `BacktestInspection.DataChecked` 只有字段声明，没有任何赋值处，页面固定提示「数据未检查」。覆盖查询只在 MCP `get_data_coverage` 和数据页；可得时间（同刻信号先后）没有任何呈现。 |
| 研究 1：历史结果「复制参数」复跑 | 已落地 | WP1：`rerun_backtest`、详情页「用此配置新建」（`/backtest/new?from=`）、独立输出目录。 |
| 研究 2：顶部并排运行信息与主要指标，下方权益、回撤、周期热图 | 部分 | 详情页原有指标卡、按品种和日期分组、资产曲线。未新增运行信息块（运行 ID、窗口、事件数、期初期末余额）、月收益热图、滚动 Sharpe、收益分布；本轮没有 WP 负责报告版式。 |
| 研究 2：单击订单或异常区间跳到同窗口价格、成交、信号 | 部分 | 订单 → K 线定位是原有能力（`onOrderAnalysis`）。因子报告由 WP5 增加再平衡时间线到事件的定位（`FactorTimeline.svelte`）。「异常区间」入口和跨标签保留筛选上下文未做。 |
| 研究 3：比较视图指出输入差异 | 已落地 | WP1：`compare_metrics` 返回 `inputs`（策略、周期、品种、时间窗、数据源、费用、参数、策略版本）和 `differences`；`/backtest/compare` 页；WP9 注册 MCP `compare_backtests`。旧报告缺快照时字段为空。 |
| 研究 3：同窗口基准叠图、导出 HTML 或结构化表格 | 未落地 | 源码中没有基准序列输入，对比页没有导出；仍只有原有的 `compare_assets` HTML。 |
| 研究 3：因子与混合回测从 `run.json`、`resolved.json`、`events.jsonl` 取元信息 | 部分 | WP5 的统一报告读取这些产物并容忍截断。对比接口对统一因子报告缺同口径指标和资产曲线，相应列为空（WP1 边界）。 |
| 实盘 1：进程阶段、行情新鲜度、执行连通、对账四项独立状态 | 已落地 | WP4：`dashboardHealth` 的 `process`、`market`、`connection`、`reconciliation`，各带 `state` 和 `updated_ms`（`web/live/status_api.go`），总览状态条。Hub 机器人缺带时间的对账结果，显示未知。「受影响范围」未展示。 |
| 实盘 2：异常摘要进入事件证据，带筛选跳转 | 部分 | `/dash/exec` 列出在途订单并标记 `uncertain`。总览四项只链接到 `/dash/log` 和 `/dash/exec`，没有预设筛选；订单页只支持 `order_id` 参数。没有对账差异和积压摘要。 |
| 实盘 2：触发与恢复双阈值，减少抖动 | 未落地 | 行情停滞是单阈值判定（`dashboardMarketStaleAfter`），没有恢复阈值。 |
| 实盘 3：停机、撤单、订单终态、仓位核实分别记录进度 | 未落地 | 没有停机阶段模型，远程动作中也没有进程停止；proposal 把进程启停列为「不提供」。审计记录有 `submitted`、`close_num`、`fail_num`，但不跟踪订单终态和仓位核实。 |
| Agent 1：只读工具、结构化提交返回任务 ID、与浏览器共用服务端校验 | 已落地 | WP6、WP9：策略、预检、提交、任务、摘要、订单、日志、对比、优化、数据覆盖等工具，handler 复用 `web/dev/service_*.go`，幂等键返回同一任务。 |
| Agent 1：获取指定时间的事件 | 未落地 | dev 工具没有读取 `events.jsonl` 的工具；只有订单分页和日志搜索。 |
| Agent 2：返回值附带来源 | 部分 | `mcp.Source` 含 `version`、`timezone`、`task_id`、`start_ms`、`end_ms`、`next_cursor`。没有统一的账户范围、单位、新鲜度字段，也不引用产物路径或事件编号。凭据留在原环境已做到（`get_config` 只返回公开字段）。 |
| Agent 3：MCP 作现有 API 外层适配，实盘首期只读，写操作沿用鉴权、风控、幂等和审计 | 已落地 | WP7：`/api/mcp` 默认关闭，`read`/`operate`/`trade` 分级，写工具必填幂等键、两段式确认，经 `RemoteCommandService`，审计落 JSONL（WP3）。WP8 的面板确认使用一次性凭证。 |
| Agent 3：事件流用于提示，状态以查询为准 | 部分 | Web 侧 WP4 事件 WebSocket 只发刷新提示，符合该原则。MCP 侧是无会话 JSON 响应，没有事件订阅，Agent 只能轮询。 |
| 不适用：Notebook | 已遵循 | proposal §1「不做的事」；研究流程由 Web 路由与 `kb/skills` 承载。 |
| 不适用：保留 `DataSeries.Values` | 已遵循 | dev 与 live 的 `query_series` 保留自定义字段和 NULL，有测试（WP6、WP7）。 |
| 不适用：保留 banexg 边界 | 已遵循 | 风控与状态字段取自账本和统一接口，缺失返回空（WP4）。未逐文件审查是否有交易所分支。 |
| 不适用：沿用已有执行与存储 | 已遵循 | 未引入 Redis、redb、Parquet 目录；任务沿用 `ormu.Task`，审计用 JSONL。 |

正文 §3 中列为「已有接入点」但 §4 未转成建议、因此也没有落地的两项：`CanonicalBacktestResult` 式的确定性结果比对（首个差异的 JSON Pointer），以及按 run 存放的事件存储 manifest。

### 5.2 本调研文档还需补充的内容

**遗漏的维度**

1. 撮合与成本假设的呈现。上游 `docs/concepts/backtesting/` 下有 `fill-models.md`、`fill-prices-and-matching.md`、`bar-execution.md`、`accounts-and-margin.md`、`simulation-modules.md`，以及 `behavioral_models.md`（可插拔的成交、费用、延迟模型）。本文只在流程第 4 步带过一句，而研究 1 的「撮合假设」建议正需要这些作为字段清单。
2. 确定性与回归。`docs/concepts/dst.md`（种子控制的确定性模拟测试）没有引用。它与 `CanonicalBacktestResult` 一起，是「两次运行是否等价」的完整上游方案，对 banbot 的 `biz/determinism.go` 和复验流程有直接参考价值。
3. 风控引擎。`RiskEngine` 只在组件表出现一行，没有展开交易状态（如 halted、reducing）与下单前检查项，而 proposal 的 C4 风控面板引用了它。
4. 日志与可观测性。`docs/concepts/logging.md`、`live.md` 的队列深度采样（`data_queue_depth`、延迟执行事件计数）没有成表；实盘 2 的「双阈值」建议出处只给了页面链接，没有给出具体指标名和阈值语义。
5. 配置体系。`docs/concepts/configuration.md` 未引用，配置的校验、序列化与配置 ID 如何支撑「可复跑输入」没有说明。
6. 仓库内的 Agent 协作文件。上游根目录有 `AGENTS.md`（贡献者 Agent 的工作规则），§3 只提了 `AI_POLICY.md`。这不改变「无 MCP」的结论，但属于「上游如何约束 Agent」的直接证据。
7. 插件边界。`crates/plugin`（`host.rs`、`manifest.rs`、`boundary.rs`）没有调研，它关系到「外部扩展如何受控装载」。
8. 未覆盖的数据与品种概念：`order_book.md`、`options.md`、`greeks.md`、`continuous_futures.md`、`synthetics.md`、`docs/concepts/execution/algorithms.md` 与 `policies.md`。对 UI 的影响是这些对象各需要什么视图，本文没有判断是否相关。
9. 商业产品与社区前端。本文只依据开源范围得出「无完整前端」，没有查 Nautilus 商业云产品或第三方仪表盘的界面，实盘 UI 的参照物因此偏少。

**证据不足或可能过时的论断**

1. 全文未运行节点、未渲染 tear sheet。§2「回测报告的实际布局」（两列四行、八个默认区块、左上运行信息）是读配置源码和文档得出的，应实际生成一张报告截图核对。
2. `[architecture]` 与 `[viz]` 两个链接指向官网 `latest`，其余固定到提交。官网 `latest` 对应哪个分支没有核实，可能与 `2.0.0rc11` 快照不一致，建议改为固定提交下的 `docs/concepts/architecture.md` 和 `visualization.md`。
3. 快照是 `develop` 上的 rc 版本，API 仍会变。`CanonicalBacktestResult`、事件存储 manifest、`Controller`、`add_stream_processor` 属于新增面，引用时应注明稳定性未知。
4. 「同一进程内并发运行多个节点不受支持」「回调期间缓存可能领先当前事件」两条对设计影响大，只给了文档链接，没有摘出原文位置或源码约束。
5. 「未发现 MCP 或 Agent 工具协议」是否定性结论，文中没有写明检索范围和关键词，不便复核。
6. 来源索引的 banbot 侧链接指向调研时的页面文件；WP1 至 WP9 之后这些页面和 `08` 文档已大幅变化，§4 中「现有」一词描述的是改动前的状态。

**需要联网复核**

- 上游是否已发布 2.0 正式版，rc11 之后报告、事件存储、结果契约有无破坏性变更。
- 官网 `latest` 文档与固定提交的差异。
- 上游或社区是否出现官方 MCP server、Agent 工具或仪表盘（路线图的范围声明可能调整）。
- 商业产品的公开界面资料。

**可深挖的子系统**（本机 `/tmp/ref-nautilus` 克隆仍在，停在同一提交，可直接读源码）

- `crates/backtest/src/result.rs`：规范化投影包含哪些字段、如何处理浮点和顺序。
- `crates/event_store` 与 `docs/concepts/event_sourcing.md`：manifest 结构、恢复流程。
- `docs/concepts/execution/reconciliation.md`：对账的输入、差异分类和处置，可对照 `execution/` 的恢复阶段。
- `crates/system/src/controller.rs`：策略启停、移除的命令集与状态约束，可对照 `set_job_enabled`。
- `python/nautilus_trader/analysis/`：tear sheet 的统计项清单与图表注册机制。

### 5.3 仍值得做但尚未做的功能

「核心改动」指触及回测或实盘执行路径、订单管理、数据链路；只动 `web/`、`web/ui`、报告读取的记为否。

| 功能 | 价值 | 涉及核心改动 | 说明 |
| --- | --- | --- | --- |
| 预检接入数据覆盖与缺口检查 | 高 | 否 | 补上 `DataChecked`：按解析后的品种、周期、时间窗查覆盖，缺口可展开。复用 `dataCoverage` 服务，Web 与 MCP `backtest_preflight` 同时受益。写后读需遵守 QuestDB 可见性规则，本项只读。 |
| 报告首屏运行信息块与输入口径 | 高 | 否 | 详情页顶部固定显示运行 ID、时间窗、时区、数据源、费用、策略版本、订单数，数据取自对比接口已有的输入摘要。 |
| MCP 来源字段补全 | 高 | 否 | `mcp.Source` 增加账户、单位、数据截至时间；回测类结果引用产物相对路径或事件序号。 |
| 回测事件查询工具 | 中 | 否 | `get_backtest_events`：按时间窗和类型分页读 `events.jsonl`，沿用 WP5 的截断容错解析。让 Agent 能回答「依据哪条事件」。 |
| 对比页基准叠图与导出 | 中 | 否 | 以同窗口某品种的买入持有为基准；导出指标表为 CSV 或 JSON。基准序列走现有 `query_series`。 |
| 月收益热图、滚动 Sharpe、收益分布 | 中 | 否 | 由已有逐日资产序列在前端或报告接口计算。统一因子报告需先补同口径日收益。 |
| 状态判定加恢复阈值 | 中 | 否 | 行情停滞、对账停滞使用触发与恢复两个阈值，改 `status_api.go`，补抖动场景测试。 |
| 总览状态带筛选跳转 | 中 | 否 | 日志页和订单页接受查询参数（时间窗、级别、状态、账户），状态条链接带上参数。WP4 已列为未完成。 |
| 确定性结果比对 | 高 | 部分 | 定义带版本的回测结果规范化投影，两次运行输出首个差异的路径。读取层在 `web/dev` 或 `opt`，若要保证投影稳定可能需要报告落盘时固定字段顺序和精度，这一点会触及 `opt` 的报告输出。与多机复验流程直接相关。 |
| 停机与收尾进度 | 中 | 是 | 记录停止请求、撤单、订单终态、仓位核实各自的时间与结果并展示。需要在实盘退出路径和 `execution` 恢复阶段埋点。 |
| 未确认提交与对账差异摘要 | 中 | 是 | 总览仅在有数据时显示计数并可下钻。内嵌机器人可由现有快照导出；Hub 机器人需扩展 Hub RPC 提供带时间的对账结果与熔断历史（WP4、WP5 已指出该缺口）。 |
| 可得时间提示 | 低 | 是 | 标出同一时刻多数据流的先后与自定义信号的可得时间。需要回测数据装载层给出每个序列的可得时间，涉及 `DataSeries` 链路，须保持 `Values` 语义不变。建议先做调研再定。 |
| 实盘 MCP 事件订阅 | 低 | 否 | 当前轮询已够用；若做，沿用「事件只作提示」的约定，复用 WP4 的主题。 |
