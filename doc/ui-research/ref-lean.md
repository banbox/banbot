# Lean 调研

调研基线为 QuantConnect/Lean 的 `5871a1d2832b2e604d65060abce3ecd5d9a14c6a`（2026-12-04）。
在 `/tmp/ref-lean` 做深度为 1 的稀疏克隆，阅读引擎源码、LEAN CLI 文档及 QuantConnect 官方产品文档。
托管界面和工具能力以官方文档为依据，本次采用源码与文档核对，未登录体验或部署策略。见 [Lean 源码树][tree]。

## 1. 引擎架构与运行流程

### 1.1 接入层与运行时

| 层 | 职责 | 源码证据 |
| --- | --- | --- |
| Launcher | 读取环境配置，从队列取作业和策略程序集路径，创建管理器并调用引擎 | [Launcher/Program.cs][launcher]、[Queues/JobQueue.cs][queue] |
| 系统与算法处理器 | 按配置装配 API、队列、消息，以及初始化、行情、历史、交易、定时、结果和存储等组件 | [Engine/LeanEngineSystemHandlers.cs][sys]、[Engine/LeanEngineAlgorithmHandlers.cs][handlers] |
| Engine | 加载策略、连接 brokerage，注入数据、历史和账户服务，运行策略循环并管理生命周期 | [Engine/Engine.cs][engine] |
| 策略循环 | 消费同步后的 `TimeSlice`，推进算法时钟，处理行情、定时和订单事件，递交结果 | [Engine/AlgorithmManager.cs][manager]、[Engine/DataFeeds/SubscriptionSynchronizer.cs][sync] |
| 策略 API | C# 或 Python 策略可使用事件回调。Algorithm Framework 提供 Universe Selection、Alpha、Portfolio Construction、Risk Management 和 Execution 模型 | [Algorithm/QCAlgorithm.cs][qc]、[Algorithm/QCAlgorithm.Framework.cs][framework] |
| 输出 | 结果处理器生成图表、统计、订单事件和日志，通过消息处理器发送或落盘 | [Engine/Results][results]、[Messaging][messaging] |

`AlgorithmManager.Run` 在每个时间片推进策略时钟并更新证券数据，按条件调用 `OnData`，
再调用 `OnFrameworkData`，并在循环中处理订单与结果事件。
Framework 把 Alpha 产出的 Insight 交给组合构建模型生成目标，经风控调整后交给执行模型。
传统事件回调和模型组合都走这条策略运行路径。见 [AlgorithmManager.cs][manager]、[QCAlgorithm.Framework.cs][framework]。

### 1.2 研究、回测、实盘

**研究。** `QuantBook` 继承 `QCAlgorithm` 并初始化历史数据与 Object Store 相关组件。
在 Jupyter 里添加证券订阅、请求历史和指标结果，再用 DataFrame 或绘图库探索。
研究环境可以导入项目里的 Python 代码、通过 API 读回测结果，也可以把研究产物写入 Object Store，
供后续的回测或实盘读取。Notebook 的单元格执行用于验证假设，完整的时序回放与订单仿真由回测完成。
见 [Research/QuantBook.cs][quantbook]、[Research 示例][research-src]、[Cloud Research][research]。

**回测。** 本地队列提供回测作业，`BacktestingSetupHandler` 初始化策略，`FileSystemDataFeed` 提供历史订阅，
同步器推进模拟时间，`BacktestingTransactionHandler` 处理模拟订单，`BacktestingResultHandler` 汇集统计和结果。
结果处理器写出完整结果及单独的 `-summary.json`，Report 可在事后消费回测文件。
云端流程则先提交项目编译，再用 `projectId` 和 `compileId` 创建回测，取得 `backtestId` 后可单独检索订单和图表。
见 [Launcher/config.json][config]、[Engine/Setup][setup]、[BacktestingResultHandler.cs][bt-result]、[Api/Api.cs][api-src]。

**实盘与模拟盘。** 实盘配置使用 `BrokerageSetupHandler`、`LiveTradingDataFeed`、`LiveTradingRealTimeHandler` 和
`LiveTradingResultHandler`。初始化从券商获取持仓和未完成订单，运行中处理实际行情与订单事件。
默认 `live-paper` 配置沿用实盘数据与结果链路，交易处理器使用 `BacktestingTransactionHandler`。
实盘结果处理器发出增量图表、订单事件、持仓及现金等状态，并周期性落盘。见 [Launcher/config.json][config]、
[BrokerageSetupHandler.cs][brokerage]、[LiveTradingResultHandler.cs][live-result]。

**流程边界。** 研究、回测与实盘可复用同一个项目的策略代码、参数和数据访问约定。
研究时的批量历史查询、回测的模拟时钟、实盘的行情可用性与账户状态各有约束。
部署时，配置项里的数据源、交易模式与执行环境仍需要显式选择。见 [Cloud Research][research]、
[Launcher/config.json][config]、[Live Deployment][deploy]。

## 2. UI、CLI、Notebook 与 API

### 2.1 产品入口

Lean 源码树提供 Launcher、Notebook 环境和静态报告生成器，浏览器 IDE 与在线结果工作台由
QuantConnect Cloud Platform 提供。另有独立的 LEAN CLI 和 QuantConnect Local Platform。
Local Platform 是 VS Code 扩展，可在本机或单台服务器运行研究、回测、优化与实盘，也支持云端工作流。
见 [Lean readme.md][lean-readme]、[Report/template.html][template]、[Cloud IDE][ide]、
[Local Platform Features][local-features]、[Local Platform 安装][local-install]。

| 入口 | 常见操作 | 反馈或产物 |
| --- | --- | --- |
| `lean research PROJECT` | 将项目挂载到 Docker 中的 JupyterLab，启动后打开浏览器，可指定端口和历史源 | Notebook 单元格、表格、图表。[CLI Research][cli-research] |
| `lean backtest PROJECT` | 本地 Docker 回测，可指定历史数据源、镜像、输出目录和调试方式 | 实时日志、按次保存的结果文件。[CLI Backtest][cli-backtest] |
| `lean optimize PROJECT` | 设定参数范围、优化目标与约束，运行一组回测 | 候选试验及优化结果。[CLI Optimize][cli-optimize] |
| `lean report` | 读取回测 JSON，可同时传入实盘 JSON，可换模板 | 独立 HTML，可选 PDF。[CLI Report][cli-report]、[Report/Program.cs][report] |
| `lean live deploy` | 选择券商和实盘数据源，启动本机 Docker 实盘 | 部署输出和运行日志。[lean/commands/live/deploy.py][cli-live-src] |
| `lean cloud backtest` | 在云端运行项目，可先用 `--push` 同步本地改动 | 终端进度和网页结果链接。[CLI Cloud Backtest][cli-cloud] |

### 2.2 Cloud 工作台布局与流程

- **项目与 IDE。** 打开项目后进入 Web IDE。中央编辑区打开代码和研究 Notebook，可水平或垂直分栏。
  右侧导航进入 Explorer、Resources 与 Ask Mia。Explorer 提供文件树和大纲，Resources 显示节点及占用项目。
  底部 Console 用 Cloud Terminal 展示 API 消息和日志，用 Problems 聚合代码错误。见 [Cloud IDE][ide]。
- **研究。** 在 Explorer 的项目文件树打开默认 Notebook，等 Jupyter Server 和 Kernel 就绪后逐格运行。
  项目保留 Notebook 与策略源码，研究节点可在 Resources 面板停止。见 [Cloud Research][research]。
- **回测发起与历史。** 在项目 IDE 编译并启动回测，进入本次结果。项目右上角 Backtest Results 打开历史列表，
  可筛选回测或优化、隐藏运行错误、按列排序，点击某一行回到该次结果。见 [Backtesting Getting Started][bt-start]、
  [Backtesting Results][bt-ui]。
- **回测详情。** 运行统计和图表回答表现如何，Overview 提供总体及滚动指标，Report 提供报告下载。
  Orders、Trades、Insights、Logs、Code 提供订单事件、成交归组、信号、日志和该次运行的项目文件。
  图表可按名称显隐、调整布局和时间范围，订单行上的 Asset Plot 可在图中标出订单事件，悬停事件可定位价格和 tag。
  订单与交易可各自导出 CSV，Overview 可下载结果数据。见 [Backtesting Results][bt-ui]。
- **实盘部署。** Algorithm Lab 的向导依次收集券商及凭证、数据源、节点、通知与自动重启选项。
  执行持续在云端节点运行，浏览器用于观察和操作。见 [Live Deployment][deploy]。
- **实盘详情与控制。** 运行统计和权益等曲线置于结果页，Meta 图标记部署、停止和错误。
  Holdings 展开持仓和各币种现金，可以增加订阅和下手工订单。另有 Orders、Trades、Logs、Code 等查询入口。
  Stop 保留持仓，Liquidate 提交平仓订单后停机。两项有独立确认，确认与提交、成交是不同阶段。
  重新部署会重置运行统计，结果历史和日志仍可保留。见 [Live Results][live-ui]、[Algorithm Control][control]。
- **研究看板。** Research Pipeline 以项目卡表示 Idea、Research、Backtest、Paper Trading、Live Trading 等阶段，
  可拖拽流转。卡片是研究进展入口，回测和实盘详情仍是各自的操作入口。见 [Research Pipeline][pipeline]。

本地报告适合分享和归档。Cloud 工作台把任务历史、运行统计、图表、订单、源码与日志组织在同一项目下，
适合在多次实验间回访，以及在实盘中从监控转入排查。见 [CLI Report][cli-report]、[Backtesting Results][bt-ui]、[Live Results][live-ui]。

### 2.3 API 交互

仓库中的 `Api/Api.cs` 是 QuantConnect API 客户端，覆盖项目和文件、编译、回测、实盘、订单、图表、日志与控制命令。
REST 使用用户 ID 及 API Token 派生的带时间戳认证。回测通过 `projectId`、`compileId`、`backtestId` 关联编译与结果，
订单和图表可以分开读。实盘也有独立的状态、持仓和订单读取操作，以及停止、平仓和命令提交操作。
见 [Api/Api.cs][api-src]、[Api/ApiConnection.cs][api-conn]、[REST Authentication][auth]。

## 3. Agent、AI、MCP 与自动化

- **引擎与脚本。** Launcher、结果 JSON 和 CLI 是本地自动化入口。引擎层的消息实现还提供控制台、
  ZeroMQ 流以及进程内事件等接出方式。仓库自带的 API 客户端面向 QuantConnect 服务。
  见 [Launcher/Program.cs][launcher]、[Messaging][messaging]、[Api/Api.cs][api-src]。
- **Ask Mia。** 在 Cloud IDE 右侧打开，按项目上下文工作，能够编辑文件、运行 Notebook 或回测并协助部署。
  QuantConnect Cloud 还提供可配置的 Agent 和 Tasks，支持系统提示词、工具权限、结构化输出，
  部分组织档位可按交易日历调度任务。见 [Cloud IDE][ide]、[Mia][mia]、[AI Agents][agents]、[AI Tasks][tasks]。
- **Remote MCP。** QuantConnect 托管服务通过标准 MCP HTTP 接入，客户端连接 `https://www.quantconnect.com/api/v2/mcp`，
  在浏览器选择组织并授权。官方文档要求组织具备付费 Agent Node。
  会话可能占用节点，与 Mia 和 Agent Tasks 共享容量。该接入由 QuantConnect 平台提供。
  见 [QuantConnect/mcp-server README][mcp-repo]、[MCP Key Concepts][mcp]。
- **工具单元。** 按项目发现和读取、文件编辑和编译、Notebook 单元格读写执行、回测和优化、实盘状态与日志、
  数据集和技能发现等任务组织。所列 `create_live_algorithm` 面向 QuantConnect 模拟券商，
  工具清单同时含独立的 `stop_live_algorithm` 和 `liquidate_live_algorithm`。见 [MCP Tools][mcp]。
- **异步交付。** `create_backtest` 和 `create_optimization` 返回已接受的作业 ID，文档描述完成结果由平台作为新消息送达。
  `read_backtest` 用于读取已完成且有 ID 的结果，订单与日志可分开分页、筛选或搜索。
  项目、作业与产物 ID 使 Agent 可跨对话追溯同一实验。见 [MCP Tools][mcp]。

## 4. banbot 可借鉴的交互

以下为功能建议。banbot 开发 UI 已有策略、数据、新建回测、回测详情和实盘入口，
实盘 Dashboard 已有总览、策略任务、订单、收益、K 线、时序与日志。开发回测包含预检和异步任务调度。
见 [开发布局](../../web/ui/src/routes/%28dev%29/%2Blayout.svelte)、[实盘布局](../../web/ui/src/routes/dash/%2Blayout.svelte)、
[开发与实盘 API](../project/08_entry_opt_web_rpc.md)。

### 4.1 日常研究

1. **让每次回测都能回到原始输入。** 借鉴 Lean 的结果 Code 页与历史表，在 banbot 的回测详情加输入快照入口，
   展示策略版本、有效配置、时间区间、时区、数据源及引擎版本，另设「用此配置新建回测」回到现有预检页。
   历史列表保留失败行和诊断入口，可按策略、区间、状态过滤。对照 [Backtesting Results][bt-ui]、
   [banbot 新建回测页](../../web/ui/src/routes/%28dev%29/backtest/new/%2Bpage.svelte)。
2. **在指标异常处直接定位证据。** 权益或回撤选区联动订单、成交和运行日志，点订单打开对应品种和时间窗的 K 线或时序数据，
   保留过滤条件及 UTC 时间范围，方便复查与导出。概览优先展示可比较的口径，完整表格与日志按需加载。
   对照 [Backtesting Results 的 Asset Plots 和 Orders][bt-ui]。
3. **让 Notebook 与 Web 共享数据入口。** 提供可复用的查询和导出入口，保留时间字段、列类型与 NULL，
   让 Notebook 直接消费 banbot 的自定义时序，并能在研究结论中引用回测 ID、数据版本与结果文件。
   当前 UI 可先提供一份能复现查询的参数。对照 [Cloud Research][research]、[banbot 数据存储](../project/02_data_storage.md)。

### 4.2 实盘单节点 UI

1. **让总览回答当前是否可用。** 在 `/dash/board` 保持节点、账户与模拟或生产模式可见，
   用最新事件时间区分运行中、行情滞后、断连和未知。在同一时间轴标注启动、断连、恢复、异常和停止，
   点击时间点进入匹配的 `/dash/log` 或 `/dash/order`。对照 [Live Results 的 Meta 图与 Logs][live-ui]。
2. **让账户与订单排查连续。** 总览列出持仓、可用余额和挂单摘要，按账户和品种跳转到订单详情。
   由委托行展开接受、成交、撤单及失败事件，行情图定位同一订单时间窗。展示行情时间与账户数据更新时间，
   精度、可用订单类型和连接状态来自 banbot 现有运行时及 banexg 的统一能力。对照 [Live Results][live-ui]。
3. **将停止与仓位处置分别呈现。** 复用后端实际具备的动作，确认前展示账户、影响范围和待处理订单，
   操作后分别反馈已受理、进程状态及成交或剩余仓位。可用动作和措辞按 banbot 当前后端语义确定。
   对照 [Algorithm Control][control]、[banbot 实盘与订单文档](../project/05_biz_orders_live.md)。

### 4.3 Agent 接入

1. **从现有只读和研究任务扩展。** 提供窄操作的工具，例如列策略、查询时序 schema、读回测摘要、分页读订单和搜索日志。
   写操作先覆盖配置预检、提交回测与取消研究任务，复用开发任务的校验和调度。研究与实盘权限独立，实盘首版以只读监控为范围。
   对照 [MCP Tools][mcp]、[banbot 回测任务与实盘 API](../project/08_entry_opt_web_rpc.md)。
2. **共享任务 ID 与结果契约。** 预检返回字段级诊断，提交立即返回任务 ID，状态读接口返回阶段、进度和结构化错误。
   完成时发事件并附产物索引，支持凭 ID 重连或补读。Web、CLI、Agent 用同一个任务 ID，
   提交可携带幂等键，结果可引用输入指纹及运行版本。对照 [MCP 的异步回测与优化工具][mcp]。
3. **让实盘工具服从服务端授权。** 在已有账户归属校验上增加可审计的工具权限，
   有副作用的操作由明确的操作者与账户范围约束。将工具调用和结果关联到运行、账户及订单事件，
   让 UI 和 Agent 都能追溯同一条记录。对照 [MCP 的组织授权及实盘工具][mcp-repo]、
   [banbot 实盘 API](../project/08_entry_opt_web_rpc.md)。

### 4.4 不适用之处

| Lean 的做法 | banbot 的取舍 |
| --- | --- |
| Cloud IDE、项目文件同步、节点选择和组织配额 | 单节点保留已有 SvelteKit 页面与本机部署方式。只有出现跨节点调度需求时，再引入资源选择与队列管理界面 |
| 托管 Notebook、专用研究与 Agent 节点、组织看板 | 优先打通已有数据页、回测任务和导出。需要交互研究的用户可用自己的 Notebook，团队看板由协作规模决定 |
| C# 和 Python 策略模型、Lean 的数据包和券商适配 | banbot 保持 Go 策略及现有运行时，以 `orm.DataSeries.Values` 保留任意时序列与 NULL 语义，券商或交易所差异继续由 banexg 封装 |
| 托管 Mia 与 MCP 会话、组织级资源和自动化范围 | 本机 CLI 与 Web API 可先共享小规模工具契约。是否附加 MCP、模型供应商或对话面板取决于部署、鉴权与工作流需求 |
| Lean 的实盘平仓及停机流程 | banbot 需以账户、仓位归属、未结订单与实际后端动作定义确认和状态回执。跨策略共享账户时，应明确操作者实际能处置的范围 |

[tree]: https://github.com/QuantConnect/Lean/tree/5871a1d2832b2e604d65060abce3ecd5d9a14c6a
[launcher]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Launcher/Program.cs
[config]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Launcher/config.json#L376
[queue]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Queues/JobQueue.cs
[sys]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Engine/LeanEngineSystemHandlers.cs
[handlers]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Engine/LeanEngineAlgorithmHandlers.cs
[engine]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Engine/Engine.cs
[manager]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Engine/AlgorithmManager.cs
[sync]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Engine/DataFeeds/SubscriptionSynchronizer.cs
[qc]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Algorithm/QCAlgorithm.cs
[framework]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Algorithm/QCAlgorithm.Framework.cs
[results]: https://github.com/QuantConnect/Lean/tree/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Engine/Results
[messaging]: https://github.com/QuantConnect/Lean/tree/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Messaging
[setup]: https://github.com/QuantConnect/Lean/tree/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Engine/Setup
[brokerage]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Engine/Setup/BrokerageSetupHandler.cs
[bt-result]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Engine/Results/BacktestingResultHandler.cs#L382
[live-result]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Engine/Results/LiveTradingResultHandler.cs
[quantbook]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Research/QuantBook.cs
[research-src]: https://github.com/QuantConnect/Lean/tree/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Research
[api-src]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Api/Api.cs
[api-conn]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Api/ApiConnection.cs
[lean-readme]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/readme.md
[template]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Report/template.html
[report]: https://github.com/QuantConnect/Lean/blob/5871a1d2832b2e604d65060abce3ecd5d9a14c6a/Report/Program.cs
[cli-live-src]: https://github.com/QuantConnect/lean-cli/blob/master/lean/commands/live/deploy.py
[cli-research]: https://www.quantconnect.com/docs/v2/lean-cli/api-reference/lean-research
[cli-backtest]: https://www.quantconnect.com/docs/v2/lean-cli/api-reference/lean-backtest
[cli-optimize]: https://www.quantconnect.com/docs/v2/lean-cli/api-reference/lean-optimize
[cli-report]: https://www.quantconnect.com/docs/v2/lean-cli/api-reference/lean-report
[cli-cloud]: https://www.quantconnect.com/docs/v2/lean-cli/api-reference/lean-cloud-backtest
[local-features]: https://www.quantconnect.com/docs/v2/local-platform/key-concepts/features
[local-install]: https://www.quantconnect.com/docs/v2/local-platform/installation/install-on-macos
[ide]: https://www.quantconnect.com/docs/v2/cloud-platform/projects/ide
[research]: https://www.quantconnect.com/docs/v2/cloud-platform/research/getting-started
[bt-start]: https://www.quantconnect.com/docs/v2/cloud-platform/backtesting/getting-started
[bt-ui]: https://www.quantconnect.com/docs/v2/cloud-platform/backtesting/results
[deploy]: https://www.quantconnect.com/docs/v2/cloud-platform/live-trading/deployment
[live-ui]: https://www.quantconnect.com/docs/v2/cloud-platform/live-trading/results
[control]: https://www.quantconnect.com/docs/v2/cloud-platform/live-trading/algorithm-control
[pipeline]: https://www.quantconnect.com/docs/v2/cloud-platform/research-pipeline
[auth]: https://www.quantconnect.com/docs/v2/cloud-platform/api-reference/authentication
[mcp]: https://www.quantconnect.com/docs/v2/ai-assistance/mcp-server/key-concepts
[mcp-repo]: https://github.com/QuantConnect/mcp-server
[mia]: https://www.quantconnect.com/docs/v2/ai-assistance/predefined-agents/mia
[agents]: https://www.quantconnect.com/docs/v2/ai-assistance/agents
[tasks]: https://www.quantconnect.com/docs/v2/ai-assistance/tasks

## 5. 借鉴落地情况与后续工作

核对基线：`proposal.md`、`result-wp1..9.md` 与当前工作区源码（2026-12-04 抽查）。
WP1–WP9 的改动均在工作区、尚未提交，下表的「已落地」指工作区代码存在且各 WP 报告的测试通过。
各 WP 均未连接真实交易所账户或真实行情库联调（见各 result 的未完成项），表中不再逐条重复。

### 5.1 借鉴点落地对照

| 借鉴点 | 状态 | 依据 |
| --- | --- | --- |
| 4.1.1 回测回到原始输入 | 部分（WP1） | 已有：详情页「用此配置新建」跳 `/backtest/new?from=`，后端 `backtest_snapshot`、`rerun_backtest`（`web/dev/bt_ext.go`）；取消为独立状态；列表按策略、周期、区间过滤（原有）；失败任务进详情默认打开日志页签。缺：列表无按状态过滤；快照只是配置 YAML，策略源码版本仅出现在 `compare_metrics` 的 `strategyVersion`，详情页没有汇总引擎版本、数据源、时区的输入快照面板 |
| 4.1.2 指标异常处定位证据 | 部分（多为原有能力） | 已有：详情页订单在 K 线上定位（原有）、日志分页加载、MCP `get_backtest_orders` 与 `search_backtest_logs`。缺：权益或回撤选区联动订单与日志；回测页面无订单或成交导出（`routes/(dev)/backtest` 下未见 CSV 或下载入口）；页面日志无搜索 |
| 4.1.3 Notebook 与 Web 共享数据入口 | 部分（WP6） | 已有：MCP `query_series`、`get_series_schema`、`get_data_coverage` 保留自定义字段与 NULL，返回带 `version`、`task_id`、`start_ms`、`end_ms`、游标（`web/mcp/registry.go` 的 `Source`）；数据工具有 export 动作（`web/dev/data_tools.go`）。缺：面向 Notebook 的客户端或示例、页面上「复制可复现查询参数」、数据版本引用 |
| 4.2.1 总览回答是否可用 | 部分（WP4） | 已有：`/dash/board` 四项状态（进程、行情新鲜度、执行连通、对账），各四态并带更新时间，可点到 `/dash/log`、`/dash/exec`。缺：启动、断连、恢复、停止的统一事件时间轴；跳转不带预设筛选（日志页不读 URL 参数，WP4 报告亦列为未完成） |
| 4.2.2 账户与订单排查连续 | 部分（WP3、WP4、WP9） | 已有：订单页含机器人订单、交易所订单与持仓三类及详情弹窗（原有）；事件 WebSocket 驱动订单、任务、日志刷新；`/dash/order?order_id=` 深链；`/dash/exec` 展示账本与在途订单。缺：委托行展开接受、成交、撤单、失败事件（WP4 推送未接逐笔生命周期事件）；订单到 K 线同一时间窗的跳转（`/dash/kline` 只读 `pair` 参数） |
| 4.2.3 停止与仓位处置分别呈现 | 部分（WP3、WP7） | 已有：暂停入场（账户级 `set_entry_pause`、任务级 `set_job_enabled`）与平仓（`close_order`、全部平仓）是独立动作并各自确认；MCP 写工具不带确认只返回账户、订单数、名义金额预览；审计记录含 `submitted`、`close_num`、`fail_num`。缺：Web 端平仓确认仍是通用确认框，无影响范围预览；操作后「已受理、成交、剩余仓位」分阶段回执未见页面实现；进程停止按 proposal 不提供 |
| 4.3.1 从只读与研究任务扩展工具 | 已落地（WP6、WP7、WP9） | 开发端工具见 `web/dev/mcp_tools.go` 等，写源码与构建需 `--mcp-write`；实盘 10 个读工具见 `web/live/mcp_tools.go`。偏离：原建议实盘首版只读，实际另有 6 个写工具（`web/live/mcp_writes.go`），默认关闭并受 `api_server.mcp.level` 分级 |
| 4.3.2 共享任务 ID 与结果契约 | 部分（WP6、WP9） | 已有：提交返回任务 ID、`idempotency_key` 同键同参返回原任务、`get_task` 查询回测与优化、结构化错误（阶段、字段）、预检字段级诊断、来源信息。缺：完成事件推送（仅轮询，stdio 需保持进程存活）、产物索引、输入指纹；CLI 直接运行的回测是否与 Web 共用任务 ID 本次未核实 |
| 4.3.3 实盘工具服从服务端授权 | 已落地大部（WP3、WP7、WP8） | 已有：JWT 与账户校验、全局与用户级别取较低者、低级别工具不出现在列表、`RemoteSourceMCP` 来源、JSONL 审计与 `/dash/audit` 按来源、操作者、动作筛选；助手面板确认用一次性凭证。缺：订单详情反查对应审计记录的入口 |
| 4.4 行 1 Cloud IDE、节点、配额 | 不适用（维持） | proposal §1「不做的事」一致，未引入 |
| 4.4 行 2 托管 Notebook、组织看板 | 不适用（维持） | 未引入；Research Pipeline 阶段卡片也未做，见 5.3 |
| 4.4 行 3 C#/Python 策略模型、数据包 | 不适用（维持） | 新接口按 `DataSeries.Values` 透传（WP6、WP7 测试覆盖自定义字段与 NULL） |
| 4.4 行 4 托管 Mia 与 MCP | 结论已变 | 原文写「是否附加 MCP 或对话面板取决于需求」，实际已做本机 MCP（WP6、WP7）与助手抽屉（WP8）；仍不做托管会话、组织级资源与 Agent 节点 |
| 4.4 行 5 实盘平仓及停机流程 | 部分 | 平仓以预览加确认定义（WP7）；跨策略共享账户时操作者可处置范围的界定本次未在代码中核实 |

### 5.2 本调研文档还需补充的内容

**遗漏的维度**

- 优化：正文只有 `lean optimize` 一行。本地克隆中 `Optimizer/Strategies` 有 Grid 与 Euler 两种搜索策略及目标、约束设置，Cloud 优化结果页的呈现也未调研。WP2 的热力图与滚动窗口实际借鉴自 VectorBT，Lean 侧缺对照。
- 报告：`Report/` 下有 `ReportElements`、`Crisis.cs`、`Rolling.cs`、`DrawdownCollection.cs` 等，正文未列报告的章节构成与所需输入，无法直接指导 banbot 的可分享报告。
- 结果契约：未描述回测结果 JSON 与 `-summary.json` 的字段结构（图表、订单、统计、运行统计、算法配置），而 4.3.2 的「产物索引」正需要这一层对照。
- 参数：项目参数面板与策略读取参数的方式未调研，与 banbot 策略参数声明、网格、优化直接相关。
- 实盘运维：通知渠道、自动重启、命令提交只有一句带过，未形成借鉴点；回测与实盘结果对照（同策略同窗口偏差）未涉及。
- 回测真实性：成交、滑点、手续费、保证金模型的配置与在结果中的呈现未涉及。
- 异常与空状态：编译失败、运行错误、数据缺失、节点不足时界面如何反馈，未调研。

**证据不足或可能过时**

- 托管界面论断全部来自官方文档，未登录体验（文首已声明）。布局细节（右侧导航项、Console 页签、Meta 图、Asset Plot 悬停）应标为「文档描述」，并补截图或录屏佐证。
- 稀疏克隆不含 `Common/`、`Brokerages/`、`Indicators/`、`Tests/`，订单模型、统计口径、券商模型的论断没有源码支撑。
- `lean-cli` 的链接指向 `master`，未固定提交，与引擎基线不可复现对照。
- §4 开头对 banbot 现状的描述是 WP 之前的状态，现已有优化、审计、执行、风控、因子页与 MCP，应加一句指向本节。

**需要联网复核**

- Remote MCP 的接入地址、「需付费 Agent Node」、会话占用节点并与 Mia、Tasks 共享容量。
- `create_live_algorithm` 是否仍仅面向模拟券商；`create_backtest` 完成结果「作为新消息送达」的确切机制。
- Mia、Agents、Tasks 的能力与档位限制（按交易日历调度的可用范围）。
- Local Platform 是否仍为 VS Code 扩展形态及支持的操作系统。
- Research Pipeline 的阶段名称与拖拽行为；Cloud 是否提供回测与实盘对照图。
- 全部 `quantconnect.com/docs/v2` 链接的可达性（文档站改版频繁）。

**可深挖的子系统**

- `Engine/Results` 的增量推送包（采样频率、分片、限流）对照 WP4「事件只作提示再拉取」的取舍。
- `Messaging` 的流式接出与 `Api/Api.cs` 的读接口分页约定，对照 banbot 任务与订单分页。
- `Optimizer` 的目标、约束、并发与提前终止。
- `Report` 的模板机制与回测加实盘合并报告。
- `Research/QuantBook` 读取回测结果与 Object Store 的接口，对照 4.1.3。
- `QuantConnect/mcp-server` 仓库的工具 schema、错误结构与分页参数，与 banbot `web/mcp` 逐项对比。

### 5.3 仍值得做但尚未做的功能

| 功能 | 来源 | 价值 | 是否涉及核心改动 |
| --- | --- | --- | --- |
| 详情页输入快照面板与输入指纹（banbot 版本、策略源码版本、数据范围、费用、时区） | 4.1.1、4.3.2 | 高，复现与对比的基础 | 轻度：若在回测产出中补写指纹需动回测输出；仅汇总已有字段则只改 `web/dev` 与前端 |
| 权益或回撤选区联动订单与日志，订单与成交导出 | 4.1.2 | 高 | 否，前端加只读接口 |
| 回测列表按状态过滤，`list_backtests` 同步加状态参数 | 4.1.1 | 低 | 否 |
| Web 端平仓影响预览与分阶段回执（复用 MCP 预览逻辑） | 4.2.3 | 高，实盘安全 | 否，`web/live` 与前端；不改 `RemoteCommandService` 语义 |
| 订单生命周期事件展开，订单到 K 线时间窗深链 | 4.2.2 | 高 | 深链不涉及；事件展开取决于订单事件是否已持久化，若无则涉及 `biz`、`orm` 订单路径（需先核实） |
| 总览事件时间轴（启动、断连、恢复、异常、停止），日志与订单页支持 URL 预设筛选 | 4.2.1 | 中 | 筛选不涉及；时间轴需 `live`、`execution` 输出生命周期事件，属只读导出的轻度改动 |
| 任务完成推送与产物索引（MCP 通知或开发端 WebSocket） | 4.3.2 | 中 | 否，`web/dev`、`web/mcp` |
| 可分享的单文件回测报告（HTML 或 PDF），可合并实盘区间 | §2.1 `lean report` | 中 | 否，读取已有报告文件 |
| 回测与实盘对照（同策略同窗口的权益与成交偏差） | §2.2 实盘详情（需先复核 Lean 做法） | 高，实盘可信度 | 否，只读两侧结果；口径对齐可能需订单字段补充 |
| Notebook 取数示例或 Python 客户端，页面「复制查询参数」 | 4.1.3 | 中 | 否，须保持 `Values` 与 NULL 原样 |
| 订单详情反查审计记录 | 4.3.3 | 低到中 | 否 |
| 按日程运行的巡检任务（复用 `banbot-live-ops`，只读） | §3 AI Tasks | 中 | 否；涉及模型外发数据范围，需显式开关 |
| 策略研究阶段标记（想法、回测、模拟、实盘） | §2.2 Research Pipeline | 低 | 否 |
| 真实环境联调：真实账户成交推送、真实行情库完整优化、真实模型供应商 | 各 WP 未完成项 | 高，上线前置 | 否，属验证 |
