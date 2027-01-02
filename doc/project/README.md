# banbot 项目总览

> 本文由 `doc/project/01~12` 各模块文档提炼而成，以当前源码为准。
> 先读本文了解全貌，改动具体模块时再读对应的详细文档。行号和细节以源码为准。**修改本目录文档前先读第 8 节维护规约。**

## 1. 项目是什么

banbot 是一个 Go 编写的量化交易系统，覆盖：策略配置、品种筛选、历史数据管理、回测、超参优化、实盘交易、行情采集、WebUI、通知与远程控制。

- **多市场**：一个 Runtime 持有一组配置的市场（`markets.<label>`：加密、美股/港股/A 股、期货、外汇、债券、期权等），每个市场声明行情场所、下单场所（可无，只研究与回测）和规则 profile。品种由证券主表中的 `Instrument`（sid）标识，没有“当前交易所”。交易日历（[09](09_calendar.md)）、市场规则（[10](10_rule.md)）、定价函数（[11](11_pricing.md)）是与交易所无关的纯包，场所事实经 banexg 翻译后注入。

- **策略引擎**由 `run_policy.engine` 选择，是 `entry.Engine` 注册表中的名字（内置两个；新增引擎只需 `entry.RegisterEngine`（它同时让 `config` 认得该引擎名），见 [08](08_entry_opt_web_rpc.md)「策略引擎」）：
  - `time_series`：时序策略，每个「策略 × 周期 × 品种」一个 `StratJob`，由 `trader.Trader` 分发 K 线/数据并产生进出场请求。
  - `factor`：截面因子 / 多因子组合策略，含统计套利（配对），用 DAG 计算因子，由组合策略（portfolio policy）生成目标持仓。
  - 多个引擎可混合（`entry.Composite`），共用一个 `account.SharedAccount` 与事件时钟，按归属与预算净额执行。
- **K 线跨库归档**：物理表全部受支持字段经版本化通用值载荷传输，保留类型、NULL、时间间隙和品种聚合元数据；导入先检查完成清单并映射 SID，取消信号贯穿活动 SQL，回滚清理有时限；独立时序表不包含在内。
- **任意时序数据**：`orm.DataSeries`（`Values map[string]any`）是统一运行时数据模型，K 线与自定义字段走同一条路径，不得移除或收窄为固定 OHLCV 字段。
- **交易所对接**由外部库 `banexg` 负责，banbot 内禁止写交易所专属分支（见 `AGENTS.md`）。
- **存储**：QuestDB / TimescaleDB 双后端存时序数据（按品种族分表的 K 线 `bar_{family}_{tf}`、证券主表、复权与公司行为、基本面、分组成员、参考序列、换月表、期权链、日历）；SQLite 存订单、权益快照、UI 任务、执行账本。
- **站点构建**：Web UI 使用 SvelteKit 3 和 Vite 8，编译为静态资源。`bandoc/` 使用 Astro Starlight 构建中英文用户文档，多市场相关页在 `bandoc/*/guide/` 的 `multi_market`、`calendar_sessions`、`trading_rules`、`adjustment`、`corp_actions`、`fundamentals`、`universe`、`continuous_futures`、`options_bonds`、`reports`、`upgrade_0_4`。
- **时序回测分析**：回测详情可在 K 线图独立显示策略信号与模拟成交，并在事件表查看拒绝、未成交、成交延迟及无关联订单的信号。
- **开发任务中心**：按工作区查看下载、归档导入、构建、回测和优化，重开任务详情并从研究结果准备后续运行草稿。
- **实盘通知测试**：账户管理员在仪表盘配置页向已配置渠道发送固定测试消息，查看各渠道的接收结果。测试入口使用远程命令幂等、限频和审计。

## 2. 分层架构

```
研究层     lab/afml lab/chan（研究工具箱，L8；生产包禁止 import，archtest 强制）
入口层     main → entry（Cobra 命令、Hub、RunPlan/Launcher 启动、回测/实盘/因子装配；仪表盘 Web 服务由 entry 启动）   web（dev/live/base/inspect/mcp/agent/ui）
运行态层   runtime.Process → runtime.Runtime（任务专属状态）      config（Raw→Spec）
交易业务层 goods（选品） strat（策略/Job） biz（按依赖方向拆为 biz/dashboard < biz/account < biz 共享运行时状态 < biz/control / biz/dataio < biz/rolls < biz/orders < biz/trader） entry/preflight（实盘启动前体检）、biz/audit（审计）、notify/channel（通知渠道）、runtime/plan（数据计划编译） script/signal（脚本信号运行器内核；实盘外壳 LiveShell 在 runtime，不依赖 web） opt（回测/优化）
因子层     factor/store ← factor/core（DAG、Session） ← factor/{inputs,portfolio,input}；factor/panel factor/account factor/stat factor/expr factor/screen factor/runner factor/backtest factor/research factor/strategies/statarb（依赖 runner；分层由 archtest `TestFactorLayering` 强制）
执行层     execution/{dnum ← ledger ← store ← account ← hub|venue}、sim、testkit（单写者 AccountRegistry/AccountHandle、SharedAccount、Hub、多资产账本 Book、持久化、Banexg 适配）
数据层     data（provider/feeder/spider/watcher） orm（DataSeries、Instrument/Catalog、QuestDB/PG、ormo、ormu、orm/derive） series（data↔strat 契约：DataSub、FinDemand、StrategyState/WsJobs/DataJob 端口，与 orm 同层） rtenv（一个 Runtime 的共享句柄 `Env`，与 orm 同层）
市场事实层 exg/{venue ← market, calendarsync, rulemap}（能力访问、场所会话与 MarketCtx、日历/规则转换） market/calendar（交易日历） market/rule（市场规则） market/pricing（债券与期权定价）
基础层     core btime config notify internal 及 pkg/ 通用库（colls fsx textx sysx cliui banio sched stats exprlang cite；stats/risk 为协方差、线代、组合分配，`TestPkgImportGuard` 限定其 import 集合）；marketstate（价格/进度状态，依赖 orm，与 orm 同层）
外部       banexg（交易所） banta（技术指标）
```

关键所有权关系：一个 `Process` 可创建多个 `Runtime`；任务之间不共享可变业务状态，共享物理账户、SID registry、scheduler 须遵守 owner/borrow 契约。`context.Context` 只传取消和 deadline，不作业务状态容器。

## 3. 模块地图与文档索引

| 目录 | 一句话职责 | 详细文档 |
|------|-----------|----------|
| `core/ config/ btime/ pkg/sched/ marketstate/ pkg/banio/ pkg/stats/ pkg/stats/corr/ pkg/exprlang/ pkg/fsx/ pkg/textx/ pkg/childenv/ pkg/colls/ pkg/sysx/ pkg/cliui/ notify/mail/ biz/audit/ cmd/orderinspect/ internal/archtest/ internal/sqlreclaim/ internal/fsroot/ internal/sdkset/ internal/defs/ internal/goroutine/ internal/lifecycle/ internal/lock/ internal/shutdown/ internal/registry/ internal/testenv/ internal/strathooks/ internal/testutil/ internal/trial/ internal/testenv/factorfx/ internal/testenv/klinefx/ internal/capweight/ internal/filelock/ testguard/ scripts/ docker/` | 常量、进程级运行标志与 `core.State`、配置分层合并（Raw→Spec，结构体 tag 驱动的校验/默认值/JSON Schema/文档）、市场/场所/账户/换月/品种池配置（`markets`、`venues`、`base_currency`、`markets.<label>.roll/universe`）的校验、时钟、按 sid 的价格缓存（`marketstate`）、cron 调度器（`sched`）、表达式前端（`pkg/exprlang`：派生序列与因子共用的词法/解析/AST/限额与参数检查，只依赖标准库）、专职工具包（BanIO、统计指标、文件、文本、集合、系统、终端 UI、邮件）、审计（业务层）、启动入口、生命周期日志、离线性能门禁、`internal/{archtest,registry,lock,sqlreclaim,testenv,testutil,defs,trial,goroutine,lifecycle,shutdown,strathooks,sdkset,fsroot}`（`strathooks.Token` 守卫 `strat.Kernel`；`sdkset` 是策略稳定 import 集合的唯一定义，`tool sdk-imports` 与守卫同源；`fsroot` 用 `os.Root` 把文件访问限定在授权目录；`defs`/`trial`：opt、因子 runner 与 research 共用的 Definition 与 Trial 记录；`testenv.Setup` 为测试进程的显式初始化；架构护栏测试 `go test ./internal/archtest/`（含策略 SDK 导出名快照 `TestSDKImportSetSurface`）、泛型注册表、可切换死锁检测的锁、`shutdown` 有序关停钩子栈、`goroutine` 后台 goroutine 启动器：panic 记录并上报运行属主） | [01_foundation.md](01_foundation.md) |
| `rtenv/` | 不可变共享句柄 `Env{Core, Clock, Config 快照, Symbols, Storage, Markets, Kill}`：Runtime 构造一次，`biz`/`data`/`goods` 的 `RuntimeDeps` 与 `engine.State` 内嵌同一个 `*Env`（再加本包独有句柄），不复制这些字段；`Env.MarketOf(ins)` 是品种→市场的唯一入口 | [01_foundation.md](01_foundation.md) |
| `series/` | data 与策略运行时之间的契约层：`DataSub`（= `orm.Subscription`）、`DataSubKey`/`ParseDataSubKey`、基本面 `FinDemand`/`FinLoadFunc`/`FinSyncFunc`/`FinStorageLoader`，以及 data 反向调用策略状态的端口 `StrategyState`、`WsJobs`/`WsJob`、`DataJob`/`FundamentalsLoader`（由 `strat` 实现，经 `data.RuntimeDeps.Strategies` 注入，data 不 import strat） | [02_data_storage.md](02_data_storage.md)、[04_strategy_runtime.md](04_strategy_runtime.md) |
| `orm/ orm/storage/ orm/calendarstore/ orm/catalog/ orm/roll/ orm/adjust/ orm/series/ orm/download/ orm/refdata/ orm/fin/ orm/archive/ orm/schemas/ orm/readmodel/ orm/readmodel/readmodeltest/ orm/qdbx/ orm/ormtest/ orm/storage/storagetest/ orm/catalog/catalogtest/ orm/adjust/adjusttest/ orm/series/seriestest/ orm/derive/ data/ data/pipeline/ data/source/ data/replay/ data/live/ data/spider/ data/fundamentals/ data/sector/ cli/tool/offline/` | `DataSeries` 模型；证券主表（`Instrument` 版本、别名、内存目录 `Catalog`、市场绑定）；按品种族分表的 K 线与复权/公司行为；换月表与连续合约；基本面、分组成员、参考序列与汇率、债券/期权数据；交易日历存储；只读目录/覆盖读模型（`orm/readmodel`，无运行时依赖，稳定表/列契约与 SID 映射校验）；QuestDB/PG 读写与表替换（`orm` 为只含模型与纯逻辑的根包，其下 `storage`→`calendarstore`→`catalog`→`roll`→`adjust`→`series`→`download`→`refdata`→`fin`→`archive`→`schemas` 自底向上堆叠、只允许后者 import 前者，由 `internal/archtest.TestOrmPackageDirection` 守卫；`orm/qdbx`：QuestDB 可见性等待、经校验的表替换与恢复标记、表租约；`orm/ormtest` 与各子包的 `*test` 是只供测试 import 的测试支撑包，由 `TestTestSupportOnlyImportedByTests` 守卫）；派生序列；历史补齐、编译期隔离的 data 子包（`data/source` 数据源框架与内置源、根包 `RuntimeDeps` 与 feeder 核心、`data/replay` 回测回放、`data/live` 实盘接入、`data/spider` 采集进程、`data/fundamentals` 基本面）与回测/实盘共用的 bar 装配流水线（`data/pipeline`）、逐笔归档、Web 与 MCP 共用的时序读取和下载、离线 Tick/绩效工具（`cli/tool/offline`） | [02_data_storage.md](02_data_storage.md) |
| `orm/ormo/ orm/ormu/ orm/sqlitex/ orm/odvalue/` | 订单、权益快照（SQLite）与 UI 任务（SQLite），位于 `orm` 目录下但职责独立；`orm/sqlitex` 是 SQLite 基础设施（`Registry` 持有连接池与建库标记、`TrackedDB`、busy 重试、`BuildQuery`；空间回收策略在 `internal/sqlreclaim`，见 02），`ormo`/`ormu` 只依赖它，不依赖 `orm` | [02](02_data_storage.md)（末尾说明）、[05](05_biz_orders_live.md) |
| `exg/venue/ exg/venue/venuetest/ exg/market/ exg/calendarsync/ exg/rulemap/ goods/` | `venue`：banexg 能力访问（`Capability[T]`/`Require[T]`，会话只持有 `banexg.Venue` 核心接口）与可选能力的包级入口；`market`：市场上下文与场所会话；`calendarsync`/`rulemap`：banexg 日历与市场事实到 `calendar`/`rule` 的转换（`internal/archtest` 的 `TestExgLayering`/`exgMayImport` 约束 `venue ← market`，`calendarsync`、`rulemap` 为叶子）；`market.Markets`/`MarketCtx`/`Venue` 为市场集合、市场上下文与场所会话；`goods`：按（策略, 市场）选品的 producer、品种池与过滤器流水线；国内市场（仅文档 `doc/cn_markets/`） | [03_exchange_goods.md](03_exchange_goods.md) |
| `market/calendar/ market/calendar/ohlcv/` | 纯包（只依赖标准库）：交易日历（交易日、时段、开收盘）与按周期分桶（`Calendar.Bind(tfMS)` 得到的 `Grid`）、`FullDay`（24x7）、模板展开、注册表、报表年化；子包 `ohlcv` 在日历上合成 K 线（依赖 banexg） | [09_calendar.md](09_calendar.md) |
| `market/rule/ market/rule/profile/` | `rule` 纯包（只依赖标准库）：数据驱动的市场规则（`RuleSet`：下单规整、可交易性、费用、保证金、平仓拆分）与 `Spec` 覆盖；子包 `profile` 读取 YAML（依赖 `rule` 与 yaml.v3），内嵌 profile（`profile/profiles/`：bond、cn_future、cn_stock、crypto、forex、hk_stock、us_future、us_stock） | [10_rule.md](10_rule.md) |
| `market/pricing/` | 纯包：债券（应计利息、收益率、久期凸性）、收益率曲线、欧式期权（BSM、Black-76、希腊字母、隐含波动率）的解析定价 | [11_pricing.md](11_pricing.md) |
| `strat/ strat/engine/ strat/kit/ strat/perf/ strat/migrate/ strat/migrate/equiv/ strat/lint/ strat/refusal/ strat/examples/ runtime/ runtime/plan/` | 策略 SDK（`TradeStrat` = `Spec` + `Handlers`、单一数据入口 `OnData`、选项式 `Enter/Exit`、`StratJob` 的 SDK 方法与 `strat.Host` 端口）与 `strat/engine`（`State`、Job 注册表/派发表、加载/轮换、pair update、批量池、执行状态记账，`strat` 不 import 它）、`strat/kit` 会话算法纯函数、`strat/migrate` 策略源码迁移器（`tool migrate-strategy`）与 `strat/migrate/equiv`（仅测试：转换结果在真库上与旧引擎结果的逐单等价回归）、`strat/perf` Job 绩效评分、八个示例策略（含测试）、策略接口（含 `Ins`/`Rules`/`Cal`/`Exposure`/`OnEvent`/`Mapped`/`Fin`/`Option`/`Bond` 等 Job 事实与事件）、StratJob、信号意图、连续合约任务、Job 加载/轮换、Process→Runtime 所有权与启动同步、数据计划编译、内置示例策略 | [04_strategy_runtime.md](04_strategy_runtime.md) |
| `biz/ biz/dashboard/ biz/account/ biz/rolls/ biz/orders/ biz/trader/ biz/control/ biz/dataio/ entry/preflight/ script/signal/ script/signal/examples/ entry/datadir/ data/feaserver/ internal/botlease/ internal/botstatus/ internal/publictext/ internal/startfail/` | 业务层按依赖方向拆成编译器强制的包（`internal/archtest` 的 `bizDirection`）：`biz`（`RuntimeDeps`、`TradingState`、桥配置等共享运行时状态）、`biz/dashboard`（订单/余额变动流）、`biz/account`（`AccountLedger`、`VenueBalances`、`Account`、`IOrderMgr` 契约）、`biz/rolls`（连续合约换月状态机）、`biz/orders`（回测 `SimBroker`、唯一的时序订单管理器 `TSOrderMgr`、时序投影/阶梯止盈/准入、Hub 账户读取器、journal 检查点与接管）、`biz/trader`（Trader、派生序列、每 bar 账户快照）、`control`（远程命令、审批、审计、脚本预授权、熔断、平仓）、`biz/dataio`（离线 K 线/订单缓存工具）、`entry/preflight`（启动前账户体检）、`script/signal`（脚本信号运行器；外壳 `LiveShell`、定时任务与脚本信号接入在 `runtime` 的 `live_hooks.go`、`script_signal*.go`、`script_rules.go`，同在 05 描述）、`entry/datadir`（数据目录初始化）、`data/feaserver`（gRPC 特征服务） | [05_biz_orders_live.md](05_biz_orders_live.md) |
| `biz/aientry/` | AI 提议开仓：请求构造与回答裁决（模拟盘与回放共用）、模拟盘提问方 `Proposer` | [12_llm_advice.md](12_llm_advice.md) |
| `llm/advice/` | 模型决策核心：决策种类与硬性校验（只收紧）、冻结输入、期限与按日预算、SQLite 决策记录与 JSONL、姿态时间轴、回放与打分；模型调用经 `Backend` 接口注入 | [12_llm_advice.md](12_llm_advice.md) |
| `execution/ledger/` | 纯内存记账内核：领域类型、多资产账本 `Book`（现金、持仓、保证金、期权/债券）、品种估值/保证金/结算模型、`Ledger`/`Sleeve`、订单状态机转移表、纯规划与结算事件发射；零 I/O | [06_execution.md](06_execution.md) |
| `execution/store/` | 账户级持久化：`Store`、类型化 `Repository`（SQLite 与内存实现）、schema 与迁移、发送方租约、事件归档 | [06_execution.md](06_execution.md) |
| `execution/account/` | 账户服务：单写入者账户所有权（`AccountRegistry`/`AccountHandle`）、`SharedAccount`/`SharedAccountBorrow`、`ExecutionAdapter`/`SimulatedVenue` 契约、pending 引擎、时序命令、策略政策、提交失败策略、恢复与对账、只读状态 | [06_execution.md](06_execution.md) |
| `execution/hub/ execution/wireclone/` | Hub 与 RPC：`Hub`、`HubServer`/`HubClient`、`LocalHubPort`、泛型路由与线格式 | [06_execution.md](06_execution.md) |
| `execution/venue/` | 适配器实现：`BanexgAdapter`、行情流、`PaperAdapter`、`CrossVenuePaper`、`SettleHost` 构造器、`FencedSender`；承载跨层场景测试 | [06_execution.md](06_execution.md) |
| `execution/sim/ execution/testkit/ execution/dnum/` | `sim`：回测专用 OHLC 撮合核与回测记账规则、模拟盘门面（可导入其余 execution 包，反向不成立）；`testkit`：仅测试用的真实执行栈夹具；`dnum`：精确十进制 | [06_execution.md](06_execution.md) |
| `factor/core/ factor/core/coretest/ factor/store/ factor/inputs/ factor/panel/ factor/portfolio/ factor/input/ factor/account/ factor/expr/ factor/screen/ factor/runner/ factor/runner/runnertest/ factor/strategies/statarb/ factor/backtest/ factor/research/ factor/stat/ pkg/stats/risk/ lab/afml/ lab/chan/` | 因子 DAG 与表达式、Session/Batch（core）、版本存储（store）、基本面与成分输入（inputs）、日频面板（panel）、组合与生命周期策略（portfolio）、历史输入（input）、账户接纳（account）、选股漏斗（screen）、运行装配（runner）、统计套利策略（strategies/statarb）、研究与回测；`factor/stat` 生产统计内核，`pkg/stats/risk` 协方差/线代/组合分配，`lab/*` 研究工具箱（不被生产包 import） | [07_factor_engine.md](07_factor_engine.md) |
| `kb/` | `GetKB` 读取时序、因子、统计套利与脚本知识库（`RegisterReference` 让上层包注册生成型参考段，脚本 API 表由 `script` 注册）；`ListSkills`/`GetSkill` 读取供开发 MCP 与助手使用的嵌入式工作流 | [../README.md](../README.md)「AI 知识库」 |
| `script/ script/hosts/ script/stratjs/ script/sandbox/` | 嵌入式 JS 脚本引擎（goja）：固定槽位（research/ui/filter/signal/strategy/entry_filter/portfolio）的输入输出契约、能力绑定与沙箱、版本库与热切换、确认策略；`script/hosts` 是只读数据面；`script/stratjs` 把 strategy 槽脚本适配为 `strat.TradeStrat`（`js:<name>`，`stratjs.Register()` 注册前缀解析器，`strat` 不 import `script`） | [../../script/README.md](../../script/README.md)、[04](04_strategy_runtime.md)、[08](08_entry_opt_web_rpc.md) |
| `cli/ cli/cmdkit/ cli/data/ cli/kline/ cli/series/ cli/tick/ cli/instrument/ cli/live/ cli/opt/ cli/research/ cli/tool/ cli/mcp/ entry/ opt/ opt/metrics/ opt/report/ opt/tools/ opt/search/ opt/repro/ notify/channel/ notify/ main.go` | CLI 命令（`cli/<group>`，每命令自有 `Options`）与装配（`entry`）、回测与超参优化（`TrialRunner` 派生运行时 + 共享行情缓存 + 进程内并行试验）、采样器与选择器注册表（`opt/search`）、纯指标（`opt/metrics`：夏普/索提诺/Ulcer/年化因子）与字节稳定的报告写入器（`opt/report`：图表、卡片、文本表、`orders.csv`、`detail.json`）、独立工具（`opt/tools`：资产合并、结果压缩）、确定性结果比对（`opt/repro`）、通知渠道与 Telegram（`notify/channel`）、通知端口与消息类型（`notify`，biz 只依赖它） | [08_entry_opt_web_rpc.md](08_entry_opt_web_rpc.md) |
| `web/ web/base/ web/dev/ web/live/ web/credential/ web/inspect/ web/ui/` | 共享 API、开发 Web API、实盘 API 与鉴权、凭据生成、独立巡检进程、前端静态资源与 SvelteKit 源码 | [08_entry_opt_web_rpc.md](08_entry_opt_web_rpc.md) |
| `web/live/common/ web/live/access/ web/live/safeguard/ web/live/portfolio/ web/live/orders/ web/live/dashboard/ web/live/gwlink/ web/live/calllog/ web/live/advice/ web/live/scriptreg/` | 实盘 API 的领域子包（共享核心、登录与令牌、审批与熔断与脚本预授权、账户读取、订单、仪表盘状态、网关链路、AI 客户端调用记录、实盘脚本注册表），每包非测试代码不超过 3000 行；`web/live` 保留组合根与端到端测试 | [08_entry_opt_web_rpc.md](08_entry_opt_web_rpc.md)「实盘 API 包布局」 |
| `web/mcp/ web/mcp/gateway/ web/mcp/pairing/ web/scriptmcp/ web/agent/ web/agent/session/ llm/` | MCP 工具、资源与提示注册，参数 schema、授权过滤、结构化错误、任务进度通知；独立只读网关与配对令牌；脚本 MCP 工具；浏览器助手（`web/agent`，会话存储 `web/agent/session`）；模型访问（`llm`：GLM/OpenAI 兼容聊天模型，Claude/OpenAI/GLM 结构化调用与计价） | [08_entry_opt_web_rpc.md](08_entry_opt_web_rpc.md)「开发端 MCP」「独立只读 MCP 网关」「浏览器助手」 |
| `pkg/cite/` | 回答中数字与工具结果的出处匹配 | [08_entry_opt_web_rpc.md](08_entry_opt_web_rpc.md)「pkg/cite」 |
| `web/wshub/` | 三类 WebSocket 共用的泛型 `Hub[K]`（每客户端有界队列与写协程）与 `Topic[M]` 主题声明 | [08_entry_opt_web_rpc.md](08_entry_opt_web_rpc.md)「WebSocket Hub」 |
| `web/dev/common/ web/dev/data/ web/dev/editor/ web/dev/backtest/ web/dev/research/ web/dev/tasks/ web/dev/deploy/` | 开发 Web 的薄适配领域包（`web/dev` 全树非测试代码 ≤5000 行、每包 ≤1000 行，`TestWebAdapterPackagesStaySmall` 守护；业务在 `web/workspace/*`）：`common.Core` 是共享运行时服务（数据运行时、路径、SQLite 注册表、调度器句柄、状态/WebSocket 广播、报告服务、MCP 写幂等与任务视图辅助；`Bind`/`ReadMeta` 等操作辅助在 `web/workspace/devapi`）；`data`（品种与序列读取、下载与维护工具、诊断、命令面板）、`editor`（策略源码编辑、构建、脚本运行）、`backtest`（回测提交与调度、报告与 artifact、对比与复现、MCP 回测工具）、`research`（优化、草稿、研究工作流、因子研究）、`tasks`（任务中心）、`deploy`（托管模拟盘部署、部署包、配置向导、连接令牌）各持 `Handlers{*common.Core, 所需同级}`；`web/dev` 根包只做 `DevServer` 组装、路由与 MCP 注册表汇总 | [08_entry_opt_web_rpc.md](08_entry_opt_web_rpc.md)「开发 Web 包布局」 |
| `web/workspace/btops/ web/workspace/devapi/ web/workspace/devws/ web/workspace/httpguard/ web/workspace/access/` | 开发 Web 适配所需的、不依赖 `web/dev` 的共享件：`btops`（回测报告、文件/流式回复与 MCP artifact 工具的操作表）、`devapi`（统一错误映射、操作元数据辅助、MCP 参数与幂等日志、MCP 资源与提示词嵌入、命令行参数与 MCP 监听）、`devws`（开发端 WebSocket 主题、构建状态与读循环）、`httpguard`（高级数据诊断的严格查询、请求体上限与同源守卫）、`access`（研究 API 密钥服务） | [08_entry_opt_web_rpc.md](08_entry_opt_web_rpc.md)「开发 Web 包布局」 |
| `web/approval/` | 实盘审批领域：SQLite 审批账本与额度占用、规则策略与预览、派发守卫与对账；不依赖 fiber 和 `web/live`，宿主经 `Ports` 注入运行时服务 | [08_entry_opt_web_rpc.md](08_entry_opt_web_rpc.md)「实盘审批包」 |
| `web/workspace/deploy/ web/workspace/setup/ web/workspace/pkg/ web/workspace/fail/ web/workspace/confirm/` | 与传输层无关的开发端业务：托管模拟盘部署（运行器、预览与转实盘检查）、工作区配置（YAML 编辑、表单草稿、连接探测、首检）、实盘部署包构建、共用的无传输层错误 | [08_entry_opt_web_rpc.md](08_entry_opt_web_rpc.md)「Web Operation 层与 OpenAPI」 |
| `web/op/ web/connect/ web/opgen/` | Web 操作层（`Operation` → Fiber 路由、MCP 工具、OpenAPI 3.1、统一错误与主体）、开发端与实盘共用的配对令牌服务、生成 `api.gen.ts` 的命令 | [08_entry_opt_web_rpc.md](08_entry_opt_web_rpc.md)「Web Operation 层与 OpenAPI」 |
| `web/workspace/task/ web/workspace/report/ web/workspace/artifact/` | 开发端工作区业务（不 import `web/dev`；`task` 不依赖任何 web 包，三者都不直接 import Fiber 与 `web/op`）：任务状态生命周期与参数规则（`--flag` 形式，含旧单横线参数迁移与重跑参数）、任务日志脱敏与读取、失败摘要、报告收集与路径约束、任务中心列表与幂等提交、构建/维护任务记录；回测报告读取（目录布局、列表/详情/订单分页、统一报告与因子时间线、订单生命周期、信号、日志分页与回放时刻识别、对比、复现比对 `Determinism`、网格）；回测 artifact 批量/网格提交、重跑与受限读取器 | [08_entry_opt_web_rpc.md](08_entry_opt_web_rpc.md)「Web Operation 层与 OpenAPI」 |
| `web/workspace/task/sched/ web/workspace/optimize/ web/workspace/scriptrun/` | 开发端任务执行（不 import `web/dev`；`task/sched` 不直接 import Fiber 与 `web/op`，`optimize` 用 `web/op` 的类型，`scriptrun` 直接用 Fiber 回复流）：回测调度器、优化派发、执行租约与启动恢复；优化请求校验（`BuildJob`）与结果读取；脚本运行执行体与结果分页；回测提交与数据维护运行记录 | [08_entry_opt_web_rpc.md](08_entry_opt_web_rpc.md)「Web Operation 层与 OpenAPI」 |
| `web/workspace/data/ web/workspace/research/` | 开发端存储数据与研究服务（不 import `web/dev`；两者直接使用 Fiber 与 `web/op`）：数据审计报告、序列诊断与下载规则、命令面板、数据工具校验；因子草稿与研究任务、研究 run 目录、回测草稿与覆盖、预检报告与策略目录（`Inspection`、`Catalog`）、基准 | [08_entry_opt_web_rpc.md](08_entry_opt_web_rpc.md)「Web Operation 层与 OpenAPI」 |
| `web/workspace/editor/ web/workspace/symbols/ web/workspace/runcfg/ web/workspace/strategy/` | 开发端工作区业务：策略工程的文本读写、文件操作与路径守卫、文件树、策略模板与 Agent 脚手架、交叉编译；已存储品种的覆盖、品种检索、缺口与 OHLCV 视图；回测请求配置快照与必填项校验；已注册策略参数声明 | [08_entry_opt_web_rpc.md](08_entry_opt_web_rpc.md)「Web Operation 层与 OpenAPI」 |
| `research/ packaging/mcp/ scripts/mcp-smoke/` | 外部时序策略的 schema 3 Go 工作流、离线验收、技能与可选 Python 分析工具；Claude Code 插件与技能打包；MCP 冒烟测试程序 | [08_entry_opt_web_rpc.md](08_entry_opt_web_rpc.md#外部策略研究支持包) |

非 Go 目录与独立文档：

- 用户文档：`bandoc/`（Astro Starlight，中英文各一套，见 `bandoc/AGENTS.md`）。开发文档：`doc/`（入口 [../README.md](../README.md)），其中运行时上下文与数据库约定已并入 [01](01_foundation.md)「进程与运行时」和 [02](02_data_storage.md)。
- 部署：`docker/`（`README.md`、`gateway.md`）；`tmp/` 只含 `go.mod`（独立模块，隔离本地实验，不参与 `./...`）。
- 时序数据开发指南：[../custom_data.md](../custom_data.md)；用户流程见 `bandoc/*/guide/custom_data.md`。
- 因子与统计套利：用户指南在 `bandoc/*/guide/factor.md`、`statarb.md`；表达式与指标参考 [../factor_expression_guide.md](../factor_expression_guide.md)、[../factor_indicators.md](../factor_indicators.md)、[../factor_research_extensions.md](../factor_research_extensions.md)；引擎实现见 [07](07_factor_engine.md)。
- BanIO 协议：[../banio.md](../banio.md)；Web UI 源码索引：`web/ui/README.md`。
- 策略编写知识库：[../../kb/](../../kb/)（`kb_{ts,factor,statarb,script}_{cn,en}.md`；代码中用 `kb.GetKB("cn"|"en", "ts"|"factor"|"statarb"|"script")`，见 [../README.md](../README.md)）
- execution 各包自带 `doc.go`（职责与不变式）及：`execution/hub/HUB.md`、`execution/account/RECOVERY.md`、`execution/venue/CROSSVENUE.md`、`execution/ledger/OPTIONS.md`

## 4. 核心数据流

1. `entry` 解析命令与配置，生成唯一 Spec，由 `NewRunPlan` 得到纯数据运行计划（Profile/Engine/Topology/Services，合法性规则在 `config/run_plan.go`，与 Web 预检共用），按配置 `markets` 创建市场与场所会话，创建 `Process` 与 `Runtime`，注入配置快照、存储、市场、取消信号，并执行 `Runtime.SyncMarkets`（证券主表同步、配置品种名解析）；实盘机器人经 `Launcher` 的固定阶段启动（见 [08](08_entry_opt_web_rpc.md)「启动架构」）。
2. 按 `run_policy.engine` 经注册引擎分派（`Engine.Plan/Backtest/Live`）：时序 → `goods` 选品 + `strat` 生成 Job；因子 → `factor/runner`（统计套利经 `factor/strategies/statarb` 注册）构建定义、Universe、决策计划。
3. `data` 把行情或第三方数据统一转成 `orm.DataSeries`（回测由 `HistProvider`+feeder 回放，实盘由 `LiveProvider`+`LiveSpider`）。bar 的对齐与闭合时刻由品种的交易日历（`orm.Instrument.Calendar()`，[09](09_calendar.md)）给出，K 线按品种族存入 `bar_{family}_{tf}`，读取时按市场 `adjust` 复权。
4. 时序：`trader.Trader` 分发到 Job，策略经 `Enter/Exit` 选项产生请求（内部 `EnterReq/ExitReq`，只入队不下单），经回调交给订单管理器。因子：快照冻结当轮可见数据 → Session 计算 → 组合/policy 生成目标。
5. 订单：回测用 `SimBroker`（`biz/orders/odmgr*.go`，撮合核在 `execution/sim`，与 dry_run 的 `PaperAdapter` 分离），待成交单拒绝非有限候选成交价，OCO 组先校验所有已匹配候选再选成交腿；实盘与 dry_run 一律走 `execution`（`TSOrderMgr` / 共享账户 `account.SharedAccount`，先落库、后发送的状态机），Hub 模式经本机 Unix socket RPC；各能力在回测、dry_run、实盘中的支持情况见 [05](05_biz_orders_live.md)「支持矩阵」。资金、持仓、保证金统一由 `ledger.Book`（经 `account.AccountLedger` 暴露给订单管理器与 `VenueBalances` 读视图）记账；连续合约换月与到期保护见 [05](05_biz_orders_live.md)「5b. 连续合约」。
6. `orm` 持久化 K 线、时序、订单、任务。`web`/`notify/channel`/`runtime`（实盘外壳）提供监控、控制与通知。实盘仪表盘按账户订阅订单、余额和生命周期变动，按事件刷新 HTTP 快照。停机和恢复时间轴跨重启保留最近两次运行。独立 `inspect` 进程定时读取节点诊断，仪表盘按账户展示最近巡检快照。

订单详情按需读取实盘账本或可选的纯时序回测生命周期文件。交易诊断使用本地历史行情与已平仓订单计算，见 [08](08_entry_opt_web_rpc.md)「订单详情与平仓预览」。

## 5. 关键约定与易踩坑

- **交易所无关**：差异全部在 banexg；banbot 里不得出现 `if exchange == "xxx"`。
- **DataSeries 兼容**：不引入 typed OHLCV 快速路径；聚合、复权、序列化、DataHub、feeder 必须保留自定义字段及其类型/NULL 语义。
- **QuestDB WAL 写后读**：写入后不能凭一次即时读取做回退或破坏性操作；`DROP/RENAME` 表替换前必须验证替换表快照；可见性超时要保留恢复标记。相关改动必须带超时/轮询路径或删除前验证的回归测试（规则、各写入路径的等待与超时处理、回归测试清单见 [02](02_data_storage.md)「9. QuestDB 写后读、表替换与恢复标记」）。
- **测试与数据库**：默认 `go test ./...` 不需要任何数据库，也不需要网络。只为取 K 线/品种/元数据的测试用内存替身：`orm/ormtest`（内存品种库、K 线/元数据 fake）与 `orm/series/seriestest.MemRepo`（内存 `series.SeriesRepo`，保留 `Values` 自定义列与 nil/NULL、已答覆盖与已知空区间语义），消费方接口见各包（如 `data/source` 的 `SeriesRepo` 形参、`web/dev/data` 的 `Handlers.series` 注入点）。测试分三种模式：（1）默认，不设开关：无数据库、无网络。（2）带库：后端契约、QuestDB WAL 可见性/表替换、迁移与端到端（`entry` e2e）测试需要真库，设 `BANBOT_TEST_INTEGRATION=1` 加 `BANBOT_TEST_QDB_URL` / `BANBOT_TEST_PG_URL` 启用（`web/dev/data` 的 PG 测试用 `BANBOT_TEST_SERIES_DOWNLOAD_PG`，`web/dev/deploy` 用 `BANBOT_ONBOARDING_TEST_PG`）；testguard 照常生效，只能连回环。（3）实网：在带库基础上再设 `BAN_TEST_LIVE=1` 或 `BAN_TEST_ALLOW_HOSTS=binance.com,binance.vision`，`testutil.RequireLive` 的测试才运行，否则跳过并说明开关：`biz/trader` 的 `TestPairRankings` 与 `TestStratRun`（后者还需编译进 `hammer` 策略）、`orm/catalog` 的 `TestFetchOhlcvs`、`orm/download` 的 `TestAutoFetchOhlcv`/`TestBulkDownOHLCV`。另有各带自身开关的手动测试：`data/live`、`data/feaserver` 要正在运行的服务地址，SMTP 发信与币安测试网下单要凭据（只有 `BAN_TEST_LIVE=1` 保留凭据环境变量），`entry` 的实盘冒烟要 `BANBOT_LIVE_SMOKE_CONFIG` 与 `BAN_TEST_LIVE=1`。需要交易所品种元数据、不需要行情的测试用录制的市场（`ormtest.NewFakeVenue`）离线运行。`entry` 的真库 e2e 在 `e2eIsolate` 下互相隔离：TimescaleDB 每次运行建私有库（`banbot_e2e_<tag>`）与私有数据目录，结束即删；QuestDB 无库/schema，持有 `testenv.LockRealDB` 文件锁直至测试结束，与其他测试进程（含 orm 各包的 TestMain 锁）串行，因此多个 `go test` 进程可共用同一组真库。`web` 下的 fiber 测试请求不用默认的 1s 截止（`app.Test(req, -1)`），负载下才稳定。新增测试优先写成无库版本，把真库版本限定为后端契约。
- **测试计时规则**：测试不得靠墙钟睡眠“等”结果。（1）要等的事件用 channel/条件轮询等待（`waitFor`/`fvEventually`/`waitUntil` 一类，带上限，只在失败时超时）；（2）依赖时间的生产逻辑通过注入点缩短或手动推进，不改全局：账户 `ExecutionTiming{ReportTick, ReconcileInterval, ReconcileRacePause, ReportJoinTimeout, OperationTimeout, Clock}`（rate-limit 窗口、对账节奏读 `Clock`，测试推进手动时钟；worker 每个 tick 读一次时钟，可用计数时钟数 tick）、运行时 `deps.Clock`、`HubAccountReader.SetClock`；（3）否定断言（“之后不再发送”）要先等到会产生该发送的事件已被消费（如 fake venue 的 `reportsSettled`、unbuffered 转发计数），再检查，不用固定窗口；（4）QuestDB WAL 可见性只用针对性的可见性等待（等预期行数/时间戳/范围可见，如 `waitBars`、`waitVisible`、`orm/qdbx` 的等待），不用固定 sleep，也不在一次即时读为空时回退；（5）关停前要让已入队的私有 report hint 被 worker 消费：取消时仍留在流里的 hint 按设计报“unsettled recovery hints”（要求启动恢复），测试 harness 须在 Stop 前等 venue 已计划的 report 全部送达 worker（`biz/trader` 的 `fvAdapter`）；（6）断言缓存命中/刷新时以缓存自身的输入（变更源返回的指纹）为条件，不用另行采样的代理量（`factor/runner` 的 `recordingFinFeed`）。
- **CI**：`.github/workflows/test.yml` 在 push/PR 上运行 `gofmt -l`（仅报告）、`go build ./...`、`go vet ./...`、架构护栏（`go test ./internal/archtest/ ./scripts/`），以及带 TimescaleDB 与 QuestDB 服务容器、设置 `BANBOT_TEST_INTEGRATION=1`/`BANBOT_TEST_PG_URL`/`BANBOT_TEST_QDB_URL`（不设 `BANBOT_TEST_QDB_WIPE_URL`）的 `go test -p 4 ./...`；`mcp-smoke.yml` 只做断网冒烟（构建 `bot` 与 `scripts/mcp-smoke`，在无网络命名空间里验证生成的客户端配置）；`node.js.yml` 在 `web/ui/**` 或 `core/data.go` 变动时做前端 `npm run lint`（prettier 与 eslint）和构建；`release-binaries.yml` 在 `v*` 标签上构建 `scripts/install` 下载的各平台 `bot` 二进制与 `checksums.txt`（也可手动回补已有标签）。`go.mod` 的 banexg 本地路径 `replace` 由复合动作 `.github/actions/setup-banbot` 在 CI 内检测，克隆 `github.com/banbox/banexg`（分支/标签取仓库变量或环境变量 `BANEXG_REF`，默认 `main`）并用 `go mod edit` 改写，提交的 `go.mod` 不变；banexg 打标签并移除 `replace` 后该步骤自动空转。测试里不得写无条件 `t.Skip`，跳过只能来自环境门（`RequireIntegration`、外部服务、平台、`-short`）。
- **运行状态只经显式依赖传递**：组合根 `entry` 构建 `runtime.Runtime`，`Runtime` 内嵌一个不可变的 `*rtenv.Env`，并直接构造各包的依赖结构（`Runtime.BizDeps()` 给 `*biz.RuntimeDeps`，`DataDeps()` 给 `*data.RuntimeDeps`，goods 依赖由调用方在同一个 Env 上组装）；各包的依赖结构内嵌同一个 `*Env`，全部以指针传递，不存在包间投影或值拷贝。一个 Runtime 持有一组市场（配置 `markets`，`deps.Markets *market.Markets`），没有“当前交易所”：品种所在市场 = `deps.MarketOf(ins)`（行情场所 `DataExchange()`、下单场所 `TradeExchange()`），账户的场所 = `deps.Markets.AccountExchange(account)`，市场身份 = `deps.Core.Markets()`，品种 = `deps.Symbols`，价格 = `deps.Market.Prices`，订单 = `deps.Orders`，策略与 Job = `deps.Strategies`，配置 = `deps.Config` 快照，时钟 = `deps.Clock`，运行模式 = `deps.Core.IsLive()/IsBacktest()/IsReal()`。依赖缺失时返回错误或中性值，不回退到进程级状态。
- **仍为进程级的内容**：`core` 的版本常量（取消信号与停止回调属于 `core.State`，不是包级变量；没有运行模式/环境标志，运行模式只在 `core.State` 的 `Mode`/`EnvKind`）；语言消息表（数据目录没有包级缓存：`config.ResolveDataDir(--datadir 值)` 先取显式值、再取 `BanDataDir`，解析结果随 `Spec`/`LoadOptions`/`OpenStorage` 参数向下传递，不存在无参 `GetDataDir`）；`btime` 没有包级模拟时钟（`btime.UTCStamp/UTCTime` 只读真实时间，任务时间只经 `ClockState`）；`orm` 没有进程级默认存储（连接池、sranges 缓存、插入锁表与协调状态都属于 `storage.Storage`，SQLite 池属于 `orm/sqlitex.Registry`，无 Runtime 的维护命令也先 `OpenStorage`）；策略、数据源、品种挑选器（`RegisterPairPicker`）的静态注册表；熔断开关归进程根 `entry.Root`（`core.KillSwitch` 实例，经 `rtenv.Env.Kill` 到达各 Runtime）。清单见 [01](01_foundation.md)「进程与运行时」。
- **横切约定**（`internal/archtest/xc7_test.go` 守卫，详见 [01](01_foundation.md)「横切约定」）：`fmt.Errorf` 带 error 必须 `%w`；`context.Background()` 只在组合根，下层传 ctx（运行时内用 `Env.Context()`）；业务时间走 `ClockState`，`time.Now()` 仅限墙钟场景并在 allowlist 写理由；日志唯一入口 `banexg/log`，字段名统一（`error/account/strategy/symbol/sid/tf`）。
- **`pkg/` 是通用库**：只 import 标准库、`pkg/*`、`btime`、`core`、`internal/goroutine`、`internal/registry`（测试另可用 `internal/testutil`）与批准表内的第三方模块，不得 import 其他 banbot 包（`TestPkgImportGuard` 守卫，批准表只许减少）。
- **规则与日历是数据**：`market/calendar`、`market/rule`、`market/pricing` 是只依赖标准库的纯包（`TestPurePackagesImportStdlibOnly` 守卫），没有交易所名或市场名分支；差异来自 banexg 提供的日历/规则事实（`calendarsync.CalendarRefOf`、`rulemap.RuleSpec`）与内嵌 profile。
- **sid 是品种身份**：运行期所有按品种登记的状态以 sid 为键，字符串名只出现在配置与线协议边界，经 `Catalog` 解析（同一代码在多个市场时须写 `label@symbol`）。
- **执行层单写入者**：同一物理账户只有一个 owner（经 `AccountRegistry.Acquire` 得到 `AccountHandle`），网络写入只能经 `OwnerExecutor`。Hub 通过 epoch 与序号校验策略写者，并以固定码回传写者顺序拒绝。
- **时区**：命令和依赖日志使用服务端展示时区，浏览器界面使用浏览器偏好。交互时间输入在查询前转换为 Unix 毫秒。
- **发版**：先改 `core/data.go` 的 `Version`；若改了 `web/ui` 前端，编译打包后更新 `UIVersion`，再 `git tag`。
- 不对 banbot/banexg/banta 使用 DeepWiki。

## 6. 如何增删/调整功能

| 想做的事 | 先看 |
|----------|------|
| 新增时序策略/回调 | [04](04_strategy_runtime.md)「扩展与修改指南」，知识库 `kb/kb_ts_cn.md` |
| 新增策略引擎（统计套利、期权等） | [08](08_entry_opt_web_rpc.md)「策略引擎」：实现 `entry.Engine`（+`LiveEngine`）并 `RegisterEngine`（同时登记配置可用的引擎名） |
| 新增因子/算子/表达式函数 | [07](07_factor_engine.md)，`doc/factor_expression_guide.md`、`doc/factor_indicators.md` |
| 新增/复用扩展点注册表（`internal/registry`：`Register` 重复报错、`MustRegister` 用于 init、`Unregister`/`Update`/`GetOrCreate`、`Freeze`） | [01](01_foundation.md)，各模块文档的扩展点表；现有注册表：算子/组合阶段（07）、definition/组合 builder/配对腿（07）、采样器/选择器/交易对选择器/因子函数（08）、渠道/命令组/实盘绑定（08）、过滤器/producer（03）、策略工厂与解析器（04）、数据源工厂（02） |
| 新增 definition / 参数 schema / 试验记录（`internal/defs`、`internal/trial`） | [07](07_factor_engine.md)「新增 definition / 参数声明」、[08](08_entry_opt_web_rpc.md)（`trials.jsonl` 同形试验记录） |
| 新增品种过滤器/品种池 producer | [03](03_exchange_goods.md)（`goods/filter_*.go`、`goods/producers.go`、注册方式见文档） |
| 新增市场/场所/规则 profile | [01](01_foundation.md)「市场、场所与账户配置」、[03](03_exchange_goods.md)、[10](10_rule.md) |
| 改交易日历/分桶 | [09](09_calendar.md)、[03](03_exchange_goods.md)「6a. 交易日历」、[02](02_data_storage.md)「交易日历存储」 |
| 改债券/期权定价或期权链 | [11](11_pricing.md)、[02](02_data_storage.md)、[06](06_execution.md) |
| 改连续合约/换月 | [02](02_data_storage.md)（换月表）、[04](04_strategy_runtime.md)、[05](05_biz_orders_live.md) |
| 新增数据源/自定义序列 | [02](02_data_storage.md)，[../custom_data.md](../custom_data.md)、`bandoc/*/guide/custom_data.md` |
| 新增派生 K 线表达式 | [02](02_data_storage.md) 与 [04](04_strategy_runtime.md)，`bandoc/*/guide/custom_data.md` |
| 改模型决策的校验、预算、记录或回放 | [12](12_llm_advice.md) |
| 改订单/钱包/平仓逻辑 | [05](05_biz_orders_live.md) 与 [06](06_execution.md) |
| 新增命令/回测流程/优化器 | [08](08_entry_opt_web_rpc.md) |
| 新增配置项 | [01](01_foundation.md)（配置加载链路），同步 `doc/config.yml` 模板与 `doc/config.schema.json`（由配置结构体 tag 生成） |
| 新增 Web API / 前端页面 | [08](08_entry_opt_web_rpc.md)，`web/ui/README.md` |
| 改数据库表/迁移 | [02](02_data_storage.md)（含迁移计划/门禁与只读选项） |

## 7. 已知限制

各模块文档末尾的「已知限制与设计取舍」章节描述当前实现中长期存在的行为约束与设计取舍，改动相关模块前先阅读。

## 8. 文档维护规约（必读）

`doc/project/` 的目的：维护一份**始终与最新代码逻辑对齐、长期有效**的项目介绍文档。修改本目录任何文档时必须遵守：

- **只描述当前实现**：职责、结构、数据流、约束、扩展方式、已知限制，均以“现在代码是什么样”来写。
- **禁止记录临时/一次性结果**：不得出现“已修复”“✅”“不修复”“本轮审阅”“待确认”“未运行测试”“HEAD 某提交”“某次测试失败”“问题清单/问题 N”等流水账或审阅状态。bug 修复结果、审阅发现、测试结论属于提交记录、PR 或 issue，不属于本目录。
- **问题只以长期约束形式存在**：确实长期存在的限制写入各文档末尾的「已知限制与设计取舍」，用陈述句描述行为本身，不写修复状态；某项限制被代码改掉后，应直接删除对应条目，并把正文改为新行为。
- **与代码同步**：改动模块后同步更新对应 `0N_*.md`，再回写本文摘要；删除已不存在的符号、文件与行为。行号只作定位参考，不作为事实依据。
- **不确定就核实**：写入前对照源码确认，不要保留“待确认”类占位；无法确认的内容不写。
- **代码目录与文档的对应**以第 3 节表为准：新增 Go 包目录（含 `web/`、`orm/`、`factor/` 等子目录）必须在该表登记所属章节，并在对应章节的文件地图中列出；删除包时同步移除。
- 本文是 `01~12` 的提炼摘要，应在其他文档更新后再更新。
