# banbot 目标架构与重构方案

> 性质：架构评审结论与目标态设计（v1.0.0-beta.2 之后）。本文不受历史包袱、向后兼容和最小改动约束，以**优雅、高效、易用、高性能、灵活**为终态目标。
> 不可破坏的硬约束：`orm.DataSeries.Values map[string]any` 作为统一运行时模型（不引入 typed OHLCV 快速路径）；QuestDB 与 TimescaleDB 同等支持；QuestDB WAL 写后读规则；banbot 内不写交易所专属逻辑；单账户单写者 + 先落库后发送；`calendar`/`rule`/`pricing` 保持纯包。
> 性能预算：每一步重构对标准基准的回退 ≤10%，目标 ≤5%，优先做净提升项。
> 证据来源：9 份分模块评审与 1 份横切度量报告，全文见 [arch_review/](arch_review/)。各条目 ID（如 `EXE-3`）可在对应报告中查到 file:line 级证据。

---

## 0. 结论摘要

banbot 的大方向是对的：显式 Runtime、单写者执行层、数据驱动的日历和规则、`rollBook` 这样“共享状态机 + 可替换执行器”的设计都值得保留。但 v0.4→v1 的快速演进留下了四类系统性问题：

1. **同一语义多份实现**。回测和实盘在数据管线（3 份）、订单管理器（3 套）、撮合（3 处）、账本（3 套）、存储后端（SQLite + 手写内存 SQL 语义）上各写一遍。Web 侧同一查询按 HTTP / MCP / OpenAPI 各写一遍，通知有两套体系。行为一致性只能靠对拍测试维持。
2. **巨石包和上帝类型**。`orm` 单包 43k 行，`Queries` 有 271 个方法。`execution` 单包 38k 行，`Store` 有 157 个方法。`StratJob` 有 142 个方法，`strat.State` 有 117 个方法、12 把锁。`runner.Run` 单函数 1191 行。`web/dev` 22.7k 行。包边界没起到编译期约束的作用。
3. **依赖和状态模型半迁移**。全局时钟和运行模式已删除，但还有三类残留：
   - 依赖袋：`biz/data/goods.RuntimeDeps` 重复携带同一组核心字段，`BizDeps()` 逐字段手抄 24 项。
   - 互斥指针：执行模式由 6 个互斥指针字段表达。
   - 进程级状态：约 40 处包级 `sync.Map`/可变变量，以 runtime 指针或拼接字符串为键。
   
   另外约 168 个函数带 `WithState/WithRuntimeDeps/AtRoot/ForBackend` 迁移后缀。
4. **热路径上的结构性浪费**：
   - 回测每根 bar 克隆两次，重复 enrich。
   - Trader 每 bar 每账户重复做 map 查找并加锁。
   - 因子 Session 每个资产事件约 320 次分配，`Validity` 用 string。
   - 算子、derive、Hub RPC 都按字符串分派。
   - 超参 trial 串行，每个 trial 重建整个 Runtime 并重读 K 线。
   - QuestDB 写入走 PGWire 多行 INSERT。
   - 生产路径用 `go-deadlock`。

据此提出 **7 条重构主线**（§5），按 4 个阶段落地（§7）：

| # | 主线 | 一句话终态 | 性能方向 |
|---|---|---|---|
| A | 单一内核 + 可插拔执行器 | 回测与实盘共用一个数据管线、一个订单门面、一个账本、一个存储实现；回测撮合因性能保持专用（见 §5.A） | 持平 ~ 提升 |
| B | 显式依赖与状态模型 | 一个不可变 `Env`，加上各包自定义的窄 Deps；执行模式与账户形态用类型表达；零包级可变状态 | 提升（去值拷贝/`sync.Map`） |
| C | 包边界重划 | 巨石包按领域拆为有编译期方向约束的子包；SDK 与引擎分离 | 中性 |
| D | 注册表 + 编译期绑定 | 算子、opcode、RPC 路由、Web Operation、通知渠道、采样器统一走泛型 `Registry[T]`，运行期零字符串分派 | 提升 |
| E | 存储层方言化 | `Backend` 方言接口、`VersionedTable`、`qdbx` 可见性包、ILP 批写、领域 Repository | 写入大幅提升 |
| F | 热路径专项 | 冻结运行模式、出口单次克隆、账户预解析、稠密列、pointer-free 十进制、进程内并行 trial + 行情缓存 | 回测 5~15%，hyperopt 2~8× |
| G | 契约与 API 人体工学 | 单一 Operation 生成 HTTP/MCP/OpenAPI/TS；策略 SDK 约 25 个方法、单一数据入口；配置从 4 层降为 2 层；订单 FSM 表驱动 | 中性 |

---

## 1. 评判标准

完整评分表见 [arch_review/00_rubric.md](arch_review/00_rubric.md)。本次评审采用以下维度：

| 维度 | 依据 | 本项目的检查点 |
|---|---|---|
| 依赖方向与稳定性 | Martin《Clean Architecture》ADP/SDP/SAP、DIP；I=Ce/(Ca+Ce)、A、D | 声明的分层是否被实际 import 遵守；核心包是否稳定且抽象 |
| 包内聚 | REP/CCP/CRP；Go Code Review Comments（反对 util/common 包） | 包是否“一起变化、一起被用”；`utils`/`com` 杂物箱 |
| 深模块与信息隐藏 | Ousterhout《A Philosophy of Software Design》 | 接口小而实现深；直通方法、名字后缀膨胀、时序耦合 |
| 接口设计 | Go Proverbs、Cheney《SOLID Go Design》 | 接口由消费方定义；小接口；避免 god interface |
| 重复与一致性 | DRY、单一事实来源 | 回测/实盘、HTTP/MCP、双 DB 后端的同语义多实现 |
| 并发与所有权 | 单写者原则（LMAX）、mechanical sympathy | 锁粒度、包级可变状态、生命周期归属 |
| 可靠性与正确性 | ISO/IEC 25010 | 状态机是否显式；WAL 可见性规则是否被 API 强制 |
| 性能护栏 | 基准先行、逃逸分析、接口分派代价、分配次数 | 每个热路径重构都要有基准和 5% 门禁 |

---

## 2. 现状诊断

### 2.1 规模与热点（非测试代码）

| 包 | 行数 | 主要症状 |
|---|---:|---|
| factor/ | ~52k（statistics 18.5k） | statistics 260 个导出函数只有 19 个有生产调用方；`runner.Run` 1191 行；无算子注册表 |
| orm/ | ~43k（单包约 100 个文件） | `Queries` 271 个方法；约 270 处 `isQuestDB()` 分支；全局存储模式与显式 `Storage` 并存 |
| execution/ | ~38k（单包 131 个文件） | `Store` 157 / `SharedAccountBorrow` 86 / `Book` 74 个方法；`memoryRead` 516 行手写复刻 93 条 SQL 语义 |
| web/ | ~36k（dev 22.7k） | 约 124 个 MCP 工具与约 220 条路由无共同抽象；MCP 伪造 HTTP 请求调用 REST |
| biz/ | ~28k | 3 套订单管理器；14 处账户形态 nil 判断；16 处具体类型断言 |
| entry/ | ~16k | live 启动序列复制 4~5 份；MCP 安装工具占 3.1k 行 |
| data/ | ~16k | “补洞→聚合→闭合”实现 3 遍；`RuntimeDeps` 有 33 个方法 |
| strat/ | ~16k | `StratJob` 142 个方法，`State` 117 个方法、12 把锁；`TradeStrat` 有 20 个回调字段 |
| opt/ | ~9.7k | trial 结果靠解析文本日志恢复；`reports.go` 2873 行 |
| config/ | ~6.5k | UnifiedConfig→Config→RunSpec→Snapshot 4 层；3 套校验；手写深拷贝 |
| utils/ | ~5.7k | 杂物箱：banio、email、XLSX、KMeans、进度条、`init()` 副作用 |

横切度量（XC 报告）：
- **依赖与抽象**：61 个包，依赖图无环，但有 **12 条向上边、79 条同层横向边**。全仓库约 100 个接口对约 1400 个导出类型，抽象度 A≈0.07；`orm`、`config`、`core` 稳定而具体，落在“痛苦区”。
- **复杂度**：11782 个函数中 399 个圈复杂度 ≥30。峰值依次为：`runner.Run`（392）、`LifecyclePolicy.Propose`（508 行/213）、`NormalizePortfolioPolicyConfig`（185）、`memoryRead`（181）、`Process.NewRuntime`（413 行/149）。上帝对象：`DevServer` 308 个方法，`orm.Catalog` 120 个方法。
- **复制粘贴**：很少，阈值 100 token 下只有 29 对，没有大型克隆族。重复主要是结构性的（同一语义按不同路径各写一遍），不是文本拷贝。
- **可变全局**：188 个包级变量在函数体内被写入，其中约 35 个是以 `*Runtime`/`*apiHandlers` 为键的全局 map；另有约 12 个 `atomic.Pointer` 钩子用来绕开反向依赖。
- **横切不一致**：
  - 日志：`zap`（191 个文件）与 `banexg/log`（137 个文件）并存。
  - 错误：`fmt.Errorf` 共 2488 处，只有 507 处带 `%w`；三套错误风格混用。
  - 上下文：非测试代码有 401 处 `context.Background()`，其中 `orm` 占 210。
  - 时间：266 处 `time.Now()`，其中 `execution` 占 67。
- **构建**：`go vet` 零告警；冷构建 22.6s，热构建 3.3s；`orm/ormu`、`web`、`web/openapi` 没有测试。

### 2.2 系统性问题归类

| 问题类 | 典型证据 | 影响 |
|---|---|---|
| 回测/实盘双实现 | DATA-1、BIZ-1/2、EXE-2/4、FAC-7/9 | “回测通过、实盘不一致”类 bug 的结构性来源；修一处要改两三处 |
| 同一事实多份拷贝 | FND-1（5 处依赖袋）、BIZ-7（RuntimeDeps 50 处值拷贝）、FND-8（4 层配置） | 漂移风险；新增依赖改 4~5 处 |
| 包级可变状态 | BIZ-6（9 处）、ORM-9（约 17 处）、DATA-6、WEB-8（6 处）、FND-7、ENT-5、EXE-8、FAC-6 | 多 Runtime（并行 trial）隔离靠指针键；泄漏；测试不能并行 |
| 字符串分派 | FAC-2（5~6 处 switch/算子）、ORM-7、EXE-5（215 行 switch）、ENT-5、ENT-7 | 热路径开销；扩展一个点要改多处 |
| 上帝类型/巨石包 | ORM-3、EXE-1/3、FND-2、FAC-4/10、WEB-3、BIZ-5 | 无编译期边界；理解与重编成本高 |
| 命名噪音 | FND-3（约 168 个 `With*` 函数）、ORM-8（`AtRoot`/`ForBackend`/`WithOptions`…） | API 面翻倍；容易传入不同源的状态 |
| 正确性代码分散 | ORM-4（WAL 轮询多处自写）、EXE-7（订单状态转移隐式）、WEB-5（同源检查逐路由） | 审计困难；默认不安全 |

---

## 3. 目标架构设计原则

1. **One core, many drivers（一个内核，多种驱动）**。凡是回测与实盘、本地与远端都存在的语义，只写一个纯内核，差异由注入的 Driver/Executor/Policy 承担。`biz/roll_state.go` 的 `rollBook + rollExec` 是全仓库的范本。
2. **Env 不可变，Deps 窄化**。Runtime 构造一次不可变 `Env`（Core/Clock/Spec/Catalog/Storage/Markets）。各包自定义 `Deps{*Env; 本包独有的 2~5 项}`，接口由消费方定义。
3. **类型表达状态空间**。执行模式、账户形态、运行模式、订单状态都用接口或枚举表达，非法组合不可构造。不再用“若干互斥指针 + 约定”。
4. **零包级可变状态**。只允许 init 期注册、之后只读的注册表。其余状态都归 `Process`/`Runtime`/`Storage` 所有。用一个 lint analyzer 守住这条。
5. **编译期绑定，运行期零字符串分派**。名字只出现在配置、线协议和文档边界，进入运行期前解析为函数指针、opcode 或类型化路由。
6. **单一事实来源生成多投影**。Web Operation 生成 HTTP、MCP、OpenAPI 和 TS 类型；`TableSpec` 生成双后端 DDL 和 SQL；配置结构 tag 生成校验、默认值、JSON Schema 和文档。
7. **正确性规则写进 API**。`qdbx.Replace` 只接受已校验的计划。订单状态转移只经转移表。写请求默认要求同源。
8. **性能是验收项，不是事后补救**。每个热路径改动都附带基准，进 `scripts/perf/compare.py` 的 5% 门禁。

---

## 4. 目标包布局与依赖方向

```
cmd/banbot (main)                      组合根唯一入口
entry/                                 Launcher、RunPlan、Profile(Backtest|Trial|Live|Storage)、Engine 注册
cli/<group>/                           各命令的 Options 与 flag（data/kline/series/live/opt/mcp/tool）
web/
  op/                                  Operation[In,Out] + Fiber/MCP/OpenAPI/TS 适配器、APIError、Principal
  dev/ live/                           薄适配层（认证、同源、WS、静态资源）
  workspace/                           任务中心、回测子任务、报告读取、部署包、setup（业务，不依赖 fiber）
  approval/ mcp/ agent/ inspect/
runtime/                               Process、Runtime、Env、Exec(local|shared|hub)、lifecycle、Fork()
engine/ (由 entry 注册)
  ts/                                  时序引擎：strat/engine + biz/trader
  factor/                              因子引擎：factor/runner Engine 状态机
strat/                                 策略 SDK（Ctx 约 25 个方法、DataEvent、Enter/Exit 选项）
strat/engine/                          Job 注册/轮换/派发表、State（对策略不可见）
strat/kit/                             会话算法纯函数（OpeningRange、DualThrust、RBreaker…）
biz/
  trader/                              bar 流水线（BarPolicy 注入模式差异）
  orders/                              TSOrderMgr = Projection + Submitter；SimBroker（回测）
  account/                             Account 抽象（Orders/Metrics/Hooks/Kind）、估值
  rolls/                               连续合约（rollBook 原样保留）
control/                               远程命令、审批、审计、preauth、killswitch
factor/
  core/                                DAG、Session、Batch、OpDef 注册表、稠密列
  ops/                                 算子族（ma/volatility/orderflow/cs…）各自注册
  expr/ panel/ inputs/ portfolio/ store/ runner/ research/
  stat/                                生产统计套利内核（约 4~5k 行）
lab/afml/ lab/chan/                    研究工具箱（build tag 或独立 module，生产不 import）
quant/risk/                            协方差/Cholesky/MinVar/MeanVar/ERC/HRP，统一 Allocator（gonum）
perf/                                  Sharpe/Sortino/Ulcer/回撤/BTResult 指标（opt 与 factor 共用）
execution/
  ledger/                              Book、Instrument 策略接口（Valuation/Margin/Settlement）、Apply 纯函数
  store/                               领域 Repository（单一 SQLite 实现）
  account/                             AccountOwner、SharedAccount、orderfsm、pending、policy、recovery
  venue/                               ExecutionAdapter + banexg 适配
  hub/                                 泛型类型化 RPC、同进程直通
  sim/                                 唯一撮合实现（Paper + OHLCProfile 驱动）
  dnum/
data/
  pipeline/                            BarAssembler + Emit 出口（回测/实盘共用）
  replay/ live/ spider/ source/ fundamentals/
exg/{venue,market,calendarsync,rulemap}
goods/
series/                                契约层：DataSub/DataSubKey/FinDemand/DataEvent、SeriesReader/Writer、JobSink 端口
orm/                                   仅模型与接口：DataSeries、Instrument、Subscription、BarFamily
orm/storage/                           Storage、Backend(pg|quest)、迁移、锁
orm/qdbx/                              QuestDB 可见性/表替换/意图恢复（WAL 规则的唯一实现）
orm/{catalog,series,adjust,fin,refdata,calendarstore,roll,archive}/
store/sqlite/                          SQLite 池、TrackedDB、BuildQuery（ormo/ormu 只依赖它）
derive/
calendar/ rule/ pricing/               纯包（rule 的 yaml 解码移到 rule/profile）
notify/                                Notifier、Message、RegisterChannel、telegram/{transport,commands,auth}
banio/ tf/ fsx/ cliui/                 原 utils 拆出
core/                                  只剩版本常量与 Mode 枚举等无状态定义
internal/{lock,registry,lint}          lock.Mutex（build tag 切换 go-deadlock）、泛型 Registry[T]、全局状态 analyzer
```

依赖方向（只允许向下，同层之间通过接口）：

```
cmd → entry/cli → web → runtime → engine/{ts,factor} → biz | factor | goods | control
    → execution/{account,hub,venue,sim} → execution/{store,ledger}
    → data → derive → orm/{series,catalog,…} → orm/storage → series (契约) → orm (model)
    → exg → calendar | rule | pricing
    → core | internal | tf | banio
```

**当前实际依赖与声明不符，需要先修正的反向边**（XC-1/2/3）：

| 反向边 | 根因 | 终态 |
|---|---|---|
| `data → strat`（`strat.DataSub` 被引用 113 次，`StratJob` 93 次） | 数据订阅契约定义在策略层，导致真实链路是 `orm → strat → data → biz` | 新建 `series` 契约包，与 DataSeries 同层，收纳 `DataSub/DataSubKey/FinDemand/DataEvent`、`SeriesReader/Writer` 端口；data 对 job 的调用改为 `JobSink` 接口，由 strat 引擎实现 |
| `audit → execution/factor/orm`、`com → orm`、`config → rule/llm`、`utils → calendar`、`kb → script` | 基础层并非基础 | `audit` 上移到业务层；`price_state` 迁入 market；`tf` 并入 calendar；config 校验经上层注册的校验端口完成；`kb` 由 script 反向注册知识条目 |
| `biz → rpc`（9 个文件）、`live → web`、`script/hosts → web/base`、`script/hosts → opt`、`factor/runner → script` | 业务层缺少端口，靠约 12 个全局 `atomic.Pointer` 钩子注入 | 定义 `notify.Notifier`、`ScriptHost`、`ApprovalSink`、`SeriesQuery` 等小端口，由 runtime 装配时注入；`QuerySeries` 迁到 data；Web 服务由 entry 启动，live 不再启动它 |

依赖方向用 `internal/archtest`（`go list` 断言 + 全局变量 AST 白名单，可复用 XC 报告的分析脚本）锁定。先以“已知违规豁免清单”模式落地，每修掉一条就从清单中删除。测试代码里另有 21 条上行依赖，改由最上层的 `internal/testkit` 统一装配。

因此 §4 的布局中，`orm`（model）之上增加一层 **`series/` 契约包**，`notify/` 只以端口形式被业务层引用。

---

## 5. 七条重构主线

### A. 单一内核 + 可插拔执行器

**问题**：回测与实盘、本地与远端在 6 个位置各有独立实现。

| 位置 | 现状 | 终态 | 来源 |
|---|---|---|---|
| 数据管线 | watcher、provider、feeder 三处做补洞/聚合/闭合 | `data/pipeline.BarAssembler`：每个（品种, 周期）一个，输入源 bar，输出闭合 bar。回测 loader 和实盘 ingress 只负责产生源 bar，共用 `Emit` 出口。wait-bar 启发式作为实盘专用策略注入；`deferOpenBucket` 保留为批量合成策略 | DATA-1/5/9 |
| 订单门面 | Local / Shared / Hub 三套管理器，投影和 TP 阶梯重复 | `TSOrderMgr = Projection（事件流折叠，纯函数分步） + Submitter`。共享账户、内嵌 Hub、远端 Hub 只是 execution 侧不同的 Port；检查点统一为 Hub journal | BIZ-1 |
| 回测撮合 | 回测：`LocalOrderMgr` + `OHLCProfile`（bar 路径模型，float64，无持久化）；dry_run：`PaperAdapter`（实时盘口，dnum，SQLite journal）。会计内核 `Book`、`GuardFill`、`MarketState` 已共享 | **保持两条撮合与订单管理分离**（[match_decision.md](arch_review/match_decision.md)：回测改走 Paper 内存版约 +27%，落盘版约 16 倍，且语义无法表达）。只做零开销搬迁：`OHLCProfile`、`backtest_rules`、`MatchPendingGuarded` 迁入 `execution/sim`，`execution` 去掉 `orm` 依赖；`LocalOrderMgr` 改名 `SimBroker`，构造期确定回测模式，删除 `isLive/isEnvReal` 死分支 | BIZ-2、EXE-4（已修正） |
| 账本 | `execution.Book`（dnum）、`factor/backtest.Book`（float64）、`opt` 报表 | `execution.Ledger` 接口加 dnum 实现，另有 float64 快速 sleeve 实现，两者共用同一套资金费/爆仓规则；指标统一到 `perf` | FAC-7、ENT-7 |
| 执行存储 | SQLite 与 `memoryRead/Write`（93 个 case）双实现 | 领域 Repository，只保留单一 SQLite 实现（回测用 `:memory:`、synchronous=OFF、预编译语句）。只有当基准显示回测回退超过 10% 时才保留内存实现，且必须通过同一套契约测试 | EXE-2 |
| 因子计算 | Session / Batch 双实现；`Run` / `Live` / `policy_run` 三个循环 | `OpDef.Step` 作为单一语义来源，Batch 默认重放 Step，`tav` 向量化作为 override；`Engine` 状态机（Init→feed→decide→execute→settle）供回放与实盘共用 | FAC-2/4/9 |
| 运行模式分叉 | Trader 的 `backtestMode()/liveMode()` if 链，并行/串行两份分发 | `BarPolicy` 接口（BeforeBar/Delay/Parallelism/Logging），流水线只写一遍 | BIZ-8 |
| 引擎组合 | time-series / factor / mixed 三套文件矩阵 | `Engine` 接口 + `RegisterEngine`；mixed = 多个 Engine 共享 `SharedAccount` 和事件时钟的 Composite | ENT-4 |

**验收**：现有回测/实盘一致性测试（如 `TestRollBacktestAndLiveProduceTheSameEventsAndPositions`）推广到数据管线和订单门面；`bt_baseline` golden 逐位一致；预计删除 6~8k 行重复代码。

### B. 显式依赖与状态模型

1. **`Env`**：在叶子包定义不可变的 `Env{Core, Clock, Spec, Catalog, Storage, Markets}`，`Runtime` 直接持有 `*Env`。`biz/data/goods/strat` 各自定义 `Deps{*Env; 本包独有项}`，禁止包间投影对方的 Deps（现在 `DataDeps()` 由 biz 投影，方向反了）。各处都传指针，不做值拷贝。（FND-1、BIZ-7、DATA-4）
2. **执行模式类型化**：`runtime.Exec` 接口有三个实现 `local/shared/hub`，替代 6 个互斥指针字段；删除 `legacy_execution.go` 等 3 个 legacy 文件（约 600 行）。生命周期的 9 个裸状态位收进 `lifecycle` 值类型。（FND-4）
3. **`Account` 抽象**：`Account{Orders, Metrics, Hooks(可选小接口), Kind}`。Trader 只调用钩子；账户估值的 5 条读取路径合并为 `Snapshot()`；`BanWallets` 改名 `VenueBalances`。（BIZ-3/9）
4. **`core.State` 拆分**：`Mode uint8` 枚举替代 `RunMode/LiveMode/BackTestMode/EnvReal` 冗余字段；拆为 `Run`、`Admission`、`PerfBook`、`Books`；公开可写字段改为构造期 Options；profiling/语言/日志文件移到进程配置。（FND-6）
5. **清除全部包级可变状态**，按归属迁移：

| 归属 | 迁入的状态 |
|---|---|
| `Storage` | orm 的锁表/seen 表（改用结构体 key 的分片 `KeyedMutex`）、测试替身函数变量、容差与 TTL（ORM-9）；全局存储模式与 `legacy` 标志整体删除（ORM-1） |
| `Runtime` / `Account` | `hubAccountReaders`、`hubSettleManagers`、`scriptControllers`、`dashboardSubscriptions`、`killGuard` 等（BIZ-6）；`refSeriesSynced`、`catalogRefs`、`nameClientOrderCaps`（DATA-6）；`pendingQuoteStates`（EXE-8）；`scriptHost`（FND-7） |
| `Process` | `script.sharedByDir` → `script.Hub`；`activeProcesses` → entry |
| 实例字段 | web 以 `*DevServer`/`*apiHandlers` 为键的 `sync.Map`（WEB-8）；rpc 包级通知体系 → 注入的 `Notifier`（ENT-5）；factor 注册表 → 显式 `Registry` 值（FAC-6） |
| 删除 | `core.Cache`、`core.Ctx/StopAll/AddExitCall`、`com.Cron()`、`com.PriceExpireMS`、`init()` 副作用（`time.Local=UTC`、ws 周期注册改为显式 `Register()`） |

   用自定义 analyzer（`internal/lint`）禁止新增非 const、非只读注册表的包级 `var`，并接入 `go vet` 流程。
6. **去掉迁移后缀**：约 168 个 `With(State|Deps|Exchange|RuntimeDeps)`、`AtRoot`、`ForBackend`、`WithOptions` 函数改为接收者方法，加 `Request` 结构体或函数式选项；多市场下有歧义的 `exchange` 参数改为 `Markets.MarketOf(ins)`；公开函数要求非 nil 的 ctx。（FND-3、ORM-8、ORM-12）

7. **横切基础设施统一**（XC-7）：
   - 日志：只保留一个日志门面。
   - 错误：统一模型，`fmt.Errorf` 一律带 `%w`，配合错误码类型。
   - 上下文：`context.Background()` 只允许出现在组合根，下层必须接收调用方传入的 ctx。
   - 时间：业务时间一律走 `ClockState`；只有超时、看门狗等确实需要墙钟的地方用 `time.Now()`，并加注释说明。
   - 这些规则都进 `internal/lint`。

**验收**：`go vet` + analyzer 零包级可变状态；`go test -race -count=3 ./...` 可并行；并行 trial 下多 Runtime 隔离成为类型保证。

### C. 包边界重划

按 §4 布局拆包，原则是**先去耦合（A/B），再机械搬迁**，否则会出现 Instrument↔Catalog↔Queries 这类循环依赖。

| 拆分 | 要点 | 来源 |
|---|---|---|
| **新增 `series` 契约包，修正反向边** | 见 §4 末表；这一步先于其他拆分，否则 data/strat 无法分层 | XC-1/2/3 |
| `orm` → model + storage + qdbx + 8 个领域子包 + `store/sqlite` | 模型包不依赖存储；`Queries` 拆成各领域 Store；去掉 `ormo/ormu` 对 orm 的依赖；sqlc 的“generated”标注要么恢复可再生成，要么删掉 | ORM-3/11 |
| `execution` → ledger/store/account/venue/hub/sim | `ledger ← store ← account ← {hub, venue, sim}`；biz 只 import `ledger` 和 `sim` | EXE-1 |
| `strat` → SDK / engine / kit | 策略作者面对的方法从 142 个降到约 25 个；CLI 移到 entry；绩效评分移到 `perf`；JS 适配器移到 `script/strat` | FND-2/11 |
| `factor` → core/ops/panel/inputs/portfolio/store/runner/stat，加上 `lab/*` | 研究代码约 14.7k 行移出生产 import 图；runner 拆为 Engine/input/account/strategies | FAC-1/4/10 |
| `data` → pipeline/replay/live/spider/source/fundamentals | `tools.go` 移出库包 | DATA-4 |
| `biz` → trader/orders/account/rolls，加上 `control/` | `tools.go`（1575 行）进 CLI；gRPC 特征服务进 `data/feaserver` | BIZ-5 |
| `web/dev` → 薄适配层 + `web/workspace` | `web/dev` 目标 ≤5k 行；`live/approval_*` 独立成包 | WEB-3/10 |
| `entry` → 组合根 + `cli/<group>` | 取消 `CmdArgs` 上帝结构，每个命令自带 `Options.Bind/Validate`；MCP 安装工具移出 | ENT-6 |
| `utils` 解散 | `banio`、`notify/mail`、`perf`、`fsx`、`cliui`、`tf`；集合助手改用标准库 `maps/slices` | FND-9 |
| `exg` 拆为 4 个包，banexg 侧按能力提供小接口 | 淘汰 `VenueExchange` 兼容层（需要 banexg 联动） | DATA-11 |
| `llm` 并入 `web/agent/model`；删除未使用的 `LLMManager` | 消除 `config → llm` 的反向依赖 | ENT-10 |

**验收**：`scripts/module_isolation_test.go` 扩展为层级规则测试（或接入 `go-arch-lint`）；生产包单包 ≤5k 行、单函数 ≤80 行作为软门禁。

### D. 注册表 + 编译期绑定

一个泛型 `internal/registry.Registry[K, V]`：带锁，重复注册报错，可快照，支持实例化（测试和多 Runtime 场景）并提供 `Default()` 给 CLI。下列扩展点统一使用它：

| 扩展点 | 终态 | 来源 |
|---|---|---|
| 因子算子 | `OpDef{Name, Kind, Arity, Params, Lookback, Step, Batch?}` 一处注册；`expr` 的语法、帮助和校验由注册表生成；编译期把函数指针绑进 `compiledNode` | FAC-2 |
| derive 指令 | `opcode uint8`（编译为跳转表），字符串只留给 Canonical/Identity | ORM-7 |
| Hub RPC | `rpc.Register[Req,Resp](mux, name, fn)` / `rpc.Call[Req,Resp]`，去掉 215 行 switch 和并集请求体；同进程走深拷贝直通，不做 JSON；跨进程走 UDS 长连接帧协议 | EXE-5 |
| Web 操作 | `Operation[In,Out]` 带 Level/Idem/Exposure/Pagination 元数据（见 G） | WEB-1/11 |
| 通知渠道 | `RegisterChannel(type, factory(Deps,cfg))`；Telegram 命令表驱动 | ENT-5 |
| 采样器/优化器 | `Sampler` 接口（ask/tell）：bayes/tpe/cmaes/random/grid | ENT-1/7 |
| 组合管线 | `Selector → Allocator → Constraints[] → Stops → Cohort`，各段按配置名装配 | FAC-8 |
| 风险分配 | `quant/risk.Allocator`，3 份协方差/Cholesky/MinVar 实现合并（gonum） | FAC-5 |
| 引擎 | `RegisterEngine` | ENT-4 |
| 定义/试验 | 统一 `Definition{Name, Version, ParamSchema, Build}` + `Trial/Ledger`，opt 与 factor 共用 | FAC-12 |
| goods 过滤器 | 单一接口 `Apply(*FilterContext, pairs, ts)`，删除 `errNeedRuntime` 三层包装 | DATA-10 |
| spider 流 | `stream[T]{subs, watch, encode}`，4 套 watch 模板合并 | DATA-8 |
| 远程命令 | 命令名 → 处理器的注册表，替代 159 行 `run` | BIZ-10 |

### E. 存储层方言化与正确性

1. **`Backend` 方言接口**（ORM-2）：`Dialect`、`Table(TableSpec)`、`BulkInsert(RowSource)`、`ReadLock`、`AwaitVisible`。约 270 处 `isQuestDB()` 分支收敛到 `pgBackend` 和 `questBackend` 两个实现，各自保留专有优化（PG 的 COPY/hypertable/advisory lock，QuestDB 的 `LATEST BY`/`SAMPLE BY`/分区/表替换）。热读路径在构建期绑定 Backend。
2. **`VersionedTable[K,V]`**（ORM-13）：corp_action、membership、calendar、fin、adj、instrument 别名、rule_history 共用一套“追加 + `LATEST BY` + 墓碑 + compaction 登记 + 写锁 + 写后可见”实现。新增一张元数据表的成本从 400~700 行降到约 50 行，双后端由同一份契约测试覆盖。
3. **`orm/qdbx`**（ORM-4）：`Visibility.WaitRows/WaitTimestamp/WaitSchema`（统一退避；超时返回带 `Recoverable` 标记的错误）、`Swap`（快照 → CTAS → `VerifiedPlan` → Rename；`Replace` 只接受已校验的 plan）、`IntentStore`、`TableLock`。AGENTS.md 的 WAL 规则成为类型约束，专项回归测试集中在这一处。
4. **QuestDB ILP 批写**（ORM-5）：按 `BarFamily` 预定列集，用类型化列写入，NULL 省略；写后仍经 `qdbx` 等待可见。非标量 Values 回落到参数化批写，占位符串按（列数, 行数）缓存。PG 继续用 COPY，两端共用 `RowSource` 迭代器，避免先物化成 `[]any`。
5. **执行存储**（EXE-3/11）：`ledger.Apply(state, event) → (state', postings)` 是纯函数，Store 只做 `Commit(postings)`。`ApplyFill`（255 行）拆为“去重 → 计算 → 单次提交”。实盘读写分离（WAL 快照读连接池），同一 tick 的多笔 fill 组提交，payload 用紧凑编码。
6. **订单状态机表驱动**（EXE-7）：`RealOrderState × Event → (NewState, Effects)` 集中在 `account/orderfsm.go`，Send/Ack/Fill/Cancel/Recover 全部经这张表，非法转移返回类型化错误并有穷举测试；补上“被拒后迟到成交”的人工确认重开命令；报告循环拆为 `ReportWorker`、`Reconciler`、`FreezePolicy`。
7. **错误模型**（ORM-12、WEB-4）：包内一律返回 `error`，错误码类型 `*DBError{Code, Op, Retry}` 实现 `Is/Unwrap`；重试和修复策略（瞬时连接错误、QuestDB 缺失分区）集中在 Storage 层。

### F. 热路径专项（性能净收益来源）

| 路径 | 改动 | 预期 | 基准 | 来源 |
|---|---|---|---|---|
| 回测 feeder | 构造期冻结 `feedMode`；默认字段时跳过 enrich（`klineFieldPlan`）；只在出口克隆一次；堆项缓存 `nextMS`，`Less` 不走接口；删除 `syncSymbolState` | 回测 CPU −5~15% | `BenchmarkFeedNoFactors`、`BenchmarkStorageReplay1m` | DATA-2 |
| Trader 分发 | 绑定时生成不可变 `[]accountRun`（atomic 替换），每 bar 零 map 查找、零 RLock；`feedClosedSeries` 拆成阶段流水线；`curMap` 改为复用缓冲；`simMu` 构造期选 noop | +3~8% | `BenchmarkBacktestBaseline`、`BenchmarkSessionMarketDaily`、`BenchmarkClosedBarOpenOrders` | BIZ-4/13 |
| StratJob 派发 | 绑定期算出 `flags`，`SetData/BeforeBar/AfterBar` 走快速路径；稠密 `[]*jobSlot` 替代三层 map；热冷字段分离；Inspect 模式改为独立 `PlanJob`，热路径去掉检查分支 | −5~15%/bar | `strat/architecture_dualma_benchmark_test.go`、`BenchmarkDataHubConsume` | FND-5/12 |
| 因子 Session | `Validity uint8`，`Numeric` 16 字节、不含指针；稠密列 `[]float64 + []uint8`，跨轮复用 slab；CS 排序复用缓冲并一次产出 rank；`linear` 权重编译期展开；fork/commit 写时复制；Freeze 时一次抽取所需字段列（`Values` 仍是边界） | 分配 −80%，CS/TS 节点快 20~40% | `factor/core/architecture_benchmark_test.go`、`BenchmarkMomentumVolatility500Assets` | FAC-3/11 |
| 算子分派 | 编译期绑定 `OpDef`，去掉字符串比较链 | evaluateTS 快 5~10% | 同上 | FAC-2 |
| derive | opcode 化；输出 map 预建 key 顺序，用块分配装箱 | 纯计算快 2~4× | `BenchmarkEval`、`BenchmarkAligner` | ORM-7 |
| K 线读取 | 每次查询共享列名切片，map 按精确容量创建；块分配 `[]any` 扩展到所有类型；字节预算用 type switch 快速路径或按页估算；`Float(name)` 单次查找 | 读取分配 −20~40% | `BenchmarkSeriesToKLines`、`BenchmarkOHLCVThenBar` | ORM-6 |
| QuestDB 写 | ILP | 写吞吐数倍 | 新增 `BenchmarkInsertOHLCV` | ORM-5 |
| 实盘 ingress | 按 sid 哈希到 N 个固定 worker mailbox，替代“每条消息一个 goroutine + per-sid 锁”；spider 协议改为带类型标记的二进制帧和整数 topic | 延迟更稳，goroutine 数恒定 | 新增 ingress 基准 | DATA-3 |
| 锁 | `internal/lock.Mutex`：生产用 `sync.Mutex`，`-tags deadlock` 时切到 go-deadlock | spider/ingress 锁开销明显下降 | — | DATA-7 |
| dnum | `Dec` 去掉 `*big.Int`，改为 int128 纯值类型（保留 int64 快速路径） | GC 扫描减少，快照更便宜 | `BenchmarkBookTrade`、`BenchmarkAddMulRound` | EXE-9 |
| Book 多资产 | `Instrument` 组合 Valuation/Margin/Settlement 策略接口，线性/现货保留特化快速路径 | ≤5% 回退上限 | `BenchmarkBookTrade` | EXE-10 |
| Hub 同进程 | 去掉 JSON 往返，改为直通 | RPC 延迟 −30% 以上 | 新增 | EXE-5 |
| 超参优化 | `TrialRunner.Prepare` 一次产出只读的 `SharedBacktestContext`（markets、catalog、按 sid/tf/range 缓存的 `BarWindowCache`，缓存中的 DataSeries 不可变、修改须写时复制）；`Runtime.Fork()`；进程内 goroutine 池并行 trial；去掉子进程、环境变量协议和文本日志解析；结果写 `trials.jsonl` | trial 吞吐 2~8× | 新增 opt 端到端基准 | ENT-1/7/8/9 |
| Web | `bt_tasks` 读预计算的 `card.json`，不再解析 HTML；WS 每客户端独立队列和写协程；统一游标分页并设上限 | 列表 O(N×文件) 降为一次 SQL | `BenchmarkLiveDashboardPairsPolling` | WEB-7/9 |

**强约束**：以上改动都不碰 `DataSeries.Values` 模型，收益只来自减少克隆、分配、锁、间接调用和字符串分派。回测 feeder 保持单线程堆调度（确定性优先）。`BarPriority` 哈希排序保持不变。`allocation.go` 的 `big.Rat` 精确量化保持不变。

### G. 契约与 API 人体工学

1. **Web Operation 单一事实源**（WEB-1/2/4/5/6/7/11/12）：
   - 定义方式：`Operation[In,Out]{Name, Level, Idem, Exposure, Paging, Handle(ctx, Deps, In)}`，入参结构体 tag 承载 json/query/validate/jsonschema。
   - 生成物：Fiber 路由、MCP 工具、OpenAPI 3.1（与 JSON Schema 2020-12 一致）、`web/ui/src/lib/api.gen.ts`，CI 做 diff 校验。
   - 删除的部分：`CallFiber`（MCP 不再伪造 HTTP 请求）、手写的 OpenAPI 构造器。
   - 错误与分页：统一用 `APIError{Code, Field, Message}`，加 `errs.Code → HTTP/MCP` 的单一映射表；分页统一为 `{cursor, limit}` 到 `{items, next_cursor}`。
   - 安全：适配器统一执行“认证 → 同源（所有写请求，密码模式同样适用）→ `Principal.Can(account, level)` → 幂等/限速”；live 的 `wrapAccount` 改为默认拒绝。
   - 预计减少 3~5k 行重复代码。
2. **策略 SDK**（FND-2/10）：
   - 小上下文：`Ctx` 约 25 个方法；`*Job` 保持具体类型，靠嵌入组织方法集，避免接口分派。
   - 数据入口：只有一个 `OnData(ctx, *DataEvent)`，`OnBar` 作为主周期语法糖；`OnWs*` 和 `OnInfoBar` 删除。
   - 配置与回调分离：`Spec`（可序列化，供 UI 和校验）加 `Handlers`；`RefineTF`、`WsSubs`、`More` 改为类型化字段。
   - 下单：`job.Enter(strat.Long, strat.Cost(1.5), strat.StopLoss(p))`，或把请求拆成 `Size`（oneof）、`Protect`、`Route`，让互斥组合无法表达。
   - 并发契约：写明每个 job 单线程、job 之间并行，并用 race 测试固化。
   - 示例：增补 6~8 个最小示例策略，同时作为回归测试。
3. **配置 2 层化**（FND-8）：
   - 层次：`Raw`（YAML，保留来源）→ `Spec`（校验与默认值处理后不可变，含 origins 和 hash），运行时直接持有 `*Spec`；删除 `Config`/`Snapshot` 双视图和手写的 `cloneSnapshotConfig`。
   - 校验：由结构体 tag 驱动，键白名单、JSON Schema 和文档都从它生成。
   - 引擎差异：由 `Spec.Policies[i].Engine` 区分，不再单独投影一个 TS 视图。
4. **CLI**（ENT-6）：每个命令一个 `Options`，公共 flag 组 `TimeRangeFlags`、`PairFlags` 可嵌入；环境变量在 `config.Env` 一处解析。
5. **日历 API**（DATA-12）：`Calendar.Bind(tf) Grid` 预绑定周期，统一 ms/secs 两套口径；`Full()` 走算术快速路径。

---

## 6. 性能治理

1. **基线冻结**：在第 0 阶段开始前，用 `scripts/perf/compare.py`（中位数配对采样，5% 门禁）冻结当前 HEAD 的基线，并补齐下列缺失的基准：
   - 现有：`BenchmarkBacktestBaseline`、`BenchmarkSessionMarketDaily/1m`、`BenchmarkFeedNoFactors`、`BenchmarkStorageReplay1m`、`BenchmarkDataHubConsume`、`BenchmarkClosedBarOpenOrders`、`BenchmarkStoreFill`、`BenchmarkBookTrade`、`BenchmarkAddMulRound`、`BenchmarkEval`、`BenchmarkAligner`、`BenchmarkMomentumVolatility500Assets`、`factor/core/architecture_benchmark_test.go`、`strat/architecture_dualma_benchmark_test.go`、`BenchmarkSeriesToKLines`。
   - 新增：QuestDB/PG 批写、实盘 ingress、Hub 同进程 RPC、hyperopt 端到端（N trial 总耗时）、Web `bt_tasks` 列表。
2. **门禁规则**：每个 PR 跑受影响基准，中位数回退超过 5% 即阻断，超过 10% 一律拒绝；`-benchmem` 的 allocs/op 也纳入门禁。
3. **结构性重构的性能纪律**：
   - 包拆分时，热路径函数与其被调方放在同一子包，保证内联。
   - 引入接口时，逐 bar/逐 tick 路径保持具体类型或做特化快速路径（例如 `VisibleQuote`、`Book.trade` 线性快速路径）。
   - 行为保真：`bt_baseline` golden、v0.9.7 回归基线、`opt/repro` 确定性比对逐位一致。
4. **预期净效果**：
   - 回测单次：A/F 合计 +10~25%（feeder、Trader、StratJob、因子各贡献一部分）。
   - 超参优化：2~8×。
   - 历史补数写入：数倍。
   - 实盘：goroutine 数恒定，锁开销下降。

---

## 7. 实施路线图

每一阶段内部按“先测试护栏 → 再结构 → 最后性能”推进。各阶段完成后同步更新 `doc/project/`（只描述新实现）。

### 阶段 0：护栏与降噪（低风险，铺路）
- 冻结性能基线，补齐基准（§6）。
- 加 `internal/lint` 全局状态 analyzer 和 `internal/archtest` 层级依赖测试，先以告警或豁免清单模式运行（XC-1/2/3 的反向边先进豁免清单，在阶段 1 清零）。
- 删除死代码与兼容层：
  - entry：`RunSpider`、`normalizeLegacyFlags`
  - biz：`time_series_projection.go`、`hub_order_legacy_import.go` 前置清理、legacy 开关
  - llm：`LLMManager`
  - factor：约 20 个无引用的导出函数，以及 10 个同义的 finite helper 合并为 1 个
  （来源：BIZ-11、ENT-11、FAC-13）
- `internal/lock` 替换 go-deadlock（DATA-7）；`internal/registry` 落地（ENT-12）。
- 清除包级可变状态中的低风险部分（WEB-8、EXE-8、DATA-6、BIZ-6、FND-7 的大部分）。

### 阶段 1：依赖、状态与类型化（主线 B，加 D 的基础）
- 抽出 `series` 契约包，补齐 notify/ScriptHost/SeriesQuery 端口，清零反向边（XC-1/2/3）。
- `Env` + 窄 Deps（FND-1、BIZ-7）→ `core.State` 拆分（FND-6）→ `runtime.Exec` 类型化并删除 legacy 文件（FND-4）→ `Account` 抽象（BIZ-3）。
- 去掉 `With*`/`AtRoot`/`ForBackend` 后缀（FND-3、ORM-8）。
- orm 删除全局存储模式（ORM-1）。
- rpc 改为注入的 `Notifier` 加渠道注册（ENT-5）。
- 配置 2 层化（FND-8）。
- 本阶段结束时 analyzer 切为阻断模式。

### 阶段 2：单一内核（主线 A，加 E）
- 存储：`Backend` 方言 → `qdbx` → `VersionedTable` → ILP（ORM-2/4/13/5）。
- 执行：ledger 纯函数化与 Repository（EXE-3/2）→ 回测撮合迁入 `execution/sim`、`SimBroker` 去实盘分支（EXE-4、BIZ-2，撮合不与 Paper 合并）→ 订单 FSM 表驱动（EXE-7）→ Hub 泛型 RPC（EXE-5）。
- 订单门面统一为 `TSOrderMgr`（BIZ-1），journal 一次性迁移或空仓切换。
- 数据 `BarAssembler` 管线（DATA-1/5/9）。
- 因子 `OpDef` 注册表与 Engine 状态机（FAC-2/4），统一 `Ledger`（FAC-7）。
- `Engine` 接口与 `Launcher/RunPlan`（ENT-2/3/4）。

### 阶段 3：包拆分、热路径与对外契约（主线 C、F、G）
- 按 §4 机械拆包（ORM-3、EXE-1、FND-2、FAC-1/10、DATA-4、BIZ-5、WEB-3、ENT-6、FND-9）。
- 热路径专项（§5.F 全表），每项单独 PR，过 5% 门禁。
- 超参 `TrialRunner` 与行情缓存（ENT-1）。
- Web Operation 层与生成物、统一错误模型、安全中间件（WEB-1~7）。
- 策略 SDK 破坏性变更一次完成，同步迁移 banstrats 和 `strat/examples`（FND-10）。

> 依赖关系：B 是 A 的前提（不先收敛 Deps，内核合并会产生循环依赖）；A 是 C 的前提（先合并，再搬迁，避免搬两遍）；F 中依赖新结构的项（Trader 预解析、因子稠密列）放在 A/C 之后，其余（DATA-2、ORM-6/7、dnum、ILP）可以随时并行。

---

## 8. 明确保留（不建议改动）

- `DataSeries.Values map[string]any` 及其类型/NULL 语义；`series_decode.go` 的块分配装箱；`contentHash` 位级语义（-0/+0）。
- `rollBook + rollExec` 共享状态机，以及回测/实盘一致性测试（作为主线 A 的范本）。
- 单写者 `AccountOwner`/`DoLocal` 串行模型；Prepared→Sending 先落库后发送的转移规则（只表化实现，不改规则）。
- QuestDB“临时表 → 校验快照 → RENAME”流程与意图恢复文件（只搬迁到 `qdbx`）；PG 的 `sid_registry`、256 KiB 读缓冲、COPY。
- `BarFamily` 数据驱动的表族描述（作为 `TableSpec` 的范例）。
- `determinism.go` 稳定遍历与 `cachedOpenOrders`；`buffered_log.go`；`opt/equity_replay.go`、`opt/repro`。
- `computation.go` 多消费者 lockstep 共享计算；`storage_input.go` 预读与连接预算；`allocation.go` 的 `big.Rat` 量化。
- `core.State` 准入快照的 `atomic.Pointer` 整体替换；`Process`/`Runtime` 所有权语义；`context.Context` 只传取消和 deadline。
- `script` 叶子包结构与槽位契约；`live/scriptsignal` 内核；`web/credential`、配对协议、登录加固；WS 发布“不阻塞交易事件循环”的语义。
- 回测 feeder 单线程堆调度；`deferOpenBucket` 批量合成；`BarPriority` 哈希排序。
- `calendar`/`pricing` 算法与基准；`rule` 的数据驱动 profile。

---

## 附录 A：评审条目索引

| 主线 | 条目 |
|---|---|
| A 单一内核 | DATA-1, DATA-5, DATA-9, BIZ-1, BIZ-2, BIZ-8, EXE-2, EXE-4, FAC-4, FAC-7, FAC-9, ENT-4 |
| B 依赖与状态 | FND-1, FND-3, FND-4, FND-6, FND-7, BIZ-3, BIZ-6, BIZ-7, BIZ-9, ORM-1, ORM-8, ORM-9, ORM-12, DATA-6, EXE-8, WEB-8, ENT-5, FAC-6 |
| C 包边界 | ORM-3, ORM-11, EXE-1, EXE-12, FND-2, FND-9, FND-11, FND-13, FAC-1, FAC-10, DATA-4, DATA-11, DATA-13, BIZ-5, BIZ-12, WEB-3, WEB-10, ENT-6, ENT-10 |
| D 注册表 | FAC-2, FAC-5, FAC-8, FAC-12, ORM-7, EXE-5, ENT-1(Sampler), ENT-7, ENT-12, DATA-8, DATA-10, BIZ-10, WEB-11 |
| E 存储与正确性 | ORM-2, ORM-4, ORM-5, ORM-10, ORM-13, EXE-3, EXE-7, EXE-10, EXE-11 |
| F 热路径 | DATA-2, DATA-3, DATA-7, BIZ-4, BIZ-13, FND-5, FND-12, FAC-3, FAC-11, ORM-6, EXE-9, ENT-1, ENT-8, ENT-9, WEB-7, WEB-9 |
| G 契约与 API | WEB-1, WEB-2, WEB-4, WEB-5, WEB-6, WEB-12, FND-8, FND-10, DATA-12, ENT-2, ENT-3 |
| 清理 | BIZ-11, ENT-11, FAC-13 |

横切条目：

| 条目 | 归属主线 |
|---|---|
| XC-1、XC-2、XC-3 | C（反向边与端口） |
| XC-4、XC-6 | C |
| XC-5、XC-7 | B |
| XC-8 | G |
| XC-9 | A |
| XC-10 | E |
| XC-11、XC-12 | 清理 |

各模块完整报告：[orm](arch_review/orm.md) · [data/exg/goods](arch_review/data.md) · [execution](arch_review/execution.md) · [biz/live](arch_review/biz.md) · [factor](arch_review/factor.md) · [strat/runtime/config/基础层](arch_review/foundation.md) · [entry/opt/rpc](arch_review/entry.md) · [web](arch_review/web.md) · [横切度量](arch_review/xcut.md) · [评判标准](arch_review/00_rubric.md)
