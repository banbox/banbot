# banbot 架构

本文是当前架构的摘要：运行时全景（数据流、数据模型、存储、执行）、分层与包布局、所有权与横切规则、守卫它们的测试、有意保留的设计及其证据。模块级实现见 [project/README.md](project/README.md)（目录级权威索引，§3 逐包列出职责与文档归属）；重构的逐领域记录、破坏性变更与遗留限制见 [arch_review/SUMMARY.md](arch_review/SUMMARY.md)，执行过程见 [arch_review/progress.md](arch_review/progress.md)。

不变的硬约束：

- `orm.DataSeries.Values map[string]any` 是统一运行时模型，不引入 typed OHLCV 快速路径；自定义字段及其类型/NULL 语义在聚合、复权、序列化、DataHub、feeder、回测与实盘回调中全程保留。
- QuestDB 与 TimescaleDB 同等支持；QuestDB WAL 是“写后读异步”，破坏性操作前必须等待可见并验证快照，可见性超时保留恢复标记。
- banbot 内不写交易所专属逻辑，场所差异只在 banexg。
- 单账户单写者，先持久化后发送；`market/calendar`、`market/rule`、`market/pricing` 保持纯标准库。

---

## 运行时全景

```
cli/<group> ──► entry（组合根：RunPlan、Launcher、Engine 注册、entry.Root）
                  │  创建 runtime.Process → runtime.Runtime（内嵌不可变 rtenv.Env）
                  ▼
 exg/market（市场与场所会话，经 banexg）      orm/storage（QuestDB | TimescaleDB）      SQLite
        │                                          │  K 线、主表、参考数据              订单、UI 任务、执行账本
        ▼                                          ▼
 data：回测 replay.HistProvider + feeder ─┐   实盘 live.LiveProvider ◄─ spider.LiveSpider
                                          ▼
                      orm.DataSeries（Values map[string]any）
                                          │
          ┌───────────────────────────────┴──────────────────────────────┐
  时序：biz/trader.Trader → strat（OnData → Enter/Exit）      因子：factor/runner（快照 → Session → 组合目标）
          │                                                              │
          ▼                                                              ▼
  biz/orders：回测 SimBroker（撮合核 execution/sim）；实盘与 dry_run 的 TSOrderMgr / account.SharedAccount
          │
          ▼
  execution：account（单写者、先落库后发送）→ hub | venue（BanexgAdapter、PaperAdapter）→ 场所
             ledger.Book 记现金、持仓、保证金；store 落 SQLite
```

- **入口到运行时**：`cli` 解析命令，`entry` 把配置解析成唯一的 `*config.Spec` 与纯数据 `RunPlan`，按 `markets` 建立市场与场所会话，创建 `Process` 与 `Runtime`；引擎由 `run_policy.engine` 在 `entry.Engine` 注册表中选择（`time_series`、`factor`，可经 `entry.Composite` 混合并共用一个 `account.SharedAccount`）。
- **数据模型**：行情与任意第三方时序都以 `orm.DataSeries{Source, Sid, TimeMS, EndMS, TimeFrame, Closed, Values map[string]any, Ins, Adj}` 流动。K 线的 OHLCV 与扩展列同样放在 `Values` 里，没有 typed OHLCV 快速路径；聚合、复权、序列化、feeder、回测与实盘回调保留自定义字段及其类型与 NULL。品种身份是证券主表中的 sid（`orm.Instrument`，经 `orm/catalog.Catalog` 解析），字符串名只出现在配置与线协议边界。
- **数据通路**：回测由 `data/replay.HistProvider` 驱动单线程堆调度的 feeder 回放；实盘由 `data/live.LiveProvider` 接收 `data/spider.LiveSpider` 采集进程推送的二进制帧。两条路径共用 `data/pipeline.BarAssembler` 装配 bar，bar 的对齐与闭合时刻取自品种的交易日历（`market/calendar`）。
- **存储**：时序库有 QuestDB 与 TimescaleDB 两个同等支持的后端，差异全部在 `orm/storage.Backend` 的实现里；K 线按品种族分表（`bar_{family}_{tf}`），另有证券主表、复权与公司行为、基本面、成分、换月、日历等。QuestDB 的 WAL 表是“写后读异步”：可见性等待、经校验的表替换（`Swapper.Replace` 只接受 `VerifiedPlan`）与恢复意图文件都在 `orm/qdbx`，规则见 [project/02_data_storage.md](project/02_data_storage.md)。SQLite 存订单与权益快照（`orm/ormo`）、UI 任务（`orm/ormu`）与执行账本（`execution/store`）。站点等外部读取方经只读读模型 `orm/readmodel`（`storage.ReadOnly()`）访问，不依赖运行时。
- **策略**：时序引擎里 `biz/trader.Trader` 把 `DataSeries` 分发给每个「策略 × 周期 × 品种」的 `StratJob`，策略在 `OnData` 中用选项式 `Enter/Exit` 产生请求（只入队）。因子引擎里 `factor/runner` 冻结当轮可见数据，经 DAG `Session` 计算，由组合策略生成目标持仓。
- **订单与执行**：回测用 `biz/orders.SimBroker`（bar 路径撮合核在 `execution/sim`）；实盘与 dry_run 一律走 `execution`。同一物理账户在进程内只有一个 owner（`account.AccountRegistry.Acquire` 给出 `AccountHandle`），本地写入经 `AccountHandle.DoLocal` 串行，网络写入只能经 `OwnerExecutor`；订单先以 `Prepared` 落库、再转 `Sending` 发往场所（转移表 `execution/ledger/orderfsm.go`），因此崩溃后可按 client order id 对账而不会重复下单。Hub 模式下机器人经本机 Unix socket 的类型化 RPC 借用 Hub 持有的账户；资金、持仓与保证金统一由 `ledger.Book` 记账。细节见 [project/06_execution.md](project/06_execution.md) 与 [project/05_biz_orders_live.md](project/05_biz_orders_live.md)。

---

## 1. 分层与包布局

依赖方向由 `internal/archtest` 的 `TestLayerRules` 用 `go list` 断言，`allowedViolations` 为空。下表来自 `layers_test.go` 的 `layerOf`，子包继承最长前缀的层级；包只能 import 同层或更低层。

| 层 | 包 |
|---|---|
| L8 | `lab`（研究工具箱，生产包不得 import）、`internal/testenv` |
| L7 | 根包（`main.go`）、`cmd`、`cli`、`entry`、`web`、`research`、`packaging`、`scripts` |
| L6 | `runtime` |
| L5 | `biz`、`biz/audit`、`biz/control`、`biz/dataio`、`entry/preflight`、`goods`、`opt`、`notify/channel`、`runtime/plan`、`script`、`script/signal`、`script/stratjs`、`strat`、`strat/engine`、`strat/kit`、`strat/perf` |
| L4 | `factor` |
| L3 | `data`、`execution` |
| L2 | `orm/derive`、`orm/odvalue`、`orm`、`rtenv`、`series`、`marketstate`、`execution/dnum`、`execution/wireclone`、`opt/metrics`、`opt/report`、`opt/tools` |
| L1 | `market/calendar`（含 `market/calendar/ohlcv`）、`market/pricing`、`exg`（含 `exg/venue`、`exg/market`、`exg/calendarsync`、`exg/rulemap`）、`llm`（含 `llm/advice`） |
| L0 | `btime`、`config`、`core`、`internal`、`kb`、`notify`、`testguard`、`market/rule`（含 `market/rule/profile`）、`orm/sqlitex`、`pkg/*`（`banio`、`childenv`、`cite`、`cliui`、`colls`、`exprlang`、`fsx`、`sched`、`stats`（含 `pkg/stats/corr`、`pkg/stats/risk`）、`sysx`、`textx`）、`cli/tool/offline` |

同层内被禁止的边：`entry→cli`、`web→cli`（命令行在组合根之上）、`biz→notify/channel`（业务层只经 `notify` 端口）、`script/hosts→{opt,web}`、`data→strat`、`execution→strat`、`factor/runner→script`、`strat→script`（JS 适配器在 `script/stratjs`，向 `strat` 注册）、`strat→strat/engine`（SDK 不 import 运行它的引擎）。

### 子树内部的方向

| 子树 | 方向（只能由后者 import 前者） | 守卫 |
|---|---|---|
| `orm` | `orm < storage < calendarstore < catalog < roll < adjust < series < download < refdata < fin < archive < schemas`；`qdbx`、`sqlitex`、`ormo`、`ormu`、`readmodel`、`derive` 不在栈内；`qdbx` 与 `sqlitex` 不得 import 栈内的包 | `TestOrmPackageDirection` |
| `execution` | `dnum < ledger < store < account < {hub, venue}`，`sim`、`testkit` 并列且可 import 全部；`hub` 与 `venue` 互不 import；live 包不依赖 `orm` 与 `sim` | `TestExecutionLayering`、`TestExecutionDoesNotDependOnORM` |
| `data` | `source`、`pipeline`、`sector` 为叶子；根包 → source、pipeline；`fundamentals`、`spider`、`feaserver` → 根；`replay` → 根、source、fundamentals、pipeline；`live` 再加 spider；`replay` 与 `live` 互不 import | `TestDataSubpackageDependencies` |
| `factor` | `store < core < {inputs, portfolio, input}`；`panel` → core、store、inputs；`backtest` → core、store、portfolio；`account` → core、store、portfolio、research、backtest；只有 `runner`、其夹具 `runner/runnertest` 与 `strategies/statarb` 可 import `runner`；`stat` 不 import 其他 factor 包；`lab` 与生产隔离 | `TestFactorLayering`、`TestLabIsolated` |
| `exg` | `venue < market`；`calendarsync`、`rulemap` 是叶子 | `TestExgLayering` |
| `biz` | `biz/dashboard < biz/account < biz < {biz/control, biz/dataio} < biz/rolls < biz/orders < biz/trader`；`biz/control` 与 `biz/orders` 互不知晓 | `TestLayerRules`（`bizDirection`） |
| `biz` → `execution` | 业务层不得 import `execution/{store,hub,venue}`，只用 `execution/account` 的能力接口 | `TestBizDoesNotImportExecutionInternals`、`TestExecutionInternalsOnlyImportedByRootsAndDomain` |
| 纯包 | `market/calendar`、`market/rule`、`market/pricing` 只依赖标准库；`market/rule/profile` 只加 yaml.v3；`market/calendar/ohlcv` 只加 banexg | `TestPurePackagesImportStdlibOnly` |

### 目录总览

```
main.go, cmd/, cli/    入口；cli/<group> 是命令与 flag；entry/ 是组合根（RunPlan、Launcher、Engine 注册、entry.Root）
runtime/, rtenv/       Process→Runtime 所有权；不可变 rtenv.Env；runtime.Exec(local|shared|hub)
strat/                 策略 SDK（Spec+Handlers、OnData、选项式 Enter/Exit）；strat/engine 状态与派发；strat/kit 会话算法
biz/{dashboard,account,rolls,orders,trader,control,dataio,audit,aientry}   订单门面、账户抽象、换月、远程命令与审批、数据 IO、审计、AI 提议开仓
llm/{advice}           模型访问与模型决策核心
factor/{core,store,inputs,panel,portfolio,input,account,expr,runner,strategies/statarb,backtest,research,stat}, lab/
execution/{dnum,ledger,store,account,hub,venue,sim,testkit}
data/{source,pipeline,replay,live,spider,fundamentals,sector,feaserver}, goods/, series/（契约层）
orm/{storage,qdbx,calendarstore,catalog,roll,adjust,series,download,refdata,fin,archive,schemas,readmodel,sqlitex,ormo,ormu,derive,...}
exg/{venue,market,calendarsync,rulemap}, market/{calendar,rule,pricing}
opt/{search,metrics,report,tools,repro}, notify/（channel/ 为通知渠道实现）, script/{hosts,signal,stratjs}, entry/preflight/
web/{op,opgen,dev,live,workspace,approval,mcp,wshub,connect,agent,...}
pkg/{colls,fsx,textx,sysx,cliui,banio,sched,stats,exprlang}（通用库）, cli/tool/offline（离线工具）, internal/{archtest,fsroot,goroutine,lock,registry,defs,trial,lifecycle,shutdown,sdkset,strathooks,testenv,testutil}
```

---

## 2. 所有权与横切规则

- **进程与运行时**：`cli.App` 创建进程根 `entry.Root`（熔断开关、`runtime.ProcessSet`、脚本宿主共享与接线、展示所有权），经 cobra 上下文与 `entry.Process.Root` 向下传递；每个任务一个 `runtime.Runtime`，持有不可变 `rtenv.Env{Core, Clock, Config, Symbols, Storage, Markets, Kill}`、时钟、存储与关停钩子（`internal/shutdown.Stack`：LIFO、带 ctx、错误合并、幂等）。值拷贝后要改 Env 字段必须先 `Env.With(nil)` 派生。
- **配置**：`Raw → Spec` 两层，结构体 tag 驱动校验、默认值、JSON Schema（`doc/config.schema.json`）与键参考；运行时持不可变 `*config.Spec`，要改须 `Derive`/`CloneForRun`。字符串值里的 `${VAR}` 是否展开由调用方传入的 `config.EnvPolicy` 决定（零值禁用；CLI 默认展开，web 请求携带的配置默认不展开）。
- **注册表与锁**：扩展点统一 `internal/registry.Registry[K,V]`；锁用 `internal/lock`（`-tags deadlock` 切 go-deadlock）；注册表与服务是显式值（`runner.Registry`、`research.Models`），不是包级变量。
- **后台 goroutine**：非测试 goroutine 经 `internal/goroutine`（`Go`/`Detached`/`Capture`/`Sink`）启动，recover、记录名称与堆栈并上报属主。实盘/模拟盘 panic 取消运行，经既有有序停止后返回错误，进程非零退出（先持久化后发送，故重启安全）；回测以 `ErrRunTime` 返回；辅助 goroutine（通知、web、CLI）用 `Detached` 只记录；fork-join 工作者用 `Capture` 回传错误。逐 bar 扇出保留裸 `go` + `recoverFail`（热路径零新增分配）。
- **时间与上下文**：业务时间走 `btime.ClockState`，`time.Now()` 仅限墙钟场景；`context.Background()` 只在组合根与登记的分离点；`fmt.Errorf` 带错误操作数必须 `%w`；日志只经 `banexg/log`。
- **存储**：引擎分支只在 `orm/storage` 的 `Backend` 实现里；`VersionedTable` 承载元数据表；`orm/qdbx` 是 WAL 可见性、恢复标记与表替换的唯一实现，`Replace` 只接受 `VerifiedPlan`；`storage.ReadOnly()` 打开的存储拒绝写、`EnsureSchema` 与迁移（`orm.ErrReadOnly`），目录/覆盖类 CLI 经 `orm/readmodel` 使用它。
- **订单与账户**：单写者与先落库后发送见上文「运行时全景」；账户级“是否允许新开仓”由 owner 执行的开仓闸门统一裁决（操作员关闭、止损暂停、维持保证金不足、下单限速停机，拒绝码 `entries_closed`）；业务层经 `execution/account` 能力接口使用执行层；回测与实盘共用 `TSOrderMgr` 的规则，提交语义由 `tsCommitter`（实盘 journal / 混合回放内存同步）区分。
- **回测与模拟盘**：dry_run 与受管模拟盘经 `paperMarketSink` 把已收盘 bar 的市场状态送给模拟场，与回测共用 `Instrument.GuardFill`（时段、涨跌停、停牌）与成本模型；永续资金费由 `funding_policy`（`venue-rate` 缺省 / `explicit-zero`）决定。
- **Web**：`web/op` 的 `Operation` 一次声明生成 HTTP 路由、MCP 工具、OpenAPI 与 TS 客户端；业务在 `web/workspace/*`（不 import `web/dev`，`web/dev` 只做薄适配）；写接口始终校验账户角色。
- **策略 SDK**：`StratJob` 导出方法 13 个，其余经 `Orders()/Feeds()/Facts()/Wallet()` facet 访问，导出字段 7 个；引擎内核与注册表管理经 `internal/strathooks` 不可伪造令牌门控；稳定集合的可达面由 `sdk_reach_test.go` 守卫（交易所句柄、完整配置、存储句柄、执行写入者不可达）。
- **性能**：热路径改动用串行交替 A/B 对比，回退 ≤5%，allocs 不得增加；JS 策略开销有倍数门禁。

---

## 3. 守卫

`go test ./internal/archtest/` 运行下列守卫。带白名单的守卫“只许减少”：新增项失败，已不存在的项视为过期须删除；每项写明原因。

| 守卫 | 约束 | 白名单（当前） |
|---|---|---|
| `TestLayerRules` | 层级、同层禁止边、`bizDirection` | `allowedViolations` 空 |
| `TestOrmPackageDirection`、`TestExecutionLayering`、`TestExecutionDoesNotDependOnORM`、`TestDataSubpackageDependencies`、`TestFactorLayering`、`TestExgLayering`、`TestBizDoesNotImportExecutionInternals`、`TestExecutionInternalsOnlyImportedByRootsAndDomain`、`TestLabIsolated`、`TestPurePackagesImportStdlibOnly`、`TestTestSupportOnlyImportedByTests` | 子树方向、纯包、研究代码与测试夹具不进生产 | 无 |
| `TestGlobals` | 零新增包级可变状态；只读查表与 `sync.Once*` 惰性常量按结构识别，不登记 | `globals_allowlist.txt`：5 项（3 个包：`execution/account`、`factor/inputs`、`factor/store`），均为身份计数器与性能池/类型记忆 |
| `TestPkgImportGuard` | `pkg/` 只 import 标准库、`pkg/*`、`pkgBaseAllowed`（`btime`、`core`、`internal/goroutine`、`internal/registry`，测试另可用 `internal/testutil`）与 `pkgThirdParty` 批准的第三方模块；不得 import 其他 banbot 包 | 两张批准表（只许减少，无调用方的条目视为过期） |
| `TestNoEnvMutationThroughValueCopies`、`TestSpecViewIsReadOnly` | Env 与 Spec 只读 | 无 |
| `TestXC7` | `fmt.Errorf` 带错误必须 `%w`；`context.Background()/TODO()/WithoutCancel` 只在组合根与分离点；`time.Now()` 仅墙钟（纯耗时/截止算术按结构放行）；日志只经 facade | `xc7_errorf` 0、`xc7_logfacade` 0、`xc7_ctxbg` 53 个文件/72 处、`xc7_timenow` 87 个文件/145 处 |
| `TestGoroutineLauncher` | 非测试 `go` 语句只在 `internal/goroutine` | `xc7_goroutine_allowlist.txt`：4 个文件/9 处（fork-join 工作者须 fail-fast，逐 bar 扇出） |
| `TestComplexity` | 圈复杂度 ≤40，上限只降 | `complexity_allowlist.txt`：3 项（`Book.Trade`、`OHLCProfile.MatchPending`、`CorrelationFilter.filter`） |
| `TestCloneFamilies` | AST 指纹克隆族必须合并 | `clone_allowlist.txt`：0 项（保持为空） |
| `orm.TestEngineBranchesLiveInBackends`（`orm/backend_branch_test.go`）与 `orm/qdbx` 的回归测试 | 存储引擎分支只在 Backend；QuestDB 可见性超时与表替换删前验证有专项回归测试（不在 archtest 包内） | 无 |
| `TestBanexgConcreteTypesAreNeverAsserted`、`TestStrategySDKHasOneWayPerThing` | 不断言具体交易所类型；策略 SDK 每件事一种写法 | 无 |
| `TestSDKImportSetSurface`、`TestSDKExportMatchesGuard`、`TestEngineOnlyNamesExistAndStayOutOfTheSnapshot`、`TestSDKExamplesUseStableImports`、`TestSDKDocsUseStableImports`、`TestSDKImportTableMatchesGuard` | 策略 SDK 稳定 import 集合（符号级，定义在 `internal/sdkset`）：导出名快照 `internal/sdkset/sdk_import_set.txt`，`tool sdk-imports --json` 的导出与守卫一致，引擎专用名不进快照，示例、kb 与 bandoc 的代码只用稳定集合且文档表与守卫一致 | 无 |
| `TestSDKReachabilityDenyList`、`TestSDKStableSurfaceDoesNotTouchDeniedPackages`、`TestSDKExternalModulesAreClean`、`TestReachGuardRejectsExchangeSymbolsOfBanexg` | 稳定集合的可达面：从放行符号出发到不了交易所句柄、完整配置、存储句柄、执行写入方与被禁包（`net`、`os/exec` 等） | `sdk_reach_allowlist.txt`：1 项（`strat.JobWallet.MarginMode` 读取运行时配置，只返回解析后的字符串） |
| `TestWebAdapterPackagesStaySmall` | web 适配包非测试代码：单包 ≤3000 行；`web/dev` 整树 ≤5000、单包 ≤1000 | 无 |
| `TestGoFilesAreGofmtClean` | 全仓 gofmt 干净 | 无 |

守卫范围的限制：没有函数行数门禁；包大小软门禁仅对 web 适配包生效。

---

## 4. 有意保留的设计与证据

这些设计经测量后保留，完整数据见 [arch_review/SUMMARY.md](arch_review/SUMMARY.md) §3。

| 决定 | 理由与证据 |
|---|---|
| 回测撮合（`execution/sim`）与 dry_run 的 `PaperAdapter` 保持分离 | 输入模型不同（bar 路径 vs 实时盘口）。回测改走 Paper 的估算：内存版约 +27%（超过 10% 硬停）、落盘版约 16 倍；撮合“判断”在回测中仅占 0.9% CPU。已共享的是会计内核 `Book`、`GuardFill` 与规则费用 |
| 执行存储保留内存与 SQLite 两个 `Repository` 实现 | 单笔 fill 内存约 40µs、SQLite 约 370µs；`synchronous=OFF` 仅快约 9%；单一核心写穿会让实盘失去并发只读快照。漂移由 `store/repository_parity_test.go` 逐方法对拍守护 |
| 因子 Batch 不改为全量重放 Step（FAC-9） | 重放实测 +87% 时间、allocs ×24（超过 ≤2% 门槛）；Step 已是单一语义，43 个 tav 向量化覆盖由 81 个算子的 Batch==重放==增量性质测试守护 |
| Freeze 不做列式抽取、哈希只剩一个编码器（FAC-11） | `loadFields`/`Number` <0.3% 采样；`appendCanonical` 是唯一编码器，摘要逐位不变，`Digest` 0 allocs |
| `orm/derive` 与 `factor/expr` 共享 `pkg/exprlang` 前端、函数目录各自保留（FAC-14） | 同名函数 NaN/有效性语义不兼容；重叠区由属性测试对拍；derive 编译 allocs 199→82 |
| float64 `Sleeve` 与 dnum `BookLedger` 两个账本 | float64 快速路径是因子回放的性能前提；共用资金费/爆仓规则并由对拍测试守护 |
| 单一 `TSOrderMgr` + `tsCommitter` | 实盘 journal 与混合回放内存同步两种提交语义；回放热路径不写 journal 文件 |
| 三处复杂度例外 | `Book.Trade` 拆阶段使每笔成交逃逸（0→3 allocs）；`MatchPending` 拆分实测 +13~39% |

性能验收口径：串行交替 A/B、`-benchmem`、中位数。重构前（`18c8f67`）与目录重组后的对比：回测单次约 −9%，1 分钟会话市场约 −11%，因子截面与混合热路径 −14%～−17%，500 资产动量约 −34%，成交落库内存约 −12%、SQLite 约 −15%（allocs 550→321、1061→896），回测主路径 allocs 约 −27%，`BookTrade` 0 分配；43 个子项中没有超过 10% 的回退。逐项数字见 [arch_review/SUMMARY.md](arch_review/SUMMARY.md) §7。

---

## 5. 相关文档

- 模块级实现与目录索引：[project/README.md](project/README.md)（§8 为文档维护规约）
- 重构记录：[arch_review/SUMMARY.md](arch_review/SUMMARY.md)、[arch_review/progress.md](arch_review/progress.md)
- 执行层：`execution/hub/HUB.md`、`execution/account/RECOVERY.md`、`execution/venue/CROSSVENUE.md`、`execution/ledger/OPTIONS.md`
- bansite 对接请求的状态：[integration/bansite_requests_status.md](integration/bansite_requests_status.md)
- 用户升级与策略迁移：`bandoc/zh-CN/guide/upgrade_0_4.md`、`bandoc/zh-CN/guide/strat_api_migration.md`
