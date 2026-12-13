# BanBot Runtime 上下文架构

本文记录性能优先的 `Process -> Runtime` 架构。typed state 和局部双实例测试不等同于完整的多 Runtime 业务并发隔离。

运行状态只有一条显式路径：组合根 `entry` 构建 `runtime.Runtime`，Runtime 持有一个构造后只读的 `*rtenv.Env`（Core、Clock、Config 快照、Symbols、Storage、Markets），并直接构造各包的依赖：`Runtime.BizDeps()` 给 `*biz.RuntimeDeps`（带同一个 Env 与 `Data`），`DataDeps()` 给 `*data.RuntimeDeps`，品种筛选用 `goods.FilterContext`。每个依赖结构内嵌同一个 `*Env`，只增加本包独有的句柄，全部以指针传递，包与包之间没有 Deps 投影或值拷贝。一个 Runtime 持有一组市场（`deps.Markets *market.Markets`，由配置 `markets` 创建），没有“当前交易所”：品种 = `deps.Symbols`（证券目录，已绑定市场），品种所在市场 = `deps.MarketOf(ins)`（`Env.MarketOf`：目录里的市场，单市场运行时回退到唯一市场），其行情场所 = `m.DataExchange()`、下单场所 = `m.TradeExchange()`（无 broker 时返回 `CodeNotSupport` 类型错误）、模拟成交规则场所 = `m.PaperExchange()`；账户的场所 = `deps.Markets.AccountExchange(account)`；市场身份的纯数据视图 = `deps.Core.Markets()`（`[]core.MarketRef`）；价格 = `deps.Market.Prices`，订单 = `deps.Orders`，策略 = `deps.Strategies`，配置 = `deps.Config` 快照，时钟 = `deps.Clock`。领域包没有包级运行状态或无依赖入口；依赖缺失时返回错误或中性值，不读进程级状态。

仍为进程级的内容见第 9 节「进程级状态」。

## 1. 核心结论

- 不提供通用 typed Context key（无 `runctx.Key[T]`，btime 也没有 Context helper）：它会鼓励动态 service locator 和热路径查找。
- 不实现 goroutine-local、`CurrentRuntime`、goroutine ID 映射或运行时 hack。
- `context.Context` 只传递取消、deadline 和 I/O 生命周期。ORM series 的表锁由 repo 内部显式获取和释放，不通过 `Context.Value` 传递重入标记。
- [`runtime.Process`](../runtime/runtime.go) 持有共享账户 registry/owner 服务、scheduler claims、Runtime ID 计数器、按存储身份共享的 `*catalog.SIDAllocator`，以及按 URL 复用的低频 `*catalog.SymbolSIDRegistry`；[`runtime.Runtime`](../runtime/runtime.go) 组合各领域包拥有的 typed state。
- 没有进程级 gate 或全局状态安装步骤：Runtime 之间的隔离来自各自持有的 typed state，而不是互斥切换。

## 2. Process 与 Runtime 所有权

同一 `Process` 创建的 Runtime 共享 `SIDAllocator`，避免某个 `Catalog.Reset` 后复用已分配 SID。allocator 只保存最大 SID、逻辑 identity（`scope` + `symbol`）到 SID 的 reservation，以及必要的分配串行区；它不保存品种元数据、订阅、recovery 目录、数据库连接或配置。

Runtime 的 metadata lock root 与 allocator 的 storage identity 一致；没有存储身份的目录（`catalog.NewCatalog()`）不能落盘。一个 allocator 在已经产生本地 SID reservation 后不能再切换到 PostgreSQL registry；同一 registry URL 的 `AutoCreate` 策略也必须一致，避免构造顺序改变 authority 行为。

SID 权威按存储后端区分：Timescale/PostgreSQL 的 `instrument.sid` 取自 `instrument_sid_seq`，由 `(scope, symbol)` 唯一约束保证逻辑 identity；QuestDB 配置 `database.sid_registry_url` 时，独立 PostgreSQL registry（表 `instrument_sid_registry`、序列 `instrument_sid_registry_seq`，主键 `(scope, symbol)`，稳定 `write_ts`）是跨进程/跨主机权威，QuestDB 的 `instrument_q` 只保存物理目录。`SIDAllocator` 在这两种路径中都是进程内 reservation/fence 和 recovery 协调器，不是跨主机权威。

QuestDB 未配置 `sid_registry_url` 时保留同机 single-writer 兼容路径：本地 lease 和 pending marker 可以保护单主机写入，但不能把多个主机安全地合并到同一 SID 空间。需要多 writer 时必须显式配置共享 PostgreSQL registry；registry schema 的自动创建/sequence 对齐只在 `database.auto_create` 开启时执行。

registry 首次接管已有 `instrument_q` 目录时，新增逻辑 symbol 会先读取并验证物理 catalog 的最大 SID，再把 registry sequence 推到该 SID 之上，然后才进行 reservation。请求中已存在的 physical row 仍通过 `Adopt` 保留原 SID；这不是全量扫描，因此跨部署启用 registry 前仍应先完成 catalog 校验。

`Runtime` 当前组合：

| 字段 | 当前职责 |
| --- | --- |
| `Env`（内嵌 `*rtenv.Env`） | 共享只读句柄，字段经提升直接可用：`Core`（`core.State`：运行模式 `Mode`/`EnvKind`、pairs、订单匹配周期、运行和取消状态；模式与热读设置在构造期固定）、`Config`（`config.Spec`：冻结的配置、来源与目录；Runtime 持有自己的一份拷贝，只有 `SyncMarkets` 经 `Spec.Resolve` 就地安装解析后的品种名）、`Clock`（`btime.ClockState`：实时或模拟时间）、`Symbols`（`catalog.Catalog`：品种索引、identity、市场绑定、订阅和 recovery root）、`Storage`（`storage.Storage`：显式连接池、数据库后端和存储协调身份）、`Markets`（`market.Markets`） |
| `Market` | `marketstate.MarketState`：价格和复制进度 |
| `Batch` | `engine.BatchState`（`strat/engine`）：batch 队列和 `LastBatchMS` |
| `Strategies` | `engine.State`（`strat/engine`）：策略实例、jobs、订阅字段、性能状态与 pair hooks |
| `Orders` | `ormo.OrderState`：任务、活动订单、历史订单与执行选项 |
| `Trading` | `biz.TradingState`：订单管理器、钱包、快照调度状态 |
| `Accounts` | `rtenv.AccountBook`：不可变的执行账户配置，加上唯一随运行变化的状态——按百分比开单的实时金额（`StakePctAmt/SetStakePctAmt/UpdateStakePctAmt`，book 自带锁）；Trader、钱包、策略按指针共享同一个 book |
| `exec`（`Exec`） | 执行组合，三选一：`localExec`（本进程账本：回测、dry_run、围栏 SDK 的生产本地账户）、`sharedExec`（借用进程拥有的 `SharedAccount`）、`hubExec`（经 Hub 端口下单：远端无账户，或内嵌 Hub 持有同一借用）。构造后不变；`BizDeps()` 取其 `binding()`（`biz.ExecBinding`） |
| `life`（`lifecycle`） | 停止/关闭状态机：关闭相位、停止所有权、调度器停止记录、回调租约计数；`OnCloseWait` 等待钩子不在此，而在 `core.State` 的 `internal/shutdown.Stack` join 阶段 |
| `Cron` | 实例 scheduler（`sched.Scheduler`），构造时绑定语言和时区 |
| `Notifications` | `rpc.Session`：实例通知通道和远程命令依赖；biz 经 `RuntimeDeps.Notifications`（`notify.Notifier`）、`ScriptCommands`、`NotificationTester` 使用，不导入 `rpc` |
| `FactorState` | 可选因子组件，持有 replay 配置和输出/账户 sink 借用 |

领域类型仍由原包定义，`runtime` 负责构造、组合和关闭。`Runtime.Close` 先停止调度、通知及注册的后台任务，等待 callback/join，再清空 `Market`、`Symbols`、`Batch`、`Strategies`、`Orders`、`Trading` 并关闭 `Core`。`Storage` 和 `Markets`（按标签排序的 `market.MarketCtx` 及其共享的场所会话）是显式依赖，不能因为一个 Runtime 关闭就误关另一个 Runtime 共享的连接；创建资源的入口负责关闭，`Process.Close` 释放其持有的 SID registry。

## 3. 显式入口、inspection 与因子状态

entry 的根命令 backtest/trade 加载同一 Spec，根据 run_policy 的 engine 装配时序、因子或 mixed。因子回测 mode 依次取 CLI、execution.mode、默认 events，mixed 要求 events。Web/CLI 预检共享无资源的因子配置验证。runtimeplan.Inspect 创建局部 Core、Clock、Symbols 和 engine.State，只在这些局部状态上收集需求。

Runtime 的可选 FactorState 通过 runner.CloneConfig 接管配置容器，不再 JSON 往返和手工恢复句柄。列表顺序、重复项、nil/空容器保留；Plan、ComputationGroup、PortfolioBuilder、HistoricalInput、ObserveBatch 保持借用身份。复制保留非法 NaN/Inf 拒绝，但不代替 runner.ValidateReplayConfig/ValidateLiveConfig。

Process 是账户发送权、共享账户和 SID registry/allocator 的 owner；Runtime 只释放自己的 SharedAccountBorrow。同一账户的多策略必须有稳定身份和资本预算，策略退出不得关闭其他借用者。entry 先关闭 Process，再释放其自建 Storage 与场所会话（`Markets.Close`）。

因子实时订阅使用 CompileFactorsLivePlan / SubscribeFactorsLive / InstallFactorsLive / BindFactorsLive，候选代 Prepare/Warmup/Commit，失败保留旧代。必须提供注册 verified binding、实时 revision/publication 与 funding/账户证据；普通 SDK 缺能力会失败，详见[指南](../bandoc/zh-CN/guide/factor.md)。

## 4. Live admission、stop 与 join

live runner 当前建立了三层停机边界：

1. `LiveShell` 通过 `Runtime.OnClose` 注册 stop hook。Runtime stop 后先禁止新的延迟 batch callback，并关闭 `LiveProvider`。
2. `LiveProvider.Close` 先关闭 provider handler admission，再调用 socket `ClientIO.Stop`，最后等待已经接纳的 series handler。
3. `BanConn.Stop` 禁止 socket handler admission 和重连，关闭活动连接，并等待已经接纳的 listener、fallback 和 bad-message handler。provider handler 内再启动的 nested callback 因此也在 join 范围内。

`LiveShell` 的运行入口返回前还会等待已接纳的延迟 batch callback。entry 的顺序是 `t.Run()` 返回后才执行 deferred `rt.Close()`，因此正常 runner 路径会先 stop/join provider、socket 和 trader callback，再 reset Runtime-owned state。该保证依赖当前 runner wiring；`Runtime.Close` 本身并未拥有所有 live goroutine，不能单独证明任意嵌入调用都已 join。

## 5. 交易所语义与热路径

[`core.SplitSymbol`](../core/utils.go) 不读任何交易所身份，也没有按交易所的特判；非测试代码只有 `exg/venue` 的价格符号拆分兜底在用它（`MapMarket` 给出的 Base/Quote/Settle 优先），其余运行时代码不解析符号文本（币种是 `orm.Instrument` 字段）。

交易所价格语义由 `banexg` 的 capability 和 `MapMarket` 提供。banbot 在构造边界绑定 adapter parser，不按交易所名称补写专属 quote/settle 或合约月份逻辑。价格表只存在于各 Runtime 的 `Market.Prices`（`*marketstate.PriceState`），`marketstate` 没有包级价格或进度函数。

parser 使用并发缓存和 hot/warm 原子指针；exchange adapter 只在 cache miss 调用。价格和 runner 热路径继续使用具体 receiver、字段和局部变量，不通过 Context 查找服务。

配置校验和 K 线导出不按场所名或市场名写分支：配置校验按能力接口查询 banexg 注册表，运行期经 `venue.Capability/Require/Supports`（`exg/venue`）询问包装层之下的适配器（包装层带有某方法不代表场所具备该能力），缺能力返回 `errs.CodeNotSupport` 类型错误；导出任务构造时把辅助字段格式能力固化到任务，避免进入 K 线循环后再次探测。adapter 未提供该能力时仍使用通用 slash-delimited pair 规则。

### 市场与场所路由

- `market.NewMarkets(cfg, MarketOptions)` 为每个市场建立 `MarketCtx`（标签、profile、市场类型、品种过滤、行情场所 `Data`、下单场所 `Trade`、交易它的账户），同一（场所 id、参数、环境）只创建一个会话并由用到它的市场共享。
- `Process.NewRuntime` 校验每个场所会话的适配器身份与场所 id 一致，把市场绑定到证券目录（`Symbols.BindMarkets`），并把 `Markets.Refs()` 写入 `Core` 的市场身份（`Core.Markets()`）。
- `Runtime.SyncMarkets(ctx)` 是每个带市场的 Runtime 在选品与任何消费者启动之前执行一次的启动步骤：各市场从其行情场所同步证券主表（下单场所与行情场所不同时，下单场所是规则权威；回测、数据与离线运行不替换已存事实，只新增主表未知的品种并补齐无事实的品种），再把配置中的品种名（`pairs`、`run_policy[].pairs`、`pair_params` 的键）解析为规范代码写回该 Runtime 的配置快照，最后校验准入品种都属于某个市场。
- 调用点规则：手头有品种（或 sid、规范代码）时取该品种的市场；绑定账户的代码取账户的场所；按市场执行的操作（选品、下载、订阅、同步）遍历 `Markets.List()` 或策略的 `Select(pol.Markets...)`；只有“针对某一个场所”的命令行维护工具、混合回放与未指定市场标签的 dev 接口用 `Markets.Sole(op)`（多市场时返回错误）。
- 实盘与 dry_run 的下单路由按品种进行：执行账户绑定一个 broker 会话（`accounts.<name>.venue`），其 Runtime 持有全部市场而只交易该 broker 的市场；订单经 `Catalog.MarketOf(品种)` → `MarketCtx.TradeExchange()` 路由，品种不属于账户交易的市场或市场没有 broker 时在下单时返回 `errs.CodeNotSupport`（见 `doc/project/05_biz_orders_live.md` §5a）。
- 同一运行实例中一个品种代码只能属于一个市场：pair 作为键的运行状态（Job、订单、价格）要求代码唯一，解析配置品种时发现代码同时被两个市场接受即报错。
- 不属于任何市场的品种（已绑定市场而 `MarketOf` 为 nil）是参考数据：只作回测的 K 线参考，不交易、不计入回测账户。

## 6. QuestDB、任意时序列与 SID recovery

`orm.DataSeries.Values map[string]any` 仍是统一数据模型。默认 K 线和自定义 series 不引入 typed OHLCV 快速路径；扩展字段、字段类型、缺失值和显式 `nil` 都按 schema 写入并以 SQL NULL 读回。

QuestDB K 线 CTAS 和 generic series rewrite 先从 `table_columns()` 捕获原表 schema，再按实际列清单执行 CTAS。快照包含列名/类型/designated/upsert-key、每 SID 行数和样本值；临时表通过 WAL 轮询达到同一快照后，才进入旧表备份、临时表激活和再次验证。验证或 rename 失败时不删除旧表；只有新表激活并复验成功后才删除 backup。该流程保留不在静态 K 线字段列表中的扩展列及其类型/NULL，而不是只比较总行数。

QuestDB 写后读仍遵守以下规则：只有 `pgx.ErrNoRows` 等“尚不可见”状态可轮询，连接、扫描和其他硬错误立即返回；超时保留 pending/recovery 状态；依赖 INSERT、CTAS 或 metadata 写入的后续操作先等待预期时间戳、范围、覆盖或快照可见。

品种写入的 pending marker（`exsymbol-*.pending.json`，内含完整 `Instrument` 行）在原子 rename 发布后同步 recovery 目录。后续 reconciliation 先校验 marker；损坏 marker fail-closed，不继续分配 SID。每个有效 marker 的 SID 在 identity 过滤前先进入 allocator fence，已确认行再缓存到对应 `Catalog` 并建立 identity reservation；未确认或 foreign marker 保留，全部确认后才删除。recovery root 属于 `Catalog`，SID reservation 属于 Process 共享 allocator；使用 registry 时，跨进程 identity reservation 先落 PostgreSQL，再以稳定 `write_ts` 重试 QuestDB WAL 写入。

## 7. Runtime runner 已消费与剩余边界

entry 的 trade/backtest/optimize/bt-opt/sim-bt/test-pickers/collect-opt/bt-result/bt-factor 均接入显式状态；优化工厂负责每轮创建和释放 Runtime，报告经 `opt.NewReportDeps(biz.RuntimeDeps)` 读取该 Runtime 的状态。

`biz.RuntimeDeps.Data` 是 Runtime 用同一个 Env 构造的数据依赖（`data.NewRuntimeDeps`，`DataDeps()` 只返回它，biz 不再投影）；Symbols、Storage、Catalog、Callbacks 和时钟跟随同一 owner。relay 派生新的 Env（私有核心、时钟、配置，借用父任务的目录、存储与市场）和私有策略、订单、交易状态，借用父任务的外部资源；派生 Env 用 `Env.With`，不修改共享的 Env。`data` 的 provider/feeder/watcher/loader 构造函数要求非 nil 的 `deps`，缺失时返回错误。

显式 live 的 HTTP/API/auth 和 WebSocket 使用实例状态，WebSocket 慢客户端的监控发送有界且不阻塞交易循环；关闭等待所有接纳的 handler/writer 后完成。回调、provider、调度器的 stop/join 保护仍保留。

维护入口仍须按各自资源 owner 使用；任务之间没有包级状态可共享，跨任务协作只能经 `Process` 持有的资源。当前局部与模拟测试不能作为两个真实生产数据库 runner 并行 E2E 的替代证据。

## 8. Context 约束

Runtime context 用于取消树、deadline、startup/第三方数据源调用、socket 等 I/O。callback 需要实例状态时，通过构造参数、具体 receiver、窄接口或闭包绑定。

ORM series table 的重入锁标记已从 `context.WithValue`/`Context.Value` 删除。repo 方法在需要时显式取得 process/table lock，并在同一方法边界释放；嵌套的 locked helper 只接受调用方已经建立的边界，不从 Context 推断状态。仓库其他独立功能若使用 Context 元数据，不代表 Runtime/ORM 可以恢复 service locator 模式。

## 9. 进程级状态

Runtime 路径不读取下列状态；它们服务于无 Runtime 的命令行维护工具、测试与少量基础设施代码。

| 状态 | 位置 | 内容 | 仍在读取的非测试代码 |
| --- | --- | --- | --- |
| 进程目录 | `config/paths.go`：`ResolveDataDir(explicit)`、`GetStratDir` | 无缓存、无无参读取：`ResolveDataDir` 取 `--datadir` 显式值，缺省再读 `BanDataDir`；解析结果由 `Spec.DataDir()`、`LoadOptions.DataDir`、`storage.OpenStorage(ctx, cfg, dataDir)`、`UpdateLocal(dataDir, …)`、`ServeStaticAt(app, dataDir, …)` 显式传递（QuestDB 自启动的 `qdbdata` 目录、`$`/`@` 路径、`config.local.yml` 都在其下）；K 线插入锁根只来自 `Storage.ProcessLockRoot()`；`GetStratDir` 只读 `BanStratDir`，无非测试调用方 | 无 |
| 其他 `core` 包级变量 | `core/data.go`、`core/common.go` | `SysLang`、`Ctx`；`Version`/`UIVersion` | `SysLang`：`sysx.Setup`（由 `entry.SetupProcess` 调用）；`Ctx`：`core` |
| 熔断开关 | `core/killswitch.go`：`KillSwitch` 实例 | 由进程根 `entry.Root` 创建，经 `runtime.Process`（`WithKillSwitch`）注入各 Runtime 的 `rtenv.Env.Kill`；订阅者（`control.EnableKillSwitchPersistence` 的实例守卫、`ScriptPreAuthGuard`）各自持有通知器与状态，`Subscribe` 无退订，守卫停止后变为空操作；不是包级状态 | 持有 `Env.Kill` 的写入口 |
| 展示时区 | `btime/main.go`：`LocShow`、`hostLocation` | 展示时区回退值；`btime` 没有包级模拟时钟，`UTCStamp/UTCTime` 始终是真实时间，回测时间只在各 Runtime 的 `ClockState` | `DisplayLocation`/`HostLocation`：`config`、`orm/archive`、`rpc`、`tools/dataio`、`web/live/common`；`UTCStamp/UTCTime`：`banio`、`cliui`、`config`、`entry`、`opt`、`orm`、`rpc` 等 |
| 进程启动设置 | `entry/process_setup.go`：`SetupProcess` | 基础包没有 `init()` 副作用；各 main 与测试（`internal/testenv.Setup`）显式调用：`btime.Setup`（`time.Local=UTC`）、`ohlcv.RegisterTimeframes`（`calendar/ohlcv`，banexg 的 `ws` 周期）、`sysx.Setup`（`core.SysLang`） | `entry`、`scripts/mcp-smoke`、测试 |
| 静态注册表 | 策略、数据源、品种挑选器（`RegisterPairPicker`）、banexg 场所注册表（`bex`） | 启动时注册的只读表 | 各自所属包 |

`internal/archtest/globals_allowlist.txt`（`TestGlobals`，只许减少）登记全部包级可变状态，现 6 项、分布在 4 个包（均为身份计数器、性能池与类型记忆，见下表）。

守卫按结构识别“不可变”而不是登记：字面量初始化的 map 查表，若全模块非测试代码对它只有取元素（`m[k]` 作右值）、`range m`、`len(m)`、`maps.Keys/Values/All` 这些读取，且元素类型不会别名可变存储（基础类型、扁平 struct、函数；`[]基础类型` 元素只允许 range/len/索引/`slices.Clone` 等读取），就等同常量，不计数；`sync.OnceValue/OnceValues/OnceFunc` 的惰性常量（构造闭包不写包级变量）同样不计。因此只读查表、`init()` 里装配的派生索引与运行期探测都已不在白名单：`orm` 的表族索引是包初始化时一次构建的 `barFamilies`、聚合/复权规则与字段规则是 `internal/registry`（`Registry.Set` 可覆盖）、`orm.IsAggTimeframe` 取代 `AggMap`、`storage.CompactMeta(table)` 取代 `CompactTables`、`script/stratjs` 的 `RegisterTA` 注册表在首次取方法集时冻结（之后注册返回错误）、`web/base` 的指标目录是 `sync.OnceValue`、`sysx` 的 docker/语言探测是 `sync.OnceValue` 且 profile 服务用私有 mux（`sysx.ProfileHandler`）不再写 `http.DefaultServeMux`、`config` 的系统代理是 `sync.OnceValue`、场所凭证字段/按名客户端订单能力/配置写锁是 `registry.GetOrCreate` 缓存、`goods` 的 RefData 挂在各 `orm/catalog.Catalog` 上（`Catalog.Attachment`，随 Catalog 释放）、`dnum.pow10*` 与 Johansen 临界值表是字面量。已迁入所有者并随其关闭的：`biz/trader` 开单快照缓冲是各 `accountRun` 的单槽缓冲（原进程级 `sync.Pool`）、绑定事务锁是 `engine.State.LockBindTx`、`control` 审计文件锁归各 `remoteAuditWriter`、通知测试互斥归 `RemoteCommandService`、`biz/orders` 系统 info 键表改为 `switch`；`runtime` 的 live hooks、perf tracker、`Notifier`、signal pusher 及其测试替身是 `Runtime.svc`（`runtimeServices`，由各自的 `OnClose` 钩子清空）；`web/live/access` 的登录/策略限流、PoW 状态与 dummy bcrypt 哈希是 `Access` 字段；参考数据同步的“近期已同步”记忆是调用方持有的 `RefSyncMemo`；进程级邮件队列/发件人已删除（发件人属 rpc `Session`）。

## 9.1 进程根 entry.Root（W11-PROCROOT）

此前的进程唯一资源现在由显式所有者持有，没有任何隐藏的包级默认进程：`cli.NewApp()` 创建一个 `cli.App`，它拥有一个 `entry.Root` 和命令注册表；`App.ExecuteContext` 把 Root 放进 cobra 上下文（`entry.WithRoot/RootFrom`），`cmdkit` 在命令运行时取出并写入 `Common`，`Common.Process()` 把它放进 `entry.Process.Root`。`Process.Root` 为空（嵌入调用、测试）时 entry 为该次运行自建私有 Root。测试可并存多个互不影响的 Root（`entry/root_test.go`：熔断开关隔离、进程登记隔离、脚本宿主隔离、过滤宿主隔离）。

| 原包级状态 | 现所有者 |
| --- | --- |
| 熔断开关（`killMu/killOn/killState/killSubs`） | `core.KillSwitch` 实例，`Root.KillSwitch()` 创建；`runtime.Process` 经 `WithKillSwitch` 持有并注入每个 Runtime 的 `Env.Kill`；`control`、`web/approval`（`Ports.Kill()`）、`web/live/safeguard` 都读 `deps.Kill`。nil 开关永不触发（生产路径总绑定一个） |
| `safeguard.killStop/killStopMu` | `Safeguard` 字段，`StopKillSwitchPersistence` 是其方法 |
| `runtime.activeProcesses` | `runtime.ProcessSet`（`Root.NewProcess` 经 `WithProcessSet` 交给 Process）；信号处理调用 `Root.StopAndWaitProcesses()` |
| `banio.banClient/banServer/tipRetryTimes*` | 删除：进程级连接没有任何生产安装方（死代码）；`HasBanConn/GetServerData/SetServerData/GetNetLock/DelNetLock/NewBanServer` 一并删除，`orm/series/kline.go` 里依赖它的锁分支删除；连接提示限流是各 `ClientIO.dialTipMS` |
| `config.DataDir/stratDir`、`LoadOptions.Init` | 删除，目录只读环境变量（见上表） |
| `config.ruleCatalog` | 删除端口：`rule`、`rule/profile` 只依赖标准库与 yaml，已上移到 L0，`config` 直接用 `profile.Profiles()/ValidatePatches` |
| `entry.commandOwnsProcessDisplay` | `Root.ownsDisplay`（`OwnProcessDisplay`，只有 `App.RunCmd` 置位） |
| `entry.scriptShared*`、`script.sharedByDir` | `Root.scripts`（`script.SharedSet`，`Get(dir)` 同目录同 registry）与 `Root.scriptHost`；开发服务器、live、回测、MCP 工具经 `Root.Scripts()` 取得，同一 Root 内同目录共享，不同 Root 互不影响 |
| `goods.scriptFilterHost` | 挂在各 Runtime 的 `orm/catalog.Catalog` 上（`goods.AttachScriptFilterHost`，`Catalog.Attachment`），宿主由 `Process.SetScriptFilterHost` 提供 |
| `web/scriptmcp.liveEnv` | `biz.SlotOf` 槽位：`scriptmcp.BindLiveEnv/LiveEnvOf(*biz.TradingState)`，随运行时释放 |
| `cli.commandRegistryMu/extraCommands/rootCommandMu` | `cli.App` 字段（`AddGroup/AddCommand/AddCommandFactory` 为其方法；包级同名函数删除，`RunCmd/Execute/ExecuteContext/NewRootCommand` 的包级版本各自新建 App） |
| `strat.outputStateInitMu` | `TradeStrat` 仍可按值拷贝：输出状态指针用 `atomic.CompareAndSwapPointer` 发布到普通指针字段，没有锁 |

剩余 6 项逐项原因：

| 类别 | 条目 | 保留理由 |
| --- | --- | --- |
| 进程级身份/计数 | `execution/account.nextGeneration`、`factor/inputs.finStoreSeq` | 唯一性要求跨实例：不同 `AccountRegistry` 发出的 `OwnerToken` 不得相等；`FinStore.FinSourceIdentity` 在同一进程所有 FinStore 间必须互异 |
| 性能池/类型记忆 | `factor/store.hashBufPool/recordHasherPool`（`sync.Pool`）、`factor/store.typeHeaders`（`reflect.Type` → 摘要头的纯函数记忆） | 无状态复用，键空间是进程唯一的类型身份；换成实例持有会让每个 Store 重算头或增加热路径锁 |

热路径（逐 bar/逐笔成交）不经过 `Root`：Root 与 `KillSwitch` 只在构造期与 Agent/审批写入口使用，没有新增逐 bar 指针跳转。

## 10. 剩余风险

- 第 9 节所列进程级状态在同一进程的所有 Runtime 间共享；`orm` 已没有进程级默认配置、默认运行模式与默认存储：连接池、表租约、压缩状态、写入/同步锁、建库标记、sranges 内存缓存、K 线插入的进程内/文件锁表属于各自的 `storage.Storage`；SQLite 连接池与建库标记属于 `sqlitex.Registry`（每个 `ormo.OrderState` 默认私有一个，Web 服务器各持有一个），没有进程级 SQLite 池；测试替身与 fsync 钩子经 `StorageHooks` 注入，不再有可被测试替换的包级函数变量。运行模式标志与模拟时钟已不存在于进程级，两个并行回测（不同市场、钱包、保证金模式、时钟起点、数据目录）与一个 live 模式实例同进程运行，结果与单独运行完全一致（`biz.TestBacktestRuntimesAreIsolated`，`-race` 通过）。
- 生产 typed live 的主要 cron、订单/钱包循环与 Web 已接入实例生命周期；仍应对外部组件和自定义嵌入路径验证 stop/join，不能推断任意外部 goroutine 都自动归属 Runtime。
- 未配置 registry 时，Process 内 allocator 和本地 lease 只协调同一主机的 single-writer；配置 registry 后 PostgreSQL 的 sequence/unique key 才是跨进程 SID 协调边界。
- QuestDB snapshot 通过 schema、每 SID 行数和样本验证，不是逐单元格全表校验；WAL timeout、rename 中断和 backup 恢复仍需运维可见性。
- 最终多 Runtime 并发承诺仍需审查上述进程级内容和外部 owner，完成两个完整 runner 的确定性并发/取消/结果一致性验证，并持续运行全量测试和稳定 benchmark 对比。
