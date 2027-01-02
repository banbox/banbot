# 数据与存储模块（orm/ + data/）

> 描述当前源码的实现。文中以符号名定位，不使用行号。

## 定位与职责

- **orm/**：数据持久化与运行时数据模型。负责 `DataSeries` / `DataRecord` / `SeriesInfo` 等统一数据结构；QuestDB 与 TimescaleDB（PostgreSQL 协议）双后端的建表、读写、删除、覆盖范围（sranges）、K 线与复权因子；证券主表（`Instrument` 版本、别名 `SymbolAlias`、内存目录 `Catalog`）与 SID 注册表；压缩与表替换；历史覆盖计算。
- **data/**：数据接入与流转，按职责拆成编译期隔离的子包（见“data/ 数据接入与流转”）。负责数据源接口（`DataSource`，`data/source`）与注册目录；历史补齐；回测回放（`data/replay` 的 `HistProvider` + 根包 feeder）；实盘接入（`data/live` 的 `LiveProvider`、`data/spider` 的 `LiveSpider` 采集进程）；逐笔成交归档下载与缓存；订阅计划编译（`data/source`）与 Live 安装生命周期（`data/live`）；基本面同步（`data/fundamentals`）。
- **orm/derive/**：内存派生序列。将标量表达式（由共享前端 `pkg/exprlang` 解析为 AST，`derive` 只做腿/字段引用解析、标量函数目录与降级）编译为共享操作槽，按闭合 K 线对齐后计算。输出使用 `DataSeries.Values map[string]any`，每个 Runtime 独立持有滚动状态。
- **series/**：data 与策略运行时之间的契约层（订阅词汇与 data 反向调用策略状态的端口），见“series/ 契约层”。
- **cli/tool/offline/**：不经数据库与运行时的离线文件工具（Tick 转换与合成 1m、文件绩效计算），见“cli/tool/offline 离线工具”。
- 两者的边界：orm 只管“怎么存、怎么查、怎么替换表”；data 管“数据从哪来、按什么顺序喂给策略”。交易所相关逻辑全部经 banexg 接口，不在本模块内写交易所专属分支（符合 AGENTS.md 开发规约）。
- 不属于本模块：`orm/ormo`（订单与钱包的 SQLite）、`orm/ormu`（UI 任务的 SQLite）。它们位于 orm 目录下但职责独立，只依赖 SQLite 基础设施包 `orm/sqlitex`，不依赖 `orm`，见文末“orm/ormo、orm/ormu 与 orm/sqlitex”。

## 存储职责与数据模型

| 领域 | 存储与接口 |
|---|---|
| 行情表族 `bar_{crypto,stock,future,fx,bond}_{tf}`、自定义时序、证券主表（`instrument`）、日历、复权、覆盖元数据 | QuestDB 或 TimescaleDB；`storage.Storage` / `Queries` / `series.SeriesStore` |
| TS 订单、钱包与任务状态 | `orm/ormo` 的 SQLite |
| UI 任务 | `orm/ormu` 的 SQLite |
| 多策略共享执行账本 | execution 的 Store/MemoryStore/SQL ledger（见 06），不是时序表 |

- **两个时序后端等价**：QuestDB（PGWire，WAL 表）与 TimescaleDB（PostgreSQL + 可选 timescaledb 扩展）同等重要，行为、表名与列保持一致，改动必须同时覆盖两端；业务代码不得按后端写分支，差异只在 `backend*.go`（见“后端差异的归属”）。部署与配置见 bandoc `guide/database.md`，配置键见“配置项与外部依赖”。
- **统一数据模型**：`orm.DataSeries` 是唯一的运行时数据模型，`DataSeries.Values map[string]any` 是 feeder、DataHub、聚合、复权、序列化、回测与实盘回调读写任意字段、跨数据源传递的统一载体（`DataRecord.Values` 是持久行）。默认 K 线与扩展列都经它传递，没有 typed OHLCV 快速路径，也不收窄为固定 K 线字段；任何性能优化都不得移除或绕过它。运行时 map 保留具体 Go 类型、显式 NULL 与缺键；数据库只存 schema 列（int/float 规范化、json 按后端编码、缺键写固定列可能变 NULL），JSON/网络往返不等于 map 深复制。`SeriesOHLCV`/`AsKline`/`GetOHLCV`/protobuf K 线归档是固定字段兼容视图，不能代替通用字段传输。
- **字段类型**（`NewSeriesInfo(name, tf, fields)` 默认表名 `<name>_<tf>`，列 `ts/end_ms/sid`，区间 `[TimeMS, EndMS)`，要求 `EndMS > TimeMS`）：

| 逻辑类型 | TimescaleDB | QuestDB |
|---|---|---|
| float | DOUBLE PRECISION | DOUBLE |
| int | BIGINT | LONG |
| string | TEXT | STRING |
| bool | BOOLEAN | BOOLEAN |
| json | JSONB | STRING |

- **覆盖范围**：两端都用 `sranges`（QuestDB 为 `sranges_q`）按 `(sid, table, timeframe)` 记录已回答区间，`has_data` 区分有数据与确认无数据，`Missing`/`FillMissing`/`UpdateCoverage` 处理区间与空洞，不能用 min/max 推断中间连续。数据源的 `FetchHistory` 必须区分真实空结果与失败，失败不能记为确认无数据。禁用网络下载（`NetDisable`）时不向数据源发请求，也不记任何覆盖。误记的排查与修复见下。
- **误记的空区间**：`has_data = false` 使该区间不再下载；从未真正向数据源问到过的区间一旦这样记下（高周期由未取到的低周期聚合而来），回测会缺数据却不报错。`scripts/sql/detect_false_empty_ranges.sql` 是只读检查（仅 TimescaleDB；QuestDB 的 `sranges_q` 没有现成脚本），列出 bar 表中长于一天的空区间并给出判断：`genuine`（上市前、退市后，保留）；`false`（同一品种在区间内另一周期有 bar）；`suspect`（已上市、同场所同类品种在该区间有 bar）；`unknown`（没有任何记录能说明：可能是场所停机、整个场所从未取到，或上市时间未知）。判断只是线索，最终依据是重新请求数据源：删除一条 `has_data = false` 记录只会让下次下载再问一次，真实为空的区间会被原样记回。修复步骤：1) 停掉写这个库的进程（机器人、回填、网页下载）；2) 备份，如 `pg_dump -t sranges`；3) 按检查结果逐条删除选定行：`DELETE FROM sranges WHERE sid = … AND tbl = … AND timeframe = … AND start_ms = … AND NOT has_data;`（`false`、`suspect` 可直接删，`unknown` 在确认不是停机后删）；4) 重启进程（覆盖范围有进程内缓存），重新下载这些区间；5) 再跑一次检查，仍为空的区间即数据源确实没有。
- **PIT**：库里的最新值不能证明严格 PIT；因子的严格历史需要事件/可见/接收时间、修订与版本证据，`static-approximation` 须显式声明（见 07）。
- **QuestDB WAL 规则**：WAL 表是写后读异步模型，成功的 INSERT/CREATE TABLE AS 不代表随后读到。依赖写入结果的逻辑先等待预期的行、时间戳、范围或记录数可见；不凭一次空读做回退或破坏性操作；DROP/RENAME 前先验证替换表等于预期快照；可见性等待超时保留恢复标记。TimescaleDB 的写入在事务提交后立即可读，这些等待在该后端为空操作。完整规则、各写入路径的落实与回归测试见“9. QuestDB 写后读、表替换与恢复标记”。
- **迁移与回退**：两端数据文件与物理 schema 不能互换，换后端须先备份，再导出、核对字段/时间/NULL/覆盖范围、转换、导入并确认新快照后切换；protobuf K 线归档（`orm/archive`）覆盖全部受支持的 K 线列并可在两个后端之间互导，独立时序表不在其中。升级中的破坏性步骤有闸门与回退脚本，见“配置项与外部依赖”的 `migrate`、“只读存储与回退”。

## 目录/文件地图

### orm/ 包结构

`orm` 由根包与按领域分层的子包组成。**根包只放运行时模型与纯逻辑**（`DataSeries`/`DataRecord`/`SeriesInfo`、`Instrument`、`Subscription`、`BarFamily`、`FactorLine`/`AdjPoint`、`RollRule`、聚合规则注册表、`SymbolSource` 等小接口），不 import 任何子包。实现自底向上堆叠，只允许后者 import 前者：

`orm` < `orm/storage` < `orm/calendarstore` < `orm/catalog` < `orm/roll` < `orm/adjust` < `orm/series` < `orm/download` < `orm/refdata` < `orm/fin` < `orm/archive` < `orm/schemas`

这个顺序就是 `internal/archtest/orm_pkgs_test.go` 的 `ormLayers`，由 `TestOrmPackageDirection` 守卫；同一测试还禁止 `orm/qdbx` 与 `orm/sqlitex` import 堆叠内的任何包。`orm/qdbx`、`orm/sqlitex`、`orm/ormo`、`orm/ormu` 不在堆叠内；`orm/readmodel`、`orm/derive` 与测试支撑包不在 `ormLayers` 中，它们的依赖见下表。

| 包 | 职责 |
|---|---|
| `orm` | 模型与纯逻辑（见“orm（根包）”） |
| `orm/storage` | `Storage`、`Queries` 句柄、`Backend`（方言拼写、版本化表、批量写入、锁、迁移、压缩 worker、ILP）、`KlineRuntimeOptions`；不含任何领域类型，领域状态经 `storage.Attached[T](s)` 挂在 `Storage` 上 |
| `orm/calendarstore` | 交易日历表读写与 `CalendarStore` |
| `orm/catalog` | `Catalog`/`SIDAllocator`、证券主表与别名读写和同步、市场绑定、品种新增与恢复标记、规则历史、`CatalogOps` 后端 |
| `orm/roll` | 换月规则引擎（`DeriveRolls`，纯计算） |
| `orm/adjust` | 因子表与公司行为表读写、`GetFactorLine` |
| `orm/series` | `SeriesStore`/`SeriesRepo`、K 线读写与聚合、sranges 覆盖、holes、表族补齐、`SeriesBackend`（K 线/序列后端） |
| `orm/download` | 历史 K 线下载与补数、自动补数读取（`AutoFetchSeries`）、公司行为与换月同步、上市日探测与 `EnsureCurSymbolsWithRuntimeConfig*`/`EnsureCurSymbolsSkippingUnavailable` |
| `orm/refdata` | 分组成员、参考序列与汇率、债券/期权数据 |
| `orm/fin` | 基本面表与时点模型 |
| `orm/archive` | protobuf 导入导出与 sranges/K 线校验 |
| `orm/schemas` | 参考表建表步骤清单 `RefSteps()`（`fin.SchemaStep()`、`refdata.SchemaStep()`、`catalog.NameSchemaStep()`）；组合根（`entry`）把它传给 `Storage.EnsureSchema(ctx, dbCfg, steps)`，传 nil 直接报错（无 `init` 注册，漏传不会静默少表；不需要参考表的进程显式传 `storage.NoRefSchema()`） |
| `orm/qdbx` | QuestDB 协调与恢复工具：可见性等待、快照/指纹校验、经校验的表替换与恢复意图、跨进程表租约；不 import 任何 banbot 包（见“orm/qdbx”与 §9） |
| `orm/readmodel` | 只读目录/覆盖读模型（品种搜索与详情、K 线读取与缺口、sranges 覆盖、交易日历、参考数据、稳定表/列契约、SID 映射导出与校验、直连只读 `Connect`）。orm 内只 import `orm`、`storage`、`calendarstore`、`catalog`、`adjust`、`series`、`refdata`、`fin`，不构造 `Catalog`，无 `RuntimeDeps`（见 §15）；`orm/readmodel/readmodeltest` 是它的测试播种支撑包（`Seed`、`SeedBars`、`SeedTemplateCalendar`） |
| `orm/derive` | 内存派生序列：表达式编译（`compile.go`、`opcode.go`）、求值（`eval.go`）、滚动窗口（`rolling.go`）、多腿对齐（`align.go`）；只 import `orm`、`pkg/exprlang`、`pkg/stats`（见“派生 K 线表达式”） |
| `orm/ormtest`、`orm/storage/storagetest`、`orm/catalog/catalogtest`、`orm/adjust/adjusttest`、`orm/series/seriestest` | 只供测试 import 的测试支撑包（见下） |

**句柄与领域 Store**：`storage.Queries` 不挂领域方法，它只是数据库句柄（`DB`/`Store`/`SymbolSrc`/`Options`/`Exchange`）。每个领域包在 `store.go` 定义 `Store`（`struct{ *storage.Queries }`）与构造 `On(q)`，领域方法挂在 `Store` 上，例如 `series.On(q).Read(ctx, req)`、`catalog.On(q).AddInstruments(...)`、`adjust.On(q).GetFactorLine(...)`、`fin.On(q).LoadFinTimelines(...)`；`On` 只包一层指针，无分配。类型归属的原则：被大量外部代码引用的模型类型在根包，实现及其 `Store` 在子包。下文写作 `Store.X` 的方法均指所在领域包的 `Store`。

**测试支撑包**：共享的测试替身与夹具不在生产包内：
- `orm/ormtest`：只依赖根包与 `qdbx`（内存数据库替身 `MemInstrumentDB`、K 线/元数据 fake、日历与品种夹具、`ScriptedPoll` 等），各包的内部测试也能 import。
- `orm/storage/storagetest`：`TestStorage`/`TestQueries`、`RealDBOpen`、`HCEnv`、脚本化可见等待 `WithVisibilityPoll`/`CompactWaitScript`。
- `orm/catalog/catalogtest`、`orm/adjust/adjusttest`（`AdjFakeDB`/`AdjTestEnv`）。
- `orm/series/seriestest`：`MemRepo`（内存 `series.SeriesRepo`/`SeriesRangeRepo`），供只需要“存取序列与覆盖”而不测数据库后端的测试。

支撑包只被测试 import（`internal/archtest.TestTestSupportOnlyImportedByTests`），不进生产二进制；全局变量守卫（`TestGlobals`）、XC-7（`TestXC7`）与引擎分支守卫（`TestEngineBranchesLiveInBackends`）把它们当作测试代码跳过。包的内部测试（`package X`）不能 import 自己的 `<pkg>test` 支撑包（循环）：需要未导出状态的夹具放在该包的 `fixtures_test.go`/`export_test.go`，其余测试写成外部测试包 `package X_test`。

**ctx 约定**：orm 各包不自建根 ctx。`series.Store`/`download`/`catalog`/`ormo`/`ormu` 的公开方法以 ctx 为第一个参数（含 `QueryOHLCV*`、`GetSeries*`、`InsertKLines*`、`UpdateKHoles`、`DelKLines`、`FindSRanges`、`LoadVenue`、`EnsureInstruments`、`EnsureCurSymbols*`、`EnsureListDates*`、`GetAdjs`/`DelKData`、`GetOrders`、`refdata.NewFXRates` 等），调用者传入自己的 ctx（`StratJob.jobContext()`、`Env.Context()`）。`Storage.LockCompactTableRead(ctx, table)` 与 `SeriesBackend.SRangeLock(ctx, q)` 返回 `(unlock, error)`；`download` 的下载 ctx 来自 `KlineRuntimeOptions.DownloadContext`（`NewKlineRuntimeOptions` 绑定运行时 `core.State.Context()`）；`archive.KDataTransferDeps.Context` 必填（入口 `ExportKDataWithDeps`/`ImportDataWithDeps` 缺失即报错）。例外逐条登记在 `internal/archtest/xc7_ctxbg_allowlist.txt`（`TestXC7` 守卫），本模块有两类：
- 没有可用 ctx 的兜底：`orm/calendars.go` 的惰性日历加载（同步访问器热路径）、`orm/download/kdata.go` 的 `downloadContext`（选项未绑定运行时 core 时）。
- 调用方取消后仍须完成的收尾，用 `context.WithoutCancel`：订单落库（`orm/ormo/order_persist.go`，先落库后下单）、表替换恢复（`orm/qdbx/swap.go`，`recoveryTimeout` 5 秒）、补齐缺口标记（`orm/series/bar_enrich_gap.go`）、插入任务标记清理（`orm/series/kline.go`）、K 线写事务的回滚清理（`orm/series/ohlcv_series.go`）、下载中已发起的写入（`orm/download/kdata.go` 的 `writeCtx`）、ILP 发送器关闭（`orm/storage/ilp.go`）、advisory 建库锁释放（`orm/storage/schema_lock.go`）。

**长函数按“计划（纯函数，表驱动测试）→ 执行（IO）”拆分**：

| 入口 | 计划 / 执行步骤 |
|---|---|
| `downOHLCV2DBRangeWithOptions`（orm/download/kdata.go） | `planDownloadJobs`、`openDownloadRun`、`claimInsertJob`、`publishDownloaded`（经 `downloadWriteOps`）；任一步失败都保留插入任务标记。覆盖记录只按实际收到的 bar 写（`planDownloadCoverage`）：每个抓取区间记首根到末根，区间内非安静缺口（`series.IsQuietGap`：周期小于 `MaxQuietGapMSecs` 且按日历应有的缺失交易时长不超过它；午休、夜间、周末、假日不计）在聚合完大周期后改记为无数据，前面步骤失败时同样改记。归档（`fetchArchiveBars`）整窗无 bar 时改走 API；归档首尾及中间的任何缺失 bar（不论长短）都向 API 补请求（仅全天候日历，每个缺口至少一次请求），归档本身不能证明安静；补请求失败只告警、照常发布归档数据，失败的剩余区间记为无数据，不享受安静缺口宽容。场所本身没有数据的区间与从未抓取一样，每次覆盖到它的下载都会重新请求；已记为无数据（`has_data=false`）的区间请求失败（如场所拒绝已退市品种）只告警，发布已取到的部分、该区间保持未覆盖、下载成功。失败请求的剩余部分只要含有未记为无数据的应有 bar（从未抓取），或任务上下文已取消，仍返回错误。聚合（`UpdateBigHyperWritten`）只重建本次实际写入了源 bar 的桶：每个抓取区间从首根到末根写入 bar 所在的桶；区间从桶中间开始且该桶未含在内时，仅当目标周期没有已存 bar 才补建（先等目标表 WAL 应用完毕再判断，超时报错、不写入）。其余桶的 bar 与覆盖记录不动，场所直接下发的粗周期 bar 因此保留；但只要本次写入了某桶的源 bar，该桶仍由源周期重建并覆盖原值。等待其他进程的插入任务为 `awaitPeer` |
| `SyncVenue`、`syncMarketVenue`、`completeVenueMaster`（orm/catalog） | `planVenueWants`/`planVenueFacts`；`planVenueSync`（快照/非实时/实时三种计划与市场过滤，无存储走 `syncMarketVenueMemory`）；`planVenueCompletion` 读目录内存视图得出 `adds`/`fills`/`aliases`，`executeVenueCompletion` 写入 |
| QuestDB 的 `AddInstruments`/`addSymbolsQuestDBWithRegistry` | `settlePendingInstrumentRows` → `allocateInstrumentRows` → `insertInstrumentRows` → `confirmInstrumentRows`，可见性超时保留恢复标记 |
| `reconcilePendingExSymbolMarkersLocked` | `planMarkerReservations`/`awaitMarkerRows`/`retireMarker` |
| `qdbx.Swapper.Reconcile` | `classifySwapState` 判定状态，逐一先校验再 DROP/RENAME（见 §9） |
| `delBarTableSidsQuest`、`UpdateKHoles`（orm/series/kline.go） | `planBarDelete`（源表在扫描后变化则不做 CREATE/RENAME/DROP）；`planBarGaps` |
| `updateSRangesQuest`/`updateSRangesWithHolesQuest`、`UpdateSRangesPg` | `planSRangesUpdate`/`planSRangesWithHoles` + 共享的 `applySRangeSpans`；两个后端共用同一份更新计划，`UpdateSRangesPg` 只负责读行与落库 |
| 订单落库（orm/ormo/order_persist.go） | `InOutOrder.planOrderRows` 按脏标记列出 add/update 行的写入顺序，`writeOrderRows` 执行，`orderPersistMark` 在事务失败时恢复 id 与脏标记 |

同样按步骤拆分的还有 `EnsureListDatesWithStateAndOptions`、`waitForQuestSeriesVisible`、`runPgMigrationsLocked`。

**共享实现**（同一逻辑只有一份）：`reconcileSIDMaps`（SID 预留一致性检查，`reserveSIDBatchState` 与缓存预留共用）、`rewriteMarkerWithoutRows`（恢复标记与共享 SID 预留标记的“只删已验证行、冲突/缺失不改文件、删空才删文件”）、`seriesBucketer`（`ResampleSeriesRecords` 与带来源行的重采样共用）、`scanRecordFields`（两张序列表的行扫描）、`writeFetchedRecords`（`SyncSwapRates` 等“每品种一行”的抓取写入）、`scanUnfinishBar`（`kline_un`/`kline_un_q` 未完成 bar 行）、`qdbx` 的 `columnLayout` 表、`ormu.scanTask`；覆盖区间的排序合并与按品种投影在 `config.MergeCoverageRanges`/`HistoricalCoverageConfig.ForSymbol`，`orm/series` 与 `data.RuntimeDeps.Coverage` 共用。

**错误模型**：数据库失败的类型化表示是根包 `orm.DBError{Kind, Code, Op, Retry, Err}`（`orm/dberror.go`）。`Kind`（`orm.ErrBackend`/`ErrNotFound`/`ErrConflict`/`ErrNotVisible`/`ErrSchema`/`ErrCanceled`/`ErrReadOnly`/`ErrMigrationRequired`）同时是 `errors.Is` 的哨兵：`errors.Is(err, orm.ErrNotVisible)`；`Code` 是面向用户的 `core.ErrDb*`/`ErrTimeout`，`DBError.Error()` 等于被包装错误的文本，所以展示给用户的消息不变。公开 API 返回 `*errs.Error`（链上带 `*DBError`，`errors.As` 取得）。驱动错误到 Kind 的映射在 Backend 层：`Dialect.ClassifyError`（`orm/storage/backend_errors.go`：`PgBackend` 按 SQLSTATE：23505/42P07/42701→Conflict，42P01/42703/3D000→Schema，57014→Canceled；`QuestBackend` 按消息：duplicate column/already exists→Conflict，table does not exist/invalid column→Schema；共有 `context` 取消→Canceled、`pgx.ErrNoRows`→NotFound），`storage.NewDbErr(code, err)` 包装并保持瞬时连接错误为 `ErrDbConnFail` + `Retry`；调用方用 `storage.IsNotFound/IsNotVisible/IsConflict`、`orm.IsRetryable`，不比较 `pgx.ErrNoRows`、错误码或消息文本。写后读可见性超时一律用 `orm.NotVisibleErr`（`ErrDbReadFail`）/`orm.NotVisibleTimeoutErr`（`ErrTimeout`）构造，`recoverPendingInsQuest` 以 `storage.IsNotVisible` 判断“保留恢复标记”。

#### orm（根包）

模型与纯逻辑：

| 文件 | 作用 |
|---|---|
| series.go | `SeriesInfo` / `SeriesBinding` / `SeriesField` / `DataRecord` / `DataSeries`；字段类型推断、OHLCV 视图、通用重采样（`ResampleDataSeriesWithSymbolState`） |
| series_decode.go | K 线页解码（`NewRawDecoder`）：首列为二进制 bigint 时间、其余列均为 float8/int8/float4/int4/int2/bool（二进制）或 text/varchar 时，直接从线路字节解码，数值与字符串按类型以块分配装箱（动态类型与 NULL 语义同 pgx Scan 到 `any`：float64/int64/float32/int32/int16/bool/string/nil），含其他类型的结果集回退 Scan；`series.MapToSeriesFieldsWithContext`（`orm/series/ohlcv_series.go`）每页共用同一列名切片、每行 map 按精确容量创建；PostgreSQL 连接使用 256 KiB 读缓冲（`orm/storage/base.go` 的 `useLargeReadBuffer`） |
| series_range.go | 覆盖区间的 holes 计算与 coverage 更新 |
| series_budget.go | 解码后单页字节预算（不是进程内存限制）：`DataSeriesBytes` 对 `Values` 中标量/nil/string 值用 type switch 直接累加，仅遇到 slice/map/指针等才回退反射（环检测 map 惰性创建），结果与反射估算一致 |
| bar_family.go | 行情表族注册表（唯一的表族差异来源，全部是数据）：每族的列、聚合规则、复权类别、`banexg.Kline` 来源成员、入库来源标签（`Feed`/`DayEnd`）、`ZeroFill`、各周期分区；asset/kind → 表族映射；`Instrument.BarFamily()/BarTable(tf)`、`BarFamily.KlineValues/Kline/ResolveFields/SeriesInfo`、`ParseBarTable`、`BarTables(tf)`、`StoredBarTables()` |
| adjust.go / adj_factor_store.go / base.go | 因子线运行时模型：`FactorLine`/`AdjPoint`、`Segments`、`Adjust`、`AdjEvent`；按目录的因子线缓存 `FactorCache`（`Lookup`/`Reset`/`NoteWrite`）；旧 K 线接口的 `AdjInfo.Apply` |
| corp_action.go / corp_action_store.go | 公司行为模型 `CorpAction`/`CorpActionKey`（`Key`/`SameFacts`/`Validate`）；表 `corp_action(_q)` 的读写在 `orm/adjust/corp_action_store.go` |
| types.go / models.go | `KlineAgg`、`AdjInfo`、`InfoKline`、`SeriesOHLCV`、`AdjFactor`、`InsKline`、`SRange`、`SeriesRangeSummary`、`KlineUn` 等结构 |
| instrument.go / instrument_complete.go | 证券主表的行类型 `Instrument`（及 `InsRules`/`InsFees`、`SymbolAlias`）、`NewInstrument`（由 `banexg.Market` 构建）、`Spec()`（还原 `rule.Spec`）、列清单 `InstrumentColumns` 与行编解码；`Instrument.Factless()`/`MissingFacts()`（只有身份、缺规则事实的行） |
| subscription.go | `orm.Subscription` 规范化、`StreamKey`、warmup 起点 |
| series_store.go / series_repo.go | 持久行与运行时事件互转 `RecordToSeries`/`RecordsToSeries`/`SeriesToRecord`；`RowScanner`、`NormalizedSeriesBinding` |
| ohlcv_series.go / kline.go | K 线重采样与合并核心（`resampleOHLCVSeries`、`OHLCVBucketStep`、`mergeOHLCVCore`、`mergeBarField`、`mergeOHLCVExtraFields`、`keepOHLCVBucket`）、存储周期 `IsStoredKlineTimeframe`/`StoredKlineTimeframes`、`ValidateOHLCVSeries`；聚合周期表 `KlineAgg`（`NewKlineAgg`、`AggSource`、`sessionAggFrom`）、`GetSubTf`/`IsAggTimeframe` |
| exsymbol.go | 聚合规则注册表（`RegisterFieldAggRule`、`RegisterAggRule`、内置 first/last/min/max/sum/avg/mid）、`Instrument.AggRule`/`AggRuleMap`/`SetAggRules`、`ToShort()`、`GetValidStart` |
| kline_holes.go / srange.go | 按日历的缺口计算 `BarHoles`/`ExpectedHoles`/`MissingBars`/`ClosedRanges`；毫秒区间 `MSRange` 与 `MergeMSRanges`/`SubtractMSRanges` |
| calendars.go | 运行时日历服务 `Calendars`/`CalRef`/`CalendarNeed`、`Instrument.Calendar()`/`CalendarUnresolved()`（见“运行时日历服务”） |
| roll_rule.go / roll_derive.go | 换月规则 `RollRule`（`ParseRollKind`、`Normalized`、`RollInsLess`）与推导输入行 `RollBar` |
| bar_enrich.go | 表族的补齐类别：`BarEnrichLimit`/`BarEnrichSettle`、`BarFamily.NeedsEnrich()/EnrichKinds()/EnrichFields(kind)/LimitBandFields()` |
| dberror.go / db.go | 类型化数据库错误 `DBError`/`ErrKind` 与构造函数（见“错误模型”）；`SymbolSource` 接口 |
| kdata.go / verify.go / calendar_store.go | 小工具：`ScaleKline`、`KlineDownloadDisabledError`；`SrangeSidsPredicates`、`VerifyTablePrefix`；`StrOrEmpty` |

#### orm/storage

存储核心，不含领域类型：

| 文件 | 作用 |
|---|---|
| kline_runtime.go | K 线运行时选项（回测/实盘/下载开关、时钟、StrictReplay）。下载的时间上界取 `DownloadNow`：回测时钟停在回放时刻，待回放的 K 线仍可从场所下载，故回测中取墙钟；读取仍按运行时钟。下载只把场所已能提供的部分（截至最后一根已收盘 bar）记为已覆盖 |
| kline_insert_lock*.go | K 线插入的文件锁（各平台实现分文件）（租约根在 `Storage.ProcessLockRoot()` 下）与等待完成 |
| bar_schema.go | 由表族数据生成两端 DDL（`questBarTableDDL`、`pgBarTableDDL`、`pgBarHypertableSQL`），启动时建表（`ensureQuestBarTables`、`ensurePgBarTables`），`kline_*` → `bar_crypto_*` 迁移钩子（QuestDB version 8、PostgreSQL version 13） |
| migration_steps.go | 迁移脚本的统一步骤模型：脚本解析成版本（`migrationVersion`），版本拆成单元（`migrationUnit`：一条 SQL 或该版本的 Go 钩子）；`Describe()` 给出静态分类（`StepInfo`：种类、表、是否破坏性）。两端执行器（PG `applyPgMigration`、QuestDB `applyQuestDBMigrations`）与计划都遍历同一份单元列表，计划因此与执行不会漂移。`splitPgStatements` 按 `$$`、引号与注释切分 PG 脚本；`legacyBarPairs` 是两端 `kline_*` → `bar_crypto_*` 钩子与计划共用的表名对 |
| migration_plan.go | `Storage.PlanMigrations`：只读地列出 `EnsureSchema` 将执行的步骤（`MigrationPlan{schema_version, backend, current/target_version, pending_versions, steps, requires_migrate}`，`MigrationStep` 含 kind/tables/destructive/statement/affected_rows/requires_migrate），不执行、不写入；对破坏性步骤按 `tableProbe` 读行数（PG：`count(*)`；QuestDB：先等 WAL 应用完毕再数，超时或失败得到未知行数，按“有数据”处理）。钩子展开为实际存在的表的 RENAME/DROP 与 sranges 改写。`requireMigrateOptIn` 是 `EnsureSchema` 的破坏性步骤闸门 |
| readonly.go | `ReadOnly()` 存储选项、`Storage.ReadOnly()`、`IsReadOnlySQL`（读语句判定，宁拒勿放）与 `SubQueries` 的写保护；`guard` 把只读存储的所有句柄（`NewQueries`/`WithTx`/`Conn`）包成带守卫的 `SubQueries` |
| refseries_schema.go | 参考表建表步骤 `RefSchemaStep{Name, Quest, Pg}`：各组表以幂等 ensure 步骤在两端每次建库时执行（迁移与行情表之后），步骤由调用方经 `EnsureSchema` 传入 |
| db.go | `Queries` 句柄（`DB`/`Store`/`SymbolSrc`/`Options`/`Exchange`）、`DBTX` 抽象、`WithTx`/`WithKlineRuntimeOptions`/`WithExchange` 绑定；不含领域方法，各领域方法在对应包的 `Store` 上 |
| base.go | 连接池构造（`pgConnPoolForConfig`；目标库不存在时错误信息给出库名与创建命令）、后端识别、QuestDB/PG 迁移入口（`RunQdbMigrations`/`runPgMigrations`）、分区修复、`SubQueries`；市场加载 `LoadMarkets`（`MarketLoad` 显式传入配置/数据目录/Core）在 `orm/catalog/base.go` |
| storage.go / storage_identity.go | `Storage`：唯一的存储入口（`OpenStorage(ctx, dbCfg, dataDir, opts...)` 持有连接池，`NewStorage` 借用连接池），并拥有进程级协调状态：表租约（`qdbx.TableLocks`）、压缩状态与 worker、`versionedWrite`（所有 `VersionedTable` 的按范围写锁）、建库完成标记、`qdbx.Visibility`、`qdbx.Swapper`；领域自己的运行时状态（sranges 缓存、插入锁表、复权写入锁、成员同步锁、各同步“最近尝试”表）与测试钩子由各领域包经 `storage.Attached[T](s)` 挂在 Storage 上，Storage 不引用它们的类型；通用调参与钩子（迁移、恢复标记 fsync、表替换意图）在 `StorageOptions`/`StorageHooks`。`Queries` 一律由 Storage 创建（`Storage.Conn`/`NewQueries`），`Queries.Store` 恒非空；identity 规范化 |
| backend.go / backend_pg.go / backend_quest.go / backend_errors.go | `Backend` 方言接口（`Dialect` 拼写片段 + 表 DDL、当前版本读取 `SelectCurrent`、版本追加 `AppendVersions`、读锁 `ReadLock`、写前等待 `BeginWrite`、写后可见 `AwaitVersion`、批量写入 `BulkInsert`），由 `Storage.Backend()` 一次解析；驱动错误分类 `ClassifyError` 与 `NewDbErr`/`IsNotFound`/`IsNotVisible`/`IsConflict`（见“错误模型”）；`PgBackend`（普通表、事务 upsert、COPY、`DISTINCT ON`；`BeginWrite`/`AwaitVersion`/`ReadLock` 为空操作）与 `QuestBackend`（只追加 WAL 表、`LATEST BY`、布尔字面量、经 `qdbx.Visibility` 的可见性等待、ILP） |
| table_spec.go | `TableSpec`/`ColSpec`：单一声明生成两端 DDL（QuestDB：`ts` + 列 + `is_deleted`、`PARTITION BY`、`DEDUP UPSERT KEYS(键列, ts)`；PG：`NOT NULL`、零值默认、主键、索引）。membership、membership_sync、corp_action、calendar_day/cov、symbol_alias 的 DDL 由它生成（各包的 `table_spec_test.go` 校验与迁移脚本等价） |
| versioned_table.go | `VersionedTable[K,R]`：版本化元数据表（corp_action、membership、membership_sync、calendar_day/cov）的通用实现：`Current`（当前版本读取，可含墓碑）、`Write`（按范围加锁 → `BeginWrite` 等待 WAL 应用 → 读当前行 → 计划 → 写入 → 等最后一个版本可见）、`WriteVersions`/`Save`（无计划写入）、`MarkCompact`。可见性超时返回可重试的 `ErrDbReadFail`，版本保持已写入 |
| bulk_insert.go / ilp.go | 批量写入：`RowSource`（`Next/Fill/Err`，复用行缓冲，不物化 `[]any`）与 `BulkInsert`。PG 走 `CopyFrom`；QuestDB 优先走 ILP（官方 `go-questdb-client` HTTP 发送器，`database.ilp_addr`，默认取 url 主机 + 9000；`BarFamily` 声明列类型，数值按列类型转换，NULL 省略列，每 5 万行一次请求），遇到 ILP 无法表示的值，或请求失败且 `Idempotent`（K 线表按 `(sid, ts)` 去重）时回落为参数化多行 INSERT（占位符串按 `(列数, 行数)` 缓存于 `Storage`）。ILP 失败后 30 秒内跳过 ILP。写入异步，依赖读取前由调用方经 qdbx 等待可见 |
| metadata_migration.go / metadata_version.go | QuestDB 增量迁移；微秒级元数据版本预留（进程锁 + highwater 文件） |
| questdb_bool.go | QuestDB 连接的布尔参数编码（`questBoolCodec`，由连接池 `AfterConnect` 安装） |
| questdb.go | 启动本机**已安装**的 QuestDB（`startLocalQuestDB`，只在数据库主机为回环地址时由 `pgConnPoolForConfig` 调用）、端口等待、server.conf、`BackendMissingError`（`core.ErrStorageBackendMissing`）。不下载、不安装 |
| questdb_install.go | 唯一的安装入口 `InstallQuestDB(ctx, InstallOptions{NetOff, Client, URL, Dir})`：已装则 `existing`；`NetOff` 在任何请求前返回 `errs.CodeNetDisable`；macOS 有 Homebrew 时 `brew install questdb`，否则下载发布包解压（`/opt/questdb` 或 `~/.local/share/questdb`）。只由 `bot tool install-questdb` 调用，`OpenStorage` 不可达 |
| backend_report.go | `InspectBackend(dbCfg, dataDir)`：不登录数据库、不下载，静态判定后端（`db_type`/端口/假定；无 `database.url` 时为本机默认后端，`source: local_default`，警告 `storage_local_default_missing`）、是否本机、本机 QuestDB 是否已安装/在监听、`NeedsInstall`，并给出 `db_type_ambiguous`（未设 `db_type` 且端口非 8812/5432）/`storage_backend_missing` 警告；`tool validate-config --for live|backtest` 的 `storage` 字段与警告来源 |
| quest_rewrite.go | 把 `qdbx.Swapper` 接到 `*Queries`：重写快照校验、`replaceVerifiedQuestTable`、`SwapError` 到 `ErrDb*` 的映射 |
| compact.go | 压缩 worker（`Storage.StartCompactWorker/StopCompactWorker`）、LATEST BY 去重重写、CTAS 与经 `qdbx.Swapper` 的替换；压缩状态属于 `Storage` |
| lock_root.go | `CompactProcessLockRootForIdentity`：identity 到租约目录的映射 |
| read_context.go | `Queries.WithReadContext(ctx)`：读查询随调用方 ctx 取消 |
| pg_compression.go | TimescaleDB 压缩策略同步（无扩展时 no-op）；设置已是最新时只读，`banbot_now_ms()` 定义未变不重建 |
| schema_lock.go | 建库的跨进程互斥：PostgreSQL 会话级 advisory lock（`withPgSchemaLock`），QuestDB 建库文件租约（`lockQuestSchemaSetup`）与版本标记可见性等待（`Storage.waitQuestSchemaVersionVisible`） |
| kline_visibility.go / corp_action_store.go | 可见性等待的句柄封装：`Queries.WaitRead`/`WaitSeries`/`WaitGrace`（对应 `Visibility` 的三个窗口）、`WaitForQuestTimestampVisible`、`WaitForQuestWalApplied`（查 `wal_tables()`，挂起或超时即报错）；`inPgTx` |
| exsymbol_recovery.go | 恢复标记文件的落盘原语：`RecoverySync`（文件与目录 fsync，可由 `StorageHooks` 替换）、`WriteAndSyncExSymbolRecoveryFile`、`EnsureExSymbolRecoveryDir` |
| instrument_store.go / pg_srange.go / series_repo.go | QuestDB 表名常量 `InstrumentTableQ`/`AliasTableQ`/`NameTableQ`；SQL 拼接小工具 `BuildIntList`、`DeduplicateInt64`、`Itoa`、`QuoteIdent` |
| venue_options.go | `venues.<id>` 选项读取辅助；orm 没有包级默认配置或默认运行模式，配置与运行模式只经显式参数（`config.Snapshot`、`core.State`、`KlineRuntimeOptions`）传入 |
| backend_meta*.go | 通用 `MetaOps`（版本表写周期/删除、`FinAsOfSQL`、时间与 JSON 拼写、`WriteCycle`/`AwaitApplied` 等）及 PG/QuestDB 实现；实例主表/别名/rule_history 的 `CatalogOps` 在 `orm/catalog/backend_catalog*.go`，K 线/sranges/series 的 `SeriesDialect`/`KlineOps`/`SRangeOps`/`SeriesOps` 在 `orm/series/backend_kline*.go`（各自的 `pgCatalog`/`questCatalog`、`pgSeries`/`questSeries` 类型内嵌 `*storage.PgBackend`/`*storage.QuestBackend`，`catalogBackendOf`/`SeriesBackendOf` 按类型解析）；`orm/backend_branch_test.go` 守卫整棵 orm 子树的引擎分支只在 `backend*.go`/`storage/storage.go` |

#### orm/calendarstore

| 文件 | 作用 |
|---|---|
| calendar_store.go / store.go | 交易日历持久化：`calendar_day(_q)`/`calendar_cov(_q)` 两张表的读写（`Store.SaveCalendar`/`GetCalendarDays`/`GetCalendarCoverage`/`ListCalendarCoverage`/`LoadCalendar`），以及按 `Storage` 取连接的 `CalendarStore`；见“交易日历存储” |

#### orm/catalog

证券主表、品种目录与 SID：

| 文件 | 作用 |
|---|---|
| sid_registry.go | PG 侧 SID 权威注册表（QuestDB 无序列与唯一约束，故需要它） |
| exsymbol.go | 品种加载：`LoadVenue`/`LoadAll`（`CatalogQueries`）、`Catalog.EnsureInstruments`（新增）、`Catalog.ParseShort` |
| catalog_lookup.go / opt_chain.go | 按市场查找 `Catalog.Lookup`/`FindMarkets`/`SplitPairName`；期权链 `OptionChain`/`UnderlyingOf` |
| roll_rule.go / calendars.go | 连续合约规则与合约关系 `RollRuleOf`/`ContractsOf`/`ContinuousOf`；目录上的日历访问 `Catalog.Calendar*` |
| rule_history.go / rule_import.go / rule_provider.go | 规则历史策略 `RuleHistoryPolicy`、规则事实导入 `RuleFacts`/`RuleVersionSpec`、场所规则来源 `RuleVersionSpecsFromMarkets` |
| pg_queries.go | PG 侧品种新增（`addSymbolsPg`、`pgAddInstrumentSQL`） |
| base.go | 市场加载 `LoadMarkets`（`MarketLoad`/`MarketLoadOf`） |
| pub_meta_queries.go | QuestDB 的 ins_kline_q 读写；`AddInstruments`（两端的品种新增，含插入锁、SID 分配、恢复标记）、`SetListMS`、`SetAggRules` |
| instrument_store.go | 证券主表与别名表的读写：`ListInstruments`/`ListScopes`/`ListInstrumentsAt`/`GetInstrumentAt`/`ListInstrumentVersions`、`SaveInstrument`/`DelInstrument`、`ListAliases`/`SaveAliases`/`DelAliases`，QuestDB 可见性等待 |
| instrument_sync.go | `Catalog.SyncVenue`（按场所市场表增量同步主表）、`Catalog.Register`（登记自定义/抽象品种）、运行时登记 `EnsureVenueInstruments` |
| instrument_name.go / instrument_name_sync.go | 品种显示名侧表 `instrument_name(_q)` 的 `NameSpec`、读写与同步（见 §15） |
| instrument_carry.go | `CompleteCarriedCurrencies`：为从旧目录带入、尚无币种的行按代码补 base/quote/settle（`tool db-migrate --apply` 调用） |
| instrument_complete.go | `Catalog.completeVenueMaster`（任何运行模式下补齐主表缺失的品种与无事实的品种）、`Instrument.factless`、`symbolCurrencies`（由代码推导币种） |
| catalog_markets.go | 市场绑定与路由：`Catalog.BindMarkets`/`Markets`、`MarketOf`/`MarketOfSID`/`MarketOfSymbol`/`MarketFor`/`MarketForSymbol`、`InMarket`、`ListMarket`/`MarketSymbols`、`ResolveIn`、`DataExchange`/`TradeExchange`/`PaperExchange`/`SymbolExchange`/`SymbolPaperExchange`；配置品种名解析 `MarketSymbol`/`ResolveMarketSymbols`/`FindMarket`/`ResolveConfigSymbols`；启动同步 `SyncMarkets`（`MarketSyncOptions`、`MarketSyncReport`）与 `LiveSyncOptions`；市场加载遇网络错误时提示检查网络或 `venues.<id>.proxy` |
| symbol_state.go / symbol_queries.go | `Catalog`（实例级内存品种目录：sid/(scope,symbol)/别名索引、规则集缓存、订阅集合）与 `SIDAllocator`（SID 分配与 reservation 围栏）；`CatalogQueries` 把查询句柄绑定到一个 `Catalog` |
| exsymbol_recovery.go | `instrument_q` 新增写入的恢复标记与共享 SID ledger 的持久化、对账、回放。已写入的行按批（`insertMarkBatch`=256，出错返回前与结束时补记）记入两个标记；进程在记录前退出的行按原版本回放，结果不变 |
| market_snapshot.go | 回测/数据模式下加载并校验历史市场快照（sha256 校验）；路径取自 `venues.<场所 id>.market_snapshot`；`EncodeMarketSnapshot` 是同一文件格式的编码端（`tool market-snapshot` 与 `readmodel.Reader.MarketSnapshot` 复用） |
| backend_meta.go / backend_catalog_pg.go / backend_catalog_quest.go | `CatalogOps`/`CatalogBackend`：实例主表、别名、rule_history 的后端实现（`pgCatalog`、`questCatalog`），`catalogBackendOf` 按后端类型解析 |
| store.go / db.go / storage.go / storage_identity.go / lock_root.go | `Store`/`On(q)`；`Store.CatalogState()`、`WithSeriesCatalog`；`Catalog.Conn`、`Catalog.StorageIdentity()`、租约根 `compactProcessLockRootForAllocator` |
| master_markets.go | 离线回测/数据模式无快照时的市场表来源：`UsesStoredMaster`、`MarketsFromMaster`/`BuildMasterMarkets`（由存储的品种主表合成 `banexg.Market`）、`ResolveStoredMaster`、类型化错误 `MasterFactsError`（`core.ErrFactsMissing`，列出缺哪些事实）；见下「离线回测的市场表」 |

#### orm/adjust

| 文件 | 作用 |
|---|---|
| corp_action_store.go / store.go | 公司行为表 `corp_action(_q)` 读写（`Store.SaveCorpActions`/`DelCorpActions`/`ListCorpActions`/`PurgeCorpActions`，`CorpActionTable` 为 `storage.VersionedTable`）、按 `(表, sid)` 的写入锁 `LockAdjustWriter`；`Store`/`On(q)` |
| adj_factor_store.go | 因子表 `adj_factors(_q)` 读写（`AddAdjFactors`/`AppendAdjFactors`/`GetAdjFactors`/`DelAdjFactors`/`DelFactors`）、`GetFactorLine` 与按 `Catalog` 的因子线缓存、`CumulativeRollFactors`；见“复权因子与公司行为” |

#### orm/series

K 线与通用序列：

| 文件 | 作用 |
|---|---|
| series_store.go | `SeriesStore` 门面：校验、规范化、写入、读取、缺口计算与补齐 |
| series_repo.go | `SeriesRepo` 接口与 `dbSeriesRepo` 实现：DDL、批量插入、删除、缺口、QuestDB 表重写、可见性等待 |
| series_access.go | `BoundSeriesStore` 等绑定到显式存储的便捷函数 |
| kline_series_store.go | `KLineSeriesStore`：向已有 K 线行写扩展列（只 UPDATE，不新建行；表族列的回写见 bar_enrich_gap.go） |
| kline_schema.go | 只读查询品种所在表族的 K 线物理表 schema：`ReadBarProjectionSchema(ctx, ins, tf, fields)`（`ins` 为 nil 时描述默认族） |
| kline_physical.go | TimescaleDB 物理 K 线覆盖清单与校验（只检查不修复） |
| kline_visibility.go | QuestDB K 线窗口/覆盖/写后行的可见性轮询（经 `qdbx.Visibility`），超时返回 `ErrTimeout` |
| bar_enrich.go | 按能力补齐表族列：`BarEnricher`（涨跌停价、结算价/持仓量，按补齐类别 `BarEnrichLimit`/`BarEnrichSettle` 尽力而为），`BarFamily.EnrichKinds()/LimitBandFields()`（定义在 orm 根包 `bar_enrich.go`），见“行情表族” |
| bar_enrich_gap.go | 补齐缺口：记录（`sranges` 伪表 `bar_enrich:<kind>`）、查询（`BarEnrichGaps`/`BarEnrichGapsOf`/`HasBarEnrichGap`）、下次下载时重试（`RetryBarEnrichGaps`）、向已有 bar 行只填空地回写表族列（`updateBarColumns`，`IS NULL` 守卫）与 QuestDB 可见性确认 |
| ohlcv_series.go | K 线 DataSeries 的查询/写入（PG COPY、QuestDB INSERT）、聚合合并、保留字段与 NULL 语义；列集合一律取自表族 |
| kline.go | 旧 `banexg.Kline` 接口的查询与写入，K 线区间与 holes 更新，插入所有权 |
| srange.go | sranges 进程内缓存、合并、`UpdateSRanges`（QuestDB 分支） |
| srange_query.go | sranges 分页与汇总查询（管理接口用） |
| pg_srange.go | TimescaleDB 版 sranges 管理（事务内 DELETE+INSERT） |
| pg_queries.go | TimescaleDB 的 K 线读写、聚合、等 PG 实现（`instrument` 新增的 `pgAddInstrumentSQL` 在 `orm/catalog/pg_queries.go`） |
| pub_meta_queries.go | 插入任务标记 `AddInsKline`/`DelInsKline`（`ins_kline(_q)`）与进程内插入锁表 |
| kdata.go / pg_compression.go | 下载区间换算 `ParseDownArgsAt`/`ParseDownArgsCal`；TimescaleDB 压缩策略装配 `EnsureTimescaleCompressionWithStorage` |
| pub_kline_queries.go | QuestDB 的 kline_un_q、sranges_q 清理与范围查询；PG 分支委托 pg_* |
| historical_coverage.go | 历史覆盖区间计算（纯函数）、上市前缀证明、分段读取 |
| backend_kline.go / backend_kline_pg.go / backend_kline_quest.go | K 线/序列后端：`SeriesDialect`（列类型与拼写）、`KlineOps`、`SRangeOps`、`SeriesOps`、`SeriesBackend`（`SeriesBackendOf`）、写入单元 `InsertUnit`、归档方言 `ArchiveDialect`；`pgSeries` 与 `questSeries` 两个实现 |
| bar_family.go / store.go | 按 sid 选表：`Store.BarFamilyOf(sid)`、`Store.BarTable(sid, tf)`、按族分组；`Store`/`On(q)` |

#### orm/download

| 文件 | 作用 |
|---|---|
| kdata.go | 历史 K 线下载（`DownOHLCV2DB*`、`BulkDownOHLCVWithOptions`、`downOHLCV2DBRangeWithOptions`）、历史读取（`GetOHLCV`）、`GetAdjs`（因子线的分段）、`ApplyAdj` 复权计算、`DelKData`、`FastBulkOHLCVWithSymbolStateAndOptions`、`RepairKlineRangesWithQueries` |
| corp_action_sync.go | 从数据源同步公司行为与因子：`SyncCorpActions`/`SyncAdjFactors`/`SyncAdjustments` |
| exsymbol.go | 按配置确保品种：`EnsureCurSymbolsWithRuntimeConfig`/`EnsureCurSymbolsWithRuntimeConfigRetired`/`EnsureCurSymbolsSkippingUnavailable`、退市品种判断 `RetiredSymbolReplayable`、上市日探测 `InitListDatesWithExchange`/`EnsureListDatesWithStateAndOptions`、`LookupVenueMarket`；品种读写只有 `*Catalog` 方法与显式接收 catalog/exchange 的函数，没有包级默认品种目录 |
| ohlcv_series.go | `Store.AutoFetchSeries(WithOptions)`：缺失区间自动下载后读取 |
| roll_sync.go / roll_live.go | 换月表同步 `SyncRollTable`/`SyncRollTableFromVenue`、`MappedContract`、下载后触发的 `syncRollsAfterDownload`；实盘换月日判断 `LastClosedRollDay`、`RollInputGaps` |
| symbol_queries.go / store.go | `EnsureListDates`（经 `CatalogQueries`）；`Store`/`On(q)` |

#### orm/refdata

| 文件 | 作用 |
|---|---|
| membership_store.go / membership_index.go / membership_sync.go | 分组成员区间表 `membership(_q)`（指数成分、行业、风险警示）的读写、内存索引 `MembershipIndex`、从 `banexg.ConstituentFetcher` 增量同步及水位表 `membership_sync(_q)`，见流程 13 |
| refseries_series.go / refseries_fx.go | 参考序列 `yield_curve`/`swap_rate`/`fx_rate` 的 `SeriesInfo`、自定义品种、下载与增量同步；汇率读接口 `FXRates`，见流程 14 |
| bond_info.go / yield_curve_at.go | `bond_info` 序列与 `BondFacts`（`SyncBondInfo`、`LoadBondFacts`）；`LoadYieldCurve`（时点曲线），见流程 14a |
| membership_coverage.go / store.go | `Store.MembershipCoverages`（按分组聚合的覆盖，读模型使用）；`Store`/`On(q)` |

#### orm/fin

| 文件 | 作用 |
|---|---|
| fin_schema.go | 基本面表 `fin_income/balance/cashflow/valuation` 的名称、标准字段、读取视图、两端 DDL、`FinSeriesInfo`、订阅源名 `FinSource`/`ParseFinSource` |
| fin_store.go | `FinRow`、`SaveFinReports`（只追加）、`ListFinRows`/`ReadFinSeries`、覆盖水位 `GetFinCoverage`/`SetFinCoverage` |
| fin_sync.go | `SyncFinReports`（按能力、增量）、自动同步钩子 `SyncFundamentalsDue` |
| fin_timeline.go | 时点内存模型：`FinTimeline`/`FinCursor`/`FinFieldRef`、构建器 |
| fin_asof.go | `LoadFinTimelines`、批量 as-of `FinAsOf`/`FinMatrix`、`GetFinFingerprint`/`FinPublishedBetween` |
| fin_fields.go / store.go | 标准字段的单位与符号目录 `FinFieldCatalog()`（`FinFieldMeta`）；`Store`/`On(q)` |

#### orm/archive

| 文件 | 作用 |
|---|---|
| verify.go | sranges 与 K 线的缺口、重复、孤儿检查。查询与结果结构使用 Unix 毫秒，CLI 输出按展示时区格式化。 |
| tools.go / tools_archive.go | protobuf 导出导入、KlineBlock 批处理、查询构造辅助；`tools_archive.go` 的 `transferColumns` 等发现物理列、编解码 `DataSeries.Values`、校验归档清单（SHA256），源/目标后端方言由 `series.ArchiveDialect` 区分，QuestDB 与 TimescaleDB 之间可互导 |
| store.go | `Store`/`On(q)`：archive 域的 `Queries` 视图 |
| kdata.pb.go | protobuf 生成代码（KlineBlock、AdjFactorBlock、CorpActionBlock 等），用于导出导入；由 `kdata.proto` 以 `protoc --go_out=. --go_opt=paths=source_relative kdata.proto` 生成 |

#### orm/roll 与 orm/schemas

| 文件 | 作用 |
|---|---|
| orm/roll/roll_derive.go | 换月推导（纯计算，不访问存储）：`DeriveRolls(cal, contracts, rule)` 由各合约日线得出 `RollSwitch` 序列，`RollContract`、`NewRollCalendar`；规则见“复权因子与公司行为”的换月表 |
| orm/schemas/schemas.go | `RefSteps()`：参考表建表步骤清单（`fin.SchemaStep()`、`refdata.SchemaStep()`、`catalog.NameSchemaStep()`） |

#### orm/qdbx

| 文件 | 作用 |
|---|---|
| qdbx/ | QuestDB 协调与恢复工具包（不依赖 orm）：`db.go`（`DB`/`Execer`/`SwapDB` 接口、`CompactSpec`）、`lock.go`（跨进程租约 `Lock/TryLock` 与 `TableLocks`）、`visibility.go`（`Visibility`：`Wait/Await/WaitRows/WaitTimestamp/WaitSchema`、`TimeoutError`/`Recoverable`、`Probe`）、`columns.go`（`table_columns()` 自省；无索引列的 `indexBlockCapacity` 归零，否则 `ALTER TABLE ADD COLUMN` 追加过列的表无法重写）、`fingerprint.go`/`snapshot.go`（表/压缩快照与指纹校验）、`rewrite_sql.go`（CTAS 重写 SQL）、`intent.go`（`IntentStore`：文件实现 `FileIntentStore` 与内存实现 `MemIntentStore`）、`swap.go`（`Swapper`：`Verify` → `VerifiedPlan` → `Replace`，`Reconcile`）、`recovery_file_*.go`、`oslock_*.go` |

**后端差异的归属**：整棵 orm 子树（不含 `ormo`/`ormu`/`sqlitex`/`qdbx`）中除 `backend*.go` 与 `storage/storage.go` 之外的非测试文件（测试支撑包 `*test` 除外）不含引擎分支（`isQuestDB()`/`IsQuestDB()`/`Kind()` 比较/`BackendQuest`/`BackendPg`），由 `TestEngineBranchesLiveInBackends` 守卫，允许表 `backendBranchAllowance` 为空。差异按层归属：纯拼写（占位符、标识符、布尔字面量、列类型、`LATEST BY` 与 `DISTINCT ON`、时间投影与绑定参数、json 转换、LIMIT 支持、upsert 尾部）在 `Dialect`/`SeriesDialect`；版本化元数据表（corp_action、membership、membership_sync、calendar_day/cov、adj_factors）的 DDL、读取、写入周期（`VersionedTable.WriteCycle`：PG 事务 + `pg_advisory_xact_lock`，QuestDB 读锁 + WAL 应用等待）、硬删除/墓碑（`Purge`）、写后可见等待（`WriteMany` 逐 scope 等待）全部经 `Backend`/`VersionedTable`，store 文件只描述 `TableSpec` 与行编解码；`MetaOps`（`backend_meta*.go`）覆盖不是键值版本表的元数据：基本面（fin_*）的时间参数/JSON/插入尾部/WAL 应用与行可见等待/时点读取；实例主表与别名写入（共享 SID 根下的版本预留）、rule_history 版本写入与可见等待在 `orm/catalog` 的 `CatalogOps`；`KlineOps`/`SRangeOps`/`SeriesOps`（`backend_kline*.go`）覆盖 K 线读取与聚合、未完成 K 线、插入任务与恢复、sranges、series 读写与可见等待；`BeginInsert` 统一“PG 开事务/QuestDB 不开”的写入模式。公开的 `Storage.IsQuestDB()` 保留给 Web 诊断与 opt 的装配判断，不用于 orm 内部业务分支。

### data/ 数据接入与流转

`data` 拆成按依赖方向分层的子包，方向由编译器和 `internal/archtest` 的 `TestDataSubpackageDependencies`（允许表 `dataAllowed`，下列“依赖”即该表）共同守卫；`data` 不 import `strat`（`sidewaysForbidden`）：

```
data/source   数据源框架与内置源（扩展点）  不依赖任何其他 data 包；与运行时只经窄接口 source.Env 相连
data/pipeline bar 流水线                      不依赖任何其他 data 包
data          根包：RuntimeDeps + feeder 核心 只依赖 source、pipeline
data/fundamentals  基本面同步（fin_*）        依赖根包
data/sector        内置加密赛道字典（包 `sector`：`Crypto`/`CryptoCode`/`NormalizeBase`/`Name*`/`Code*`，纯参考数据，无依赖；因子引擎只在未配置成分赛道体系时作默认分类） 无依赖
data/spider   采集进程与线格式                依赖根包；不依赖 live、replay
data/replay   回测回放                        依赖根包、source、fundamentals、pipeline
data/live     实盘接入                        依赖根包、source、fundamentals、pipeline、spider（读线格式）
data/feaserver gRPC 特征服务（FeaFeeder）       只依赖根包；监听地址与消息上限由 Options 配置（见 05）
```

`replay` 与 `live` 互不依赖。`source.Env` 是内置数据源读取运行时的窄接口（时钟、下载许可、数据场所、存储与读会话），由根包的 `*RuntimeDeps` 实现，所以 `source` 不 import 根包，数据源的单测用 `testEnv` 而不是 `RuntimeDeps`。离线工具不在 data 内，见“cli/tool/offline 离线工具”。

#### data/source 数据源框架与内置源

| 文件 | 作用 |
|---|---|
| env.go | `Env`：内置源需要的运行时窗口（`NowMS`、`HistoryDownloadAllowed`、`DataVenue(s)`、`SourceCatalog`、`Store`、`HasClock`、`ReadSession`），所有方法对 nil 接收者安全 |
| series_source.go | `DataSource` 接口、`TimeFrameSeriesSource` / `SubTimeFrameResampleSource` 多周期数据源契约、`SeriesRuntime` / `SeriesPlan`、覆盖范围补齐（`EnsureSeriesRange`）、`DataSourceCatalog.ActivateDataSources` |
| source_catalog.go | `DataSourceCatalog`：数据源注册、工厂、状态；按 Runtime 生成独立实例并经 `BindEnv(Env)` 绑定运行时（`EnvBinder`、`HistoryDownloadController`）；`IsolateDefinitions`（测试隔离静态定义表） |
| funding_rate_source.go | 内置永续合约资金费率数据源 `FundingRateDataSource`（`funding_rate`，默认 `8h`，表 `funding_rate_8h`，字段 `rate`）：优先通过 `venue.FetchFundingRateArchive` 拉取月度归档、近月回退 `FetchFundingRateHistory`（`pageFundingRates` 从 since 向后翻页，到达区间终点或一次请求没有更新的结算点为止），以 `EndMS=结算时刻` 落库避免前视，遵循 `NetDisable` 与 `bt_no_kline_download` |
| refseries_sources.go | 内置数据源 `yield_curve`/`swap_rate`/`fx_rate`（`RefSeriesSource`）：按能力在运行时的数据场所中选源，走通用补齐 |
| refseries_runner.go | 参考数据同步：`SyncReferenceData`（成分、收益率曲线、汇率、隔夜利息）；“近期已同步”记忆是调用方持有的 `RefSyncMemo`（`RefSyncOptions.Memo`，缺省则只在单次运行内记忆） |
| open_interest_source.go | 内置合约持仓量与多空比数据源 `OpenInterestDataSource`（`open_interest`，默认 `5m`，支持 `5m/15m/30m/1h/2h/4h/6h/12h/1d`，表 `open_interest_<tf>`，字段 `oi`/`oi_value`/`top_ls_pos_ratio`/`top_ls_acc_ratio`/`global_ls_ratio`/`taker_ls_vol_ratio`）：经 `venue.FetchDerivativesMetrics` 衔接归档与近端 REST，缺失列存显式 `NULL`，区间 `[T-tfMS, T)`、`EndMS=T` 无前视，遵循 `NetDisable` 与 `bt_no_kline_download` |
| price_kline_source.go | 内置合约价格指数 OHLC 数据源 `PriceKlineDataSource`（`mark_kline` / `index_kline` / `premium_kline`，默认 `1m`，支持 `1m..1M` 多周期，表 `<source>_<tf>`，字段 `open`/`high`/`low`/`close`）：优先经 `venue.FetchPriceOHLCVArchive` 拉取归档、近端衔接 `FetchOHLCV(params[banexg.ParamPriceType])`（键名错误时适配器按成交价返回，须经该常量），保留零成交量与负溢价率极值，区间 `[TimeMS, TimeMS+tfMS)`、`EndMS=TimeMS+tfMS` 无前视，遵循 `NetDisable` 与 `bt_no_kline_download` |
| func_source.go | 用函数回调注册数据源（`FuncDataSource`，`RegisterFuncDataSource`） |
| live_poll.go | `subscribeLiveByPolling`：只有历史接口的数据源以定时拉取模拟实时订阅（`open_interest` 使用） |
| source_helpers.go | 订阅字段规范化、JSON 数值解析 |
| history_page.go | 分页历史读取（`PagedHistorySource`、`ReadSourceHistory`、`ensurePagedSeriesRange`） |
| storage_page.go | 按订阅读取一页序列数据（非 K 线与 K 线两条路径，K 线经 `Env.ReadSession`）；`ProjectSeriesInfo` |
| subscription.go | `Subscription`（= `orm.Subscription`）规范化与按范围补齐（`DataSourceCatalog.NormalizeSubscriptions`/`EnsureSubscriptionsRange`） |
| subscription_plan.go | 订阅计划编译（`SubscriptionPlan`，不可变；`Options/Streams/Catalog/Degraded` 为只读视图）、Bootstrap、`ValidateFor` |

#### data（根包）RuntimeDeps 与 feeder 核心

| 文件 | 作用 |
|---|---|
| runtime_deps.go | 单 Runtime 依赖集合 `RuntimeDeps`（内嵌共享的 `*rtenv.Env`；身份解析 `ResolveIdentity`、`Venue()`/`MarketSet()`/`Store()`/`TimeMS()` 等访问器、配置视图；`NewRuntimeDeps(env, ...)` 由 Runtime/relay 构造）；`Strategies` 是 `series.StrategyState` 端口，由 `engine.State` 实现，data 不 import strat；`FeederDownloadVenues` |
| source_env.go | `*RuntimeDeps` 对 `source.Env` 的实现 |
| runtime_logger.go | `RuntimeDeps.Logger()` |
| pipeline_env.go | `BarEnv`（`pipeline.Env` 的 data 实现：以 RuntimeDeps 的品种目录重采样与读缺口，feeder 上附带复权）与 `feederPolicy`（一次解析 feeder 的准入策略） |
| bar_cache.go | `BarWindowCache`：试验运行共享的只读历史窗口缓存，键为（sid, tf, 字段, 区间, 页长, 读取方式），已解码的 `[]*orm.DataSeries` 不改 `Values`；`Load` 给每个读者逐行浅拷贝（feeder 会就地写 `Ins/Sid/IsWarmUp`），同窗口并发读只触发一次读库，超过字节预算的窗口直通不缓存；`TfSeriesLoader.SetNext` 与 `Feeder.getTfKlines`（预热）经 `RuntimeDeps.SetBarCache` 安装的缓存读取 |
| feeder.go | 单交易对 feeder：`Feeder` / `SeriesFeeder`，持有 `[]*pipeline.BarAssembler`，多周期聚合、预热、单一出口 `FireCallBacks`；`IDataFeeder`。`ingest` 默认粗周期先于最细周期触发；回测且最细周期是 `refine_tf` 细周期（`core.State.MarkRefineTimeFrame`，由 `strat/engine` publish 标记，且 `OrderMatchEnabled` 仅它一个）时它先触发（`matchesOnFinestOnly`）；无 refine 时最细 state 就是策略周期，仍按粗到细触发（Info/Ref 周期先于策略周期回调），使策略 bar 回调前最后一根撮合 bar 的成交与 `StopBars` 到期已完成 |
| db_feeder.go | 回测的库内 feeder：`DBSeriesFeeder`（`IHistFeeder`/`IHistDataFeeder`）与粗周期批次 `CoarseBatch` |
| tf_loader.go | `TfSeriesLoader`：分批读库、逐行游标；回放缺口按需下载（`DownIfNeed`），下载窗口越过回放时钟，已收盘上限取墙上时钟 |
| feeder_adjust.go | feeder 的读取时复权（`FeederAdjust`：因子线、模式、锚点）、因子变化时的 `reAnchor`（`AdjEvent`、价位换算、预热重放）、实盘因子线刷新 |
| feeder_source.go | 以任意 `FeederSource` 驱动的 `SeriesFeeder`（`NewSourceSeriesFeeder`） |
| feeder_subscription.go | 订阅 kline 字段与 Live 订阅入口绑定（`BindSubscriptionIngress` 等）、`AdoptLine` |
| feeder_set.go | `FeederSet`（与运行模式无关：holders、订阅差分、唯一的一份预热 `warmJobs`、多市场预热回放对齐）与 `Driver` 接口 |
| kline_enrich.go | 已存 K 线行补扩展列（`EnrichStoredKlineFieldsWithRuntimeDepsAndReader`） |
| limit_gap.go | 价带缺失跟踪：feeder 发现已闭合 bar 缺少表族的涨跌停价列时记入 `RuntimeDeps.MissingLimitSids()` 并告警一次 |
| calendars.go | `EnsureCalendars` |
| series_gap.go | 缺口补齐用的 `AutoFetchOhlcv`、`GapRecoverySymbol` |
| series_query.go | 时序读取服务 `QuerySeries`/`SeriesSchema`/`ResolveSeriesQueryInfo`（`SeriesArgs`/`SeriesResult`）：Web、MCP、脚本 `data.read` 共用 |
| provider_util.go / ws_jobs.go | provider 共用的小函数（`MarketLabelOf`、`SidSymbol`、`SortedSids`；`WsTypes`/`WsPairs`/`ForEachWsJob`） |
| pipeline/ | 每品种的 bar 流水线（不依赖 data）：`BarAssembler`（每个（品种, 目标周期）一个，只持有未闭合桶 `WaitBar`、缺口游标 `SubNextMS`、投递游标 `NextMS` 与批量合成缓冲）、`Policy`（`Revisable` 允许乱序/修正，`BatchSynthesis` 批量合成）、`Env`（日历、重采样、缺口读取、复权重定锚）与实盘专用的 `OpenBarGate`（未闭合 bar 的近似完成启发式） |

#### data/replay 回测回放

| 文件 | 作用 |
|---|---|
| hist_provider.go | `HistProvider`（`FeederSet` + `heapDriver`）：订阅/预热收尾、独立序列、逐笔 |
| driver_hist.go | 回测 `Driver`：`heapDriver`（单线程最小堆调度、`BarPriority` 排序、回放进度与排空观察者）、`RunHistFeeders` |
| hist_series_feeder.go | 独立时序（非 K 线）的分页回放 feeder（`HistSeriesFeeder`） |
| hist_subscription.go / hist_plan.go | 历史 Provider 一次性订阅安装、回测 `InstallSubscriptionPlan` |
| series_prefetch.go | HistProvider 的分页大小与预取行预算配置 |
| ws_feeder.go | `TradeFeeder`：按小时加载逐笔成交并回放 |
| ws_loader.go | `WsDataLoader`：归档 zip 下载、按小时切分、二进制缓存读写 |

#### data/live 实盘接入

| 文件 | 作用 |
|---|---|
| live_provider.go | `LiveProvider`（`FeederSet` + `socketDriver`）：订阅/预热收尾、消息处理器与关闭 |
| driver_live.go | 实盘 `Driver`：`socketDriver`（独占爬虫 socket 读循环，消息即各 feeder 的邮箱） |
| watcher.go | 爬虫 WebSocket 客户端（`SeriesWatcher`）：订阅/取消（`WatchJob` 登记）、消息按 sid 与身份路由、K 线/价格/成交/深度回调、重连重放；不做聚合 |
| live_ingress.go | 实盘 ingress 阶段：爬虫源 bar → 订阅最细周期 bar 的 `BarAssembler` 装配（`assembleSource`），以及按品种的 `OpenBarGate`/装配器状态（`ingressSlot`，归所属 worker 独占，无锁） |
| ingress_mailbox.go | 有序 mailbox：固定 N 个 worker（`ingress_workers`，默认 CPU 核数，上限 64），品种按哈希归属一个 worker，每个 worker 一个有界 channel（`IngressQueue`，默认 1024） |
| live_continuous.go / live_roll_sync.go | 连续合约在实盘的路由与换月表同步 |
| live_revision.go | kline 修正（revision）账本与准入判定 |
| live_subscription.go | Live kline 订阅安装（`SetKlineSubscriptions`） |
| live_generation.go | Live Provider 代际创建、deps 隔离、Prepare 与 StartSubscriptionLoop |
| subscription_install.go | `SubscriptionInstallation` 状态机（Planned→Warming→Verified→Active→Closed，每个转移一个函数）、源分组、emit/pending/activate、Stop/Join；可选数据源失败后自动重新订阅（`subscription_retry.go`，5s 起翻倍、上限 5 分钟，期间置 `source_down` 状态，缺失行不补发）；预热历史读取失败的可选源按同一退避先重读历史（截至当时）、写入消费者后再订阅（`subscription_warmup.go:rewarm`）；历史写到一半失败的源保持关闭到重启，避免重放 |
| install_plan.go | `InstallLivePlan`/`PrepareLivePlan`/`prepareLivePlan`：在数据源目录上安装计划（函数，不是目录方法） |
| subscription_warmup.go | 安装的预热阶段：`warmupLive`（读闭合历史）、`verifiedLiveWarmup`（边界与连续性）、`warmupReady` |
| live_deps.go | 实盘 feeder 的准入检查 |
| down_emit.go | `DownEmitHourKlines`：小时级修复推送 |

#### data/spider 采集进程

| 文件 | 作用 |
|---|---|
| spider.go | `LiveSpider` 实时采集进程：miner、订阅监控、轮询 K 线、写入队列消费；消息 `NotifySeries`/`SeriesMsg`/`SaveSeries` |
| wire.go | 行情流线格式：帧 kind、`EncodeSeries/DecodeSeries`（带类型 Values）、价格/成交/深度编码、`LiveSpider.PublishSeries`（见 [doc/banio.md](../banio.md) 线协议） |
| stream.go | `stream[T]`：Miner 的四类 ws 订阅（成交、标记价、深度、K 线）共用的订阅、重试、状态、worker 生命周期与退出清理；每类只提供 `watch` 与 `publish`。`gapMonitor`：K 线到达间隔与异常间隔告警 |
| series_save.go | 1m/1h K 线落库、缺口补齐（`trySaveSeries`、`EnsureSeriesTo`） |
| spider_feed.go | 收盘事实观察者（`ClosedSeriesObserver`）与 pinned feed 注册 |

#### data/fundamentals 基本面

| 文件 | 作用 |
|---|---|
| fin_sync.go | 基本面自动同步与 `EnsureFundamentals`、`InstallFundamentals` |
| fin_sched.go | 到期调度 `FinScheduler` |
| fin_down.go | `DownFundamentals` 命令下载与汇总报告 |

#### series/ 契约层

data 与策略运行时之间的契约：订阅词汇，以及 data 反向调用策略状态的小端口。它与 orm 模型同层，只 import `core`、`orm`、`orm/catalog`、`orm/fin`、`orm/storage`；`strat` 实现这些端口并经 `data.RuntimeDeps.Strategies` 注入，data 因此不 import strat。策略侧的用法见 04。

| 文件 | 作用 |
|---|---|
| subscription.go | `DataSub`（= `orm.Subscription`）、流键 `DataSubKey(source, sid, tf)`/`ParseDataSubKey` |
| ports.go | `StrategyState`（复权事件 `ApplyAdjEvent`、换月线 `NoteRollLine`、`ResetEnv`、`InfoJobsVersion`、K 线扩展字段 `KlineSubFieldsShared`/`CollectKlineSubFields`、`HasDerivedSubscriptions`、`NewIsolated`、`WsJobs`，以及基本面 `FinDemands`/`RefreshFundamentals`/`SetFinLoader`/`SetFinSync`）、`WsJobs`/`WsJob`、`DataJob`、`FundamentalsLoader` 与 `LoadFundamentals` |
| fin.go | 基本面需求与加载函数：`FinDemand`、`FinLoadFunc`、`FinSyncFunc`、`FinStorageLoader(storage)` |

#### cli/tool/offline 离线工具

只处理文件、不访问数据库与运行时的工具包（只 import `btime`、`core` 与 `pkg/*`），由 `banbot tick convert|to-kline` 与 `banbot tool calc-perfs` 调用。ZIP 读取/遍历辅助（`FindPathNames`、`ReadZipCSVs`）在 `pkg/fsx/zipx.go`。

| 文件 | 作用 |
|---|---|
| tick.go | Tick 归档格式转换（`RunFormatTick`、`ConvertFiles`）与由 Tick 合成 1m K 线（`Build1mWithTicks`）；`TickWorker` 持有单次调用的并发与去重状态，`TickOptions` |
| perf.go / xlsx.go | 由 CSV/XLSX 收益或净值文件计算 Sharpe、Sortino、Steady、Ulcer Index、UPI（Steady 取净值列本身，收益列先从 1 复利成净值）（`CalcFilePerfs`、`PerfOptions`、`FilePerfPeriods`/`FilePerfYears`） |

## 核心类型与接口

### orm

| 名称 | 位置 | 要点 |
|---|---|---|
| `SeriesField` / `SeriesBinding` / `SeriesInfo` | orm/series.go | 字段名、类型（float/int/string/bool/json）；`SeriesInfo` 含 Name、TimeFrame、Binding。`NewSeriesInfo(name,tf,fields)` 默认表名 `<name>_<tf>`，列 ts/end_ms/sid；内置常量 `SeriesSourceKline`（`kline`）、`SeriesSourceMarkKline` / `SeriesSourceIndexKline` / `SeriesSourcePremiumKline`（`mark_kline` / `index_kline` / `premium_kline`，默认 `DefaultPriceKlineTF="1m"`，`NewIndexKlineSeriesInfo` / `NewPremiumKlineSeriesInfo`）、`SeriesSourceFundingRate`（`funding_rate`，默认 `DefaultFundingRateTF="8h"`，`NewFundingRateSeriesInfo`）与 `SeriesSourceOpenInterest`（`open_interest`，默认 `DefaultOpenInterestTF="5m"`，`NewOpenInterestSeriesInfo`） |
| `DataRecord` | orm/series.go | 持久行：Sid、TimeMS、EndMS、Closed、Values。时间为毫秒，区间 `[TimeMS, EndMS)` |
| `DataSeries` | orm/series.go | 运行时事件：Source、Sid、时间区间、TimeFrame、Closed、IsWarmUp、`Values map[string]any`、`Ins`（`*Instrument`）、Adj |
| `SeriesStore` | orm/series/series_store.go | 通用门面：Ensure、Write/WriteBatch、WriteSeries/WriteSeriesBatch、Read、Missing、FillMissing、Coverage、UpdateCoverage、Delete |
| `SeriesRepo` / `SeriesRangeRepo` | orm/series/series_repo.go | 仓储接口；`dbSeriesRepo` 为两端共用实现 |
| `KLineSeriesStore` | orm/series/kline_series_store.go | 向已有 K 线行写扩展列；缺少对应 K 线行时失败；公开 API（bandoc「K 线扩展字段」），`kline_series_store_user_test.go` 按指南流程在两个后端上端到端验证 |
| `Storage` | orm/storage/storage.go | 显式连接依赖；`OpenStorage`、`EnsureSchema`。创建者负责 Close |
| `Queries` / `DBTX` | orm/storage/db.go | 查询句柄，绑定到连接或事务 |
| `Instrument` / `SymbolAlias` | orm/instrument.go | 证券主表的一个版本与别名行，见"SID 与证券主表" |
| `Catalog` / `SIDAllocator` | orm/catalog/symbol_state.go | 一个 Runtime 的内存品种目录（同时容纳任意多个 scope 与场所的品种，不做身份拒绝）与 SID 分配、reservation 围栏；绑定市场（`BindMarkets`）后 `Resolve(symbol)` 在各市场中查找（被多个市场列出时须指明标签），默认场所只用于未绑定市场的目录 |
| `CatalogQueries` | orm/catalog/symbol_queries.go | `Queries` + `Catalog` 的绑定（`NewCatalogQueries`、`catalog.On(q).WithCatalog`）；主表写入经它发布到目录 |
| `SymbolSIDRegistry` | orm/catalog/sid_registry.go | PG 侧 SID 权威注册表（表 `instrument_sid_registry`） |
| `Subscription` / `StreamKey` | orm/subscription.go | 订阅规范化与去重键 |
| `AdjInfo` / `SRange` | orm/types.go / orm/models.go | 复权段信息 / 覆盖区间记录 |
| `qdbx.Intent` / `qdbx.Swapper` | orm/qdbx/intent.go、swap.go | 表替换的恢复意图（source/temp/backup）与替换器；DROP/RENAME 只接受 `Verify` 产出的 `VerifiedPlan` |

### data

| 名称 | 位置 | 要点 |
|---|---|---|
| `DataSource` | data/source/series_source.go | `Info()`、`FetchHistory(ctx, sub, startMS, endMS)`、`SubscribeLive(ctx, subs, sink)` |
| `PagedHistorySource` | data/source/history_page.go | 分页历史接口 `FetchHistoryPage` |
| `ObservationWarmupSource` | data/source/series_source.go | event 流按真实观测计数预热 |
| `SeriesRuntime` / `SeriesPlan` | data/source/series_source.go | 回测第三方序列补齐入口：`Plan` 规划订阅与区间，`Ensure` 载入基本面并补齐覆盖（`ThirdPartySeriesBootstrap` 为兼容别名）；实盘订阅激活不经过它，由 `data/live/install_plan.go` 直接对数据源调用 `SubscribeLive` |
| `DataSourceCatalog` / `DataSourceFactory` | data/source/source_catalog.go | 数据源注册表；工厂为每个 Runtime 生成独立实例 |
| `RuntimeDeps` | data/runtime_deps.go | Runtime 依赖集合（内嵌共享的 `*rtenv.Env`：Symbols、Storage、Config、Clock、`Markets`；另有 Catalog、Market、Strategies 等）。行情按品种从其市场的行情场所读取：`For(ins)`/`ForSymbol(symbol)`/`ForMarket(m)` 返回限定到该市场的视图（`Exchange` = 行情场所；根依赖调用过 `EnableScopes()` 时按市场缓存）；`Exchange`/`ExchangeName`/`MarketType` 字段是“一个市场”的作用域，供直接针对单个场所的调用方设置；`IsReference(ins)` 判断品种是否在所有市场之外（参考数据） |
| `FuncDataSource` | data/source/func_source.go | 用函数回调实现 DataSource |
| `IDataFeeder` / `SeriesFeeder` / `DBSeriesFeeder` | data/feeder.go、data/db_feeder.go | 单交易对回放与多周期聚合；`ValidateFeederRuntimeIdentity` 以品种所属市场的行情场所与市场类型为身份（`deps.For(ins)`），校验品种在该场所上（`Scope` 为场所或 `Catalog.OnVenue`）；市场类型不同且品种不属于任何市场时，只有回测放行（作为 K 线参考），实盘报错并提示在 `markets` 中为它增加市场 |
| `HistSeriesFeeder` | data/replay/hist_series_feeder.go | 独立时序分页回放 |
| `FeederSet` / `Driver` / `HistProvider` / `LiveProvider` | data/feeder_set.go / data/replay/driver_hist.go、data/live/driver_live.go / data/replay/hist_provider.go、data/live/live_provider.go | 与模式无关的 holders+订阅差分+预热，加回测堆调度或实盘 socket 驱动；provider = FeederSet + Driver |
| `pipeline.BarAssembler` / `pipeline.OpenBarGate` | data/pipeline/ | 每（品种, 周期）一个的 bar 装配器与实盘未闭合 bar 启发式 |
| `TradeFeeder` / `WsDataLoader` | data/replay/ws_feeder.go / data/replay/ws_loader.go | 逐笔回放与归档缓存 |
| `LiveSpider` / `Miner` | data/spider/spider.go | 实时采集进程与交易所 miner |
| `SubscriptionPlan` / `SubscriptionInstallation` | data/source/subscription_plan.go / data/live/subscription_install.go | 订阅计划（不可变）与 Live 安装状态机 |
| `LiveSeriesRevision` | data/live/live_revision.go | kline 修正记录（Revision、SourceVersion、EventTime、Warmup） |
| `SeriesWatcher` | data/live/watcher.go | 爬虫 WebSocket 订阅客户端。订阅身份（行情场所 id、场所市场类型）按品种所属市场确定：`WatchJobs`/`UnWatchJobs` 的 `exgName`/`marketType` 为空时逐个标的取其市场身份并按身份分组发送，非空时作为期望身份校验；收到的 K 线/成交/深度消息按该标的订阅时的身份（`pairIdentity`）准入，价格消息按已订阅身份集合准入，因此一个 Runtime 可同时订阅多个市场（多个场所或同一场所的多个市场类型） |

`DataHub` 类型位于 `strat/datahub.go`，不在本模块。`data/` 内没有 DataHub。

## 关键流程

Web 图表和开发、实盘 MCP 经 `data.QuerySeries`（`web/base` 保留同名转发）共用数据读取。接口使用注册的来源和字段，保留 `DataSeries.Values map[string]any` 中的扩展列、数值和 NULL。开发 Web 与 MCP 的下载任务共享 `entry/runtime_web.go` 的维护执行器。下载交给 ORM，在 QuestDB 中等待写入时间戳以及覆盖元数据可见后再报告完成。覆盖预检独立读取已登记区间。

开发维护执行器给显式下载和归档导入传入可选的任务上下文与写入计数回调。下载在 API 批次及写入批次之间检查取消，已有写入可能需要恢复时保留插入任务标记。导入使用归档检查、K 线写入和覆盖更新阶段，保留已成功写入的数据。计数以存储接受的行数为准，可包含覆盖写入。逐 bar/tick 的数据读取不注册这些回调。

### 派生 K 线表达式

- `strat.CollectDataSubs` 展开表达式腿，合并 K 线字段投影和预热数量。派生源 `derived` 使用负 SID，仅纳入运行时策略路由。实际读取、下载和订阅仅针对 K 线腿。
- `derive.Compile` 经 `exprlang.Parse` 得到 AST 后自底向上降级：`lower`/`call` 解析腿与字段、校验函数元数（`exprlang.ArgCount`）与常量窗口（`exprlang.ConstInt`，窗口实参不产生指令），公共子表达式按结构化键（`opKey`，无字符串拼接）复用槽位。`derive.Program` 规范化表达式及解析后的腿身份生成共享 ID，公共子表达式复用槽位。编译时每条指令的算子名解析为 `opcode`，`Evaluator` 与滚动窗口按 opcode 分派，字符串名仅用于规范化与身份哈希。滚动状态使用环形窗口和单调队列。`derive.Aligner` 保留一个待处理时间戳和每腿最近字段；收齐、可见时钟到界或下一时刻到达时推进。`Aligner` 每个输出行的 float 共用一块 `[]float64` 装箱、map 按精确容量创建（含 `stale` 键，OHLC 模式另有 open/high/low/close/volume）；腿字段读取用 `DataSeries.FloatValueNonNull` 单次查找（缺失、NULL、不可转换均按 NaN）。预热回调按收盘时间归并，避免逐品种预热越过其他腿。
- 滚动方差在常量窗口内精确为零。常量窗口的 `zscore` 及自变量为常量时的 `beta` 返回 NaN。

### 1. 序列写入与读取（通用路径）

- 写入：`SeriesStore.WriteSeriesBatch`（orm/series/series_store.go）→ `WriteBatch` → `NormalizeDataRecords` → `dbSeriesRepo.WriteSeriesBatch`（orm/series/series_repo.go）。非 atomic 分支为 `InsertSeriesBatch` 加 `UpdateSeriesCoverage`。
- 读取：`SeriesStore.Read` → `QuerySeriesRange`（series_repo.go）→ `CheckDataRecordPage`（series_store.go）→ `RecordsToSeries`（orm/series_store.go）→ `CheckDataSeriesBytes`（orm/series_budget.go）。
- 缺口补齐：`FillMissing`（series_store.go）→ `Missing` → `MissingSeriesRanges`（series_repo.go）→ `ListSRanges`（orm/series/srange.go）。
- 删除：`DeleteSeriesRange`（series_repo.go；后端分支在 `backend_kline*.go`）。TimescaleDB 分支为事务内 DELETE 加 `UpdateSRanges`；QuestDB 分支（`deleteSeriesRangeQuest`）先写 sranges 墓碑并等待覆盖删除可见，删除比例达到阈值（`maybeRewriteQuestSeriesTableLocked`，`seriesQuestRewriteDeleteRatio = 0.5`）才进入 `rewriteQuestSeriesTableLocked`（均在 series_repo.go）重写表，替换经 `Swapper`（见 §9）。

### 2. K 线写入与覆盖

#### 行情表族

K 线按资产模式分表，全部存原始价（不复权）。表名 `bar_<family>_<tf>`，存储周期仍为 1m/5m/15m/1h/1d，两个后端表名与列一致：

| 表族 | 列（`sid` 与时间列之外） | 资产 |
|---|---|---|
| `bar_crypto_*` | open, high, low, close, volume, quote, buy_volume, trade_num | crypto，以及未填 asset 的品种（默认族） |
| `bar_stock_*` | open, high, low, close, volume, amount, pre_close, limit_up, limit_down | stock / etf / index |
| `bar_bond_*` | 股票族的列，加 yield、accrued | bond（见 §14a） |
| `bar_future_*` | open, high, low, close, volume, amount, oi, settle, pre_settle | future，以及 stock/etf/index 的期权 |
| `bar_fx_*` | open, high, low, close, volume | forex / cfd |

- 选表规则：持有 `*Instrument` 的函数用 `ins.BarTable(tf)`；只有 sid 的函数经查询句柄的目录解析（`series.Store.BarTable(sid, tf)` → `SymbolByID`），目录里没有的品种落在默认族。下载会话解析不到正在下载的品种时（批量下载不带目录），以该 `Instrument` 补上（`downloadSymbols`），覆盖记录与聚合因此落在品种自己的表族。跨品种操作按族分组或遍历全部族：`CalcKLineRanges`、`GetKlineRanges`、`QuerySeriesBatch*`（一族一条 SQL，结果仍按 sid 升序回调）、`DelKLines`（目录已不认识的 sid 从所有族删除；TimescaleDB 直接 `DELETE`，QuestDB 只要有要删的行就按 CTAS→校验→替换重写该族表，读取、聚合与 `kline correct` 直接读表，不能靠 sranges 屏蔽残留行）、校验、物理清单、压缩策略、sranges 来源分类（`IsBarTable`）。
- 运行时模型：每行是 `DataSeries.Values`，key 为列名。读取投影由 `BarFamily.ResolveFields` 得到：空列表 = 该族全部列；请求的名字若不是该族的列、却是默认族由 Kline 成员供给的列（`quote`/`buy_volume`/`trade_num`，即上层默认请求的 `DefaultKlineFields()`），则换成该族由同一 Kline 成员供给的列（`quote`→`amount`），该族没有对应列则丢弃；其余名字按扩展列原样查询。因此非默认族的表上不能有名为 `quote`/`buy_volume`/`trade_num` 的扩展列。
- 列的可空性与写入 NULL 语义（`BarFamily.WriteValue`，orm/bar_family.go）：`Values` 里存在的 key 原样写入（nil 即 NULL）；缺失的 `ZeroFill` 列（仅 crypto 的 quote、buy_volume、trade_num）写 0，其余缺失列写 NULL。TimescaleDB 上 OHLCV 为 `NOT NULL`，`ZeroFill` 列 `NOT NULL DEFAULT 0`，其余可空；QuestDB 所有数据列可空。读取时 NULL 以 key 存在、值为 nil 的形式保留。
- 扩展列按表添加（`KLineSeriesStore`、`ensureQuestKlineExtraColumns`、归档导入）：加在 `bar_stock_1m` 上的列不要求 `bar_crypto_1m` 也有。扩展列 = 不属于该行所在表族、也不是 `sid/ts/time/end_ms` 的任意 key（`BarFamily.Reserved`）。
- 旧 `banexg.Kline` 接口（`InsertKLines*`、`QueryOHLCV*`、`SeriesToKLines`、`KLinesToSeries`、`NewDataSeriesFromKline`、`mapToKlines`、`queryOHLCVPg`）经 `BarFamily.KlineValues` 及其逆 `BarFamily.Kline` 映射：股票/期货 bar 得到 `amount`（没有 `quote`/`buy_volume`/`trade_num`），`pre_close`/`limit_up`/`limit_down`/`oi`/`settle`/`pre_settle` 在补齐前为 NULL；fx 族丢弃 Kline 的 quote。`DataSeries.QuoteValue()` 返回该族由 quote 供给的列（`quote` 或 `amount`，没有则 0）。旧接口写入与 `DataSeries` 写入共用同一条批量写路径（`klineRows` → `insertOHLCVRowsLocked`）。
- 聚合：每列按 `BarField.Agg` 聚合。Go 路径（QuestDB 全部、TimescaleDB 的时段日历品种）由 `mergeOHLCVCore` 处理 OHLCV 后逐列 `mergeBarField`：`ZeroFill` 的 sum 始终存在（缺失按 0），其余列跳过 NULL/缺失值（first/last 取首个/末个已知值，sum 只累加已知值），整桶都没有值则保持 NULL/缺失。开高低收只取有成交（volume > 0）的源行——交易所的大周期 bar 如此构成，无成交分钟只是重复上一收盘价；整桶无成交时按全部源行取 first/max/min/last。sum 列累加全部源行（含无成交行），first/max/min/last 列照常聚合（持仓量等状态值）。库内 SQL（`pgTradedAggExpr`）、Go 路径（`mergeOHLCVCore`）、`ohlcv.BuildOHLCV` 与未完成 bar 合成（`calcUnfinishFromSubs`）同一规则。TimescaleDB 全天候品种在源表没有扩展列时走 `buildRefreshAggPgSQL` 生成的库内聚合（first/last 为带 `FILTER (WHERE col IS NOT NULL)` 的 `array_agg`，sum/max/min 为同名聚合函数）；源表有扩展列时改走同一条 Go 路径（任意扩展列的规则无法用 SQL 表达），目标表缺的列按源列类型补建，只属于目标周期的扩展列值在重建前读出带入（`orm/series/pg_agg_ext.go`）。两个后端因此同样把任意扩展列聚合到大周期；`seriesAggRule` 的优先级：`Instrument.AggRules` → `RegisterFieldAggRule` → 品种所在族的列定义 → 任一族的同名列定义 → last（后两级只对 OHLC 序列源生效）。
- 聚合只改写源周期能算清的目标桶（两个后端、所有日历一致）：只考虑源周期有行的桶（没有任何源行的桶保持原样，也不记为缺口）；行数不足的桶按源表的覆盖记录判断缺少部分——有数据的区间与短于一个目标桶的无数据记录（真实停牌/缺口）算已知，其余（从未请求过的部分、整桶级以上的无数据记录；上市前与退市后不计）算未知，未知的桶既不重建、不删除，也不改其覆盖记录。下载从桶中间开始或结束时，已下载的大周期 bar 因此不受影响。已知有源的桶即使缺分钟也照常生成（交易所不推无成交分钟）；两个后端一致。只要桶内有源行就出 bar（不论成交量与行数）。开高低收取有成交（volume>0）的源行；整桶无成交时取全部源行的首开、最高、最低、末收。各 sum 列一律累加全部源行，Go 与 SQL 结果一致。覆盖段内没有任何源行的桶（且目标表没有直接存入的 bar）在两个后端都记为无数据（QuestDB 先等目标表 WAL 应用完毕再按已存行重写覆盖，超时报错、保留恢复标记）。无成交分钟由写入方登记为已覆盖（`CoverQuietGap`，`orm/series/quiet_gap.go`）：仅当抓取已成功、缺口之前紧挨着已存数据、缺口之后已有后续 bar 且长度不超过 1 小时（`MaxQuietGapMSecs`）时记 `has_data=true` 并等待可见（超时返回错误；下载保留恢复标记，spider 只告警并照常写入新 bar）。调用处：下载发布时抓取区间开头的空段，以及 spider 实时写 1m 时两根已存 bar 之间的空段（随后从空段起点重算大周期）。更长的静默保持未知，下次仍会请求。TimescaleDB 全天候品种（无扩展列）按“连续的已知有源桶”分段执行 SQL 并只在段内删除与重建；时段日历品种、有扩展列的品种与 QuestDB 走 Go 聚合，QuestDB 只写入不删除。QuestDB 的 upsert 整行替换：目标表上只属于该周期的扩展列先等待 WAL 应用再读出、带入重建的行（超时即报错、不写入）。`kline correct`（`syncKlineSid`）按周期从细到粗重建，本次重建出来的周期继续作为更粗周期的源。
- 入库补齐（`orm/series/bar_enrich.go`，由 orm/download 的 `downOHLCV2DBRangeWithOptions` 接入）：按能力而不是按场所或市场名。Kline 成员经表族映射；表族含带 `Feed` 标签的列时，若数据场所实现 `banexg.PriceLimitFetcher`（`venue.Capability[T]`），取每日涨跌停价与昨收，写到该交易日（`Calendar.DayLabel`，夜盘归下一交易日）在当前存储周期的每一根 bar 上；若实现 `banexg.SettlementFetcher`，`settle` 与 `oi`（`DayEnd` 列）只写在该交易日的日线上（日内写入会前视），`pre_settle`（上一交易日结算价）写在该日每一根 bar 上。能力缺失、当日无记录或值为 0 时不写该 key（即 NULL）；没有此类列的表族（crypto、fx）不发请求也不分配（bond 族有涨跌停与昨收列，`yield`/`accrued` 不由补齐填充）。下载区间只请求一次并缓存。爬虫与实盘 feeder 的写入路径不做补齐。
- 补齐是尽力而为（`orm/series/bar_enrich_gap.go`）：bar 总是入库。某一类别（`limit` = 涨跌停价与昨收，`settle` = 结算价/持仓量）的请求出错时，该类别的列留空（NULL），其余列照常写入；本次下载不再重试该类别，只记一条警告（每品种每次下载一条）。
  - 缺口记录：复用 `sranges`（TimescaleDB）/`sranges_q`（QuestDB），`tbl = bar_enrich:<kind>`、`timeframe` = 存储周期、`[start_ms, stop_ms)` = 未补齐的 bar 区间，`has_data = true` 表示待补，`false` 表示已补。没有 bar 表叫这个名字，按 bar 表读 sranges 的逻辑都不受影响；区间合并、QuestDB 版本/墓碑、进程内覆盖层、压缩全部沿用。由下载周期聚合出来的存储周期（时段日历 1m→5m→15m→1h，全天候另有 1h→1d）会继承 NULL，同一批 bar 也按其 bar 边界向外对齐记为这些周期的缺口。
  - 写入顺序：缺口先于该批 bar 写入（崩溃不会留下没有标记的 bar；缺口写不进去则该批失败）。QuestDB 上下载结束时等待缺口记录在库内可见，超时只告警、记录保留。
  - 重试：该品种的下一次下载（即使请求的 bar 区间已全部覆盖）对每个有缺口的存储周期执行 `RetryBarEnrichGaps`：只处理落在 bar 覆盖（`sranges` 的 bar 表记录）内的部分——重新请求参考数据，按与下载相同的规则算出各 bar 的列值（`DayEnd` 列只在日线上），对取值相同的连续 bar（通常是一个交易日）按列各发一条 `UPDATE` 回写表族列（只填空：语句带 `<列> IS NULL`，不写 NULL，已存的值——用户修正的、其他写入方在缺口记录之后写入的——不会被覆盖；缺口的含义就是“列为 NULL = 尚未取到”），再读回确认这些 bar 的每个列都有值（自己写入的或原有的），全部可见后才清除缺口（QuestDB 上轮询等待 WAL 应用；超时返回错误、缺口保留）。bar 覆盖记为无数据（`has_data = false`）的部分直接清除；没有覆盖记录的部分、有覆盖但读不到 bar 的部分保留（一次读空不构成清除依据），因此聚合周期里尚未闭合的桶对应的缺口会留到该桶入库之后。请求再次失败时缺口保留并告警一次。按页处理（`BarEnrichRetryPage` 根 bar 一页），逐页清除，可中断续做。场所没有对应能力时不请求、缺口不动。 缺口记到日历上下一根应有 bar 为止，可能越过覆盖末尾（午休、夜间、休市）：覆盖之外且日历上没有任何应有 bar（节假日未知的日历也按列出的 bar 计）的部分一并清除，覆盖读空时不清除。
  - 读取：`series.Store` 的 `BarEnrichGapsOf(ctx, sid, tf, kind)`、`BarEnrichGaps(ctx, sid, tf)`（该品种表族全部类别合并；非存储周期取其读取来源的存储周期）、`HasBarEnrichGap(ctx, ins, kind)`（每个补齐类别一次查询，表族没有补齐列的品种不查询）。缺口内的 NULL 表示“尚未取得”，不是“没有涨跌停”。`DelKData` 删除某周期 bar 时一并清除其缺口。
  - 回放侧：`TfSeriesLoader` 对存有价带列（`BarFamily.LimitBandFields()`，即由 `limit.upper`/`limit.lower` 供给的列）的表族总是读取这些列；feeder 在预热之外的每根已闭合 bar 上检查，首次遇到价带为 NULL/缺失时把品种记入 `RuntimeDeps.MissingLimitSids()`（`LimitMissing(sid)`、`Feeder.LimitMissing()`），非实盘模式下每品种每次运行告警一次（`data/limit_gap.go`）。行情只读的参考品种与没有价带列的表族不检查。
- 分区（`BarFamily.Parts`，理由见 `bar_family.go` 注释：单分区/块行数控制在千万级以内，使乱序写入与压缩代价可控）：

| 表族 | QuestDB `PARTITION BY`（1m/5m/15m/1h/1d） | TimescaleDB 块间隔（天） | 压缩延迟（天） |
|---|---|---|---|
| crypto | WEEK / MONTH / MONTH / YEAR / YEAR | 60 / 90 / 365 / 730 / 1095 | 60 / 60 / 90 / 180 / 1095 |
| stock | WEEK / MONTH / MONTH / YEAR / YEAR | 30 / 90 / 365 / 730 / 1095 | 同上 |
| future | MONTH / MONTH / YEAR / YEAR / YEAR | 90 / 365 / 730 / 1095 / 3650 | 同上 |
| fx | MONTH / YEAR / YEAR / YEAR / YEAR | 90 / 365 / 730 / 1095 / 3650 | 同上 |
| bond | MONTH / YEAR / YEAR / YEAR / YEAR | 90 / 365 / 730 / 1095 / 3650 | 同上 |

- DDL 由表族数据在 Go 中生成（`orm/storage/bar_schema.go`）。QuestDB：`sid int, ts timestamp, <列: float→double, int→long>`，`timestamp(ts) partition by <unit> WAL dedup upsert keys(sid, ts)`，每次启动在迁移之后 `ensureQuestBarTables`。TimescaleDB：`sid int4, time int8, <列>`，`UNIQUE (sid, time)`（`<table>_sid_time_pkey`）与 sid 索引；装有 timescaledb 扩展时建 hypertable（`by_range('time', ChunkMS)`），压缩（按 sid 分段、`time DESC` 排序、`CompressMS` 之后）由 `ensureTimescaleCompression` 按表族数据维护；服务器不提供该扩展时保持普通表、不配置压缩。每次启动 `ensurePgBarTables`。
- 库迁移：`kline_<tf>` 成为 `bar_crypto_<tf>`，`sranges`/`sranges_q` 的 `tbl` 值同步改写。TimescaleDB（version 13）在迁移事务内 `ALTER TABLE … RENAME`（含索引与约束名）并 `UPDATE sranges`，全有或全无；目标表已存在且有数据时报错。QuestDB（version 8，Go 钩子，在版本标记写入之前执行，失败或超时不记录版本、下次启动重试）：等待源表 WAL 应用完毕并取按 sid 的行数快照 → 目标表若已存在，只有轮询确认为空才删除，有数据则报错且不删除任何东西 → `RENAME TABLE` → 轮询校验目标表与快照一致 → 改写 `sranges_q` 的 `tbl` 并轮询确认不再有旧表名的行。`ins_kline`/`ins_kline_q` 恢复标记按 `(sid, timeframe)` 记录，不含表名，无需迁移。
- 未完成 bar：`kline_un`（TimescaleDB）/`kline_un_q`（QuestDB）是所有族共用的一张表，保持 `banexg.Kline` 形状（open…trade_num）；读回后经 `NewDataSeriesFromKline` 变成该族形状的 `Values`（quote 成员 → 该族的 quote 供给列）。`kline_un_q` 是压缩表。

- `DataSeries` 写入：`series.Store.Insert(ctx, InsertRequest)`（orm/series/ohlcv_series.go；带 `Ins` 时登记写入区间：`insertRegistered`；否则 `insertPlain`，只写行）→ `normalizeOHLCVSeries` → `AddInsKline`（orm/series/pub_meta_queries.go，插入任务标记）→ `insertOHLCVRowsLocked`（经 `SeriesBackend().InsertRowsLocked` 分派：TimescaleDB 为 `insertOHLCVSeriesPgContext`，QuestDB 为 `insertOHLCVRowsLockedQuest`，即 `klineBulkInsert` + `Backend().BulkInsert`）→ `finalizeKlineInsert`（orm/series/kline.go）：`AwaitKlineTimestamp`（等写后行可见）→ `UpdateKRange`（`updateKLineRange` → `UpdateSRanges`，再 `UpdateKHoles`，`AggBig` 时 `UpdateBigHyper`）→ `AwaitKlineCoverage`（等覆盖可见）→ `DelInsKline`（用不随调用方取消的 ctx 清标记）。旧接口 `InsertKLinesAuto`（kline.go）流程相同。
- 插入任务标记的恢复（`orm/series/kline.go` 的 `RecoverOrphanIns`/`UpdatePendingIns`/`recoverPendingIns`，`orm/download/kdata.go` 的 `awaitPeer`）：`ins_kline`（TimescaleDB）/`ins_kline_q`（QuestDB）里的标记 `(sid, timeframe, start_ms, stop_ms)` 是一次下载/写入的恢复状态；下载失败或进程中途退出都会留下它。**属主存活由“插入属主权”判定**：进程内认领表（`insLocks`）加 `Storage.ProcessLockRoot()/kline_insert/<sid>_<tf>.lock` 上的 `flock`（`AcquireInsertFileLock`），持有者在整个任务期间占着，进程退出（含被杀）时由操作系统释放，不靠年龄或心跳猜测。TimescaleDB 的标记行同时是租约（`INSERT … ON CONFLICT DO NOTHING`，已有行则认领失败）；QuestDB 的认领只靠属主权（标记是追加的新版本）。恢复 `RecoverOrphanIns(ctx, sid, tf, exs)`：先取得该序列的插入属主权（取不到 = `OrphanBusy`，不碰标记），读标记（无 = `OrphanNone`），按已存行重建范围元数据（非安静缺口改记为无数据，撤销中断任务可能已写下的整段覆盖），再删除标记并释放（`OrphanRecovered`）；多个恢复者中只有取得属主权的一个执行。
  - 重建只记录“确实存储了的行”：读 `[start_ms, stop_ms)` 内已存 bar 时间，按日历（`orm.BarHoles`）求连续运行，只对这些运行写 `has_data=true` 覆盖并刷新更大周期（`UpdateBigHyper`）；中断的写入没存到的部分不记录（包括整段没有行时不写任何覆盖），之后的下载会重新取回。QuestDB 先等 bar 表 WAL 全部应用（`AwaitTableWal`，查 `wal_tables()`）再读；超时返回 `OrphanKept`，标记保留（调用方得到可重试的 `ErrTimeout`/`ErrNotVisible`，`UpdatePendingIns` 只记日志），WAL 挂起是错误。品种未知（目录里没有且调用方未给）同样保留标记。
  - 触发点：(1) 进程启动：`entry` 的 `explicitEntrySession.syncRuntime`（所有带市场的运行时共用的启动步骤）在品种同步后每个会话一次对可写存储调用 `UpdatePendingIns`，存活属主的标记跳过，失败只告警；(2) 下载遇到标记：`awaitPeer` 在属主退出（锁已释放且宽限期内未覆盖）后调用 `RecoverOrphanIns` 接管，再重启下载（最多 `KlineInsertMaxRetry` 次）；别的进程正在恢复（`OrphanBusy`）则继续等待。无标记的正常下载不增加任何往返：认领路径不变，恢复读取只在认领失败或属主退出之后发生。QuestDB 的认领不检查旧标记，下一次认领追加的新版本会取代孤立标记；这一范围的覆盖元数据不会被记录，但行已在表里，之后的下载按缺口重新取回，启动恢复与 `awaitPeer` 接管则会记录它们。
- K 线读取：`series.Store.Read(ctx, ReadRequest)`（orm/series/ohlcv_series.go；`Raw` 跳过覆盖策略，`Order` 选方向）；非存储周期（4h/8h/3d 等，`IsStoredKlineTimeframe` 为假）由 `queryHyper`（orm/series/kline.go，经 `orm.ResolveBarTable` 选表）与 `GetSubTf`（orm/kline.go）取最近的整除子周期并在读取时重采样。重采样需要完整 OHLCV，因此 `readStored`/`querySeriesBatchFieldsRaw` 在聚合周期上把投影补全为 open/high/low/close/volume，结束后去掉未请求的列（`aggregationQueryFields`/`projectSeriesFields`）；`ValidateKlineTimeframe` 校验周期能否由已存周期读取；带覆盖的入口为 `GetSeriesFields`。旧接口 `QueryOHLCV`（kline.go）经 `SeriesToKLines`（ohlcv_series.go）转换。
- 写入 NULL 语义见上文“行情表族”（`BarFamily.WriteValue`）。

### 3. 复权与聚合

- 数据序列路径不改价格：只把 `AdjInfo` 挂到每行的 `Adj` 上（orm/series/ohlcv_series.go）。
- 旧接口复权：`download.GetOHLCV`（已标记弃用）经 `series.GetSeries` → `SeriesToKLines` 返回分段与原始价 K 线，由调用方再调 `ApplyAdj`；`GetAdjs`（`getAdjs`）单独返回因子线的分段。`ApplyAdj(adjs, klines, adj, cutEnd, limit)` 由分段的 `Factor/Share` 计算比例：前复权以**传入的最后一根 bar** 为锚点（该 bar 等于原始价），后复权价格乘 `Factor`、成交量除以 `Share`；不改写入参的 bar 与分段。`AdjInfo.Apply` 用分段自带比例（前复权 `CumFactor/VolFactor`，后复权 `Factor`、`1/Share`）。
- feeder 复权（data 侧，`data/feeder_adjust.go`）：按市场的 `adjust`（none/pre/post，默认 pre）在 bar 进入 feeder 时用 `FactorLine.Adjust` 调整，比例为 1 的行原样返回（无拷贝、无分配）；被调整的行是拷贝，字段按类别换算（价格类 × 价格比，数量类 × 股本比，金额类与其余字段不变；类别来自 `BarField.Adj` 与 `RegisterFieldAdjRule`），`Values["factor"]` 记录已应用的价格比。因子变化时的事件、价位换算与预热重放见 04_strategy_runtime §6a。
- 下载后同步：`downloadRun.fetchAndPublish`（orm/download/kdata.go）在 `publishDownloaded` 成功且有新写入的行时调用 `syncAdjustmentsAfterDownload`（先执行 `syncRollsAfterDownload`）：场所具备 `CorpActionFetcher` 或 `AdjFactorFetcher` 能力时对该品种执行 `SyncAdjustments`（每品种至多每 6 小时一次，失败只记日志并由下次下载重试；连续合约与无能力的场所不请求）。
- 聚合规则：`seriesAggRule`（orm/series.go）。OHLC 序列源（`IsOHLCSeriesSource`：`kline`、`mark_kline`、`index_kline`、`premium_kline`）默认规则取自表族列定义（open=first、high=max、low=min、close=last，volume/quote/buy_volume/trade_num/amount=sum，pre_close/pre_settle=first，limit_up/limit_down/oi/settle/yield/accrued=last），其他字段 last；非 `kline` 的价格指数源不经过区分成交量的 `mergeOHLCVCore`，从而保留无成交量与负基差极值。`Instrument.AggRules`（JSON）可覆盖；`orm.RegisterFieldAggRule` 为指定字段注册默认规则（内置 `oi`、`oi_value`、`top_ls_pos_ratio`、`top_ls_acc_ratio`、`global_ls_ratio`、`taker_ls_vol_ratio` 均注册为 `last`）；`orm.RegisterAggRule` 可注册自定义聚合函数；未配置或非法默认 last。
- OHLCV 合并：`mergeOHLCVCore`（orm/ohlcv_series.go）的开高低收规则见上文“聚合”（只取有成交的源行，整桶无成交取全部）；仍未闭合的末桶总是保留（逐根输入时开头无成交不丢桶）；扩展字段由 `mergeOHLCVExtraFields` 对整桶聚合。

#### 复权因子与公司行为

K 线只存原始价；复权全部由因子线在读取后计算。

**表**（两端列一致，QuestDB 为追加版本表）：

| 表 | 列 | 键 / 写入 |
| --- | --- | --- |
| `adj_factors`（PG） | `sid, sub_id, start_ms, factor, share` | 唯一键 `(sid, sub_id, start_ms)`；事务内写入 |
| `adj_factors_q`（QuestDB） | `ts, sid, sub_id, start_ms, factor, share, is_deleted` | `LATEST BY sid, sub_id, start_ms`；属于压缩表登记（`storage.CompactMeta(table)` 非空） |
| `corp_action`（PG） | `sid, ex_ms, type, ratio, cash, currency, pay_ms, is_deleted` | 主键 `(sid, ex_ms, type)`；事务内 upsert |
| `corp_action_q`（QuestDB） | `ts, sid, ex_ms, type, ratio, cash, currency, pay_ms, is_deleted` | `LATEST BY sid, ex_ms, type`；登记在 `storage.VersionedMetaTables`，不压缩（数据量小，历史版本即数据源修订记录） |

迁移：QuestDB version 9、PostgreSQL version 14 增加 `share` 列与 `corp_action` 表，并清空因子表（旧行是相邻段比值，含义不同，须重新同步或重算）。

**因子含义**：`factor` 是累计**后复权**因子，`share` 是累计股本因子，均在 `start_ms` 起生效，首个点之前为 1。后复权价 = 原始价 × `factor`，后复权量 = 原始量 ÷ `share`；以 T 为锚的前复权价 = 原始价 × `factor(t)/factor(T)`，量 = 原始量 × `share(T)/share(t)`。
- 股票等普通品种：`sub_id = 0`，只追加。`AppendAdjFactors` 只写晚于最新已存点的点；与已存点不一致（相对误差 > `StorageOptions.Adjust.ConflictTolerance`，默认 1e-6）或落在已存点之前的点不写入，在 `AdjAppendResult.Conflicts` 返回并记日志。
- 连续合约：`sub_id` = 该段交易的合约 sid，`factor` 同为累计因子（F_i = F_{i-1} / f_i，f_i 为换月日新旧合约价比 新/旧），`share` 恒为 1；由换月计算器经 `AddAdjFactors`（upsert）写入，`CumulativeRollFactors` 把相邻比值换算为累计因子。`CalcAdjFactors*` 只是把计算委托给交易所能力的钩子。

**换月表**（`orm/roll_rule.go`、`orm/roll/roll_derive.go`、`orm/download/roll_sync.go`）：连续合约（`Instrument.Combined`）的 `adj_factors` 行即换月表，`sub_id` 为该点起使用的合约；读取时逐段取该合约的 K 线，行的 `Adj.Instrument` 为该合约。来源有两种，都只追加、不改写已存点、冲突（相对误差超容差或早于已存点）经 `AdjAppendResult.Conflicts` 返回：
- `SyncRollTable`：由已存各合约日线（成交量、持仓量）按 `RollRule` 推导，QuestDB 与 TimescaleDB 同一套代码。回测/下载路径经 `syncAdjustmentsAfterDownload` 钩子在合约下载后增量运行；实盘/dry_run 该钩子直接返回（`klineRuntimeOptions().Live`，缺数据时的部分同步会写错因子），由行情进程的驱动 `LiveProvider.syncRollTables`（`data/live/live_roll_sync.go`）唯一负责：收盘后 `rollSyncDelayMS`（10 分钟）起，用 `download.LastClosedRollDay`（`orm/download/roll_live.go`，按品种日历取最后一个已收盘的交易日）定日，`download.Store.RollInputGaps` 找出缺该日 1d bar 的活跃合约，经 `DownOHLCV2DB` 补下载（成功但无 bar 视为当日未交易），齐备后调用 `SyncRollTable`；到下一开盘前 1 分钟仍缺则带缺失合约告警后照常同步。驱动无状态可重入，重启后 `catchUpRollTable` 在预热前补齐。
- `SyncRollTableFromVenue`：`venue` 规则，调 `FetchMainContract` 并追加（场所只给当前主力合约，无历史；空表先按本地日线以 `lead` 规则派生）。实盘由 `data/live/live_roll_sync.go` 的 `syncRollTable` 在每个交易日收盘后调用（取该品种所属市场数据场所的 `ContractChainFetcher`，场所不支持则记警告并在下个 tick 重试）；下载钩子对 `venue` 规则只在换月表为空时以 `lead` 规则播种，其后不再追加，回测因此只能用已存的表。
`RollRule`：`lead`（默认，另一合约在成交量与持仓量上都严格领先 `lead_days` 个连续交易日后，在**下一**交易日首个时段切换；不回切到更早到期的合约；持有合约到期/停牌立即替换）、`calendar`（第 `rank` 近的未到期合约）、`venue`；`rank`（1 主力、2 次主力…，`rank>=2` 按日决定）、`expiry_days`（持有合约到期前 N 个交易日也换月）。无前视：D 日的决策在 D+1 首个时段生效——有夜盘的日历取前一晚首个时段；只有日盘的取下一交易日本地零点（1d bar 读数正确）；24x7 取下一个 UTC 零点。价格比沿用因子机制：`factor_new = factor_old × 旧收盘/新收盘`，按 `markets.<label>.adjust` 生效；模型只有乘法，不支持 panama/加法。配置见 `config/roll.go`（`markets.<label>.roll`），策略侧见 `04`§6a、`05`§5b。

**公司行为**（`CorpAction`，类型 `dividend`/`split`/`rights`）：`SaveCorpActions` 幂等 upsert（内容相同不写），`DelCorpActions` 在 QuestDB 写墓碑、在 PG 置 `is_deleted`，`ListCorpActions(sid, startMS, endMS)` 返回 `startMS <= ex_ms < endMS` 的有效行。QuestDB 写入持锁、先等 WAL 应用再读、`reserveMetadataVersions` 分配版本、写后等待可见；等待超时返回错误且保留已写行，不因首次读空而回退。`DelKData` 同时清理该 sid 的因子与公司行为。

**因子线读取**：`adjust.Store.GetFactorLine(ctx, sid)` 返回 `*FactorLine`（无因子为 nil）。缓存挂在查询绑定的 `Catalog` 上：一次读入“有因子的 sid 集合”，无因子的品种只付一次 map 查询；同一 `Catalog` 上的因子写入/删除立即失效缓存；其他进程的写入由新鲜度检查发现——距上次检查超过 `StorageOptions.Adjust.FactorLineTTL`（1 分钟，按 `KlineRuntimeOptions` 的时钟）时比对因子表指纹，变化才重读。回测时钟下只加载一次。`Queries` 必须绑定 `Catalog`，未绑定时返回 `ErrBadConfig`。
`GetSeriesFields*` 对任何有因子线的品种返回分段（行保持原始价，`Adj` 指向所属分段）；只有连续合约（`Combined` 或因子线带 `sub_id`）按合约拼接读取，所需合约不在 `Catalog` 中返回错误。最后一段不受运行时钟截断（`openEndedSegments`）：回测按调用方的结束边界向前读取，换月点之后的合约 K 线在时钟越过换月点之前就必须可读（时钟正是由这些 K 线推进的）；`GetAdjs` 返回的分段仍止于时钟。

**同步**（`orm/download/corp_action_sync.go`，仅按 `venue.Capability` 判断能力，不识别数据源名称）：
- `SyncCorpActions(ctx, q, exchange, ins, sinceMS, untilMS)`：需要 `banexg.CorpActionFetcher`；同一除权日同类型的多条合并为一条（分红相加、拆分比例相乘、配股合并为均价）；未知类型或无效记录跳过并计数；数据源不再列出的行为不删除。
- `SyncAdjFactors(ctx, q, exchange, ins, untilMS)`：增量、只追加，从最新已存点续算。
  - 数据源提供 `banexg.AdjFactorFetcher` 时采用其因子：只用比值，按最新已存点对齐（`F(t) = F_last × v(t)/v(t_last)`），因此数据源改变基准不影响已存线；只存变化日；首次同步时数据源首个值仅当该日有已存公司行为才视为事件，否则为基准。数据源响应不含最新已存日期时回读其全量历史对齐。数据源尚未发布到的除权日进入 `Pending`。
  - 否则由已存公司行为与原始 1d 收盘价推导（`banexg.AdjFactorsFromActions`）：除权日的步长 = 前收 ÷ 理论除权价。前收必须确实是除权日前最后一根日线：前一根 1d bar 存在，且它与除权日之间未下载的区间按日历不含交易时段；否则该日及其后的除权日进入 `Pending`，等数据补齐后再推导，不猜测。
  - `share` 始终来自公司行为。两种来源交叉校验：数据源因子与推导值相对差超过 `AdjCheckTolerance` 记入 `Mismatches`（存数据源值）；与已存点不一致记入 `Conflicts`（保留已存值）。
- `SyncAdjustments` 先同步公司行为再同步因子；公司行为返回 `CodeNotSupport` 而数据源有因子时仅同步因子。网络错误、`CodeNotSupport`、读库失败均原样返回且不改动已存数据。

### 4. 历史补齐（data 侧）

- `EnsureRuntimeSeriesRange` / `ensureSeriesSubsRange`（data/source/series_source.go）逐订阅进入 `ensureSeriesRangeWithRepo`（K 线源在此之前跳过）：数据源实现 `HistoryDownloadController` 且 `AllowHistoryDownload()` 为假（如 `NetDisable` 或 `bt_no_kline_download`）时跳过远端拉取与空覆盖写入，仅读本地已存数据；`event` 周期直接抓取并 `WriteBatch`；数据源实现 `PagedHistorySource` 或设有读取字节预算时走 `ensurePagedSeriesRange`（history_page.go），即 `ReadSourceHistory` 分页、`store.WriteBatch`、`UpdateCoverage`；否则走 `FillMissing`。实现 `TimeFrameSeriesSource` 的多周期数据源按订阅 `TimeFrame` 解析对应 `SeriesInfo` 与分周期物理表；实现 `SubTimeFrameResampleSource` 时若粗周期表本地为空，读取页可由已存细周期完整闭合桶按聚合规则重采样。
- `(*DataSourceCatalog).EnsureSeriesRange(ctx, repo, src, sub, startMS, endMS)`（series_source.go）：校验 source 与 TF、计算缺口、`FetchHistory`、归一化 Sid、写入、更新覆盖。
- 内置 `funding_rate`（data/source/funding_rate_source.go）、`open_interest`（data/source/open_interest_source.go）与 `mark_kline` / `index_kline` / `premium_kline`（data/source/price_kline_source.go）数据源：进程启动时通过 `RegisterDataSourceFactory` 写入进程级静态定义表（只存工厂），`RuntimeCatalogFromRegisteredSources()` 为每个 `Runtime` 构建独立的 `DataSourceCatalog`（实例、状态与订阅归该 Runtime）并绑定 `RuntimeDeps`；支持 `banbot series list` 与 `banbot series down --tables funding_rate,open_interest,premium_kline ...`。每条记录的区间为 `[TimeMS, EndMS)`，仅在闭合时刻 `EndMS` 及之后对回测与因子快照可见。
- 显式补齐 CLI：`banbot series list`、`banbot series down --pairs ... --tables ... --timeframes ... --timestart ... --timeend ...`（`--tables` 按注册的 source 名过滤；`--timeframes` 指定周期，缺省为各源默认周期，多周期源如 `open_interest` 用它下载 15m/1h/1d；点名的源不支持某周期时报错，未点名时跳过该源的该周期）。
- 开发端序列诊断从当前数据源目录解析周期与表。K 线按 `sid` 对应品种的表族选表（`ResolveDiagnosticSeries` 的 `target`，未给 `sid` 时为默认族），schema、覆盖与原值都来自该表；查询物理表类型及可空性，并包含该表上的扩展列。MCP `get_series_schema` 的可选 `sid` 与因子回放的 K 线 schema 指纹（`entry/factor_storage.go:klineSchemaHash`，按周期与订阅品种的表族分别描述）同样经 `ReadBarProjectionSchema` 读取品种所在表族。自定义序列使用注册字段定义，值列可为 NULL。原值查询保留 `DataSeries.Values` 的字段与值，浏览器区分缺失字段、NULL 和空值，并精确保留大整数。
- 区间诊断读取持久化的 `sranges` 或 QuestDB 已可见的 `sranges_q`。页面区分有数据覆盖、已登记的无数据段和未核实段，并标明裁切到前 200 个记录段的结果。事件流不推断连续覆盖。下载调用既有补齐写入器，任务结束表示写入流程完成。QuestDB 的覆盖快照可能仍在等待 WAL 应用。

### 5. 回测回放

- `NewHistProvider`（data/replay/hist_provider.go）→ `SetSeriesSubs`（独立序列建 HistSeriesFeeder）→ `HistProvider.SubWarmPairs` → `FeederSet.SubWarmPairsLocked`（data/feeder_set.go）→ feeder 构造回调（`NewDBSeriesFeeder`）→ `FeederSet.warmJobs` → `SeriesFeeder.WarmTfs`（data/feeder.go）→ `Feeder.getTfKlines`（经 `AutoFetchSeriesWithOptions`）。
- 运行：`LoopMain` → `heapDriver.Drive`（driver_hist.go）→ `RunHistFeedersCore`，按 `GetNextMS` 的最小堆调度；每步 `GetBatch` → `CallNext` → `RunBatch` → `OnNewData`（`ingest`：`adjustIncoming` 复权、子状态合并）→ `onStateOhlcvsWithErr`（先 `Close` 结算桶）→ `FireCallBacks`。
  - 同一 bar 时间的并列项：回测默认哈希序（`bt_bar_order: hash`），键 = `BarPriority(barMS, symbol, bt_bar_order_seed)`，64 位 FNV-1a 加终混，中性、可复现、与输入顺序及品种增删无关；`bt_bar_order: symbol`（`Config.BarOrderSymbol()`）与非回测为品种名升序；再并列按品种名/插入序。
  - 堆项是 `*histFeederHeapItem`，缓存 `ms`（`GetNextMS`）与 `symbol`，只在弹出并推进的那个 feeder 重新读取（`refresh`）；`Less` 只比较缓存的 int64、字符串和 bar 时间级的哈希优先级，不走接口。堆内 feeder 的下一 bar 时间只在自身推进或版本变化重建堆时改变。
- 回测逐 bar 路径的几个不变点：
  - `Feeder.feedMode`（backtest/live/reference/timeRange，加上 `pipeline.Policy` 与 `ownsClock`）首次使用时由 `feederPolicy` 解析并冻结，逐 bar 不查询 `RuntimeDeps`；隔离订阅 = `Policy.Revisable` 且不动共享时钟，feeder 内没有 `isolated` 分支。
  - `Feeder.needEnrich` 用 `klineFieldPlan`（按周期缓存，键为 `engine.State.InfoJobsVersion()` 与 feeder 自身 `SubscriptionFields`）判断是否存在默认 OHLCV 以外的订阅字段：没有则跳过整段库内补列（`EnrichStoredKlineFieldsWithRuntimeDepsAndReader`），有则补列并保持自定义字段与 NULL 语义。
  - `DBSeriesFeeder.RunBatch` 不克隆源 bar（加载器的行只发出一次，就地写入 `Ins/Sid/IsWarmUp`，用 `rowBuf` 传入 `onNewData`），每根 bar 只在出口 `fireCallBacks` 克隆一次；`syncSymbolState` 只在 `SetSeek/SubTfs` 调用，不在 `CallNext/RunBatch` 逐 bar 调用。
- 粗周期合成：`SeriesFeeder.ingest`（`OnNewData` 是其布尔包装）对非最小周期状态用源 bar（1h 的整数倍周期用 1h 物理 bar；90m 这类非整数倍用最细周期 bar，`builtFromCoarse`）经 `BarAssembler.Feed` 逐根合成（缺口修复 `FillLacks` → 合并 → `Close` 结算桶与投递游标），回测与实盘共用这一条路径。回测中源 bar 只是延长该状态未闭合的桶时（批量合成 `Policy.BatchSynthesis`：`OHLCVBucketStep` 判定同桶且未收盘，且无历史覆盖规则、非隔离订阅），不立即合成，只记入 assembler 的 `pend`；桶收盘（或换桶、缺口修复）时把 `pend` 与当前 bar 一次传给 `ResampleDataSeriesWithSymbolState`，合并顺序与逐根合成相同，收盘 bar 逐字节一致，未闭合桶的 `WaitBar`/`Latest` 在收盘前不更新。
- 细周期缺数据时由粗周期驱动：`DBSeriesFeeder` 的调度时刻是最细周期加载器与粗粒度加载器（`Feeder.hour`）下一根 bar 结束时刻的较小者。仅当最细周期已存 bar 缺失（中间有洞、起点晚于或终点早于粗周期 bar）时粗周期 bar 才会先到（`CoarseLeads`，只在回测生效）：此时 `GetBatch` 返回 `CoarseBatch`，`CallNext` 不推进最细周期加载器，`RunBatch` 走 `SeriesFeeder.OnCoarseData`，只给由粗粒度加载器合成的状态（≥ 粗周期）喂这根 bar，最细周期及由它合成的状态在该区间没有回调。有因子线的品种先经 `adjustCoarse` 按该 bar 的时间重定锚点（与 `adjustIncoming` 相同的事件与重放）。因此粗周期 bar 始终在自身 `EndMS` 送达，不会等细周期恢复后一次性补发。`refine_tf` 的撮合周期在该区间没有 bar，订单按策略周期的 bar 撮合。
- 独立序列回放：`HistSeriesFeeder.CallNext`（hist_series_feeder.go）→ `source.ReadSeriesStoreOrResample`（data/source/storage_page.go：`SeriesStore.Read`，本地为空时可由已存细周期重采样）。
- 逐笔回放：`TradeFeeder.CallNext`（ws_feeder.go）→ `loadNextBatch` → `WsDataLoader.LoadTrades`（ws_loader.go）。缓存未命中时 `submitTask` → `downloadWorker` → `downloadJob`（归档 URL 经 `venue.BuildArchiveURLForExchange`）→ `SplitBigZip` → 每小时 `.bin`（`writeBinaryTrades`）。

### 6. 实盘接入

- `NewLiveProvider`（data/live/live_provider.go，`deps` 或 `deps.Strategies` 为空时返回错误）→ `NewSeriesWatcher` 创建 SeriesWatcher，随后由 `NewLiveProvider` 挂载 `MakeOnSeriesMsg` / `makeOnTrade` / `makeOnDepth`。多市场 Runtime 中 `newFeeder` 以 sid 对应的 `*orm.Instrument` 为入参，feeder 在构造时绑定其品种所属市场的依赖视图（`deps.For(ins)`）；`HistProvider.downIfNeed` 按 feeder 所属市场的行情场所下载（`FeederDownloadVenues`，无 K 线接口的场所跳过）；`isolateSubscriptionDeps` 在多市场下复制各市场的品种与场所别名并保持市场绑定。时序数据源（资金费率、持仓量、标记/指数/溢价 K 线）与 `ReadSubscriptionPage` 同样按订阅品种的市场取场所。
- 实盘 ingress 并发模型：watcher 在 socket 读循环内联解码帧（`SeriesWatcher.onFrame`），`watcher.OnDataMsg`（`MakeOnSeriesMsg`）把消息投入 `ingress_mailbox.go` 的 mailbox；品种（同 scope+product 的合约与其连续合约共用 worker，否则按 sid）哈希到固定 worker，该 worker 逐条处理（装配、闸门、feeder、`OnDataSeries`），goroutine 数恒定，同品种严格按到达顺序。背压显式：mailbox 满时已收盘 bar 的生产者（读循环）等待（TCP 背压，每 5 秒告警），未收盘 bar 的更新直接丢弃并计数（`IngressDropped`，限频告警），不重排。连续合约来自另一 worker 的投递经转发队列（非阻塞，避免互相等待死锁）。`Close` 停止接纳，`Join` 先排空已接纳消息再结束 worker；运行时取消后 worker 只释放不处理。
- 消息处理：watcher 只解码、按 sid 与身份路由并带上来源流（`SeriesMsg.Stream`），不聚合；`MakeOnSeriesMsg` → `submitSeries` 入 mailbox → 所属 worker 的 `processIngress` → `ingestSeries` → `assembleSource`（live_ingress.go，爬虫 `ohlcv` 流的 1m 源 bar 经 `BarAssembler` 装配成订阅最细周期的 bar；它在 revision 准入与库内补列之前，因为二者都以订阅周期的 bar 为单位）→ `seriesTargets` → `deliverSeries` → `OpenBarGate.Admit`（更新间隔小于周期时的近似完成，仅实盘）→ `runHandler`（设有订阅 sink 时先 `acceptRevisionRows`）→ `onNewData`（与回测同一函数）→ `OnDataSeries`。回测与实盘对同一源 bar 流产出相同的闭合 bar，由 `TestBacktestAndLiveEmitTheSameClosedBars` 随机验证（缺口、部分桶、时段日历、24x7）；已闭合或一次喂入中间的桶，成交量为 0 且源 bar 很少时不保留（`keepOHLCVBucket`），该判定依赖一次喂入的 bar 数。
- 订阅安装（`SubscriptionInstallation` 状态机）：`InstallLivePlan` / `PrepareLivePlan` → `prepareLivePlan`（Planned）：每个源建 group，`begin`（→Warming）后托管源调 `SubscribeManaged`，其余源以 goroutine 调 `SubscribeLive`。随后 `warmupLive` 读闭合历史（`verifiedLiveWarmup` 校验边界与连续性），`verify`（`warmupReady` + `validateSources`，→Verified），`activate`（→Active）冲刷 pending；`Stop` 在任一状态进入 Closed（终态）。sink 在所属方关停、拒收数据时返回 `ErrIntakeStopped`（包装 `context.Canceled`），安装不把它记为源失败。`advance` 只允许相邻的前进，`activate`/`CommitPrepared` 要求 Verified。隔离订阅是独立的 provider（独立的 `FeederSet`、装配器与 ingress），其 feeder 以 `Policy.Revisable` 运行。
- 代际隔离：`NewGeneration`（data/live/live_generation.go）；有 kline 时必须由 `generationFactory` 返回独立 provider。`PrepareSubscriptionPlan` → `configureSubscriptionIngress` → `isolateSubscriptionDeps` → `StartSubscriptionLoop`。

### 7. 爬虫采集（LiveSpider）

- `RunLiveSpider`（data/spider/spider.go）→ `prepareLiveSpider`：storage Prepare → startup → `consumeSeriesWriteQ` 与 `monitorSubscriptions`。
- `RunLiveSpider` 在所属 runtime 的上下文取消时主动 `Stop` spider（关闭监听器），否则 `RunForever` 停在 `Accept` 上，`hub`/`spider` 进程不会响应 SIGINT/SIGTERM。
- 客户端 `watch_pairs` / `unwatch_pairs`：`makeInitConn` → `getMiner` → `newMiner`（均在 spider.go）。`Miner.SubPairs` 分发到 `loopKLines`（首轮立即执行，之后每分钟收盘后固定延迟 `klineLoopLagMS`=2s 调 `FetchOHLCV`，与 spider 启动秒数无关；`klineLoopLimit` 只请求缺失的已收盘 bar 加未完成的一根，缺口超过 `klineLoopMaxLimit`=99 根时传 0 用交易所默认分页，避免按分页大小计权的限流拖慢整批）、`watchKLines`、`watchTrades`、`watchOdBooks`、`watchPrices`（后四者在 stream.go）。
- 1m 轮询按日历空转：`fetchLoopKlinesAt` 每轮用 `klineLoopDue(cal, now, expect, tf)` 过滤，只有日历期望的已收盘 bar 尚未入库的品种才请求交易所（开盘前、午休、收盘后、周末、节假日、半日市下午都不请求；全天候品种每轮都请求）；`ExpectMS` 用 `Grid.Next` 推进，`klineLoopLimit` 按交易 bar 计数。新订阅品种先 `EnsureCalendars`，`extendCalendars` 每小时滚动日历范围。
- K 线：`sidMap` / `writeQ`（`LiveSpider` 字段）→ `consumeSeriesWriteQ` → `trySaveSeries`（series_save.go）→ `observeClosedSeries`（spider_feed.go）→ `PublishSeries`（入库后广播）。每轮轮询并行 `FetchOHLCV` 的上限 `klineParallelNum=6`；写入由 `consumeSeriesWriteQ(5)` 的 5 个 worker 消费，writeQ 容量 9999。
- 主表同步：`getMiner` 新建 miner 后 `Miner.init` 经 `Miner.syncInstruments` 调 `Catalog.SyncMarkets`（市场为 `market.MarketsOf(miner 的会话)`，即该会话市场类型下不加过滤的全部品种；市场表由该共用路径加载）刷新品种主表（新增、事实变化写新版本、别名、下架、清除过期下架时间、补齐无事实的品种），发生写入时以 `instruments synced` 日志输出，失败只记日志。同步范围由 `catalog.LiveSyncOptions` 限定：`Markets` = `exchange.GetCurMarkets()`（当前市场类型的可交易市场），`Covers` 只判定 `market.MarketTypeOf(kind, inverse)` 等于当前市场类型、且“在该集合内”或“整张市场表里已不存在”的品种，场所仍返回但不在集合内的（停牌、其他市场/合约类型）不动；回测/数据模式（可能读历史市场快照）、按品种加载市场的场所（`banexg.SymbolScopedMarketLoader`）、市场表为空时不做这种刷新，只执行补齐（新增未知品种、补齐无事实的品种）。`Miner.SubPairs` 与 `LiveSpider.PinClosedFeed` 经 `download.EnsureCurSymbolsWithRuntimeConfig` 按场所市场登记品种（含事实与场所别名）。
- 启动时（`prepareLiveSpider`）调用 `EnsureTimescaleCompressionWithStorage`（orm/series/pg_compression.go），随后调用 `purgeSpiderKlineUn`。

### 8. 修正（revision）

- 上游调用 `LiveProvider.RememberSeriesRevision`（data/live/live_revision.go）登记 `(stream, start, end, closed)` 的版本，账本容量为 `2*numTACache*streams`。
- 新行经 `acceptRevisionRows` 判断迟到或修正：修正需要 Revision、SourceVersion、EventTime；版本回退的行丢弃；身份改变报错；粗粒度周期修正直接拒绝。

### 9. QuestDB 写后读、表替换与恢复标记

本节是这组规则的唯一出处，其他章节只链接到这里。QuestDB 的 WAL 表是“写后读”异步模型：`INSERT`、`CREATE TABLE ... AS`、`ALTER`、`RENAME` 成功返回只表示已进入 WAL，随后的读取可能还看不到。TimescaleDB 的写入在事务提交后立即可读，下列等待在 `PgBackend` 上是空操作（`BeginWrite`/`AwaitVersion`/`ReadLock`），表替换与恢复意图只存在于 QuestDB；两端的调用代码相同，差异都在 `backend*.go`。

**规则**

1. 依赖写入结果的逻辑，先等预期的行、时间戳、范围或记录数可见，再继续。
2. 一次空读或旧读不是证据：不据此回退、重写、清理或做任何破坏性操作。先读后写的规划在读之前等待该表 WAL 应用完毕（`storage.WaitForQuestWalApplied`，查 `wal_tables()`），WAL 挂起或等待超时即报错，不基于可能过期的读取做规划。
3. `DROP`/`RENAME`（表替换）之前验证替换表等于预期快照；没有通过校验的表不删除。
4. 可见性等待超时返回可重试的错误，已写入的行与恢复标记原样保留，水位与覆盖不推进；不因首次读空清除恢复状态。
5. 同进程内对元数据表写后紧接着读，用定向的可见性等待、进程内缓存或锁，不用盲目的重试循环。

**可见性等待（`qdbx.Visibility`）**

- 入口：`Storage.Visibility()`（窗口由 `StorageOptions.Visibility` 配置），句柄封装 `Queries.WaitRead/WaitSeries/WaitGrace`（`orm/storage/kline_visibility.go`）。
- 窗口（固定间隔轮询）：读写后读 3s / 50ms（`Read()`）；序列维护 5s / 50ms（`Series()`）；K 线插入可见性 30s / 50ms（`Grace()`，覆盖区间等待与写后行等待共用）；压缩/快照校验 30s / 100ms（`Verify()`）。
- 结果：窗口到期且条件仍不满足时 `Await/WaitRows/WaitTimestamp/WaitSchema` 返回 `*qdbx.TimeoutError`（`Recoverable()==true`，`qdbx.IsRecoverable`）；查询错误与 ctx 取消原样返回，不当作超时。
- 上层错误：可见性超时一律用 `orm.NotVisibleErr`（`ErrDbReadFail`）/`orm.NotVisibleTimeoutErr`（`ErrTimeout`）构造，调用方用 `storage.IsNotVisible` 判断“保留恢复标记”。K 线行等待超时时若 `wal_tables()` 显示该表 WAL 已挂起，返回带 `ALTER TABLE ... RESUME WAL` 提示的 `ErrDbReadFail`（等待更久无济于事）。

**表替换（`qdbx.Swapper`）**

- 使用者：压缩（`Storage.maintainCompactTable` → `execCompactLocked`，orm/storage/compact.go）、通用序列删除后的表重写（`rewriteQuestSeriesTableLocked`，orm/series/series_repo.go）、K 线按 sid 删除（`delBarTableSidsQuest`，orm/series/kline.go）。后两者经 `Queries.VerifyQuestRewriteTableSnapshot` 与 `ReplaceVerifiedQuestTable`（orm/storage/quest_rewrite.go，把 `SwapError` 映射为 `ErrDb*`）。
- 步骤（以压缩为例）：CTAS 建临时表 → `WaitCompactVisibleCount`（`Visibility.WaitRows`）等临时表行数可见 → `VerifyCompactSnapshot` 轮询校验临时表等于预期的压缩快照→ `Swapper.Verify`：先对账该表未完成的替换（`Reconcile`），再校验源表仍等于建临时表时的快照，失败只丢临时表、不碰源表 → `Swapper.Replace(VerifiedPlan)`：写恢复意图（`IntentStore.Save`）→ RENAME 源为 backup → RENAME 临时表为源 → 校验激活后的表 → DROP backup → 清除意图。
- 类型保证：`Replace` 只接受 `Verify` 产出的 `VerifiedPlan`（零值被拒绝），DROP/RENAME 在类型上无法绕过快照校验。
- 失败处理：任一步失败按阶段回滚并返回 `SwapError{Stage, ReadFailure}`（`StageReconcile/VerifySource/Intent/Rename/Activate/VerifyActivated/Cleanup`）。意图写不进去则不做任何 RENAME；激活失败或激活后校验失败把 backup 改回源表；恢复、临时表清理或 backup 删除失败时保留恢复意图。恢复用的 ctx 脱离调用方取消（`recoveryContext`，5 秒）。

**恢复意图与对账（`Swapper.Reconcile`）**

恢复意图（`qdbx.Intent`：source/temp/backup 表名与预期快照）由 `FileIntentStore` 存为 `<Storage.ProcessLockRoot()>/<table>.swap.json`（`ProcessLockRoot` = `os.TempDir()/banbot/compact/<identity 的 sha256>`，与表租约同根）；单元测试用 `MemIntentStore`。压缩维护、WAL 检查与每次 `Verify` 之前都先对账。`Reconcile` 读取意图，检查三张表的存在性，由 `classifySwapState` 归类，每个分支都先校验将保留或将成为源的那张表，再 DROP/RENAME：

| 存在的表 | 处理 |
|---|---|
| source + temp | 尚未改名：源表通过快照校验后删临时表 |
| temp + backup | 临时表通过校验则激活并删 backup；否则 backup 通过校验则恢复为源；都不通过则什么都不删 |
| source + backup | 已激活的源表通过校验则删 backup；否则 backup 通过校验时把无效源表改名保留、恢复 backup |
| 只有 backup | 通过校验后恢复为源 |
| 只有 temp | 通过校验后激活 |
| 只有 source | 源表符合新快照或旧快照才清除意图 |
| 三张都在 / 都不在 | 状态不明，返回错误，不动任何表，意图保留 |

**各写入路径的落实**

| 路径 | 等待 | 超时或失败时 |
|---|---|---|
| K 线插入（`Store.Insert`、`InsertKLines*`） | 先写插入任务标记 `ins_kline_q`，写入后等覆盖区间与写后行可见（`Grace()`） | `ErrTimeout`，标记保留；`recoverPendingIns` 先等 bar 表 WAL 应用完毕（`AwaitTableWal`）才读已存行，超时保留标记并返回 `OrphanKept`。其他进程的插入由 `awaitPeer` 等待，超时不动属主的标记，属主退出后接管恢复（§下“插入任务标记的恢复”） |
| 通用序列写入与覆盖（`SeriesStore`） | `waitForQuestSeriesVisible`（先等该表 WAL 应用，再等待写入的行读回一致）、覆盖记录可见 | 返回错误，不清除任何状态，调用方保留自己的恢复状态 |
| 品种新增（`AddInstruments`） | 先写 pending 恢复标记文件，INSERT 后等行可见 | `ErrTimeout`，标记与 SID 预留保留，之后的调用对账、回放（见 §10） |
| 主表版本、别名、规则历史、显示名 | 等写入的版本时间戳可见 | 返回错误，已写版本保留，不回退 |
| 版本化元数据表（`storage.VersionedTable`：corp_action、membership、membership_sync、calendar_day/cov、adj_factors） | `BeginWrite` 等 WAL 应用后再读现状做计划；写后 `AwaitVersion` 等最后一个版本可见 | 可重试的 `ErrDbReadFail`，版本保留；日历覆盖、成员水位不推进（见 §11、§13） |
| 基本面（`SaveFinReports`/`SyncFinReports`） | 先等 WAL 应用再规划，写后轮询最后一行 | 返回错误，已写行保留，覆盖水位不推进（见 §12） |
| 表族补齐缺口（`bar_enrich:<kind>`） | 缺口记录、回写列读回比对 | 缺口保留（见“行情表族”） |
| 迁移（`kline_*` → `bar_crypto_*` 钩子、`ALTER`/`INSERT` 步骤、版本标记） | 源表 WAL 应用与行数快照、目标表与快照一致、`sranges_q` 改写可见、`max(version)` 可见 | 不记录版本，下次启动重试；目标表有数据时报错且不删除任何东西 |
| 迁移计划的行数探测（`PlanMigrations`） | 先等 WAL 应用再数行 | 行数未知，按“有数据”处理，闸门保持 |

**回归测试**（改动上述任一路径都要带对应的超时/轮询路径或删除前验证路径的回归测试）

| 覆盖 | 测试 |
|---|---|
| 等待原语的轮询、超时可恢复、查询错误与取消原样返回 | `orm/qdbx/visibility_test.go`：`TestWaitRowsPollsUntilWantedCount`、`TestWaitRowsTimeoutIsRecoverableAndReportsCount`、`TestWaitTimestampTimeoutIsRecoverable`、`TestWaitSchemaPollsUntilColumnAppears`、`TestAwaitTimeoutIsRecoverable`、`TestRecoverableMarkerOnlyOnTimeouts`、`TestAwaitReturnsCheckErrorUnchangedAndStopsWaiting` |
| 快照校验 | `orm/qdbx/snapshot_test.go`：`TestVerifyCountsPollsUntilExpected`、`TestVerifyCountsRejectsSameTotalWrongDistribution` |
| 删除/改名前验证、回滚与意图保留 | `orm/qdbx/swap_test.go`：`TestSwapperVerifyMismatchDropsOnlyTempAndLeavesNoIntent`、`TestSwapperReplaceRefusesZeroValueVerifiedPlan`、`TestReplaceRejectsChangedSourceBeforeRename`、`TestReplaceDropsBackupOnlyAfterValidation`、`TestReplaceRestoresBackupWhenFinalValidationFails`、`TestSwapperReplaceIntentSaveFailureNeverRenames`、`TestSwapperReplaceBackupDropFailureKeepsIntent` |
| 对账的全部状态 | `orm/qdbx/swap_test.go`：`TestSwapperReconcileMatrix`、`TestSwapperReconcileFailedDropKeepsIntent`；`orm/qdbx/swap_state_test.go`：`TestClassifySwapState`、`TestSwapperReconcileNeverDestroysWhenNothingVerifies` |
| 压缩 | `orm/storage/compact_test.go`：`TestWaitCompactVisibleCountWaitsForWalVisibility`、`TestWaitCompactVisibleCountFailsOnPermanentMismatch`、`TestExecCompactAbortsWhenSourceChanges`、`TestExecCompactRestoresSourceWhenActivationFails`、`TestReplaceVerifiedCompactTablePersistsIntentBeforeRename`、`TestReconcileQuestRewriteSwapCrashBoundaries`、`TestCompactMaintenanceReconcilesBeforeReadingMissingSource`；`orm/storage/rewrite_abort_test.go`：`TestAbortQuestRewritePreservesIntentUntilCleanupSucceeds` |
| 迁移钩子与建库 | `orm/storage/bar_migration_test.go`：`TestQuestBarMigrationSourceWalTimeoutLeavesEverythingRetryable`、`TestQuestBarMigrationRenameVisibilityTimeout`、`TestQuestBarMigrationReplacesVerifiedEmptyTarget`、`TestQuestBarMigrationCoverageRewriteWaitsAndTimesOut`、`TestQuestMigrationWaitsForAlterToApply`、`TestQuestInstrumentCarryOverWaitsForItsWal`；`orm/storage/schema_lock_test.go`：`TestQuestSchemaVersionVisibilityWait`；`orm/storage/migration_plan_test.go`：`TestQuestPlanCountWaitsForWalAndTimeoutKeepsTheGate` |
| K 线与序列 | `orm/series/questdb_visibility_test.go`：`TestWaitForQuestKlineWindowVisiblePolls`、`TestWaitForQuestKlineWindowVisibleTimesOut`、`TestWaitForQuestKlineRangeVisibleTimeoutKeepsPending`、`TestWaitForQuestKlineCoverageVisibleTimeoutIsRetryable`、`TestWaitForQuestKlineTimestampVisibleReportsSuspendedWal`、`orm/series/pending_recovery_test.go`：`TestRecoverOrphanInsQuestKeepsMarkerOnVisibilityTimeout`、`TestRecoverOrphanInsQuestRecoversWhenWalApplied`、`TestRecoverOrphanInsQuestSuspendedWalFails`、`TestUpdatePendingInsKeepsInvisibleMarker`；`orm/download/pending_recovery_realdb_test.go`：`TestRealDBPendingInsRecovery{Quest,Timescale}`；`orm/series/series_repo_visible_plan_test.go`：`TestWaitForQuestSeriesVisibleTimesOutWithoutWriting`、`TestWaitForQuestSeriesVisibleStopsWhenWalNotApplied`；`orm/series/bar_family_io_test.go`：`TestDelKLinesRunsPerFamilyAndVerifiesBeforeSwap`；`orm/series/kline_insert_lock_test.go`：`TestDelInsKlineFailureReleasesLeaseButKeepsMarker`；`orm/series/srange_plan_test.go`：`TestUpdateSRangesQuestReadFailureWritesNothing`；`orm/series/bar_enrich_gap_test.go`：`TestConfirmBarEnrichGapTimeoutKeepsRecord`、`TestRetryBarEnrichGapsQuestUpdateNotVisibleKeepsGap` |
| 下载等待其他进程 | `orm/download/peer_insert_test.go`：`TestAwaitPeerPollsUntilTheRangeIsCovered`、`TestAwaitPeerTimeoutKeepsTheMarker`、`TestAwaitPeerOwnerExit`、`TestAwaitPeerReadFailure` |
| 品种主表与恢复标记 | `orm/catalog/instrument_store_test.go`：`TestAddInstrumentsQuestVisibilityTimeoutKeepsRecoveryMarker`、`TestUpdateInstrumentQuestVisibilityTimeoutKeepsWrittenVersion`、`TestSaveAliasesQuestVisibilityTimeoutKeepsWrittenRows`；`orm/catalog/exsymbol_recovery_test.go`：`TestAddSymbolsHardVisibilityFailureKeepsRecoveryMarker`、`TestAddSymbolsRetryReconcilesWhenMarkerBecomesVisible`；`orm/catalog/pub_meta_registry_timeout_test.go`：`TestAddSymbolsQuestDBRegistryVisibilityTimeoutKeepsMarkers`；`orm/catalog/instrument_complete_test.go`：`TestCompleteInstrumentsQuestVisibilityTimeoutKeepsWrittenVersions`；`orm/catalog/rule_history_test.go`：`TestImportRuleVersionsQuestWaitsForVisibility`；`orm/catalog/marker_rewrite_test.go`：`TestRewriteMarkerWithoutRows` |
| 版本化元数据、基本面、日历、成员 | `orm/adjust/corp_action_store_test.go`：`TestSaveCorpActionsQuestVisibilityTimeoutKeepsRowsAndRetryWritesNothing`；`orm/adjust/adj_factor_store_test.go`：`TestAdjFactorWritesQuestVisibilityTimeoutKeepsRows`；`orm/adjust/versioned_table_adj_test.go`：`TestVersionedTableWriteManyAwaitsEveryScope`；`orm/fin/fin_visibility_test.go`：`TestSaveFinReportsQuestVisibilityTimeoutKeepsWrittenRows`、`TestSyncFinReportsQuestVisibilityTimeoutKeepsWatermark`；`orm/calendarstore/calendar_store_test.go`：`TestSaveCalendarQuestDayVisibilityTimeoutDoesNotAdvanceCoverage`、`TestSaveCalendarQuestCoverageVisibilityTimeoutIsRetryable`、`TestSaveCalendarQuestWaitsForAppliedWalBeforePlanning`；`orm/refdata/membership_test.go`：`TestSaveMembershipsQuestVisibilityTimeoutKeepsRowsAndRetryWritesNothing`、`TestSyncMembershipQuestTimeoutKeepsRowsAndTheOldWatermark` |

### 10. SID 与证券主表

**模型**（orm/instrument.go）

- `orm.Instrument` 是证券主表的一个版本。身份为 `(Scope, Symbol)`（`Key()` = `scope:symbol`）：上市品种的 `Scope` 是上市交易所的 ISO 10383 MIC，其余（场外、加密、自定义数据）是场所 ID，自定义/抽象品种用 `orm.ScopeCustom`（`custom`）。同一上市品种经多个场所访问仍是一个 `Instrument`、一个 sid；各场所自己的写法放在 `SymbolAlias`。
- 字段：`ID`（sid，每个 `(Scope, Symbol)` 只分配一次）、`Ver`（版本生效时间，UTC 微秒，0 = 尚未落库）；`Asset`（banexg `Asset*`，空按 `crypto`）、`Kind`（`KindSpot/KindPerp/KindFuture/KindOption`，空按 `spot`）、`Inverse`、`Product`、`Base/Quote/Settle`（币种是字段，不从符号解析）；`Multiplier/Tick/TickLadder/Lot/MinQty/Fractional/MarginRate/MaxLeverage/Maker/Taker`；`ListMs/DelistMs/Expiry/Strike/OptType/UnderlyingSid`；`CalendarID/TZ/Status/RuleOverrides/Combined/AggRules`；`Rules`（`InsRules`）、`Fees`（`InsFees`）、`Margin`（`rule.SpecMargin`）三个 JSON 列承载没有独立列的 `rule.Spec` 事实。`rule.Spec` 的全部事实都落库，`Instrument.Spec()` 还原出的结果与构建它的 `rulemap.RuleSpec` 相同（另把 `RuleOverrides` 解析为 `Spec.Override`）。
- `NewInstrument(venueID, info, market)` 由场所的 `banexg.Market` 构建（`rulemap.RuleSpec` 给出 scope 与规则事实，`calendarsync.CalendarRefOf` 给出 `CalendarID/TZ`，`info` 为 nil 时不推导日历）；`ID/Ver` 未设置。
- banexg 的市场类型字符串（spot/linear/inverse/option）只是 `Kind/Inverse` 的派生值，仅在 banexg 边界用 `market.MarketTypeOf(kind, inverse)`，不落库；其余代码用 `Asset/Kind/Inverse/IsContract()`。`Catalog.MarketLabel(ins)` 返回品种所属市场标签（不属于任何市场为空）。
- `SymbolAlias{Sid, Source, RawID, StartMs, EndMs}`：某个来源对品种的写法在 `[StartMs, EndMs)`（`EndMs=0` 为未结束）内指向的 sid。场所别名以场所 ID 为 `Source`、场所的 banexg 符号为 `RawID`；其它来源（数据商代码、改名、代码复用）自行命名。

**表**（DDL 在 `orm/storage/sql/qdb_migrations.sql` version 6 与 `pg_migrations.sql` version 11；列清单 `orm.InstrumentColumns` 两端共用）

| 后端 | 表 | 说明 |
|---|---|---|
| QuestDB | `instrument_q` | 保存每个版本 `(sid, ts)`，`DEDUP UPSERT KEYS(sid, ts)`，按 `LATEST BY sid` 读当前版本，`is_deleted` 行是墓碑。WAL 表；不登记为压缩表（`storage.CompactMeta` 为空），永不压缩（旧版本就是回测读取的历史）。它与 `symbol_alias_q` 登记在 `storage.VersionedMetaTables`，`storage.IsVersionedTable` 让版本时间戳预留与进程内表租约覆盖它们 |
| QuestDB | `symbol_alias_q` | 按 `(source, raw_id, start_ms)` 追加版本，`LATEST BY source, raw_id, start_ms` 读取，墓碑删除 |
| TimescaleDB | `instrument` | 当前表：`sid` 主键取自序列 `instrument_sid_seq`，`(scope, symbol)` 唯一；`ts` 为版本时间（UTC 微秒） |
| TimescaleDB | `instrument_ver` | 版本历史，主键 `(sid, ts)`，带 `is_deleted` |
| TimescaleDB | `symbol_alias` | 主键 `(source, raw_id, start_ms)`，`sid` 有索引 |

列（除 QuestDB 的 `is_deleted` 外两端一致）：`sid, ts, symbol, scope, asset, kind, inverse, product, base, quote, settle, multiplier, tick, tick_ladder, lot, min_qty, fractional, margin_rate, max_leverage, maker, taker, list_ms, delist_ms, expiry, strike, opt_type, underlying_sid, calendar_id, tz, status, rule_overrides, combined, agg_rules, rules, fees, margin`。JSON 列为空值时存空串；QuestDB 旧行缺失的列读作零值。

**版本与按时点读取**（orm/catalog/instrument_store.go）

- 只有落库事实变化才写新版本：`updateInstrument` 读取已存当前版本，应用修改后以 `SameFacts`（除 `ID/Ver` 外全部字段）比较，相同则不写。`SaveInstrument`、`SetListMS`、`SetAggRules` 都走这条路径，并把新版本发布到 `Catalog`；修改 `(Scope, Symbol)` 时若目标身份已属于另一个 sid 则报错。
- TimescaleDB：`pgUpdateInstrumentSQL` 一条语句同时插入 `instrument_ver` 并替换 `instrument` 当前行，版本号 `max(now, 旧版本+1)`。
- QuestDB：先以可见性等待读出当前版本（品种可能刚新增），新版本取 `storage.Queries.ReserveMetadataVersionsAtRoot`（共享 SID 根下，主表、别名与品种新增共用）预留的严格递增时间戳，插入后发布到目录，并等待该版本时间戳可见才返回；等待超时返回 `ErrDbReadFail`，已写入的行保留，不回退。
- 批量写版本：`CatalogQueries.SaveInstruments(ctx, items)` 为目录已持有的品种各写一个新版本（与目录当前版本 `SameFacts` 的跳过），返回写入数。TimescaleDB 逐条执行 `pgUpdateInstrumentSQL`；QuestDB 为整批预留一段高于全部当前版本的连续时间戳，逐行插入并发布到目录，最后逐个等待版本可见，超时返回错误，已写版本与目录内容保留。
- `DelInstrument`：QuestDB 写墓碑版本；TimescaleDB 删除 `instrument` 当前行并在 `instrument_ver` 写墓碑。sid 不复用。
- `ListInstruments(ctx, scope)`（`scope=""` 为全部）、`ListScopes`、`ListInstrumentsByIDs` 读当前版本；`ListInstrumentVersions(ctx, sid)` 按时间升序返回全部版本（不含墓碑）。
- `ListInstrumentsAt(ctx, scope, atMS)` / `GetInstrumentAt(ctx, sid, atMS)` 返回 `atMS` 时生效的版本：不晚于该毫秒（含该毫秒内写入的微秒版本）的最后一个版本；首个版本晚于 `atMS` 的品种返回其首个版本（主表在第一次见到品种时才知道其事实，这是对更早时点的最佳认知）；在 `atMS` 及之前已删除的品种不返回。
- **历史规则版本**（orm/catalog/rule_history.go、rule_import.go、rule_provider.go）：
  - 版本来源：实盘/爬虫同步 `Catalog.SyncVenue` 对任一落库事实（含 `Rules`/`Fees`/`Margin`，由 `SameFacts` 判定）变化都写一个带生效时间的新版本；回测与数据模式不刷新已存事实。更早的历史只能来自导入：banexg 与交易所接口只给出当前市场表，没有历史规则。
  - 按时点查询：`Catalog.LoadRuleHistory(ctx, RuleHistoryPolicy)` 一次读出全部版本（`listInstrumentVersions`），为每个品种建立按生效时间排序的时间线（跳过墓碑与无事实行 `factless`）；`SetRuleVersions(versions, policy)` 同样建立时间线但不读存储。`RuleSetAt(sid, atMS)` 在时间线上二分取不晚于 `atMS` 的版本，规则集首次使用时编译并缓存在版本上（原子指针），之后查询零分配、不访问存储；无历史、`atMS<=0` 或品种无时间线时退回当前 `RuleSet(sid)`。`RuleSetsOf(sid)` 返回全部规则集（撮合取最细步长），`HasRuleHistory()`。`SetRuleProfiles`（`BindMarkets` 也会调用它）保留已加载历史中的各存储版本，只丢弃已编译的规则集（按新的解析器/profile 惰性重编译），因此无论 `BindMarkets` 发生在 `LoadRuleHistory` 之前还是之后，回测都不会退回按当前规则判断历史行情（回归测试 `TestRuleHistorySurvivesRebinding`）。
  - 最早版本之前：`RuleHistoryPolicy.BeforeFirst`（配置 `bt_rules_before_first`）。`earliest` 沿用最早版本；`relaxed`（默认）在最早版本前插入一个只保留价位/数量步长的版本，去掉 `min_qty`/`min_notional`，或以 `bt_rules_floor_qty`/`bt_rules_floor_notional`（与现值取较小者）为下限。默认取 `relaxed`：回测早于任何已存版本时，把今天才有的更严最小下单额用于历史会拒绝当时合法的小单，与旧版本结果相比失真；步长和价位仍按已知事实取整。`relaxed` 同时不把最早版本的 `status` 套到它之前：状态是版本写入当天的状态（今天已退市的品种当年可以交易），仅当已知 `delist_ms` 时从退市时刻起沿用。
  - 启用条件：`runtime.Runtime.SyncMarkets` 在回测模式、有存储且没有任何行情/交易场所配置 `venues.<v>.market_snapshot`（静态历史市场表）时经 `Runtime.loadRuleHistory`（`runtime/markets.go`，只在目录首次同步时执行，`Runtime.Fork` 与复用同步缓存时不重复）调用 `LoadRuleHistory`，并以 `rule history loaded` 日志输出品种数、有多个版本的品种数（`dated`）与最早版本前的策略。实盘不启用。
  - 离线回测的市场表（`orm/catalog/master_markets.go`）：回测/数据模式、场所未配置 `market_snapshot`、离线（`--net-off` 或场所 `NetDisable`）且场所自己取不到市场表（内存里没有、离线加载也失败）时，`Catalog.LoadMarkets` 由存储的品种主表（`instrument` 当前版本）合成市场表（`UsesStoredMaster`，每个场所+市场类型只判断一次，记在目录上）；场所自己能离线给出市场表（适配器缓存）时仍用它。这是非加密（股票、期货等没有公开市场表的场所）无快照回测的主路径；联网回测仍读场所市场表，快照仍是显式固定输入。合成市场只带主表事实（价位/数量步长、最小量/额、合约乘数、手数、上市/退市、日历与时区、状态），不带适配器私有扩展（`FutureSpec`、`Ext`、费率/保证金规格）；这些事实按 bar 时间走上面的规则历史（`RuleSetAt`），合成表只服务场所会话（精度、限额、`GetMarket`）。`Factless()` 行（只有身份、未经过一次市场同步，`facts_pending`）不进市场表；回测品种里含这样的行时 `SyncMarkets` 返回 `ErrFactsMissing`，错误列出每个品种缺的事实（`quote/settle/tick/calendar_id/tz`，最多 20 条）并提示补事实（先联网同步一次、`instrument import-rules`）或配置快照。`ensureCurSymbolsWithRuntimeConfig` 在该模式用存储的品种行建立目录，不会用合成市场重建身份。
  - 导出快照：`banbot tool market-snapshot --venue V --type spot|linear|inverse|option [--out @相对路径]` 经 `readmodel.Reader.MarketSnapshot` 从同一主表生成快照文件（`@market_snapshot/<venue>_<type>.json`），输出 `sha256`（连同 `markets` 数与 `pending` 缺事实列表）；填入 `venues.<V>.market_snapshot` 与 `market_snapshot_sha256` 即把回测钉在该文件上。导出时带回日历模板（会话/时区），使回测按同一日历 id 解析，模板对不上的品种计入 `pending`（`calendar_template`）。
  - 导入：`ParseRuleVersions(data, format, defaultVenue)` 解析 YAML/CSV 为 `RuleVersionSpec{Venue, Symbol, FromMS, Facts}`，`CatalogQueries.ImportRuleVersions(ctx, specs, dryRun)` 写入历史版本：每行以时间线中前一版本（无前驱取最早已存版本）为基础只覆盖给出的事实；生效时间必须早于该品种当前已存版本（否则拒绝，不改当前行），与前驱事实相同的行跳过，同时间戳的行替换；不触碰当前表与目录。TimescaleDB 用 `pgInsertRuleVersionSQL` 写 `instrument_ver`（`ON CONFLICT (sid, ts) DO UPDATE`）；QuestDB 追加 `instrument_q` 版本并逐行等待该 `(sid, ts)` 可见，超时返回错误且已写行保留。`RuleVersionSpecsFromMarkets` 把 `banexg.MarketHistoryProvider` 返回的历史市场表转为同样的导入行。
  - CLI：`banbot instrument import-rules`，见 [08](08_entry_opt_web_rpc.md)。
- 别名：`ListAliases(ctx, source)`；`CatalogQueries.SaveAliases`/`DelAliases` 按 `(source, raw_id, start_ms)` upsert/删除并发布到目录，目录中已有且未变的别名不写；`EndMs` 非零时必须晚于 `StartMs`。QuestDB 下等待最后写入的版本可见，超时返回错误、行保留。

**内存目录**（`catalog.Catalog`，orm/catalog/symbol_state.go；按时点的规则版本见 rule_history.go）

- 品种目录只存在于各 Runtime 的 `*catalog.Catalog`，没有进程级目录。它同时容纳任意多个 scope 与场所的品种，不拒绝任何身份；缓存的品种是不可变快照（写入方发布新指针，读者保留已取得的指针），发布时规范化（空 `Asset` → `crypto`，空 `Kind` → `spot`）。
- 构造：`NewCatalog()`、`NewCatalogWithAllocator(a)`、`NewCatalogForVenue(venue)`、`NewCatalogWithAllocatorForVenue(a, venue)`、`NewCatalogWithStorage(storage, a, venue)`。默认场所（`Venue()`）只是未绑定市场时 `Resolve(symbol)` 的来源（Runtime 取各市场共同的行情场所 `defaultSymbolVenue`，各市场行情场所不同则为空，不取第一个市场），目录的其余部分与它无关。
- 查找（均不访问存储）：`BySID(sid)`（切片下标）、`Get(scope, symbol)`、`ByAlias(source, rawID)`（未结束的别名，否则最新一条）、`ByAliasAt(source, rawID, atMS)`、`ResolveVenue(venue, symbol)`（先场所别名，再 scope=场所）、`Resolve(symbol)`（即 `Lookup(symbol)`，空字符串市场标签等同未给：已绑定市场时在各市场中查找，没有市场列出或被多个市场列出都是 `ErrInvalidSymbol`，后者须给出市场标签或写成 `label@symbol`；未绑定市场时用默认场所，未设默认场所报 `ErrBadConfig`）、`ResolveExchange(exchange, symbol)`、`ParseShort(venue, short)`（符号或 `ToShort()` 展示名；目录不了解该场所时先 `LoadVenue` 一次）。
- 场所视图：`ListVenue(venue)` / `VenueSymbols(venue)` / `MarketCount(venue)`（scope 为该场所或带该场所别名的品种，`venue` 为空 = 全部）；按配置市场取品种用 `ListMarket(market)`；持有 banexg 会话的调用方用 `ListSession(venue, marketType)`（按 `market.MarketTypeOf` 过滤）；导出工具用 `SelectVenue(venue, selector)`（selector 为市场标签或契约形态 `spot/perp/future/option`）、`VenueOf(ins)`（已绑定市场时取品种所属市场的行情场所；否则默认场所列出该品种则取它，再否则字母序最小的别名来源，最后 scope）、`OnVenue(ins, venue)`、`Aliases(sid)`、`SymbolCount()`。
- 规则与日历：`RuleSet(sid)` 返回解析好的 `*rule.RuleSet`（编译由 `compileRuleSet` 完成：`Instrument.Spec()` + profile + 市场 `rules` 补丁，见 10_rule），每个品种版本首次调用时编译，之后为切片查找；按时点的 `RuleSetAt(sid, atMS)` 见“历史规则版本”，品种换版本后失效；`SetRuleProfiles(resolver, profileOf)` 替换解析器与 profile 选择函数（默认进程级共享的 `catalog.EmbeddedRuleResolver()`（内置 profile 只解析一次，禁止对它 `Load`；需要叠加请自建 `profile.NewResolver()`（`market/rule/profile`）传入）与 `DefaultRuleProfile`：只按资产类别选择（crypto、forex/cfd、bond），不看计价币种，返回空串时 `RuleSet` 报错）；`ResolveRules()` 预热并汇总错误。`CalendarOf(sid)` 返回品种的 `CalendarID/TZ`（没有日历时 `ok=false`）。
- 装载与内存发布：`CatalogQueries.LoadVenue(venue)`（scope 为该场所的品种、该场所的别名及别名指向的品种）、`LoadAll()`；`SetInstruments`（替换内存品种并清空别名，不读写存储）、`Cache`/`CacheChecked`（sid 已缓存为另一身份或该身份已为另一 sid 预留时失败；例外是同一 sid 的更新版本（`Ver` 更大）带着新身份到来且新身份未被别的 sid 占用：这是另一个目录写入的改 scope，条目与 SID reservation 随之迁移，`LoadVenue`/`LoadAll` 因此能跟上）、`SetAliases`/`CacheAlias`。
- 未绑定 `Catalog` 的查询句柄做品种查询时返回 `symbol query requires an explicit symbol state`，未绑定交易所时对齐偏移为 0。显式接收 catalog/exchange 的函数：`EnsureCurSymbolsWithRuntimeConfig*`、`InitListDatesWithExchange`、`series.SyncKlineTFsWithDeps`、`series.CalcAdjFactorsWithExchange`、`archive.ExportKDataWithDeps`/`ImportDataWithDeps`。orm 没有包级默认存储、连接池或默认配置：`Queries` 恒由 `Storage` 创建，K 线运行时选项（`KlineRuntimeOptions`）与交易所由 `WithKlineRuntimeOptions`/`WithExchange` 显式绑定，无 Runtime 的维护命令也经 `OpenStorage` 取得 `Storage`。公开函数要求非 nil `ctx`。

**市场绑定与启动同步**（orm/catalog/catalog_markets.go）

- `BindMarkets(markets)` 把 Runtime 的 `*market.Markets` 挂到目录：品种由 sid 经 `Instrument` 到达其市场上下文，品种的规则 profile 取其市场的 `Profile`（不属于任何市场时回退 `DefaultRuleProfile`，只对 crypto/forex/bond 有值，股票与期货必须由市场指定）。`trader.BindRuntimeDeps` 在目录尚未绑定时用 `deps.Markets` 绑定。
- `InMarket(ins, m)`：市场的某个场所列出该品种，且市场过滤器 `MarketCtx.Accepts(asset, kind, inverse, quote, settle)` 接受它。`MarketOf(ins)` 返回按标签顺序第一个满足条件的市场并按 sid 缓存；nil 表示未绑定市场，或该品种不属于任何市场（自定义序列、配置市场之外的参考品种）。`MarketFor(ins)`/`MarketForSymbol(symbol)` 在此基础上加单市场回退：Runtime 恰有一个市场时，无市场列出的品种由该市场服务；有多个市场时保持 nil，不猜测场所。
- 场所路由：`DataExchange(ins)`、`TradeExchange(ins)`（市场无 broker 或品种不属于任何市场时返回类型错误）、`PaperExchange(ins)`（broker，否则行情场所）、`SymbolExchange(symbol)`、`SymbolPaperExchange(symbol)`，均基于 `MarketFor`。`ResolveIn(m, symbol)`、`ListMarket(m)`、`MarketSymbols(m)` 是按市场的查找与列举。
- 配置品种名解析：`MarketSymbol(m, name, prefer...)` 把配置中的名字变成该市场某个品种的规范代码。名字先按场所品种表与目录中的完整代码查找；否则视为简写（基础币/代码），收集该市场内 `Base` 等于它的品种，按计价币优先顺序（市场 `Quotes`，其后 `prefer`）排序，同一优先级下依次偏好在市、无到期日、结算币等于计价币的品种；无候选报 `... is not an instrument of market ...`，前两名同分报 `... is ambiguous in market ...`。币种取自场所字段，不解析字符串。`FindMarket(name, labels, prefer...)` 在指定标签（空 = 全部）的市场中按标签顺序解析并返回第一个，`FindMarkets` 返回全部；同一名字被两个市场列出不是错误（是两个品种），名字也可写成 `label@name` 指定市场。`ResolveConfigSymbols(cfg)`（被多个市场列出的代码展开为每个市场一条 `label@symbol`）就地改写 `pairs`（全部市场）、`run_policy[].pairs` 与 `pair_params` 的键（该策略的市场），`prefer` 为 `cfg.QuoteCurrencies()`。
- 启动同步：`SyncMarkets(ctx, markets, MarketSyncOptions{Config, DataDir, Core, NowMS})` 是实盘、回测与工具共用的唯一启动同步路径（`runtime.Runtime.SyncMarkets` 调用；爬虫 `Miner.syncInstruments` 以 `market.MarketsOf(会话)` 调用同一方法），按标签顺序处理每个市场并返回逐场所的 `MarketSyncReport`（`Market`、`Venue`、`Role`=data/broker、`Authority`、`Persisted`、`Listed` 与 `SyncReport` 计数）：
  - 每个市场先从行情场所同步：未知品种以场所事实、日历 id 与别名新增。
  - 市场的规则权威是其下单场所，没有 broker 时是行情场所。broker 与行情场所不同时在其后同步，其事实覆盖同一 sid 上行情场所的事实（日历保持行情场所的），此时行情场所只贡献身份与上下架状态（`SyncOptions.KeepFacts`）。
  - 只有实盘运行且场所市场表具有权威性时才刷新已存事实与上下架状态（`SyncVenue`，范围由 `LiveSyncOptions` 限定为该会话当前市场类型的可交易市场）。回测、数据运行、离线运行、使用已配置市场快照的运行、按品种加载市场表的场所或市场表为空时，先装载主表已知的该场所品种（`loadVenueMaster`），不替换任何已存事实。
  - 补齐（`completeVenueMaster`，instrument_complete.go）在所有运行模式下执行，只填主表缺的内容，用的是本次运行加载到的场所市场表：
    - 主表未知的本市场品种以场所事实与别名新增（实盘由 `SyncVenue` 新增，这里不重复）。新库上的回测、`kline down` 因此能解析配置的品种名。
    - 无事实的品种（`Instrument.factless`：只有身份、币种与上下架状态，即从旧目录迁移来的行）若在市场表中，按 `mergeVenueFacts` 写入场所事实的新版本，主表拥有的字段保留（规则同下文“场所同步”）；目标身份已属于另一个 sid 的跳过并记 WARN。
    - 无事实且市场表已不再列出的品种（已下架）由 `symbolCurrencies` 从代码推导 base/quote/settle 并写新版本：优先用场所适配器自己的解析能力，否则按 banexg 统一代码格式（`venue.ResolveRuntimePriceSymbol`）；合约代码未写结算币时，正向取计价币、反向取基础币。`DelistMs` 不变，规则事实仍为空（由 profile 兜底）。此后该品种属于其市场，已存历史可以回放；市场表再次列出它时（如市场快照）补上场所事实。
    - 已有事实的品种不动；只给主表里确有该场所记录（scope 为该场所或有其别名）的品种写版本，运行时仅缓存而未入库的品种不在此创建。写入计入 `SyncReport.Added`/`Completed`，发生写入时 `Persisted=true` 并输出 `instrument master completed` 日志。QuestDB 上经 `SaveInstruments` 等待写入版本可见，超时返回错误、已写版本保留，下次运行读到完整行后不再写。
  - 事实已入库后，离线运行（无市场表）只读主表即可解析品种与规则。目录没有存储时把场所品种登记在内存中。
  - 只处理市场过滤器接受的品种。

**写入入口**（均在 orm/catalog）

- 新增：`Catalog.EnsureInstruments(items, scopes...)`（exsymbol.go）在 allocator 的 ensure 锁内装载相关 scope、`reserveStateSymbols`，对目录未知的身份调用 `addSymbolsLocked`（pub_meta_queries.go；`Store.AddInstruments` 是同一路径的公开入口）。TimescaleDB：`pgAddInstrumentSQL` 一条语句插入 `instrument`（`(scope, symbol)` 冲突时返回已存行）并为新行写首个 `instrument_ver`。QuestDB：先写 pending 恢复标记（数据目录下的 `recovery/` 与共享 SID ledger，`orm/catalog/exsymbol_recovery.go`），再按预留的版本时间戳 INSERT 并逐行标记 Inserted，等待这些行可见（`questInstrumentsVisible`，3s/50ms）后才确认 reservation、发布到目录并删除标记；超时返回 `ErrTimeout` 并保留标记，由之后的调用对账、回放（`reconcilePendingExSymbolMarkersLocked`）。
- 场所同步：`Catalog.SyncVenue(ctx, exchange, catalog.SyncOptions{...}) (*SyncReport, *errs.Error)`（instrument_sync.go）按场所市场表（`opts.Markets`，nil 时 `LoadMarkets(false)`）增量更新主表：
  - 市场按 `(scope, symbol)` 解析到已有品种（两个场所列出同一上市品种时共用 sid），找不到时再跟随该场所自己的别名（场所开始上报上市交易所后品种保留原 sid，身份与 SID reservation 经 `SIDAllocator.moveSID` 迁到新 scope）；目录里还没有该场所的品种时先 `loadScopes` 装载再判断，避免把已存品种当作新增；都没有则以全部事实新增（新 sid）。
  - 已知品种经 `mergeVenueFacts` 合并：已有覆盖记录（`sranges` 非空，读取失败按已有处理）的 sid 不改市场类型：类型冲突时整行保留主表事实（类型、合约条款、下单规则、费率、上下架、状态）并记 WARN，只在主表为空时补与市场类型无关的 `Asset`/`Base`/`Quote`/日历；没有覆盖记录的 sid 按场所纠正，无事实且默认 spot、代码带 `:` 的行总可补为合约；主表拥有的字段保留（`ID/Ver`、`AggRules`、`RuleOverrides`、已知（大于 0）的 `ListMs`，以及场所未报到期日时的 `DelistMs`、未报时的 `UnderlyingSid` 与日历），其余取场所事实；有落库事实变化才写新版本。`KeepFacts=true` 时不改已知品种的事实，该场所只贡献身份（新品种、别名）与上下架状态，用于不是规则权威的场所（如券商之外的数据商）。
  - 每个品种写入场所别名（`Source`=场所 ID，`RawID`=场所符号）。
  - 上下架（`listingEdits`）：场所不再列出的品种写入 `DelistMs=NowMS`（0 为当前时间）；已带 `DelistMs` 的品种若重新出现在市场表且 `Active`、无 `Expiry`，则清零（WARN 日志），避免一次缺失/停牌快照让品种永久被下载与 feeder 截断。`Covers` 指明市场表对哪些品种有权威（nil 为该场所全部品种）；`Markets` 只是场所的一个子集时必须设置，否则子集之外的品种会被标记下架。
  - `Account` 非空时顺带加载该账户的杠杆档位；`SyncReport` 给出 `Added/Updated/Delisted/Relisted/Aliased` 计数。
- 自定义/抽象品种：`Catalog.Register(ctx, items...)` 登记没有场所上市的数据（宏观序列、合成篮子、用户数据）并返回带 sid 的目录快照。`Scope` 为空取 `ScopeCustom`；`Asset`/`Kind` 的默认值与别处相同，应按数据的实际类别设置（指数用 `banexg.AssetIndex`）。同一身份重复登记是幂等的，事实不同时写新版本。
- 按当前市场表登记（orm/download/exsymbol.go）：
  - 默认：`EnsureCurSymbolsWithRuntimeConfig`（`ensureCurSymbolsWithRuntimeConfig`）只接受交易所当前市场表里的品种，否则报 `symbol ... not found in the exchange market table`。
  - 允许退市品种：`EnsureCurSymbolsWithRuntimeConfigRetired(allowRetired=true)`，仅在因子存储回放且全部 run_policy 为 factor、全部配置为 Weights 时由 `entry/factor_storage.go:weightsOnlyFactorRun` 经 `goods.FilterContext.AllowRetiredPairs` 打开。库内有该品种、且其 1d/1h/15m/5m/1m 的 K 线 range 元数据与回测窗口 `TimeRange` 相交（`RetiredSymbolReplayable`；不看可能是合成标记的 `DelistMs`）时，按库内记录原样解析（复制存量 `ListMs`/`DelistMs`，不改写主表）；数据早于窗口开始或晚于窗口结束的、未知的品种报错。
  - 跳过不可用成员：因子 Weights 回放用 `EnsureCurSymbolsSkippingUnavailable`（`resolveEnsureList`，BtFeatureLevel 9）。库内已知、但窗口内没有任何已存 K 线的退市/未上市品种不登记并返回 `skipped`，`goods` 的 `selectExplicit`（由 `RefreshPairList` 到达）把它们从池中拿掉并记 WARN（PIT 规则下“本窗口不可用”）；库里不认识的品种和“全部成员都不可用”报 `ErrInvalidSymbol`。窗口部分覆盖的退市成员保留，由因子 runner 的 PIT 规则在其数据结束时平仓（`run.json` 的 `DelistExits`/`UniverseDropLog`）。statarb 的腿同样从池中拿掉，含该腿的配对由因子 runner 整次运行跳过（BtFeatureLevel 11，见 07）。
  - “库内已知”的判断不依赖 `Catalog` 是否装载了该品种：目录里没有时，`storedRetiredLookup` 经 `catalogSymbolLookup` 直接读主表（先按 scope=场所，再按场所别名找到上市地 scope 下的品种；不写入目录）。
  - 跳过记录：`FilterContext.SkippedPairs`（`download.SkippedPair{Symbol, Reason}`，原因 `data_ends_before_window`/`data_starts_after_window`/`no_stored_data`），`entry/engine_factor_backtest.go` 写成 `run.json` 的 `skipped_pairs`；statarb 被跳过的配对是同一数组里的条目（`Pair` 为 `Y/X`，`Symbol` 为缺数据的腿，原因 `leg_unavailable`），全部配对被跳过时带 `all_pairs_unavailable: true`。这些字段只在发生时出现，没有跳过时 `run.json` 的字节不受影响。
  - 登记：解析出的品种由 `Catalog.EnsureVenueInstruments` 登记：主表未知的按 `NewInstrument` 的全部事实新增并取得 sid，每个品种都写入该场所的别名；已知品种的事实只在内存目录中刷新，不写新版本（回测不得用历史市场快照改写主表，落库新版本是 `SyncVenue` 的职责）。
- SID 分配：`SIDAllocator`（symbol_state.go）原子递增，同一存储身份的 Runtime 共用，与 `Catalog` 分离（重置 Runtime 不会让后来的 Runtime 复用 sid）；reservation 以 `scope:symbol` 为键，经 sid→键的 `reservationKeys` 映射反查，保证同一 SID 不被两个逻辑键占用。TimescaleDB 的 sid 来自 `instrument_sid_seq`。QuestDB 没有序列与唯一约束：配置了 `sid_registry_url` 时由 `SymbolSIDRegistry.Reserve`（sid_registry.go；PG 表 `instrument_sid_registry`，主键 `(scope, symbol)`、`sid` 唯一，`payload` 保存首个写入方请求的行，使同一身份的所有写入方发布相同的首个版本）保证唯一，QuestDB 写入是其后可恢复的第二阶段，`Adopt` 导入已存在的物理行时会把登记在旧身份下的同一 sid 改键到新身份（改 scope 后）；未配置时依靠本地 SID 租约、共享 ledger 与恢复标记。
- 从旧目录迁移：上述两个迁移版本各执行一次，把 `exsymbol_q`/`exsymbol` 的 sid 带入新表（已存序列的归属不变）：scope 取非空的 `exg_real`，否则 `exchange`；`market` 映射为 `kind`/`inverse`（`option` → option，`linear`/`inverse` → perp，其余 spot）；并为每个品种写一条 `(exchange, symbol)` 场所别名。QuestDB 逐版本复制（含墓碑），TimescaleDB 复制当前行并写首个版本、把 `instrument_sid_seq` 推进到最大 sid（含未带入的旧行）。主表按 `(scope, symbol)` 唯一、不区分市场：现货与合约旧行撞键时保留 `market` 与代码写法一致的那行（合约代码带 `:`），其余不带入。迁移 16 再次把 `instrument_sid_seq` 推过全部 exsymbol id（供按旧版迁移 11 升级过的库），执行时把有覆盖记录、但 sid 已无品种行或品种行的代码/市场与旧 `exsymbol` 行不一致的 sid 记 WARN，归属需按价格人工核对后处理。QuestDB 的 `instrument_q` 只按 sid 去重，撞键两行都带入、序列号取最大 sid，无需同类步骤；装载时与代码写法一致的行持有该 `(scope, symbol)`，另一行仅能按 sid 访问并记 WARN。旧行没有币种与规则事实：`tool db-migrate --apply` 在迁移后调用 `catalog.CompleteCarriedCurrencies`（`instrument_carry.go`），对 `Factless()` 且 `Quote==""` 的行按代码写入 base/quote/settle 新版本（`symbolCurrencies(nil, …)` 的通用符号解析；经 `SaveInstruments`，QuestDB 等写入可见，超时为错误、不回退、可重复执行；真库测试 `instrument_carry_realdb_test.go` 覆盖两个后端与幂等），规则事实（tick/lot/日历等）需场所品种表，仍由下一次启动同步补齐（任何运行模式，见上文 `completeVenueMaster`），补齐前读模型的 `Instrument.FactsPending`（`facts_pending`）为 true；scope 变为上市 MIC 时仍能经场所别名找到原品种。迁移后品种读写路径不使用旧表。QuestDB 迁移执行器对每条 `ALTER TABLE` 与 `INSERT INTO` 语句等待目标表 WAL 应用完毕（`waitQuestMigrationAlterApplied`），超时则不记录版本、下次启动重试（迁移中的插入靠去重键保持幂等），因此带入的行在迁移版本记录之前已可读，随后的启动同步不会把尚不可见的品种当作新品种另配 sid。

### 11. 交易日历存储（orm/calendarstore/calendar_store.go）

日历算法在纯包 `market/calendar/`（见 09_calendar），从 banexg 取数与 `calendar_id` 规则在 `exg/`（见 03_exchange_goods）；`orm` 只负责落库，实现 `calendarsync.CalendarStore`。

**表**（QuestDB 的 DDL 在 `orm/storage/sql/qdb_migrations.sql` 的建表段内，已升级过的库由每次启动的 `EnsureQuestDBCreateTables` 补建，不需要版本号；TimescaleDB 在 `pg_migrations.sql` version 10；两端 DDL 同时由 `CalendarDaySpec`/`CalendarCovSpec` 声明）：

| 表（QuestDB / PG） | 列 | 说明 |
|---|---|---|
| `calendar_day_q` / `calendar_day` | `calendar_id, trading_day(YYYYMMDD), sessions, half_day`，QuestDB 另有 `ts, is_deleted` | 每个交易日一行。`sessions` 是 JSON 数组 `[{"kind","start","end"}]`（UTC 毫秒，与 `banexg.TradingSession` 同形）。QuestDB 为追加版本，`DEDUP UPSERT KEYS(calendar_id, trading_day, ts)`，读取用 `LATEST BY calendar_id, trading_day`，被移除的交易日写墓碑行；PG 主键 `(calendar_id, trading_day)`，就地 upsert/delete |
| `calendar_cov_q` / `calendar_cov` | `calendar_id, tz, from_day, to_day, source, template, updated_ms`，QuestDB 另有 `ts, is_deleted` | 每个日历一条覆盖记录：`from_day..to_day`（含端点）内的交易日列表是完整的，区间内没有行的日期即非交易日。`source` 为 `provider`（来自 `banexg.CalendarProvider`，节假日已知）或 `template`（由时段模板展开，节假日未知）；`template` 是该日历所代表的成 bar 时段模板的规范 JSON |

两张 QuestDB 表已登记为压缩表（`storage.CompactMeta`），由 `storage.VersionedTable` 写入，版本时间戳经 `storage.Queries.ReserveMetadataVersions` 分配。

**API**（`calendarstore.Store`，即 `calendarstore.On(q)` 上的方法；`NewCalendarStore(storage)` 返回每次调用自取连接、可并发共享的 `*CalendarStore`，方法相同）：

- `SaveCalendar(ctx, *calendarsync.CalendarUpdate) (*calendarsync.CalendarCoverage, *errs.Error)`：`up.Days` 是 `up.From..up.To` 的完整交易日列表。只写内容变化的日期，区间内不再出现的已存日期被移除，内容完全相同则不写任何行。覆盖区间只增不减：新区间必须与已存区间相接/重叠（合并为一段）或包含它（此时可更换时区、模板、来源），否则报 `ErrBadConfig`；合并后来源不一致时记为 `template`。写入前用 `calendar.New` 校验"合并后的全部交易日 + 新覆盖区间"能构建日历，保证存进去的一定读得出来。
- `GetCalendarDays(ctx, id, from, to)`、`GetCalendarCoverage(ctx, id)`（未存储返回 nil）、`ListCalendarCoverage(ctx)`。
- `LoadCalendar(ctx, id) (*calendar.Calendar, *calendarsync.CalendarCoverage, *errs.Error)`：按覆盖记录读交易日并以 `Options{From, To}` 构建；未存储时两个返回值均为 nil。

**QuestDB 写入顺序**（覆盖记录相当于提交点，任何时刻它都不会承诺读者看不到的交易日）：

1. 同一存储、同一日历的写入在进程内串行（`VersionedTable.Guard`），并对两张表执行 `Backend.BeginWrite`：持有 compact 读锁，并先等该表 WAL 全部应用（`WaitForQuestWalApplied`，查 `wal_tables()`）；超时或 WAL 挂起直接返回 `ErrDbReadFail`，不基于可能过期的读取做规划。
2. 读取已存覆盖与交易日，计算要写的版本与墓碑；`calendarDayTable.WriteVersions` 插入交易日版本后等待该日历的 `max(ts)` 可见（`AwaitVersion`，版本时间戳按微秒规范化）。
3. 交易日可见后才由 `calendarCovTable.WriteVersions` 插入覆盖记录版本，并同样等待可见。

任一步可见性等待超时都返回可重试的 `ErrDbReadFail`，且覆盖记录保持旧值：下一次调用会重新规划，已可见的行不会重写。对应回归测试在 `orm/calendarstore/calendar_store_test.go` 与 `questdb_visibility_test.go`（轮询直到可见、交易日超时不推进覆盖、覆盖超时保留旧覆盖、WAL 未应用/挂起时不读不写）。

#### 运行时日历服务（`orm/calendars.go`、`data/calendars.go`）

- `Catalog.Calendars()` 返回该目录的 `*orm.Calendars`：`calendar.Registry` 之上的薄层，每个 `calendar_id` 一个 `CalRef` 句柄。目录发布的每个 `Instrument` 都带着自己的句柄，`Instrument.Calendar()`（及 `Catalog.Calendar(ins)`/`CalendarBySID`）是一次原子读，热路径不查表；`24x7`（或空 id）恒为 `calendar.FullDay`。
- 装载：`Calendars.Ensure(ctx, CalendarNeed)` 经 `calendarsync.CalendarLoader` 为一批品种装载 `[StartMS, EndMS)`（库内覆盖不足时向交易所取数并落库）；`EnsureLive` 装载 `[now-CalendarLiveLookback(400 天), now+CalendarLiveHorizon(30 天))`，重复调用即向前滚动。未显式装载的句柄在首次使用时从库内已存日历惰性加载；都没有时落回 `FullDay` 的 epoch 网格（`calendar` 网格方法在覆盖范围外同样回落 epoch）。
- 接线：`data.EnsureCalendars(deps, instruments)` 按品种所属交易所分组调用上面两个入口——回测对配置的时间范围严格装载（失败即报错）并尽力补一段回看，实盘用 `EnsureLive`（失败只告警）。调用点：`NewSeriesFeederFor`（`NewSeriesFeeder` 是其包装；每个订阅的品种）、爬虫 `Miner.loopKLines`（新订阅的品种）与每小时一次的 `Miner.extendCalendars`。
- 未解析的日历：`Instrument.Calendar()` 对空 id 或未装载的命名 id 退回 `FullDay`；`Instrument.CalendarUnresolved()` 判断这种情况（非加密品种空 id，或命名 id 句柄为空/未装载），`Calendars.Ensure` 对空 id 的品种按品种 WARN 一次（命名 id 未装载由惰性加载的告警或 `Ensure` 的覆盖不足错误报告），回测报告的 `annualDaysSource` 标出年化因子因此按 365 计算（见 [08](08_entry_opt_web_rpc.md)）。
- `template` 来源的日历不知道节假日（`Calendar.HolidaysKnown()==false`）：整日缺失不算缺口，日线及以上从不判缺；时段内缺 bar 照常算缺口。

#### 日历与 K 线存储

- 唯一的快慢路径开关是 `Calendar.Full()`；没有按交易所或市场名的分支。全天候品种下载 1m 与 1h，聚合链为 1m→5m→15m 与 1h→1d，TimescaleDB 上用 SQL 聚合。
- 下载周期：`GetDownTF(tf)` 取 1d、1h、15m、1m 中能整除请求周期的最大者（20m→1m、90m→15m、32h→1h），任意整分钟周期都可用，大周期查询时聚合。CSV 导入按行原样写表，只接受物理存储周期（`IsStoredKlineTimeframe`）。
- 时段日历的品种：下载 1m 与 1d，`sessionAggFrom` 规定 1m→5m→15m→1h 逐级聚合（`KlineAgg.AggSource(cal)`、`GetDownTFFor(exs, tf)`）；日线不由日内 bar 重建（数据商日线含集合竞价）。小时线按交易日开盘锚定、按交易分钟累计，不跨午休。QuestDB 沿用 Go 侧聚合（`completeAggBars` 用日历分桶）；TimescaleDB 的 `time_bucket` 表达不了时段锚定，时段日历品种走 `refreshAggSessionPg`：读源表、Go 内按日历分桶、同事务内删旧写新并按物理行修复 sranges。
- 日线及以上：`TimeMS` 是交易日的当地零点，`EndMS` 是最后一个时段的真实收盘时刻；夜盘（如周五夜盘）归属下一个交易日，所以子 bar 的时间可以早于所属日线的 `TimeMS`。入库时 `sessionBars` 用 `Calendar.DayLabel` 把数据商的日线时间戳（UTC 零点、当地零点或开盘时刻）映射到该标签，落在已知非交易日的行丢弃并告警。
- sranges 仍在 bar 标签空间：一段覆盖的 `stop_ms` 是 `cal.Bind(tfMS).Next(最后一根标签)`，因此午休、夜间、周末、节假日天然连续。缺口由 `BarHoles`/`ExpectedHoles`/`MissingBars`/`ClosedRanges`（`orm/kline_holes.go`）按日历的期望标签计算。`ParseDownArgsCal`（`orm/series/kdata.go`）的 `limit` 按交易 bar 计数（`Grid.Back`/`Grid.Ahead`）。
- `orm/series/kline_physical.go` 的严格历史覆盖清单只支持全天候品种，对时段日历返回不支持/false。
- 导入导出：`EXInfo.calendars` 是 `CalendarSet{id,tz,from,to,source,template,days}`（`CalendarDayBlock{date,sessions,half_day}`）。导出把配置范围内及被导出 K 线涉及的所有非 24x7 日历的全部已存覆盖写入归档，归档自洽；导入只合并已存覆盖之外的日期（`SaveCalendar`），时区或模板标记与库内不一致时跳过并告警。

### 12. 基本面（`orm/fin/fin_*.go`）

**表**（两端列一致，由 `fin.SchemaStep()`（`storage.RefSchemaStep`）的 ensure 步骤在每次建库时创建，不走编号迁移）：`fin_income`、`fin_balance`、`fin_cashflow`、`fin_valuation`。一行 = 某品种某报告期的一个已公布版本：

`sid, ts(=公布时间 PubTime), end_ms(=ts+1), period_end(报告期末, ms), period(annual/quarter/ttm/daily), currency, <标准字段列>, extra`

- 标准字段列 = banexg 基本面字典（banexg 模块根目录的 `github.com/banbox/banexg/fin_dict.go`）的 `Fin*` 标准名（`fin.FinStdFields(statement)`，单位与符号口径见该字典）。其余来源字段（来源字段名、来源单位）整体存入一列 JSON `extra`（QuestDB `VARCHAR`，PostgreSQL `JSONB`），不自动加列：厂商报表有 100–200 个稀疏科目且名称/单位因厂商而异；QuestDB WAL 表的每次 `ADD COLUMN` 是串行的结构事务且每列每分区一个文件；TimescaleDB 需对每个 chunk 改表且有列数上限。读取时 `extra` 被摊平：`FinRow.Items`、`DataSeries.Values` 中长尾字段与标准列同样按名取值；批量读取用 SQL 提取（QuestDB `json_extract(extra,'$.f')::double`，PostgreSQL `(extra->>'f')::float8`）。
- 修订/重述 = 追加一行更晚的 `ts`，已存行永不改写。逻辑键 `(sid, ts, period_end, period)`：QuestDB `DEDUP UPSERT KEYS(ts, sid, period_end, period)`（`PARTITION BY YEAR WAL`，`period`/`currency` 为 SYMBOL）；TimescaleDB 主键 `(sid, ts, period_end, period)`（同时是所有 as-of 读取的索引）加 `(ts)` 索引，hypertable 按 `ts` 分块（报表 5 年、估值 1 年）。同一品种可在同一时刻公布多个报告期，旧期重述与原行同 `period_end`，因此 `(sid, ts)` 与 `(sid, period_end)` 都不是键；通用 `SeriesStore` 以 `(sid, ts)` 为键，不用于这些表。`FinSeriesInfo(statement)` 以序列词汇描述表结构（源名 = 表名，周期 `event`），`ReadFinSeries` 把行读成 `DataSeries`（`TimeMS`=公布时间）。
- `period`：`quarter`/`annual` 为来源原样发布的报告（年初至今累计或单季，随来源，口径见上述 banexg 字典）；`ttm` 为来源适配器按 `banexg.TTMReports` 推导的滚动十二个月行，其 `ts` 是四个季度中最晚的公布时间；`daily` 为估值快照（`fin_valuation`）。读取视图另有 `report`（`FinPeriodReport`，报表默认）：`quarter`+`annual` 行按报告期末合并，同一期末两者并存时取 `quarter` 行。订阅源名 `FinSource(statement, period)`：`fin_income`（默认视图）、`fin_income.ttm` 等。

**写入**（`SaveFinReports(ctx, statement, sid, rows, nowMS)`，按 `(表, sid)` 进程内串行）：与已存版本相同的行跳过；晚于该报告期最新版本且内容相同（重复公告）跳过；与同一公布时间下已存内容不同（来源未标注日期的改动）以 `ts = max(nowMS, 最新版本+1)` 追加并计入 `Restated`，更早时刻的 as-of 读取不变；其余按自身公布时间追加。QuestDB：先等 WAL 应用再规划，写后轮询最后一行可读才返回；超时返回错误且保留已写行（重试时读到它们，不重复写）。无公布时间、无报告期末或 `period` 不属于该报表的行计入 `Invalid`，不入库。

**覆盖（sranges 的含义）**：基本面是稀疏事件，不按 bar 计数。`(sid, statement, period, source)` 的覆盖是 `sranges` 中表名 `fin_<statement>@<source>`、周期 `qtr/ann/ttm/day` 下的一个区间 `[start_ms, stop_ms)`：已向该来源请求过报告期末 ≥ `start_ms` 的全部报告，且它在 `stop_ms` 之前公布的内容均已入库。`stop_ms` 即“已取到”水位（`GetFinCoverage`/`SetFinCoverage`），`has_data` 表示来源是否有过任何报告。

**同步**（`SyncFinReports(ctx, q, exchange, ins, FinSyncOptions)`，只按 `banexg.FundamentalsFetcher` 能力判断）：对每个报表的每种 `period` 请求一次；首次请求 `SinceMS` 起的全部历史，之后只请求仍可能变化的报告期（水位前 `FinRestateWindowMS`=400 天，估值 7 天）；水位未超过 `MinIntervalMS`（默认 20 小时）的组合跳过。来源返回 `CodeNotSupport` 的组合记入 `Unsupported`、不写水位。水位只在行已入库（QuestDB 上已可读）后推进，失败或超时保持原位。无公布时间的报告默认不入库（`AssumePubLagMS` 可按“期末 + 滞后”补记）。`SyncFundamentalsDue` 是自动同步钩子（尽力而为、按品种节流），由需要基本面的运行在启动时与每日收盘后调用（`fundamentals.EnsureFundamentals`，见 04 文档），不挂在 K 线下载上。

**时点读取**（无前视：T 时刻只存在 `ts <= T` 的行；“当前报告”= 可见报告期中期末最大者的最新可见版本；旧期重述只从其自身公布时间起改变上期/同比视图，不会成为当前报告）：
- `FinTimeline`（一个品种、一个视图、固定字段，列式、不可变、并发安全）+ `FinCursor`（值类型）：`Advance(T)`（单调推进，无新公布时一次比较、零分配）、`SeekTo(T)`、`Float(idx)`、`Prev`/`YoY`（同一财季上年同期，期末相差一年 ±20 天）/`Growth`/`YoYGrowth`、`LagRow(k)`、`PeriodEnd()`、`PubMS()`、`Values()`（共享只读 map：字段 + `period_end`/`period`/`currency`/`pub_ms`）。字段引用 `ParseFinFieldRef("revenue@yoy_growth")`。
- `LoadFinTimelines(ctx, FinLoadOptions)`：游标路径唯一的数据库访问（报表读全部历史，估值从 `FromMS - LookbackMS` 起）；策略、因子面板、选品此后只经游标读取。
- `FinAsOf(ctx, FinAsOfQuery)` → `FinMatrix`（times × sids，每字段一个行主序矩阵，附 `PeriodEnd`/`PubMS`）：少量时间点且为普通字段时每个时间点一条 SQL（QuestDB `LATEST ON ts PARTITION BY sid, period_end, period` 后按期末归并；PostgreSQL 每 sid 一个 `LATERAL` top-1，按期末、quarter 优先、公布时间排序），否则一次范围扫描后逐品种用游标扫过全部时间点（支持派生视图）。`MaxAgeMS` 为陈旧上限。QuestDB 的 `ASOF JOIN` 只能给出“最后公布的一行”，在旧期重述晚于当前报告时不是当前报告，故不采用。
- 物化缓存失效：`GetFinFingerprint(statement, from, to)`（公布时间窗口内的行数与最新公布时间；表只追加，指纹不变即窗口不变）与 `FinPublishedBetween`（窗口内有新行的 sid）。

### 13. 分组成员（membership，orm/refdata/membership_*.go）

`membership(group, sid, start_ms, end_ms, weight)` 记录某品种在某分组内的一段区间 `[start_ms, end_ms)`，`end_ms = 0` 表示仍在组内，`start_ms = 0` 表示早于来源的历史。逻辑主键 `(group, sid, start_ms)`；`weight` 为小数权重（0.05 = 5%），来源没有时为 0。分组名是数据（列名 `grp`），格式同 `banexg.GroupID`：`index:000300.SH`、`sector:<方案>:<代码>`、`flag:risk_warning`、`flag:suspended`，由 `IndexGroup`/`SectorGroup`/`SectorPrefix`/`FlagGroup` 拼出；存储层不解释分组名，也没有按市场的逻辑。

| 后端 | 表 | 写入 | 读取 |
|---|---|---|---|
| QuestDB | `membership_q(ts, grp SYMBOL, sid, start_ms, end_ms, weight, is_deleted)`，`DEDUP UPSERT KEYS(grp, sid, start_ms, ts)`，按年分区；`membership_sync_q(ts, grp, source, through_ms, snapshot_ms, updated_ms, is_deleted)` | 只追加版本（`ts` 为预留的元数据版本号），删除写墓碑；不压实（旧版本即来源改口的记录） | `LATEST BY grp, sid, start_ms`（水位表 `LATEST BY grp, source`）后滤掉墓碑 |
| TimescaleDB | `membership(grp, sid, start_ms, end_ms, weight)` 主键 `(grp, sid, start_ms)`，索引 `(sid)`；`membership_sync(grp, source, through_ms, snapshot_ms, updated_ms)` 主键 `(grp, source)` | 事务内 `INSERT ... ON CONFLICT DO UPDATE`，删除即 `DELETE` | 直接查询 |

两张表由 `refdata.SchemaStep()`（`storage.RefSchemaStep`）建立；QuestDB 两张表登记在 `storage.VersionedMetaTables`（共享版本号高水位与进程写租约）。

- **写入** `refdata.Store.SaveMemberships`（幂等：`end_ms`、`weight` 未变的行不重写；关闭区间 = 用同一主键带 `end_ms` 再存一次；墓碑后再存即恢复）、`DelMemberships`。按分组一次"读-计划-写"，进程内按 `(存储, 分组)` 串行。QuestDB 上先等该表 WAL 全部应用再读现状做计划（挂起或超时即报错，不用可能过期的读结果做计划），写入后等最后一个版本可读才返回；可见性超时返回可重试的 `core.ErrDbReadFail`，已写版本保留，不写墓碑回滚，重试时发现行已存在而不再写。
- **读取**（`refdata.Store`）`ListMemberships(group, sids)`（`group` 为空表示所有分组）、`ListMembershipGroups(prefix)`、`MembersAt(group, tMS)`（as-of 条件 `start_ms <= t AND (end_ms = 0 OR end_ms > t)` 在 SQL 中执行，两后端一致）。
- **内存索引** `LoadMembershipIndex(ctx, q, groups...)`（以 `:` 结尾的参数是前缀，无参数加载全部）得到不可变的 `MembershipIndex`：`Contains(group, sid, t)`（两次二分，无分配）、`Weight`、`MembersAt`（按 sid 升序）、`GroupsOf(prefix, sid, t)`、`GroupCode(prefix, sid, t)`（"该品种 T 时刻属于哪个行业"，同时属于多个时取开始最晚的）、`Groups`。同一品种在同一分组内的区间可以相接或重叠（权重变化会切分区间），任一区间覆盖 T 即为成员。更新方式是整体换一个新索引。
- **同步** `SyncMembership(ctx, q, exchange, catalog, group, nowMS)` 从具备 `banexg.ConstituentFetcher` 的场所下载并入库，场所符号经 `Catalog.ResolveExchange` 解析为 sid；解析不到的符号不入库并在结果 `Unknown` 中列出（因此应先同步该场所的品种，含已退市的）。来源有两种形态：
  - 区间型：原样入库；来源不再列出的区间不删除。
  - 快照型（如每月的指数权重）：转换为区间。快照中出现而此前不是成员的，从该快照时间开始；上一快照在、本快照不在的，在本快照时间结束；权重变化的，在本快照时间结束旧区间并以新权重重新开始（T 时刻读到的权重就是 T 及之前公布的）。不推断第一张快照之前的历史；空快照忽略（不关闭任何区间）。
- **增量水位** 按 `(分组, 来源)` 存在独立的小表 `membership_sync(_q)`：`through_ms` 为已向来源问到的时间，`snapshot_ms` 为已应用的最新快照时间。下次同步区间型从 `through_ms` 前 30 天问起（当时未结束的区间会带着结束时间返回，来源迟报的结束日期也能取到；已存在的区间重存不产生写入），快照型从 `snapshot_ms + 1` 问起。不复用 `sranges`：它以 `(sid, 表, 周期)` 为键，区间会被 K 线路径合并、切分、标记空洞并在 QuestDB 上压实，对"文本键 + 两个独立时间"没有意义。QuestDB 上水位在成员版本可读之后才写，水位写入后同样等待可读；任一等待超时都保留已写的行且不推进（或不确认）水位，下次同步重新询问同一范围，只补写水位。`SetMembershipSync(state, deleted=true)` 清除水位以强制全量重取。

### 14. 参考序列与汇率（orm/refdata/refseries_*.go、data/source/refseries_*.go）

`yield_curve`、`swap_rate`、`fx_rate` 是普通序列（`SeriesInfo` + `SeriesStore`，行即 `DataSeries.Values`），周期 `1d`，表名 `yield_curve_1d`/`swap_rate_1d`/`fx_rate_1d`，由通用序列路径建表、写入、记录覆盖范围（两后端同一套代码）。一行从观测日（UTC 日或来源的日线时间）开始、一天后结束，自结束时刻起可用，避免前视。期货的每日结算价与持仓量不另建序列：它们是 `bar_future_*` 的 `settle`/`pre_settle`/`oi` 列，随 K 线下载由 `banexg.SettlementFetcher` 填充（`bar_enrich.go`），随 K 线读取。

| 序列 | 键（sid） | 字段 | 来源 |
|---|---|---|---|
| `yield_curve` | 自定义品种 `YieldCurveInstrument(source, curve, currency)`：`scope=custom`，`symbol=YC:<场所>:<曲线>`，`Product` 为发布场所 | 标准期限各一列 `y1m y3m y6m y1y y2y y3y y5y y7y y10y y20y y30y`（小数收益率，来源未公布则为 NULL），以及 `tenors`（JSON，来源公布的全部期限） | `banexg.YieldCurveFetcher` |
| `swap_rate` | 场所自己的品种 | `long`、`short`（年化，正数为账户收入） | `banexg.SwapRateFetcher`；该能力只给当前值，历史靠每次同步累积，同一 UTC 日多次同步保留最后一次 |
| `fx_rate` | 自定义品种 `FXInstrument(base, quote)`：`scope=custom`，`symbol=BASE/QUOTE` | `rate`（1 单位 base 值多少 quote） | 数据场所上 `BASE/QUOTE` 品种的日线收盘价（banexg 没有专门的汇率能力） |

曲线的期限各来源不同且会增减，所以标准期限用定型列（SQL、因子、策略可直接读），完整曲线另存一份 JSON（`YieldCurveOf(row)` 取回全部期限），新增期限不需要改表。非场所品种（曲线、没有场所挂牌的货币对）用 `Catalog.Register` 登记为 `custom` 作用域的品种以取得 sid。

- **下载** `SyncYieldCurve`/`SyncFXRates`/`SyncSwapRates`，前两者经 `SyncRefSeries`：以序列已存的覆盖范围为水位：尾部 `[已存数据终点 - 7 天, 终点)` 每次都请求（来源常晚一天公布并修正最近几天，重写是 upsert），且只把有行的日子记为已覆盖，迟公布的一天由之后的同步补上；尾部之前只请求 `[起点, 尾部)` 中从未问过的部分，问过即记为已回答（来源首日之前的历史只问一次）。
- **数据源**（data/source/refseries_sources.go）三个序列都注册为内置数据源，策略可像其他序列一样订阅并由通用补齐下载：`yield_curve` 选 `Product` 指明的数据场所，`fx_rate` 选第一个挂有该货币对的数据场所（`Product` 非空时限定该场所），`swap_rate` 用品种所在市场的数据场所且只能取到当日值。场所没有相应能力时返回空而不报错。通用补齐会把请求过的范围记为已回答，即使来源尚未公布最新一天；该日由定时同步的 7 天回看补上。
- **参考数据同步**（data/source/refseries_runner.go）`SyncReferenceData(ctx, storage, catalog, markets, RefSyncOptions)` 对各市场的数据场所按能力同步配置的分组（`Groups`，或 `GroupKinds` 列出的某类全部分组）、曲线、货币对与隔夜利息，逐项给出 `RefSyncItem`；单项失败不影响其余项。分组以库内水位判断是否在 `MaxAgeMS`（默认 20 小时）内已同步，序列项以进程内的上次同步时间判断。由调用方按自己的节奏重复调用。参考数据有自己的节奏，不挂在 K 线下载上。
- **汇率读接口** `FXRates`（orm/refdata/refseries_fx.go），函数形式 `FXRateFunc = func(from, to string, tsMS int64) (rate float64, ok bool)`：
  - 语义：取时间不晚于 `tsMS` 的最新汇率（可设 `MaxStaleMS` 拒绝过旧的值）；`from == to` 为 `1, true`；依次尝试直接报价、反向报价（取倒数）、经 `Base` 再经 `Pivots` 中各货币的三角换算（两腿同一时刻）；都没有则 `0, false`，绝不返回 `0, true` 或默认 1。
  - 等值货币（稳定币与其锚定币）不写死：`FXOptions.Aliases`（货币 → 视同的货币）由组合根从配置填入，默认为空。
  - 缓存：每个货币对一组按时间排序的数组，二分查找，另有单调游标（回测按时间顺序查询时命中当前或下一位置）；货币对首次使用时经 `Loader` 加载并保留（没有汇率的也记为空，直到 `Refresh`）；`Refresh` 重读所有用过的货币对后整体替换，`Put` 追加一条实时值，`Set` 直接给定。查询已加载的货币对不加锁、无分配。
  - 解释与读出：`Explain(from, to, tsMS)` 与 `Rate` 走同一个 `resolve`，另返回所读的每条存储行（`FXLeg`：存储币对、是否反向、存储值、可用起点、本腿贡献值）；`FixedRate(fixed, from, to)` 是配置 `fx_rates` 的正向/反向取值（账本 `ledgerFX`、报表 `BaseConv`、只读读取共用）。引擎的组合根只设 `Base`（账户基准货币），不设 `Pivots`、`Aliases`、`MaxStaleMS`。
  - 口径要点（用户文档见 bandoc `guide/multi_market.md` “汇率口径”）：行的可用起点是 `EndMS`（无 `EndMS` 时取 `TimeMS`），即日收盘次日 00:00 UTC 起才可见；无行的时刻沿用最近值、无过期上限；第一行之前、币对缺失或装载失败都是 `0, false`；`ledgerFX` 的顺序是 `fx_rates` → 目录中报价该币对的品种最新价 → 存储汇率（运行时钟），`BaseConv`（报表）是 `fx_rates` → 存储汇率（订单平仓时刻）→ 钱包当前汇率；`fx_rates` 只答自己的币对，不当三角换算的腿。
  - 存储加载器 `NewFXStoreLoader(store, catalog, FXStoreOptions{Bars})`：优先读自定义品种 `BASE/QUOTE` 的 `fx_rate` 序列；仅当该货币对一行 `fx_rate` 都没有时才用 `Bars`（通常是某市场已存的 `BASE/QUOTE` 品种日线收盘，`FXBarPoints` 转换）。同一货币对不混用两种来源。
  - `NewFXLoader(store, lookup, FXStoreOptions{Bars, ReadOnly})` 是同一规则，币对品种由 `lookup` 提供（数据库键读取而非已加载的目录）；`ReadOnly` 不建表，表不存在（`orm.ErrSchema`）按没有汇率。`NewFXStoreLoader` 是它加目录查找的包装。

### 14a. 债券与期权数据（orm/refdata/bond_info.go、yield_curve_at.go，orm/catalog/opt_chain.go，orm/bar_family.go）

- **行情表族**：债券资产使用独立的 `bond` 族（`bar_bond_<tf>`）：股票族的列（`amount`、`pre_close`、`limit_up`、`limit_down`）加可选列 `yield`（报价收益率，小数）与 `accrued`（每 100 面值应计利息），二者缺省为 NULL、聚合取 `last`、不随复权缩放。股票/ETF/指数期权沿用 `future` 族（持仓量/结算价），加密期权沿用 `crypto` 族（没有持仓量列）。两个后端的建表与分区见 `orm/bar_family.go` 与 `orm/storage/bar_schema_test.go`。从 v0.4 之前以债券资产写入 `bar_stock_*` 的数据不会自动迁到 `bar_bond_*`。
- **`bond_info` 序列**：每个债券品种一行的普通序列（`SeriesSourceBondInfo`，`NewBondInfoSeriesInfo`；列 `face/coupon/freq/issue_ms/maturity_ms/day_count/qty_unit/quote_mode/bond_type/currency/isin`），行从发行日起、可由 `SyncBondInfo(ctx, store, exchange, symbol, ins)`（banexg `BondInfoFetcher`）重复同步，入口是 `series ref-sync --bonds`（`RefSyncOptions.Bonds`：对每个行情场所支持该能力的市场，同步其目录里全部债券品种，场所符号取品种 `Symbol`；每只债券一项，未知债券只让该项失败；与其他参考项共用 `MaxAgeMS` 新鲜度跳过），`LoadBondFacts` 读回 `BondFacts`（`Clean()` 区分净/全价报价，`QtyUnit`/`QuoteMode` 空表示数据源未声明，不做假设）。两个后端都经通用序列存储。
- **期权**：`Instrument.Rules` 的 `exercise`/`underlying`/`accrued`/`qty_unit` 存在 `rules` JSON 列（无需迁移）。`Catalog.UnderlyingOf(ins)` 由 `UnderlyingSid` 或标的原始 id（同 scope 或场所别名）解析标的；`SyncVenue` 在别名保存后把解析结果写回 `underlying_sid`（`SyncReport.Linked`）。`Catalog.OptionChain(OptionChainQuery)` 是时点一致的期权链：只含 `AtMS` 时已上市（`ListMs`）、未退市、未到期的合约，按到期区间、行权价窗口、moneyness（需调用方给 `UnderlyingPrice`）与 call/put 过滤，按到期、行权价排序。
- **期权 greeks**：不存库，模型 greeks 由 `pricing`/策略 `opt.Greeks` 现算。
- **收益率曲线**：`LoadYieldCurve(ctx, store, ins, atMS)` 返回 `(curve, asOfMS, err)`：`atMS` 前已结束的最新曲线（当日曲线当日不可见；只回看 60 天，更早的曲线视为没有）为 `pricing.Curve`（按期限线性插值，`AtTenor("7Y")`）。

### 15. 只读读模型（orm/readmodel）

站点、笔记本等只“看库”的工具使用的稳定读契约，也是 `tool symbols|markets|calendar|ranges|sid` 的实现。包不依赖任何运行时（`orm/readmodel/deps_test.go` 的 `TestReadModelHasNoRuntimeDependency` 守卫传递依赖里没有 `data`/`runtime`/`rtenv`/`entry`/`biz`/`web`/`execution`/`strat`/`cli`/`factor`/`script`/`control`），也不构造 `Catalog`：品种、别名、覆盖、日历分别经 `catalog.On(q).ListInstruments/ListAliases`、`series.On(q).ListSeriesRangeSummaries/ListSRangesBySid`、`calendarstore.On(q)` 的后端读路径，所以 QuestDB 的“最新版本且未删除”与 TimescaleDB 的单行语义自动一致。

- **文件**：`readmodel.go`（`Reader`/`On`）、`connect.go`（`Connect`、`ConnectError`）、`instruments.go`（品种搜索/详情、显示名选择）、`backend_name.go`（`Reader.Backend()` 与后端名常量）、`ranges.go`（覆盖）、`calendars.go`、`sid.go`（SID 映射）、`tables.go`（稳定表/列契约）、`registry.go`（注册库 SID 读取）、`bars.go`（K 线、未完成 K 线、复权因子、覆盖缺口）、`barscan.go`（`ReadCloses`、`BarStats`）、`fx.go`（日汇率原始行与引擎口径读取）、`refcoverage.go`/`refrows.go`（参考数据覆盖与行级读取）、`snapshot.go`（`MarketSnapshot`）、`schema.go`（迁移版本状态）、`rules.go`（规则 profile 只读视图 `ListProfiles`/`ProfileOf`，能力声明见 10）、`suggest.go`（`SuggestValues`：由已存品种元数据、profile 规则集与最新已存收盘价推出一手名义、最小下单金额、下单金额、一手保证金与钱包的建议值，缺输入时给类型化 `reason` 而不给数字）、`schedule.go`（日历模板的时段视图 `ParseSchedule`）。
- **入口**：`readmodel.On(q)` 包一个 `*storage.Queries`；`readmodel.Connect(ctx, ConnectOptions{URL, DBType, DataDir})` 经 `storage.OpenStorage(..., storage.ReadOnly())` 打开只读 `Storage`（URL 归一化、`db_type` 与端口识别、QuestDB 的 exec 模式与 bool 编码、TimescaleDB 的 `default_transaction_read_only=on` 都由 Storage 负责，`Connect` 不重复这些逻辑；布尔编码由连接池的 `AfterConnect` 统一安装），经 `Reader.Queries()` 的写入以 `orm.ErrReadOnly` 失败（`TestRealDBConnectIsReadOnly`，两个后端）；不启动运行时、不自动拉起 QuestDB（只读打开连接失败直接报错）、不迁移、不碰交易所。非标准端口且未设 `db_type` 时由 Storage 探测，连不上即 `database_unavailable`。错误是 `*ConnectError{Code: invalid_config|database_unavailable}`，文案固定、不含 URL。CLI 经 `cmdkit.QueryCatalog`（`QueryMarket` 是其包装）使用它。
- **查询**：`SearchInstruments(InstrumentQuery{Scopes, Venues, Assets, Kinds, Market, Keyword, Cursor, Limit})`（按 sid 排序、keyset 游标 `v1.<sid>`、`Total` 为命中总数；`Keyword` 是品种代码/base/product/原始 id/名称的子串，忽略大小写与 `/`、`:`、`-`（`btcusdt` 命中 `BTC/USDT`）；`Rank` 改按相关度排序（`rankInstruments`，游标 `r1.<n>`）：匹配程度、可交易、现货与永续先于交割、主流计价、线性先于反向，同一代码同一类型在其他场所的上市排在后面（主现货对与其永续都在前）；`MarketFilter` 由 `NewMarketFilter(label, *config.MarketConfig)` 建成 `exg/market.MarketCtx` 并复用运行时的 `Accepts`，场所归属 = scope 等于数据/交易场所或该场所有别名）、`GetInstrument(sid)`（含 `aliases`）、`ListScopes`、`SummarizeMarkets`；`Scopes` 匹配 `Instrument.Scope`（上市交易所 MIC，无则场所 id），`Venues` 匹配“承载该品种的场所”（scope 等于该场所，或该场所有它的别名，即 `Instrument.Venues`），两者同时给出取交集；`MarketFilter`/`NewMarketFilter` 公开，`Venues()` 给出市场的行情/交易场所，`Reader.InMarket(ctx, filter, sids...)` 用与 `Market` 过滤同一判断返回“品种是否属于该市场”；`Reader.MarketSnapshot(ctx, venue, marketType)` 导出快照；`ReadCloses(CloseQuery)`（存储周期表的原始行：闭区间 `[FromMs, ToMs]`（`EndExclusive` 取半开）、含未对齐行、不要求 bar 已完成、不复权，`Fields` 默认 `close`，行是 `orm.DataSeries`、`Values map[string]any`、NULL 为 `nil`，窗口内行数超过 `Limit`（0 取 `DefaultCloseLimit` = 100000；调用方可设更大的值）报 `ErrArgument` 而不截断）与 `BarStats(BarStatQuery)`（窗口 `[FromMs, ToMs)` 内对齐/未对齐行数、首末对齐标签、相邻对齐行间距超过 `GapBars+1` 个周期的缺口列表（最多 `MaxStatGaps`，`gaps_truncated` 标记超出）；计数与缺口扫描都在库内完成，TimescaleDB 用 `time`、QuestDB 用 `cast(ts as long)/1000`，不看 `sranges`）；这两个读取只接受存储周期（1m 5m 15m 1h 1d），聚合周期用 `ReadBars`；`ListCoverage(RangeQuery)`（按 `(sid, table, timeframe, has_data)` 排序、偏移游标）、`ListSegments(sid, table, tf)`；`ListCalendars`、`GetCalendar`、`CalendarDays`；`ExportSIDs`/`VerifySIDs`/`CompareSIDs`、`ExportRegistrySIDs(url)`（只读连接 `database.sid_registry_url` 的 `instrument_sid_registry`）。参数错误包装 `ErrArgument`（CLI 映射为 `invalid_arguments`）。`ListSeriesRangeSummaries` 与 `FindSRanges` 按后端取数（QuestDB 读 `sranges_q` 的 `LATEST BY` 最新版本，TimescaleDB 直接读 `sranges`），并在 QuestDB 上以 `LIMIT lo, hi`（经 `SeriesBackend.PageSQL`）分页（QuestDB 没有 `OFFSET`）。
- **契约**：`SchemaVersion = 1`，每个命令 `data` 都带 `schema_version` 与 `backend`；已文档化字段不改名/类型/含义，只增不减，列表永不为 `null`，顺序属契约，输出不含 URL/凭据/路径。`Tables()` 是稳定的表/列清单（instrument、symbol_alias、instrument_name、sranges、calendar_day、calendar_coverage、membership、membership_sync、fx_rate、fin_income/balance/cashflow/valuation；逻辑名、两个后端的物理表名、列/类型/键、读取说明）。防漂移：`TestContractMatchesTableSpecs` 把清单与各 `TableSpec`（`catalog.AliasSpec`、`catalog.NameSpec`、`calendarstore.CalendarDaySpec/CalendarCovSpec`、`refdata.MembershipSpecs`）逐列对比，`TestContractInstrumentColumns` 对比 `orm.InstrumentColumns`，fin 列来自 `fin.FinStdFields`，`testdata/tables.golden.json` 固定整个清单，两个后端的真库测试（`TestRealDB{Quest,Timescale}ReadModel`）逐表确认每个契约列存在。修改清单必须同时评估 `SchemaVersion`。
- **SID 映射**：品种稳定身份是 `(scope, symbol)`，sid 随库分配。`ExportSIDs` 导出存活品种；`CompareSIDs(want, have)` 返回 `conflicts`（同身份不同 sid）、`missing`、`taken`（缺失身份的 sid 被库内另一身份占用）、`extra`（映射涉及的 scope 内多出的身份）；`ok` 要求无 `conflicts` 与 `missing`。CLI `tool sid verify` 在 `ok:false` 时仍输出 `data` 并以 `1` 退出。注册库用法见 bandoc `guide/database.md`。

- **日历与规则视图**（`calendars.go`、`schedule.go`、`rules.go`；日历与规则本身见 [09](09_calendar.md)、[10](10_rule.md)）：`ParseSchedule` 把 `calendar_cov.template` 解码为 `Schedule{tz, sessions, breaks}`：日掩码展开为 `weekdays`（0 = 周日 … 6 = 周六，掩码 0 表示周一至周五），`start`/`end` 为 `HH:MM` 并附 `start_min`/`end_min`（自开始日本地零点起的分钟），`end_min >= 1440` 时 `next_day` 为真；`breaks` 是同一 kind、同一 weekday 集合内相邻时段之间的空档（kind 恒为 `break`）。模板日历的 `CalendarInfo.schedule` 有值，provider 日历为 `null`；`CalendarDays` 的每一天带 `breaks`（当日相邻时段间的空档，恒为数组）。`ListProfiles`（按名称排序）与 `ProfileOf(name)`（未知名称返回 `nil, nil`）给出 `ProfileView{name, description, timezone, sessions, capabilities}`，`capabilities` 含 `adj_factors/continuous/options/fundamentals`、`maturity` 与 `evidence.{e2e, rules, paper}`（列表恒不为 `null`）。

**K 线读取与缺口（`bars.go`，`tool bars`）。** 对 `series.Store.Read` 的只读封装，两个后端同一路径，不新增写路径。
- *已收盘 K 线*：`ReadBars(BarQuery)` 以 `ReadRequest{Raw: true, ExactWindow: true}` 读 `[StartMs, EndMs)`：`ExactWindow` 让窗口与行数按存储行计（引擎默认的 `ParseDownArgsCal` 按日历 bar 数回退起点，空洞会破坏分页）；游标 `v1.<毫秒>` 是下一页的首个标签（降序为已返回的最旧标签），多读一行判断是否还有下一页。行是 `orm.DataSeries`，`Values map[string]any` 保留自定义列、类型与 NULL（`fam.WriteValue` 的零值/NULL 语义，`Fields: ["*"]` 取表上除 `sid`/`ts`/`time` 外的全部物理列，经 `tableColumns`，只限存储周期）；非存储周期按 `orm.ResolveBarTable` 由子周期聚合，与引擎相同。`Limit` 默认 1000、上限 5000。
- *复权*：`Adjust` 为 `none`（默认）/`pre`/`post`，`adjustRows` 用 `adjust.On(q).GetAdjFactors` → `adjust.FactorLineOfRows` → `FactorLine.Adjust(rows, mode, anchor)`（与 `data/feeder_adjust.go` 同一函数）；前复权的锚默认 `MaxInt64`（最新因子点），`BarPage.AnchorMs` 返回实际用到的因子起点；`ins.Combined`（连续合约，引擎从多张表拼接）拒绝复权。价格与数量比例都为 1 的行原样返回（同一指针，无 `factor` 键）；其余行是副本，价格与成交量按 `BarField.Adj` 缩放，自定义列不变，`Values["factor"]` 为所用因子。`AdjustFactors(sid)` 返回因子点。
- *未完成 K 线*：`series.Store.ReadUnfinished` 只读 `kline_un`/`kline_un_q` 的缓存行（`queryUnfinish(..., 0)`）；引擎的 `getUnFinish` 缺失时会由子周期重算并回写，那是写，读模型不做。缓存只含 OHLCV/成交额/主动买量/笔数；`Fresh` 为 `ExpireMs` 晚于当前时刻。
- *覆盖与缺口*：`BarCoverage` 取 `series.ListSRanges`（非存储周期用其存储子周期），用 `orm.MergeMSRanges`/`SubtractMSRanges` 得到 `covered`（有数据）、`empty`（已检查为空）、`gaps`（从未取得）。回填是 worker 的写操作（`kline down`、回测/实盘自动补齐、`kline repair-ranges`），读模型只报告。
- *时钟*：`Reader.now()` 默认墙钟（读模型描述的是库内数据在真实当下的状态），`WithClock` 可注入；`orm/readmodel/bars.go` 在 `xc7_timenow_allowlist.txt` 登记。日历经 `orm.NewCalendars(calendarstore...)` 绑定品种（缓存 10 分钟）。
- *结构*：行情表物理结构（`bar_<族>_<周期>`、`kline_un*`、`adj_factors*`）是内部实现、可能变化；读契约是 `readmodel` 与 `tool bars`。
- *测试*：`bars_test.go`（覆盖算术、游标、JSON）、`bars_realdb_test.go`（两个后端：升降序分页遍历、自定义列与 NULL、`*`、聚合周期、前/后复权与锚、未完成 K 线、覆盖缺口、参数错误）、`cli/tool/bars_cli_test.go` 与 `testdata/bars_payloads.golden.json`（`ExactWindow` 由上述真库分页遍历覆盖）。

**汇率读取（`fx.go`，`tool fx-rates`）。** 只读，两个后端同一路径，不新增写路径，不读全表。
- *原始行*：`ReadFXRates(FXRatesQuery{Base, Quote, StartMs, EndMs, Limit, Cursor})` 先按 `Symbols`（`InstrumentFilter.Symbols`，`scope=custom`）键读取币对与反向币对的品种，再经 `SeriesStore.Read` 读 `[StartMs, EndMs)` 的日行（多读一行判断下一页，游标 `v1.<日起点毫秒>`，`Limit` 1–5000，默认 1000）。行为 `{time_ms, known_ms, rate, usable}`；币对未存储是空页（`stored=false`，`inverse_stored` 提示反向币对），不是错误；表不存在按空。
- *引擎视角*：`ReadFXQuotes(FXQuotesQuery{From, To, AtMs | StartMs/EndMs/StepMs, Base, Fixed, Limit, Cursor})` 用 `refdata.NewFXRates` + `NewFXLoader(..., ReadOnly)`，每个时刻调用 `FixedRate`（`Fixed` = 配置 `fx_rates`）再 `FXRates.Explain`，不重复任何规则；`source` 为 `identity|fixed|stored|unavailable`，`legs` 为所读存储行。时刻可以是明确列表（排序去重）或网格（默认步长一天），都分页（`v1.<下一时刻>`）。装载失败（非缺表）返回错误而不是 `unavailable`（引擎的提供者把装载失败当作“没有汇率”，读取要区分）。读取按币对整段历史装入内存（与引擎相同），页大小只限制返回的时刻数。
- *CLI*：`tool fx-rates --base --quote [--start-ms --end-ms --limit --cursor]`；`--engine [--at-ms … | --step-ms] [--via CUR]` 从配置取 `fx_rates` 与 `base_currency`。载荷 `FXRatesPayload`/`FXQuotesPayload`（`schema_version`、`backend`），黄金文件 `cli/tool/testdata/fx_payloads.golden.json`。
- *测试*：`fx_realdb_test.go`（两个后端、存储句柄与只读直连：分页、窗口、反向币对、周末沿用、三角换算、固定汇率、与 `NewFXStoreLoader` 引擎提供者逐点一致、参数错误）、`cli/tool/fx_cli_test.go`、`refdata` 的 `TestFXRatesExplainFollowsRate`、`catalog` 的符号过滤 SQL 测试。

**参考数据覆盖与能力（`refcoverage.go`、`tool capabilities --coverage`）。** 基本面、指数成分与汇率的“库里有什么”，全部由数据库聚合，不读全表，两个后端同一路径。
- `FinCoverage`：每个 `fin_<报表>` 表做 `count/min/max(period_end)`、`max(ts)` 与 `count(DISTINCT sid)` 三次聚合；`FinInstrumentCoverage` 与 `FXCoverage`（`fx_rate_1d`，键为自定义品种 `BASE/QUOTE`）按 `sid > 游标 GROUP BY sid ORDER BY sid LIMIT n+1` 翻页，再用一次键读取（`ListInstrumentsByIDs`）取符号。`ts` 列在两个后端类型不同（TimescaleDB 毫秒整数、QuestDB 时间戳），经 `Backend().TimeScan()` 读成毫秒。
- `MembershipCoverage`：`refdata.Store.MembershipCoverages` 经 `Backend.SelectCurrent` 对当前版本做 `GROUP BY grp`（区间数、`end_ms = 0` 的开放数、最小起点、最大终点），另对 `membership_sync` 聚合最新 `through_ms`/`snapshot_ms`。QuestDB 的“最新版本且未删除”由 `SelectCurrent` 保证。
- 表不存在（`orm.ErrSchema`）按空处理。静态能力声明见 `10_rule.md`。测试：`orm/readmodel/refcoverage_realdb_test.go`（两个后端，唯一 sid/组/货币对，经存储句柄与只读直连）、`cli/tool/capabilities_cli_test.go` 与 `testdata/capabilities_payloads.golden.json`。

基本面标准字段的单位与符号表是 `orm/fin/fin_fields.go` 的 `FinFieldCatalog`（`TestFinFieldCatalogCoversEveryStandardField` 保证与 `FinStdFields` 同集合）；长尾 `extra` 字段无元数据。

**参考数据行级读取（`refrows.go`、`tool fin-rows|constituents|yield-curve`）。** 只读、按键，两个后端同一路径（`FinRows`、`YieldCurve` 在库内分页，`Constituents` 读出一个组的全部区间后在 Go 内筛选分页），载荷带 `schema_version`/`backend`。
- `Reader.FinRows`：按 `(报表, sid)` 读 `fin.Store.ListFinRows`（`FinListOptions.Limit` 下推为 `LIMIT`，`After` 以 `(ts, period_end, period)` 复合条件续读，排序与逻辑键一致）。每行 `published_ms` 即引擎的可见性时间（`ts`）：`as_of_ms` 把读取限制为 `published_ms <= T`，重述是同一 `period_end` 的更晚一行，所以不会看到未来。游标 `v1.<pub>.<period_end>.<period>`；`period` 只能是存储值（`annual/quarter/ttm/daily`），`report` 视图不是存储值；数值保持词典的单位与符号，未披露的字段缺席而非 0。
- `Reader.Constituents`：按规范组 id（`<kind>:<id>`，裸代码为 `invalid_arguments`）读 `refdata.Store.ListMemberships` 一个组的区间，`at_ms` 用 `[start, end)` 语义筛选，按 `(sid, start)` 翻页；组不存在返回 `nil`（命令为 `not_found`）。
- `Reader.YieldCurve`：按曲线品种 sid（自定义品种 `YC:<源>:<曲线>`）经 `SeriesStore.Read`（`QuerySeriesRange` 的 `LIMIT`）读 `yield_curve_1d`，`tenors` 含全部披露的期限；`available_ms` 为该日结束，早于它不可用。
- 汇率读取不在此（`fx_rate_1d` 由 FX 读取器负责）。测试：`orm/readmodel/refrows_realdb_test.go`（两个后端，经存储句柄与只读直连，含分页、`as_of` 与 `[start, end)`）、`cli/tool/reference_rows_test.go` 与 `testdata/reference_rows_payloads.golden.json`。

**键查询与读模型细节。**
- `catalog.Store.ListInstrumentsByIDs` 与 `QueryInstruments(InstrumentFilter{Scopes, Assets, Kinds, Sids})` 由后端 SQL 完成：TimescaleDB 为 `WHERE sid IN (...)`，QuestDB 把 `sid IN (...)` 放进 `LATEST BY sid` 子查询，外层再滤 `is_deleted`；`ListInstrumentsByIDs` 把 sid 去重排序并按每批至多 `maxKeyedSids = 1000` 分批。`ScopeAssetCounts`（`ListScopes`）是库内 `GROUP BY`；`ListAliasesBySids`（`Venues`）按 sid 过滤当前行（QuestDB 上读别名表，该表很小）。回归：`orm/catalog/instrument_keyed_test.go` 的 `TestListInstrumentsByIDsIsKeyed` 用内存替身 `MemInstrumentDB.RowsRead`（quest 与 pg 两种模式）证明读 3 个 sid 时 50 行表与 3000 行表读到的行数都是 3；`TestInstrumentFilterSQL` 固定 SQL 中过滤条件的位置。
- 迁移版本：`storage.MigrationVersions(questDB)`/`ExpectedSchemaVersion` 解析内嵌脚本（`version --json` 与读模型共用），`Storage.ReadSchemaVersions` 以一行只读探针得到 `SchemaVersions{Current, Target, Pending}`，`Reader.SchemaStatus` 输出；`tool db-migrate --plan --json` 的 `plan.current_version/target_version/pending_versions` 是同一信息。
- scope 规则：迁移后品种 `scope` 取 `exg_real`（非空）否则取旧 `exchange`，这是有意的（品种身份不随接入场所变化，迁移脚本注释同）；旧 `exchange` 以 `symbol_alias`（`source = exchange`）保留，读模型 `Instrument.Venues` 给出别名来源。

**品种显示名（中英文）。** 名称不在 `instrument` 主表：`instrument` 是交易事实的版本化表，名称的变化频率与来源不同（改名、ST 前缀、多语言、多来源），写进主表会让“事实未变不写版本”的判断写出新版本，QuestDB WAL 表加列还要 `ALTER`。名称放侧表 `instrument_name`（QuestDB `instrument_name_q`，`storage.NameTableQ`），由 `catalog.NameSpec`（`orm/catalog/instrument_name.go`）经 `storage.TableSpec` 一次声明两个后端的 DDL，`catalog.NameSchemaStep()`（登记在 `schemas.RefSteps()`）以 `CREATE TABLE IF NOT EXISTS` 建表，不编号迁移、不触碰既有数据。

- *列*：`sid`、`lang`、`source`（三者为键）、`name`、`updated_ms`。`lang` 是 banexg 语言标签（`zh`、`en`、`zh-HK`、`ko`）；`source` 是报告该名称的场所 id，或 `user`（`catalog.NameSourceUser`，用户自定义名称，读取时优先）。TimescaleDB 每键一行（upsert），QuestDB 是版本化表（与 `symbol_alias_q` 同形，列 `ts`、`is_deleted`，登记在 `storage.VersionedMetaTables`）。
- *来源*：banexg `Market.Names`（lang → 名称，`SetName`/`NamesOf`）由各适配器按其 API 填写：tushare（`stock_basic.name`/`enname`、基金与指数 `name`）、longbridge（zh/en/zh-HK）、tiger（按请求 `lang` 选项）、eodhd、alpaca、massive、saxo、webull、zerodha、tradovate、ig、ctrader（en）、kis（ko）、tqsdk（zh）；加密货币为空。banbot 只原样复制，不含任何场所分支，也不从一种语言推导另一种。
- *写入*：`Catalog.syncMarketVenue` 在 `SyncVenue`/`completeVenueMaster` 之后调用 `syncInstrumentNames`，对该市场接受的、带名称的品种（经 `(scope, symbol)` 或场所别名解析出 sid）调用 `Store.SaveInstrumentNames(ctx, source, items, nowMS)`。写入是 `storage.VersionedTable.Write`：按场所（scope = `source`）读出当前行、只写与库内名称不同的行（重复同步写 0 行，`MarketSyncReport.NamesWritten` 计数），不删除、不整表替换。QuestDB 上新版本带保留的递增时间戳，调用在最后一个版本可读之后才返回；可见性超时是可重试的 `core.ErrDbReadFail`，版本保留，重试发现已写入即不再写。名称只用于展示，失败只记警告，不使品种同步失败。只读 Storage 不写名称。
- *读出*：`catalog.Store.ListInstrumentNames(ctx, sids, source)`；没有该表的旧库按“无名称”处理（`orm.ErrSchema`）。`readmodel.Instrument.Names []Name{lang, name, source}`（搜索条目与 `GetInstrument` 都带，永不为 `null`，按 `lang` 排序）每个语言只给一条，选择顺序为 `user`、品种自身 scope 对应的场所、其余来源按 id 字母序；不做跨语言回退。`InstrumentQuery.Keyword`（`tool symbols --q`）同时匹配任意语言、任意来源的名称（含读取方不会选中的名称）。这些字段属于只增不改的契约（`SchemaVersion` 1）；`Tables()` 含 `instrument_name`，`TestContractMatchesTableSpecs` 对比 `catalog.NameSpec`。
- *用户名称*：`banbot tool instrument-names import --file F [--format auto|csv|json] [--dry-run] [--json]`（`cli/tool/instrument_names.go`）以 `source=user` 经 `SaveInstrumentNames` 写入，幂等。CSV 表头为 `scope,symbol,lang,name` 或 `sid,lang,name`，JSON 为记录数组或 `{items:[...]}`。任何一条记录被拒（`unknown_instrument`/`ambiguous_symbol`/`invalid_record`/`conflicting_records`）时什么都不写（`applied:false`）并以 1 退出；`--dry-run` 以只读存储打开。命令不建表，库里还没有 `instrument_name` 表时写入失败。
- *测试*：`orm/catalog/instrument_name_realdb_test.go`（两个后端：经 `SyncMarkets` 同步后立即读回、重复同步写 0 行、改名只写 1 行、`user` 名称与场所名称并存、只读 Storage 拒写并仍可读）、`orm/readmodel` 与 `cli/tool` 的真库测试（名称选择、关键字匹配、详情与黄金 JSON）、banexg 各适配器的名称断言。

### 脚本只读数据面（script/hosts）

- `hosts.NewDataReader(DataDeps, DataOptions)` 实现 `script.DataReader`，依赖经构造函数注入（`data.RuntimeDeps`，可覆盖 `Series/Symbols/Vols/Clock`），不读包级状态。`Series` 封装 `data.QuerySeries`（内部 `Queries.WithReadContext(ctx)`，取消即中止查询），只读本地库，不触发下载。 请求的 `exchange`/`market` 均为空时使用默认值：运行时只有一个市场时为该市场的数据场所与市场标签；有多个市场时按标签顺序在各市场中查找（`Catalog.ListMarket`）。`market` 只写运行时市场标签（不是任何市场标签时结果为空）；显式 `exchange` 按该场所列出（`ListVenue`）。 `Symbols` 结果的 `exchange` 为请求的场所，未指定时为品种自身市场的数据场所（`VenueOf`），`market` 为所属市场标签（不属于任何市场时为空）。
- PIT：`end` 钳制到 `AsOfMS`（脚本传入更晚值被忽略），并丢弃在 asof 时尚未收盘的行；默认取 end 前最近 `limit` 根。单次 ≤1000 行，读取器累计行数有上限（默认 20 万），超限返回 `limit` 错误。行为 `map[string]any`，自定义字段、整型/浮点类型与 NULL 原样保留，另补 `time`（及非零的 `end`）。
- 读空不等于不存在（QuestDB WAL 写后读）：返回可重试的 `data_missing{pair,tf,range}`，只提示先用 download 任务补数据再重跑，读取路径不做任何回退/清理。
- `RankByVolume` 默认用日线读取（与 `goods.GetSymbolVols` 同公式：近 N 根 mean(close*volume)，不足 N 根的品种跳过），不会下载；`hosts.GoodsVols(deps)` 仅在无下载的回测运行时才复用 goods 实现。
- `hosts.NewQuerier` 实现 `script.Querier`：订单经 `ormo.GetOrders`（带 `MaxRows`，超限映射为 `limit` 错误）；持仓/余额由实盘侧注入 `AccountSource`，研究端返回 unavailable。

## 配置项与外部依赖

### 配置（`database` 段，`config.DatabaseConfig`）

- `db_type`：`questdb` 或 `timescale`（别名 `timescaledb` / `postgres` / `postgresql` / `postgresql+timescale`）。未设置时按端口识别：8812 为 QuestDB，5432 为 PostgreSQL，其他端口探测。建议显式配置。
- `url`：连接串，例如 `postgresql://banbot:...@127.0.0.1:5432/banbot?sslmode=disable`。
- `max_pool_size`：默认 `max(40, NumCPU*4)`（`orm/storage/base.go`）。
- `auto_create`：初始化/升级 banbot schema（不创建 PG 服务、账号或数据库）。缺失即创建与增量步骤自动执行。关闭时 `EnsureSchema` 不建任何东西，但库里既无 `schema_migrations` 也无 `instrument` 表（完全没有 banbot schema）时返回 `orm.ErrMigrationRequired`（致命码 `db_migration_required`，提示 `tool db-migrate --apply` 或开启 `auto_create`），而不是首次读表时的 `db_schema`；该检查只读（`requireSchemaPresent`，两种后端共用 `tableProbe`）。
- `migrate`（默认 false）：允许破坏性升级步骤（删除行、`DROP TABLE`、`TRUNCATE`、重命名数据）。`EnsureSchema` 先 `PlanMigrations`：待执行步骤中 `requires_migrate`（破坏性且触及行数，或行数未知）非空而 `migrate` 为 false 时，在执行任何语句之前返回 `orm.ErrMigrationRequired`；目标表不存在或为空的步骤（全新库）不拦截。测试夹具（`ormtest.RealDBConfig`、`testutil` 配置等）显式开启。CLI：`banbot tool db-migrate [--plan|--apply] --json`（`cli/tool/db_migrate.go`，输出 `schema_version` 1，golden 见 `cli/tool/testdata/db_migrate.golden.json`）；`--plan` 以只读存储打开且不自动拉起 QuestDB。
- 旧库升级向导（`entry/legacy_upgrade.go`，`orm/storage/legacy_ops.go`）：会话启动（`openExplicitEntrySessionFromSpecContext`）经 `ensureSchemaGuarded` 调 `EnsureSchema`；仅当返回 `ErrMigrationRequired` 且 `PlanMigrations().RequiresMigrate` 为真（v0.9 库待执行重命名/删除步骤，而不是“没有 schema 且未开 auto_create”）时，列出受影响步骤与行数并询问：[1] 原地升级、[2] 先备份再升级（`BackupDatabase`：`pg_dump -Fc` 到 `<datadir>/backup/`，密码走 `PGPASSWORD`；QuestDB 无逻辑备份，`CanBackup` 为 false）、[3] 删除全部数据并建空库（须输入 `DELETE`；`ResetDatabase`：PG/Timescale 在用户有 CREATEDB 或超级用户权限时 `DROP/CREATE DATABASE`，权限在删除前检查，否则 `DROP OWNED BY CURRENT_USER CASCADE`；QuestDB 逐表 `DROP TABLE`）、[4] 取消（默认）。升级用 `AutoCreate=Migrate=true` 的配置副本，并调用 `CompleteCarriedCurrencies`。无终端时不提问：环境变量 `BanLegacyUpgrade=backup|inplace` 表示同意（`reset` 永不接受），否则打印指引并保留原错误。同一向导在 `Process.loadSpec` 处理配置：`config.ConfigFilePaths` 列出会读取的 YAML，逐个用 `UpgradeConfigWith`（`EnvKeepLiteral`，不展开也不写入 `${VAR}` 的值）预演，有 Applied/Removed 变更时询问 [1] 升级（原文件另存为 `*.pre-upgrade-<时间>.bak`）/[2] 取消，升级后重新加载。
- `sid_registry_url`、`ilp_addr`（QuestDB ILP 的 HTTP 端点，默认 url 主机 + 9000，`off` 关闭）、`qdb_mem_pct`、`qdb_max_mem_mb`。`database.retention` 不是配置项：载入时忽略并告警（数据库保留全部数据，清理用 db 工具）。

### 只读存储与回退

- `OpenStorage(..., storage.ReadOnly())`：`EnsureSchema`、`RunQdbMigrations`、`BulkInsert`（含 ILP）、压缩 worker 与所有写语句都以 `orm.ErrReadOnly`（`orm.ReadOnlyErr`）拒绝；`Queries.DB` 为 `SubQueries`，其 `Exec/Query/QueryRow` 用 `IsReadOnlySQL` 检查，`SendBatch` 逐条检查，`CopyFrom` 一律拒绝。TimescaleDB 连接额外带 `default_transaction_read_only=on`（SQLSTATE 25006 归类为 `ErrReadOnly`），`NewTx` 开只读事务；QuestDB 无服务端开关，只靠应用层守卫，且只读打开连接失败时不自动启动 QuestDB。`PlanMigrations` 可在只读存储上运行。
- 回退：`scripts/db_rollback_0_4.sh`（TimescaleDB/QuestDB）与 bandoc `upgrade_0_4.md` 的“回退升级”表逐项对应破坏性迁移（`kline_*` 改名、`DROP TABLE calendars`、`DELETE FROM adj_factors`/`TRUNCATE adj_factors_q`、`exsymbol_sid_seq`）；QuestDB 重建 `schema_migrations` 与改写 `sranges_q` 都先轮询/比对再删除。
- 测试：`migration_plan_test.go`（分类、PG 脚本切分、QuestDB 计划与执行单元一致、闸门与行数、WAL 计数等待与超时仍拦截）、`readonly_test.go`、真实库 `migration_plan_realdb_test.go`（PG 计划与实际执行单元一致、拒绝后不删行不记版本、`migrate` 后执行）与 `readonly_realdb_test.go`（两端只读拒绝写、读与计划可用）。

### 其他配置与环境

- `Config` 的 `TimeRange`、`HistoricalCoverage`、`BTNoKlineDownload`、`BTStrict`、`SpiderAddr`、`PreFire`、`Venues`（data 侧经 `RuntimeDeps.Config` 读取；orm 不读进程默认配置）。
- 数据目录：`OpenStorage` 的 `dataDir` 参数（来自 `Spec.DataDir()`），QuestDB 自启动用其下的 `qdbdata`（缺目录时报错）；K 线插入锁文件位于 `Storage.ProcessLockRoot()` 下的 `kline_insert`（`orm/storage/kline_insert_lock.go`；没有 Storage 的 Queries 不加跨进程锁）；逐笔缓存目录 `<dataDir>/wscache`（`data/replay/ws_loader.go`）。
- 环境变量：`BanDataDir`（`config/paths.go`）、`BanStratDir`（`config/raw.go`、`config/spec.go`）。`QDB_JAVA_OPTS` 在 `orm/storage/questdb.go` 被无条件覆盖。
- 默认值：序列分页 20000 行（`data/replay/series_prefetch.go`）；回放批大小：实盘 3000，回测 QuestDB 20000、PostgreSQL 4000（`BacktestPgBatchRows`，限制每个 feeder 驻留的已解码页）；`DirtyVers` 缓冲 5（`data/live/live_provider.go`）；ws 下载 worker 为 min(逻辑核数,8)、切分 worker 为 min(物理核数,8)（`data/replay/ws_loader.go`）；HTTP 超时 120s（同文件）。

### 外部依赖

- QuestDB（PGWire 8812，使用 `LATEST BY`、`WAL DEDUP UPSERT KEYS`、`wal_tables()`、`tables()`）。
- TimescaleDB / PostgreSQL（pgxpool、COPY、ON CONFLICT、timescaledb_information、`add/remove_compression_policy`；无扩展时压缩逻辑为 no-op）。
- SQLite：发布库 `banpub.db`（`ormu`）与订单库（`ormo`，默认 `trades.db`），见文末“orm/ormo、orm/ormu 与 orm/sqlitex”。
- 网关订单历史使用 `OrderState.ReadConn` 与 `GetOrders`，将调用方的取消与截止时间传给 SQLite 连接初始化、订单和子订单查询。中断返回错误，绩效路径超过行数上限时也返回错误。
- banexg：`WatchTrades` / `WatchOHLCVs` / `WatchOrderBooks` / `WatchMarkPrices` / `FetchOHLCV` / `CheckSymbols` / `GetMarket` / `HasApi`；`venue.BuildArchiveURLForExchange`。
- 其他：zap、`sync` 标准库互斥、HTTP 归档下载、`banio.ServerIO` socket。

## 与其他模块的交互边界

- **strat / DataHub**：策略通过 `DataSub` 声明订阅（`series.DataSub` = `orm.Subscription`；`strat.DataSub` 是其面向策略作者的同一别名）；`DataHub`（strat/datahub.go）按 `(tf, source, sid)` 缓存 `DataFields`。data 只负责把 `DataSeries` 投递给 `OnDataSeries` / 回调，不持有 DataHub。
- 回测 feeder 将附加市场 K 线交给参考订阅处理，主市场的模拟时钟由交易行情驱动。多市场一起预热时按收盘时间归并分发回调。
- **biz / live / opt**：`Trader.FeedDataSeries`、`BackTest` 消费 `DataSeries`。这些模块不应直接读写 sranges 或 QuestDB 表。
- **entry / runtime / goods**：启动时的 `OpenStorage` + `EnsureSchema`（`entry/runtime_entry.go`）、品种装载与同步（`LoadVenue`，`Runtime.SyncMarkets`（`runtime/markets.go`）→ `Catalog.SyncMarkets`）由上层调用；上市日探测 `EnsureListDatesWithStateAndOptions` 由 `goods` 的品种过滤调用，`SetListMS` 在 `orm/download` 内写回。探测先取首根日线，再从该日起取首根 1m；1m 只保留近期数据的场所（首根 1m 晚于首个日线两天以上或为空）以日线时间为上市日，避免把保留期起点当作上市日，也避免从历史起点逐页扫描 1m。data/ 内部只有实时采集 miner 启动时调用 `Catalog.SyncMarkets`（见 spider 流程）。
- **web / dev、api**：序列与覆盖的查看接口为只读（`web/workspace/symbols` 经 `series.On(q).FindSRanges` 读取 sranges，`web/live` 的 `/api/bot/kline/series` 经 `data.QuerySeries`）。写入、补齐、删除必须经 `SeriesStore` / 数据源运行时。
- **banbot 与 banexg**：交易所差异只在 banexg 内解决。banbot 的 data/ 不得出现 `if exchange == ...` 类分支。
- **进程边界**：LiveSpider 可作为独立进程运行（`SpiderAddr`），通过 BanIO 线协议（带类型二进制帧，Values 的 int/float/NULL 精确保留，见 [doc/banio.md](../banio.md)）与 Runtime 通信；握手校验协议版本，spider 与机器人必须同版本升级。

## 扩展与修改指南

### 新增一个自定义时序数据源

1. 用 `orm.NewSeriesInfo(name, tf, fields)` 定义结构（字段类型限 float/int/string/bool/json）。
2. 实现 `DataSource`（复杂源）或用 `source.NewFuncDataSource` / `RegisterFuncDataSource`（简单源）。包级 `RegisterDataSourceFactory` / `RegisterFuncDataSource` 只登记定义（进程级 `internal/registry` 值，重名报错），对之后创建的 Runtime 生效；也可直接在某个 Runtime 的 `DataSourceCatalog` 上注册（source_catalog.go）。
3. 历史抓取必须区分“真实空结果”与“抓取失败”，不能把失败写成确认无数据（参见 bandoc `guide/custom_data.md`）。
4. 策略侧在 `OnDataSubs` 声明 `DataSub`；没有场所上市的自定义/抽象品种经 Runtime 的 `(*catalog.Catalog).Register` 登记获得 sid（scope 默认 `custom`），目录接受任意 scope 的品种。

### 修改表结构或写入路径

- 同时检查两端：`orm/series/series_repo.go` 的 DDL（PG 与 QuestDB 类型映射不同）、`orm/series/backend_kline_pg.go` / `backend_kline_quest.go`、`pg_queries.go` / `pub_kline_queries.go`。
- 任何 QuestDB 写后读都要经 `qdbx.Visibility`（`Wait/Await/WaitRows/WaitTimestamp`，或 `storage.WaitForQuestWalApplied` 等封装）等待预期行、时间戳、范围或记录数可见，不能依赖一次空读（AGENTS.md）。
- 修改表替换或删除逻辑必须同时：验证替换表快照再 DROP/RENAME；超时保留恢复标记；补充针对超时/轮询路径或删除前验证路径的回归测试（AGENTS.md）。规则与按路径列出的回归测试见 §9。

### 修改复权或聚合

- 复权只通过 `FactorLine`（feeder）与 `AdjInfo`/`ApplyAdj`（旧 K 线接口）路径，新增扩展列的复权类别用 `RegisterFieldAdjRule` 注册；不要为性能引入 typed OHLCV 快速路径，所有字段统一走 `DataSeries.Values map[string]any`（AGENTS.md）。
- 新增聚合规则用 `orm.RegisterAggRule`，并在 `Instrument.AggRules` JSON 中引用。

### 修改订阅与 Live 安装

- 订阅计划对象不可变（`SubscriptionPlan`），修改需生成新计划。Live 安装必须经 `Activate` / `CommitPrepared` 线性化，不要绕过 `SubscriptionInstallation` 直接调用 sink。
- 修改 `StreamKey` 或 `DataSub.Key()` 会影响 map 去重，同时影响 strat 与 data 两侧，需一并检查。

### 易踩坑

- `NewSeriesInfo` 对任何名字都设置 `EndColumn="end_ms"`；K 线物理表（`bar_*`）没有 `end_ms` 列，K 线的结束时间由周期与日历推出，不要把这个 `SeriesInfo` 直接当作 K 线表的列定义。
- 扩展列名不能与所在表族的列或 sid、time、ts、end_ms 冲突；非默认族的表上也不能叫 quote、buy_volume、trade_num（读取投影会把这些名字解析到族内的对应列）。
- `DataSeries` 的 JSON 往返不保留任意整数宽度或自定义 Go 类型；需要严格类型的源必须做 schema 解码校验。
- 同进程写后读优先用定向可见性等待或进程内锁，不要用盲目重试。
- QuestDB 连接池以 `QueryExecModeExec` 运行，参数走文本格式。pgx 把布尔值写成 `t`/`f`，而 QuestDB 把文本参数 `t` 读成 false 且不报错；连接池因此安装 `questBoolCodec`，把绑定的布尔值写成 `true`/`false`。自建连接（不经 `pgConnPoolForConfig`）向 QuestDB 绑定布尔参数时必须同样处理或改用字面量。
- QuestDB 对空表的指定时间戳列做 `max(ts)` 时返回零行而不是一行 NULL：`QueryRow(...).Scan` 得到 `pgx.ErrNoRows`。元数据版本种子（`ReserveMetadataVersionsAtRoot`）在 WAL 已应用后把它视为"尚无版本"。
- 建库的并发安全（多个进程同时启动在同一个库上，如并行回测）：`EnsureSchema` 在每个 `Storage` 上只跑一次（`schemaReady`），进程之间由 `orm/storage/schema_lock.go` 串行化。
  - TimescaleDB / PostgreSQL：`runPgMigrations` 全程持有该库的会话级 `pg_advisory_lock(pgSchemaLockKey)`（独占一条连接，建库语句仍走连接池；`pg_try_advisory_lock` 失败时记一条等待日志再阻塞等待）。检查基础表、读 `schema_migrations`、迁移、建行情表/参考表、压缩设置都在锁内，后到的进程看到的是已完成的结构。解锁失败或等待被取消时关闭该会话（服务器随会话释放锁），不把带锁连接还回池。连接池只有 1 条连接时无法另占一条，告警后不加锁执行。`ensureTimescaleCompression*` 单独调用时同样加锁。
  - 已是最新的库在启动时不执行任何 DDL：`ensureBanbotNowFunc` 仅在 `public.banbot_now_ms()` 不存在或定义不同才 `CREATE OR REPLACE FUNCTION`（无条件重建会改写 `pg_proc` 行，并发时报 `tuple concurrently updated`）；压缩设置、`integer_now_func`、压缩策略均先读状态，一致则跳过。
  - QuestDB：没有服务器端锁，`Storage.RunQdbMigrations` 先取进程锁根目录下的独占文件租约 `schema_setup.lock`（与表租约同一机制，只对同一主机上、同一存储 identity 的进程有效），再取各表的共享租约。迁移写入的版本标记是 WAL 行：本次有新版本时，轮询到 `max(version)` 可见（30s / 100ms）之后才释放租约，否则下一个进程会读到旧版本并重跑迁移；超时或读取失败返回错误（标记保留，下次启动读取）。不同主机同时对同一 QuestDB 首次建库/升级没有互斥，应先由一个进程完成升级。
- 两个迁移文件都按 `-- version` 切分。注释行不得以这两个词开头，否则其上的迁移被截成两半：前半记为已应用，后半永不执行。TimescaleDB 的迁移入口遇到非数字的版本标记直接报错；`TestMigrationVersionMarkersAreNumeric` 校验两份文件。
- 并发建库回归：`TestRealDBPgConcurrentSchemaSetup`（8 个连接池同时对空库与已是最新的库建库，校验版本不重复、`banbot_now_ms` 未被改写、无残留 advisory lock）；`orm/storage/schema_lock_test.go` 覆盖加锁顺序、锁不泄漏、QuestDB 租约互斥与版本可见性等待的轮询/超时/读取失败路径。
- 真实后端的集成测试（`orm/catalog/realdb_integration_test.go` 的 `TestRealDB*`）由 `BANBOT_TEST_INTEGRATION=1` 加 `BANBOT_TEST_QDB_URL` / `BANBOT_TEST_PG_URL` 启用，经 `OpenStorage` + `EnsureSchema` 建库，使用每次运行唯一的 scope / 别名来源 / 日历 id，可重复运行。各 orm 子包各有一个测试二进制，`go test ./...` 会并行启动它们，而这些测试共享 QuestDB/PG 的表（压缩与表替换会重写 `sranges_q`、bar 表，建库校验全库 advisory lock），因此每个子包的 `TestMain` 在集成模式下经 `testenv.LockRealDB()` 持有跨进程文件锁，使真实库测试二进制逐个运行；共享的测试替身与夹具放在上述测试支撑包（`ormtest`/`storagetest`/…）。

## 已知限制与设计取舍

- **QuestDB 表替换/恢复**：源表校验失败时无法区分“激活后已有新写入”与“激活结果损坏”，恢复分支会走回滚；swap 意图与表租约文件位于 `os.TempDir()` 下（`Storage.ProcessLockRoot()`，系统清理临时目录会丢失未完成替换的意图；品种恢复标记在数据目录的 `recovery/` 下，不受影响）；压缩路径持排他锁期间执行 CTAS 与最长 2×30s 的可见性等待。
- **插入属主权只在同一台机器内有效**：文件锁在 `os.TempDir()` 下，由共享同一数据库身份的本机进程共用；多台机器指向同一个数据库时无法互相看到属主，一台机器的恢复可能处理另一台正在运行的任务的标记（TimescaleDB 上随后该任务的插入仍写入表，但其标记已被删）。站点部署应保证一个数据库的下载只在一台机器上进行。
- **强制删除分区**：`storage.ParseQuestDBMissingPartitionRepair` 命中错误时修复语句为 `ALTER TABLE ... FORCE DROP PARTITION LIST ...`，不做快照校验。
- **PG K 线写入**：`CopyFrom` 失败后回滚到保存点、DELETE 窗口再重试 COPY（同一事务内），假定输入按时间升序。旧 `banexg.Kline` 写入接口走同一路径。
- **TimescaleDB 库内聚合不携带扩展列**：`refreshAggPg`/`refreshAggSessionPg` 只聚合表族列；QuestDB 的 Go 聚合会把源表的扩展列带到目标表（`ensureQuestKlineExtraColumns`）。
- **后端判定**：空 `db_type` 且端口既非 8812 也非 5432 时先按 QuestDB 试探：能连上则以 `tables()` 探针判定，探针失败改用 TimescaleDB；连不上时：读写打开且数据库主机是本机（`isLoopbackHost`）才按 QuestDB 启动已安装的版本（`startLocalQuestDB`），未安装返回 `core.ErrStorageBackendMissing`（CLI 码 `storage_backend_missing`，退出码 10，消息写明 `bot tool install-questdb`）；只读打开与远程主机直接报 `ErrDbConnFail`。**任何路径都不下载或安装软件**（见 `questdb_install.go`，`--net-off` 与否一样）；TimescaleDB 没有任何安装/启动动作。存储 identity（`orm/storage/storage_identity.go`）对空 `db_type` 且非 8812 端口一律视为非 QuestDB。建议显式配置 `db_type`：`InspectBackend` 对未设置给出警告（`validate-config` 的 `storage.source` 为 `port`/`assumed_probe`）。
- **显示名按场所报告**：名称来自各场所自己的 API，没有的语言就没有（不翻译、不回退）；用户名称经 `tool instrument-names import` 导入。见 §15。
- **部分查询把数据库错误当作“无数据”**（如 `GetKlineRange` 一类），调用方需自行区分。
- **SID 与订阅去重键**：`Key()` 与 `StreamKey.String` 作为 map key 使用（`strat/data_subs.go`、`data/source/subscription_plan.go`），修改格式需两侧同步检查。
- **逐笔回放**：无成交的小时不写缓存文件；`SetSeek` 对齐到整点后首次加载会先前进 1 小时；缓存文件非原子写入，截断文件会被视为命中。
- **订阅管理**：watcher 的 `initMsgs` 只增不减，重连会重放已取消的订阅；`UnWatchJobs` 不退订价格类（`KindPrice`）订阅。
- **spider**：保存耗时诊断把 K 线结束时刻作为结构化时间字段输出。保存失败仅记日志，无重试；`monitorSubscriptions` 持 `minersMu` 读锁调用交易所 Watch。
- **成交量复权**：`volume`、`buy_volume` 按股本因子 `share` 调整（连续合约为 1，不调整），价格按 `factor` 调整，`quote` 不调整。
- **因子线只追加**：数据源事后修订历史因子或公司行为时，已存因子点不改写，只在同步结果与日志中报告；需要重建时先 `DelAdjFactors(sid)` 再同步。
- 缓存品种快照 `(*Catalog).ListVenue`、`BySID` 等返回内部共享指针，调用方不得修改。
- 换月表只支持乘法比例（无 panama/加法复权）；实盘本地拼接的连续合约由 `data/live/live_continuous.go` 订阅映射到的真实合约，`contRoutes` 按换月表在 bar 时间把行重标为连续序列（`Adj=nil`，复权由 feeder 同回测路径完成），每 20 秒重载换月表、提前订阅将来点的合约并在宽限（10 分钟）后退订旧合约；`venue` 规则只能看到场所当前的主力合约（轮询追加，无历史）；`rank>=2` 的换月按日决定。

## protobuf 数据迁移

`orm/archive/tools.go:ExportKDataWithDeps` 直接读取物理 K 线表，使用 `orm/archive/tools_archive.go:transferColumns` 发现全部字段，经 `DataSeries.Values` 序列化到版本化 protobuf 包络中的 gob 数据；保留标量类型、整数精度、NULL、真实时间戳和间隙，不依赖交易所适配器、下载或读修复。支持常用浮点、整数、文本、布尔和 JSON 列，未知物理类型返回错误。独立时序表不在此归档范围。

`EXInfo` 还携带复权数据：`adjFactors`（`AdjFactorBlock{sid, sub_id, start_ms, factor, share}`）、`corpActions`（`CorpActionBlock`）与 `adj_version`（1 = 累计后复权因子）。导入时 `sub_id = 0` 的因子线按只追加合并，换月表只补缺失键，公司行为只补未存键（已存或已删除的不覆盖）；`adj_version` 不为 1 的旧归档因子是相邻段比值，跳过并告警。

输出目录必须是新的归档目录。导出失败时删除本次写出的归档文件（以及本次新建的空目录），同一目录可直接重试。`exInfo1.dat` 包含品种 Combined/AggRules；`complete` 包含元数据及全部 K 线文件的 SHA256。导入在品种写入前校验文件集合、校验和、帧、行和 SID；空归档及不完整归档返回错误。旧版固定 OHLCV/Info 归档可读，但无法恢复原归档未保存的列；新版归档需要新版导入器。

`ImportDataWithDeps` 把归档里的品种块转换为 `(scope, symbol)` 身份（`instrumentFromBlock`：scope 取块的 `Exchange`，旧归档带 `ExgReal` 时取它；块没有 `Kind` 时由 `Market` 映射为 `Kind/Inverse`）映射目标 SID，拒绝已有品种的 Combined/AggRules 冲突。`importKlines` 检查已有字段类型及可空约束，补建缺少的列，以连续时间段、每批最多 1000 行调用通用 `series.Store.Insert`，复用 PostgreSQL 事务 SAVEPOINT/COPY 重试，避免间隙中的目标数据被范围删除。仅成功写入的真实行参与覆盖元数据更新；整体导入并非跨文件原子事务。取消后生产者关闭通道，失败先于覆盖元数据更新返回；导入的 Context 经 `series.Store.Insert` 传递到表锁、Begin、COPY、DELETE 重试、savepoint 和 Commit；取消后不再发起 DELETE 重试。失败的 savepoint 使用脱离调用方取消的 Context 回滚并释放，拥有事务的 writer 回滚整个事务；每个清理阶段最多 5 秒（根事务最坏合计 10 秒），不提交或回滚调用方拥有的外层事务。

`orm/series/ohlcv_series.go` 的 `isOHLCVTransaction` 展开 `SubQueries` 包装后，只有底层确实是 `pgx.Tx` 才算已在事务中；连接池、池连接与原始连接是事务根，通用 PostgreSQL writer 对它们先 Begin，再执行 SAVEPOINT。已有事务直接复用，不以包装器的方法集合推断。

## orm/ormo、orm/ormu 与 orm/sqlitex

三个包位于 `orm/` 目录下，但不属于时序存储，也不在 orm 的包堆叠内：`ormo`、`ormu` 只依赖 `orm/sqlitex`，不 import `orm`；`TestOrmPackageDirection` 禁止 `orm/sqlitex` import 堆叠内的包。这里只说明存储层面的约定，订单模型与报表见 [05](05_biz_orders_live.md)。

- `orm/sqlitex`（`sqlitex.go`）：SQLite 基础设施。`Registry`（`NewRegistry`、`Open(ctx, src, path, write, timeoutMs)`、`Close`）持有一个 Runtime 的连接池与一次性建库标记；`Source{Name, Schema, Probe, Reapply}` 描述一种库文件的 schema；`TrackedDB` 是带超时监控的句柄（超过 `timeoutMs` 仍未 `Close` 的句柄记一条日志；它不独占连接池连接，查询读完应立即关闭，再做加锁、估值等其他工作）。连接以 `busy_timeout` 打开并设置 `journal_mode = WAL`，遇 `SQLITE_BUSY`/`SQLITE_LOCKED` 由 `retryBusy` 重试；`WithImmediateTx`（`tx.go`）在开头即取写锁的事务里执行读后写，新文件的建表经它只做一次（多个 Registry 或进程同时打开时）；写连接池固定 1 个连接（WAL 同一时刻只容纳一个写者），读连接池 4 个（`openPool`）。DSN 不含 `_txlock`。`BuildQuery`/`IfParam` 拼接可选条件。
- `internal/sqlreclaim`（`sqlreclaim.go`，在 `orm` 之外：执行层也用它，执行包不得依赖 `orm`）：banbot 自己拥有的 SQLite 文件共用的空间回收策略（订单库、发布库经 `Registry`，执行账户库经 `execution/store`）：清理后释放的页还给文件系统，`-wal` 文件一起缩小，无需离线 VACUUM，且从不使交易失败。机制是增量 auto-vacuum：`OpenPragmas()` 给每个可写文件的 DSN 放在最前（`auto_vacuum(2)`、`journal_size_limit(64 MiB)`），所以本版本新建的文件天生是增量模式（`journal_mode(WAL)` 之前设置才有效）。旧版本的文件（`auto_vacuum=0`）在打开时由 `Prepare` 转换一次：一次完整 `VACUUM`（单事务，崩溃只会留下旧文件，不会留下半转换的文件），且只在调用方独占文件（账户库持有发送租约、`Registry` 在建库互斥内）时做；文件大于 `ConvertMaxBytes`（4 GiB）、库所在卷空闲空间不足 2.5 倍（文件+WAL）加 64 MiB、临时目录不足 1.25 倍时拒绝并记 WARN（`Result.Skipped` 为 `too_large_to_convert`/`low_disk`/`disk_space_unknown`），文件原样可用。转换后与之后，`Run`/`Drain` 在空闲页达到 `MinFreeBytes`（4 MiB）且占文件 `MinFreeShare`（10%）以上时，按 `SliceBytes`（1 MiB）一片调用 `PRAGMA incremental_vacuum(N)`：每片是自己取一次连接的短写事务（单写连接上排队的先落库后发送写入最多等一片），一次 `Run` 至多 `SlicesPerRun`（64 片，64 MiB），启动时的 `Prepare`/`Drain` 至多 `OpenSlices`（1024 片）；之后 `wal_checkpoint(TRUNCATE)`（等读者至多 150 ms）把 WAL 与转换后的主文件截断。空闲页不足、磁盘空闲低于 `MinFreeDisk`（64 MiB）、锁被别的写者占用（`locked`，记 Debug，下次再试）时跳过并给出原因，从不返回错误。`Maintain` 每 `Every`（10 分钟）检查一次空闲页（只读，没有可回收内容时不写任何字节），还有积压时 `RunAgainAfter`（2 秒）后继续。`Registry` 为每个可写池启动一个 `Maintain`，`Close` 先停止它们；`Registry.openPool` 在建库后对每个 (source, path) 调一次 `Prepare`。没有删除行为的 SQLite 文件（审批库、脚本预授权库、跨场所纸面库、研究运行锁、执行库的内存历史库）不接入：它们不会因清理而变大。测试见 `sqlreclaim_test.go`（新文件天生增量、清理后主文件与 WAL 都缩小、每片与每次运行有界、磁盘将满与锁被占用时跳过、旧文件转换保持数据、拒绝时文件不变、转换中途被杀后文件完整性检查通过且再次打开完成转换、空闲运行不写文件）与 `sqlitex/space_test.go`。
- `orm/ormo`：订单库（`DBName = "trades"`，默认文件 `trades.db`；`sql/trade_schema.sql`）。保存 TS 订单（`InOutOrder` 及子订单，表 `iorder`/`exorder`）、任务（`bottask`）、钱包快照（`wallet_snapshot*`）、权益快照（`equity_snapshot`）与已平仓订单归档（`archive.go`）；`OrderState` 是一个 Runtime 的订单状态与连接入口（`ReadConn`），读取经 `ormo.Queries.GetOrders(ctx, args)`，调用方的取消与截止时间传到连接初始化与查询。事务用 `BeginTx(ctx, nil)`（默认隔离级别）；`InOutOrder.Save` 一旦开始写就写完（先落库后下单），见“ctx 约定”。
- `orm/ormu`：发布库（`DBName = "banpub"`，文件 `banpub.db`；`sql/ui_schema.sql`）。保存 UI 任务记录及工具共用的可变关系数据；写者每次打开都重新应用 schema（`Reapply`），升级因此能补上新表。
- 两个包的 `*.sql.go` 与 `querier.go` 为手写维护（仓库没有 sqlc 配置），`sql/*.sql` 是对应的查询与建表脚本，改查询时 Go 与 SQL 同步修改。
