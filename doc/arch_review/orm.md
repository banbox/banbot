# orm/ 与 derive/ 架构评审（只读）

## 状态总览

状态口径：已完成 / 部分完成 / 未做（未排期或进行中，写明原因）/ 不做（有意决策）。波次与分支见 [progress.md](progress.md)，目标态与现状见 [../architecture.md](../architecture.md)。

| 编号 | 状态 | 波次 / 分支 | 说明 |
|---|---|---|---|
| ORM-1 | 已完成 | W2-ORM / refactor/w2-orm | 删除全局存储模式 |
| ORM-2 | 已完成 | W3-BACKEND、W4-ORM | `Backend` 方言接口；引擎分支只在 backend 实现内（`TestEngineBranchesLiveInBackends`） |
| ORM-3 | 已完成 | W7-ORMPKG、W9-ORMKIT | 模型根包 + 子包（`TestOrmPackageDirection`）；测试夹具移入 `orm/*test` 支持包，生产代码不得 import（`TestTestSupportOnlyImportedByTests`） |
| ORM-4 | 已完成 | W2-ORM | `orm/qdbx`：`Replace` 只接受 `VerifiedPlan`，可见性等待与恢复标记集中 |
| ORM-5 | 已完成 | W3-BACKEND | QuestDB ILP 批写，已在本机 QuestDB 验证 NULL/缺失/自定义列 |
| ORM-6 | 已完成 | W1-ORM | K 线读取热路径 |
| ORM-7 | 已完成 | W1-ORM | derive opcode 化 |
| ORM-8 | 已完成 | W3-BACKEND、W3-ENV | 后缀函数收敛 |
| ORM-9 | 已完成 | W2-ORM、W4-ORM、W9-ORMKIT | 锁表/srangesCache/insKlineLocks/SQLite 池入 `Storage`；orm 树余下 12 项均为只读查表或 `sync.OnceValues` 嵌入资源（globals 白名单逐项注明） |
| ORM-10 | 已完成（orm 树） | W7-ORMPKG；W9-ORMKIT；W10-ORMFIN | 长函数按计划→执行拆分并带回归测试；W10-ORMFIN 补 `syncMarketVenue`/`completeVenueMaster`/订单落库的计划函数与表驱动测试、`awaitPeer` 脚本化轮询测试，`downOHLCV2DBRangeWithOptions` 降到 60 行内；orm 内剩余 >60 行函数（`syncMembership`、`SyncFinReports` 等）无 WAL 敏感写后读语义，不在复杂度门禁内 |
| ORM-11 | 已完成 | W4-ORM | `orm/sqlitex`，ormo/ormu 不再依赖 orm |
| ORM-12 | 已完成 | W8-XC7；W9-ORMKIT；W10-ORMFIN；W10-SAVECTX | 引入 `orm.DBError{Kind,Code,Op,Retry,Err}` 与 `orm.ErrNotFound/ErrConflict/ErrNotVisible/ErrSchema/ErrCanceled/ErrBackend` 哨兵，Backend 层 `ClassifyError` 映射 PG/QuestDB 驱动错误，调用方改用 `errors.Is/As` 与 `storage.IsNotFound` 等；`InOutOrder.Save/LocalExit/SaveDirtyODs` 改为 ctx-first（实盘 `WithoutCancel`），orm 内最后的 `ctx != nil` 分支与 `Calendars`/`dbSeriesRepo` 的 nil 接收者判断已删除；保留的 nil 判断属于文档化契约：`srangesCache`（无 Storage 的 Queries 即空缓存）、`DumpSink`（可选 dump）、`DataSeries`/`Instrument` 等可空值访问器、`dbSeriesRepo.storage`（nil Storage 返回配置错误）；orm 的 ctxbg 允许表降为 2 项（`Calendars` 惰性加载：同步 CalRef 访问器且 catalog 无生命周期 ctx；字面量 options 的 `downloadContext` 兜底） |
| ORM-13 | 已完成 | W3-BACKEND、W4-ORM | `VersionedTable` 覆盖 corp_action/membership/calendar/fin/adj/instrument 别名/rule_history |

范围：`orm/`（非测试 43k 行，约 100 个源文件，全部在单个 `package orm`；测试 39.6k 行）、`orm/ormo`（6.8k）、`orm/ormu`（0.5k）、`derive/`（1.4k）。
依据：AGENTS.md 硬约束（`DataSeries.Values map[string]any`、双后端同步演进、QuestDB WAL 先验证再 DROP/RENAME、banbot 内无交易所专属逻辑）和性能预算（损失 ≤10%，倾向提升）。
按协调者更新的口径，本报告不把兼容历史、保持小改动当作约束，每条给出理想终态。

方法与限制：只做静态阅读和 grep，没有跑 `go build` 或 `go vet`，没有做 benchmark。性能影响是基于代码形态的估计，落地前需要跑 `go test -bench` 复核。

## 总览（按优先级）

| ID | 标题 | 优先级 | 工作量 |
|---|---|---|---|
| ORM-1 | 删除全局默认存储模式，只保留显式 `Storage` | P0 | L |
| ORM-2 | 引入 `Backend` 方言接口，替代约 270 处 `isQuestDB()` 分支 | P0 | L |
| ORM-3 | 拆分单体 `package orm`（约 100 文件、`Queries` 271 个方法） | P0 | L |
| ORM-4 | QuestDB 表替换/可见性/恢复工具抽成独立包 | P1 | M |
| ORM-5 | QuestDB 批量写入改用 ILP，并复用 PG 的批写骨架 | P1 | M |
| ORM-6 | K 线读取热路径：每行建 map、反射计字节、双重解码 | P1 | M |
| ORM-7 | `derive` 求值器用 opcode 替代字符串分派，减少每根 bar 的 map 分配 | P1 | S |
| ORM-8 | 函数名后缀膨胀（AtRoot/ForBackend/WithOptions…）合并为 option 与接收者 | P1 | M |
| ORM-9 | 进程级 `sync.Map`/全局可变变量收进 Storage/Catalog 所有者 | P1 | M |
| ORM-10 | 超长函数拆分（kdata/tools/pub_meta/kline 等） | P2 | M |
| ORM-11 | SQLite 基础设施（TrackedDB、DbLite）和 `ormo`/`ormu` 的归属 | P2 | M |
| ORM-12 | 错误模型：`*errs.Error` 与 `error` 混用、`ctx==nil` 防御散落 | P2 | M |
| ORM-13 | 重复的"店"模式（corp_action/membership/fin/calendar/adj）抽成通用版本化元数据表 | P1 | L |

---

## ORM-1 删除全局默认存储模式，只保留显式 `Storage`
- 证据
  - `orm/base.go:44-58`：包级 `pool`、`defaultStorage`、`IsQuestDB`、`dbPathMap` 等全局变量。
  - `Setup`/`SetupWithAutoCompact`（`base.go:103-111`）、`Conn(ctx)`（`:357`）、`DefaultSeriesRepo`（`series_repo.go:43`）、`default_config.go` 的 `defaultCfg`/`defaultRun`（atomic 全局）。
  - `Storage.legacy` 标志：`base.go:132,369`，被 `db.go:145`、`adj_factor_store.go:561,598` 读取，产生两套行为。
  - 全局 `IsQuestDB` 在 orm 内有 34 处非测试引用（`compact.go:199,246,276,301,356`、`series_repo.go:111,143,1148,1272`、`kline_series_store.go:460-524`、`pg_compression.go:47` 等）。
  - 全局路径还有一批 `xxxForBackend`/`xxxAtRoot` 兄弟函数，`compactProcessLockRootFn` 是可被测试替换的函数变量。
  - 在 orm 外部（除 test），`orm.Setup`、`orm.Conn`、`orm.IsQuestDB`、`orm.DefaultSeriesRepo`、`orm.SetDefaultConfig`、`orm.DefaultConfig` 的引用为 0；`orm.NewStorage` 2 处、`orm.OpenStorage` 1 处。生产代码已经只走显式 Storage。
  - `LoadMarkets` / `LoadMarketsWithSymbolState` / `LoadMarketsWithRuntime` / `LoadMarketsWithRuntimeConfig` 四层门面（`base.go:787-817`）仍读 `DefaultConfig()` 与 `config.GetDataDirSafe()`。
- 问题
  - 同一能力存在全局版与显式版两条路径，`legacy` 标志让 `Queries.requireSymbolState` 等行为分叉，测试覆盖要乘二，易出现跨 runtime 串用。
  - 违背文档自述的"没有包级默认"原则；`ormo/ormu` 的 `SetDefaultConfig` 仍在用全局。
- 建议方案（理想终态）
  - 删除 `Setup/Conn/IsQuestDB/pool/defaultStorage/defaultCfg/defaultRun/DefaultSeriesRepo/legacy` 与所有 `xxxAtRoot`/`xxxForBackend` 的"无存储"兄弟版本。
  - 唯一入口：`OpenStorage(ctx, dbCfg, dataDir) (*Storage, error)`；`Storage` 持有 pool、`Backend`（见 ORM-2）、identity、lock root、compact worker、schema ready 状态。
  - 所有 `Queries` 必须由 `Storage.Queries(conn)` 创建，`Queries.storage` 非空是不变量，去掉 `nil` 判断。
  - 无 Runtime 的 CLI 维护命令也显式 `OpenStorage`，由 `entry` 层装配。
  - `LoadMarkets*` 合并为一个 `Catalog.LoadMarkets(ctx, exchange, LoadOpts)`，配置与 dataDir 由参数传入。
- 收益
  - 删除估计 1500 行以上代码和对应测试分叉，消除跨 runtime 串用风险，`Storage` 成为唯一的并发/锁/identity 所有者。
- 性能影响：无（去掉分支判断，略有正收益）。
- 风险/工作量：L。测试大量使用全局 `Setup`，需要改成测试夹具 `testStorage(t)`；`compactProcessLockRootFn` 等测试替身要改为 Storage 字段注入。
- 优先级：P0

## ORM-2 引入 `Backend` 方言接口，替代约 270 处 `isQuestDB()` 分支
- 证据
  - `isQuestDB()`/`IsQuestDB` 分支计数（非测试）：series_repo.go 28、kline_series_store.go 28、kline.go 20、base.go 12、pub_meta_queries.go 10、instrument_store.go 10、compact.go 10、kdata.go 9、bar_enrich_gap.go 9、storage.go 8、membership_store.go 8、adj_factor_store.go 8 等。
  - 典型重复：`corp_action_store.go:100-126`、`membership_store.go:199-349`、`calendar_store.go:108-257`、`fin_store.go:154-469` 都是"QuestDB 用 `LATEST BY` 子查询 + `is_deleted` 墓碑列 + 读锁；PG 用普通表"，每个 store 各写一遍。
  - `pg_queries.go`、`pg_srange.go`、`pub_kline_queries.go`、`qdb_queries.go`、`srange.go` 以文件名区分后端，但调用方仍是 `if q.isQuestDB()`。
  - 两端 DDL 也是成对字符串：`membershipQuestDDL`/`membershipPgDDL`（`membership_store.go:127,150`）、`questBarTableDDL`/`pgBarTableDDL`。
- 问题
  - 后端差异散落在业务逻辑中，新增一个表必须在每个函数里写两个分支，容易漏一端（违反"两后端同步演进"）。
  - 无法对"某后端特有优化"独立做 benchmark 和测试。
- 建议方案（理想终态）
  - 定义窄接口（按能力而非按表）：
    ```go
    type Backend interface {
        Kind() BackendKind
        Dialect() Dialect                 // 占位符、标识符引用、类型名、布尔字面量、LATEST BY / DISTINCT ON 的 SQL 片段
        Table(spec TableSpec) TableOps    // 建表、版本化读、追加、软删除、批写
        BulkInsert(ctx, db, tbl, cols, rows RowSource) (int64, error) // PG=COPY，QuestDB=ILP/多行 INSERT
        ReadLock(ctx, table) (release func(), err error)              // PG 空实现，QuestDB 进程锁 + 表锁
        AwaitVisible(ctx, Probe) error                                 // PG 立即返回，QuestDB 遵循 WAL 可见性规则
    }
    ```
  - 引入 `VersionedTable`（见 ORM-13）：声明键列、值列、是否有墓碑，由 Backend 生成 DDL、`ListCurrent`、`Upsert`、`Tombstone`，业务 store 只描述 schema。
  - `pgBackend`、`questBackend` 各一个包内实现，保留各自专有优化：PG 的 COPY、hypertable 压缩、advisory lock；QuestDB 的 `LATEST BY`、`SAMPLE BY`、分区、表替换。
  - DDL 由 `TableSpec` 生成两端，删除成对手写字符串。
- 收益
  - 估计删除 30–40% 的分支代码；新增表只写一份 spec；双后端一致性可用同一份契约测试（table-driven）覆盖。
- 性能影响：接口调用在每次查询一次，相对 DB 往返可忽略；热读路径（K 线读取）应在构建期绑定 Backend，不在每行调用。预计 ≤1%。
- 风险/工作量：L。需要先落地 ORM-1，再逐个 store 迁移；WAL 可见性语义必须原样保留在 `questBackend.AwaitVisible`。
- 优先级：P0

## ORM-3 拆分单体 `package orm`
- 证据
  - 单包约 100 个非测试文件、43k 行；`Queries` 方法 271 个（`ohlcv_series.go` 34、`kline.go` 29、`pg_queries.go` 17、`db.go` 15、`adj_factor_store.go` 15…）。
  - 超大文件：`kline.go` 1916、`questdb_visibility.go` 1892、`ohlcv_series.go` 1890、`symbol_state.go` 1674、`kdata.go` 1456、`tools.go` 1387、`series_repo.go` 1355、`base.go` 1329。
  - 文件内混合多个主题：`base.go` 同时放 PG 连接、SQLite 池、迁移、LoadMarkets 门面、`AdjInfo.Apply`、`SubQueries` 代理、QuestDB 分区修复；`kdata.go` 同时放下载、复权、公司行为同步；`tools.go` 放 protobuf 导入导出与 `BuildQuery`。
  - orm 外部使用面：主要是模型类型（`orm.Instrument` 1263 次、`orm.DataSeries` 932、`orm.Subscription` 262、`orm.Catalog` 156），极少触碰存储内部。
  - 依赖：orm 依赖 `exg`、`calendar`、`rule`、`pricing`、`config`、`core`、`btime`、`utils`；`ormo` 又依赖 orm 与 exg。
- 问题
  - 任何改动都在同一命名空间内，私有函数互相可见，没有编译期边界；`Queries` 成为上帝对象（品种、K 线、复权、基本面、成员、日历、换月都挂在上面）。
  - 编译与测试粒度粗，理解成本高。
- 建议方案（理想终态，目录/包）
  ```
  orm/                 仅保留运行时模型与接口：DataSeries/DataRecord/SeriesInfo、Instrument、Subscription、BarFamily 描述、Store 接口
  orm/storage/         Storage、Backend(pg|quest)、Conn、迁移、schema lock、compact worker、进程锁
  orm/qdbx/            见 ORM-4
  orm/catalog/         Catalog、SIDAllocator、Instrument 存储与同步、市场绑定、别名、恢复标记
  orm/series/          SeriesStore/SeriesRepo、K 线读写、聚合、srange（覆盖区间）、holes、补数
  orm/adjust/          因子线、公司行为、复权
  orm/fin/             基本面表、时点模型
  orm/refdata/         membership、参考序列、yield curve、fx
  orm/calendarstore/   日历存储
  orm/roll/            换月表与规则
  orm/archive/         protobuf 导入导出（kdata.proto、tools*.go）
  orm/sqlitex/         SQLite 池与 TrackedDB（见 ORM-11）
  ```
  - `Queries` 拆为按领域的小结构（`series.Store`、`adjust.Store`…），各自持有 `*storage.Storage`，不再共享一个巨型接收者。
  - 模型包不依赖存储，使 `data/`、`biz/`、`strat/` 只 import 模型。
- 收益
  - 编译隔离、职责清晰；新增数据类型只改一个子包；可对每个子包做契约测试。
- 性能影响：无（包边界不影响内联以外的运行时；热路径函数放在同一子包内）。
- 风险/工作量：L。需要先通过 ORM-1/2 减少横向耦合，否则会出现循环依赖（Instrument ↔ Catalog ↔ Queries）。外部约 35 万行中 orm 引用面需批量改 import，可用 `gofmt -r`/gopls rename 自动化。
- 优先级：P0

## ORM-4 QuestDB 表替换/可见性/恢复工具抽成独立包
- 证据
  - `questdb_visibility.go` 1892 行，混合：表替换意图文件存储（`fileQuestRewriteIntentStore`，`:92-175`）、`waitForQuestCondition`（`:193`）、K 线/序列窗口可见性（`:261-560`）、列自省与位置解码（`:644-1000`）、指纹哈希（反射，`:996-1214`）、重写 SQL 生成（`:1262-1556+`）。
  - `compact.go` 905 行、`series_repo.go`（`waitForQuestSeriesVisible` 129 行）、`bar_enrich_gap.go`、`instrument_store.go`、`exsymbol_recovery.go` 都各自实现了"写后等可见"的轮询。
  - `acquireQuestTableReadLock*`/`WriteLock*` 在 series_repo.go 与 compact.go 各有一套变体。
- 问题
  - 这是系统里最敏感的正确性代码（AGENTS.md 的 WAL 规则），却散在大文件里，难审计；各处自写轮询，超时/恢复标记策略不一致的风险高。
- 建议方案（理想终态）
  - 新建 `orm/qdbx`：
    - `Visibility`：`WaitRows(ctx, Probe{Table, Sid, FromMS, ToMS, WantCount})`、`WaitTimestamp`、`WaitSchema`，统一的退避与超时、超时时返回带 `Recoverable` 标记的错误。
    - `Swap`：`SnapshotTable → CTAS 到临时表 → VerifySnapshot → Rename`，意图文件 `IntentStore` 接口（文件实现 + 内存测试实现）；DROP/RENAME 之前强制调用 `Verify`（类型系统层面：`Replace(ctx, plan VerifiedPlan)` 只接受已校验的 plan）。
    - `Columns`：列自省与类型映射。
    - `TableLock`：进程锁 + 表级 RWMutex。
  - 业务代码只调用 `qdbx.Visibility.WaitRows`，不再拼轮询。
- 收益
  - WAL 规则集中在一处，AGENTS.md 要求的"超时保留恢复标记""删除前验证"成为 API 约束；专项回归测试集中。
- 性能影响：无。
- 风险/工作量：M（纯搬迁 + 去重，行为保持）。
- 优先级：P1

## ORM-5 QuestDB 批量写入改用 ILP，并复用 PG 的批写骨架
- 证据
  - `ohlcv_series.go:1538-1584`：QuestDB 路径每 500 行构造一条参数化多行 `INSERT`，对每个占位符 `fmt.Sprintf("$%d")`（每行 `colsPerRow` 次格式化）、`args` 为 `[]any` 装箱；每批一次 PGWire `Exec`。
  - PG 路径用 `CopyFrom`（`insertOHLCVSeriesPgTxContext`）。
  - `base.go:1287 buildBatchValues`、`series_repo.go`、`fin_store.go`、`membership_store.go` 各自还有一份类似的批量 VALUES 生成。
- 问题
  - PGWire 参数化 INSERT 是 QuestDB 最慢的写入路径之一：服务端逐批解析 SQL、客户端大量 `fmt.Sprintf` 与装箱；回测前历史补数、`spider` 实时落库都走这里。
  - 多处自带批写生成器，行为（批大小、NULL 语义）不一致。
- 建议方案（理想终态）
  - `Backend.BulkInsert` 的 QuestDB 实现使用官方 Go ILP 客户端（HTTP `/write` 优先，自带重试和事务语义），按列类型写 `Float64Column/Int64Column/StringColumn/TimestampColumn`；NULL 直接省略列；列集合由 `BarFamily` 预先确定，不在每行重新判断。
  - ILP 是异步 WAL：写完后仍必须按 ORM-4 的 `Visibility.WaitRows` 校验可见性才能做依赖读取，保持 AGENTS.md 规则。
  - 无法使用 ILP 的场景（含 `Values` 里出现非标量类型）回落到统一的参数化批写；占位符用预生成字符串缓存（按列数 + 行数 key）而不是逐个 `Sprintf`。
  - PG 继续使用 COPY；两端的行来源统一为 `RowSource` 迭代器，避免先物化 `[]any`。
- 收益
  - 写入吞吐预期提升数倍到一个数量级（ILP 相对 PGWire INSERT 的常见差距）；减少 GC 压力。
- 性能影响：写入路径预期显著提升；读路径无影响。需要 benchmark 验证并保证 `Values` 类型/NULL 语义（含自定义字段）与 PGWire 路径一致。
- 风险/工作量：M。依赖新增 QuestDB 客户端库；类型映射（int/float/bool/string/json/NULL）需专项测试；ILP 对"已存在列类型不匹配"的行为要有降级处理。
- 优先级：P1

## ORM-6 K 线读取热路径
- 证据
  - `ohlcv_series.go:1360-1425 mapToSeriesFieldsWithContext`：每行 `make(map[string]any, len(fields))` 并逐字段装箱（`values[i]` 先解到 `[]any` 再拷贝进 map），随后 `byteCounter.AddSeries(row)`。
  - `series_budget.go:88-96,113+`：`DataSeriesBytes` 用 `reflect.ValueOf` + `map[seriesByteVisit]bool` 递归估算；`Limit>0` 时每行一次，每次分配 visited map。
  - `series_decode.go` 已有 float8/int8 的原始解码和块分配装箱（良好），但仍回退 `Scan` 到 `any`。
  - `derive/align.go:55-58`：`row.FloatValueDefault(field)` 之后又 `row.Values[field] == nil`，对同一字段做两次 map 查找。
- 问题
  - 约束是不能引入 typed OHLCV 快速路径，但在保持 `map[string]any` 的前提下仍有可观的分配浪费：每行一个 map、每个 float 一次装箱、每行一个 visited map。
- 建议方案（理想终态，保持 `Values map[string]any`）
  - 对一次查询的所有行共享同一份"列名切片 + 预估 map 容量"，并用块分配的 `[]any` 作为装箱存储（已在 `series_decode.go` 部分实现，扩展到全部类型分支）；map 以精确容量创建，避免 rehash。
  - 字节预算改为轻量估算：对已知标量类型（float64/int64/bool/string）用 type switch 快速路径，只有遇到 slice/map/指针才回落反射；visited map 惰性创建；或按页（每 256 行 block）估算一次，而不是逐行。
  - 为 `DataSeries` 增加 `Value(name) (any, bool)`/`Float(name) (float64, bool, isNull)` 单次查找辅助，替换 `FloatValueDefault + Values[field]` 的双查找。
  - 提供 `sync.Pool` 复用 `[]DataSeries` block 与 `[]any` 缓冲的可选接口（回测 feeder 的页消费完后归还）。
- 收益
  - 读取分配次数估计下降 20–40%，回测加载阶段 CPU/GC 降低。
- 性能影响：预期提升；语义（类型、NULL、自定义字段）不变，需保留现有 `series_decode` 的等价性测试。
- 风险/工作量：M。池化需要明确所有权，避免策略持有被回收的 map；建议只对"页内一次性消费"的内部路径池化。
- 优先级：P1

## ORM-7 `derive` 求值器：opcode 分派与输出 map 分配
- 证据
  - `derive/eval.go:44-70 run`：每根 bar、每条指令用 `switch op.Op`（`Op` 为 string）分派；`pointwise`（`:101+`）再嵌套多个 string switch，二元运算最差要比较十余个字符串。
  - `pointwise` 对 `min/max/mean/sum` 在循环里重复比较 `op.Op == "min" || ...`。
  - `derive/align.go:93-103 finish`：每个输出 bar `make(map[string]any, size)`，每个结果 float 装箱，另有 `values["stale"] = stale`、OHLC 的 5 个键。
  - `derive/rolling.go` 的 `push(op.Op, ...)` 同样以 string 传递算子。
  - 注：`Evaluator` 已复用 `slots/results`（良好）。
- 问题
  - 字符串分派在每个 bar × 每个派生序列 × 每条指令上重复；派生序列在因子/多腿场景下数量可达数百。
- 建议方案（理想终态）
  - `Compile` 阶段把 `instruction.Op` 解析为 `type opcode uint8`，`run`/`pointwise`/`rolling.push` 改为 `switch opcode`（Go 编译为跳转表）；保留字符串名仅用于 `Canonical`/`Identity`。
  - 对常见的纯逐点子表达式做指令融合（例如 `a - b`、`a / b`）以减少 slot 读写，可选。
  - 输出仍用 `map[string]any`（硬约束），但用块分配 `[]any` 装箱并按 `p.names` 一次性预建 key 顺序，减少 rehash；`Values["stale"]` 保持。
  - `FloatValueDefault` 双查找问题同 ORM-6。
- 收益
  - 求值 CPU 估计降低 2–4 倍（纯计算部分）；分配减少约 1/3。
- 性能影响：提升；结果须逐位一致，可用现有 `derive_test.go` 加随机对拍。
- 风险/工作量：S。
- 优先级：P1

## ORM-8 函数名后缀膨胀
- 证据（非测试函数计数）：`AtRoot` 22、`ForBackend` 10、`ForStorage` 5、`WithOptions` 18、`WithSymbolState` 9、`WithDeps` 9、`Locked` 20；例如 `FastBulkOHLCVWithSymbolStateAndOptions`、`downOHLCV2DBRangeWithOptions`（389 行）、`fetchApiOHLCVWithMarketOptions`、`LoadMarketsWithRuntimeConfig`、`acquireQuestTableReadLockAtRoot/ForStorage`。`InsertOHLCVSeries` / `InsertOHLCVSeriesContext` / `InsertOHLCVSeriesAuto`、`QuerySeries`/`QuerySeriesFields`/`querySeriesFieldsRaw`/`…RawMode`/`…RawCore` 同一操作的多层门面。
- 问题：每增加一个横切维度（ctx、catalog、options、backend、root）就复制一个函数，命名与参数顺序不一致，外部难以选择正确入口。
- 建议方案（理想终态）
  - 横切依赖归入接收者（`Storage`、`Catalog`、`KlineRuntimeOptions` 已存在，合并为 `type Env struct{ Storage; Catalog; Opts }` 或在各子包 Store 上持有）。
  - 所有公开方法首参统一 `ctx context.Context`（删除不带 ctx 的版本），可选项用 `…Option` 函数式选项或 `ReadRequest{Fields, Start, End, Limit, WithUnfinished, Mode}` 结构体，一个入口 `Read(ctx, ReadRequest)`。
  - `xxxLocked` 内部变体保留，但改成 `type lockedTx struct` 的方法，让"已持锁"在类型上可见。
- 收益：公开 API 面缩小约一半，调用点可读性提升，减少 nil ctx 防御（见 ORM-12）。
- 性能影响：无。
- 风险/工作量：M（外部调用点多，机械改写）。
- 优先级：P1

## ORM-9 进程级 `sync.Map`/可变全局变量
- 证据
  - 全局 `sync.Map`：`corpActionWriteLocks`（`corp_action_store.go:38`）、`membershipWriteLocks`（`membership_store.go:190`）、`membershipSyncLocks`（`membership_sync.go:70`）、`finSyncSeen`（`fin_sync.go:168`）、`adjSyncSeen`（`kdata.go:1426`）、`rollSyncSeen`（`roll_sync.go:424`）、`schemaReady`（`storage.go`）、`cptState`（`compact.go:141`）、`legacyDump`（`dump.go:124`）。
  - 可被测试替换的函数变量（全局可变）：`warnBarEnrich`、`pgTimescaleInstalled`、`catalogSymbolLookup`、`klineRangeLookup`、`rollHasBar`、`rollReadBars`、`questRewriteIntentStoreFn`、`runStoragePgMigrations`。
  - 可调包变量：`AdjConflictTolerance`、`AdjCheckTolerance`、`FactorLineTTL`、`barEnrichRetryPage`、`klineInsertQuestVisibilityGrace`。
  - 键是 `root + "\x00" + table + "\x00" + sid` 的字符串拼接，每次加锁都会分配。
- 问题
  - 不同 Storage/Runtime 共享这些表，key 里手工拼 root 来区分，容易漏；全局可调变量让并发测试互相污染；测试替身靠改全局。
- 建议方案（理想终态）
  - 把这些锁表和"最近尝试"表作为 `Storage` 的字段（`storage.locks.KeyedMutex[Key]`，泛型实现，key 为结构体而非拼接字符串，分片以减少争用）。
  - 测试替身通过 `Storage` 构造选项或小接口注入（例如 `Clock`、`Hooks`），不再改包级变量。
  - 容差与 TTL 并入 `StorageConfig`/`AdjustConfig` 结构。
- 收益：生命周期与所有权清晰；消除每次加锁的字符串拼接分配；测试可并行。
- 性能影响：持平或略优（结构体 key、分片锁）。
- 风险/工作量：M。
- 优先级：P1

## ORM-10 超长函数
- 证据（行数）：`downOHLCV2DBRangeWithOptions` 389（`kdata.go`）、`ImportDataWithDeps` 270（`tools.go`）、`addSymbolsLocked` 190 与 `addSymbolsQuestDBWithRegistry` 143（`pub_meta_queries.go`）、`delBarTableSids` 154（`kline.go`）、`EnsureListDatesWithStateAndOptions` 151（`exsymbol.go`）、`streamFinTimelines` 149、`UpdateSRangesWithHoles` 147 与 `UpdateSRanges` 135（`srange.go`，两者逻辑相近）、`SyncVenue` 136、`ParseRuleVersions` 132、`barFields` 130、`waitForQuestSeriesVisible` 129、`reconcilePendingExSymbolMarkersLocked` 127、`refreshAgg` 123、`runPgMigrationsLocked` 119。
- 问题：函数内混合"参数规整、加锁、读 DB、计算、写 DB、等待可见、进度回调"，难以单测，错误路径难审。
- 建议方案
  - 按阶段拆成"计划（纯函数，可表驱动测试）→ 执行（带 IO）"。例如下载补数拆为 `planDownload(range, existing) []Segment` + `fetchSegment` + `persistSegment`；`UpdateSRanges` 与 `UpdateSRangesWithHoles` 合并为一个实现，holes 作为可选输入。
  - `ImportDataWithDeps` 改为流水线：reader → decoder → batcher → writer，每段一个函数。
- 收益：可测性与可读性；纯计划函数能直接做属性测试。
- 性能影响：无。
- 风险/工作量：M。
- 优先级：P2

## ORM-11 SQLite 基础设施的归属与 `ormo`/`ormu`
- 证据
  - `orm/base.go:387-622`：`TrackedDB`、`DbLite`、`newDbLite`、`retrySQLiteBusy`、`monitorTimeout`、`sqlitePools`、`dbPathMap`（全局）—— 与 PG/QuestDB 毫无关系，却在 orm 包里；`ormo`、`ormu` 通过 `orm.DbLite`/`orm.TrackedDB`/`orm.DbPub`/`orm.DbTrades` 使用。
  - `ormu/query.go` 为了一个构造器依赖整个 orm（`orm.BuildQuery`、`orm.IfParam`，定义在 `tools.go:1343`）。
  - `ormo/trade_query.sql.go`、`ormu/ui_query.sql.go`、`orm/db.go` 的头注释是 "Code generated by sqlc. DO NOT EDIT."，但 `orm/db.go` 实际手写了大量逻辑（storage、symbols、options），`ormu/query.go` 手写；仓库内未找到 sqlc 配置/`go:generate`，实际是否可再生成不明确。
  - `ormo/order.go` 2025 行（79 个函数）。
- 问题：SQLite 层与时序库层耦合；"生成代码"标注与手写混淆，可能被误认为不可改；`ormu` 依赖 orm 只为拿工具函数。
- 建议方案（理想终态）
  - 新建 `orm/sqlitex`（或顶层 `store/sqlite`）：池、WAL、busy 重试、`TrackedDB`、路径注册（改为实例化的 `sqlitex.Registry`，去掉 `dbPathMap` 全局）；`BuildQuery` 移到这里。
  - `ormo`/`ormu` 只依赖 `sqlitex`，不再依赖 orm（`ormo` 现依赖 orm 仅为 `FXRates` 等少数类型，可通过接口反转）。
  - 要么恢复 sqlc 配置并确保生成物可重新生成，要么删除"generated"头，明确为手写。
  - `ormo/order.go` 按职责拆为 order 模型、状态机、持久化、ex-order。
- 收益：依赖方向清晰（SQLite 订单库独立于时序库）；订单库可独立测试与演进。
- 性能影响：无。
- 风险/工作量：M。
- 优先级：P2

## ORM-12 错误模型与防御式代码
- 证据
  - 公开 API 返回 `*errs.Error`，内部大量函数返回 `error`，边界处 `NewDbErr(code, err)` 包装（`base.go:957`）；多处 `(*errs.Error)(nil)` 与 `error` 接口混用，是经典的 nil-interface 陷阱来源。
  - `if ctx == nil { ctx = context.Background() }` 在 orm 内大量重复（series_repo.go、corp_action_store.go、storage.go、calendar_store.go…）。
  - `if q != nil && q.storage != nil` 这类 nil 接收者判断遍布（`db.go:53-70`、`series_repo.go:66-100`）。
  - `isTransientDBConnError`（`base.go:930`）、`tryRepairQuestDBMissingPartition`（`:1010`）等重试/修复逻辑只在个别调用点使用，不是统一策略。
- 问题：错误分类不统一，调用方无法稳定判断"可重试/可恢复/致命"；nil 防御掩盖装配错误。
- 建议方案（理想终态）
  - 包内统一返回 `error`，只在对外边界转换为 `*errs.Error`（或全面改用标准 `error` + 错误码类型 `*DBError{Code, Op, Retry, Err}`，实现 `Unwrap`/`Is`）。
  - 在 `Storage` 层集中实现 `Retry`/`Repair` 策略（瞬时连接错误、QuestDB 缺失分区修复），业务函数不重复。
  - 公开函数要求非 nil ctx（Go 惯例），删除 `ctx==nil` 分支；构造阶段保证 `Storage` 非空，删除接收者 nil 判断。
- 收益：行为可预测，样板代码减少。
- 性能影响：无。
- 风险/工作量：M。
- 优先级：P2

## ORM-13 通用"版本化元数据表"抽象
- 证据
  - `corp_action_store.go`、`membership_store.go`、`calendar_store.go`、`fin_store.go`、`adj_factor_store.go`、`instrument_store.go`（别名/版本）、`rule_history.go` 都是同一模式：QuestDB 追加写 + `LATEST BY` + `is_deleted` 墓碑 + `versionedMetaTables`（`compact.go:103`）+ compaction 去重，PG 则普通 upsert/DELETE。
  - 写入互斥各自一份：`corpActionWriteLocks`、`membershipWriteLocks`、`membershipSyncLocks`；同步水位也各自一张表（`membership_sync(_q)`、`calendar_cov(_q)`、`GetFinCoverage`）。
  - `compactTables`（`compact.go:29`）手工登记每张表的键与排序。
- 问题：每增一张元数据表，要重复写 DDL（两端）、读（两端）、写（两端）、墓碑、compaction 登记、写锁、可见性等待，约 400–700 行。
- 建议方案（理想终态）
  - 在 ORM-2 的 `Backend` 之上提供 `VersionedTable[K, V]`：
    ```go
    type TableSpec struct{ Name string; Keys, Vals []Col; Tombstone bool; Partition string }
    // 方法：Ensure, Current(ctx, KeyFilter) Iter[Row], Append(ctx, rows), Delete(ctx, keys), Coverage(ctx, key)
    ```
  - QuestDB 实现统一处理 `LATEST BY`、墓碑、写锁、compaction 元信息登记、写后可见性；PG 实现用 upsert。上面各 store 仅保留领域逻辑（校验、规范化、映射）。
  - 同步水位/覆盖表同样用一个 `Coverage` 抽象。
- 收益：新增元数据表成本降到约 50 行；所有表自动获得一致的 WAL 可见性与 compaction 行为；双后端一致性靠一份契约测试保证。
- 性能影响：持平；读路径仍是同样的 SQL。
- 风险/工作量：L。
- 优先级：P1

---

## 不建议改动

1. `DataSeries.Values map[string]any` 与 `series_decode.go` 的块分配装箱：属于硬约束，且已是合理的折中；只做 ORM-6 中的分配精简，不引入 typed 快路径。
2. `BarFamily` 以数据驱动描述每族列、聚合、复权类别（`bar_family.go`）：这是"表族差异唯一来源"，方向正确，应作为 ORM-2 `TableSpec` 的范例保留。
3. `compact_process_lock_{unix,windows,other}.go`、`kline_insert_lock_*.go`、`recovery_file_*.go` 的平台拆分文件：跨平台文件锁需要，保持。
4. QuestDB 的"建临时表 → 校验快照 → RENAME"流程以及意图恢复文件：必须保留，只做 ORM-4 的搬迁与 API 约束。
5. PG 侧 `sid_registry.go`：QuestDB 没有序列/唯一约束，需要注册表保证 SID 分配，设计合理。
6. 256 KiB PG 读缓冲（`useLargeReadBuffer`）与 PG `CopyFrom`：有针对性的优化，保留。
7. `derive` 的编译成共享操作槽 + 复用 `slots/results`、`Aligner` 的单待决时间戳设计：结构简洁且无锁，只需做 ORM-7 的 opcode 化。
8. 读写 `orm` 外部生产代码时已经不使用全局 `Conn/IsQuestDB`（外部引用为 0）：说明 ORM-1 的删除在调用方侧几乎无冲击面，仅需处理 orm 内部与测试。
