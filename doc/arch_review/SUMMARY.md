# 架构重构记录（最终）

本文是 v1.0.0-beta.2 之后架构重构（第 1–22 波）的最终记录：每个领域改了什么、有意保留什么（附实测证据）、破坏性变更、遗留限制与未决事项、累计性能。当前架构的静态描述见 [../architecture.md](../architecture.md)，模块实现见 [../project/README.md](../project/README.md)，每个任务的执行过程见 [progress.md](progress.md)。评审时的逐条取证（行数、符号名）已随重构过期，历史见 git 日志。

## 1. 评审口径与结果

评审按 9 个领域各自编号（BIZ、DATA、ENT、EXE、FAC、FND、ORM、WEB、XC），共 114 条：111 条已完成，3 条经实测后有意保留现状（EXE-2、FAC-9、FAC-11，见 §3），没有未排期的条目。

评分与取舍规则：

- 维度：依赖方向与无环、包内聚与变更边界、抽象与信息隐藏、接口与耦合、复杂度、重复与抽象时机、并发与状态所有权、数据模型与多源一致性（`DataSeries.Values`）、可靠性与可维护性。每条 finding 须给出位置、违反的检查项、收益与性能代价。
- 性能护栏：改热路径前先有 `Benchmark` 基线（`ns/op`、`B/op`、`allocs/op`）；串行交替 A/B；回退 >5% 须说明，>10% 禁止；allocs 不得增加；无基线的性能声称不采纳。
- 不重构的东西（见 §4）与硬约束同样是评审结论。

硬约束（贯穿全部波次，没有被任何改动突破）：`orm.DataSeries.Values map[string]any` 是唯一运行时数据模型（不引入 typed OHLCV 快速路径，自定义字段、类型与 NULL 全程保留）；QuestDB 与 TimescaleDB 同等支持，QuestDB WAL 按“写后读异步”处理；banbot 内不写交易所专属逻辑；单账户单写者、先持久化后发送；`calendar`/`rule`/`pricing` 保持纯标准库。

## 2. 各领域改了什么

### biz / live（BIZ）

- 订单管理器收敛为 `SimBroker`（回测撮合与账本）与唯一的 `TSOrderMgr`；提交语义由 `tsCommitter` 区分（实盘 journal committer；混合回放用 `ReplayHub` + 内存同步 committer，不写文件、无协程）。`SharedOrderMgr` 删除，投影与 TP 阶梯只有一份，远程命令改为命令表。
- 回放中 TP 触发时机的决定：阶梯止盈每个观察 bar 最多触发一档，入场 `StopBars` 按观察到的 feed 收盘 bar 计数，到期入场在推进模拟场所前处理；混合回放输出因此在这些边界上与旧共享路径不同（见 `project/05_biz_orders_live.md`）。
- `biz` 拆为 `biz/{dashboard,account,rolls,orders,trader}` 与 `control`、`biz/dataio`，方向由 `bizDirection` 守护；`live` 包删除，外壳、cron、脚本信号并入 `runtime`，信号内核为 `script/signal`。
- `biz/trader` 的 bar 流水线只有一条，模式差异收进 `BarPolicy`（`backtestPolicy`/`livePolicy`/`plainPolicy`）；串并行共用 `runAccount`，回测永远串行且按 key 排序；账户预解析使每 bar 零 map 查找。
- 业务层只经 `execution/account` 的能力接口使用执行层，只经 `notify` 端口发通知。

### data / exg / goods / calendar / rule（DATA）

- `data` 拆为 `source/pipeline/replay/live/spider/fundamentals/sector/feaserver`；`data/pipeline.BarAssembler` 回测与实盘共用，`FeederSet + Driver` 取代泛型 Provider，订阅安装为状态机；实盘 ingress 用按 sid 哈希的固定 mailbox，spider 与 bot 之间为带类型标记的二进制帧。
- `exg` 拆为 `venue/market/calendarsync/rulemap`。banexg 删除 `BanExchange` 全接口：`Venue` 为核心（身份、市场/币种目录、精度与手续费、录制回放），其余能力是适配器按需实现的小接口，调用方用 `banexg.As[T]`、`exg/venue` 的 `Capability`/`Require` 取用；banbot 删除 `VenueExchange`/`BotExchange`/`GetExg()`，`TestBanexgConcreteTypesAreNeverAsserted` 禁止断言具体交易所类型。`rule.Spec`/`calendar.Template` 是 banbot 类型，`rulemap` 是唯一映射层，有意不迁入 banexg。
- `Calendar.Bind(tf)` 返回 `Grid`（ms 单口径，24x7 算术快路径）；`rule` 解析、校验、展开、冻结，YAML 在 `market/rule/profile`；goods 过滤器统一为 `Filter.Apply(*FilterContext)`；引用同步记忆由调用方持有，RefData 缓存挂在 `orm/catalog.Catalog` 上。
- 品种显示名：banexg `Market.Names` + 14 个适配器填写，banbot 侧 `instrument_name` 边表在市场同步时写入变化的名称（两个后端同一 TableSpec），读模型与 `tool symbols` 暴露 `names`。

### entry / opt / rpc / cli（ENT）

- `entry` 只留组合根与类型化入口：`RunPlan` + `Launcher` 去重 live 启动序列，`Engine` + `RegisterEngine` 注册引擎（mixed 为 factor 宿主 + TS 客体的 Composite）；命令迁入 `cli/<group>`，每个命令自有 `Options{Bind,Validate}`，`config.CmdArgs` 删除，`cli` 在 `entry` 之上，golden 测试锁定 CLI 表面。
- 超参优化：`TrialRunner` + `Runtime.Fork` + `BarWindowCache` 进程内并行 trial（并行 4 约 3.5×，峰值堆 361→195MB），结果写 `trials.jsonl`（格式不变），采样器注册表 `opt/search`，opt 拆 `metrics/report/tools`，报告逐字节由 golden 守护。
- 控制面设置不再经环境变量：工作台 worker 经 `--workbench-spec @path` 传参，生命周期日志用隐藏 `--no-lifecycle`，订单生命周期用 `--order-lifecycle`。`llm` 并入 `web/agent/model`；通知渠道（`rpc`）注入式 `Notifier` + 渠道注册。
- 对外接口：`tool validate-config --json`（类型化 `config.Issue`，稳定规则码 + 字段路径）、`version --json`、`--progress-format json/--progress-fd`、`--error-format json`、只读目录 CLI（`tool symbols/markets/calendar/ranges/sid`，含搜索/游标）、`tool factor-analysis --json`、`tool db-migrate --plan/--apply --json`、回测 detail 的 `marketGrps/assetGrps/settleGrps/policyGrps`、`SignalOrderMsg` 追加多市场字段。

### execution（EXE）

- 包序 `dnum < ledger < store < account < {hub, venue}`，`sim`、`testkit` 并列；根包无文件，live 执行包不依赖 `orm` 与 `sim`；runtime/entry/cmd/execution 之外（含测试）不得 import `execution/{store,hub,venue}`，测试经 `testkit` 构建真实执行栈。
- `ledger.Apply` 纯函数 + 单次提交，`orderfsm` 全状态×事件表与穷举测试，被拒后迟到成交由人工重开命令处理；`dnum.Dec` 去指针；`Instrument` 估值/保证金/结算策略接口，线性与现货保留快速路径。
- Hub：泛型类型化 RPC，同进程直通（本地调用 2–6×），线协议随之变更。
- 存储：WAL 只读连接池与同 tick 组提交，ExchangeFill/OrderState 紧凑二进制（SQLite schema v6）；SQLite 写事务缓冲使单笔 fill 35→22 条语句（`TestFillRunsFewStatements` 守护 ≤24），`StoreFill/SQLite` 约 −29%。打开 schema 版本不为 6 的执行库直接报错。

### factor（FAC）

- 拆为 `factor/{core,store,inputs,panel,portfolio,input,account,expr,runner,strategies/statarb,backtest,research,stat}`；`OpDef` 注册表驱动 expr 与指标，Batch 与增量一致由 81 个算子的性质测试保证；`Validity uint8` 与稠密列使 500 资产动量 −36%。
- `runner.Run` 拆为 Engine 阶段，回放与实盘共用 `runner/step.go` 的 `roundStep` 回合步进核；`Config` 拆为内嵌的 `InputConfig/DecisionConfig/AccountConfig/OutputConfig`。组合管线 Selector→Allocator→Constraints，风险数学统一在 `pkg/stats/risk`，生产统计内核 `factor/stat` 与离线 `lab/*` 分离（`TestLabIsolated`）。
- 账本：`ledger.Ledger` 接口，float64 `Sleeve`（因子回放）与 dnum `BookLedger`（对拍）共用资金费/爆仓规则。
- 注册表：`runner.Registry`、`research.Models` 等显式值，`internal/defs` 的 `Definition` 与 `internal/trial` 的 `Trial`（opt 与 factor 共享）。
- `pkg/exprlang` 是 `derive` 与 `factor/expr` 共用的词法/解析/AST/限额/元数/常量折叠前端（FAC-14，见 §3）。

### strat / runtime / config / 基础层（FND）

- `rtenv.Env`（`Core, Clock, Config, Symbols, Storage, Markets`）取代 5 处依赖袋，`core.State` 拆分，`core.Mode` 枚举替代冗余字段，约 168 个 `With*` 迁移后缀移除；`runtime.Exec`(local/shared/hub) 与 `lifecycle` 类型化；`Runtime.Fork` 供 trial 并行。
- 配置 `Raw → Spec` 两层：结构体 tag 驱动校验、默认值、JSON Schema（`doc/config.schema.json`）与键参考；运行时持不可变 `*config.Spec`（`TestSpecViewIsReadOnly`）。未知键报错；历史快照宽松只读解析。
- 策略 SDK：`OnData` 单一入口、`Spec` + `Handlers`、选项式 `Enter/Exit`；`StratJob` 导出方法 13 个（`Data/Enter/Exit/Position/IsLive/IsBacktest/IsRealLive/IsWarmUp/NowMS` 与 `Orders()/Feeds()/Facts()/Wallet()` 四个值类型 facet），导出字段 7 个，执行状态私有并经 `strat.JobEngine` 访问；引擎内核在 `strat/engine`，JS 适配器在 `script/stratjs`（预编译 Callable，DualMA 9.2→2.3µs/bar，JS/原生约 15×→4×）。
- 关停钩子统一为 `internal/shutdown.Stack`（LIFO、带 ctx、错误合并、幂等）；`utils` 解散为 `pkg/banio/stats/fsx/textx/colls/sysx/cliui/notify`，`com` 拆为 `marketstate`/`sched`。
- 进程级单例（熔断开关、进程登记、脚本宿主接线、BanIO 连接等）收归 `entry.Root`，由 `cli.App` 创建，经 cobra 上下文与 `entry.Process.Root` 向下传递。

### orm / derive（ORM）

- 删除全局存储模式；`Backend` 方言接口使引擎分支只在 backend 内（`TestEngineBranchesLiveInBackends`）；`VersionedTable` 承载 corp_action/membership/calendar/fin/adj/instrument 别名/rule_history。
- `orm/qdbx` 是 WAL 可见性等待、恢复标记与表替换的唯一实现，`Replace` 只接受 `VerifiedPlan`；QuestDB ILP 批写（本机验证 NULL/缺失/自定义列）。
- 拆为 `orm/{storage,calendarstore,catalog,roll,adjust,series,download,refdata,fin,archive,schemas,readmodel,qdbx,sqlitex,ormo,ormu}`，方向由 `TestOrmPackageDirection` 守护；测试夹具在 `*test` 支持包（`TestTestSupportOnlyImportedByTests`）。
- 错误：`orm.DBError{Kind,Code,Op,Retry,Err}` 与 `ErrNotFound/ErrConflict/ErrNotVisible/ErrSchema/ErrCanceled/ErrBackend/ErrReadOnly/ErrMigrationRequired` 哨兵，调用方用 `errors.Is/As`；orm 公开方法 ctx 在前。
- 只读与迁移：`storage.ReadOnly()`（PG `default_transaction_read_only` + 应用层守卫）；迁移为统一步骤列表（Describe/Apply，计划与执行共用），破坏性步骤须 `database.migrate` 显式同意；`orm/readmodel` 经只读 Storage 提供目录查询，无 RuntimeDeps。

### web（WEB）

- `web/op` 的 `Operation` 生成 Fiber 路由、MCP 工具、OpenAPI 3.1 与 `api.gen.ts`（`web/opgen`）；统一 `APIError`、游标分页、认证→同源→权限适配；高于 Read 的操作缺 Principal 解析器时挂载即 panic，live/dev 全路由遍历测试断言未登录、无授权账户与低权限被拒。
- 业务进入 `web/workspace/*`，`web/dev` 非测试代码 8141→约 4050 行（`TestWebAdapterPackagesStaySmall`：单包 ≤3000，`web/dev` 整树 ≤5000、单包 ≤1000）；`wshub.Hub[K]` 每客户端有界队列与写协程（并修复 `FiberConn.WriteText` 与连接回收的数据竞争）。仍手写的仅 WebSocket 升级、multipart 上传、`strat_call` 自由 JSON 体与 Agent SSE，`web/mcp/gateway` 另有 7 处直接 `mcp.RegisterExposed`。
- Dashboard 与统计载荷：登录与 9 个账户/统计接口为带 `schema_version` 的类型化结构体（常量在 `web/live/common/schema.go`，golden 固定）。

### 横切（XC）

- 守卫见 [../architecture.md](../architecture.md) §3：层级与禁止边、包级可变状态、XC-7 四条 AST 规则、goroutine 启动器、圈复杂度、克隆族、gofmt、web 体量。`allowedViolations` 为空。
- XC-5：评审时 188 个函数内被写的包级变量，现登记 5 项（3 个包），均为必须跨实例唯一的身份计数器与无状态性能池/类型记忆；只读查表与 `sync.Once*` 惰性常量由守卫按结构识别，不登记。
- XC-12：`TestCloneFamilies` 的 AST 指纹守卫，扫描到的 21 个克隆族全部合并，`clone_allowlist.txt` 保持为空。
- 后台 goroutine：`internal/goroutine` 的 `Go/Detached/Capture/Sink`，约 115 处非测试 `go` 全部转换；实盘/模拟盘 panic 取消运行并经有序停止返回错误（进程非零退出，先持久化后发送故重启安全），回测返回 `ErrRunTime`；`BenchmarkGo` 1 alloc/op 与裸 `go` 持平。
- 纸面与回测共用规则：dry_run 经 `paperMarketSink` 把已收盘 bar 的市场状态送给模拟场（内嵌 `SharedAccountBorrow.SetMarketState`；独立 Hub 走 `settle-market` 路由），与回测同一 `Instrument.GuardFill`；永续资金费 `funding_policy: venue-rate`（缺省）/`explicit-zero`；期货涨跌停带 `ledger.BarBand`，国内期货规则键 `margin.maint_is_init`，维持保证金不足暂停开仓。
- 死代码：dump 子系统、`PutOrderRes`、`opt_greeks`/`SyncOptGreeks`、`tool test-live-bars`、`dataio.TestKLineConsistency` 等无产出方的整体删除；`deadcode -test` 余项仅为 bandoc 记载的 SDK 与嵌入入口；`KLineSeriesStore` 保留为扩展列写入口。
- CI：`.github/workflows/test.yml`（quality + 真库 test）、`mcp-smoke.yml`、`release-binaries.yml`（打 tag 构建 6 个平台包）、`node.js.yml`（前端）。
- 测试提速：`ExecutionTiming` 增 `ReportJoinTimeout`/`OperationTimeout`，周期 tick 与限流窗口测试改注入时钟。

### 对接契约与信任边界（第 14–22 波）

bansite 对接请求与实测反馈推动的改动，逐条状态见 [../integration/bansite_requests_status.md](../integration/bansite_requests_status.md)：

- 机器可读的 CLI：`--json` 命令统一信封 `{"version":1,"data"|"error"}`，stdout 只有一份 JSON、日志走 stderr；`--error-format json` 的单行致命错误与分类退出码；`backtest --progress-format json`。每个 `data` 带 `schema_version`，形状由 golden 固定（契约见 bandoc `guide/cli_json.md`）。
- 只读读模型 `orm/readmodel`（经 `storage.ReadOnly()`，两个后端）：品种/市场/日历/覆盖目录、K 线（已收盘、未完成、复权、覆盖缺口、收盘价、统计）、基本面行、成分、收益率曲线、汇率（原始行与引擎口径）、能力声明与 schema 状态；对应 `tool symbols/markets/calendar/ranges/bars/capabilities/fin-rows/constituents/yield-curve/fx-rates/market-snapshot/venues/sid`。
- 配置安全：`${VAR}` 展开由 `config.EnvPolicy` 控制（零值禁用），展开得到的值在消息中遮蔽；`RedactConfigText` 对任意配置文本只掩取值；`validate-config --for backtest|live|config`、`--user-level`；`tool check-account` 只读账户体检。
- 策略 SDK 信任边界：稳定 import 集合为符号级，唯一定义在 `internal/sdkset`（`tool sdk-imports --json` 导出）；引擎内核经不可伪造的 `internal/strathooks.Token` 门控；可达面守卫（`sdk_reach_test.go`）保证稳定符号到不了交易所句柄、完整配置、存储句柄与执行写入方；`factor/runner` 的文件访问经 `internal/fsroot`（`os.Root`）限定目录。
- 实盘：owner 执行的账户开仓闸门（`GET/POST /api/bot/open_gate`、`entry_gate.allow_open`、拒绝码 `entries_closed`）；对账周期内到达的指令等待周期结束再裁决（`execution/account/reconcile_cycle.go`）；过期报价跳过当前 tick 而不冻结账户；Hub 账户读取器的缓存戳读原子镜像，不受后台轮询落盘影响。
- 回测：`bt_compat: v0.9` 逐单复现 v0.9.7；无 `market_snapshot` 的离线回测由库内主表合成市场表；`detail.json` 增 `tfScoreMisses`、`annualDaysSource`、`dailyReturns`、`feeBreakdown`；`factor-analysis` 支持多 horizon、多空与组合输出；表达式诊断带位置（`expr.Diagnose`）。
- 迁移工具：`tool config-upgrade`（保留注释与键序）、`tool migrate-strategy`（77 个真实旧策略语料，可编译下限 53；17 个样本在每个可构建版本上都不能编译，可转换的 60 个中 53 个）、`tool db-migrate --plan/--apply`。

### 目录重组

顶层 52 个目录归并为 34 个（第 18 波执行），由一次性迁移工具 `scripts/dirmove` 完成（迁移后已删除）：通用库（`colls fsx textx sysx cliui banio sched stats`、`pkg/stats/risk`）入 `pkg/`，纯市场模型（`calendar rule pricing`）入 `market/`，`control biz/dataio audit` 入 `biz/`，`preflight` 入 `entry/`，`rpc→notify/channel`，`runtimeplan→runtime/plan`，`tools→cli/tool/offline`，`derive→orm/derive`；`go build/vet` 与全量测试通过。有意不动：公开 SDK 路径（`core config btime strat orm exg data execution factor biz entry opt goods kb script`，被 banstrats/banstagy 与 bandoc 引用）、`series`（并入 `rtenv` 会让 Env 句柄包依赖 `orm/fin`，并入 `data` 会让 `strat` 反向依赖 `data`）、`rtenv`、`marketstate`、`research`/`lab`、`tmp`（嵌套模块边界，由 `scripts/module_isolation_test.go` 守卫）。

## 3. 有意保留的设计与实测证据

### 回测撮合与 dry_run 撮合保持分离

回测撮合（`execution/sim`：`OHLCProfile` 纯函数 + `SimBroker`，bar 路径模型、float64、无持久化）与 dry_run 的 `PaperAdapter`（实时 bid/ask、dnum、每次成交落 SQLite journal）输入模型不同。两者已共享的部分是会计内核 `execution.Book`、`Instrument.GuardFill`/`MarketState` 与规则费用。

| 度量（Apple M6，`-count=6` 中位数） | 结果 |
|---|---|
| 回测基线 `BenchmarkBacktestBaseline`（22352 bar、5226 单） | 约 238 ms/run，约 1.35M allocs/op |
| 撮合“判断”在回测中的占比 | `OHLCProfile` 栈 0.9% CPU，单次 13–20 ns、0 alloc；成本在订单状态、账本与回调 |
| `PaperQuoteFill/memory` | 约 6.2 µs/成交，55 allocs |
| `PaperQuoteFill/journal-sqlite` | 约 376 µs/成交（72% CPU 在 WAL commit） |
| 回测改走 Paper 的估算（约 10.4k 次成交） | 内存版 +64 ms（约 +27%，超过 10% 硬停）；落盘版约 +3.9 s（约 16 倍） |

此外 Paper 无法表达 OHLC 日内路径、止损/止损限价缺口规则、OCO、SL/TP 梯度、中途 bar 激活、会话时钟、冻结回放顺序、成交时刻回拨回调与复权价格空间。结论：不并入 Paper，也不抽“撮合内核”包（两侧没有可抽取的重复逻辑）。落地的只有零开销搬迁（撮合进 `execution/sim`，`LocalOrderMgr`→`SimBroker` 去实盘分支，execution 不再依赖 `orm`）。若需“dry_run 用历史 bar 回放”，应作为 `sim` 的 bar 驱动适配器单独设计，而不是改 `PaperAdapter`。

### 执行存储保留内存与 SQLite 两个仓库实现（EXE-2）

`BenchmarkStoreFill`：内存约 40 µs/321 allocs，SQLite 约 370 µs/897 allocs（约 9×）。内存实现服务因子回测与 dry_run 的每笔成交。

- 调 SQLite：`synchronous=OFF` 仅从约 380 µs 降到约 350 µs（−9%），成本在 22 条语句的执行而非 fsync；`:memory:` 同理。
- 单一内存核心 + SQLite 写穿：会让实盘读路径失去 WAL 只读连接池的并发一致快照，且写入仍逐条 SQL；为少约 600 行读语句改动先落库后发送的读路径，风险大于收益。

收敛手段：删除两实现中无生产调用的 15 个方法，`execution/store/repository_parity_test.go` 在两个实现上逐方法执行同一脚本（约 130 步，反射覆盖检查，新方法无对应步骤即失败）并比较回读。仅有的已知差异是文档化的：对不存在事件的过账、超额分配等约束在 SQLite 于事务结束时失败、在内存于调用处失败（事务均失败）。

### 因子 Batch 不改为全量重放 Step（FAC-9）

每个算子的 `OpDef.Step` 是唯一语义，Batch 缺省即重放 Step（`replaySpan`），侧输入/子周期叶子与 Session 共用同一组取值函数；43 个 tav 向量化 `Batch` 是性能实现，由 81 个算子的 Batch == 重放 == 增量性质测试守护。`BenchmarkBatchOperators`（50 资产 × 600 点）：向量化 19.9 ms/45.9k allocs，纯重放 37.0 ms/1.09M allocs（+87% 时间、allocs ×24），超过 ≤2% 门槛，故保留向量化覆盖。

### 因子 Freeze 不做列式抽取，哈希只剩一个编码器（FAC-11）

- 三套数据域（`Values`/`Numeric`/面板 float64）保留：`Values map[string]any` 是边界，`Numeric` 是求值输出，面板矩阵属另一层。
- `Session.loadFields` 已按（轮, 标的, stream）只读一次 `Values` 行，每个所需字段一次 `Number` 断言；CPU 剖面（`MomentumVolatility500Assets` 与 `ArchitectureHotPath/TS/columns-32`）中 `loadFields`/`Number` 不足 0.3%，`Freeze` 自身 9.5%（几乎全是 `CloneRecord` 与内容哈希）。列式抽取只会把同样次数的读取移到 `Freeze`，还需让 `Freeze` 知道 Plan 的 `Inputs()`，并对未被引用的行付抽取成本，故不做。
- 哈希：`store/hash.go` 的 `appendCanonical` 是唯一编码器，`map[string]any` 与 `VersionRecord` 共用同一键序缓存与标量编码，摘要逐位不变（固定摘要夹具与 `legacyContentHash` 参考实现 3 万条随机记录对拍）。`ContentHash(record)` 224B/2 allocs（原 288B/3），`RecordHasher.Digest` 0 allocs 且 −11%。

### 两个表达式编译器共享前端、保留各自函数目录（FAC-14）

`pkg/exprlang`（词法、优先级攀升解析的并集文法、带字节偏移的 AST、深度/节点/字节限额、元数检查、常量折叠）被 `derive`（标量逐 bar 程序）与 `factor/expr`（DAG/列式）共用。函数目录不合并：同名函数的 NaN/无效值语义不同（derive 严格传播 NaN、`std` 为总体差、`ema` 遇 NaN 重新播种；factor 用 Missing/Null/NonFinite 有效性、窗口内跳过无效观察、`ts.std` 带 ddof、`where` 惰性选分支），统一必然改变一方既有结果。有限数据上的重叠函数数值一致，由 `factor/expr/derive_overlap_test.go`（固定目录 + 150 个随机表达式对拍）守护。性能：derive `BenchmarkCompile` 16.6→11.5µs（−30%）、allocs 199→82；factor 编译 allocs 1373→1284；`BenchmarkEval` 0 allocs 不变。

### 其余有意保留

- 保留 float64 `Sleeve` 与 dnum `BookLedger` 两个账本实现：float64 快速路径是因子回放的性能前提，两者由对拍测试守护。
- 圈复杂度例外 3 项（`complexity_allowlist.txt`，上限只许下降）：`Book.Trade`（拆阶段使每笔成交逃逸到堆，`BookTrade` 0→3 allocs、+177%）、`OHLCProfile.MatchPending`（逐 bar 内核，拆分实测 +13~39%）、`goods` 的 `CorrelationFilter.filter`（待下次触碰时拆）。
- 白名单内的 `time.Now()`/`context.Background()`/裸 `go`：逐处写明原因（真实墙钟、注入时钟默认值、组合根、进程边界、fork-join 工作者需 fail-fast）。

## 4. 不重构清单（评审时确认应保持的设计）

- `DataSeries.Values` 与 dnum 作为统一数据/数值载体；`context.Context` 只传取消与 deadline，不用 `ctx.Value` 做服务定位。
- 单写者 `AccountOwner` 与 `DoLocal` 串行模型；先落库后发送的 Prepared→Sending 状态机转移规则；写者租约 fencing、journal 的 QuestDB 可见性处理（只能整体搬迁，不改语义）。
- QuestDB 的“建临时表 → 校验快照 → RENAME”流程与意图恢复文件；PG 的 `sid_registry`（QuestDB 无序列/唯一约束）；256 KiB PG 读缓冲与 `CopyFrom`；`BarFamily` 以数据驱动描述各族列、聚合与复权类别。
- 回测 feeder 保持单线程堆调度（多 goroutine 更慢且结果不一致，确定性优先）；`BarPriority` 哈希排序；`deferOpenBucket` 合并未闭合桶；`determinism.go` 的稳定遍历与 `cachedOpenOrders` 增量补丁。
- `rollBook` + `rollExec`（共享状态机 + 可替换执行器，回测/实盘一致性有测试，是其他重构的范本）；`ts_admission` 的 `admitTimeSeriesEntry`。
- WebSocket 的“监控不得阻塞交易事件循环”的非阻塞发布；`mcp.Registry` 的 Level 机制；登录加固（PoW、login guard、turnstile）与配对协议、凭据生成的算法本身。
- 本地 Unix socket 的 4MiB 上限、禁止未知字段、失败原因不回传的安全策略；`market/calendar/pricing` 的算法与基准；`allocation.go` 的 `big.Rat` 精确量化；`computation.go` 的多消费者 lockstep 共享计算（10 消费者摊销 5.1→2.65ms）；Session 的 `fork/commit` 事务语义。
- 日志批量写（`buffered_log.go`）、`opt/equity_replay.go` 与 `opt/repro` 的确定性比对；`btime.ClockState` 每 Runtime 独立时钟。

## 5. 破坏性变更

升级前逐项确认。用户向的升级步骤见 `bandoc/zh-CN/guide/upgrade_0_4.md`，策略代码迁移表见 `bandoc/zh-CN/guide/strat_api_migration.md`。

| 范围 | 变更 | 处理方式 |
|---|---|---|
| 策略 SDK | `OnData` 单一数据入口（`OnBar` 为主周期语法糖），`OnWs*`/`OnInfoBar` 删除；`TradeStrat` = `Spec` + `Handlers`；选项式 `Enter/Exit`；`btime` 会话常量删除，改用 `calendar.NamedSession`；`StratJob` 导出方法收敛为 13 个（其余移入 `Orders()/Feeds()/Facts()/Wallet()` facet），`job.Eng()` 删除，检查/规划改用 `strat.PlanJob` | 按 `strat_api_migration.md` 的新旧对照迁移 |
| Go 导入路径 | `utils` 解散为 `pkg/{banio,stats,fsx,textx,colls,sysx,cliui}`、`notify` 与 `market/calendar`；`orm`、`execution`、`factor`、`data`、`biz`、`exg` 拆为子包；`factor/statistics` 拆为 `factor/stat` 与 `lab/*`；`com` 拆为 `marketstate`/`sched`；`llm` → `web/agent/model`；`live` 包删除（外壳/cron/脚本信号 → `runtime`，信号内核 → `script/signal`）；`core.ExitCalls/AddExitCall/RunExitCalls/StopAll` 删除，改用 `State.OnExit`/`Runtime.OnClose`（LIFO）；`init()` 副作用改为显式 `entry.SetupProcess()`/`testenv.Setup()`；orm 公开方法 ctx 在前，`InOutOrder.Save(ctx)`；`runner.Config` 拆为嵌入子结构；`exg/venue.PutOrderRes`、`orm.DumpSink` 删除 | 按编译错误迁移；包职责见 `project/README.md` §3；这些包在目录重组后的最终路径见本表「包路径」行 |
| 命令行与嵌入 | 命令迁入 `cli/<group>`，`config.CmdArgs` 删除；`normalizeLegacyFlags` 删除（旧单横线参数不再被改写，统一 `--flag`）；嵌入方由 `entry.AddCommand/RunCmd/RunBackTest(args)` 改为 `cli.*` 与 `entry.RunBackTest(entry.RunOptions)`；子进程用显式参数（`--workbench-spec @file`、隐藏 `--no-lifecycle`），不再读 `BANBOT_OPT_WORKBENCH`/`BANBOT_LIFECYCLE`/`BANBOT_BT_ORDER_LIFECYCLE`；`tool test-live-bars` 删除，实盘不再支持 `--out` 转储 | 命令行用法不变（golden 测试锁定）；嵌入代码按编译错误迁移 |
| 配置 | 未知配置键报错；已存的历史快照宽松只读解析（未知键为警告），重跑仍严格；`UnifiedConfig/RunSpec/Snapshot/PolicyV2/GetConfig` 删除；新增键 `ingress_workers`；`api_server.enforce_legacy_write_roles` 删除（配置中仍写会被拒绝） | 以 `doc/config.schema.json` 与键参考校验配置；旧引擎等价行为用 `bt_compat` 预设 |
| 配置 | `run_policy[].engine` 成为保留键：必须是已知引擎名（`time_series`、`factor` 或二进制注册的名字），拼错或写成非字符串即报 `policy_engine_unsupported`（字段 `run_policy[i].engine`，提示最接近的名字）；此前未知字符串会作为开放参数保留并按时序引擎运行 | 修正 `engine` 的拼写；若 `engine` 原本是策略参数，改名并放进 `params`；`config upgrade` 不猜测，在 review 中报告该键 |
| 回测报告 | 日期分组 `dateGrps`（文本报告的 Date 组、`detail.json`、报告页）按订单出场时间归组（此前按入场时间），与 `today_num`/`statistics` 的「已实现盈亏归出场日」同口径；v0.9.7 夹具的 212 单在季度粒度下 11 行全部变化、20 单换季度 | 需要旧分组时设 `bt_legacy_date_groups: true` 或 `bt_compat: v0.9`（后者与 v0.9.7 报告的行与订单数逐行一致） |
| 配置 | 一个账户只驱动一个场所会话（场所 + 市场类型）。新键 `accounts.<名>.market_type`；`validate-config --for live` 与启动共用 `config.Config.BindAccount`，新增类型化问题 `account_venue_invalid`（多场所而账户未写 `venue`，此前对无凭据的 `dry_run` 账户不报）、`account_market_type_invalid`、`account_session_ambiguous` 与 `market_without_account`（有策略运行在无账户交易的下单市场上为错误，否则警告）；无 `account` 的策略此前在 `dry_run`/回测只跑一个账户（`default` 或排序第一个），现在与 `prod`/`test` 一样跑在全部可交易账户上（`PolicyAccounts` 一条规则），多账户配置的无 `account` 策略因此会在每个账户上交易，不想要时给策略写 `account`；同一场所的现货与合约账户此前无法写出（两个账户拿到该场所的全部市场），实盘会话现在只持有自己账户的凭据；`market_type` 写了但场所没有该类型的市场在加载时即拒绝；受管模拟盘对同一场所不同市场类型的市场返回 `deploy_market_accounts` | 多场所 `dry_run`/实盘每个场所写一个账户（`venue`），同一场所现货加合约每个市场类型写一个账户（`market_type`）（策略不必按账户各写一份）；写法见 `bandoc/zh-CN/guide/multi_market.md` |
| 因子决策网格 | 会话日历市场（A 股、美股等）的因子决策网格由 UTC 倍数改为日历 bar 结束时刻（日线 15:00/16:00 当地收盘，含夏令时），此前当地零点存储的日线所有必需行无效，运行 `completed` 但 `evaluations=0`；现在按交易日决策，3d/1w 的 UTC 锚点仅用于 24x7 市场；决策时刻、`weights`/`events` 输出与评估数量对这类市场都会变化，24x7（加密）结果不变。错位的运行以 `factor_grid_misaligned` 错误结束（状态 `incomplete`），`Result`、`run-completed` 行与 `tool factor-analysis --json` 增加 `issues` | 会话市场的日线/日内因子研究需重跑；确认品种 `calendar_id` 已装载（未解析日历按 24x7 UTC 处理）；不要把数据平移到 UTC 零点 |
| 实盘 | 纯时序机器人不再需要手写 `execution` 声明：`timeSeriesLiveRoute` 删除“缺少显式 `execution` 即拒绝”的规则，引擎从 `pairs`/`wallet_amounts`/`leverage` 推导品种、资本、`margin_rate`（`1/杠杆`）、`max_account_margin`、`max_virtual_gross`、`strategy_gross_limit`、`funding_policy`、`store`、`sender_lease_dir`；新增静态拒绝：显式 `margin_rate` 不在 (0,1] 或与杠杆不符（`margin_rate × leverage < 1`）、非正的风险上限、无品种、缺少结算币种的 `wallet_amounts`、多结算币种无 `base_currency`、两个内嵌账户共用一个账本文件（Hub 账户不检查）；prod/test 持永续且未写 `funding_policy` 时取 `required-stream`；Hub 的发送租约目录缺省为 `<数据目录>/execution/sender-leases`（此前 prod/test 必须显式配置）；Hub 的主机清单现在记录并比较 `PositionMode`/`PaperFunding`（空值按 `oneway`/`venue-rate`，旧清单照常加载）：此前经真实 factory 的首次注册因这两项一边为空一边有值而基线不一致，现在同账户上持仓模式或模拟资金费策略不同的第二个机器人被拒；未设 `execution.hub_socket` 的纯时序 `bot trade`（`dry_run`/`prod`/`test`）改为在进程内承载 Hub（与 `bot hub` 同一个 `serveHub`；私有临时 socket、回环行情端口），不再连接默认 socket 上的外部 Hub，同一账户由外部 Hub 持有租约时本机承载方以 `ErrLeaseHeld` 启动失败；账户只取其市场类型的品种，内嵌账本默认路径含 `<场所>-<类型>`；Hub 的深度快照失败文本改为 `execution: account depth snapshot unavailable: ...`；盘口时间按场所时钟换算（Binance/Aster 的时间端点），主机时钟偏差不再使合约账户注册失败，无法换算时返回类型化的时钟错误 `ClockSkewError`（不再是 `invalid or stale account depth timestamp`）；`accounts.json` 在文件锁下读取合并写回；`tool check-account` 增 `clock_offset_ms`；Hub 机器人运行时沿用其 Hub 账户名（dry_run 的非 `default` 名账户此前没有作业）；受管模拟盘不再要求显式 `hub_socket` 与执行键；`validate-config --for live` 增加 `execution_*` 问题码与 `execution[]` 字段（含 `hub: in_process\|external`） | 已有显式声明的配置照常运行；此前靠外部 Hub 默认 socket 运行的机器人须写 `execution.hub_socket` 才继续使用它，否则承载自己的 Hub；此前靠“缺声明被拒”暴露的配置问题现在在 `validate-config --for live` 给出具体码；Hub 已注册后改推导依据（`wallet_amounts`、`leverage`、`pairs`）同显式值一样被拒，需停 Hub 与机器人后重新注册 |
| 配置 | 多账户的推导按账户所绑场所会话：账户只取其会话的市场里的品种，结算币种与资本只取自己的（此前每个账户都拿到全部品种并按它们推出的币种结算，币种不同的账户互相拒绝对方的品种）；新键 `accounts.<名>.wallet_amounts` 覆盖根级 `wallet_amounts`；`prod`/`test` 下两个账户结算币种相同且都沿用根级金额报 `execution_capital_shared`（根级金额不拆分）；预检的 1/3 余额下限只比较账户自己的结算币种；首次建账要求真实现金不小于声明资本（此前只要求不小于策略本金之和）；`HubAccountConfig` 增加 `AccountCapital`，`BootstrapCapital` 之外新增 `BootstrapDeclaredCapital` | 同币种多账户在 `accounts.<名>.wallet_amounts` 写各自额度；资本大于账户真实余额的配置现在会在首次启动被拒绝，请把 `wallet_amounts` 调到不高于真实余额 |
| Hub 与机器人 | 泛型类型化 RPC 的线协议变更，Hub 与机器人必须同一构建；spider↔bot 改为带类型标记的二进制帧（int64/float64 位精确/NULL）+ 整数 topic，不再是 JSON | 两端同时升级 |
| 执行库 | 执行 SQLite 库升级到 schema v6（OrderState 紧凑二进制），旧版本程序无法读取；删除旧共享检查点导入、v1–v5→v6 就地升级、`exec_migration`/`exec_legacy_source` 读取与 `LegacyMigration` 基线；打开 schema 版本不为 6 的库直接报错 | 升级前备份；持有 v5 及更早执行库的用户须先对账户平仓、撤单、清理 journal（Flatten）后再删除旧库，见 `execution/hub/HUB.md`；升级后不要回退旧版本 |
| Web 安全 | `POST /api/kline/csv/upload` 需登录且需 operate/trade/admin 角色；高于 Read 的操作缺 Principal 解析器时启动即失败；写接口始终校验账户角色，`/api/strat_call` 只接受 `trade`/`admin` 账户 | 在 `api_server.users[].acc_roles` 给写操作账户配置足够角色（默认模板 `ban` 为 `admin`），无 `acc_roles` 的用户变为只读 |
| 日志与通知 | 日志统一经 `banexg/log`，字段名统一；进程级邮件队列删除，未配置 SMTP 时邮件渠道返回 “SMTP not configured” | 依赖旧字段名的检索/告警需调整；使用邮件通知须配置 SMTP |
| JS 策略 | `ctx.ta` 参数错误改为可捕获的 TypeError | 依赖旧的静默行为的脚本需检查 |
| 回测/研究 | research 进程内执行，dev 回测默认子进程（`BANBOT_BACKTEST_EXECUTOR=inprocess` 改进程内）；超参 trial 进程内并行，结果写 `trials.jsonl`（格式不变），不再解析文本日志 | 外部脚本如解析旧日志需改读 `trials.jsonl` |
| 数据与序列 | 无产出方的 `opt_greeks` 序列与 `SyncOptGreeks` 删除（不建表、不做 DROP 迁移）；债券条款随 `series ref-sync --bonds` 同步 | 无需操作 |
| 包路径 | 顶层目录 52 → 34：`colls fsx textx sysx cliui banio sched stats` → `pkg/<name>`，`quant/risk` → `pkg/stats/risk`，`calendar rule pricing` → `market/<name>`，`control audit tools/dataio` → `biz/<name>`，`preflight` → `entry/preflight`，`derive` → `orm/derive`，`rpc` → `notify/channel`（包名 `channel`），`runtimeplan` → `runtime/plan`（包名 `plan`），`tools` → `cli/tool/offline`（包名 `offline`） | 外部代码改 import；策略源码用 `tool migrate-strategy` |
| 配置变量 | 字符串值内只展开 `${VAR}` 与 `${VAR:-默认}`，`$${` 为字面量；裸 `$VAR` 不再展开；未设置的变量报 `env_var_missing` | 把 `$VAR` 改成 `${VAR}` |
| CLI | `version --json` 的 `banbot` 键改为 `version`；`tool symbols` 删除 `--symbol`/`--after-id` 与旧输出形状（改用 `--q`/`--cursor`）；`tool test-live-bars` 删除；破坏性数据库迁移须 `database.migrate: true` 或 `tool db-migrate --apply` | 调整脚本与部署配置 |
| 模拟盘 | dry_run 永续默认按场所真实资金费率记账（`funding_policy: venue-rate`）；纸面成交执行与回测相同的时段、竞价、涨跌停、停牌守卫；写接口一律校验角色（无 `acc_roles` 的用户只读） | 需要旧行为时设 `funding_policy: explicit-zero`；给用户配置 `acc_roles` |
| 回测结果 | 纯 Stop 入场单的 `StopBars` 在回测中生效（此前只在实盘生效）；数量按十进制相乘（只影响末位）；`bt_compat: v0.9` 预设只含 `bt_legacy_exit_price`、`bt_legacy_open_equity`、`bt_legacy_stability`、`bt_legacy_tf_score`、`bt_legacy_date_groups`，不再打开 `bt_legacy_intrabar` | 使用该组合的策略重跑回测；需要 v0.4.2 之前的 bar 内路径时单独设 `bt_legacy_intrabar` |
| 输出契约 | `--json` 命令的日志改走 stderr；`detail.json` 的 `fxUnavailable`、`rejectCounts` 与各列表字段恒输出；`strat/engine` 的 `RebalanceBatchWeights`、`InverseVolWeights` 等移入 `strat` | 解析 stdout 的脚本无需再过滤日志；策略改 import |
| 配置解析 API | `config.ParseRaw/ParseSpec/ParseSpecFiles/ParseStored/UpgradeConfig` 末位须传 `config.EnvPolicy`（零值为禁用展开）；已存快照与托管部署按禁用解析；web 请求携带的配置默认不展开；写出的配置把 `${` 转义为 `$${` | 嵌入方按信任级别传 `EnvExpandAll()`/`EnvAllow(...)`；托管配置不再使用 `${VAR}`；需要时以 `web --env-expand` 启动 |
| 策略 SDK 边界 | 稳定 import 集合细化到符号级（`strat`、`orm*`、`factor/runner`、`banexg*`、`zap`）；`RuntimeConfigFor` 不再导出；`RegisterStrategy` 重名时 panic 而不覆盖；引擎构造函数（`NewJob`、`InvokeFactory` 等）移出稳定集合；`strat.Kernel`、`UnregisterStrategy`、`ReplaceStrategy`、`RegisterStrategyResolver` 须持 `internal/strathooks.Token`（模块外无法取得）；`factor/runner` 的文件读写经 `internal/fsroot` 限定在数据目录与配置文件所在目录 | 用 `tool sdk-imports --json` 同步白名单；测试中替换策略改用 `engine.ReplaceStrategy` |
| 实盘执行 | 对账周期进行中到达的指令等待该周期结束再判定，不再以“账户未对账”拒绝；挂单 tick 内报价过期时跳过该 tick，不再冻结账户；合约换月先读取已提交的订单再判断持仓；`--progress-fd` 使用私有副本描述符；账户级暂停开仓的原因（操作员关闭、止损暂停、维持保证金不足、下单限速停机）合并为 owner 执行的开仓闸门，期间新入场以类型化 `entries_closed` 拒绝；操作员关闭与止损/保证金暂停时计划收敛为只减仓，被压回的因子/策略目标同样以 `entries_closed` 报告 | 按 `entries_closed` 识别被闸门拒绝的入场；Hub 与机器人同一构建 |
| 配置校验 | 一个市场声明多个 `quote`、或 `type: inverse` 市场未写 `base_currency` 时报 `base_currency_ambiguous`（此前静默取第一个） | 在配置里写明 `base_currency` |
| 回测选品 | 固定品种池且只有一个候选周期时不再按 `min_tf_score` 剔除；权重回放下未配过滤器时显式 `pairs` 直接作为品种集合；全部被剔除时报错 | 需要旧行为时设 `bt_legacy_tf_score`（`bt_compat: v0.9` 已包含） |
| 订单消息 | `SignalOrderMsg` 升到 `signal_version` 3，新增 `is_exit`、`position_side`（`bot_orders` 同步给出 `enter_intent`/`exit_intent`）；`RedactConfigText` 只掩取值、保留键名 | 消费方按版本解析 |
| banexg | `BanExchange` 全接口删除：`Venue` 为核心接口，其余能力为按需实现的小接口（`banexg.As[T]`）；查不到订单统一返回 `CodeOrderNotFound`（grvt、longbridge、okx）；`Market.Active` 由 `Status` 推出（suspended 即非 Active） | banbot 与 banexg 同时升级；直接使用 banexg 的代码按编译错误迁移，按错误码判断“订单不存在” |
| 后台任务 panic | 实盘/模拟盘的后台 goroutine panic 取消所属运行，经有序停止后进程非零退出；回测返回 `ErrRunTime` | 由进程监管方重启（先持久化后发送，重启安全） |
| 数据库启动 | 库里没有 banbot schema 且 `database.auto_create: false` 时启动失败并报 `db_migration_required` | 开启 `auto_create` 或先运行 `tool db-migrate --apply` |
| 因子表达式 | `in_index`/`has_flag`/`member` 的组参数在编译期校验（只接受裸代码或同类规范 id）；回放与实盘在成分库不存在该组时报错 | 修正表达式中的组 id，先同步成分数据 |
| 离线回测 | 无 `market_snapshot`、离线且场所无法给出市场表时，市场表由库内品种主表合成；品种事实缺失时以 `ErrFactsMissing` 失败并逐项列出 | 先联网同步一次市场，或用 `tool market-snapshot` 固定输入 |
| 回测指标 API | `metrics.MeasuresByReturns(returns, annualDays)` 返回 `(metrics.ReturnMeasures, error)`（字段 `Sharpe`、`Sortino`、`AnnualReturn`），不再是 `(sharpe, sortino, err)`；`detail.json` 增 `annualReturnPct`/`annualReturnDays`/`annualReturnMethod`/`annualReturnReason`（恒输出，`schema_version` 仍为 1），文本报告指标表恒多一行 `Annual Return %`（表格列宽随之变化） | 调用方改取结构体字段；按行/列宽解析文本报告的脚本改读 `detail.json` |
| 致命错误码 | `--error-format json` 下，带 banexg 错误码（`errs.Code*`）的失败不再一律是 `internal_error`/退出码 1：参数类为 `invalid_param`/`invalid_data`/`not_supported`/`data_not_found`（3），文件读写为 `io_read_failed`/`io_write_failed`（6），鉴权为 `auth_failed`（8），网络/远端为 `net_error`/`remote_error`/`rate_limited`（5），取消为 `canceled`、超时为 `timeout`（7），订单类为 `order_rejected`/`low_funds`（9）；`ErrFactsMissing` 为 `facts_missing`（4）；运行计划规则拒绝为 `bad_config`（`detail` 为规则名）；以运行期码包裹的取消为 `canceled` | 按 bandoc `cli_json.md` 的码表处理；把退出码 1 当作“可重试的内部错误”的调用方需重新分类 |
| 账户体检 | `tool check-account --json` 升到 `schema_version` 2：按市场类型逐个报告（`accounts[].market_types[]`，原账户层的 `position_mode`、`account_mode`、`margin_mode`、`trade_allowed`、`withdraw_allowed`、`ip_any`、`summary`、`errors`、`warnings` 移入其中），新增 `selection` 与 `--type`；缺省检查配置给账户声明的每个市场类型（此前只查一个会话，绑定多个类型的账户被整体跳过并以 0 退出）；不再打开只做数据源的场所；`wallet_amounts` 下限只在账户恰好声明一个市场类型时检查；需要 banexg 含 `Description.AccountMarkets` | 按版本 2 解析；多类型账户此前为 0 的退出码可能变为 2 |
| 实盘启动账户检查 | `preflight.VerifyLiveAccounts` 与 `tool check-account` 共用 `checkAccountTypes`：市场集合绑定到券商的每个账户（不论账户簿有无其配置、是否 `no_trade`）在其每个市场类型的会话上检查，任一类型失败即整个账户失败；无法检查（场所不可达、凭据被拒、市场表加载失败、运行时状态缺失）由“记 WARN 后继续”改为阻止启动；多个账户的机器人在全部账户通过之前不越过检查阶段。`wallet_amounts` 下限在声明多个市场类型的账户上由“只告警”改为取各声明类型中余额最大的钱包比较，不达标则各声明类型失败（`check-account` 的退出码可能由 0 变 2，原警告文本消失）。`preflight.AccountMarginAware` 删除 | 余额不足的多类型账户补足资金或调低 `wallet_amounts`；直接调用 `VerifyLiveAccounts` 的装配须提供运行时状态 |
| `OnPostApi` 调用方记录 | `strat.FnOnPostApi` 的第一个参数由 `*core.ApiClient` 改为 `*strat.ApiCaller{User, Roles}`，`core.ApiClient` 删除：策略不再得到 API 令牌、客户端 IP、User-Agent 与其他账户的角色；`Roles` 只含回调所收 job 的账户。`tool sdk-imports --json` 的 `strat` 符号增加 `ApiCaller`；可达面守卫新增凭据规则 | `tool migrate-strategy` 改写类型与 `AccRoles`；使用 `Token`/`IP`/`UserAgent` 的策略按 `manual` 提示改用 `caller.User` 与 `allow_ips` |
| 策略 SDK 边界 | 稳定集合：`gonum.org/v1/gonum/optimize` 由整包改为按符号（`tool sdk-imports --json` 中 `mode` 由 `module` 变为 `symbols`），去掉持有标准输出写句柄的 `Printer`、`NewPrinter`；`core` 增加 `OdDirtShort/OdDirtBoth/OdDirtLong`、`OrderTypeEmpty/Market/Limit/LimitMaker`、`IsLimitOrder`、`AmtDust`、`SplitSymbol`。`tool migrate-strategy --json` 的 `skipped[]` 新增规则 `outside-stable-set`（迁移后仍在稳定集合之外的每个符号一条，追加在末尾，`skipped` 计数上升）；`core.MinStakeAmount`、`orm.GetExSymbol*`、`orm.GetSymbolByID` 的 `manual` 原因文本变化；`float64(core.OdDirtX)` 直接改写为 `strat.X` | 使用 `optimize.Printer` 的策略改为自行记录迭代；按规则 id 而非条数解析 `skipped[]` |
| 机器人 journal | `Journal.Commands` 有上界：已完成命令 24 小时后（超过 5000 条时从最旧起）移除，在 `Journal.RetiredCommands` 留墓碑 30 天（至多 2 万）；墓碑内的 `CommandID` 再到达时 `enter`/`exit` 返回 `ErrCommandRetired`（此前总是返回缓存结果），审批证据对其返回 `hub_expired`；journal 增加可省略字段 `DoneMS`、`RetiredCommands`，旧 journal 照常加载，旧命令从首次扫描起计时 | 策略不要在命令完成一天后重放同一 `CommandID` 期望得到原订单号；按 `ErrCommandRetired` 识别；无其他操作 |
| SQLite 文件 | 执行账户库、订单库、发布库使用增量 auto-vacuum 并自动回收空闲页与 `-wal`；旧版本创建的库在升级后首次打开时经一次完整 `VACUUM` 转换（需约 2.5 倍库大小的空闲磁盘，4 GiB 以上不自动转换，条件不满足时记日志并保持原样）；新增包 `internal/sqlreclaim` | 升级前保证数据盘有空闲空间；超大库按需离线 `VACUUM`；转换后的库仍可被旧版本读取 |
| 配置键文档 | 每个配置键（含 `advanced.go` 表驱动区块的 246 个区块键）都有 `doc`/`doc_zh`（`config/advanced_docs*.go`），JSON Schema 与 bandoc 参考表按键生成；`TestEveryConfigKeyIsDocumented` 缺文档即失败。`factor.universe` 区块现在接受 `mode: members/index_members`、`group`、`exclude_groups`（此前校验拒绝了因子引擎与文档都支持的键） | 无需改动；此前被拒的写法现在通过 |
| Web UI 年化与 `bt_research_curve` | UI 的收益热图、滚动 Sharpe、跟踪误差与信息比率改读 `dailyReturns` 与 `annualDays`，公式与 `metrics.MeasuresByReturns` 相同（总体标准差，`max(1, round(annualDays))`），不再用 √365 与样本标准差；年化收益直接显示 `annualReturn*`。`bt_research_curve` 的输出增 `dailyReturns`、`annualDays`、`annualDaysSource`、`annualReturnPct/Days/Method/Reason`（只增字段）。共享夹具 `opt/metrics/testdata/return_measures.json` 由 Go 与前端测试共同断言 | 重建前端（见 08「前端重建与打包」）；报告页的滚动 Sharpe 与对比页的跟踪误差数值会随之变化 |
| Web UI 过期内容 | 在线策略编辑器的 `包名.` 补全改由 `internal/sdkset/sdk_import_set.txt` 生成（`sdk_symbols.gen.ts`），移除已不存在的 `utils`/`btime`/`biz`/`exg`/`rpc` 与旧 `strat`/`core`/`config`/`orm` 符号；`AllConfig.svelte` 示例删除已忽略的 `retention`（示例由 `TestFrontendConfigExamplesLoad` 严格解析）；拒单原因标签补齐 `entries_closed` 等 10 个码；`dateGrps` 标题改为按出场日 | 无 |
| 实盘持仓模式 | 新配置键 `accounts.<名>.position_mode`（`oneway` 默认 / `hedge` / `auto`），内嵌启动、Hub 注册与 `tool check-account` 共用同一判定（`preflight.EvaluatePositionMode`）。此前内嵌启动不拒绝双向账户而 Hub 注册与 Binance `VerifyExecution` 一律拒绝；现在双向账户在默认 `oneway` 下仍被拒绝（类型化问题 `position_mode_mismatch`），设 `hedge`/`auto` 才会以双向交易（仅 Binance 实盘）。`tool check-account` `schema_version` 2 → 3（合约市场类型新增 `position_policy`、`position_issue`）；新增 `tool position-mode`、Dashboard 持仓模式面板（`POST /position_mode`，`admin`）。其余两项决策：实盘有账户时杠杆分档加载失败不再回退默认分档而是启动失败（回测/数据/无凭据不变）；场所不报告交易权限时仍放行，改记 `trade_permission_unknown` 告警 | 双向账户的用户：要么把账户切回单向，要么配置 `position_mode: hedge`/`auto`；脚本解析 `check-account` 输出的升级到 `schema_version` 3；依赖“分档加载失败仍启动”的实盘部署需先修好凭据/网络 |
| 配置：`timeframes` | 删除键 `timeframes`（根与 `run_policy[]`，逗号分隔周期）：严格加载以未知键拒绝（`ParseStored` 读历史快照时只给警告）；运行时对旧 `timeframes` 的回退（`Config.TimeFrames`、`RunPolicyConfig.TimeFrames`）删除 | 运行 `bot tool migrate-strategy`（或 `tool config-upgrade`）：改写为 `run_timeframes: [..]` |
| 迁移工具 | `tool migrate-strategy` 由“单目录改写 `.go`”改为批量转换：参数为多个目录/文件，同时转换旧配置 `.yml`，新增 `--out`、`--diff`、`--bt-compat`，别名 `migrate`；`--json` 升到 `schema_version` 3（`files[]{path,kind,status,applied,sites[],notes[],error}` + `summary` + `needs_manual`，取代 `changed_files`/`skipped`/`failed`），有失败或 `manual` 位置时退出码 1；`tool config-upgrade` 报告升到 `schema_version` 2（新增 `notes`），旧回测配置默认追加 `bt_compat: v0.9`（`--bt-compat never` 关闭）；新增 `tool compare-orders` | 解析旧报告字段的脚本改读新结构；要得到当前默认回测行为，转换后删除 `bt_compat: v0.9` |
| 配置：无人读取的键 | 删除 `api_server.verbosity`、`bt_in_live`（`cron/account/mail_to`，该功能不存在）、`kline_source`、`watch_jobs`、`account_pull_secs`、`odbook_ttl`、`put_limit_secs`、`margin_add_rate`、`bt_legacy_wallet_price` 与 `llm_models.*.{timeout_rate,prompt_price,completion_price,cache_price}`；严格加载把它们当未知键拒绝，已存快照宽松读取（警告），`tool config-upgrade` 删除并列入报告（`UpgradeRemovedKeys` 新增路径段 `*` 匹配映射条目）；启动时对 `put_limit_secs/odbook_ttl/account_pull_secs/margin_add_rate/bt_in_live` 的“被忽略”告警一并取消 | 运行 `bot tool config-upgrade` 或手动删除这些键；`min_open_rate` 与 `charge_on_bomb` 仍被读取，保留 |
| `tool position-mode` 取账户租约 | 命令在切换前取生产机器人围栏发送器的同一把物理账户租约（键 `SenderIdentity({Venue.SessionIdentity, 账户})`，目录 `execution.sender_lease_dir`）；该账户的生产机器人运行中时以 `account_in_use` 失败（此前不取租约，可绕过单写者）。测试网机器人持有测试网身份的租约（命令须带 `--env test`）；Hub 机器人不持有该租约，命令不能替它互斥 | 运行中的机器人从 Dashboard「持仓模式」切换；脚本在停机后调用 |
| `/performance` 响应 | `items[]`/`enters[]`/`exits[]`/`group_sta` 元素新增 `winRate`（`winNum/closeNum`），响应新增 `total`（请求范围内全部已平仓订单的合计）；成功响应此前缺 `schema_version`（为 0），现为 1；页面不再自算胜率与合计；另新增 `durations: {wins, draws, losses}`（请求范围内盈利/持平/亏损已平仓订单的平均持仓秒数，没有订单的一类为 0；此前页面读取该字段但后端从不返回，三个时长恒显示 00:00） | 只增字段，无需处理 |
| 因子运行目录与 `factor-analysis` | 因子 `backtest --out` 与新增的 `research --out` 在运行目录写 `run-manifest.json`（`schema_version` 1，`kind: factor_run`）；`factor-analysis` 先读清单定位事件流，清单存在但损坏、版本或 `kind` 不识别、路径越出目录时以 `invalid_artifact` 失败（此前不读清单，忽略它）；没有清单的旧目录仍回退到 `events.jsonl` / `run/events.jsonl`。因子策略条目新增键 `screen`（选股漏斗），含 `screen` 的配置在旧版本上因未知键被拒绝；`doc/config.schema.json` 与配置参考随之更新。新增命令 `factor-values`、`screen`、`tool market-block`、`tool suggest-values`，不改变既有命令的输出 | 脚本读运行目录时用 `run-manifest.json` 的 `artifacts[]` 找文件；旧目录无需处理 |
| 多账户 API 服务 | 一个机器人的多个账户共用同一个 `api_server`（一个端口、按 `X-Account` 分发到各账户自己的运行时），此前多账户时不启动 API；`entry.accountDashboardConfig` 不再拒绝多账户；嵌入方可用 `web.NewServer(root)` + `Attach`，`web.StartApi` 仍是单账户入口；`access.RegConnectAPI` 拆为 `RegConnectExchange`（共享）与 `RegConnectBot`（账户） | 多账户机器人升级后会开始监听配置的端口，核对 `api_server.users[].acc_roles` 对每个账户的授权；原先每账户一个机器人进程各占一个端口的部署不受影响 |
| 审批日志目录 | 进程内有多个可交易账户时，审批日志目录由 `<数据目录>/approvals` 改为 `<数据目录>/approvals/<账户>`；真实账户 MCP 审批按各账户自己的运行时判定（每个账户各有服务，多账户进程里同样可用） | 多账户此前没有审批日志可迁移；单账户部署目录不变 |
| 网关链路 | `gateway_link` 一条链路上报进程内全部账户（此前只在单账户时启用），`gateway_read` 按 `X-Account` 选读取器；`gwlink.NewGatewayLink`/`StartGatewayLink` 仍是单账户封装，新增 `NewGatewayLinkShell` | 节点令牌与 `grants` 须覆盖机器人的全部账户，否则网关拒绝 hello；“每账户一个节点进程”的部署不受影响 |
| `strategy_equity` | 新增只读接口 `GET /api/bot/strategy_equity` 与 MCP 工具 `get_strategy_equity`（`schema_version` 1），`detail.json` 增 `strategyEquity`（旧文件没有），都是增补 | 无需操作；MCP 级别表的 `read` 级多一个工具 |
| `env: test` 实盘接线 | `config.ValidateLiveEnv` 与 Hub 环境白名单接受 `test`（此前只接受 `prod`/`dry_run`，报 `testnet live trading is not supported ...`）；`core.RealEnv` 统一判定“真实账户环境”。交易场所没有测试环境时启动以 `venue_no_testnet` 拒绝（banexg `Description.TestKind`，`env: test` 不回落到生产主机，`Select` 对无测试主机的场所返回 `CodeSandboxNotSupport`）。`env: test` 下行情会话读生产公共数据（无凭据），只有下单会话连测试网；非实盘运行（回测等）里 `env: test` 的会话按 `dry_run` 处理。`hub.NewEmbeddedHub(parent, env, account, tick)` 增加 `env` 参数（`prod`/`test`） | 此前能启动的 `env: test` 只有回测等非实盘运行，行为不变（仍不连测试网）；实盘 `env: test` 须配 `accounts.<名>.test` 凭据，缺失以 `account_credentials`（字段 `accounts.<名>.test`）拒绝；嵌入方调用 `NewEmbeddedHub` 补 `env`（`execution/testkit.NewEmbeddedHub` 签名不变，固定 `prod`） |
| 受管模拟盘多市场 | `deploy.SoleMarket` 换成 `deploy.DeployMarkets`/`PlanMarkets`：部署取配置全部市场（1–16 个），每个下单场所一个模拟账户。`POST /api/dev/deploy/preview` 增 `accounts`（市场标签→账户），响应增 `markets[]`；`deploy/options` 增 `markets[]`；`live-preview` 增 `accounts`，响应增 `markets[]`（逐市场 `ready` 与检查项），检查项增可选 `market`/`account`；`Manager.Start(id, port, cfg, dataDir, strategyDir)` 去掉 `account` 参数，`Paper.Inspect` 的账户参数由 `string` 改为 `[]string`；运行记录 `result.json` 改为 `markets[]` 分节，`Run` 视图增 `markets[]`（顶层 `account`、`lifecycle` 仍是第一节的）。多账户时根 `pairs` 不写入部署配置，品种随策略条目归属各账户 | 单市场部署的请求与响应形态不变（只多出 `markets`）；旧运行记录（顶层 `account` + `journal`）读取时归一为一个无标签分节，写回只写新形态；嵌入方调用 `Start`/`Inspect` 需改签名 |
| banexg 客户端订单号特征 | `ClientOrderTraits` 增加 `Scope`/`Window`、`Evidence`（`documented`/`inferred`/`unknown`）、`Source`/`Retrieved`、`MaxLen`/`Charset`、`Note`；`ResendDetectable()` 只在 `documented` 且作用域为 `forever`/`window` 的拒绝/幂等场所上为真。banexg 的 35 个场所中 7 个 `documented`、14 个 `inferred`、14 个 `unknown`（`unknown` 的场所不得凭同 id 重发）；Bybit 110072/170141、Bitget 25212/43118/45034、KuCoin 102426/300018/400754/126044、MEXC 合约 2042 此前未映射（Bybit 110072 为 `CodeParamInvalid`），现与其他场所一样映射为 `CodeDuplicateRequest` | 按 `CodeParamInvalid` 等旧码识别重复订单号的调用方改按 `CodeDuplicateRequest`；banbot 不读这些字段做决策，无其他操作 |
| banexg 按客户端订单号查单的声明 | `ClientOrderTraits.LookupByClientID`、`LookupClosed`（bool）删除，换成 `Lookup`（`ClientLookup`：`any`/`unspecified`/`open`/`none`，空值=未知）、`LookupWindow`、`LookupEvidence`/`LookupSource`/`LookupRetrieved`/`LookupNote`；新增 `CanLookupByClientID()` 与 `NotFoundProvesAbsent(age)`（要求 `any`、`documented` 且保留期有文档：正的 `LookupWindow` 内，或 `LookupWindowUnlimited`；`LookupWindow`=0 表示文档未写保留期，不是无限期；目前只有 bybit 7 天内成立）。35 个场所全部重新声明（`any` 13、`unspecified` 4、`open` 5、`none` 6、未知 7）。binance/aster 的 `FetchOrder` 在只有 client id 时不再发送空 `orderId`，并声明为 `any`；两者都缺时返回 `CodeParamRequired` | 读 `LookupByClientID`/`LookupClosed` 的调用方（站点的黄金表 `resend_venues.golden`）改读 `Lookup`/`CanLookupByClientID()`，重发判断改用 `NotFoundProvesAbsent(age)`；原先 `LookupByClientID=false` 的 binance、aster 现在为可查；`LookupClosed=false` 不再等于“未声明”，见 `none`/`open`/`unspecified`/空 |
| `tool migrate-strategy --json` 站点行号 | `schema_version` 3 → 4：`sites[].line` 统一为**原文件**（转换前）行号，新增 `new_line`（转换后文件里同一处的行号，只在转换删除了该处代码时省略）。此前 `manual` 站点的 `line` 是转换后文件的行号，`review` 站点是发现它的那一轮改写所面对的中间源码的行号，两者坐标不同且未说明；文本输出的 `path:line` 同样改为原文件行号，行号不同时附 `(converted file line N)` | 取行号显示原代码的消费方（站点迁移面板的「在代码中查看」）左侧用 `line`、右侧用 `new_line`；按 `schema_version` 3 解码的消费方升级到 4，不能再把 `manual` 的 `line` 当作转换后行号 |
| `screen` 默认起点与 `no_decision` 错误体 | 无 `--from` 时回放起点向下对齐到该策略决策网格（日频 UTC 零点、小时频整点、多日线引擎原点），此前不对齐的起点使日频回放没有任何决策（`no_decision`）；`no_decision` 的 `error.details` 新增 `reason`、`from_ms`、`earliest_from_ms`、`earliest_from`、`decision_interval_ms`（只增字段）。没有因子策略的配置在回放之前返回 `no_factor_policy`（此前 `factor-values`/`screen` 得到泛码 `query_failed`），`research` 的同类错误可用 `errors.Is(entry.ErrNoFactorPolicy)` 识别（错误文本不变） | 显式 `--from` 应落在决策周期边界上；`query_failed` 里等候 `no_factor_policy` 的消费方不需改动 |
| 隐式下载/安装 | 任何命令都不再下载或安装软件（`--net-off` 与否一样）：`OpenStorage` 在本机 QuestDB 未运行且未安装时返回 `core.ErrStorageBackendMissing`（CLI `storage_backend_missing`，退出码 10，消息写明 `bot tool install-questdb`），此前会下载并安装（`--net-off` 也不阻止）；本机 QuestDB 只在数据库主机是回环地址时才会被启动，远程主机连不上直接 `db_conn_failed`（此前也会在本机安装）；`trade` 缺少 Web UI 资源时只提供 API、不下载（此前下载 `dist.zip`，失败则启动失败），`bot web` 联网时仍自行取得、`--net-off` 下不下载。新增显式命令 `tool install-questdb`、`tool install-ui`（`--net-off` 在请求前拒绝）；`tool validate-config --for live|backtest` 增加 `storage` 字段与 `db_type_unset`/`db_type_ambiguous`/`storage_backend_missing` 警告；`storage.InstallQuestDB`/`ui.InstallAt` 是仅有的安装入口，`ui.ServeStaticAt` 增加 `Options` 参数 | 首次使用与受管 worker 镜像先执行一次 `bot tool install-questdb`（或自行部署 QuestDB/TimescaleDB）与（需要 UI 时）`bot tool install-ui`；在启动前用 `tool validate-config --for live` 查看 `storage.needs_install`；把 `storage_backend_missing`（4）按“环境缺失，需人工安装”处理而不是重试 |
| `--json` 查询失败的错误码 | 不带自有码的失败（数据库连不上、没有 `database` 段、配置文件读不了、存储后端未安装等）此前一律是 `query_failed`；现在取与 `--error-format json` 相同的分类码（`bad_config`、`db_conn_failed`、`storage_backend_missing`、`io_read_failed` ...），`message` 为固定安全文案，`error.details{reason, field}` 带规则码与字段（无 `database` 段：`database_required`/`database`，新增 Issue 码 `config.CodeDatabaseRequired`），只有无类别的才保持 `query_failed`；退出码仍为 2。`screen` 的 `--from` 晚于 `--asof`（及 as-of 晚于当前时间）此前得到泛码，现为 `no_decision`/`from_after_asof`（其余原因不变） | 按 `error.code == "query_failed"` 判断“失败”的消费方改为判断 `error` 是否存在，并按 `bad_config`/`db_conn_failed`/`storage_backend_missing` 区分原因；读取模型命令（`tool symbols` 等）的 `invalid_config`/`database_unavailable` 不变 |
| Hub 账户登记声明 | 账户的登记声明改由账本检查点 `hub-registration/current-v1` 持有（`host-declaration-v1.json` 只是镜像，带 `Revision`）；首次建账前声明不绑定，建账失败不留声明；`validateHubHostRegistration`/`loadOrCreateHubHostConfig` 删除，旧账本在有资金时由声明文件采纳为修订 1；已运行机器人的配置改动在重启时按规则应用或以 `registration_change_refused`（退出码 3）拒绝（此前一律以基线不一致拒绝）；部分声明与已有 Hub 时账户级改动分别被拒绝为 `registration_partial_declaration`/`registration_hub_busy` | 配置改动按 bandoc `execution.md`「修改已运行的机器人」处理；依赖旧的基线不一致错误文本的脚本改按 `registration_change_refused` 识别 |
| 风险策略登记顺序 | Hub 账户的风险策略在建账（资本导入）之后登记，失败的首次启动不再留下限额；内嵌/受管路径（先登记后建账）：账本尚未入账（`Checkpoint==0`）时本次启动的 `RegisterAccountPolicy` 替换失败启动留下的旧策略，入账后恢复不可变 | 无需迁移 |
| 持久化纸面场所配置 | 日志头的现金/手续费/滑点不再要求与构造值一致（`PaperAdapter.Amendable`，Hub 账户）：以日志创建时的配置重放，随登记修订的 "amend" 操作变化；日志可复现的校验仍对 Model 与版本 | 无需迁移；旧日志照常重放 |
| `storage_backend_missing` 的退出码 | 退出码 4 → 10（新增 `cmdkit.ExitStorageMissing`）：缺少存储后端是运维动作（安装），与可重试的数据库失败（4）分开；`facts_missing` 仍为 4。退出码表（bandoc `cli_json.md`、doc/project/08）同步 |
| 全额支付账户的杠杆 | 根级 `leverage` 不再套用到场所会话为 `spot` 的账户：`validate-config --for live` 与实盘启动对它推导杠杆 1、`margin_rate` 1、总额上限等于资本（此前现货账户得到 `leverage` 倍的总额上限）；它自己写的 `leverage` > 1、`margin_rate` < 1、总额上限 > 资本是新错误 `execution_leverage_unsupported`；`execution[]` 增补 `fully_paid` 与 `sources.leverage`（含 `not_applicable`） |
| `validate-config` 的 `storage` | 此前只在配置有 `database.url` 时出现，现在 `--for live`/`--for backtest` 总是输出；无 url 时 `source: local_default`，报告本机默认后端，缺 QuestDB 为警告 `storage_local_default_missing`（不是错误） |
| `check-account` 的账本来源 | 新增 `--ledger-exists true\|false` 与 `capital_issue.ledger_source`（`flag`/`datadir`），`schema_version` 仍为 3（只增补字段） |

## 6. 遗留限制与未决事项

没有未排期的重构条目。下列是已知且有意接受的限制：

- 执行库两个仓库实现带来逐方法对拍的维护成本（§3）；回测撮合与 dry_run 撮合的语义差异靠文档说明，不靠统一消除。
- `Book.Trade`、`OHLCProfile.MatchPending`、`CorrelationFilter.filter` 三个函数超过圈复杂度 40；没有函数行数门禁，包大小软门禁仅对 web 适配包生效。
- XC-7 白名单（ctxbg 53 个文件/72 处、timenow 87 个文件/145 处）只许减少；剩余项均为真实墙钟、组合根或进程边界，需随调用方改造逐步下降。
- 全局白名单 5 项（`execution/account.nextGeneration`、`factor/inputs.finStoreSeq`，以及 `factor/store` 的两个对象池与类型头记忆）不可再归实例，否则会改变身份唯一性或性能。
- 实盘账户检查：场所不报告交易权限时按未知放行（`trade_permission_unknown` 告警，只有余额读取验证了凭据）；原生双向持仓仅 Binance 系（Binance、Aster）实现，持仓模式的切换与错误码未在真实账户上验证；`tool position-mode` 的租约不覆盖 Hub 机器人；见 integration 状态文档 §4。
- SDK 可达面白名单 1 项（`strat.JobWallet.MarginMode` 读取运行时配置，只返回解析后的字符串）。
- Web 仍有手写 handler（WebSocket 升级、multipart 上传、`strat_call` 自由 JSON、Agent SSE）与 `web/mcp/gateway` 的 7 处直接 `mcp.RegisterExposed`。
- 因子函数目录与 `derive` 函数目录因 NaN 语义不兼容保持两份，重叠区靠属性测试对拍。
- 回放中 TP/入场 `StopBars` 的触发边界与旧共享路径不同（§2 biz）；`bt_compat: v0.9` 下 `maxFundOccup`/`maxOccupForPair` 比 v0.9.7 高约 0.865%（新账本口径，无法复现）。
- 自动化覆盖的限制：默认 `go test ./...` 无库可跑，需真库的测试均为后端契约、WAL、迁移与端到端；QuestDB e2e 在多进程并发下被真库争用放大。

未决事项（不属于重构条目）：

- 发版：banbot 与 banexg 的 tag、`go.mod` 去本地 `replace` 待用户决定。
- bansite 请求中评估后仍未做的条目（W3 策略 lint、W5 非加密 PIT 宇宙、稳定集合内的辅助回调下单入口）及其工作量见 [../integration/bansite_requests_status.md](../integration/bansite_requests_status.md) §3。
- 未经真实环境核实：真实券商下 A 股/港股单、真实行情驱动的纸面交易、港股端到端；真实交易所上的多账户并发、测试网（`env: test`）端到端与双向持仓切换。
- 跨场所/多市场混合回放无排期。

## 7. 累计性能

口径：串行交替 A/B、`-benchmem`、6 轮中位数；基线为重构前提交 `18c8f67`，候选为目录重组后的 `bridge`（`643322a7`）。完整表格与各波次的中间测量见 [progress.md](progress.md)「最终验证」。第 19–22 波的任务各自在 progress.md 对应行说明性能影响（多数未触碰逐 bar/逐笔路径），未重测整表。

| benchmark | Δ time | allocs（基线 → 候选） |
|---|---:|---:|
| `BacktestBaseline` | −8.8% | 1,397,090 → 1,021,895 |
| `CoreSignalsReplay` | −1.3% | 1,368,158 → 1,007,584 |
| `SessionMarket1m` | −10.9% | 2,202,490 → 1,596,079 |
| `SessionMarketDaily` | +1.4% | 612,324 → 449,620 |
| `ArchitectureHotPath/CS/columns-32/consumers-1` | −16.9% | 247,567 → 216,326 |
| `ArchitectureHotPath/mixed/columns-32/consumers-1` | −14.0% | 254,741 → 223,340 |
| `ArchitectureHotPath/TS/columns-32/consumers-1` | +2.8% | 57,974 → 57,982 |
| `MomentumVolatility500Assets/consumers-1` | −34.2% | 17,274 → 12,716 |
| `StoreFill/MemoryStore` | −11.8% | 550 → 321 |
| `StoreFill/SQLite` | −14.6% | 1,061 → 896 |
| `BookTrade` | −1.1% | 0 → 0 |
| `Eval` | +0.5% | 0 → 0 |

- 全部 17 个基准、43 个子项中没有超过 10% 的回退；测量时机器有其他负载，±5% 以内视为噪声，出现过 +5%～+9% 的两个子项单独交替复测后两侧相差 1% 以内。
- allocs 只有 `Aligner` 为 2→3（基准输出恒为 0，基线的零值装箱不分配而少算一次；非零数据下持平或更少）。
- 专项收益：JS 策略 DualMA 9.2→2.3µs/bar（JS/原生约 15×→4×）；超参并行 4 约 3.5×、峰值堆 361→195MB；spider 帧编码约 12×、解码约 8×；同进程 Hub 调用 2–6×；derive 编译 −30%、allocs 199→82。
- 全量测试的最终快照记录在 [progress.md](progress.md)「最终验证 › 全量测试快照」。
