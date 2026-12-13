# banbot 当前架构与重构结果

> 性质：v1.0.0-beta.2 之后的架构重构（第 1–10 波）的结果记录。前半部分描述**现在成立**的包布局、依赖方向和设计原则，以及守住它们的测试；后半部分记录七条主线各自做到了什么、哪些有意没做、性能结果、对用户的破坏性变更和待决事项。
> 模块级的实现说明见 [project/README.md](project/README.md)（只描述当前实现）；评审条目的逐条状态见 [arch_review/](arch_review/)；每一波做了什么见 [arch_review/progress.md](arch_review/progress.md)。重构开始前的原始目标态方案保留在 git 历史中（`doc/architecture_refactor_plan.md`，提交 `7cf55a87` 及之前）。
> 不变的硬约束：`orm.DataSeries.Values map[string]any` 是统一运行时模型（不引入 typed OHLCV 快速路径）；QuestDB 与 TimescaleDB 同等支持，QuestDB WAL 按“写后读异步”处理；banbot 内不写交易所专属逻辑；单账户单写者、先落库后发送；`calendar`/`rule`/`pricing` 保持纯标准库。

---

## 1. 包布局与依赖方向

依赖方向由 `internal/archtest` 在 `go test ./internal/archtest/` 中用 `go list` 断言，`allowedViolations` 当前为空：没有任何已知违规。下面的层级表来自 `layers_test.go` 的 `layerOf`，子包继承最长前缀的层级；包只能 import 同层或更低层。

| 层 | 包 |
|---|---|
| L8 | `lab`（研究工具箱，生产包不得 import）、`internal/testenv` |
| L7 | 根包（`main.go`）、`cmd`、`cli`（在 `entry` 之上）、`entry`、`web`、`research`、`packaging`、`scripts` |
| L6 | `runtime` |
| L5 | `audit`、`biz`、`preflight`、`control`、`tools/dataio`、`goods`、`live`、`opt`、`rpc`、`runtimeplan`、`script`、`script/stratjs`、`strat`、`strat/engine`、`strat/kit`、`strat/perf` |
| L4 | `factor` |
| L3 | `data`、`execution` |
| L2 | `derive`、`orm`、`rtenv`、`series`、`execution/dnum`、`marketstate`、`opt/metrics`、`opt/report`、`opt/tools` |
| L1 | `quant`、`calendar`、`exg`（含 `exg/venue`、`exg/market`、`exg/calendarsync`、`exg/rulemap`）、`pricing` |
| L0 | `orm/sqlitex`、`banio`、`rule`（含 `rule/profile`：无 banbot 依赖的纯包，`config` 直接使用它校验 `markets`）、`btime`、`cliui`、`colls`、`config`、`core`、`fsx`、`internal`、`notify`、`kb`、`sched`、`stats`、`sysx`、`textx`、`tools` |

跨层之外，同层内另有这些被禁止的边：`entry→cli`、`web→cli`（命令行在组合根之上）、`biz→rpc`（业务层只经 `notify` 端口）、`script/hosts→{opt,web}`、`data→strat`、`execution→strat`、`factor/runner→script`、`strat→script`（JS 适配器在 `script/stratjs`，向 `strat` 注册）、`strat→strat/engine`（SDK 不 import 运行它的引擎）。

### 子树内部的方向

各子树在整体层级之内还有各自的方向规则，由对应测试守卫。

| 子树 | 方向（只能由后者 import 前者） | 守卫 |
|---|---|---|
| `orm` | `orm < storage < calendarstore < catalog < roll < adjust < series < download < refdata < fin < archive < schemas`；`qdbx`、`sqlitex`、`ormo`、`ormu` 在栈外 | `TestOrmPackageDirection` |
| `execution` | `dnum < ledger < store < account < {hub, venue}`，`sim`、`testkit` 并列且可 import 全部；`hub` 与 `venue` 互不 import；live 包不依赖 `orm` 与 `sim` | `TestExecutionLayering`、`TestExecutionDoesNotDependOnORM` |
| `data` | `source`、`pipeline` 为叶子；`data`（根）→ source、pipeline；`fundamentals`、`spider`、`feaserver` → 根；`replay` → 根、source、fundamentals、pipeline；`live` → 再加 spider；`replay` 与 `live` 互不 import | `TestDataSubpackageDependencies` |
| `factor` | `store < core < {inputs, portfolio, input}`；`panel` → core、inputs；`backtest` → core、store、portfolio；`account` → portfolio、research、backtest；`runner` → 以上全部；`strategies/statarb` → runner；`stat` 无依赖；`lab` 与生产隔离 | `TestFactorLayering`、`TestLabIsolated` |
| `exg` | `venue < market`；`calendarsync`、`rulemap` 是叶子 | `TestExgLayering` |
| `biz` | `biz/dashboard < biz/account < biz < {control, tools/dataio} < biz/rolls < biz/orders < biz/trader`；`control` 与 `orders` 互不知晓 | `bizDirection`（`TestLayerRules`） |
| `biz` → `execution` | 业务层不得 import `execution/{store,hub,venue}`，只用 `execution/account` 的能力接口 | `TestBizDoesNotImportExecutionInternals` |
| 纯包 | `calendar`、`rule`、`pricing` 只依赖标准库；`rule/profile` 只加 yaml.v3（`rule` 与 `rule/profile` 位于 L0，被 `config` 使用）；`calendar/ohlcv` 只加 banexg | `TestPurePackagesImportStdlibOnly` |

### 目录总览

```
main.go, cmd/, cli/   入口；cli/<group> 是命令与 flag；entry/ 是组合根（RunPlan、Launcher、Engine 注册），entry/datadir
runtime/, rtenv/       Process→Runtime 所有权；不可变 rtenv.Env；runtime.Exec(local|shared|hub)
strat/                 策略 SDK（Spec+Handlers、OnData、选项式 Enter/Exit）；strat/engine 状态与派发；strat/kit 会话算法
biz/{dashboard,account,rolls,orders,trader}, control/   订单门面、账户抽象、换月、远程命令与审批
factor/{core,store,inputs,panel,portfolio,input,account,expr,runner,strategies/statarb,backtest,research,stat}, quant/risk, lab/
execution/{dnum,ledger,store,account,hub,venue,sim,testkit}
data/{source,pipeline,replay,live,spider,fundamentals,sector,feaserver}, goods/, series/（契约层）
orm/（模型）+ storage/qdbx/sqlitex/…（见上表）, derive/
exg/{venue,market,calendarsync,rulemap}, calendar/, rule/, pricing/
opt/{search,metrics,report,tools,repro}, notify/, rpc/, script/, live/, preflight/
web/{op,opgen,dev/*,live/*,workspace/*,approval,mcp/*,wshub,connect,…}
internal/{archtest,lock,registry,defs,trial,lifecycle,shutdown,strathooks,testenv,testutil}
```

`project/README.md` §3 逐包列出每个目录的职责与文档归属，是目录级的权威索引。

---

## 2. 设计原则与对应的守卫

| 原则 | 现状 | 守卫 |
|---|---|---|
| 依赖只向下，反向通过端口 | `series` 契约层、`notify`、`strat.Host`、`execution/account` 能力接口、窄 `source.Env` 取代了原先的反向边与全局钩子；`allowedViolations` 为空 | `TestLayerRules` 及上表各子树测试 |
| 零新增包级可变状态 | 注册表统一 `internal/registry.Registry[K,V]`；锁用 `internal/lock`（`-tags deadlock` 切 go-deadlock）；登记的存量只许减少 | `TestGlobals` + `globals_allowlist.txt`（当前 6 项，分布在 4 个包，全部是身份计数器与性能池/类型记忆；字面量只读查表与惰性常量由守卫按结构识别，不登记） |
| Env 不可变、Deps 窄化 | `rtenv.Env{Core, Clock, Config, Symbols, Storage, Markets}` 由 `biz/data/goods` 的 `RuntimeDeps` 与 `engine.State` 嵌入同一指针；值拷贝后要改 Env 字段必须先 `Env.With(nil)` 派生 | `TestNoEnvMutationThroughValueCopies` |
| 配置 Spec 只读 | 运行时持不可变 `*config.Spec`，`View()` 返回的共享视图不得被写；要改须 `Derive`/`CloneForRun` | `TestSpecViewIsReadOnly` |
| 横切一致性（XC-7） | `fmt.Errorf` 带错误操作数必须 `%w`；`context.Background()` 只在组合根；业务时间走 `btime.ClockState`，`time.Now()` 仅限墙钟场景；日志只经 `banexg/log`（不用 `zap.L()`/标准库 `log`） | `TestXC7` + `xc7_{errorf,ctxbg,timenow,logfacade}_allowlist.txt`（只许减少；当前 errorf 0 处、logfacade 1 处、ctxbg 54 个文件/73 处（含 `context.WithoutCancel`）、timenow 85 个文件/143 处，后两者含逐处写明原因的墙钟/生命周期根；仅用于耗时/截止算术的 `time.Now()` 由守卫结构化放行） |
| 后台 goroutine 不静默崩溃也不静默吞没 | 非测试 goroutine 经 `internal/goroutine`（`Go`/`Detached`）启动：recover、记录名称与堆栈、上报运行属主；实盘/模拟盘取消运行并经既有有序停止返回错误（进程非零退出，先持久化再发送故重启安全），回测以错误返回；fork-join 工作者用 `Capture` 回传错误 | `TestGoroutineLauncher` + `xc7_goroutine_allowlist.txt`（只许减少，当前 4 个文件/9 处，均写明原因） |
| 全仓 Go 代码 gofmt 干净 | 格式化差异不进入 diff 与合并 | `TestGoFilesAreGofmtClean`（跳过 `.` 开头目录、`testdata`、`vendor`） |
| 存储双后端对等、方言集中 | 引擎分支只在 `orm/storage` 的 `Backend` 实现里；`VersionedTable` 承载元数据表；`orm/qdbx` 是 WAL 可见性/表替换的唯一实现，`Replace` 只接受 `VerifiedPlan` | `TestEngineBranchesLiveInBackends`、`qdbx` 的超时/删前验证回归测试 |
| 纯包保持纯 | 日历、规则、定价只依赖标准库 | `TestPurePackagesImportStdlibOnly` |
| 执行层与回测/ORM 隔离 | live 执行包不依赖 `orm` 和 `sim`；业务层经能力接口使用执行层 | `TestExecutionDoesNotDependOnORM`、`TestBizDoesNotImportExecutionInternals` |
| 适配层不长成业务 | `web/dev`、`web/live` 拆为领域子包，业务在 `web/workspace/*`（不依赖 Fiber）；每个 web 适配包非测试代码 ≤3000 行 | `TestWebAdapterPackagesStaySmall` |
| 研究代码不进生产 | `lab/*` 不被生产包 import；生产统计内核在 `factor/stat` | `TestLabIsolated` |
| 一个概念一个实现 | `Definition`/`Trial`（`internal/defs`、`internal/trial`）；`Calendar.Bind(tf)` 的 `Grid`；`BarAssembler`；`Operation` 生成 HTTP/MCP/OpenAPI/TS | 各包的等价性/契约测试（回测与实盘共用 `BarAssembler` 的等价性测试、`execution/ledger/orderfsm_test.go` 全表测试、`TestRollBacktestAndLiveProduceTheSameEventsAndPositions`） |
| 性能是验收项 | 热路径改动用串行交替 A/B 对比，回退 ≤5%；JS 策略开销有倍数门禁 | `TestJSDualMAOverheadBound` 等；基准见 §4 |

**守卫范围的限制**：`TestComplexity` 以圈复杂度 ≤40 为门禁（存量只许下降，登记在 `complexity_allowlist.txt`，当前 3 项，execution 仅余 `Book.Trade`（每笔成交逃逸）与 `OHLCProfile.MatchPending`（逐 bar 撮合内核，拆分实测 +13~39%），另有 `goods` 的 `CorrelationFilter.filter`；biz/factor/quant/lab/research/strat/opt/tools/config/rule/runtimeplan/web/entry 已清零），没有函数行数门禁；包大小软门禁仅对 web 适配包生效。

---

## 3. 七条主线的结果

状态含义：已完成 / 部分完成 / 有意不做（写明原因）/ 未做。

### A. 单一内核 + 可插拔执行器

| 项 | 结果 |
|---|---|
| 数据管线 | 已完成。`data/pipeline.BarAssembler` 回测与实盘共用；`FeederSet + Driver` 取代泛型 Provider；订阅安装为状态机。1m→最细周期的组装仍在实盘 ingress（同一 BarAssembler 类型） |
| 回测撮合 | **有意不统一**。回测专用撮合（`execution/sim`，bar 路径模型、float64、无持久化）与 dry_run 的 Paper 撮合保持分离（[match_decision.md](arch_review/match_decision.md)：回测改走 Paper 内存版约 +27%，落盘版约 16 倍，且语义无法表达）。已做的是零开销搬迁：撮合进 `execution/sim`、`LocalOrderMgr`→`SimBroker` 去实盘分支、execution 不再依赖 orm |
| 订单门面 | **部分完成**。Shared/Hub 两套投影与 TP 阶梯合并为共享纯投影内核 `ts_projection.go` 与单一 `TpLadder`，远程命令改为命令表；**`TSOrderMgr` 没有合成一个类型**：Shared 的同步检查点事务/无墙钟语义与 Hub 的异步发送/journal 语义不同，强行统一会改变混合回放 TP 触发时机并给回放热路径加 journal 写 |
| 账本 | 已完成（方案调整）。`ledger.Ledger` 接口：float64 `Sleeve`（因子回放，具体类型调用无接口分派）与 dnum `BookLedger`（仅对拍测试）共用资金费/爆仓规则；因子 golden/opt/repro 逐位不变。没有把两者并成单一 Book，因为 float64 快速路径是性能前提 |
| 执行存储 | **部分完成**。收敛为类型化 `Repository`，内存与 SQLite 两个实现；**有意保留两个实现**（W12-EXE2 实测复核：内存单笔 fill 约 40µs、SQLite 约 370µs，`synchronous=OFF` 仅快约 9%；单一核心写穿会让实盘失去并发只读快照），漂移由逐方法对拍测试 `store/repository_parity_test.go` 守护，无生产调用的 15 个方法已删。实盘读写分离（WAL 只读连接池）、同 owner 步内多笔 fill 组提交与订单/成交 payload 紧凑二进制已由 W8-STORE、W10-ORDERSTATE 合并（EXE-11） |
| 因子 | **部分完成**：`OpDef` 注册表、`runner.Run` 拆 Engine 阶段、`factor/stat`+`lab` 拆分已做；回放 `Run` 与实盘 `Live` 已共用 `runner/step.go` 的 `roundStep` 回合步进核（W10-FACTORLIVE；输入喂入、快照/屏障、锁与实时钟检查留在驱动层），`Config` 仍保持单一结构（其 JSON 形状被配置与哈希依赖）；Batch 与增量一致由 81 个算子的性质测试保证，Step 为单一语义、Batch 缺省重放，tav 向量化覆盖保留（全量重放实测 +87%，FAC-9）；内容哈希只有一个 `appendCanonical` 编码器；Freeze 时列式抽取经剖面评估无收益而保留（`loadFields` 已按行一次读取，占比 <0.3%，FAC-11） |
| 运行模式分叉 | 已完成（BIZ-8）。`biz/trader` 的 bar 流水线只有一条，模式差异收进 `BarPolicy`（`backtestPolicy`/`livePolicy`/`plainPolicy`：BeforeBar 空洞/退市、粗周期回退撮合、换月对账、过期/延迟、日志、并行度），`NewTrader` 一次选定；串行与并行共用 `runAccount`，只差调度（`for` 对 `fanOut`，失败取最小 key）；回测永远串行且按 key 排序 |
| 引擎组合 | 已完成。`Engine` + `RegisterEngine`，mixed 为 factor 宿主 + TS 客体的 Composite，统一 live 驱动；research/dev 回测默认进程内 |

### B. 显式依赖与状态模型

| 项 | 结果 |
|---|---|
| `Env` + 窄 Deps | 已完成（W3-ENV）。`core.State` 拆分，`Mode` 枚举替代冗余字段，约 168 个 `With*` 迁移后缀移除 |
| 执行模式类型化 | 已完成（W4-EXEC）。`runtime.Exec`(local/shared/hub)、`lifecycle`、`rtenv.AccountBook`、`biz.Account`+可选钩子；legacy 文件因仍承载独有行为，折叠重命名而非删除 |
| 清除包级可变状态 | **基本完成**。评审时 188 个在函数内被写的包级变量，现登记 6 项（4 个包）且只许减少，均为必须跨实例唯一的身份计数器或无状态性能池/类型记忆（只读查表由守卫按结构识别、不再登记；W11-SINGLETONS）；熔断开关、进程登记、脚本宿主接线、`outputStateInitMu` 等已归显式进程根 `entry.Root`（由 `cli.App` 创建并经 cobra 上下文与 `entry.Process.Root` 向下传递）或各自实例（W11-PROCROOT）；BanIO 的进程级连接（无生产调用方）、`config.DataDir/stratDir`（只读环境变量）、`config.RuleCatalog` 端口（`config` 直接用纯包 `rule/profile`）已删除；`biz/orders`、`biz/trader`、`control`、`orm` 树已无可变全局（W10-BIZFIN、W9-ORMKIT）；`runtime` 中 `liveHooks/Notifier/perfTracker/signalPusher` 已改为 `Runtime.svc` 字段，`web/live/access` 的限流与 PoW 状态归 `Access`，参考数据同步记忆归调用方，进程邮件队列已删除，`entry` 脚本全局归入 `scriptShared`。剩余项的归类与理由见 [runtime_context.md](runtime_context.md)「进程级状态」。未引入自定义 analyzer，改用 AST 白名单测试 |
| 横切统一（XC-7） | **部分完成**。规则已有测试，strat/factor/exg/execution(ledger,hub,venue) 与非 orm 树已清理；余下的 ctxbg/timenow 白名单项随后续清理逐步下降 |
| `CmdArgs` | 已完成（W10-CLI）。删除；`config` 只留 `LoadOptions`（加载器覆盖项）与 `LogOptions`，每个命令在 `cli/<group>` 有自己的 `Options`（`Bind/Validate`） |
| 配置 | 已完成（W6-CONFIG）。`Raw → Spec` 两层，结构体 tag 驱动校验、默认值、JSON Schema 与键参考；`UnifiedConfig/RunSpec/Snapshot/PolicyV2/GetConfig` 删除 |

### C. 包边界重划

| 拆分 | 状态 |
|---|---|
| `series` 契约包与全部反向边 | 已完成（W2-SERIES、W4-EDGES） |
| `orm` | 已完成拆包（W7-ORMPKG）；测试夹具已移入 `ormtest`/`storagetest`/`catalogtest`/`adjusttest`/`seriestest`（`TestTestSupportOnlyImportedByTests` 守卫）；`*DBError` 错误码类型未引入 |
| `execution` | 已完成（W7-EXE、W2-SIM、W2-HUB）；根包无文件 |
| `strat` → SDK/engine/kit | 已完成。`State`/注册表/派发/轮换迁入 `strat/engine`，JS 适配器迁 `script/stratjs`；StratJob 导出方法 13 个（含值类型 facet `Orders()/Feeds()/Facts()/Wallet()` 与 `IsWarmUp()`）、导出字段仅 `Strat/Env/DataHub/Ins/TimeFrame/Account/More`，执行状态私有并经 `strat.JobEngine` 由引擎访问（W9-SDKFACET），引擎内核经 `internal/strathooks` 令牌门控 |
| `factor` | 已完成（W2-FACTOR、W8-FACTORPKG）。包目录名不带前缀，`RoundBarrier` 留在 core（它提交 `Session` fork） |
| `data` | 已完成（W7-DATAPKG）。根包保留 `RuntimeDeps` 与 feeder 核心（与 `DBSeriesFeeder`/`BarWindowCache` 白盒耦合）；`tools` 移出库包 |
| `biz` + `control` | 已完成（W7-BIZPKG）；`live` 包保留外壳/cron/`scriptsignal`，未并入 runtime |
| `web/dev` → 适配层 + `web/workspace` | 已完成。业务进入 `web/workspace/*` 子包；`web/dev` 非测试代码 8141→4047 行（`TestWebAdapterPackagesStaySmall` 守卫合计 ≤5000、单包 ≤1000）；live/dev 全路由鉴权遍历测试，手写 handler 全部迁入 Operation（W10-WEBFIN） |
| `entry` → `cli/<group>` | 已完成（W10-CLI）。命令、flag、JSON 查询与 MCP 客户端工具在 `cli/*`；`entry` 只留组合根与类型化入口，`cli` 在 `entry` 之上 |
| `utils` 解散 | 已完成（W4-EDGES） |
| `exg` 拆 4 包 | **部分完成**（W8-EXG）。banbot 侧已拆；`VenueExchange` 兼容层由 `banexg.BanExchange` 全接口强制，须 banexg 联动，见 §6 |
| `llm` 并入 `web/agent/model` | 已完成（W10-ENTFIN）。无兼容包；`config` 不依赖它 |

### D. 注册表 + 编译期绑定

已完成：因子 `OpDef`、derive opcode、Hub 泛型 RPC、Web `Operation`、通知渠道、采样器/选择器、组合管线（Selector→Allocator→Constraints）、风险分配（`quant/risk`）、引擎、`Definition/Trial`、goods 过滤器、spider `stream[T]`、远程命令表。所有扩展点注册表统一在 `internal/registry`。

### E. 存储层方言化与正确性

已完成：`Backend` 方言接口（引擎分支只在 backend 内）、`VersionedTable`（corp_action、membership、calendar、fin、adj、instrument 别名、rule_history 共用）、`orm/qdbx`、QuestDB ILP 批写（本机 QuestDB 验证 NULL/缺失/自定义列）、`ledger.Apply` 纯函数 + 单次提交、`orderfsm` 全状态×事件表与穷举测试、被拒后迟到成交的人工重开命令。**未做**：`*DBError` 错误码类型。

### F. 热路径专项

已完成：回测 feeder、Trader 账户预解析、StratJob 派发、因子 Session、算子分派、derive、K 线读取、QuestDB 写、实盘 ingress（固定 mailbox）、`internal/lock`、dnum 去指针、Book 多资产策略接口、Hub 同进程直通、超参进程内并行（并行 4 约 3.5×，峰值堆 361→195MB）、Web 卡片与 WS 扇出、calendar `Grid`、JS 策略热路径（DualMA 9.2→2.3µs/bar，JS/原生比约 15×→4×）。数据已全部给出，见 §4。

### G. 契约与 API 人体工学

| 项 | 结果 |
|---|---|
| Web Operation | 已完成。`Operation` 生成 Fiber 路由、MCP 工具、OpenAPI 3.1 与 `api.gen.ts`（`web/opgen`）；`CallFiber` 删除；统一 `APIError`、游标分页、认证→同源→权限适配；`VerifyArg/ArgQuery/ArgBody` 已删除，仅 WebSocket 升级、multipart 上传、自由 JSON 的 `strat_call` 与 Agent SSE 仍为手写 handler；`web/mcp/gateway` 仍有 3 处直接 `mcp.RegisterExposed` |
| 策略 SDK | **部分完成**。`OnData` 单一入口、`Spec`/`Handlers`、选项式 `Enter/Exit`（值类型，冲突即报错）、`strat/kit`、7 个示例策略即测试、迁移指南 `bandoc/zh-CN/guide/strat_api_migration.md`；StratJob 导出方法 13 个（含 4 个 facet），导出字段 7 个，执行状态私有（`strat.JobEngine`）；订阅只有 `OnDataSubs`，停止钩子只有 `OnShutDown` |
| 配置 2 层化 | 已完成（见 B） |
| CLI 每命令 Options | 已完成（见 B） |
| 日历 API | 已完成。`Calendar.Bind(tf) Grid`，ms 单口径，24x7 算术快路径 |

---

## 4. 性能结果

方法：串行交替 A/B（同一机器、两侧二进制轮流先后），8 轮中位数；基线为重构前提交 `18c8f67`，候选为全部波次合并后的 `bridge`（第 10 波收尾，机器空闲时测量）。全量 17 个基准、43 个子项全部运行，下表摘取代表项。`scripts/perf/compare.py` 的基线 fixture 依赖旧 banexg/core API，无法在当前代码编译，所以改用上述脚本。预算：回退 ≤5%（硬上限 10%）。

| benchmark | base ns/op | cand ns/op | Δ time | base allocs | cand allocs |
|---|---:|---:|---:|---:|---:|
| Aligner | 135 | 116 | -14.1% | 2 | 3 |
| ArchitectureDualMA/consumers-10 | 10,243,716 | 10,147,521 | -0.9% | 0 | 0 |
| ArchitectureHotPath/CS/columns-128/consumers-10 | 47,053,646 | 38,440,198 | -18.3% | 0 | 0 |
| ArchitectureHotPath/CS/columns-8/consumers-1 | 7,285,136 | 5,908,823 | -18.9% | 0 | 0 |
| ArchitectureHotPath/TS/columns-32/consumers-1 | 2,862,260 | 2,919,614 | +2.0% | 0 | 0 |
| ArchitectureHotPath/TS/columns-8/consumers-1 | 419,542 | 421,792 | +0.5% | 0 | 0 |
| ArchitectureHotPath/mixed/columns-128/consumers-10 | 81,778,770 | 72,589,646 | -11.2% | 0 | 0 |
| ArchitectureHotPath/mixed/columns-8/consumers-1 | 7,448,782 | 6,028,552 | -19.1% | 0 | 0 |
| BacktestBaseline | 131,661,229 | 126,916,729 | -3.6% | 0 | 0 |
| BookTrade | 231 | 217 | -5.7% | 0 | 0 |
| ClosedBarOpenOrders/cached/256 | 1,289 | 1,298 | +0.7% | 1 | 1 |
| CoreSignalsReplay | 123,287,104 | 116,915,612 | -5.2% | 0 | 0 |
| DataHubConsume/explicit-32-fields/Data | 960 | 958 | -0.3% | 0 | 0 |
| FeedNoFactors | 80,890 | 77,076 | -4.7% | 1,148 | 977 |
| MomentumVolatility500Assets/consumers-1 | 2,025,200 | 1,296,250 | -36.0% | 0 | 0 |
| MomentumVolatility500Assets/consumers-10 | 2,140,075 | 1,352,042 | -36.8% | 0 | 0 |
| SeriesToKLines | 15,994 | 16,170 | +1.1% | 2 | 2 |
| SessionMarket1m | 151,265,782 | 143,219,865 | -5.3% | 0 | 0 |
| SessionMarketDaily | 50,183,604 | 48,114,472 | -4.1% | 0 | 0 |
| StorageReplay1m | 60,736,750 | 60,017,480 | -1.2% | 0 | 0 |
| StoreFill/MemoryStore | 31,742 | 28,002 | -11.8% | 550 | 321 |
| StoreFill/SQLite | 366,198 | 322,730 | -11.9% | 1,061 | 896 |

- 43 个子项中最大回退为 TS 32 列热路径 +2.0%（最小值 +1.6%）与 `SeriesToKLines` +1.1%，均在预算内；`Aligner` 多 1 次分配（2→3）但快 14%。
- 回测单次 −3.6%～−7%（中位数/最小值），会话市场 −4%～−6%，因子截面与混合热路径 −10%～−19%，500 资产动量 −36%～−38%，成交落库（SQLite/内存）各约 −12% 且分配 1061→896、550→321，`BookTrade` 仍 0 分配。
- 合并后复核曾发现 W8-LONGFN 把 `Book.Trade` 拆成阶段导致每笔成交逃逸到堆（0→3 allocs、+177%），已恢复为单函数并在复杂度白名单注明；此后所有热路径重构都要求 `-benchmem` A/B 且 allocs 不增。
- 单项专项结果：W10-ORDERSTATE 单笔 fill 35→22 条 SQL；W8-WIRE spider 帧编码约 12×、解码约 8×；W2-HUB 本地调用 2–6×；W4-TRIAL 并行 trial 约 3.5×。

---

## 5. 对用户的破坏性变更

升级到当前版本前请逐项确认。

| 范围 | 变更 | 处理方式 |
|---|---|---|
| 策略 SDK | `OnData` 单一数据入口（`OnBar` 为主周期语法糖），`OnWs*`/`OnInfoBar` 删除；`TradeStrat` = `Spec` + `Handlers`；选项式 `Enter/Exit`；`btime` 会话常量删除，改用 `calendar.NamedSession` | 按 `bandoc/zh-CN/guide/strat_api_migration.md` 迁移；banstrats 与 `strat/examples` 已同步 |
| Go 导入路径 | `utils` 解散（banio/stats/fsx/textx/colls/sysx/cliui/notify/mail/calendar）；`orm`、`execution`、`factor`、`data`、`biz`、`exg` 拆为子包；`factor/statistics` 拆为 `factor/stat` 与 `lab/*`；`com` 拆为 `marketstate`/`sched`；`init()` 副作用改为显式 `entry.SetupProcess()`/`testenv.Setup()`；若干函数签名新增调用方 `ctx`/时钟参数 | 按编译错误迁移；包职责见 `project/README.md` §3 |
| 配置 | 未知配置键报错；已存的历史快照以宽松方式只读解析（未知键为警告），重跑仍严格；`UnifiedConfig/RunSpec/Snapshot/GetConfig` 删除；新增键 `ingress_workers` | 以 `doc/config.schema.json` 与键参考校验配置 |
| Hub 与机器人 | 泛型类型化 RPC 的线协议变更：Hub 与机器人必须同一构建 | 同时升级 |
| spider 与 bot | spider↔bot 改为带类型标记的二进制帧（int64/float64 位精确/NULL）+ 整数 topic，不再是 JSON | 两端同时升级 |
| 订单 journal | 删除旧共享检查点导入（W5-TSORDER） | 升级前对相应账户平仓、撤单、清理 journal（Flatten）后再升级，见 `execution/hub/HUB.md` |
| 日志 | 日志统一经 `banexg/log`，字段名统一 | 依赖旧字段名的检索/告警需调整 |
| JS 策略 | `ctx.ta` 参数错误改为可捕获的 TypeError | 脚本如依赖旧的静默行为需检查 |
| 回测/研究 | research 与 dev 回测默认进程内执行；超参 trial 进程内并行，结果写 `trials.jsonl`（格式不变），不再解析文本日志 | 外部脚本如解析旧日志需改读 `trials.jsonl` |
| 工具链 | `normalizeLegacyFlags` 删除（旧单横线参数不再被改写） | 命令行参数统一用 `--flag` |
| 策略 SDK（facet） | `StratJob` 导出方法收敛为 13 个（`Enter/Exit/Data/Position/IsLive/IsBacktest/IsRealLive/IsWarmUp/NowMS` 与 `Orders()/Feeds()/Facts()/Wallet()`），其余方法移入 facet；`job.Eng()` 删除，引擎内核仅 `strat/engine` 经令牌可得；检查/规划改用 `strat.PlanJob` | 按 `strat_api_migration.md` 的 facet 对照表迁移 |
| 命令行与嵌入 | 命令迁入 `cli/<group>`，`config.CmdArgs` 删除；嵌入方由 `entry.AddCommand/RunCmd/RunBackTest(args)` 改为 `cli.*` 与 `entry.RunBackTest(entry.RunOptions)`；子进程改用显式参数（`--workbench-spec @file`、隐藏 `--no-lifecycle`），不再读 `BANBOT_OPT_WORKBENCH`/`BANBOT_LIFECYCLE`/`BANBOT_BT_ORDER_LIFECYCLE` | 命令行用法不变（golden 测试锁定）；嵌入代码按编译错误迁移 |
| Go 导入路径（第 9–10 波） | `llm` → `web/agent/model`；`live` 包删除（shell/cron/script signal → `runtime`，信号内核 → `script/signal`）；`core.ExitCalls/AddExitCall/RunExitCalls/StopAll` 删除，改用 `State.OnExit`/`Runtime.OnClose`（关闭钩子按 LIFO 执行）；orm 公开方法以 ctx 为第一参数，`InOutOrder.Save(ctx)`；orm 错误可用 `errors.Is(err, orm.ErrNotFound/ErrNotVisible/…)` 判断；`runner.Config` 拆为嵌入子结构，字面量需写出子结构名 | 按编译错误迁移 |
| 执行库升级路径（第 13 波，独立提交 5fe89fff） | 删除执行 SQLite 库 v1–v5→v6 的就地升级、`exec_migration`/`exec_legacy_source` 读取、`LegacyMigration` 事件基线、`MigrationSnapshot`、旧未分帧的 attempt/accepted 事件标识回查；打开 schema 版本不为 6 的执行库直接报错 | 持有 v5 及更早执行库的用户须先平仓清理再删除旧库 |
| 执行库（订单 journal） | 执行 SQLite 库升级到 schema v6（OrderState 事件改紧凑二进制），旧版本程序无法读取新库 | 升级前备份执行库；不要在升级后回退到旧版本 |
| Web 安全 | `POST /api/kline/csv/upload` 需登录且需 operate/trade/admin 角色；高于 Read 的操作缺少 Principal 解析器时启动即失败 | 依赖匿名或只读账号上传 CSV 的脚本需改用有写权限的账号 |
| 通知 | 进程级邮件队列删除；未配置 SMTP 时 rpc 邮件渠道返回“SMTP not configured”错误 | 使用邮件通知时需配置 SMTP |
| Web 写接口角色（第 13 波） | 删除 `api_server.enforce_legacy_write_roles`，写接口始终校验账户角色（`trade`/`operate`/`admin`）；`/api/strat_call` 只接受 `trade`/`admin` 账户；审批流与真实账户审批不再要求该键；配置中仍写该键会被拒绝 | 用户须在 `api_server.users[].acc_roles` 给写操作账户配置足够角色（默认模板 `ban` 为 `admin`），无 `acc_roles` 的用户变为只读 |

---

## 6. 待用户决定的事项

1. ~~**banexg 侧能力接口（DATA-11）**~~ **已完成**（W11-BANEXG）：banexg 删除 `BanExchange` 全接口，`Venue` 为核心（身份、市场/币种目录 `AllMarkets`/`CurrencyByCode`、精度与手续费、录制回放），其余能力是适配器按需实现的小接口，调用方类型断言（`banexg.As[T]`、`exg/venue` 的 `Capability`/`Require`）；`AccountDownloadCapability`、`ArchiveURLCapability`、`MarketHistoryProvider`、`MarketSetter` 迁入 banexg；`Venue.GetExg()` 删除；`banexg.LastPrices` 给出 tickers 回退。banbot 删除 `VenueExchange`/`BotExchange`（约 30 个转发方法）与 `GetExg()` 后门，`internal/archtest` 新增守卫禁止断言具体交易所类型。`RuleSource` 与 `calendar_id` 规则有意不迁入 banexg：`rule.Spec`/`calendar.Template` 是 banbot 类型，banexg 已以中性事实（`Market` 字段）提供，`rulemap.RuleSpec`/`CalendarRefOf` 是唯一映射层。
2. **`TSOrderMgr` 统一（BIZ-1）：已解决（W11-TSORDER）**。只剩一个 `TSOrderMgr`，提交语义由 `tsCommitter` 区分（实盘 journal committer；混合回放 `ReplayHub` + 内存同步 committer，不写文件、无协程）。TP 触发时机的决定：阶梯止盈每个观察 bar 最多触发一档，入场 `StopBars` 按观察到的 feed 收盘 bar 计数，到期入场在推进模拟场所前处理；混合回放的黄金输出因此在这些边界上与旧 Shared 不同（见 `doc/project/05_biz_orders_live.md` §10a）。回放热路径不写 journal 文件。
3. **有意保留、无需决定但需知晓**：回测撮合与 dry_run 本地撮合分离（统一会让回测内存 +27%、带 journal 约 16× 慢，见 [match_decision.md](arch_review/match_decision.md)）；执行库保留内存与 SQLite 两个仓库实现（SQLite 约慢 9×且调参最多快 9%，EXE-2，逐方法对拍守护）；因子 Batch 不改为全量重放 Step（Step 已是单一语义、Batch 缺省重放，43 个 tav 向量化覆盖由性质测试守护；全量重放实测 +87% 时间、allocs ×24，FAC-9）；全局白名单余 6 项均为身份计数器与性能池/类型记忆（runtime_context.md §9）。

---

## 7. 评审条目状态汇总

逐条状态在各模块报告顶部的“状态总览”表中。

| 模块报告 | 已完成 | 部分完成 | 未做 | 不做 |
|---|---:|---:|---:|---:|
| [biz/live](arch_review/biz.md)（BIZ，13 条） | 12 | 1 | 0 | 0 |
| [data/exg/goods/calendar/rule](arch_review/data.md)（DATA，13 条） | 13 | 0 | 0 | 0 |
| [entry/opt/rpc/llm](arch_review/entry.md)（ENT，12 条） | 12 | 0 | 0 | 0 |
| [execution](arch_review/execution.md)（EXE，12 条） | 11 | 1 | 0 | 0 |
| [factor](arch_review/factor.md)（FAC，13 条） | 11 | 2 | 0 | 0 |
| [strat/runtime/config/基础层](arch_review/foundation.md)（FND，13 条） | 13 | 0 | 0 | 0 |
| [orm/derive](arch_review/orm.md)（ORM，13 条） | 13 | 0 | 0 | 0 |
| [web](arch_review/web.md)（WEB，12 条） | 12 | 0 | 0 | 0 |
| [横切](arch_review/xcut.md)（XC，12 条） | 11 | 1 | 0 | 0 |
| **合计（113 条）** | **108** | **5** | **0** | **0** |

余下的“部分完成”全部是第 6 节列出的待决事项或有意保留的设计（EXE-2、FAC-9、FAC-11、XC-5 的进程级单例），没有未排期的工作。

---

## 8. 相关文档

- 模块级实现说明与目录索引：[project/README.md](project/README.md)（§8 为文档维护规约）
- 评审评分标准：[arch_review/00_rubric.md](arch_review/00_rubric.md)
- 撮合统一决策：[arch_review/match_decision.md](arch_review/match_decision.md)
- 执行层：`execution/hub/HUB.md`、`execution/account/RECOVERY.md`
- 策略 SDK 迁移：`bandoc/zh-CN/guide/strat_api_migration.md`
