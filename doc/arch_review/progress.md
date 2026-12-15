# 重构执行进度

分波次执行；最终结果见 [SUMMARY.md](SUMMARY.md)，当前架构见 [../architecture.md](../architecture.md)。每个任务在 `.worktrees/w1-<name>`（分支 `refactor/w1-<name>`，基于 `bridge`，不得基于 `main`）完成并自测，经主控 review 后合并到 `bridge`。中断后从本表恢复。

本文是执行日志：各行记录任务完成时的状态，行内的包路径、符号名与计数是当时的值（第 18 波目录重组之前的行使用旧路径，对照表见 [SUMMARY.md](SUMMARY.md) §5「包路径」）；行内提到的评审文件（`00_rubric.md`、各领域 `biz.md`/`data.md`/`entry.md`/`execution.md`/`factor.md`/`foundation.md`/`orm.md`/`web.md`/`xcut.md`、`directory_plan.md`、`match_decision.md`）与 `doc/architecture_refactor_plan.md` 已在第 17 波由 [SUMMARY.md](SUMMARY.md) 取代，属历史引用，原文见 git 历史。全部任务均已合并到 `bridge`；累计性能与全量测试结果在文末「最终验证」。

## 撮合统一决策

- 状态：已决策（W1-MATCH，见 [SUMMARY.md](SUMMARY.md) §3）：保持回测专用撮合与 dry_run Paper 撮合分离；第 2 波只做 `execution/sim` 纯搬迁与 `SimBroker` 去实盘分支。
- 约束：回测效率优先；模拟实盘用本地撮合；若统一会损害回测性能，保持回测专用撮合与订单管理分离。

## 第 1 波（阶段 0 + 独立热路径）

| 任务 | 范围 | 条目 | 状态 | 分支/提交 |
|---|---|---|---|---|
| W1-MATCH | biz 本地撮合 vs execution Paper/OHLCProfile（调研+基准，必要时共享纯撮合内核） | BIZ-2, EXE-4 | 已合并 | refactor/w1-match 16760091 |
| W1-INFRA | internal/archtest, internal/lock, internal/registry | XC-1/2/3 护栏, ENT-12 | 已合并 | refactor/w1-infra 64034cd4, 83e8eddb |
| W1-DATA | data/（feeder/provider/spider 热路径、go-deadlock→internal/lock） | DATA-2, DATA-7 | 已合并 | refactor/w1-data 8716b1e3, 59289456；strat 增加 `InfoJobsVersion()`；`syncSymbolState` 仍在 SetSeek/SubTfs |
| W1-ORM | derive/、orm 读取热路径 | ORM-7, ORM-6 | 已合并 | refactor/w1-orm fdc9f1db, 482f0e57 |
| W1-FACTOR | factor/ 顶层 Session 热路径与 helper 合并 | FAC-3(内部部分), FAC-13, FAC-2(子集) | 已合并 | refactor/w1-factor fe5d0fc6..8e5a0bab；遗留：expr 读注册表、fork/commit 写时复制、Batch 稠密列 |
| W1-BIZ | biz/ Trader 账户预解析、死代码、全局注册表 | BIZ-4, BIZ-13, BIZ-11, BIZ-6 | 已合并 | refactor/w1-biz 800993cf, ec41973f, 7378b3ec；遗留进程级：killGuard、approvalNotifier、scriptPreAuthDefault |
| W1-STRAT | strat/、core/、com/ 热路径与残留全局 | FND-5, FND-7(部分), FND-12 | 已合并 | refactor/w1-strat c5cc5045, deba6fbb（mixed 回测补挂 ScriptHost）；遗留：core.AddExitCall/Ctx/StopAll、rpc excCache 全局、FND-6 |
| W1-WEB | web/ 全局状态、分页上限、bt_tasks 卡片、WS 扇出、同源 | WEB-8, WEB-7, WEB-9, WEB-5 | 已合并 | refactor/w1-web 8b69a687..a945011a；CSRF 已复现并修复；遗留：统一游标分页、合并三套 WS |
| W1-ENTRY | entry/、opt/、llm/、rpc/ 死代码与 env 侧信道 | ENT-11, ENT-10(llm), ENT-8, ENT-7(trials.jsonl) | 已合并 | refactor/w1-entry 4fff54a9..；遗留：`normalizeLegacyFlags`（web/dev 仍写单横线参数）、opt 拆包、`BacktestOptions{Mode}`、采样器注册表、bayes 种子 |

## 合并注意

- 合并删除或新增包级全局的分支后，运行 `UPDATE_GLOBALS_ALLOWLIST=1 go test ./internal/archtest/ -run TestGlobals` 刷新白名单并复核差异；消除反向依赖后删除 `layers_test.go` 对应豁免。

## 第 1 波性能复测（串行交替 A/B，6 轮中位数，基线 18c8f67 → 合并后 bridge）

`scripts/perf/compare.py` 的基线 fixture 依赖旧 banexg/core API，无法在当前代码编译，改用串行交替 A/B 脚本（同一机器、轮流先后顺序）。无任何基准回退超过 2%。

| benchmark | base ns/op | cand ns/op | Δ time | base allocs | cand allocs |
|---|---:|---:|---:|---:|---:|
| BenchmarkAligner | 134 | 121 | -10.0% | 2 | 3 |
| BenchmarkArchitectureDualMA/consumers-10 | 10,207,034 | 10,087,479 | -1.2% | 0 | 0 |
| BenchmarkArchitectureHotPath/CS/columns-8/consumers-10 | 8,266,917 | 7,246,177 | -12.3% | 0 | 0 |
| BenchmarkArchitectureHotPath/mixed/columns-32/consumers-1 | 15,949,688 | 15,010,260 | -5.9% | 0 | 0 |
| BenchmarkArchitectureHotPath/mixed/columns-32/consumers-10 | 25,255,062 | 24,050,406 | -4.8% | 0 | 0 |
| BenchmarkBacktestBaseline | 130,797,230 | 120,308,667 | -8.0% | 0 | 0 |
| BenchmarkBookTrade | 230 | 233 | +1.5% | 0 | 0 |
| BenchmarkClosedBarOpenOrders/cached/256 | 1,272 | 1,278 | +0.5% | 1 | 1 |
| BenchmarkCoreSignalsReplay | 122,298,138 | 116,336,930 | -4.9% | 0 | 0 |
| BenchmarkFeedNoFactors | 79,506 | 74,214 | -6.7% | 1,148 | 962 |
| BenchmarkMomentumVolatility500Assets/consumers-1 | 2,016,083 | 1,599,688 | -20.7% | 0 | 0 |
| BenchmarkMomentumVolatility500Assets/consumers-10 | 2,104,600 | 1,683,058 | -20.0% | 0 | 0 |
| BenchmarkSessionMarketDaily | 50,170,167 | 47,341,681 | -5.6% | 0 | 0 |
| BenchmarkStoreFill/SQLite | 360,530 | 363,732 | +0.9% | 1,061 | 1,061 |

## 第 2 波（阶段 1 + 阶段 2 前半，按文件不相交并发）

| 任务 | 范围 | 条目 | 状态 | 分支/提交 |
|---|---|---|---|---|
| W2-SERIES | 新建 `series` 契约包，消除 data→strat、script/hosts→web/base、script/hosts→opt、factor/runner→script、kb→script 反向边 | XC-1, XC-3(部分) | 已合并 | refactor/w2-series 7251961f；反向边豁免 14→8；`strat.DataSub` 保留为别名；`DataEvent` 仍在 strat |
| W2-NOTIFY | rpc 改为注入式 `Notifier` + 渠道注册，biz→rpc 改端口，excCache 实例化，Telegram 拆分 | ENT-5, XC-3(biz→rpc) | 已合并 | refactor/w2-notify 0a661b4b, 9d98ef64；`notify` 端口包；killGuard 改实例；遗留 entry 组合根内 scriptDeps/scriptAllowRealAccount 全局 |
| W2-SIM | 回测撮合迁入 `execution/sim`，`LocalOrderMgr`→`SimBroker` 去实盘分支，execution 去 orm 依赖，EXE-8 全局 | BIZ-2, EXE-4, EXE-8 | 已合并 | refactor/w2-sim 2cff0f08, 9002fef4, 12e1c796；Hub/Shared 共用的准入抽为 `entryGate`；execution 不再依赖 orm |
| W2-HUB | Hub 泛型类型化 RPC，同进程直通去 JSON | EXE-5 | 已合并 | refactor/w2-hub 298821f6；本地调用 2–6× 提速；线协议变更（Hub 与机器人需同版本） |
| W2-ORM | 删除全局存储模式；`orm/qdbx` 可见性/表替换包；orm 全局锁表入 Storage | ORM-1, ORM-4, ORM-9 | 已合并 | refactor/w2-orm 241a7815..34f2cbd9；`Replace` 只接受 `VerifiedPlan`；TimescaleDB 真库集成测试本机通过，QuestDB 真库未测（本机无实例）；遗留 srangesCache/insKlineLocks/SQLite 池等进程级 |
| W2-WEBOP | `web/op` Operation 层 + Fiber/MCP/OpenAPI 适配，删除 CallFiber，统一 APIError | WEB-1, WEB-2, WEB-4, WEB-6 | 已合并 | refactor/w2-webop 6cff92f2, 0ff19bf7, 971ea000；遗留：约 31 个 MCP 工具与多数 REST 路由尚未改为 Operation、gateway 名单未完全由 Exposure 派生 |
| W2-FACTOR | statistics 生产内核与 lab 拆分、`quant/risk` 统一协方差/分配器、runner.Run 拆 Engine 阶段 | FAC-1, FAC-5, FAC-4 | 已合并 | refactor/w2-factor 2ce7f75b..fa29acf8；`factor/stat` 4.1k 行生产内核 + `lab/*`；`quant/risk`；`runner.Run` → Engine 阶段；遗留 Config 拆分 |

## 第 1+2 波累计性能（串行交替 A/B，6 轮中位数，18c8f67 → 第 2 波合并后）

最大回退 +2.8%（TS 8 列热路径）与 +2.2%（BookTrade，账本代码未改，疑为包内布局/内联变化），均在 5% 预算内。

| benchmark | base ns/op | cand ns/op | Δ time | base allocs | cand allocs |
|---|---:|---:|---:|---:|---:|
| BenchmarkAligner | 136 | 121 | -10.9% | 2 | 3 |
| BenchmarkArchitectureHotPath/CS/columns-8/consumers-1 | 7,340,510 | 6,334,083 | -13.7% | 0 | 0 |
| BenchmarkArchitectureHotPath/CS/columns-8/consumers-10 | 8,370,323 | 7,291,000 | -12.9% | 0 | 0 |
| BenchmarkArchitectureHotPath/TS/columns-8/consumers-1 | 415,396 | 427,032 | +2.8% | 0 | 0 |
| BenchmarkArchitectureHotPath/TS/columns-8/consumers-10 | 2,361,896 | 2,367,188 | +0.2% | 0 | 0 |
| BenchmarkArchitectureHotPath/mixed/columns-8/consumers-1 | 7,292,698 | 6,605,938 | -9.4% | 0 | 0 |
| BenchmarkArchitectureHotPath/mixed/columns-8/consumers-10 | 10,405,104 | 9,294,416 | -10.7% | 0 | 0 |
| BenchmarkBacktestBaseline | 136,423,458 | 125,445,458 | -8.0% | 0 | 0 |
| BenchmarkBookTrade | 229 | 234 | +2.2% | 0 | 0 |
| BenchmarkCoreSignalsReplay | 122,387,972 | 117,498,660 | -4.0% | 0 | 0 |
| BenchmarkFeedNoFactors | 80,047 | 73,666 | -8.0% | 1,148 | 962 |
| BenchmarkMomentumVolatility500Assets/consumers-1 | 2,014,854 | 1,640,338 | -18.6% | 0 | 0 |
| BenchmarkMomentumVolatility500Assets/consumers-10 | 2,126,467 | 1,654,662 | -22.2% | 0 | 0 |
| BenchmarkSessionMarketDaily | 50,420,930 | 47,059,000 | -6.7% | 0 | 0 |
| BenchmarkStoreFill/SQLite | 364,461 | 366,782 | +0.6% | 1,061 | 1,061 |

## 第 3 波（阶段 1 剩余 + 阶段 2）

| 任务 | 范围 | 条目 | 状态 | 分支/提交 |
|---|---|---|---|---|
| W3-ENV | 不可变 `Env` + 各包窄 Deps（指针传递、禁止包间投影），`core.State` 拆分与 `Mode` 枚举，去 `With*` 后缀（runtime/biz/data/goods/strat/core） | FND-1, BIZ-7, FND-6, FND-3 | 已合并 | refactor/w3-env f3c8de2a..ed3e8008（原 agent 合入 bridge 解决 42 个冲突）；`rtenv.Env`；合并后发现值拷贝经共享 Env 指针串改的隐患（仅测试中出现），已修复并加 `TestNoEnvMutationThroughValueCopies` 护栏 |
| W3-BACKEND | orm `Backend` 方言接口 + `VersionedTable` + QuestDB ILP 批写（双后端） | ORM-2, ORM-13, ORM-5, ORM-8 | 已合并 | refactor/w3-backend 8b5719ae..b5465b85；ILP 已在本机临时 QuestDB 上经 RealDB BarFamilyIO 验证（NULL/缺失/自定义列）；isQuestDB 分支 163→145，adj/fin/instrument/kline 未迁 |
| W3-LEDGER | execution `ledger.Apply` 纯函数 + Store 单次提交、订单状态转移表、Repository 收敛内存后端 | EXE-3, EXE-7, EXE-2 | 已合并 | refactor/w3-ledger 0204c531；SQLite `:memory:` 慢约 7× 故保留内存实现，二者实现同一类型化 Repository 并共用契约测试；`orderfsm.go` 全状态×事件表测试；遗留 5 个长函数拆分、Store 仍持行情/日历/FX |
| W3-PIPE | data `BarAssembler` 单一管线（回测/实盘共用）、FeederSet+Driver、订阅安装状态机 | DATA-1, DATA-5, DATA-9 | 已合并 | refactor/w3-pipe d135a40d..c9702885；`data/pipeline` BarAssembler；回测/实盘等价性测试；1m→最细周期组装保留在实盘 ingress（同一 BarAssembler 类型） |
| W3-LAUNCH | entry `RunPlan`+`Launcher`+`withRuntime`，live 启动序列去重，计划/校验/装配三段，live 不再启动 web | ENT-2, ENT-3, XC-3(live→web) | 已合并 | refactor/w3-launch bac0923f, 13b86d05；Hub 机器人按计划跳过账户校验（无凭据）；遗留 3 个 >80 行函数 |
| W3-WEB | 剩余 MCP 工具与 REST 路由迁入 Operation、gateway 名单由 Exposure 派生、统一游标分页、合并三套 WS | WEB-1(续), WEB-7(续), WEB-9(续), WEB-11 | 已合并 | refactor/w3-web 3641afa0..；gateway 名单由注册 Exposure 派生；`wshub.Hub[K]`；`web/approval`、`web/workspace/*`；遗留约 25 个 MCP 工具与部分路由、web/dev 仍约 31k 行 |
| W3-FACTOR | expr 读算子注册表、fork/commit 写时复制、Batch 稠密列、组合管线 Selector/Allocator/Constraints、显式 Registry | FAC-2(续), FAC-3(续), FAC-8, FAC-6 | 已合并 | refactor/w3-factor 7f30c67a..cc3296ba；81 个算子 Batch==增量性质测试；policy.go 1138→148 行；COW 改为保留窗口复制（逐资产 COW 无收益且有并发风险）；FAC-12 留作计划 |

## 第 1–3 波累计性能（串行交替 A/B，6 轮中位数，18c8f67 → 第 3 波合并后）

最大回退 +3.1%（BookTrade）、+2.7%（TS 32 列热路径），均在 5% 预算内。另做第 2 波→第 3 波 10 轮 A/B：BacktestBaseline 样本跨度 120–176ms（机器负载噪声，最小值 121.2 vs 120.0ms），BookTrade −0.2%，SessionMarketDaily 0.0%，判定第 3 波无回退。

| benchmark | base ns/op | cand ns/op | Δ time | base allocs | cand allocs |
|---|---:|---:|---:|---:|---:|
| BenchmarkArchitectureHotPath/CS/columns-8/consumers-1 | 7,146,208 | 5,773,729 | -19.2% | 0 | 0 |
| BenchmarkArchitectureHotPath/CS/columns-8/consumers-10 | 8,425,792 | 6,732,750 | -20.1% | 0 | 0 |
| BenchmarkArchitectureHotPath/TS/columns-32/consumers-1 | 2,826,135 | 2,903,104 | +2.7% | 0 | 0 |
| BenchmarkArchitectureHotPath/TS/columns-32/consumers-10 | 11,527,177 | 11,568,386 | +0.4% | 0 | 0 |
| BenchmarkArchitectureHotPath/mixed/columns-8/consumers-1 | 7,508,166 | 6,074,510 | -19.1% | 0 | 0 |
| BenchmarkArchitectureHotPath/mixed/columns-8/consumers-10 | 10,334,052 | 8,876,552 | -14.1% | 0 | 0 |
| BenchmarkBacktestBaseline | 125,941,979 | 122,209,875 | -3.0% | 0 | 0 |
| BenchmarkBookTrade | 226 | 233 | +3.1% | 0 | 0 |
| BenchmarkCoreSignalsReplay | 122,784,570 | 117,078,806 | -4.6% | 0 | 0 |
| BenchmarkFeedNoFactors | 80,820 | 75,852 | -6.1% | 1,148 | 977 |
| BenchmarkMomentumVolatility500Assets/consumers-1 | 2,017,492 | 1,297,025 | -35.7% | 0 | 0 |
| BenchmarkMomentumVolatility500Assets/consumers-10 | 2,105,762 | 1,370,716 | -34.9% | 0 | 0 |
| BenchmarkSessionMarket1m | 151,308,594 | 139,622,500 | -7.7% | 0 | 0 |
| BenchmarkSessionMarketDaily | 50,012,736 | 47,088,375 | -5.8% | 0 | 0 |
| BenchmarkStorageReplay1m | 60,405,542 | 60,717,698 | +0.5% | 0 | 0 |
| BenchmarkStoreFill/MemoryStore | 31,637 | 29,282 | -7.4% | 550 | 324 |
| BenchmarkStoreFill/SQLite | 363,146 | 345,344 | -4.9% | 1,061 | 1,180 |

## 第 4 波（文件不相交并发）

| 任务 | 范围 | 条目 | 状态 | 分支/提交 |
|---|---|---|---|---|
| W4-EXEC | `runtime.Exec`（local/shared/hub）替代互斥指针、生命周期状态抽出、删 legacy 文件；`Account` 抽象与统一估值 | FND-4, BIZ-3, BIZ-9 | 已合并 | refactor/w4-exec fc071b6d..b712fc2a；`runtime.Exec`(local/shared/hub)、`lifecycle`、`rtenv.AccountBook`、`biz.Account`+可选钩子、`BanWallets`→`VenueBalances`；legacy 文件因仍承载独有行为改为折叠重命名；遗留 web/live 模式判断、AccountMetrics 转换集中 |
| W4-TRIAL | 超参 `TrialRunner`+`Runtime.Fork`+只读行情缓存+进程内并行 trial；采样器注册表；opt 拆包；research 默认进程内 | ENT-1, ENT-7(续), ENT-9, ENT-10(research) | 已合并 | refactor/w4-trial d4534cd9；`Runtime.Fork`（仅接受纯本地基底，独立 Exec/AccountBook）、`BarWindowCache`（逐行浅拷贝）、进程内并行 trial（并行4 约 3.5×，峰值堆 361→195MB）、`opt/search` 采样器注册表；真库验证单 trial==回测、并行==顺序；遗留 research 进程内后端、opt/metrics·report 拆分 |
| W4-EDGES | 剩余反向边（audit、com→orm、config→rule、utils→calendar）、utils 解散为 banio/fsx/perf/cliui/tf、init 副作用显式化、btime 会话原语并入 calendar | XC-2, FND-9, FND-13 | 已合并 | refactor/w4-edges 7fdde205, a8027f66；`allowedViolations` 清空；utils 删除（banio/stats/fsx/textx/colls/sysx/cliui/notify/mail/calendar）；com→marketstate/sched；init 副作用改为 `entry.SetupProcess()`/`testenv.Setup()`；btime 会话常量移除（破坏性，策略改用 `calendar.NamedSession`） |
| W4-EXECORE | execution 长函数 validate→plan→commit、Book 多资产策略接口、dnum 去指针、Store 移出行情/日历/FX、被拒后迟到成交的人工重开命令 | EXE-7(续), EXE-10, EXE-9, EXE-3(续) | 已合并 | refactor/w4-execore 93d5082e, 3ad68bcb；拒单重开命令、LedgerEnv、instrument 模型、dnum 去指针；`TestHubPortParityRejectionsDropAndRestart` 偶发失败根因：Hub 错误观察者把调用方自身取消的投影读计为 owner 失败（被拒命令并未重发），已修复并加确定性回归测试 |
| W4-ORM | 剩余 store 迁 Backend/VersionedTable（adj/fin/instrument/kline/srange）、srangesCache/insKlineLocks/SQLite 池入 Storage、SQLite 基础设施独立 | ORM-2(续), ORM-13(续), ORM-9(续), ORM-11 | 已合并 | refactor/w4-orm f336a9b1；orm 内引擎分支只在 backend 实现中（`TestEngineBranchesLiveInBackends`）；`orm/sqlitex`，ormo/ormu 不再依赖 orm；真库 srange 随机不变量 6/6 通过 |
| W4-WEB | 剩余 MCP 工具与路由迁 Operation、web/dev 业务迁 workspace（调度/任务表/报告/打包/引导）、`normalizeLegacyFlags` 删除 | WEB-1/3(续), ENT-11(续) | 已合并 | refactor/w4-web …805f710d；web/dev 非测试代码 7634 行（≤8k）；业务迁入 `web/workspace/*` 15 个子包；`normalizeLegacyFlags` 删除；仅余 6 处直接 `mcp.Register` |

## 第 1–4 波累计性能（串行交替 A/B，8 轮中位数，18c8f67 → 第 4 波合并后）

无任何基准回退超过 2%；BookTrade 由 +3.1% 转为 −2.9%。全量测试（含真实 TimescaleDB/QuestDB）89 个包通过。

| benchmark | base ns/op | cand ns/op | Δ time | base allocs | cand allocs |
|---|---:|---:|---:|---:|---:|
| BenchmarkAligner | 136 | 120 | -11.8% | 2 | 3 |
| BenchmarkArchitectureHotPath/CS/columns-8/consumers-1 | 7,264,844 | 5,987,739 | -17.6% | 0 | 0 |
| BenchmarkArchitectureHotPath/CS/columns-8/consumers-10 | 8,412,365 | 6,930,928 | -17.6% | 0 | 0 |
| BenchmarkArchitectureHotPath/mixed/columns-8/consumers-1 | 7,568,760 | 6,159,364 | -18.6% | 0 | 0 |
| BenchmarkArchitectureHotPath/mixed/columns-8/consumers-10 | 10,538,302 | 8,976,646 | -14.8% | 0 | 0 |
| BenchmarkBacktestBaseline | 125,914,542 | 119,536,646 | -5.1% | 0 | 0 |
| BenchmarkBookTrade | 228 | 221 | -2.9% | 0 | 0 |
| BenchmarkCoreSignalsReplay | 122,849,611 | 116,741,202 | -5.0% | 0 | 0 |
| BenchmarkFeedNoFactors | 80,754 | 75,419 | -6.6% | 1,148 | 977 |
| BenchmarkMomentumVolatility500Assets/consumers-1 | 2,012,025 | 1,318,762 | -34.5% | 0 | 0 |
| BenchmarkMomentumVolatility500Assets/consumers-10 | 2,119,025 | 1,366,142 | -35.5% | 0 | 0 |
| BenchmarkSeriesToKLines | 15,948 | 15,891 | -0.4% | 2 | 2 |
| BenchmarkSessionMarket1m | 150,563,167 | 138,480,386 | -8.0% | 0 | 0 |
| BenchmarkSessionMarketDaily | 49,883,292 | 46,935,729 | -5.9% | 0 | 0 |
| BenchmarkStorageReplay1m | 60,177,510 | 60,284,615 | +0.2% | 0 | 0 |
| BenchmarkStoreFill/MemoryStore | 31,596 | 29,296 | -7.3% | 550 | 326 |
| BenchmarkStoreFill/SQLite | 364,338 | 346,472 | -4.9% | 1,061 | 1,182 |

## 第 5 波（文件不相交并发）

| 任务 | 范围 | 条目 | 状态 | 分支/提交 |
|---|---|---|---|---|
| W5-SDK | 策略 SDK 与引擎拆分：`strat` 只留小 `Ctx`（约 25 方法）、单一数据入口 `OnData`、类型化 Spec/Handlers、选项式下单；`strat/engine`、`strat/kit`；JS 适配器迁 `script/strat`；示例策略补齐 | FND-2, FND-10, FND-11 | 已合并（部分；余项由 W7-STRATENGINE、W9-SDKFACET 完成） | refactor/w5-sdk 7e740b0d..；`OnData` 单一入口、`Spec`/`Handlers`、选项式 `Enter/Exit`（值类型、冲突即报错）、`strat/kit` 纯函数、32 个引擎方法收至 `job.Eng()`（导出方法 142→约 50）、JS 适配器迁 `script/stratjs`、7 个示例策略即测试、迁移指南；**未做**：`State`/注册表物理迁入 `strat/engine`（读取未导出字段，`Eng()` 为后续接缝） |
| W5-TSORDER | 时序订单门面统一 `TSOrderMgr = Projection + Submitter`，Shared/Hub 两套投影与 TP 阶梯合并，检查点统一为 Hub journal | BIZ-1, BIZ-10 | 已合并（部分；单一 `TSOrderMgr` 由 W11-TSORDER 完成） | refactor/w5-tsorder …8f431b43；共享纯投影内核 `ts_projection.go` 与单一 TP 阶梯 `tpLadder`，长函数拆分，远程命令改命令表；**未合成单一 TSOrderMgr**：Shared 同步检查点事务/无墙钟与 Hub 异步发送/journal 语义不同，强行统一会改变混合回放 TP 触发时机并给回放热路径加 journal 写；删除旧共享检查点导入（破坏性：升级前需平仓、撤单、删 journal，见 execution/HUB.md） |
| W5-ENGINE | `Engine` 接口 + `RegisterEngine`，mixed 作为 Composite；research 默认进程内后端；opt 拆 `opt/metrics`、`opt/report` | ENT-4, ENT-10(续), ENT-7(续) | 已合并 | refactor/w5-engine 0cb213fa..；`Engine`+`RegisterEngine`，mixed=factor 宿主+TS 客体的 Composite，统一 live 驱动；research/dev 回测默认进程内（`sched.Executor`）；opt 拆 metrics/report/tools，报告输出由重构前写好的 golden 测试保证逐字节一致 |
| W5-FLEDGER | `factor/backtest.Book` 并入 execution `Ledger` 接口（float64 快速实现 + 共用资金费/爆仓规则），指标统一到 `stats` | FAC-7 | 已合并 | refactor/w5-fledger …e5aef0b3；`execution.Ledger`：float64 `Sleeve`（因子回放，具体类型调用无接口分派）与 dnum `BookLedger`（仅对拍测试）共用资金费规则；因子 golden/opt/repro 逐位不变 |

## 第 1–5 波累计性能（串行交替 A/B，8 轮中位数，18c8f67 → 第 5 波合并后）

全量测试（真实 TimescaleDB/QuestDB）96 个包通过。最大回退 +4.3%（TS 8 列热路径），另做第 4→5 波 10 轮 A/B：该项 −2.5%（最小值 431k vs 424k ns），判定为跨轮噪声（历次 −0.1%～+4.3%），在 5% 预算内。

| benchmark | base ns/op | cand ns/op | Δ time | base allocs | cand allocs |
|---|---:|---:|---:|---:|---:|
| BenchmarkArchitectureHotPath/CS/columns-8/consumers-1 | 8,055,906 | 6,569,334 | -18.5% | 0 | 0 |
| BenchmarkArchitectureHotPath/CS/columns-8/consumers-10 | 9,204,136 | 7,674,167 | -16.6% | 0 | 0 |
| BenchmarkArchitectureHotPath/TS/columns-8/consumers-1 | 453,604 | 473,282 | +4.3% | 0 | 0 |
| BenchmarkArchitectureHotPath/TS/columns-8/consumers-10 | 2,684,115 | 2,713,156 | +1.1% | 0 | 0 |
| BenchmarkArchitectureHotPath/mixed/columns-8/consumers-1 | 8,439,823 | 6,686,740 | -20.8% | 0 | 0 |
| BenchmarkArchitectureHotPath/mixed/columns-8/consumers-10 | 11,689,271 | 9,817,302 | -16.0% | 0 | 0 |
| BenchmarkBacktestBaseline | 152,690,771 | 145,943,916 | -4.4% | 0 | 0 |
| BenchmarkBookTrade | 248 | 234 | -5.4% | 0 | 0 |
| BenchmarkClosedBarOpenOrders/cached/256 | 1,381 | 1,427 | +3.3% | 1 | 1 |
| BenchmarkCoreSignalsReplay | 139,993,757 | 132,209,375 | -5.6% | 0 | 0 |
| BenchmarkFeedNoFactors | 86,766 | 83,375 | -3.9% | 1,148 | 977 |
| BenchmarkMomentumVolatility500Assets/consumers-1 | 2,226,004 | 1,464,304 | -34.2% | 0 | 0 |
| BenchmarkMomentumVolatility500Assets/consumers-10 | 2,286,196 | 1,505,612 | -34.1% | 0 | 0 |
| BenchmarkSessionMarket1m | 176,006,427 | 160,652,313 | -8.7% | 0 | 0 |
| BenchmarkSessionMarketDaily | 58,465,360 | 54,745,666 | -6.4% | 0 | 0 |
| BenchmarkStoreFill/MemoryStore | 35,665 | 33,070 | -7.3% | 550 | 326 |
| BenchmarkStoreFill/SQLite | 391,120 | 378,438 | -3.2% | 1,061 | 1,182 |

## 第 6 波（单独进行）

| 任务 | 范围 | 条目 | 状态 | 分支/提交 |
|---|---|---|---|---|
| W6-CONFIG | 配置 `Raw → Spec` 两层（运行时持不可变 `*Spec`，删 `Config`/`Snapshot` 双视图与手写深拷贝）、结构体 tag 驱动校验/默认值/JSON Schema/文档、`biz.go` 拆分、引擎差异由 `Spec.Policies[i].Engine` 表达 | FND-8 | 已合并 | refactor/w6-config …4a5e51b2；历史快照只读路径宽松解析（未知键为警告），重跑仍严格；`UnifiedConfig/RunSpec/Snapshot/PolicyV2/GetConfig` 删除，`StakePctAmt` 移入 `rtenv.AccountBook`，未知键报错，`doc/config.schema.json` 与 bandoc 键参考由 tag 生成；`CmdArgs` 因 data/orm/biz/opt 也消费而留在 config |

## 第 7 波（与第 6 波并发，6 个 agent）

| 任务 | 范围 | 条目 | 状态 | 分支/提交 |
|---|---|---|---|---|
| W7-EXE | execution 拆 ledger/store/account/venue/hub（sim 已拆） | EXE-1, EXE-12 | 已合并 | refactor/w7-exe e124b420；`dnum ← ledger ← store ← account ← {hub, venue}`（`TestExecutionLayering` 守护），根包无文件无门面；内联决策不变；遗留 biz 仍直接用 hub/venue/store |
| W7-ORMPKG | orm 内部拆子包（catalog/series/adjust/fin/refdata/calendarstore/roll/archive/storage），模型类型留 orm | ORM-3, ORM-10 | 已合并 | refactor/w7-ormpkg af307597；orm 根包只留模型与纯逻辑，子包 storage/calendarstore/catalog/roll/adjust/series/download/refdata/fin/archive/schemas（`TestOrmPackageDirection`），`Queries` 退化为数据库句柄、各领域 `Store` 视图；参考表 schema 显式注册（`EnsureSchema` 缺注册直接报错，去掉 init 注册）；遗留 4.4k 行测试夹具 `*_kit.go` 在生产包内、WAL 敏感长函数未拆 |
| W7-DATAPKG | data 拆 source/replay/live/spider/fundamentals，tools 移出库包 | DATA-4, DATA-8, DATA-10 | 已合并 | refactor/w7-datapkg 3c343244；`data/source`（经窄接口 `source.Env` 与运行时相连，不依赖根包）、根包（`RuntimeDeps` + feeder 核心，含 `DBSeriesFeeder`/`TfSeriesLoader`/`BarWindowCache`，因白盒耦合留在根）、`data/replay`/`live`/`spider`/`fundamentals`；`internal/archtest` 的 `TestDataSubpackageDependencies` 守卫依赖 DAG；`tools/`（tick 转换、绩效）与 `fsx/zipx.go`；spider `stream[T]` + `gapMonitor`；goods 单一 `Filter.Apply(*FilterContext)`、filters.go 按 volume/price/stat/list + bars.go 拆分；`InstallLivePlan`/`PrepareLivePlan` 由目录方法改为 live 包函数 |
| W7-BIZPKG | biz 拆 trader/orders/account/rolls 与 control（远程命令/审批/审计/killswitch），tools 进 CLI，特征 gRPC 进 data/feaserver | BIZ-5, BIZ-12 | 已合并 | refactor/w7-bizpkg 37d47a70；`biz/dashboard < biz/account < biz < control | tools/dataio < biz/rolls < biz/orders < biz/trader`（`bizDirection` 守护）；`data/feaserver`（可配端口/消息上限）、`preflight`；顺带修复 gob 误编码、JSON 敏感字段、跨包调用每 bar 多 2 次分配；回测基线 −9% |
| W7-WEBPKG | web/dev、web/live 按领域分子包，剩余 mcp.Register 迁 Operation，web/live 模式判断改用 Account | WEB-10, WEB-11(续), BIZ-3(续) | 已合并 | refactor/w7-webpkg f5c6cf38；web/dev 6 个、web/live 7 个领域子包（各 ≤3k 行，`TestWebAdapterPackagesStaySmall` 守护）；fleet 工具改 Operation、提示词嵌入文件；web/live 改用 `biz.DashboardLedger` 等抽象；顺带修复 2 处自递归包装方法 |
| W7-STRATENGINE | `State`/注册表/轮换/批量池物理迁入 `strat/engine`，StratJob 收敛到约 25 方法 | FND-2(续) | 已合并 | refactor/w7-stratengine 4d9a5334；`State`/注册表/派发表/轮换/批量池/系列端口迁 `strat/engine`（strat 不得 import engine），`strat.Host` 接口；StratJob 导出方法 54→45（未到 25–30，见 W9-SDKFACET） |

## 第 8 波（包拆分后续：定义/日历/线格式/脚本/边界/交易所/XC-7）

| 任务 | 范围 | 条目 | 状态 | 分支/提交 |
|---|---|---|---|---|
| W8-DEFS | opt/factor/research 统一 `Definition{Name,Version,ParamSchema,Build}` 与 Trial 账本；opt 选择器/因子注册表、entry `factorLiveBindings` 改 `internal/registry`；清理这些包的进程级全局 | FAC-12, ENT-12(续), XC-5(部分) | 已合并 | refactor/w8-defs 5e6d6e4b；`internal/defs` 共享 schema 驱动的 Definition、`internal/trial` 共享 Trial 记录（trials.jsonl 格式不变）；扩展点注册表全部 `internal/registry`；entry 脚本全局归入 `scriptShared` |
| W8-CAL | calendar 对外统一为预绑定周期的 `Grid`（`Calendar.Bind(tf)`，ms/secs 双口径合一，`Full()` 算术快路径），全仓调用方迁移；rule 的 yaml 解码移到 `rule/profile`，核心 rule 纯标准库 | DATA-12, DATA-13 | 已合并 | refactor/w8-cal 3716d857, 771dd7d2；`Calendar.Bind(tf) Grid`（ms 单口径、预解析索引、24x7 算术快路径），回测基线约 −6%；banexg 相关 OHLCV 工具移 `calendar/ohlcv`；rule 解析→校验→展开→冻结，YAML/profile 移 `rule/profile`；`TestPurePackagesImportStdlibOnly`；遗留会话日历 `Bucket` 微基准 +3～9%（0.1～0.3ns，非 feeder 路径） |
| W8-WIRE | 实盘 ingress 改按 sid 哈希的固定 worker mailbox；spider↔bot 线协议改带类型标记的二进制帧 + 整数 topic + 一次协商字段表（Values 模型不变） | DATA-3 | 已合并 | refactor/w8-wire 6d00e8d8；实盘 ingress 按 (scope,product) 哈希到 N 个固定 mailbox（`ingress_workers`），已收盘 bar 背压不丢、未收盘更新过载可丢并计数；spider↔bot 带类型标记的二进制帧（int64/float64 位精确/NULL），编码约 12×、解码约 8×；两端需同时升级 |
| W8-FACTORPKG | factor/runner 拆 input/account/strategies(statarb)；顶层 factor 拆 core/panel/inputs/portfolio/store；赛道字典迁数据层 | FAC-4(续), FAC-10 | 已合并 | refactor/w8-factorpkg 9355e55d；包名带 f 前缀、目录名不带（fcore/fstore/finputs/fpanel/fportfolio/finput/faccount/fstatarb）；依赖 `store ← core ← {inputs, portfolio, input}`、`panel`→core+inputs、`account`→portfolio/research/backtest、`runner`→以上全部、`statarb`→runner（`TestFactorLayering` 守护，runner 只被 statarb 与 runnertest import）；`RoundBarrier` 留在 core，因为它提交 `Session` fork；加密赛道字典移到 `data/sector`；`store/hash.go` 保留拆分前的类型头映射，计划哈希/快照 ID/回放摘要逐位不变；统计套利注册改为 `fstatarb.RegisterPairs(runner.Default(), …)`；文档同步 `doc/project/07`、README、bandoc、kb |
| W8-SCRIPT | JS 策略热路径：预编译 goja Callable、复用 Runtime、每 bar 不建 map；JS vs 原生 DualMA 基准与倍数门禁；script 引擎整理 | FND-11(续) | 已合并 | refactor/w8-script bd37c0d4..；JS DualMA 9.2→2.3µs/bar、分配 180→41，JS/原生比约 15×→4×；`TestJSDualMAOverheadBound`（比值≤6×、分配≤65，交替成对取最小比值抗负载）；`ctx.ta` 参数错误改为可捕获 TypeError |
| W8-BOUNDARY | biz↔execution 边界收敛为能力接口（biz 不再直接依赖 hub/venue/store 具体类型）、`strat.AccountMetrics` 转换集中到 execution `AccountSnapshot`、排查 `TestMixedLiveBuildsRealJobsOnSharedAccount` 偶发失败 | EXE-6, BIZ-9(续) | 已合并 | refactor/w8-boundary ecb41b6b；`execution/account` 能力接口（Orders/Query/Policy/Projection、HubPort 断言）、biz 非测试代码不再 import execution/store|hub|venue（`TestBizDoesNotImportExecutionInternals`）、`account.MetricsOf` 单一映射；`TestMixedLiveBuildsRealJobsOnSharedAccount` 偶发失败系测试时序假设（异步成交），改轮询后 0/1600 |
| W8-EXG | exg 拆 venue（能力获取）/market（Markets/MarketCtx）/calendarsync/rulemap（banbot 侧，不改 banexg）；`VenueExchange` 兼容层瘦身 | DATA-11(banbot 侧) | 已合并 | refactor/w8-exg；根 `exg/` 无 Go 文件，调用方全仓迁移；`exgMayImport` 守卫（venue ← market，calendarsync/rulemap 为叶子）；本地 `PriceSymbolCapability`/`leverageBracketInitializer` 改用 banexg 原有接口；回测基线持平（A/B 约 −3%）。`VenueExchange` 的 ~30 个转发/NotSupported 方法由 `banexg.BanExchange` 全接口强制，banbot 签名仍以其传递，无法在 banbot 侧删除。banexg 侧应原生提供（需用户批准）：弃用 `BanExchange` 全接口改以 `Venue`+能力接口；`AccountDownloadCapability`、`ArchiveURLCapability`、`MarketHistoryProvider`；`Venue` 暴露市场/币种目录（替代 `GetMarketStore`/`AllMarkets`/`CurrencyByCode` 经 `GetExg()`）；`LastPriceFetcher` 的 tickers 回退；`RuleSource`（场所直给 `rule.Spec` 事实）与 `CalendarSource` 的 `calendar_id` 规则 |
| W8-XC7 | 横切一致性（避开 orm/strat/factor/biz/exg）：`fmt.Errorf` 一律 `%w`、`context.Background()` 只在组合根、业务时间走 Clock、日志统一门面；加 lint 规则 | XC-7, ORM-12(非 orm 部分) | 已合并 | refactor/w8-xc7 23ffc298；范围内 `%w` 包装、调用方 ctx 透传（`rtenv.Env.Context()` 为唯一兜底）、time.Now 逐处分类（无回测业务时间）、日志单一门面 banexg/log 且字段名统一；`xc7_test.go` 4 条 AST 规则，排除树（orm/strat/factor/biz/exg/execution/account）列入待清理白名单 |
| W8-STORE | execution/store：实盘读写分离（WAL 快照读连接池）、同 tick 多笔 fill 组提交、payload 紧凑编码（热点列保留） | EXE-11 | 已合并 | refactor/w8-store 446a7ecf；WAL 只读连接池（4 个）、同一 owner 步内多笔 fill 组提交（8 笔 1.47ms vs 3.4ms）、订单定义与成交 payload 紧凑二进制 + `order_id` 列（schema v5，首次打开自动迁移，大库需先备份）；命令仍逐条先落库后发送（新测试守护）；遗留 OrderState 事件仍为 JSON |
| W8-LONGFN | 圈复杂度热点拆分 + 复杂度门禁 | ENT-3(续), XC-6, ORM-10(非 orm) | 已合并 | refactor/w8-longfn 24f3cef9；允许范围内 ≥60 的函数 14→0、≥30 的 106→86、最大 95→49；`complexity_test.go`（阈值 40、只降不升、与 gocyclo 对齐）；合并后 A/B 发现 `Book.Trade` 拆分使每笔成交逃逸到堆（BookTrade 0→3 allocs、+177%），已恢复为单函数并在复杂度白名单注明原因（其余拆分保留） |

## 第 9 波（SDK facet、XC-7 续、边界续、orm 测试支撑、文档）

| 任务 | 范围 | 条目 | 状态 | 分支/提交 |
|---|---|---|---|---|
| W9-SDKFACET | StratJob 作者面按 facet 重组（如 `job.Orders()`/`job.Data()`/`job.Facts()`/`job.Events()`），作者可见方法降到约 25–30，迁移文档与示例同步 | FND-10(续) | 已合并 | refactor/w9-sdkfacet bc293f39；StratJob 直接方法 12 个 + 值类型 facet `Orders()/Feeds()/Facts()/Wallet()`（内联零分配，测试守护）；引擎内核经 `internal/strathooks` 令牌门控（`engine.Of(job).Eng()`）；作者可见调用合计 43；合并后 A/B（负载 28–31）DualMA 最小值 −4.4%/−3.5%、p25 ≈0，kernel 访问器均可内联，判定无回退 |
| W9-XC7B | 清理 strat/factor/exg/execution(ledger,hub,venue) 树内 xc7 待清理白名单 | XC-7(续) | 已合并 | refactor/w9-xc7b 40c4f887；errorf 1→0、ctxbg 16→7（余下为生命周期根或 account 接口后的 venue 方法）、timenow 17→16；`runner.NewLive(ctx)`、`RoundBarrier.Begin(parent)`、`NewHubAccountSink(..., clock)` 等签名透传 ctx/clock |
| W9-BOUNDARY2 | factor/account、audit、web/live 状态接口等剩余直接依赖 execution 内部类型的调用方改用 account 能力接口；biz 测试替身改走接口 | EXE-6(续) | 已合并 | refactor/w9-boundary2 310a0353；runtime/entry/cmd/execution 之外（含测试文件）不再 import execution/store|hub|venue（守护读取 TestImports/XTestImports），`execution/testkit` 测试夹具、`account.StrategyHub`/`RecoveryReporter`；发现 web/wshub `FiberConn.WriteText` 与 fiber `releaseConn` 数据竞争（见 W10-WSRACE） |
| W9-ORMKIT | orm `*_kit.go` 测试夹具（约 6.7k 行）移出生产包到 `ormtest`/`storagetest`/`catalogtest`/`adjusttest`/`seriestest`（`TestTestSupportOnlyImportedByTests` 守卫）；ORM-10 余下长函数与 WAL 敏感函数拆为 plan→execute 并补超时/先校验后替换回归测试；orm 树 XC-7（ctx 贯穿、%w、时钟）清理，orm 允许表 ctxbg 31 项/120 处降至约 8 项 | ORM-10(续), XC-7(续) | 已合并 | refactor/w9-ormkit；遗留：`strat/`/`execution/` 调用者的无 ctx 入口（EnsureInstruments、GetOrders、InOutOrder.Save、LockCompactTableRead）待对应树改完后再收；合并后全量真库 151/152 通过，唯一失败为多代理共享 QuestDB 插入标记竞争，单独重跑 3/3 通过 |
| W9-DOCS | `architecture_refactor_plan.md` 改写为 [architecture.md](../architecture.md)“当前架构与结果”、各模块评审条目标注状态、README §3 补全与死链修复 | 文档 | 已合并 | refactor/w9-docs |

## 第 10 波（全局状态、竞态、收尾项）

| 任务 | 范围 | 条目 | 状态 | 分支/提交 |
|---|---|---|---|---|
| W10-GLOBALS | 剩余包级可变状态（allowlist 144 条，含 runtime 以 *Runtime 为键的 map）归入所有者；bandoc `api/utils.md`、`api/exg.md` 改写为当前包 | XC-5(续), 文档 | 已合并 | refactor/w10-globals 2fd500d0；全局白名单 144→123，runtime 以 *Runtime 为键的 map 收为 `Runtime.svc` 随关闭清理、web/live 访问限流/PoW 归 `Access`、`RefSyncMemo`、删除从未运行的进程级邮件队列；剩余项及原因见 doc/project/01_foundation.md「进程级状态」；bandoc utils/exg API 页改写 |
| W10-WSRACE | 修复 `web/wshub` `FiberConn.WriteText` 与 gofiber websocket `releaseConn` 的数据竞争（`TestDashboardWebSocketAuthenticationSubscriptionAndShutdown` 在 -race 全包运行时复现），加确定性回归测试 | 缺陷 | 已合并 | refactor/w10-wsrace 1bc0ee29；根因：`Hub.Serve` 在 handler 返回后未等 writer 协程退出，fiber 回收连接时仍在写；Serve 现关闭并等待 writer、关闭后的 FiberConn 拒写；kline/dashboard events/dev build 三个端点共用；确定性回归测试 |
| W10-FACTORLIVE | 因子引擎 Live 与回放共用同一回合步进核（Live=推送源+屏障），消除两套循环；逐位一致（parity/摘要/opt repro） | FAC-4(续) | 已合并 | refactor/w10-factorlive；`factor/runner/step.go` `roundStep` 回合步进核，回放/实盘共用；基准持平，allocs 不增 |
| W10-ORDERSTATE | execution/store：OrderState 事件改紧凑二进制、单笔 fill 的 SQL 语句数下降（合并/预编译/批量写派生行）；保持先落库后发送与恢复语义 | EXE-11(续) | 已合并 | refactor/w10-orderstate 66d2663b；OrderState 紧凑二进制（schema v6，仅逐字节回转的行改写）；SQLite 写事务缓冲：可冲突的 INSERT 仍立即执行，UPDATE/过账/检查点合并到提交前一次写，COMMIT 决定持久化；单笔 fill 35→22 条语句（守护 ≤24）；StoreFill/SQLite −29%、allocs 1130→896，内存路径 allocs 不变 |
| W10-FENCEFLAKE | `TestHubPortParityFencedWriterFailsClosed` 在 bridge 上 60 次失败 2 次（`want one owner refusal, got 2`，stale/next 两个子用例），根因修复 + 回归测试 | 缺陷 | 已合并 | refactor/w10-fenceflake 1cad13e8；测试夹具问题非产品缺陷：`SyncSend`（仅测试使用）下后台 sendLoop 仍按 250ms 重发被拒的冻结命令；`SyncSend` 现关闭后台重发，确定性回归测试；生产路径按命令退避，围栏写者仍失败关闭 |
| W10-WEBFIN | WEB-5 live `wrapAccount` 默认拒绝逐项复核、WEB-12 剩余手写 handler 迁入 Operation、WEB-3 web/dev 收到 ≤5k 行 | WEB-3/5/12(续) | 已合并 | refactor/w10-webfin 56394fc2；live/dev 全路由鉴权遍历测试；修复 `POST /api/kline/csv/upload` 只读角色/未鉴权可写数据目录；高于 Read 的 op 无 Principal 解析器启动即 panic；删除 VerifyArg/ArgQuery/ArgBody，文件/HTML 路由改 op.Stream/op.Document；web/dev 8141→4047 行（守卫 ≤5000、单包 ≤1000） |
| W10-LIFECYCLE | FND-12 独立 `PlanJob`（检查/规划不再复用 `StratJob`）；FND-13 统一 `internal/lifecycle` 与 `core.State.OnExit` 为一套关闭钩子 | FND-12/13(续) | 已合并 | refactor/w10-lifecycle；`strat.PlanJob`、`internal/shutdown.Stack`，删除 `core.ExitCalls/StopAll` 全局 |
| W10-FACCFG | FAC-4 收尾：runner `Config` 拆为按阶段的子结构（input/policy/account/output）；FAC-13：同义 finite/统计小函数合并到 `stats` | FAC-4/13(续) | 已合并 | refactor/w10-faccfg 99f54fcc；`runner.Config` = Mode + 嵌入 `InputConfig/DecisionConfig/AccountConfig/OutputConfig`（JSON/YAML 形状不变，squash 标签）；按子结构校验；同义 finite 合并为 `stats.IsFinite/AllFinite`（ormo 语义不同保留）；基准持平、allocs 不变 |
| W10-BIZFIN | BIZ-12 `live` 包（外壳+cron+scriptsignal）并入 runtime/合适归属后删除；BIZ-6 `biz/orders`、`biz/trader`、`control` 剩余进程级互斥/池收进实例 | BIZ-6/12(续) | 已合并 | refactor/w10-bizfin；`live` 包删除（外壳/cron/脚本信号接入入 `runtime`，内核为 `script/signal`）；biz/orders、biz/trader、control 全局白名单清零（121 项以内），绑定事务锁入 `engine.State`，开单快照缓冲入 `accountRun` |
| W10-ORMFIN | ORM-12 `*DBError` 错误码类型；orm 剩余 ctxbg（需改 strat/execution 调用方）透传 ctx；`syncMarketVenue`/`completeVenueMaster` 拆分；`awaitPeerInsert` 轮询回归测试 | ORM-10/12, XC-7(续) | 已合并 | refactor/w10-ormfin 087defe8；`orm.DBError` 类型化错误，后端 `ClassifyError`（QuestDB 文本匹配只产出 Conflict/Schema，NotFound/NotVisible 仅来自类型化错误）；orm ctxbg 8→3；venue 同步拆分、`awaitPeer` 脚本化轮询测试（超时保留标记）；orm 克隆 11 族合并，克隆白名单 13→2 |
| W10-ENTFIN | ENT-8 子进程路径也改为显式参数传递（去掉 `BANBOT_LIFECYCLE`/工作台 spec 环境变量通道）；ENT-10 `llm` 根包并入 `web/agent/model` | ENT-8/10(续) | 已合并 | refactor/w10-entfin 3f8c1b57；子进程改用显式参数（`--workbench-spec @file`、隐藏 `--no-lifecycle`），删除 `entry/process_env.go` 与环境变量通道（argv 往返测试）；`llm` → `web/agent/model`，无 shim；bandoc ai 页同步 |
| W10-CLONES | XC-12 克隆族逐对核对：用 dupl/AST 指纹扫描全仓，合并语义一致的重复实现，语义不同的注明原因；新增克隆检测守卫（阈值只许收紧） | XC-12(续) | 已合并 | refactor/w10-clones 834372d3；AST 指纹克隆扫描 + `TestCloneFamilies`（白名单只许减少）；21 族中合并 8 族（data/source 轮询、statarb 注水/校验、DeepCopy、live 版本记录、限价穿越价），热路径 limitCrossPrice 内联零分配；余 13 族在 orm/execution/store，orm 部分转交 W10-ORMFIN |
| W10-FAKES | XC-11：只为取数/存元数据而依赖真实 PG/QuestDB 的单元测试改用消费方小接口的内存假实现，真库测试只保留后端契约/WAL/端到端；统计迁移前后无库可跑的测试数 | XC-11(续) | 已合并 | refactor/w10-fakes fe5adaf8；逐项分类 100 个无库跳过的测试：仅 2 个属偶然依赖，已改用新增 `seriestest.MemRepo`（保留自定义列与 nil）；其余为后端契约/WAL/迁移/端到端/手动；无库 5377 通过 |
| W10-DOCAUDIT | doc/project 与 bandoc 逐章对照当前代码（包路径、类型名、命令/配置键、守卫列表）；bandoc 站点构建与死链检查 | 文档 | 已合并 | refactor/w10-docaudit 232e2dca；doc/ 约 525 处、bandoc 约 120 处陈旧引用修正，bandoc vitepress 构建通过无死链；仅核对符号存在、未核实的行为描述清单见该分支报告 |
| W10-STORECLONE | execution/store 剩余两族克隆（期权到期 / 终结结算对）合并或注明原因；FND-13 收尾：`runtime/lifecycle.go` 的 `OnCloseWait` 汇合列表并入 `internal/shutdown.Stack` | XC-12, FND-13(续) | 已合并 | refactor/w10-storeclone；期权到期/终结结算共用 `settleLeg`/`settlementBook`，落库顺序与错误文本不变；`internal/shutdown.Stack` 增加汇合阶段（关闭钩子先于汇合钩子、LIFO、只执行一次、ctx 限时），`OnCloseWait` 并入，FND-13 完成；与 W10-ORMFIN 合并后克隆白名单清空 |
| W10-FLAKES | 负载敏感测试根因修复：`TestSeriesDownloadQueuesKlineTask`（1s 超时）、`TestGatewayPerformanceRowLimit`、`TestKlineToolsActOnTheSelectedMarketRealDB`（共享库争用）、`TestInProcessBacktestMatchesStandaloneRun/questdb`（插入标记争用）；真库测试按测试隔离命名空间 | 测试 | 已合并 | refactor/w10-flakes 273ac6ea；6 个负载敏感测试根因修复：fiber `app.Test` 默认 1s 截止改显式、网关节点读超时可注入、WS 轮换测试去除调度依赖（非数据竞争）；e2e 真库按运行隔离（Timescale 私有库、QuestDB 文件锁串行），两个并发进程复现并验证 |
| W10-SAVECTX | `InOutOrder.Save` 及其 ~12 个调用方（biz/orders、ormo 状态）透传 ctx，清掉 orm ctxbg 白名单对应项；orm 剩余 `ctx == nil` 防御分支与 nil 接收者检查清理（ORM-12 收尾） | ORM-12, XC-7(续) | 已合并 | refactor/w10-savectx 4814ba29；`InOutOrder.Save(ctx)`/`LocalExit`/`SaveDirtyODs` ctx 优先，实盘保存用 `WithoutCancel` 保证先落库后发送；orm ctxbg 3→2（余两项注明原因）；最后的 `ctx != nil` 分支与误用型 nil 接收者检查删除，ORM-12 完成；基准持平、allocs 不变 |
| W10-CLI | 命令按 `cli/<group>` 拆子包、每个命令自有 Options（`Bind/Validate`）取代 `CmdArgs` 上帝结构（config 中保留的部分一并收敛）、MCP 安装/诊断工具移出 entry | ENT-6 | 已合并 | refactor/w10-cli 1c385c17；98 条命令表面由 golden 测试锁定由 golden 测试锁定；顺带修复 kline 工具忽略 --pairs/--timeframes/--tables 的旧缺陷 |
| W10-BARPOLICY | Trader 回测/实盘分叉改为注入 `BarPolicy`（BeforeBar/Delay/Parallelism/Logging），串行/并行共用同一 runAccount 流水线 | BIZ-8 | 已合并 | refactor/w10-barpolicy 4fa1ed40；`BarPolicy`（backtest/live/plain）构造时选定一次，串行/并行共用 `runAccount` 流水线、仅调度器不同（`fanOut` 按最小 key 报错，确定性）；删除 backtestMode/liveMode/parallelOnBar 等分叉；allocs 持平或更少 |

> 全量快照验证：bridge 9c6a57e8（含 W9-ORMKIT、W10-FACCFG/LIFECYCLE/ORDERSTATE 等）冻结 worktree 真库全量 153 包全部通过，无 FAIL。

## 第 11 波（用户批准 banexg 改造与订单管理器合并）

| 任务 | 内容 | 对应条目 | 状态 | 备注 |
|---|---|---|---|---|
| W11-BANEXG | banexg 原生能力接口（弃用 `BanExchange` 全接口、Venue + 能力接口、账户下载/归档 URL/市场历史、市场与币种目录、LastPrice 回退、RuleSource/CalendarSource），banbot 删除 `VenueExchange` 兼容层 | DATA-11 | 已合并 | banexg `bridge` 合并 `refactor/w11-capabilities`（`Venue` 核心 + `AccountDownloadCapability`/`ArchiveURLCapability`/`MarketHistoryProvider`/`MarketSetter`，`AllMarkets`/`CurrencyByCode`）；banbot 删除 `VenueExchange`（34 个转发方法）与 `BotExchange`，约 50 处改为 `exgvenue.Require[T]`；新守卫 `TestBanexgConcreteTypesAreNeverAsserted`；`RuleSource`/`calendar_id` 映射留在 banbot（输出类型属 banbot，banexg 已以 `Market` 字段提供中立事实）；全量 156 包通过 |
| W11-TSORDER | 合并 Shared 与 Hub 两个 `TSOrderMgr` 为单一订单管理器，提交语义由可插拔 committer 区分 | BIZ-1 | 已合并 | refactor/w11-tsorder；`SharedOrderMgr` 删除，`TSOrderMgr` + `tsCommitter`（journal/replay）+ `ReplayHub`；能力 `Relay`/`LeverageChange`；规则合一，实盘行为变更清单见 05 §10a |
| W11-FACCORE | FAC-9 Batch 改为重放 Step 的单一语义核；FAC-11 数据域与 `RecordHasher` 快慢路径收敛；摘要逐位不变且性能不退 | FAC-9/11 | 已合并（FAC-9 保留现状） | refactor/w11-faccore；FAC-11：`store/hash.go` 单一 `appendCanonical` 编码器，`RecordHasher` 与反射路径共用写入原语/标量/键序缓存，摘要逐位不变，`ContentHash(record)` allocs 3→2；FAC-9：全量重放 Step 实测 Batch +87%/allocs ×24（超 ≤2% 门槛），保留 tav 向量化覆盖，新增 `BenchmarkBatchOperators`，证据写入 factor.md |
| W11-SINGLETONS | 进程级单例（kill switch、activeProcesses、banio 客户端/服务端、script.sharedByDir 等）收归 Runtime/进程根对象；全局白名单继续收缩 | XC-5 | 已合并 | refactor/w11-singletons；全局守卫按结构识别字面量只读查表与 `sync.OnceValue/OnceValues/OnceFunc` 惰性常量（不再登记），聚合/复权/TA 规则并入 `internal/registry`（新增 `Set`），`orm` 表族索引包初始化构建，`storage.CompactMeta`、`orm.IsAggTimeframe`、`web/base` 指标目录、`sysx` 探测与私有 profile mux、`goods` RefData 挂 `Catalog.Attachment`；白名单 116→29（14 个包），剩余项逐项原因见 project/01_foundation.md「进程级状态」（未做：kill switch/`activeProcesses`/BanIO/脚本宿主接线需要从 `cli` 贯穿到 `entry`/`web` 的显式进程根对象，留作后续）|
| W11-DIRPLAN | 顶层目录架构评审：52 个顶层目录的归并方案（工具包、领域包、应用层），只出方案与迁移脚本，不改代码 | 目录 | 已合并 | 方案见 [SUMMARY.md](SUMMARY.md) §2 目录重组与 `scripts/dirmove/moves.txt`；`scripts/dirmove` 机械迁移工具（幂等，试跑 52→35 个顶层目录，build/vet/archtest 通过）；正式迁移放在第 11 波最后执行 |
| W11-SERIESPKG | `series`（164 行）并入合适的契约包（rtenv 或 data），`_testcom` 的 60 处无键 `banta.Kline` 字面量改为带键，使其可移动 | 目录 | 已合并：`series` 复核后保留根部（理由见 [SUMMARY.md](SUMMARY.md) §2「目录重组」）；`_testcom` 带键后移到 `internal/testenv/klinefx` | |
| W11-EXPR | 评估并收敛两套表达式编译器（`derive` 标量派生程序与 `factor/expr` 因子 DAG）：统一解析/类型检查/AST 与算子语义，保留各自执行器；不达性能门槛则保留并给出证据 | 目录/FAC | 已合并（前端统一，函数目录保留各自语义） | refactor/w11-expr；W11-EXPR：词法/解析/AST/限额/元数检查/常量折叠收敛为 `pkg/exprlang`，`derive` 与 `factor/expr` 各自只剩引用解析、函数目录与降级；文法取并集（`|| && == != < <= > >= + - * / 一元 + - ! ^`，`ns.name(...)` 点名调用，`"符号".字段`），因子语言对 `^ == != && || !` 与带引号符号在降级时报明确错误。**目录/执行器不合并**：两种语言的函数语义在 NaN 上互不兼容——derive 严格传播 NaN、滚动窗口须整窗有效、`std` 为总体差、`ema` 遇 NaN 重新播种；factor 用 Missing/Null/NonFinite 有效性并在窗口内跳过无效观察、`ts.std` 带 ddof、`where` 惰性选择分支，另有 cs/group/mtf/fin 等 derive 没有的阶段。把二者的函数目录并成一份语义会改变任一方的既有结果（违反“结果逐位一致”门槛），因此只共享前端并以属性测试守住重叠区（`factor/expr/derive_overlap_test.go`：32 个固定表达式 + 150 个随机表达式同时经 derive 逐 bar 求值与 factor `Plan.Batch`，有限数据上有效性与数值一致）。基准（-benchmem，交错 A/B）：derive `BenchmarkCompile` 16.6→11.5µs（−30%）、allocs 199→82；`BenchmarkEval` 0 allocs 不变、`Aligner/AlignerMulti` allocs 3/5 不变（执行器未改，时间差在噪声内）；factor/expr `BenchmarkCompile` 149.9→148.0µs（−1.2%）、allocs 1373→1284。 |
| W11-PROCROOT | 剩余进程级单例（kill switch、activeProcesses、banio、脚本宿主共享、DataDir 等）收归显式进程根对象，从 cli 根命令向下传递；全局白名单继续收缩 | XC-5 | 已合并 | refactor/w11-procroot；`cli.App` 创建 `entry.Root`（熔断开关、`runtime.ProcessSet`、`script.SharedSet`、脚本宿主接线、展示所有权），经 cobra 上下文与 `entry.Process.Root` 向下传递，无隐藏默认 Process；`core.KillSwitch` 实例经 `rtenv.Env.Kill` 到 `control`/`approval`/`safeguard`；过滤宿主挂 `Catalog.Attachment`，`scriptmcp` 实时环境用 `biz.SlotOf`；删除 banio 进程级连接（无生产安装方）、`config.DataDir/stratDir`/`LoadOptions.Init`、`config.RuleCatalog` 端口（`rule` 上移 L0）、包级 cli 注册表；`strat.outputStateInitMu` 改 CAS 发布；白名单 29→6（4 个包，仅身份计数器与性能池/类型记忆）；新增双 Root 并存测试（`entry/root_test.go`）、`core`/`script`/`goods`/`strat` 隔离测试；XC-5 关闭 |
| W11-REVIEW | 第 11 波已合并改动的独立正确性审查 | 复核 | 已合并 | 修复 5 个经测试确认的缺陷：derive 窗口字面量不再进入 ops 导致派生序列身份哈希漂移（已钉住旧哈希）；点号名两侧空白改变名称；不可变表守卫漏掉经切片元素写入；包装 venue 后 LastPrices 不可用（新增 `exgvenue.FetchLastPrices`）；历史市场快照在无 `MarketSetter` 时先改写了调用方 map |

## 第 12 波（继续清偿守卫白名单与剩余部分完成项）

| 任务 | 内容 | 对应条目 | 状态 | 备注 |
|---|---|---|---|---|
| W12-FACTOR | FAC-11 冻结期列式提取；factor/quant 超复杂度函数拆分（36+3 项） | FAC-11 / XC-6 | 已合并 | refactor/w12-factor；FAC-11 评估后保留（剖面显示 `loadFields`/`Number` <0.3%，列式抽取只会把同样次数的读取移到 `Freeze`），数据写入 factor.md；39 项复杂度条目全部拆分并删除（factor 36 + quant 3），无保留项；热路径（`Session.evaluate`、`crossSection`、`evalRolling1`、`Freeze`、`CopulaTrader.Step`、statarb 构建器、`RegisterRiskPortfolioBuilder`、`risk.Optimize`）做过 -benchmem A/B，allocs 不升 |
| W12-BIZ | biz/account、biz/trader、biz/rolls 的 xc7 pending 条目（timenow 5 处、ctxbg 2 处） | XC-7 | 已合并 | refactor/w12-biz；`EquityRecorder` 去掉墙钟兜底（无时钟则构造失败，快照只用运行时时钟）并改用运行时 ctx（`WithoutCancel` 分离点登记一处，停机终态快照不被取消）；账本债券条款读取改用 `Bind` 传入的运行时 ctx，未绑定则拒绝；钱包 `SyncMS` 与 roll 实盘场景快照是真实墙钟（仅实盘交易所拉取，回测不触达），保留并写明精确原因；回测输出无变化（无回测路径读墙钟）；热路径（钱包/账本逐笔）未改动，无需 A/B；新增模拟时钟回归测试 |
| W12-EXEC | execution 超复杂度函数（23 项）与 xc7 ctxbg/timenow 条目（除 hub） | XC-6 / XC-7 | 已合并 | refactor/w12-exec；复杂度 23→2（余 `Book.Trade`、`OHLCProfile.MatchPending`：拆分后 BenchmarkMatchKernelBars +13~39%，已回退并注明）；ctxbg：account 8 文件降至 4 处根/分离点（`detachedPersist` 单点），store/venue ctx 无 ctx 包装删除；timenow：account 注入 `Clock`（`ExecutionTiming.Clock`，nil=墙钟），venue 经 `BanexgAdapterConfig.NowMS`/`wallNow`；A/B 见报告：BookTrade/StoreFill/回测基线/信号回放 allocs 不增 |
| W12-EXE2 | 执行库内存与 SQLite 两实现：重评估能否收敛为单实现或共用核心 | EXE-2 | 已合并（结论：有意保留两个实现） | refactor/w12-exe2；实测：StoreFill 内存约 40µs/321 allocs、SQLite 约 370µs/897 allocs，SQLite `synchronous=OFF` 仅 −9%（成本在语句执行而非 fsync），单一核心写穿会让实盘失去并发只读快照，均不取；实际收敛：删两实现中无生产调用的 15 个方法与旧版导入写入路径，新增逐方法对拍测试 `store/repository_parity_test.go`（反射覆盖检查，约 130 步两实现结果一致）与重开持久化测试；基准（interleaved ×6）：回测/CoreSignalsReplay 持平（噪声内）、allocs 不变、StoreFill 内存 321→321 |
| W12-MISC | lab/strat/web/entry/opt/tools 等超复杂度函数拆分 | XC-6 | 已合并 | 43 项全部拆分移除（lab 16、strat 6、web 6、tools 3、opt 3、entry 3、research 2、config 2、runtimeplan 1、rule 1），白名单 114→71；strat 热路径 A/B（BacktestBaseline、CoreSignalsReplay、strat/engine、strat 基准）allocs 不增 |
| W12-CLOCKCTX | web/orm/data/rpc/script 等 xc7 ctxbg 与 timenow 白名单收缩（注入时钟与调用方 ctx） | XC-7 | 已合并 | 守卫结构化放行纯耗时/截止算术的 `time.Now()`（含分类器测试），timenow 约 -30 处；ctxbg 将 series plan、dataio、auth、关停路径改为传调用方 ctx（`WithoutCancel` 用于关停/终态落库）；其余条目理由全部改写为精确原因；后续：删除 ctx-less 便捷包装（notify.Send/SendMap 带 ctx、Session.SendMsg、BackTest.Run、research.Run 全部方法、PairPicker 带 ctx），守卫同时登记 `WithoutCancel`（ctxbg 65 处/122 点） |

## 第 13 波（复审发现：CI、死代码、遗留包袱）

| 任务 | 内容 | 对应条目 | 状态 | 备注 |
|---|---|---|---|---|
| W13-CIFIX | CI 工作流运行守卫与测试（含 QuestDB/Timescale 服务）；rpc 渠道配置错误返回错误而非 panic；清理无理由跳过的测试 | 复审 F1/F6/F7 | 已合并 | refactor/w13-cifix；新增 `.github/workflows/test.yml`（quality + 真库 test）与复合动作 `setup-banbot`（CI 内改写 banexg 本地 replace），mcp-smoke 复用；rpc 四个渠道构造函数返回错误并带测试；删除无生产接缝的 `TestRealDBPlainPostgresBarFamilies`，`rita_round5_paused` 与 shared_borrow 的跳过改为返回/失败；biz/orders 与 runtime 的 `hub_settle_test.go:55` 跳过留给 W11-TSORDER |
| W13-ORDERS | biz/orders、runtime、execution/hub 的复杂度与 xc7 白名单清零“待清理”条目；集线器账户读取器 TTL 测试去时序依赖；删除 `PaperAdapter.SetMarketState` ctx-less 包装 | XC-6 / XC-7 | 已合并 | refactor/w13-orders；复杂度 6 项（`BridgeEntryReq`、`SimBroker.ExitOpenOrders/enterOrder/FillPendingOrdersPass/TryFillTriggers`、`eventCostsLocked`）全部按阶段拆分移除（无闭包新增，`FillPendingOrdersPass` 计划/排序/执行/超时四段，`TryFillTriggers` 以栈上 `triggerScan` 承载状态）；ctxbg：`SimBroker` 资金费查询、`ReadSharedAccountMetrics`、`HubAccountReader.fetch`、`replayBridge` 改用运行时 ctx，`SettleHost.ObserveBar/MarketStateSink.SetMarketState/PaperAdapter.SetMarketState` 带 ctx（包装删除），`ts_order_mgr.go` 的回放 `WithoutCancel` 写明精确原因；timenow：订单归档退避改用运行时时钟，`HubAccountReader` TTL 时钟取自运行时并可 `SetClock` 替换；`TestHubTSAccountMetricsCachedAndMatchFreshRead` 根因为 1 秒墙钟 TTL 在高负载下于 200 次读取内过期（缓存本身无竞态），三个读取器测试改用手动推进的时钟；A/B（biz/trader 基准、TSOrderMgr 回放）allocs 不增，BacktestBaseline/CoreSignalsReplay allocs 各约 -800，逐 bar 撮合微基准在噪声内 |
| W13-DEAD-ORM | orm 树死代码清理（deadcode 报告） | 复审 F3 | 已合并 | 删 `ormo/wallet_snapshot.go`（SQLite 表，无写入方）及 29 个 `deadcode -test` 不可达函数；`deadcode -test` orm 不可达 45→5（余 `NewDumpSink`、`registerDumpTypes`、3 个 bandoc 记载的 SDK 构造器）；9 个仅测试使用的函数移入 `*_test.go` |
| W13-DEAD-LIB | stats/colls/factor/opt/config/quant/pkg 等死代码清理 | 复审 F3 | 已合并 | 按 `deadcode -test` 删除 49 个不可达函数及孤立的 `barStat.html` 嵌入（约 620 行）；有 bandoc/kb 文档或 banstrats 引用的 SDK 面（`strat` 选项、`colls`/`textx`/`stats` 工具函数、`SubTFContext`、`RegisterBasketsParams` 等）保留 |
| W13-DEAD-APP | web/cli/entry/data/exg/goods/script 等死代码清理 | 复审 F3 | 已合并 | 删除 23 个真死函数（banio `Dec.Rest`、cli `App.Root`/`hasGroup`、data `pairIdentity`/`deliver`/`NewTradeFeeder`/`StartReferenceSync`、entry 市场场所辅助 3 个、`goods.marketsByLabel`、`Telegram.noEnterUntil`、`stratjs.SetNotifier`、web 12 个）与 49 个未被调用的测试辅助；5 个仅测试使用的函数移入 `_test.go`；保留 18 个 bandoc 已文档化的公开 API（`cli.Execute`、`entry.RunBackTest/RunTrade/RunTradeWith`、`web.RunDev/NewCommand`、`venue.PrecCost` 等）；删除 xc7 timenow 白名单 1 项 |
| W13-LEGACY | 清理 legacy/兼容包袱 | 复审 F2 | 已合并（用户决定保留 `bt_legacy_*` 与旧结果文件读取器，归入 W14-COMPAT 的“旧引擎等价”组） | 写接口角色校验无条件开启，删除 `api_server.enforce_legacy_write_roles`；`BtFeatureLevel` 更新日志迁入 `doc/project/01_foundation.md`（常量保留，bansite 读取）；`LegacyExchange/LegacySender` 实为进程内 TS 路径的写入围栏，更名 `FencedExchange/FencedSender`；`FactorLegacy*` 等更名为 `FactorTS*`；删除执行库未使用的迁移脚手架与 v1–v5 升级链（独立提交）。`bt_legacy_*` 四键按 bansite 需要暂保留 |
| W13-QDBFLAKE | `TestRealDBQuestFactorFundamentals` 高负载偶发失败：测试在首次构建之后才取指纹，其间其他写入方的行（QuestDB WAL 异步可见）变为可见却不被察觉，缓存命中断言误判；改为首次构建前取指纹（行只增不减，前后一致即证明无变化）。生产代码无缺陷（`SaveFinReports` 自带可见性等待），其余真实库测试均经生产写入路径，无同类问题 | 复审 F6 | 已合并 | 无生产改动，无需改 doc/project |

## 第 14 波（bansite 对接请求：P0 全部 + 可并行的 P1）

| 任务 | 内容 | 请求编号 | 状态 | 备注 |
|---|---|---|---|---|
| W14-COMPAT | 旧引擎等价开关归组（`bt_legacy_*`、`bt_bar_order_seed` 等）并文档化/测试；各 BtFeatureLevel 差异清单；旧结果文件（orders.gob/detail.json/engine_report.json）与旧配置快照读取兼容 + 夹具测试 | #11 #14 | 已合并 | `bt_compat: v0.9` 预设 + `bt_bar_order`；开关/级别差异清单与历史文件兼容清单见 01_foundation；v0.9.7 夹具；engine_report.json 属 bansite，banbot 不读写 |
| W14-CLI | `tool validate-config --json` 结构化问题列表 + `--skip-strategy-names`；`version --json`；JSON lines 进度与结构化致命错误 | #2 #3 #6 | 已合并 | 类型化 `config.Issue`（稳定规则码+字段路径，加载/schema/策略/市场层）；`validate-config --json` 问题列表与 `--skip-strategy-names`；`version --json`；`--progress-format json/--progress-fd`（复用 `StagedPrg` 触发器）；`--error-format json` 致命错误行与退出码表；bandoc 中英 `cli_json.md` + doc/project 01/08；各 JSON 形状有 golden 测试 |
| W14-DBSAFE | Storage 只读打开（`storage.ReadOnly()`，PG `default_transaction_read_only` + 应用层守卫，拒绝写/EnsureSchema/迁移，`orm.ErrReadOnly`）；迁移改为统一步骤列表（Describe/Apply，计划与执行共用）+ `tool db-migrate --plan/--apply --json`（含行数估计）；`database.migrate` 闸门（破坏性步骤须显式同意，`orm.ErrMigrationRequired`）；回滚指南与 `scripts/db_rollback_0_4.sh`（bandoc 两种语言 + doc/project/02） | #10 | 已合并 | refactor/w14-dbsafe | |
| W14-UPGRADE | `tool config-upgrade --json` 旧→新配置转换；官方策略源码迁移器 `tool migrate-strategy`（实现 strat_api_migration 机械改写表） | #7 #19 | 已合并（分支 refactor/w14-upgrade） | `config.UpgradeConfig`（yaml.Node 规则 + 未知键扫描 + validate-config 同款校验，golden 覆盖历史标签 doc/config.yml 与 bansite 语料）；`strat/migrate`（go/parser 文本编辑、幂等、`file:line` 跳过报告、迁移结果编译测试）；迁移表中英均为 `\| Old \| New \|` 两列，新增 `info:` 行类型，表解析测试保证每行有规则；bandoc 中英 upgrade_guide + cli_json |
| W14-REPORT | 信号消息多市场字段（仅追加）；回测 detail 按市场/资产/结算币分组与组合 per-policy/per-market 贡献；statarb 默认注册表与稳定 import 集合 | #1 #5 #9 | 已合并（分支 refactor/w14-report） | `SignalOrderMsg` 追加 sid/market/venue/asset/kind/scope/base/quote/multiplier/signal_version（版本 2，旧字段 JSON 不变，golden 固定）；detail.json 增 `schema_version`(1)、`marketGrps/assetGrps/settleGrps/policyGrps`（含 `profitShare`）与 pairGrps 行的 market/asset/settle，报告期聚合一次、未碰逐成交记账；statarb 注册表即 `runner.Default()`，文档/注释/kb 同步；SDK 稳定 import 集合入 bandoc 并由 `TestSDKImportSetSurface` 快照守卫 |
| W14-CATALOG | 只读目录/覆盖 CLI（symbols/markets/calendar/ranges --json，含搜索/游标）与轻量读模型包；sid 导出/校验工具；品种显示名评估 | #4 #13 #17 | 已合并（#17 当时仅设计，实现见 W15-NAMES） | `orm/readmodel`（无 RuntimeDeps，两个后端真库测试 + 黄金测试）；`tool symbols/markets/calendar/ranges/sid`；顺带修 QuestDB `ListSeriesRangeSummaries` 的 `OFFSET` 与直连会话的 bool 编码；#17 设计写入 doc/project/02 §15，阻塞于 banexg `Market.Names`（独立仓库），本波不落地；Storage 级只读打开待 W14-DBSAFE 合并后替换 `Connect` 内部 |

## 第 15 波（bansite 对接请求：后续项）

| 任务 | 内容 | 请求编号 | 状态 | 备注 |
|---|---|---|---|---|
| W15-DASH | Dashboard/统计载荷版本化与文档；单因子分析结构化输出；模拟盘能力矩阵 | #12 #18 #20 | 已合并 | 登录与 9 个账户/统计接口改类型化结构体并带 `schema_version`（常量 `web/live/common/schema.go`，golden 固定，`api.gen.ts` 重新生成，`UIVersion` 不变）；`tool factor-analysis --json`（`research.Analysis`，复用 `Accumulator`，`evaluation` 事件加 `StrategyID`）；能力矩阵核对出纸面不执行时段/涨跌停守卫、永续资金费为 0 等差异并改正 `06_execution.md`/`trading_rules.md` 的过期描述 |
| W15-NAMES | `readmodel.Connect` 改经 `storage.OpenStorage(..., ReadOnly())` 打开（删除重复的 URL/db_type/exec 模式/bool 编码/只读参数逻辑与 `storage.UseQuestBoolCodec`，`ConnectError` 稳定码与不含 URL 保持）；品种中英文显示名：banexg `Market.Names` + 14 个适配器填写，banbot 侧表 `instrument_name`（`catalog.NameSpec`，两个后端同一 TableSpec，`NameSchemaStep` 登记进 `schemas.RefSteps`）在市场同步时写入变化的名称，读模型/`tool symbols` 暴露 `names` 且 `--q` 匹配名称 | #4 #17 | 已合并 | 分支 refactor/w15-names（banexg 分支 refactor/w15-names，需先合并进 banexg bridge）；两个后端真库测试；未做 `import-names` 导入命令；schema_version 仍为 1（仅新增字段） |
| W15-CONFIG | 配置 `${VAR}` 显式契约（值级展开、`${VAR:-默认}`、`$${` 转义、`env_var_missing/invalid` 类型化错误）、用户级配置守卫 `secret_in_user_config`（`tool validate-config --user-level`）、快照脱敏扩展到通知渠道；`config-upgrade` 保留 `${VAR}` 原文且不把本机未定义变量当作问题；#15 三项限制的代码核对与文档 | #15 #16 | 已合并（分支 refactor/w15-config） | 两级配置（用户 YAML 的 markets/run_policy，worker 本地 config.local.yml 的 venues/accounts）、层顺序与守卫写入 bandoc 配置页（中英）、`cli_json.md`、doc/project/01；#15 答复见 bansite_requests_status 第 15 行 |
| W15-GOROUTINE | 后台 goroutine 统一启动器与 panic 策略：`internal/goroutine`（`Go`/`Detached`/`Capture`/`Sink`），约 115 处非测试 `go` 全部转换；`core.State.Fail/Fault`、`entry.bindRunFault`、回测 `goroutineFault` 把 panic 变成运行错误；archtest `TestGoroutineLauncher`（白名单 4 个文件，均写明原因） | 复审 F8 | 已合并（分支 refactor/w15-goroutine） | 实盘/模拟盘：panic 取消运行，有序停止后返回错误、进程非零退出；回测：返回 `ErrRunTime`；通知/web/CLI 辅助 goroutine 用 `Detached`（只记录堆栈，不停运行）；`BenchmarkGo` 1 alloc/op 与裸 `go func` 持平；逐 bar 扇出保持裸 `go` + `recoverFail`，热路径无新增分配 |

## 第 16 波（死代码清理与收尾）

| 任务 | 内容 | 请求编号 | 状态 | 备注 |
|---|---|---|---|---|
| W16-DEADSUB | 死代码清理：实盘 dump 子系统（`orm.DumpSink`/`NewDumpSink`、各层 `Dump` 字段与参数、`tool test-live-bars`、`dataio.TestKLineConsistency`、`exg/venue.PutOrderRes`）无任何产出方（execution 路径早已拒绝 `--out`）而整体删除，`rejectExecutionDump` 改名 `rejectLiveOut`；债券条款同步接入 `series ref-sync --bonds`（`RefSyncOptions.Bonds`，两个后端真库测试），无读取方的 `opt_greeks` 序列与 `SyncOptGreeks` 等删除（不建表、不做 DROP 迁移）；`KLineSeriesStore` 保留为公开 API（任意时序数据兼容的扩展列写入口），新增按指南流程的两后端用户流程测试；`deadcode -test` 余项中非 SDK、非文档化嵌入入口的未引用函数（calendar/colls/stats/textx/exg-venue/opt/orm 等约 45 个，含 `admitTimeSeriesEntry` 严格分支的 `adopt` 参数）与对应 bandoc/doc/project 条目 | 无 | 已合并（分支 refactor/w16-deadsub） | 保留：documented 嵌入入口（`entry.RunBackTest/RunTrade*`、`cli.Execute`/`App.AddGroup`、`web.RunDev/NewCommand`、`web/live.CreateAuthToken/RegisterGatewayLink`、`source.RegisterFuncDataSource`、`entry.NewBanexgLiveBinding`）与 `sdk_import_set.txt` 内符号。dump 路径无逐 bar 检查，无需 A/B |
| W16-PAPER | 纸面（dry_run、受管模拟盘）与回测共用市场规则守卫与成本模型 | — | 已合并 | (a) 纸面成交的时段/竞价/涨跌停/停牌守卫：策略侧结算宿主在 dry_run 经 `paperMarketSink` 把每根已收盘 bar 的市场状态送给模拟场（内嵌账户 `SharedAccountBorrow.SetMarketState`，独立 Hub 新路由 `settle-market`，状态变化才发送，远端失败不使 bar 失败），与回测同一个 `Instrument.GuardFill`；(b) dry_run 永续资金费：`funding_policy: venue-rate`（缺省）由 Hub 的 `paperFundingFeed` 每分钟读场所资金费率，生成与回测相同的 `EventFunding` 同时记入模拟场与账本，无资金费率能力回退为零并告警，`explicit-zero` 显式保留；(c) 期货涨跌停带 `ledger.BarBand`（行情列优先，否则 `pre_settle`/`pre_close`×(1±场所百分比)，回测与纸面共用）、规则键 `margin.maint_is_init`（国内期货维持＝初始）、模拟账户维持保证金不足时暂停开仓（不平仓，`LossStopStatus.Reason=maintenance_margin`）；美国期货无百分比与维持保证金数据，记为数据缺口；(d) A 股/港股 dry_run 的“须能下单”检查不放宽：Hub 报价流开在下单场所上，tushare 没有盘口；(e) 受管模拟盘不再要求 `type: linear`（仍须唯一市场，运行记录/日志身份/转实盘评审按单一市场命名）；golden 回测数字无变化，`bt_compat: v0.9` 不受影响（旧引擎只有加密，加密 profile 无百分比涨跌幅与 `maint_is_init`） |
| W16-TESTSPEED | 测试提速与去抖：`ExecutionTiming` 新增 `ReportJoinTimeout`/`OperationTimeout`（runtime 敌意 report 源测试 15s 等待缩为 2s，约 105s→约 15s）；venue report worker 周期 tick 测试改计数时钟（11s→0.3s）、rate-limit 窗口测试改手动时钟（3.3s→0.9s）；`biz/trader` fake venue 私有 report 改“锁后送达 + 停机前等已计划 report 全部送达 worker”（根因：Stop 取消时流内仍有已入队 hint → “private recovery hints remain unsettled”）；`factor/runner` 缓存命中断言改以变更源指纹为条件；文档 README“测试计时规则” | 无 | 已合并 | 分支 refactor/w16-testspeed；剩余慢项：entry QuestDB e2e 在多进程并发下被真库争用放大（单跑 15s、套件内 260s）、CPU 型属性测试（dnum、orm/series）、biz/trader 与 runtime 中的否定窗口 sleep |

## 第 17 波（文档重整）

| 任务 | 内容 | 状态 | 备注 |
|---|---|---|---|
| W17-DOCA | `doc/project` 的 README 与 01–11 章按当前代码重写 | 已合并 | e9d616f1 |
| W17-DOCB | `doc/` 顶层文档精简；`architecture.md` 改为最终概览；`arch_review/SUMMARY.md` 取代各领域评审文件；bansite 状态文档 | 已合并 | f13994e6 |
| W17-DOCC | bandoc 指南逐页对照代码；修复文档站构建（配置表占位符转义）；升级指南改题为 v0.9.x→v1.0 | 已合并 | 07bbc330 |
| W17-DOCD | bandoc API 参考、kb 与策略研究参考对齐当前导出 API | 已合并 | f53600ce |
| W17-DOCE | 代码旁 README 对齐当前目录；新增 `docker/README.md`；删除 `TS_MIGRATION.md` | 已合并 | bb58e613 |
| W17-DOCF | 根 README 按当前功能集重写；`DESIGN.md` token 修正；`AGENTS.md` 版本事实 | 已合并 | 946be80f |

## 第 18 波（迁移器覆盖与目录重组）

| 任务 | 内容 | 请求编号 | 状态 | 备注 |
|---|---|---|---|---|
| W18-MIGRATE | `tool migrate-strategy` 逐文件容错（解析失败的文件进报告 `failed` 并跳过，退出码 1）；迁移表新增第 4 步（`btime`→`calendar`、`biz.ProcessJobOrders`→`orders`、已拆散 `utils`、`StratMake`、`DataSub.ExSymbol`、`s.Symbol`→`s.Ins`、`Short: expr` 提升方向变量、`Dirt: d` 变量）与逐处报告的 `manual` 行（已移除全局量、`s.Entrys` 等）；77 个 bansite 真实旧策略语料回归：可编译 22→36（第二轮：`Orders().PendingEntries/PendingExits`）（`corpusCompileFloor`），其余为 `manual` 站点或夹具自身缺陷；`bt-opt` 无 `--out` 是 932ec935 之前就有的有意设计（输出目录由数据目录与参数哈希推导），已在 roll_btopt 写明替代做法 | 7、19 | 已合并 | 分支 refactor/w18-migrate；`len(s.Entrys/Exits)` 机械改写为新增的 `Orders().PendingEntries/PendingExits` |

## 第 19 波（bansite 探测 f4f66a1b）

| 任务 | 内容 | 状态 | 备注 |
|---|---|---|---|
| W19-SDKDOC | 迁移器：`entry.RunCmd`→`cli.RunCmd`（只导入 `entry` 的 `main.go` 也处理）、`SetData`/`InitBar` 改写为 `engine.Of(s).Eng().X`（原目标 `engine.Job` 上不存在）、`RebalanceBatchWeights`/`InverseVolWeights` 不再指向 `engine`；新增 `targets_test.go`（每个可写出的导入路径是存在的包、每个 `pkg.Symbol` 与 facet/引擎方法目标存在）；语料 36/77，`corpusCompileFloor` 29→36。调仓辅助（`RebalanceBatchWeights`/`InverseVolWeights`/`BatchRebalance*`/`BarPriority`）从 `strat/engine` 移到 `strat`（SDK 稳定面），`strat/engine` 仍是引擎内部包。稳定 import 集合扩到 `core`（超参分布）、`market/calendar`、`factor/research`（收窄名单）、日志 `banexg/log`+`zap`、类型用包 `orm/ormo/fin/catalog`、`banexg`、`errs`；新增守卫 `sdk_import_docs_test.go`（示例、kb 与 bandoc 策略文档的 import 都在集合内，bandoc 表与守卫一致）。 | 已合并 | `bandoc/*/api/factor.md` 的 `entry.RunCmd` 改为 `cli.RunCmd`；`probe` 报告中的 `banbot/calendar` 路径在迁移器里不存在（`calendarPath` 一直是 `market/calendar`），已用测试固定 |
| W19-OUTPUT | `--progress-format json` 只有首行；`--json` 命令 stdout 混入日志；`detail.json` 缺 `fxUnavailable`/`rejectCounts`；`db-migrate` 后品种 quote/settle 为空（probe f4f66a1b run/db） | 已合并（分支 refactor/w19-output） | (1) 短回测整段落在 `StagedPrg` 的 100ms 节流内，最后一阶段完成也被丢弃：末阶段完成总进度置 1 且必通知；`--separate` 逐策略回测补上进度映射；`entry/progress_json_e2e_test.go`。(2) banexg 默认日志写 stdout：`cmdkit.ReserveJSONStdout` 在进程入口把 `os.Stdout` 与全局日志改指 stderr，命令树仍写原 stdout；`cli/json_stdout_test.go` 遍历全部 `--json` 命令。(3) `fxUnavailable`/`rejectCounts`/各分组/行内 `fxUnavailable` 等始终输出（`[]`/`{}`），`todayStats`/`accountStatistics` 同；黄金与文档更新。(4) `db-migrate --apply` 末尾 `catalog.CompleteCarriedCurrencies` 按代码补 base/quote/settle（两后端，经 `SaveInstruments` 等待可见）；读模型新增 `facts_pending` 标明规则字段待首次同步 |
| W19-FLAKE | 全量并行下偶发失败的两个测试：`biz/trader` `TestRollBacktestAndLiveProduceTheSameEventsAndPositions`、`entry` `TestInstallScriptHostResolvesActivatedStrategy` | 已合并（分支 refactor/w19-flake） | (1) 12 路并发压测复现（约 3/36 次失败）。根因在测试：换月 bar 到达时，策略 Job 自己的订单视图（`job.Orders().On`，由 Hub 在成交投影后发布）可能还没有刚成交的入场单，`RollPositions` 找不到旧腿，不产生移仓记录，事件与持仓都缺；另外 `LiveRoll` 的 bar 内确认等待是 3s 墙钟，机器过载时被超出而变为待定。修复：测试等待 Job 视图含该腿，确认窗口由包级变量改为 `LiveRoll.ConfirmWait` 字段（零值=默认 3s，测试设为 1 分钟），结束用状态收敛轮询取代固定 300ms 睡眠。同一压测 0/48。(2) 未能用压测复现（0/120 单测、0/24 整包）。分析：`RegisterStrategyResolver`/`RegisterStrategy` 先 `Unregister` 再 `MustRegister`，两步之间并发的 `LookupFactory` 看到空档（`stratjs.Register` 在每次 `installScriptHost` 与 `runtime.Runtime` 启动时调用），并发注册还可能重名 panic。改为 `Registry.Set` 原子替换；`strat/resolver_replace_test.go` 确定性复现（旧实现 3/3 失败，新实现通过）。产品代码不在逐 bar/逐成交路径上，无需 benchmem。(3) 跟进：Job 视图滞后在产品里是单次决策（`RollPositions` 只在换月 bar 读一次，后续 bar 不重试，持仓会留在旧合约至到期保护；`TestLiveRollReadsCommittedOrdersNotALaggingJobView` 在修复前 30s 超时）。修复：`RollPositions` 先调用管理器的 `PublishFreshJobs`（`Poll(false)` 折叠日志已提交事实，再 `PublishJobs`），读到的是已确认成交；测试里不再等待视图 |
| W19-EQUIV | `bt_compat: v0.9` 与旧引擎（v0.9.7 重跑）逐单价格不等（探针 equiv 用例 `crypto_perp_15m_ma_cross`，54 单 entPrice 全部相差约 1.2e-4）。方法：以 bansite 的探针脚本（输出改到草稿目录）重跑旧/新两个二进制，逐单比对。根因：`bt_compat` 预设建立在错误前提上——它把 v0.9.7 当成“旧行为”，但 v0.9.7 的默认值已经包含 bar 内价格路径（`preMoveFactor 0.3`/`closeLegFactor 1.3`，`bt_legacy_intrabar` 是 v0.4.2 之前的更早路径）、hash 同 bar 顺序（v0.7.2）、新鲜权益（v0.7.3）、对称近似资金费（v0.7.5）、`bt_legacy_order_metrics` 默认关。预设却把这些旧键全部打开，所以 entPrice 逐单偏移（新引擎走了更早的价格路径，同一根 bar 的 15s 处价格 2331.76 对 2331.48）。修复：预设只保留 v0.9.7 真正不同于当前引擎、并经真实重跑验证的三项：`bt_legacy_exit_price`（v0.9.x 的出场价不取整到价格 tick）、`bt_legacy_open_equity`（权益曲线 = 余额 + 未平订单利润，重复扣除入场费，`stability`/回撤/夏普/日权益的输入）、`bt_legacy_stability`（`1e5` 对 `1e-5` 的归一化系数笔误）；`bt_legacy_intrabar`/`order_metrics`/`approx_funding`/`bt_bar_order: symbol`/`bt_fresh_equity: false` 退出预设，仅单独可用。另修一个默认路径缺陷：`ledger.Instrument.Quantity` 以 float 相乘（87×0.001=0.08700000000000001，使 `entCost` 的 4 位输出在舍入平局上与旧引擎相差 1e-4），改为十进制相乘再转 float64（`core_signals` 订单文本哈希随之更新，仅腿数量与资金费末位变化）。回归：`biz/trader/bt_compat_equiv_test.go` + 夹具 `testdata/v0.9.7_equiv`（v0.9.7 重跑的 ETH 永续 27 笔订单与行情），变异检查（预设含 intrabar、出场取整、浮点数量）均被捕获；`pkg/stats` 夹具 `v0.9.7_stability.json`；`opt/legacy_open_equity_test.go`；`exactOpts` 使精确回放夹具可参数化。`bt_baseline` 的 golden（含 `StopBars: 8` 的纯 Stop 突破策略）因问题 9 的修复重新生成：纯 Stop 入场现在按 `StopBars` 过期，订单数增加，`CoreSignalsReplay` 的分配随之按订单数增加（每单分配不变）。**问题 9**：纯 Stop 入场单（只有触发价、无限价）的 `StopBars`：回测的 `SimBroker.applyEntryLimitInfo` 在 `Limit<=0` 时直接返回，从不登记 `OdInfoStopAfter`，`expireStaleLimitEntries` 也只处理限价单，故 `StopBars` 无效（Hub 路径的 `create.StopBars` 与限价无关，本来有效）；已修：纯 Stop 入场在显式 `StopBars>0` 时按 stop-after 到期撤单（`ent_exp`），`stop_enter_bars` 默认仍只用于限价入场；回归 `TestBacktestPureStopEntryHonorsStopBars`；bandoc `api/strat.md`（中英）与 kb 同步 | 已合并 | 探针对照（compat，54 单）：逐单超容差 496 → 0；汇总指标超容差 12 项 → 2 项（`maxFundOccup`/`maxOccupForPair`，可用资金口径不同，约 1%，无开关）；权益曲线最大偏差 2.16 → 2.8e-8。默认变体（不设预设）仅出场价取整等已知差异 |

## 第 20 波（bansite 复测 38be625f）

| 任务 | 内容 | 状态 | 备注 |
|---|---|---|---|
| W20-MISC | bansite 反馈 8/9/10。(8) banexg（分支 `refactor/w20-misc`）：`CodeOrderNotFound` 全适配器统一（grvt、longbridge、okx 的空结果/404 改归 `CodeOrderNotFound`，新增 `banexg.OrderNotFoundErr`）；`Market.Active` 在 `finishMarket` 统一由 `Status` 推出（`suspended`⇒非 Active），grvt 只平改为 `close_only`+Active，zerodha 过期衍生品置非 Active，37 个适配器各有 `TestMarketsActiveStatus`；新增可选能力 `ClientOrderTraitsCapability`（重复 clientOrderId 语义 + 可否按 clientId 查询），35 个交易场所各自声明（未证实的为 unknown），文档表由 `bex.TestClientOrderTraitsDoc` 校验，`docs/error_codes.md` 写明 `CodeExecutionUnknown` 的处理（先落库、禁止盲目重发、按 clientId 对账、单写者）；banbot 侧 `execution/venue`（`FencedExchange`、`BanexgAdapter.Submit/Query`、`OwnerExecutor.Recover`）已符合，无需改动。(9) `engine-types` 2→0 是因为 `RebalanceBatchWeights`/`InverseVolWeights` 已迁到 `strat`（改为 manual 站点，键为 sid），非死规则；新增 `TestEveryRuleFires`，迁移器新增 `Infos: m`、`OnPairInfos: nil`/`WsSubs: nil`、字符串 WsSubs 种类、省略类型的 DataSub 元素、`core.LiveMode`→`s.IsLive()`，语料可编译 36→38。(10) `internal/sdkset` 成为稳定 import 集合的唯一定义（archtest 守卫共用），`tool sdk-imports --json`（golden + `TestSDKExportMatchesGuard`）。 | 已合并（分支 refactor/w20-misc；banexg 分支 refactor/w20-misc 需先合并） | 见 bansite 反馈 `bansite_msg3` 第 8–10 项 |
| W20-READMODEL | 读模型扩展：K 线/未完成 K 线/复权/覆盖缺口（两个后端，`tool bars`）、`ListInstrumentsByIDs` 等键查询、迁移版本访问器、scope/`venues` 规则、市场规则只读视图（profile 描述/时区/时段、日历 schedule/breaks）、`card.json` 版本化。**续（能力声明）**：每个市场的只读能力声明：规则 profile 的 `capabilities` 块（复权因子/连续合约/期权链/基本面 + 证据测试名，验证状态 `verified`/`rules_verified`/`declared` 由证据推出，不另写第二张表）；`readmodel.ListProfiles`、`ProfileView.Capabilities`、`tool capabilities --json`；基本面/指数成分/汇率覆盖（`FinCoverage`、`FinInstrumentCoverage`、`MembershipCoverage`、`FXCoverage`，数据库内聚合，两个后端）；测试守卫：每个 profile 必须声明、证据必须是仓库内真实测试、bandoc 两种语言的能力表与声明逐行相等；orm 文档长行拆分 | 已合并（分支 refactor/w20-readmodel） | `readmodel.ReadBars/UnfinishedBar/BarCoverage/AdjustFactors/SchemaStatus`；`series.ReadRequest.ExactWindow` 与 `Store.ReadUnfinished`；`catalog.InstrumentFilter`（SQL 下推）；`Resolver.Profile`；`opt/report` `schema_version`。细节与测试见 `doc/project/02_data_storage.md` §15、`09_calendar.md`、`10_rule.md`。未做：缺口回填（写操作，仍由 worker 的 `kline down`/`repair-ranges` 负责）；连续合约序列的复权读取；续（能力声明）：`market/rule` `Capabilities`/`Evidence`/`Maturity`；`orm/refdata.MembershipCoverages`；`orm/readmodel/refcoverage.go`；`cli/tool/capabilities.go`。声明表示引擎有对应路径，实际数据看 `--coverage`；声明值来自各 profile 与既有测试，无场所分支 |
| W20-CONFIGSEC | bansite 反馈 1/5/6：配置 `${VAR}` 展开的安全策略、`UpgradeConfig` 报告不稳定、CLI 三项（探针 38be625f） | 已合并（分支 refactor/w20-configsec） | (1) 展开策略：`config.EnvPolicy`（零值禁用；`EnvDisabled/EnvExpandAll/EnvAllow/EnvLookup`）成为 `ParseRaw/ParseSpec/ParseSpecFiles/ParseStored/UpgradeConfig` 的必填末参与 `LoadOptions.Env`；禁用时每个引用是类型化 `env_expand_disabled`（字段仍由生效层提供时致命，已存快照降为警告），不是留成字面量——静默的字面 `${X}` 会让宿主以为展开过。命令行 `cmdkit.Common` 默认全部展开，`--no-env-expand`（所有命令与 `validate-config`）改禁用；Web 服务自己的 `--config` 展开，请求提交的配置（`Core.RequestEnv`：预检、数据草稿、优化请求）默认禁用，`web --env-expand` 才放开，已存快照读取用零值。二次展开洞：`EffectiveYAML`/`MarshalYAML`/托管部署配置里的字面 `${`（来自 `$${` 转义）写出后会在子进程（`banbot backtest`，默认全部展开）被重新展开而读到服务环境，现写出时转义为 `$${`。回显：`envScrub` 记住展开值与叶子路径，`parseRawLayers`/`Raw.Spec`/`Config.NormalizeRuntime|NormalizeMarkets|NormalizeRunPolicies|CheckTimeSeriesOnly`/`Spec.SecretValues()` 返回的消息一律遮蔽（探针前真实泄露：`env must be one of …, got "<值>"`、`unknown venue/profile "<值>"`）；回归测试 `TestEnvValueNeverEchoedByMessages` 对 40 余种失败形状（枚举/类型/范围/时间/市场/策略/凭据/webhook）在 ParseSpec、ParseStored、允许名单、NormalizeRuntime、ForRuntime、UpgradeConfig 与 JSON 输出中断言密值不出现（关掉遮蔽即失败）；既有快照脱敏测试不变。(2) 复现：同一输入 40 次出现 4 个不同场所；根因 `normalizeMarketLayer`/`sanitizeStoredLayer`/`validateAdvanced`/`parseRawLayers` 遍历 map 取第一个错误，已按键排序，`TestUpgradeConfigIsDeterministic` 50 次比较输出与报告字节。(3a) 复现：`--error-format json tool …` 因 `isImplicitWebInvocation` 把任何开头 `--` 当隐式 web 而报未知参数；`stripRootFlags` 先剥开头的根 flag，两种位置都可用（`--progress-format` 是命令局部参数，文档本来写在命令之后，不改）。(3b) 复现：`auto_create` 关闭时空库回测报 `db_schema: relation "instrument" does not exist`；`auto_create` 开启时空库自动建表，所以只改关闭路径：`EnsureSchema` 在库里既无 `schema_migrations` 也无 `instrument` 时返回 `ErrMigrationRequired`（`db_migration_required`，只读检查，两后端共用 `tableProbe`；Timescale 真库私有空库测试、QuestDB 真库正向测试、探针失败/空库单测）。(3c) `time_start` 是 `applyUnifiedArguments` 对时序策略的要求（回测/`trade`/`hub` 共用），不是 validate-config 特有；新增 `tool validate-config --for backtest|config` 与 `LoadOptions.TimeRangeOptional`，`config` 只跑配置规则、不要求时间范围、不跑回测预检。 |
| W20-TRUST | bansite 安全反馈（msg4）第 1/2/3/4/6 项（第 5 项归 W20-CONFIGSEC）。三条主张均已复现：`strat.Kernel(job, struct{}{})` 可编译（空结构体令牌）、`RuntimeConfigFor` 返回完整 `*config.Config`、`factor/runner` 的 `Run/RunMany/WriteRunArtifact` 读写任意路径。(1) `strathooks.Token` 改为带不可导出字段的结构体 + `Mint()`，`Kernel`、`UnregisterStrategy`、`RegisterStrategyResolver` 对零值 panic（泛型推断可在包外得到零值，故必须运行时校验）；引擎侧经 `engine.UnregisterStrategy/RegisterStrategyResolver`；`Eng()` 全部内联为常量，无额外分配。(2) `RuntimeConfigFor` 改为不导出（策略文档只用 `GetStakeAmount`/`Wallet()`/`Params`，语料与示例零使用），引擎经 `JobEngine.RuntimeConfig()`。(3) 新增 `internal/fsroot`（解析符号链接、拒绝 `..` 与根外绝对路径，类型在 internal，策略无法构造非零根）；`runner.InputConfig.Files`，`Run`/`RunMany` 对带路径无根的配置报错，`WriteRunArtifact(files, path, a)`；`entry` 以数据目录 + 配置文件所在目录为根（无数据目录时命令行 `Unconfined`）。`factor/runner` 由整包改为按符号限定（去掉 `NewLive`、纸面/账户 sink、`NewOrmFin/NewStorageFin`、`LoadStorageMembership`）。(4) `internal/archtest/sdk_reach_test.go`：go/types 可达性守卫 + 函数体直接使用被禁包守卫 + 夹具验证遍历器；`orm`/`ormo`/`fin`/`catalog` 由“仅类型”改为按符号限定（`Catalog`、`Store`、`Queries`、`OrderState` 等不在其中，`ModeTypes` 取消，导出 `schema_version` 不变），`sdk-imports` golden 重新生成；允许表 1 项。(6) 机器可读清单已含上述变化。bandoc `strat_custom#sdk_trust`（zh/en）写明边界不是沙箱及宿主必须做的检查。A/B（负载很高）：CoreSignalsReplay 中位数 258.6→218.7ms（噪声），BacktestBaseline 232.9→229.9ms，allocs/op 1038550→1038551、1038584→1038586（不升），FacetOrdersCount 15.96→16.54ns 0 alloc，`TestFacetsDoNotAllocate` 通过。**第二轮**：第一轮余项。(1) `banexg`/`errs`/`log`/`zap` 由整模块改为按符号限定（`sdkset.ExternalSymbols`，快照以完整导入路径为键）：只放行行情/订单词汇的数据类型、常量族、`NewOrderBook`/`NewQuoteBook`、`errs.Error` 与 `Code*`、日志函数与 `zap` 字段构造函数；交易所句柄与构造函数（`Venue`/`Exchange`/`bex.New`/`exchanges/*`）、网络与 I/O、可变包级映射（`DefReqHeaders`、`errs.PrintErr`）和 `log.Setup/ReplaceGlobals/SetLevel/OutCapture` 不在其中。守卫新增禁止项（`net`、`net/http`、`os/exec`、`plugin`、`syscall`、`banexg/bex`、`exchanges/...`、`onchain/...`），`banexg` 所列类型的字段与方法被遍历，结果 0 项；`TestReachGuardRejectsExchangeSymbolsOfBanexg` 证明加入 `Venue`/`Exchange`/`NewHttpClient` 会失败。(2) `internal/fsroot` 改用 `os.Root`（多个根，`With` 语义保留），文件操作不再 resolve-then-open；新增换链接测试（检查后把目录换成指向根外的符号链接，`Open`/`Create`/`MkdirAll`/`ReadFile` 全部失败）；配置里携带无方法的 `fsroot.Grant`，因为守卫发现 `Chunk.Open`/`Root.Open` 经 `runner.InputConfig` 可达 `*os.File`（已修）。(3) `strat` 的引擎侧导出（`Kernel`/`JobEngine`、`UnregisterStrategy`、`RegisterStrategyResolver`/`StrategyResolver`、`NewJob`、`NewPlanJob`、`NewDataHub`、`InvokeFactory`、`LookupFactory`、`PrepareStratPolicy`、`CloneTradeStrat`、`SnapshotStrategyFactories`、`CheckCustomExits`、`Check/GetJobInOutNum`、`Collect*Subs`）列入 `sdkset.EngineOnly`，`strat` 改以 `symbols` 导出；`RegisterStrategy` 对已存在的名字 panic（不覆盖内置与他人定义），替换只能用令牌门控的 `ReplaceStrategy`（`engine.ReplaceStrategy`）。(4) 零值令牌 panic 与作者 panic 走同一条隔离路径（工厂内：策略参数错误；运行中：goroutine 故障上报），有测试。(5) bandoc `sdk_trust` 两种语言列出宿主必须禁止的导入与指令，并写明白名单是规则、清单只是示例 | 已合并（分支 refactor/w20-trust） | 见 bansite 反馈 `bansite_msg4`；配置文本遮蔽函数 `config.RedactConfigText`（第 6 项）；第二轮：见 bansite 反馈 msg4 后续 |
| W20-FLAKE2 | 全量套件偶发失败的三项测试。(1) `TestLiveFakeVenueOrderRateGuardHaltsTheAccount`：确定性复现并修复产品缺陷：对账周期（`RefreshWorkingOrders`/订单事件 `Recover` 置未就绪 → 资金费拉取 → `Reconcile` 恢复就绪）跨多个临界段，周期内到达的新入场被以 `account not reconciled; new entry refused` 拒绝（退出为硬错误），入场被丢弃（这是否就是观察到的偶发失败未能在测试里直接复现，只证明了缺陷本身）；现周期登记 `beginReconcileCycle`，`ApplyPendingCommand`/`ApplyTimeSeriesExit` 等周期结束再裁决（`execution/account/reconcile_cycle.go`），回归测试 `TestReportWorkerCycleDoesNotRefuseAnEntryArrivingInsideIt`（旧代码确定性失败，消息即上述拒绝）。另一个独立的测试缺陷：守卫按挂钟计 1 分钟窗口，极端饥饿（24 份并发二进制，单测耗时 78–178 s）时窗口滑过，出现 `halted at 0`/`sent 3 orders`；测试窗口改为 1 小时（窗口是输入而非等待时间）。(2) `TestRuntimeDefaultLogPaths`、(3) `TestDevWebStartupRecovery`：16 份并发 ×shuffle、`-race`、`-cpu 1,3`、24 份 ×6 次均 0 失败，未复现，未改动。**续（报价过期冻结账户）**：协调员给出的完整日志显示限速守卫测试的另一条失败路径：私有报告 worker 以 `rebalance quote not visible/valid` 冻结账户，之后入场被 `account_not_ready` 拒绝，守卫永远不触发（单测 1.03 s，非饥饿）。根因：自主节拍对同一报价读多次（`gatherQuotes` → `accountRisk` 的标记读取，后者还把 `DecisionMS` 抬到市场时钟 → `planInstrument`），时钟在读取之间前进（测试里模拟时钟每根 K 线跳变；实盘中节拍慢于报价 TTL 即同样），收集时有效的报价到规划时已过期，返回的是未类型化错误，worker 的 `TransientAccountReadError` 不认，于是 `freeze.fail`。全部报价都过期时 `advancePendingDefinitions` 直接 `errors.Join(失败)`，同样冻结。产品缺陷：单个过期/晚到的报价不应冻结账户。修复：四处报价有效性拒绝统一为 `ledger.QuoteExpiredError`，`TransientAccountReadError` 视为瞬时（跳过节拍、下一节拍读新报价）；没有睡眠、重试或加大超时。回归测试 `TestReportWorkerQuoteExpiringInsideATickDoesNotFreeze`（旧代码确定性冻结，新代码通过） | 已合并（(1) 已修复；(2)(3) 未复现，未改动）；续（报价过期冻结账户）：已合并（分支 refactor/w20-flake2） | 分支 refactor/w20-flake2；续（报价过期冻结账户）：前一行的周期等待与窗口修复不变 |
| W20-FENCE | 全量套件偶发 `TestEntryProductionConstructorFencesPhysicalSender/live`：`shared sender bypassed actual entry lease`（0.01 s，单跑通过）。根因（日志中同一失败附带 `close .../leases/<id>.lock: bad file descriptor`）：`entry.progressWriter` 与 `cmdkit.ProgressFlag.Validate` 用 `os.NewFile(fd)` 包装继承的 `--progress-fd` 号码，这个 `*os.File` 不可达后其 finalizer 关闭该号码；进程内若号码早已归还并被租约锁文件复用（同包 `TestBacktestProgressJSONLines` 把自己的文件号传给 `ProgressFD`，之后 GC 恰好落入后续测试），关闭会丢掉内核 flock，第二个持有者即可取得同一物理账户租约，随后释放时报 `bad file descriptor`。产品同样可达：长驻进程（web/工作区）里每次带进度 fd 的回测都会泄漏一个 finalizer 持有他人描述符的文件，围栏（单写者）可被绕过。修复：`cliui.DupProgressFD` 复制描述符（私有副本，finalizer 只关副本），两处调用点改用；测试 `TestProgressWriterDoesNotOwnInheritedDescriptor`、`TestProgressWriterCollectionKeepsLeaseFence`（旧代码 40/40 失败，新代码 0/40）。原失败为小概率时序（GC 必须落在租约持有期内），自然复现 0/30（GOGC=1），故用确定性构造（关闭 → 复用号码 → 回收）证明机制 | 已合并（分支 refactor/w20-fence） | 无每单/每笔路径改动，无需基准 |

## 第 21 波（bansite 第 5 封反馈）

| 任务 | 内容 | 状态 | 备注 |
|---|---|---|---|
| W21-LIVE | 乙组 21–25。(21) `tool check-account --json [--account]`：复用 `preflight.CheckAccount`，只读（无租约、无库、不下单），`schema_version` 1、golden（假场所）、错误按配置秘密与连接串脱敏，失败账户退出码 2（同 `validate-config` 在 JSON 查询表中的用法）。(23) `validate-config --for live`：不要求时间范围、不联网，运行计划/策略名/凭据字段/`api_server`/通知渠道静态校验（`entry.InspectLiveRunSpec`），联网项由 `check-account` 覆盖。(24) 开仓闸门：owner 执行的合并闸门（`operator`/`loss_stop`/`maintenance_margin`/`order_rate_halt`），新入场类型化拒绝 `entries_closed`，计划收敛为只减仓，操作员关闭先落盘；`GET/POST /api/bot/open_gate`（角色 operate/trade/admin，审计）、`exec_status.entry_gate`、配置键 `entry_gate.allow_open`、Hub 路由。(25) 订单 `enter_intent`/`exit_intent`（`is_exit`/`reduce_only`/`position_side`）与 `SignalOrderMsg`（`signal_version` 3），读取时由已存腿角色推出；**第二轮**（`f733a532`）：闸门状态由 owner 内存持有（操作员关闭仍先落盘，启动时加载一次），被钳制的目标以 `entries_closed` 报告，`check-account` 的 `--env` 缺省跟随配置，腿意图去掉 `reduce_only`。(22) `tool venues --json`（banexg `refactor/w21-live` 提交 `694db74` 增补描述字段与验证表；bandoc 场所目录表与代码一致性测试）。 | 已合并（分支 refactor/w21-live；依赖 banexg `refactor/w21-live`，须先合入 banexg bridge） | 未做基准：未触碰逐单/逐 bar 热路径（25 为读时计算，24 在命令受理与计划准备处各读一次检查点）。 |
| W21-CFG | 丙24/25/27 与待确认 17/20。(24) `config.RedactConfigText` 块遮蔽：旧 `redactSubtree` 用 `c == n.Content[0]` 判断“键”，只保留第一个键，后续键名被遮成 `<redacted>`（语料 9 个文件复现）；改为只遮标量值、保留所有键，跟随别名/合并键，遮蔽注释里的 `key: secret`；非 YAML 或无法解析时走按缩进嵌套的逐行遮蔽（失败即关闭，不回显原文）。属性测试 `config/redact_text_prop_test.go`：语料（升级/golden/示例配置）与植入密值、键路径多重集合相等、密值不出现、`${VAR}` 保留、幂等，另有别名、块标量、flow、多文档、CRLF 等对抗形状。(25) 复核：每个 `env_*` 问题已带 `Field` 与路径前缀消息，缺失/禁用名变量、`env_var_invalid` 不回显引用文本，从不带值；`ParseStored` 宽松模式把 env 问题降为警告（`path: message`，引用展开为空串）。新增策略 `EnvKeepLiteral`：占位符原样保留、不视为明文凭据，规格 `ForRuntime()` 以 `env_literal_not_runnable` 拒绝，`EffectiveYAML` 不转义 `${`。(27) 稳定 import 集合：`gonum` 的 `floats`、`floats/scalar`、`mat`、`mathext`、`optimize`、`stat`、`stat/distuv` 按整模块加入（守卫两半均 0 项，`TestSDKExternalModulesAreClean` 要求遍历进入 `mat/optimize/distuv` 类型；`mat` 的 `unsafe` 仅内部使用，`optimize.NewPrinter` 只写 stdout）；`factor/research.PortfolioDefinition` 与收窄后的 `factor/portfolio` 构建器契约（`PortfolioMode/Full/Patch/FrozenBudget/PortfolioSpec/Diagnostic/TargetPortfolio/NewTargetPortfolio`）加入，守卫 0 项；组合策略工厂路径（`PortfolioPolicy/PortfolioContext/PortfolioPolicyConfig`）仍不可命名。快照、`sdk-imports` golden、bandoc 表重生成（表==守卫测试通过）。(17) `tool instrument-names import --file FILE\|- [--format auto\|csv\|json] [--dry-run]`：按 `(scope, symbol)` 或 `sid` 写 `source=user` 名称，全有或全无，问题码 `unknown_instrument/ambiguous_symbol/invalid_record/conflicting_records`，输出 `schema_version` 1 且不回显名称，两后端真库测试。(20) 纸面 A 股：`TestPaperAShareEndToEndGuards`（`execution/venue`，模拟场所 + 规则 profile，SQLite/内存账本）逐 bar 经 `SettleHost.ObserveBar` 驱动竞价、午休、停牌、涨停锁、跌停锁、整手、T+1、交易日滚动、佣金/印花税/过户费到账本；`evidence.paper`（`rule.Evidence`、`readmodel.Evidence`、profile YAML、能力表）新增并登记在 `cn_stock.yml`，不改 `maturity`。仍未核实：真实券商（tiger）下单 A 股/港股、真实 tushare 行情驱动的纸面 | 已合并（分支 refactor/w21-cfg） | 未做基准：未触碰逐单/逐 bar 热路径。 |
| W21-BT | 甲21/22/23、丙26/28。均已复现。(甲21) 非加密无 `market_snapshot` 的离线（`--net-off`）回测以 `[NetDisable] net disabled for Tushare` 失败：`LoadMarkets` 只认场所市场表。现在回测/数据模式、无快照、离线且场所自己取不到市场表时，市场表由存储的品种主表合成（`orm/catalog/master_markets.go`，规则仍按 `RuleSetAt` 取时点版本；`Factless()` 行不入表，`SyncMarkets` 返回类型化 `ErrFactsMissing`（-117）列出每个品种缺的事实）；联网回测与首次空库不变；新命令 `tool market-snapshot --venue --type [--out]` 经 `readmodel.Reader.MarketSnapshot` 复用快照格式写文件并给出 sha256；主路径 = 主表，快照 = 显式固定输入。`TestE2EMasterWithoutSnapshot` 在两个后端对比快照/主表/导出快照三种来源的回测，输出逐位一致。(甲22) 固定品种池被评分清空只有 WARN：现 WARN 带阈值与各周期评分，`detail.json` 新增 `tfScoreMisses`，回测全部被剔除时 `ErrBadConfig` 逐个列出评分；默认改为：固定池（`Config.FixedPool`）且只有一个候选周期（`TradeStrat.SoleTimeFrame`）时，有评分但低于 `min_tf_score` 的品种仍建 Job（评分无周期可选）；`bt_legacy_tf_score`/`bt_compat: v0.9` 保持 v0.9.7 的剔除（旧引擎同阈值 0.75、`min_tf_score` 为新引擎后加）。结果变化范围：仅“固定池 + 单周期 + 有品种低于阈值”的回测，原先无 Job、现在交易。(甲23) `Instrument.CalendarUnresolved()`；`Calendars.Ensure` 对空 id 的非加密品种按品种 WARN 一次；`detail.json` 新增 `annualDaysSource`（calendar/calendar_unresolved/calendar_uncovered/no_orders/no_bars，永远输出，`schema_version` 仍为 1，golden 已更新）；不做通用硬失败：命名但未覆盖的日历本就由 `Ensure` 报错，空 id 只来自 Factless/迁移行，已被离线主表模式的 `ErrFactsMissing` 拒绝。(丙26) (d) `MarketFilter`/`NewMarketFilter` 已公开，补 `Venues()` 与 `Reader.InMarket`；(c) 新增 `InstrumentQuery.Venues`；(a) 新增 `ReadCloses`（闭区间/可选半开、含未对齐行、`DataSeries` 行）；(b) 新增 `BarStats`（库内对齐/未对齐计数、首末、缺口；两后端真库测试）。(丙28) `--exchange`=`--scope`=品种 scope（上市 MIC，加密/场外为场所 id，不是数据场所）；新增 `--venue`（scope 等于场所或有别名）。bandoc 中英同步。 | 已合并（分支 refactor/w21-bt） | 未触碰逐 bar 路径（`admitPair` 只在任务加载时执行），无需 `-benchmem`；`TestBtCompatV09ReproducesV097Orders` 与 bt_baseline 通过 |

## 第 22 波（bansite 第 7 封反馈）

| 任务 | 内容 | 状态 | 备注 |
|---|---|---|---|
| W22-PORT | 组合与汇率 / 账户与实盘 / 工作流与回测中站点要的引擎能力。(P1) 汇率只读：`orm/readmodel/fx.go`（`ReadFXRates` 原始行按 `time_ms` 游标分页、`ReadFXQuotes` 按引擎口径在时刻 T 取汇率，两后端、`storage.ReadOnly()`），`tool fx-rates [--engine]`（`schema_version` 1，payload golden），复用 `refdata.FXRates`（新增 `Explain` 路径追踪与 `FixedRate`，`ledger.go`/`deps_accounts.go` 的重复固定汇率片段改用它）；`InstrumentFilter.Symbols`；汇率口径写入 `multi_market.md`（zh/en）与 `02_data_storage.md`。(P2) 核实：引擎各处年化本就用同一 `annualDays`（"固定 365"不成立）；补 `detail.json` `dailyReturns`（观测日收益，恒输出）与 `metrics.MeasuresByReturns(returns, annualDays)`，242 日夹具测试；`bt_compat: v0.9` 等价测试仍通过；未改的残留：`ReplayParams.AnnualDays` 0→365 与 web/ui `return-stats.ts` 的 √365（无法在此重打包前端，已在 08 文档登记）。(A2) 多个 `quote` 且无显式 `base_currency`、或 `type: inverse` 无显式基础币，改为类型化 `config.Issue` `base_currency_ambiguous`；文档写明 inverse 的 `base_currency` 语义；`upgrade` 迁移 `stake_currency` 时本就显式写出，无需 `config-upgrade` 规则。(A1) 核实：`entry/engine_mixed_live.go` 在 `len(Accounts)!=1` 时不启动 api_server，且 `config.Clone` 丢弃 `APIServer`；`web/live` 的 `apiHandlers` 绑定单个 `RuntimeDeps`，多账户需前置分发器或每账户一套处理器并共享鉴权/WS hub/审批/网关链路，约 5–8 人日，未做，仅报告设计。(W1) 拒单键单一来源 `market/rule/reject_codes.go`（`rule.RejectCodes()`，`strat.Reject*`、`ledger.Reject*`、换月码全部为其别名），reports.md 拒单表补齐并由 `TestReportsDocListsEveryRejectCode` 对照代码，写入 `detail.json` 版本 1 契约。(P4) `detail.json` `feeBreakdown`：`commission/tax/transfer/exchange/other/unitemised` 六项之和等于 `totFee`，另有逐交易日 `daily[]`（引擎已有 `FeeItems`，仅累加，不新增计算）。(P3) 未做：分策略/分市场日权益需逐组按行情重估（`calcCumCurveFX` 每组读 K 线）且各组网格不对齐，成本与体积不受限，报告设计。(A3) 已有 `get_risk_summary` / `GET /api/bot/risk_summary`，不新增。W2–W5 仅评估。 | 已合并 | 验证见分支 `refactor/w22-port` |
| W22-FACTOR | 因子研究 F1–F5、F9、F10（F6/F7/F8 按要求不做）。(F5) 多周期 `factor-analysis`：runner 每个（决策，标签周期）成熟后各写一条 evaluation，同一 DecisionTime 有多份报告，旧 `BuildStrategyAnalysis` 报 “two evaluation reports at decision time”；现按决策时间分组，每个周期只剔除未成熟截面并计数（`matured_sections`/`unmatured_sections`），逐周期输出 IC（`horizon_ms`）以画衰减曲线。(F4) `--json` 增加多空序列与 `mean_long_short`/`long_short_ir`、组合 `portfolio[]`（gross/net 收益、单边换手、成本）与 `correlations` 因子相关矩阵，`schema_version` 仍为 1（只增字段）。(F3) `orm/readmodel` 新增 `FinRows`/`Constituents`/`YieldCurve`（TimescaleDB 与 QuestDB 均在库内分页、游标 `v1.`、发布时间即知识时间，`as_of` 时点正确）与 `tool fin-rows/constituents/yield-curve`（版本化 JSON）；FX 读取归 W22-PORT。(F10) `in_index`/`has_flag`/`member` 的组参数在编译期校验（裸代码或同类规范 id，其他前缀/空/含冒号报错），回放与实盘在成分库不存在该组时报错（`checkSideInputs` 按源缓存，未新增 `factor/core` 导出符号）。(F9) 根因：`goods.selectExplicit` 对显式 pairs 仍做成交额排名与最低成本过滤，权重回放（`AllowRetiredPairs`）下清空池；现该场景无过滤器时直接冻结显式 pairs，无需 strict 开关。(F1) `expr.Diagnose` 与 `validate/explain` 的定位诊断 `{severity,code,path,line,column,message}`（语法、元数、未知函数/绑定/因子/参数/字段，未知字段为 warning 且对照内置列清单），`cmdkit.QueryError.Details`；无 PIT 警告（编译器无此信息）。(F2) 廉价部分：`tool expr-catalog`（函数调用形状来自算子声明、各表族 K 线字段含类型与聚合、标准基本面字段的单位/符号/说明来自 `orm/fin/fin_fields.go`，bandoc 表与代码由测试对齐）；`extra` 长尾字段无元数据，未编造 | 已合并（分支 refactor/w22-factor） | 未触碰逐 bar 路径（评估/分析按决策执行，成分组检查按源一次），无需 `-benchmem`；SDK 导出守卫保持绿色 |
| W22-FLAKE3 | `TestLiveRollLimitLockDefersWithoutSending` 在满载整套测试中偶发失败（16 进程并行 `-count=4 -cpu 1,2,4`：1/16 进程失败，现象 `ag2404=0 ag2405=0`）。根因在用例而非产品：展平旧腿后，新合约入场命令在 bar 内冻结进日志，但由账户发送器异步送到场所（`FlushSends` 只在平仓确认等待里调用），用例在 bar 返回后立即读场所持仓，发送器被饿死时新腿尚未发出；另一处用 `time.Sleep(200ms)` 证明“没有发送”，只证明了“尚未到达”。产品侧已核对：锁板时 `LiveRoll.Try` 在 `PreCheck` 处返回延期、先于任何 `ExitOrder`，不发送；延期计数与事件在 bar 内同步产生。修复：用例改为 `FlushSends` 排空发送器（被错发的平仓在 bar 内就已进日志，排空即可证明不存在）与 `fvEventually` 等待终态，不改产品。 | 已合并 | 修复前后同一循环 n/N 见提交说明 |
| W22-CACHE | `TestHubTSAccountMetricsCachedAndMatchFreshRead` 偶发 “rounds under repeated reads = 118, want 1”。根因在产品：时序读取器用 `TSOrderMgr.OrderStamp` 的 `Mu.TryLock` 判断“命令在途”，而后台轮询每 100ms tick 都在 `Mu` 下 `saveLocked`（建临时文件、fsync、rename、目录 fsync，磁盘忙时几十毫秒），期间读取被判为不可信、不入缓存、每次读都发一轮 Hub `Snapshot`（实盘逐 bar `Wallet().Equity()` 同样受影响）。账本游标/序号并未被空闲后台周期推进（只有新提交事件才推进）。修复：`orderStamp` 原子镜像（序号、游标由写入点在 `Mu` 下发布）与 `sendLocked` 内的在途发送计数，`OrderStamp` 不再碰 `Mu`；`hubOrderStamp` 改用 `TradingState.RangeOrderManagers`（不再每次读复制管理器 map），缓存读零分配。回归 `TestHubTSAccountReaderIgnoresPollLockAndDoesNotAllocate`：持 `Mu` 时读 50 次不得新增轮次且 `AllocsPerRun`=0，旧代码稳定失败。 | 已合并（分支 refactor/w22-cache） | 同一循环（16 并行、`-count=20 -cpu 1,2,4`）修复前至少 6/960 次失败，修复后 0/960 |
| W22-IDLESAVE | 实盘时序订单管理器后台轮询（`RunWithBotClose`，100ms）每个 tick 在 `Mu` 下于页末 `saveLocked`，即使该页无事件、journal 毫无变化：整份 journal 序列化 + 临时文件 + fsync + rename + 目录 fsync（每秒约 10 次序列化、20 次 fsync，永久）。已核实：持仓空闲 105 次轮询落盘 114 次（约 1 次/轮询），每次轮询 2384 次分配、9.7 ms（fake venue 含 Hub 往返）。committer 只有两个（`journalCommitter` 与空操作的 `replayCommitter`），`saveLocked` 的其它调用都是事件驱动。修复：`Mu` 改为 `tsMutex`，`Lock()` 获取即标记“journal 可能已变”，`LockClean()` 仅给空闲路径（交付所有权、`fetchPage`、发送协程选命令、`SubmitState`、bar 标价、`LastError`）；页末结算在 `LockClean` 下于每个修改点显式标记；`saveLocked` 在未标记时直接返回，只有保存成功才清标记（失败保留）。先落盘后发送与事件折叠后落盘次序不变。新增测试专用 `EnableJournalAudit/AuditJournal`：每次被跳过的保存都与内存 journal 逐字节比对，fake venue 与 hub 夹具全程启用。同一场景修复后：105 次轮询 0 次落盘，734 次分配、0.2 ms/轮询。文档见 05 §10a-0。 | 完成（分支 refactor/w22-idlesave） | 空闲其它浪费见报告：待票据 tick 每 tick 的 `PendingBookCheckpoint`/`Snapshot`/`prepare`（未改）、`settlePageLocked` 每页重建所有 lot 视图（未改） |

## 第 23 波

| 任务 | 内容 | 状态 | 备注 |
|---|---|---|---|
| W23-MARKS | 页末结算“脏标记”的保护。(1) 兜底：委员会 `save` 返回写入的字节，管理器的 `journalWitness` 记下最近一次成功落盘的内容；页末保存被跳过时每 10 秒（`journalDriftEvery`，轮询协程上、不在发送路径）序列化 journal 并与之比较，不同则记一条 ERROR（只含差异的段/字段名与数量，如 `Lots[].Terminal x3`）并落盘。200 个 lot 一次检查 0.38 ms / 3005 次分配 / 235 KB，分摊到 100ms 空闲轮询约 +2% 时间、+4% 分配；空闲夹具 `live_idle_save_test.go` 仍 0 次落盘（前后 0.11–0.23 ms/轮询、706–850 allocs，噪声内持平）。判断过更简单的结构：不要手标、改为每次空闲 tick 比较序列化结果——代价约等于整个空闲轮询，没有采用；让结算自己报告“有变化”——它只比较了其中两处（Record、Terminal），其余字段仍要逐处记，等于手标；所以保留手标作快路径，兜底作保险。(2) 每个标记一个用例（`ts_journal_marks_test.go`，`settleAndSavePage` 从空闲状态接受单项变化，断言恰好保存一次且文件等于内存），逐个删标记验证必失败：Record、Terminal、Archived、EndNotifyInit、入场结束字段、StratInfo、ExitSig/ExitFull、MaxPftRate/MaxDrawDown、接管 lot、已结束 lot 的跟单清理、`saveLocked` 失败重新标脏，均为“去掉即失败”。冗余标记删除（删前逐个验证等价）：页末交付追加（`settleAndSavePage` 对有交付的页走 `saveLocked`，且入场结束字段标记同时存在，两者同时去掉才失败）、阶梯编排 `act()` 与 `PruneLocked` 的标记（凡改 journal 的步骤都以 `saveLocked` 结尾，保存过的区页末必写；唯一无保存的改动是已结束 lot 的跟单清理，保留并有测试）。(3) 构造缺口：`WithJournalAudit` 选项使审计从构造器第一次保存起生效；审计基线只在保存成功后移动。(4) 只读临界区改 `LockClean`：`deliver` 取 job、`PublishJobs`、`rollExitWorking`、`RollBook.Owns`、`PendingRollEntries`、`McpApprovalEvidence`（新增 `TryLockClean`），逐个核对被调函数只读 journal。(5) 空闲浪费评估（未改）：(a) `settlePageLocked` 每页重建每个 lot 视图（含 payload 反序列化）：每 lot 约 9 µs / 37 allocs（200 lot：1.8 ms、7421 allocs/页，页每 100ms 一次），`Journal.Lots` 从不删除历史 lot，所以代价随成交历史线性增长；回放已有 `SettledLotsFrozen`，实盘未用，改动会影响开放订单表的内容与 `shared_checkpoint`，需另行评审；(b) `AdvancePendingExecution` 由嵌入 Hub 的 1 s tick 与账户报告 worker 的 tick 各跑一遍（`embedded_hub.go` 注释写明该 tick 只负责上报），挂单簿非空时零请求也走完整 `prepare`：序列化计划 ID（含 `now`，每 tick 都不同）、读写 `target-revision:` 检查点、`savePolicyCheckpoints` 一次存储事务；实测 SQLite 一个挂着止损入场单的账户 51 次空闲 tick 存储文件增长约 1.27 MB、每 tick 约 1.8 ms / 6300 allocs，空簿 12 allocs。属 `execution/account`，不在本任务范围，未改；建议在 `Commit` 里对“无请求且簿检查点与已载入内容一致”短路，需 owner 评审。 | 已完成（分支 refactor/w23-marks，待合并） | |

## 第 24 波

| 任务 | 内容 | 状态 | 备注 |
|---|---|---|---|
| W24-MISC | bansite 的 4 项补充请求。(补1) 年化收益：`metrics.AnnualReturnOf`（观测日几何收益按 `annualDays` 折算，唯一定义 `cagr_observation_days`；观测日少于 30、权益归零、无观测日时不给数值而给原因），`detail.json` 增 `annualReturnPct/Days/Method/Reason`（恒输出，`schema_version` 1），文本报告 `Annual Return %` 行，`MeasuresByReturns` 改返回 `ReturnMeasures`；242 日 A 股与 365 日夹具测试；分组行与 `ReplayEquity` 不输出（原因见 08）。(补2) 已核实 `ErrFactsMissing` 落到 `internal_error`；审计另发现 banexg `errs.Code*` 57 个常量全部无码：补 `exgCodes` 表与 7 个新码，8 个类型化错误/哨兵值给码；守卫 `fatal_audit_test.go` 用 `go/packages` 枚举全部错误码常量、`orm.ErrKind`、错误类型与包级 error 值（清单 `error_classes.txt`）。(补3) `core` 稳定名单增 10 个下单词汇常量/纯函数，`MinStakeAmount`、`GetExSymbolCur` 保持 `manual` 并改进提示；迁移器新增 `outside-stable-set` 逐处报告；语料（与站点 77 份逐字节相同）编译数 38/77 不变，完全落在稳定集合内的由 32 升到 35（设为下限）；gonum `optimize` 改为按符号并去掉 `Printer`/`NewPrinter`，可达面守卫增加流句柄禁止项，其余整包条目无发现。(补4) 已核实 `check-account` 只查一个会话（绑定多个市场类型的账户被整体跳过且退出码 0）：改为按市场类型逐个探测，`--type`，载荷 `schema_version` 2；banexg 增 `Description.AccountMarkets`（`26c3053`）。未做并登记：稳定集合内的辅助回调下单入口、`OnPostApi` 参数收窄；实盘启动的 `VerifyLiveAccounts` 对多类型账户同样跳过体检（只记警告） | 待合并 | 分支 `refactor/w24-misc` |
| W24-GRID | A 股日线按当地零点存储（UTC 前一日 16:00）时因子分析以 `completed`、`evaluations=0` 结束。核实约定：会话日历市场的日线及更长周期标签是首个交易日的当地零点、`EndMS` 是真实收盘（`market/calendar/grid.go`、`09_calendar.md`、导入器 `Calendar.DayLabel`），即“当地零点日线”是约定，因子引擎把决策网格假设为 UTC 倍数才是偏差（`decisionGrid`、`replayInput`、实盘 `advanceWarmGrids`、共享实盘源 `closesDecisionGrid`）。修复：唯一规则 `fcore.GridClock`（会话日历取 `calendar.Grid` 的 bar 结束时刻，24x7 保持 UTC 倍数），回放、实盘、共享实盘源、面板网格共用；`entry/factor_grid.go` 按多数日历自动绑定参考日历（无新配置键）；`classify` 的等式保持（网格即 bar 结束时刻时等式正确，其他日历用 `asof`）；PIT：日线在收盘（`EndMS`）可见，不在标签时刻。静默为空改为类型化问题 `factor_grid_misaligned`（错位行占必需行 ≥ 0.5 为错误，运行 `incomplete`）/`factor_grid_partly_misaligned`（警告），写入 `Result.Issues`、`run-completed` 行与 `tool factor-analysis --json` 的 `issues`（`cli/tool/factor_analysis.go` 的最小改动）。`bt_legacy_tf_score` 的独立配置放在 `strat/engine/testdata/bt_legacy_tf_score/`。测试：`factor/core` `GridClock`（cn/us × 1d/1h/1w、夏令时）、`factor/runner`（绑定/未绑定日历、PIT 可见性、实盘 warmup）、`factor/panel`（面板网格等于 `GridClock`）、`entry`（绑定器、两后端 e2e：A 股与含夏令时的美股日线，决策数等于交易日数、评估非零） | 已合并 | 性能 A/B 见下 |
| W24-LIVECHK | 两项安全发现。(1) 实盘启动账户检查：`checkLiveAccounts` 在 `Markets.AccountExchange` 报错（账户跨多个会话）时记 WARN 后继续，函数级可复现；实际启动路径上多会话账户先被 `resolveAccountVenue` 拒绝，未发现能带着未检查账户上线的路径。改为与 `tool check-account` 共用 `checkAccountTypes`：市场集合绑定的每个账户的每个市场类型都检查，任一失败即账户失败，无法检查即阻止启动，文本遮蔽凭据；多类型账户的 `wallet_amounts` 下限取最大钱包比较；新增 `verifyGate`，同一次运行的账户全部通过之前没有机器人越过 verify。(2) `OnPostApi` 把 `core.ApiClient`（含 API 令牌，即用户口令，以及全部账户角色、IP、UA）交给策略：改为 `strat.ApiCaller{User, Roles}`，`core.ApiClient` 删除，迁移器与迁移表、`sdk-imports` golden、稳定面快照同步；可达面守卫新增凭据规则（548 个可达类型零发现） | 完成 | 启动路径排查结论与未改的三点（内嵌不拒对冲模式、权限未知放行、杠杆分档回退）记入 integration 状态文档 §4 |
| W24-IDLE | 空闲成本两项。(A) 空闲挂单节拍每次写一个无操作计划和 `target-revision:` 校验点（约 21 KB、6000 次分配/节拍，100 单 28 KB/28 ms）：自主节拍经 `PrepareUnlessUnchanged` 在决策无变化时不写不发，校验点条件 upsert，账户打开时清理历史 `pending-tick-*`；节拍写入降为 0 字节，100 单 28.3→12.0 ms。(B) `settlePageLocked` 每页重建全部 lot 视图且 `Journal.Lots` 永不裁剪：已结算 lot 跳过重建，1 小时后移出 journal 并留墓碑；2000 个历史 lot 每页 13.9 ms/114094 次分配降到 0.24 ms/80 次分配。 | 完成 | 嵌入式 hub 的 1 秒节拍是完整节拍而非“只上报”，与 worker 节拍经 `WithState` 串行，保留；`Journal.Commands` 仍不裁剪；空闲读取（约 25 次快照读/节拍）未处理；SQLite 文件裁剪后不收缩（需离线 VACUUM）。 |

## 第 25 波

| 任务 | 内容 | 状态 | 备注 |
|---|---|---|---|
| W25-STORE | (A) 实盘 journal 的 `Commands` 有上界（`biz/orders/ts_command_retention.go`）：已完成命令 24 小时或超过 5000 条（最旧先）后移除并留墓碑（30 天、至多 2 万），未完成/所属订单仍开放/有计划或未交付回调的命令永不移除；已移除的 `CommandID` 重放被拒（`ErrCommandRetired`），审批证据为 `hub_expired`；全是未完成命令撑满上限时不驱逐，类型化告警 `journal_commands_over_cap` 并计数。journal 含 10k/100k 条一天前完成的命令：4.4 MB/44.6 MB 降到 0.33 MB/0.68 MB，一次真实保存约 20–29 ms/110–177 ms 降到约 10–15 ms，空闲页 42 次分配不变且不写盘。(B) 所有会清理的 SQLite 文件共用空间回收策略（`internal/sqlreclaim`）：新文件增量 auto-vacuum，旧文件打开时一次 `VACUUM` 转换（受大小/磁盘限制，崩溃测试），清理后按 1 MiB 一片（每次至多 64 片）回收并截断 `-wal`，磁盘将满/被锁时跳过并记原因，空闲检查只读。接入执行账户库与 `sqlitex.Registry`（订单库、发布库）。 | 已完成 | 无删除行为的 SQLite 文件（审批库、脚本预授权库、跨场所纸面库、研究运行锁）不接入 |
| W25-UI | (1) 前端年化与后端同口径：`return-stats.ts` 的 Sharpe、滚动 Sharpe、跟踪误差、信息比率用后端公式（总体标准差、`max(1,round(annualDays))`），取 `dailyReturns`/`annualDays`，年化收益直接显示 `annualReturn*`，页面不再有 365 常数与自算年化；`bt_research_curve` 带回这些字段；共享夹具 `opt/metrics/testdata/return_measures.json`（11 例）由 Go `TestReturnMeasuresFixture` 与前端 `return-stats.test.mjs` 同时断言。(2) 配置键文档：约 100 个无说明的键和 246 个高级区块键全部补齐中英文说明，守护 `TestEveryConfigKeyIsDocumented`/`TestJSONSchemaDescribesEveryProperty`，同时修复 `universe` 校验拒绝 `members`/`group`/`exclude_groups`。(3) 前端审计：策略编辑器补全表过期（改为由 SDK 符号集生成）、`retention: all` 示例、`dateGrps` 标签、`entries_closed` 等拒单码标签；新增 `api-routes`、`sdk-symbols`、`ta_hints`、`config_examples`、`reject_codes` 守护。(4) 重建与打包流程写入 08；不改 `UIVersion`、不提交构建物。 | 完成 | `npm run check` 0 错误，`npm run lint`、`npm test` 通过，`npm run build` 输出 `dist/`；用本地 `banbot web` 冒烟 17 个页面控制台无 error |
| W25-HEDGE | 实盘双向（对冲）持仓模式统一。此前：内嵌启动不拒绝双向账户，Hub 注册与 Binance `VerifyExecution` 拒绝，`BanexgExecutionProof.TwoSidedPositions` 只在测试替身里为真（`banexgTransport.Verify` 不带出）。现在：一个策略键 `accounts.<名>.position_mode`（`oneway` 默认 / `hedge` / `auto`）与一个判定函数 `preflight.EvaluatePositionMode`（类型化问题 `position_mode_mismatch/unsupported/unknown`，场所无能力声明则不检查），内嵌 gate、Hub 注册（`HubAccountConfig.PositionMode`）、`tool check-account`（`schema_version` 3）与 Dashboard 一致；生效模式为双向时合约品种追加规则层 `position: {mode: hedge}`（同层经 `HubInstrumentMarket.Override` 发往 Hub），会话证明由 banexg 带出，品种形状与证明不符适配器构造即拒绝。不做场所侧“单向模拟”：双向品种的账本本就先平相反一侧再开仓。切换：Dashboard 面板 + `POST /position_mode`（`admin`，`RemoteActionSetPositionMode` 审计，账户 owner 单写者内执行，要求无持仓无在途单，回读并重判，返回 `restart_required`）、停机后 `tool position-mode`；gate 失败文案指向两者（gate 先于 Dashboard 运行，故需要 CLI）。banexg：`PositionModeCaps`/`PositionModeFetcher`/`PositionModeSetter`、`ExecutionProof.TwoSidedPositions`，Binance/Aster/OKX/BingX 实现，`banexgtest.PositionModeAccount` 模拟双向语义。决策：实盘杠杆分档加载失败改为启动失败；交易权限未知放行并记 `trade_permission_unknown` 告警。测试：fake venue 增账户级单向/双向规则，覆盖入场/部分平仓/全平/空头/重启恢复/切换（允许、有持仓拒绝、无权限）两种模式，Hub 注册与检查矩阵 | 完成 | 未验证：真实账户的切换与错误码（-4059/-4067/-4068/OKX 59000）；OKX、BingX 的设置接口仅依据文档；交易所原生条件单（止损）未在假场所模拟 |
| W25-TAIL | (1) `TestBanConnConcurrentLargeData` 不稳：根因是测试，不是连接代码——端口用 `6791 + UnixNano()%1000`，darwin 时钟微秒精度使结果恒为 0，所有并行副本共用 6791；`RunForever` 的监听错误被忽略，客户端连上别的进程的服务器，消息永远到不了本测试的服务器（`timeout waiting for message 1`）。改为 `127.0.0.1:0` + `ListenAddr()` 等待，并让发送/接收 MD5 分表真正对比。(2) 删除无人读取的配置键（见 SUMMARY §5）：`api_server.verbosity`、`bt_in_live`、`kline_source`、`watch_jobs`、`account_pull_secs`、`odbook_ttl`、`put_limit_secs`、`margin_add_rate`、`bt_legacy_wallet_price`、`llm_models.*` 的超时比率与三个价格；类型化引用分析（`config` 结构体字段的 `go/types` 使用点）为依据。(3) 绩效页胜率与合计取后端：`winRate`、`total`，`schema_version` 补齐。(4) `tool position-mode` 取与生产机器人相同的账户租约（`store.ErrLeaseHeld` → `preflight.ErrAccountBusy` → `account_in_use`）。 | 完成 | 见各改动的测试；`durations` 字段前端读取但后端从不返回，由 W25-UI2 补齐 |
| W25-RESEARCH | bansite 此前被拒的 5 项请求改为实现，状态行见 `doc/integration/bansite_requests_status.md`。(F6) `research --out DIR` 与 `backtest --out` 写同一运行目录布局并写版本化清单 `run-manifest.json`（`factor/research/rundir.go`：`ReadRunManifest`、`OpenRunEvents`），`factor-analysis` 经清单读取，损坏/版本未知为 `invalid_artifact`；研究工作流子命令用自己的 `RUN_DIR`，未接 `--out`。(F7) `factor/screen` 选股漏斗（条件 → 排名 → 前 N），`run_policy[].factor.screen` 编进因子计划的 `screen_*` 列、决策时收窄 `Investable`/`Tradable` 并写 `screen-funnel` 诊断；`bot screen --asof` 预览为止于 as-of 决策的只读回放，测试逐决策断言预览与运行选同一批品种；不是 goods universe 生成器。(F8) `bot factor-values` 有界只读（sid 100、天数 400/3660、行数 2 万/20 万，`bounds_exceeded`），经因子会话回放，与回放副产物 panel 逐位相同（回放比 `--from` 早一个预热段）。(W2) `config.MarketBlock`/`MarketBlockYAML` 与 `tool market-block`：由 `tool markets` 条目生成最小合法 `markets.<标签>` 块，测试遍历目录中每个 profile × 数据场所 × 下单场所 × type × 标签，均过加载器校验并往返。(W4) `readmodel.SuggestValues` 与 `tool suggest-values`：一手名义（手量 × 乘数 × 最新已存收盘价）、最小下单金额、下单金额、一手保证金、钱包，输出输入与 as-of，缺输入给类型化 `reason` 而不给数字，算术来自规则集，无场所专属代码 | 完成（本分支） | 真库（TimescaleDB + QuestDB）：`TestE2EFactorValuesAndScreenOnStoredBars`、`TestRealDB{Quest,Timescale}SuggestValues`、`TestRealDB{Quest,Timescale}SuggestAndMarketBlock` 两后端通过且 factor-values/screen 的规范化输出两后端一致。热路径只多一次 `screen == nil` 判断（默认路径），未做 `-benchmem` A/B。顺带重新生成了 `doc/config.schema.json` 与 `configuration.md` 的键参考（`screen` 键） |
| W25-MULTI | (A1) 多账户 `api_server`：一个机器人的各账户共用一个进程级服务器（`apiServer.Attach`，一个端口），共享路由（图表/序列 WebSocket、公开接口、连接交换、网关只读与链路、静态 UI）挂一次，账户路由在每个成员的私有 fiber 应用上，`dispatch` 按 `X-Account` 转发；未知或缺失账户落到首个成员，由其鉴权答 400/401/403。`common.Fleet` 给出进程内视图（登录授权读根配置、审批目录与真实账户审批读可交易账户数、熄火开关只绑一次、WsHub 品种解析跨账户回退）；网关链路一次 hello 报全部账户，`GatewayReadMux` 按账户选读取器；会话 `explicitEntrySession.dashboardServer` 让一次运行的各 robot 共用一个服务器，`accountDashboardConfig` 不再拒绝多账户；`dry_run` 无 `account` 的策略仍只用一个账户（启动警告）。Dash UI 源码：403（账户尚未挂接）不再让整个机器人被标为失联。(复审三项) 多账户实盘审批按账户各有服务（不再因进程内多个可交易账户而关闭；`TestMultiAccountRealApprovalsArePerAccount`：两个实盘账户各有待批申请，批准一个不放行另一个）；`scriptShared` 按账户登记运行时（通知、预授权消息、MCP 读取不再走最后启动的运行时）；Telegram 命令经 `channel.Directory` 路由到所选账户，多账户未选择时改变交易的命令被拒绝；`position_mode` 路由经按账户分发器、`admin` 角色检查保留（`TestMultiAccountPositionModeRoutesFollowTheAccount`）。(P3) 分策略、分市场日净值：回测 `detail.json.strategyEquity`，实盘/模拟盘 `GET /api/bot/strategy_equity` 与 MCP `get_strategy_equity`（`schema_version` 1，各维度序列与 `unattributed` 之和严格等于账户净值；持仓订单的浮动盈亏按每笔订单自己的策略与市场归属，实盘/模拟盘的权益快照新增 `open_attr` 列存按策略、按市场的持仓盈亏拆分，`unattributed` 只含无订单归属的部分，改动前写入的旧快照除外）。测试：`TestMultiAccount*`（entry→读→平仓的 dry_run 与 prod 两条、WebSocket 按账户、网关链路、审批隔离、网关读取、`strat_call`）、`TestLiveRunServesTwoAccountsFromOneDashboard`、`TestStrategyEquity*`、`fleet`/`WsHub.PublishFrom` 单测。 | 完成 | 基准（基线为分支基点的分离检出，6 对交替中位数）：`BenchmarkLogStateHourly` 3604→3626 ns/op、allocs 9→9，`BenchmarkBacktestBaseline` 155.5→145.2 ms、allocs 持平，`LocalMatchResting`/`ClosedBarOpenOrders` allocs 不变，每 bar/每笔成交路径无改动。未验证：真交易所上多账户并发；测试网接线、多市场托管模拟盘、对冲模式持仓检查由其他任务处理 |
| W25-ENV | (#15(2)) 测试网 `env: test` 实盘接线：banexg 声明每个场所的测试环境形态（`TestKind`：`hosts`/`header`/`account`/无）并让 `Select` 对无测试主机的场所返回 `CodeSandboxNotSupport`，每个场所的主机选择与“测试会话不触达生产主机、密钥不串用”由 `bex/test_env_test.go` 的 HTTP 传输断言覆盖；banbot 的 `ValidateLiveEnv`、Hub 环境白名单、围栏发送者租约、嵌入式 Hub、预检与 `tool check-account` 接受 `test`，测试网账户是独立身份（会话身份 `venue/type/test`、租约、journal、审批、通知 `[TESTNET]`、Dashboard 徽标），交易场所无测试环境以 `venue_no_testnet` 拒绝，`env: test` 下行情读生产公共数据；假场所 e2e（入场→成交→止损保护→出场→重启恢复）、身份/租约隔离测试，以及 Binance 合约测试网的联网测试（缺凭据时跳过）。(#15(3)) 多市场受管模拟盘：部署取全部市场、每个场所一个模拟账户，预览/运行记录/转实盘评审按市场分节，旧记录仍可读，前端 `/trade` 随之按市场选账户。破坏性变更见 SUMMARY §5。 |
| W25-UI2 | 前端追平后端：(1) 绩效页 `rsp.durations` 后端从不返回（旧引擎也没有，页面恒显示 00:00）：`GET /performance` 新增 `durations: {wins, draws, losses}`（盈利/持平/亏损已平仓订单的平均持仓秒数，Go 里算一次，`holdDurations` + `TestHoldDurations` + golden），页面只格式化（`fmtHold`，超过一天显示 `Nd HH:mm`，无订单显示 `-`）。(2) `npm run lint` 全过（kline/log 页 prettier；生成的 `project.inlang/.meta.json`、`README.md` 加入 `.prettierignore`）。(3) 分策略/分市场贡献图：新组件 `StrategyEquity`（复用 `ResearchChart`，按策略/按市场切换，账户净值变化线与单独的「未归属余额」线，旧报告与空序列各有说明），接入回测报告「收益」页与 Dash 绩效页（`LiveStrategyEquity`，实盘/模拟盘共用）。(4) 多账户 Dash：账户菜单按名称排序并显示角色；`starting`（403 未挂接）状态在机器人列表显示「启动中」；页面内容按账户键重新挂载；看板入场控制、钱包刷新、工具页下载按角色隐藏/禁用（`holdsRole`）。(5) 持仓模式面板：类型化拒绝经 `netio` 带出 `reason`，面板显示本地化文案（此前显示服务端英文消息，`pm_hub_robot` 文案无人使用），非 admin 不显示切换；去掉重复加载。(6) 配置示例加 `accounts.<名>.position_mode`，因子工作台示例加注释形式的 `screen`；新增 `scripts/messages.test.mjs`（语言键、占位符、空文案完整性）。测试：`TestHoldDurations`、performance golden、`strategy-equity`/`roles`/`perf`/`position-mode` 单测，`npm run check`/`lint`/`test`/`build` | 完成 | 浏览器核对见该任务报告；构建物与 `UIVersion` 未动 |

## 运维记录

- 2026-12-12：并行 agent 构建使 `/Volumes/Ti600/Caches/go-build` 增至 134G，卷写满（剩 32M）。清理 3 小时内未使用的缓存条目并移除已合并 worktree 后恢复到 112G 可用。后续并行波次需监控磁盘，必要时用 `-p` 限制并发。

## 收尾验证（第 10 波合并后）

- 累计性能（第 10 波收尾时测量）：回测单次 −3.6%～−7%，会话市场 −4%～−6%，因子截面与混合热路径 −10%～−19%，500 资产动量 −36%～−38%，成交落库 SQLite/内存各约 −12%（allocs 1061→896、550→321），`BookTrade` 0 分配；43 个子项中最大回退为 +2.0%。

方法：串行交替 A/B（同一机器、两侧二进制轮流先后），8 轮中位数；基线为重构前提交 `18c8f67`，候选为全部波次合并后的 `bridge`（第 10 波收尾，机器空闲时测量）。全量 17 个基准、43 个子项全部运行，`scripts/perf/compare.py` 的基线 fixture 依赖旧 banexg/core API，无法在当前代码编译，所以改用上述脚本。预算：回退 ≤5%（硬上限 10%）。

（该次测量的逐项表格已由文末「最终验证」的同口径新测量取代。）

- 全量测试：冻结快照 `5bbb85b6` 真库（TimescaleDB + QuestDB）全量 156 包全部通过，无 FAIL。
- 评审条目：第 10 波收尾时 113 条中 108 条已完成；后续波次完成其余条目，最终为 114 条中 111 条已完成、3 条有意保留（EXE-2、FAC-9、FAC-11），见 [SUMMARY.md](SUMMARY.md)。

## 最终验证（累计性能与全量测试）

方法同上：串行交替 A/B，6 轮中位数，基线 `18c8f67`，候选 `bridge` `643322a7`（目录重组后）。测量时机器上有其他测试在跑，单项 ±5% 以内视为噪声。

| benchmark | base ns/op | cand ns/op | Δ time | base allocs | cand allocs |
|---|---:|---:|---:|---:|---:|
| BenchmarkAligner | 141 | 116 | -17.4% | 2 | 3 |
| BenchmarkArchitectureDualMA/consumers-1 | 1,766,194 | 1,752,694 | -0.8% | 38,406 | 38,410 |
| BenchmarkArchitectureDualMA/consumers-10 | 10,201,056 | 10,293,250 | +0.9% | 64,208 | 64,208 |
| BenchmarkArchitectureHotPath/CS/columns-32/consumers-1 | 15,266,302 | 12,681,157 | -16.9% | 247,567 | 216,326 |
| BenchmarkArchitectureHotPath/TS/columns-32/consumers-1 | 2,956,010 | 3,037,916 | +2.8% | 57,974 | 57,982 |
| BenchmarkArchitectureHotPath/mixed/columns-32/consumers-1 | 16,529,479 | 14,219,177 | -14.0% | 254,741 | 223,340 |
| BenchmarkBacktestBaseline | 158,899,812 | 144,884,583 | -8.8% | 1,397,090 | 1,021,895 |
| BenchmarkBookTrade | 241 | 239 | -1.1% | 0 | 0 |
| BenchmarkCoreSignalsReplay | 124,443,326 | 122,854,125 | -1.3% | 1,368,158 | 1,007,584 |
| BenchmarkEval | 51 | 52 | +0.5% | 0 | 0 |
| BenchmarkFeedNoFactors | 84,458 | 82,866 | -1.9% | 1,148 | 979 |
| BenchmarkMomentumVolatility500Assets/consumers-1 | 2,136,608 | 1,405,962 | -34.2% | 17,274 | 12,716 |
| BenchmarkMomentumVolatility500Assets/consumers-10 | 2,171,188 | 1,447,296 | -33.3% | 17,402 | 12,840 |
| BenchmarkOHLCVThenBar | 23,710 | 23,622 | -0.4% | 513 | 513 |
| BenchmarkSeriesToKLines | 16,312 | 15,840 | -2.9% | 2 | 2 |
| BenchmarkSessionMarket1m | 189,952,708 | 169,185,354 | -10.9% | 2,202,490 | 1,596,079 |
| BenchmarkSessionMarketDaily | 59,945,472 | 60,779,556 | +1.4% | 612,324 | 449,620 |
| BenchmarkStorageReplay1m | 63,770,875 | 62,226,969 | -2.4% | 810,981 | 811,056 |
| BenchmarkStoreFill/MemoryStore | 34,086 | 30,057 | -11.8% | 550 | 321 |
| BenchmarkStoreFill/SQLite | 399,802 | 341,502 | -14.6% | 1,061 | 896 |

- 全部 43 个子项中没有超过 10% 的回退。两次运行中出现过 +5%～+9% 的子项（`ArchitectureHotPath/TS/columns-8/consumers-1`、`ClosedBarOpenOrders/sort/16`）单独交替复测后两侧中位数相差 1% 以内，属负载噪声。
- allocs 只有 `BenchmarkAligner` 为 2→3：该基准的输出值恒为 0，Go 对零值装箱不分配，所以基线少算一次；现实现一行输出只做一次整块装箱分配，非零数据下单输出持平、多输出更少。`StorageReplay1m` 的 +75（万分之一）为运行间抖动。
- 回测主路径 allocs：`BacktestBaseline` 1,397,090 → 1,021,895（-27%），`CoreSignalsReplay` 1,368,158 → 1,007,584（-26%），`SessionMarket1m` 2,202,490 → 1,596,079（-28%）。

### 全量测试快照

<!-- FULL-SUITE-SNAPSHOT：收尾时只更新下面这一行（快照提交、包数、结果） -->
- 全量测试：冻结快照 `fc985b47`（第 24 波合并后）真库（TimescaleDB + QuestDB）全量 164 包连续两次全部通过，无 FAIL、无 panic。
