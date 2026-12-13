# banbot 跨模块架构评审（全系统视角）

## 状态总览

状态口径：已完成 / 部分完成 / 未做（未排期或进行中，写明原因）/ 不做（有意决策）。波次与分支见 [progress.md](progress.md)，目标态与现状见 [../architecture.md](../architecture.md)。

| 编号 | 状态 | 波次 / 分支 | 说明 |
|---|---|---|---|
| XC-1 | 已完成 | W2-SERIES / refactor/w2-series | `series` 契约包，data→strat 边消除 |
| XC-2 | 已完成 | W4-EDGES / refactor/w4-edges | `allowedViolations` 清空 |
| XC-3 | 已完成 | W2-SERIES、W2-NOTIFY、W3-LAUNCH | biz→rpc、live→web、script/hosts→web|opt 全部经端口 |
| XC-4 | 已完成 | W2-FACTOR、W7-ORMPKG、W7-EXE、W7-DATAPKG、W7-BIZPKG、W7-WEBPKG、W8-FACTORPKG | orm/execution/biz/data/web/factor 全部拆包并有层级守卫 |
| XC-5 | 已完成 | W1-*、W2-NOTIFY、W3-ENV、W8-DEFS、W10-GLOBALS、W10-BIZFIN、W10-LIFECYCLE、W11-SINGLETONS、W11-PROCROOT | 评审时 188 个函数内被写的包级变量，现登记 6 项（4 个包；`globals_allowlist.txt`，只许减少），全部是必须跨实例唯一的身份计数器与无状态性能池/类型记忆；熔断开关、进程登记、脚本宿主接线、命令注册、BanIO 连接、目录与 rule 端口已由 `entry.Root`（`cli.App` 创建，经 cobra 上下文与 `entry.Process.Root` 向下传递）或各自实例持有/删除，逐项见 runtime_context.md §9 |
| XC-6 | 已完成 | W2-FACTOR、W3-LEDGER、W4-EXECORE、W5-TSORDER、W8-LONGFN、W9-ORMKIT、W10-ORMFIN | 上帝函数按阶段拆分；`TestComplexity` 圈复杂度 ≤40，例外 3 项逐条注明原因且上限只许下降（`Book.Trade` 因每笔成交热路径逃逸、`OHLCProfile.MatchPending` 因逐 bar 内核拆分后慢 13~39% 保留单函数） |
| XC-7 | 已完成 | W8-XC7、W9-XC7B、W9-ORMKIT、W10-ORMFIN、W10-SAVECTX | `internal/archtest` 4 条 AST 规则：errorf 白名单清零，logfacade 1 处，ctxbg 54 个文件/73 处（含 `WithoutCancel` 分离点）/timenow 85 个文件/143 处白名单逐处注明精确原因（真实墙钟/注入时钟默认值/组合根/进程边界），纯耗时/截止算术的 `time.Now()` 由守卫结构化识别无需登记，只许减少 |
| XC-8 | 已完成 | W2-WEBOP … W4-WEB | 由 `web/op` + `web/workspace/*` 实现（未采用 `web/svc` 名称） |
| XC-9 | 已完成 | W5-FLEDGER | `execution.Ledger` 接口 + float64 Sleeve（见 FAC-7） |
| XC-10 | 已完成 | W3-BACKEND、W4-ORM | `Backend` + `VersionedTable`；ormo/ormu db.go 样板并入 `sqlitex` |
| XC-11 | 已完成 | W1-INFRA、W8-BOUNDARY、W10-FAKES | archtest 守卫与消费方小接口已建；`seriestest.MemRepo` 内存序列库使序列回填与 web 下载任务无需真库；默认 `go test ./...` 无库可跑，剩余需真库的测试均为后端契约/WAL/迁移/端到端或手动实时测试（见 doc/project/README.md §5） |
| XC-12 | 已完成 | W10-CLONES、W10-ORMFIN、W10-STORECLONE | `TestCloneFamilies` AST 指纹守卫（`internal/archtest/clone_test.go`）：扫描到的 21 族全部合并，`clone_allowlist.txt` 为空（只许保持为空）；QuestDB/Timescale 成对实现的公共部分抽出，方言差异留在 Backend |

范围：仓库 `/Volumes/Ti600/orca/workspaces/banbot/bridge`，分支 `bridge`，61 个 Go 包，源码约 33 万行（不含 `web/ui`、`tmp`），2377 个 .go 文件（含测试）。只读评审，原始产物在 `（评审时的临时分析目录，未入库）`（metrics.md、violations.txt、edges.txt、bigfuncs.txt、cyc.txt、structs.txt、mutglobals.txt、dupl.txt、tool/、tool2/ 为分析脚本）。

约束遵守：`orm.DataSeries.Values map[string]any` 保留；banbot 内不出现交易所专属逻辑；QuestDB 与 TimescaleDB 同等维护；性能损失 <=10%（目标 <=5%）。按协调者的范围更新，不把遗留包袱、兼容性、改动大小当约束，目标是理想架构。

## 0. 结论速览

1. 依赖图无环（Go 保证），但与 README 第 2 节声明的分层对不上：实际存在 **12 条向上边、79 条同层横向边**（第 2 节）。最严重的是 `data -> strat`（数据层依赖策略层，引用 `strat.DataSub` 113 次、`strat.StratJob` 93 次）和基础层被污染（`audit/com/config/utils/kb` 反向依赖 L1~L5 包）。
2. `L5 交易业务层` 内部其实是一条链：`goods < strat < biz < live/opt`，且 `biz -> rpc`、`live -> web`、`script/hosts -> web/base` 都是端口缺失造成的。
3. 6 个超大包承担了多个子域：`orm` 43k 行、`execution` 37k 行（263 个导出类型）、`biz` 28k、`web/dev` 22.7k、`factor/statistics` 18.5k、`data` 15.9k。抽象度 A 几乎全为 0（全仓库只有约 100 个接口对约 1400 个导出类型），稳定且具体的 `orm/config/core` 处于“痛苦区”。
4. 复杂度集中在少数“上帝函数”：`factor/runner.Run` 1191 行、圈复杂度 392；全仓库 11782 个函数中 399 个圈复杂度 >=30。
5. 复制粘贴很少（dupl 阈值 100 token 只有 29 对，没有大型克隆族）；结构性重复在 `web/dev` 与 `web/live`（同名文件 5 对）和 `factor/backtest.Book` 与 `execution.Book`（两套账本）。
6. 进程级可变全局：188 个被函数体写入（含 pb 生成代码约 10 个），其中约 35 个是“以 `*Runtime` / `*apiHandlers` 为 key 的全局 map”，与 README 声明的“运行状态只经显式依赖传递”相悖。
7. 横切一致性：日志同时用 `zap`（191 个文件）与 `banexg/log`（137 个文件）；错误同时用 `errors.New`、`fmt.Errorf`、`errs.NewMsg`；`context.Background()` 在非测试代码出现 401 次（`orm` 210 次）；`time.Now()` 266 次绕过 `btime`/`ClockState`（`execution` 67 次）。
8. 构建健康：`go vet ./...` 零告警；冷缓存 `go build ./...` 22.6s 墙钟（CPU 约 140s，7 倍并行）；热缓存 3.3s。

## 1. 包级度量表

Ca=传入依赖包数（fan-in）、Ce=传出依赖包数（fan-out，仅统计仓库内非测试 import）、I=Ce/(Ca+Ce)、A=导出接口数/导出类型数（粗略）。"层"为按 README 第 2 节映射的声明层：L0 基础、L1 市场事实、L2 数据底座、L3 数据/执行、L4 因子、L5 交易业务、L6 runtime、L7 入口/web。

| 包 | 层 | 文件 | LOC | 测试文件 | 测试LOC | 测/源LOC | Ca | Ce | I | 导出类型 | 接口 | A |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| main | L7 | 1 | 7 | 0 | 0 | 0.00 | 0 | 1 | 1.00 | 0 | 0 | 0.00 |
| _testcom | L0 | 1 | 77 | 0 | 0 | 0.00 | 0 | 0 | 0.00 | 0 | 0 | 0.00 |
| audit | L0 | 2 | 339 | 2 | 167 | 0.49 | 2 | 4 | 0.67 | 8 | 0 | 0.00 |
| biz | L5 | 75 | 28018 | 136 | 25983 | 0.93 | 7 | 18 | 0.72 | 87 | 11 | 0.13 |
| btime | L0 | 5 | 934 | 4 | 868 | 0.93 | 17 | 1 | 0.06 | 3 | 0 | 0.00 |
| calendar | L1 | 8 | 1744 | 5 | 1790 | 1.03 | 14 | 0 | 0.00 | 7 | 0 | 0.00 |
| cmd/orderinspect | L7 | 1 | 21 | 0 | 0 | 0.00 | 0 | 1 | 1.00 | 0 | 0 | 0.00 |
| com | L0 | 4 | 586 | 5 | 446 | 0.76 | 11 | 2 | 0.15 | 5 | 1 | 0.20 |
| config | L0 | 25 | 6457 | 33 | 4603 | 0.71 | 17 | 5 | 0.23 | 44 | 0 | 0.00 |
| core | L0 | 13 | 2054 | 4 | 440 | 0.21 | 27 | 0 | 0.00 | 18 | 0 | 0.00 |
| data | L3 | 37 | 15914 | 56 | 12992 | 0.82 | 10 | 9 | 0.47 | 100 | 24 | 0.24 |
| derive | L2 | 4 | 1011 | 1 | 350 | 0.35 | 3 | 1 | 0.25 | 7 | 0 | 0.00 |
| entry | L7 | 71 | 16047 | 97 | 17435 | 1.09 | 2 | 43 | 0.96 | 8 | 0 | 0.00 |
| execution | L3 | 125 | 36995 | 146 | 29044 | 0.79 | 8 | 7 | 0.47 | 263 | 9 | 0.03 |
| execution/dnum | L2 | 3 | 900 | 1 | 422 | 0.47 | 7 | 0 | 0.00 | 1 | 0 | 0.00 |
| exg | L1 | 15 | 3016 | 10 | 2764 | 0.92 | 15 | 5 | 0.25 | 21 | 5 | 0.24 |
| factor | L4 | 32 | 13844 | 31 | 9350 | 0.68 | 9 | 2 | 0.18 | 85 | 6 | 0.07 |
| factor/backtest | L4 | 5 | 1131 | 11 | 1019 | 0.90 | 2 | 3 | 0.60 | 7 | 0 | 0.00 |
| factor/expr | L4 | 5 | 1587 | 11 | 1985 | 1.25 | 3 | 3 | 0.50 | 2 | 0 | 0.00 |
| factor/research | L4 | 11 | 2885 | 10 | 1188 | 0.41 | 3 | 2 | 0.40 | 54 | 2 | 0.04 |
| factor/runner | L4 | 46 | 14562 | 77 | 14350 | 0.99 | 4 | 10 | 0.71 | 79 | 23 | 0.29 |
| factor/statistics | L4 | 101 | 18526 | 97 | 8858 | 0.48 | 2 | 1 | 0.33 | 249 | 0 | 0.00 |
| goods | L5 | 13 | 3972 | 8 | 2540 | 0.64 | 4 | 8 | 0.67 | 35 | 6 | 0.17 |
| internal/lifecycle | L0 | 4 | 311 | 1 | 305 | 0.98 | 5 | 0 | 0.00 | 4 | 0 | 0.00 |
| internal/testutil | L0 | 2 | 48 | 0 | 0 | 0.00 | 0 | 0 | 0.00 | 0 | 0 | 0.00 |
| kb | L0 | 3 | 146 | 2 | 106 | 0.73 | 3 | 1 | 0.25 | 0 | 0 | 0.00 |
| live | L5 | 7 | 1999 | 7 | 1257 | 0.63 | 1 | 16 | 0.94 | 9 | 1 | 0.11 |
| live/scriptsignal | L5 | 6 | 1355 | 1 | 769 | 0.57 | 1 | 3 | 0.75 | 17 | 5 | 0.29 |
| llm | L0 | 4 | 1168 | 2 | 148 | 0.13 | 3 | 0 | 0.00 | 10 | 2 | 0.20 |
| opt | L5 | 12 | 9130 | 34 | 4708 | 0.52 | 4 | 12 | 0.75 | 35 | 0 | 0.00 |
| opt/repro | L5 | 2 | 535 | 1 | 129 | 0.24 | 2 | 0 | 0.00 | 4 | 0 | 0.00 |
| orm | L2 | 101 | 43154 | 126 | 39643 | 0.92 | 24 | 8 | 0.25 | 143 | 3 | 0.02 |
| orm/ormo | L2 | 19 | 5180 | 15 | 1583 | 0.31 | 10 | 8 | 0.44 | 36 | 2 | 0.06 |
| orm/ormu | L2 | 7 | 489 | 0 | 0 | 0.00 | 3 | 2 | 0.40 | 10 | 2 | 0.20 |
| packaging/mcp | L7 | 1 | 156 | 2 | 155 | 0.99 | 0 | 1 | 1.00 | 0 | 0 | 0.00 |
| pricing | L1 | 5 | 1136 | 5 | 913 | 0.80 | 3 | 0 | 0.00 | 7 | 0 | 0.00 |
| research | L7 | 14 | 4219 | 2 | 838 | 0.20 | 2 | 2 | 0.50 | 42 | 1 | 0.02 |
| rpc | L5 | 13 | 4246 | 8 | 1687 | 0.40 | 5 | 4 | 0.44 | 22 | 4 | 0.18 |
| rule | L1 | 6 | 2442 | 8 | 2349 | 0.96 | 7 | 0 | 0.00 | 29 | 0 | 0.00 |
| runtime | L6 | 16 | 4841 | 84 | 16259 | 3.36 | 1 | 15 | 0.94 | 7 | 0 | 0.00 |
| runtimeplan | L5 | 2 | 1034 | 6 | 1133 | 1.10 | 1 | 5 | 0.83 | 7 | 0 | 0.00 |
| script | L5 | 9 | 2886 | 5 | 1061 | 0.37 | 11 | 0 | 0.00 | 36 | 8 | 0.22 |
| script/hosts | L5 | 3 | 719 | 3 | 451 | 0.63 | 3 | 8 | 0.73 | 10 | 1 | 0.10 |
| scripts/mcp-smoke | L7 | 3 | 747 | 1 | 57 | 0.08 | 0 | 11 | 1.00 | 0 | 0 | 0.00 |
| strat | L5 | 35 | 15546 | 42 | 8440 | 0.54 | 11 | 14 | 0.56 | 84 | 3 | 0.04 |
| strat/examples | L5 | 3 | 211 | 1 | 40 | 0.19 | 1 | 4 | 0.80 | 0 | 0 | 0.00 |
| utils | L0 | 16 | 5701 | 17 | 2371 | 0.42 | 17 | 3 | 0.15 | 22 | 1 | 0.05 |
| web | L7 | 1 | 33 | 0 | 0 | 0.00 | 2 | 3 | 0.60 | 2 | 0 | 0.00 |
| web/agent | L7 | 7 | 1409 | 6 | 976 | 0.69 | 2 | 3 | 0.60 | 9 | 0 | 0.00 |
| web/base | L7 | 13 | 2137 | 8 | 994 | 0.47 | 3 | 6 | 0.67 | 16 | 0 | 0.00 |
| web/credential | L7 | 1 | 52 | 1 | 38 | 0.73 | 0 | 0 | 0.00 | 0 | 0 | 0.00 |
| web/dev | L7 | 96 | 22679 | 57 | 9962 | 0.44 | 3 | 31 | 0.91 | 21 | 0 | 0.00 |
| web/inspect | L7 | 8 | 772 | 3 | 517 | 0.67 | 2 | 0 | 0.00 | 8 | 0 | 0.00 |
| web/live | L7 | 62 | 12374 | 47 | 9581 | 0.77 | 1 | 26 | 0.96 | 6 | 1 | 0.17 |
| web/mcp | L7 | 12 | 1118 | 4 | 574 | 0.51 | 7 | 0 | 0.00 | 12 | 0 | 0.00 |
| web/mcp/gateway | L7 | 11 | 2390 | 4 | 1480 | 0.62 | 2 | 3 | 0.60 | 3 | 0 | 0.00 |
| web/mcp/pairing | L7 | 4 | 1028 | 1 | 380 | 0.37 | 4 | 0 | 0.00 | 17 | 0 | 0.00 |
| web/openapi | L7 | 1 | 53 | 0 | 0 | 0.00 | 2 | 0 | 0.00 | 2 | 0 | 0.00 |
| web/scriptmcp | L7 | 10 | 2059 | 2 | 748 | 0.36 | 4 | 2 | 0.33 | 18 | 4 | 0.22 |

### 1.1 Hub 与稳定性分析

- 高 Ca（被依赖最多）：core 27、orm 24、btime/config/utils 各 17、exg 15、calendar 14、com 11、script 11、strat 11、data 10、orm/ormo 10。
- 高 Ce（依赖最多）：entry 43、web/dev 31、web/live 26、biz 18、live 16、runtime 15、strat 14、opt 12、factor/runner 10。入口层高 Ce 是正常的；`biz/strat/live/opt` 的高 Ce 是业务层缺少端口的信号。
- 真正的 Hub（Ca 与 Ce 都不低）：`strat`（11/14）、`data`（10/9）、`orm/ormo`（10/8）、`biz`（7/18）、`orm`（24/8）。其中 `strat` 与 `data` 互相依赖面最大，是重构杠杆点。
- 痛苦区（稳定 I 低、具体 A≈0、规模大/被依赖多）：`orm`（I 0.25，A 0.02，Ca 24，43k 行，D≈0.73）、`config`（I 0.23，A 0，44 个导出类型，Ca 17，D≈0.77）、`core`（I 0，A 0，Ca 27；全局 `core.State`/退出回调，D=1）、`execution`（I 0.47，263 个导出类型）。`calendar/rule/pricing/dnum` 同样 I=0、A=0，但它们是纯值/纯函数包，稳定而具体是合理的，不算问题。
- 无用区（过度抽象）：没有出现。问题方向相反：抽象不足。A 全仓库约 0.07，`orm`（143 个类型 3 个接口）、`execution`（263 个类型 9 个接口）、`factor/statistics`（249 个类型 0 个接口）几乎没有可替换缝，测试依赖真实库（测试代码行数与源码相当，说明靠集成式测试补偿）。

## 2. 分层违规（上行 UP 与同层 SIDE）

判定规则：以 README 声明的层号为准，导入方层号 < 被导入方为 UP，相等且为不同包为 SIDE。每条的导入文件在 violations.txt（含全部文件名）。下表为 UP 边全量与重要 SIDE 边。

### 2.1 UP（向上依赖，共 12 条）

| 导入方 -> 被导入方 | 导入文件 | 性质 |
|---|---|---|
| data(L3) -> strat(L5) | data/feeder.go, fin_sched.go, fin_sync.go, func_source.go, hist_series_feeder.go, live_generation.go, provider.go, runtime_deps.go, series_prefetch.go, series_source.go 等 | 严重：数据订阅契约 `DataSub/DataSubKey/FinDemand/DataEvent` 与 `StratJob` 定义在 strat |
| audit(L0) -> execution(L3), execution/dnum(L2) | audit/funding.go | audit 实际是 L4 以上的业务审计 |
| audit(L0) -> factor(L4), orm(L2) | audit/market.go | 同上 |
| com(L0) -> orm(L2) | com/price_state.go | 价格缓存依赖 orm 类型，应下沉或上移 |
| config(L0) -> rule(L1) | config/market_rules.go, markets.go | 配置校验引用规则包 |
| utils(L0) -> calendar(L1) | utils/tf_utils.go | 周期工具依赖日历 |
| kb(L0) -> script(L5) | kb/script_ref.go | 知识库嵌入脚本 API 清单 |
| factor/runner(L4) -> script(L5) | factor/runner/script_hooks.go | 因子运行器依赖脚本引擎（应反向注入） |
| live(L5) -> web(L7) | live/crypto_trader.go（使用 `web.ApiServer`、`web.StartApiWithRuntimeDeps`） | 实盘外壳反向启动 Web 服务 |
| script/hosts(L5) -> web/base(L7) | script/hosts/data.go（`base.QuerySeries/SeriesArgs/SeriesResult`） | 时序读取服务放在了 web 层 |

测试代码另有 21 条上行（testedges.txt）：`data` 测试导入 strat（21 个文件）、biz、factor/*、runtime；`audit/com/kb` 测试导入更高层；`runtime` 测试导入 web/live；`orm` 测试导入 goods。这说明分层在测试里被当作不存在，需要一个 `internal/testkit` 在最上层装配。

### 2.2 SIDE（同层横向，79 条，选主要）

- L0 内部链：`config -> {btime, core, llm, utils}`、`utils -> {btime, core}`、`btime -> core`、`com -> core`。基础层其实是 `core < btime < utils < config`，没有自洽的子分层，`config` 引入 `llm` 是不合理的（配置类型依赖 LLM 包）。
- L1：`exg -> calendar`、`exg -> rule`（合理，适配层在纯包之上，应拆为 L1a/L1b）。
- L2：`derive -> orm`、`orm/ormo -> orm`、`orm/ormu -> orm`（合理，子包在父包之上，但说明 orm 是单体）。
- L4 因子内部：`factor/{backtest,expr,research,runner,statistics} -> factor`，`runner` 依赖 5 个兄弟包，`expr -> research`、`research -> statistics`。其中 `statistics` 实际是纯数值库，却依赖 `factor`（johansen.go、neutral_allocation.go、pairs.go）。
- L5 链（真实顺序）：`goods -> script`；`strat -> goods, script`；`biz -> goods, strat, script, rpc`；`live -> biz, strat, rpc, script, script/hosts, live/scriptsignal`；`opt -> biz, strat`；`runtimeplan -> strat`；`script/hosts -> goods, opt, script`（`hosts/pairpicker.go` 依赖 `opt`，同层内最奇怪的一条）。
- L7：`entry` 依赖 web/dev、web/mcp、web/scriptmcp、research 等（组合根，合理）；`web/dev` 与 `web/live` 各自依赖 `web/base`、`web/mcp`、`web/scriptmcp`、`web/agent`、`web/openapi`；`web/agent -> web/mcp`、`web/agent -> web/scriptmcp`。

### 2.3 与 README 声明的差异

README 把 `data` 放在“数据层”（L3）、`strat` 放在 L5；实际依赖链为 `orm -> strat -> data -> biz -> {live, opt} -> runtime`（strat 还依赖 goods、derive、pricing、rule、script）。即 `data` 在 `strat` 之上。其余：`execution` 与 `strat/data` 无依赖；`factor` 只依赖 `calendar/orm`（干净）；`factor/backtest` 依赖 `execution`；`runtime` 同时依赖 `biz/data/execution/factor/factor/runner/strat/rpc`。

## 3. 规模与复杂度热点

### 3.1 最大文件（Top 30，行数）

- 2873  opt/reports.go
- 2377  biz/shared_order_mgr.go
- 2025  orm/ormo/order.go
- 1916  orm/kline.go
- 1903  biz/odmgr.go
- 1892  orm/questdb_visibility.go
- 1890  orm/ohlcv_series.go
- 1733  data/provider.go
- 1674  orm/symbol_state.go
- 1661  utils/banio.go
- 1643  opt/backtest.go
- 1603  web/dev/api_dev.go
- 1575  biz/tools.go
- 1560  data/feeder.go
- 1559  rpc/telegram.go
- 1556  runtime/runtime.go
- 1536  opt/hyper_opt.go
- 1526  factor/runner/runner.go
- 1481  config/biz.go
- 1477  biz/trader.go
- 1456  orm/kdata.go
- 1433  strat/main.go
- 1400  biz/odmgr_local.go
- 1395  biz/ledger.go
- 1387  orm/tools.go
- 1375  opt/tools.go
- 1372  biz/ts_order_mgr.go
- 1366  data/spider.go
- 1355  orm/series_repo.go
- 1344  web/live/biz.go

### 3.2 最长函数（行数 / 圈复杂度近似，Top 25）

圈复杂度用自写 go/ast 脚本统计（if/for/range/case/comm/&&/||），与 gocyclo 同口径略偏高。全仓库 11782 个函数，圈复杂度 >=30 的有 399 个。

- 1191 行, cyc=392, Run (factor/runner/runner.go)
- 517 行, cyc=181, storeTxn.memoryRead (execution/storage_memory_ops.go)
- 508 行, cyc=213, LifecyclePolicy.Propose (factor/policy.go)
- 498 行, cyc=144, replayMixedEngines (entry/mixed_factor_backtest.go)
- 473 行, cyc=125, newTrackedRollingPairsBuilder (factor/runner/rolling_pairs.go)
- 463 行, cyc=143, SharedOrderMgr.projectSnapshot (biz/shared_order_mgr.go)
- 429 行, cyc=144, OwnerExecutor.prepareRebalance (execution/rebalance.go)
- 422 行, cyc=133, explicitEntrySession.runFactorsLiveWithStartup (entry/factor_live.go)
- 413 行, cyc=149, Process.NewRuntime (runtime/runtime.go)
- 399 行, cyc=108, newResidualStatArbBuilder (factor/runner/pca_statarb.go)
- 385 行, cyc=97, downOHLCV2DBRangeWithOptions (orm/kdata.go)
- 369 行, cyc=101, newTrackedBasketsBuilder (factor/runner/baskets.go)
- 368 行, cyc=121, TSOrderMgr.poll (biz/ts_order_projection.go)
- 366 行, cyc=105, applyPairUpdate (strat/pair_update.go)
- 352 行, cyc=143, compiler.indicatorCall (factor/expr/compile.go)
- 331 行, cyc=86, loadStratJobsWithExchange (strat/main.go)
- 309 行, cyc=124, SharedOrderMgr.exitOpenOrders (biz/shared_order_mgr.go)
- 306 行, cyc=64, RebalanceBatchWeights (strat/batch_rebalance.go)
- 290 行, cyc=76, SharedAccountBorrow.StartObservedReports (execution/account_service_reports.go)
- 289 行, cyc=121, StratJob.openOrder (strat/base.go)
- 287 行, cyc=101, SharedAccount.applyTimeSeriesExit (execution/time_series_command.go)
- 284 行, cyc=122, buildFactorConfigsWithArchiveInspection (entry/factor_config.go)
- 281 行, cyc=81, collectOptLogWithRuntime (opt/hyper_opt.go)
- 269 行, cyc=69, ImportDataWithDeps (orm/tools.go)
- 265 行, cyc=85, SharedAccount.applyPendingCommand (execution/pending_command.go)

按圈复杂度排序的前 10（详见 cyc.txt）：`factor/runner.Run` 392、`LifecyclePolicy.Propose` 213、`NormalizePortfolioPolicyConfig` 185、`storeTxn.memoryRead` 181、`config.validateAdvanced` 150、`Process.NewRuntime` 149、`entry.replayMixedEngines` 144、`OwnerExecutor.prepareRebalance` 144、`SharedOrderMgr.projectSnapshot` 143、`compiler.indicatorCall` 143。

### 3.3 字段/方法最多的类型（Top 20）

- web/dev.DevServer  fields=33  methods=308
- orm.Queries  fields=5  methods=271
- web/live.apiHandlers  fields=6  methods=247
- strat.State  fields=72  methods=117
- strat.StratJob  fields=42  methods=142
- execution.Store  fields=17  methods=157
- orm.Catalog  fields=31  methods=120
- biz.TSOrderMgr  fields=33  methods=110
- runtime.Runtime  fields=48  methods=68
- config.Config  fields=80  methods=35
- opt.BTResult  fields=71  methods=43
- biz.OrderMgr  fields=27  methods=85
- core.State  fields=43  methods=64
- execution.SharedAccount  fields=23  methods=75
- execution.Book  fields=23  methods=74
- biz.AccountLedger  fields=33  methods=61
- execution.SharedAccountBorrow  fields=5  methods=86
- execution.PaperAdapter  fields=29  methods=58
- utils.BanConn  fields=27  methods=52
- orm/ormo.InOutOrder  fields=13  methods=64

说明：`orm.Queries`（271 方法）与 `orm/ormo` 下 sqlc 生成代码属生成物，不计入重构目标；`web/dev.DevServer`（308 方法）、`web/live.apiHandlers`（247）、`strat.State`（72 字段/117 方法）、`strat.StratJob`（42/142）、`config.Config`（80 字段）、`opt.BTResult`（71 字段）、`runtime.Runtime`（48 字段）、`core.State`（43 字段）是真正的“上帝对象”。

## 4. 复制粘贴与结构重复

工具：`mibk/dupl v1.1.0 -t 100`，范围为全部非测试 Go 代码，只发现 29 对克隆（阈值降到 60 token 也仅 162 对），整体重复率很低。克隆族如下。

| 族 | 位置 | 说明 / 可统一的抽象 |
|---|---|---|
| 终局结算 | execution/option_expiry.go:64-87 与 terminal_settlement.go:57-80；:367-386 与 :411-430 | 期权到期与终局结算两套近乎相同的流程，抽 `settleLeg(kind, ...)` 或策略表 |
| 双后端 SQL | orm/pg_srange.go:199-222 与 orm/srange.go:639-663；orm/questdb_visibility.go:844-867 与 868-891 | 两后端区间/可见性等待重复，抽 `Backend` 接口 + 共享一致性测试（保持 QuestDB WAL 规则） |
| 存储样板 | orm/kline_series_store.go:583-600 与 series_repo.go:1209-1226；orm/calendar_store.go:431-452 与 corp_action_store.go:364-385 | 版本化表“读-合并-写”样板，抽泛型 `versionedTable[T]` |
| 池初始化 | orm/ormo/db.go:5-31 与 orm/ormu/db.go:5-31（逐行相同 27 行） | 合并为一个 `sqlitedb` 包 |
| 统计 | factor/statistics/johansen.go 226-243 与 433-450；afml_stream_covariance.go:189-210 与 pca.go:67-88；copula.go 977-994 | 矩阵/特征分解辅助重复 |
| 因子装配 | factor/runner/baskets.go:1084-1115 与 pairs.go:761-792 | 构建器收尾逻辑相同 |
| 因子算子 | factor/operators.go:68-88 与 sectors.go:421-441 | 横截面变换辅助 |
| 订单管理 | biz/shared_order_mgr.go:1155-1174（两块各 10 行）；biz/trader.go:1176-1196 与 1295-1315 | 局部分支重复 |
| 跨包 | data/provider.go:932-951 与 strat/batch_state.go:25-43；strat/account_state.go:30-45 与 execution_state.go:18-33；entry/factor_banexg_live.go:111-126 与 hub_robot_config.go:89-102；data/open_interest_source.go:326-366 与 price_kline_source.go:443-483 | 外部数据源抽取模板重复（41 行），抽 `kvSource` 模板 |
| 其他 | execution/book.go:284-348、execution/legacy_sender.go、execution/intent_store.go、opt/reports.go、opt/tools.go、strat/base.go:250-268 与 622-640 | 局部分支 |

结构性重复（工具查不到、但文件名/职责成对出现）：

- `web/dev` 与 `web/live` 同名文件各有一份：`agent_api.go`、`connect_api.go`、`openapi.go`、`script_api.go`、`mcp_script.go`，两者还各自依赖 `web/mcp`、`web/scriptmcp`、`web/agent`、`web/openapi`。应抽共享传输层 + 两个薄的路由集合。
- 两套账本：`execution.Book`（23 字段/74 方法）与 `factor/backtest.Book`（35 字段/35 方法）。因子回测的账本是否可复用 `execution.Book`（回测用内存存储实现）值得论证，参见 XC-9。
- `strat.State` 与 `biz.AccountLedger`、`execution.SharedAccount` 各有一份账户状态视图。

## 5. 横切关注点一致性

### 5.1 日志
- 两个入口并存：`go.uber.org/zap`（191 个文件 import，`zap.` 使用 1136 次，用作 `log.Info("msg", zap.String(...))` 的字段）与 `github.com/banbox/banexg/log`（137 个文件，其实是 zap 的封装）。级别用量：Info 161、Warn 248、Error 149、Debug 39（含 `log.X(` 直调，字段型调用另算）。
- 另有 30 处 `fmt.Print*` 与 1 处 `log.Fatal`，`panic(` 105 处。
- 无统一的结构化字段约定（account、sid、run id 等）和请求/运行级 logger 注入。

### 5.2 错误
- 三套并存：标准 `errors`（471 个文件 import，`errors.New(` 2992 行、`errors.Is/As` 477 处）、`fmt.Errorf`（2488 行，只有 507 处带 `%w`，约 80% 的 Errorf 丢掉了原因链）、banexg `errs`（248 个文件，`errs.NewMsg` 1168 次、`errs.New` 523 次，带 code）。
- 边界处的结构化错误（MCP/Web 的 code、远程命令固定码）与内部错误混用，转换点分散。

### 5.3 context 传播
- `ctx context.Context` 形参 1674 处，说明大面积已传递；但非测试代码仍有 401 处 `context.Background()`，其中 `orm` 210、`execution` 40、`web/dev` 26、`biz` 23、`orm/ormo` 20、`data` 16。`orm` 的读写 API 大量不接收 ctx，取消信号无法贯穿到 SQL（README 声明“取消信号贯穿活动 SQL”只对部分路径成立）。
- `core.Ctx/StopAll` 作为进程级退出信号仍存在（2 处使用），符合 README，但 `ExitCalls` 全局回调表是隐式生命周期。

### 5.4 时间
- `time.Now()` 在非测试代码 266 处，其中 `execution` 67、`web/live` 40、`orm` 38、`biz` 21、`data` 18；`btime.UTCStamp/UTCTime` 只读真实时间，任务时钟走 `ClockState`。`execution` 里直接 `time.Now()` 使回放/回测下的确定性依赖人工纪律，应统一注入 `Clock`。

### 5.5 配置访问
- 配置已收敛为 `UnifiedConfig -> RunSpec -> Snapshot`，运行期经 `deps.Config`；仍残留 `config.DataDir`（进程变量，3 处写）、`orm.defaultCfg/defaultRun`（atomic.Pointer 默认配置）、`rpc.defaultCfg`、`os.Getenv` 45 处（分散读取环境变量，应集中到 `config` 一处解析）。

### 5.6 并发原语
- `sync.Mutex` 237、`sync.RWMutex` 98、`atomic.*` 115、`sync.Map` 38、`go func` 92、`deadlock.Mutex`（`orm/utils/exg/rpc` 使用 sasha-s/go-deadlock，其余用标准库，策略不统一）。没有统一的 goroutine 生命周期管理器（errgroup/supervisor）；92 处裸 `go func`，是泄漏与关闭顺序风险点。

## 6. 进程级可变全局状态

方法：go/ast 扫描非测试代码中的包级 `var`，保留在函数体内被赋值/增删/Store/Lock 的（排除 `Err*`）。共 188 个，分类如下，全清单见 `mutglobals.txt`。

| 类别 | 数量与例子 | 评价 |
|---|---|---|
| 以 `*Runtime`/`*apiHandlers`/`*Process` 为 key 的全局 map | runtime：`notifiers`、`notifierSink`、`perfTrackers`、`signalPush`、`signalPushSink`、`liveHooksMap`、`activeProcesses`；web/live：`loginGuards`、`stratGuards`、`powStates`；biz/entry：`scriptControllers`、`scriptDeps`、`factorLiveBindings` | 最差：实质是把本应是 Runtime/handler 字段的状态放全局，加锁且存在泄漏风险（需手工 delete），违背 README 声明 |
| 注册表（init 时写，运行期只读） | strat：`stratFactories/stratResolvers/scriptTAFuncs`；goods：`filterRegistry/producerRegistry`；opt：`factorRegistry/pairPickerRegistry`；factor/runner：`definitions/portfolioPolicies/scriptRegistrations`；factor/research：`modelRegistry`；data：`sourceDefinitions`；orm：`aggRules/fieldAggRules/fieldAdjRules/barFamilyMap`；entry：`extraCommands/extraGroups` | 可接受，但有 10+ 份各自实现的“加锁 map + 工厂”，应合成一个泛型 `registry.Registry[K,V]`，支持冻结（freeze）后无锁读 |
| 通过 atomic.Pointer 注入的钩子 | biz：`approvalNotifier/scriptPreAuthDefault`；entry：`scriptAllowRealAccount`；goods：`scriptFilterHost`；strat：`scriptHost`；web/scriptmcp：`devEnv/liveEnv/taskSubmitter`；rpc：`defaultCfg`、`orderManager/walletProvider/scriptProvider` | 反向依赖的补丁（上层包把实现“塞”进下层全局），应改为构造时传入端口 |
| 存储与连接 | orm：`defaultStorage`、`pool`（pgx）、`sqlitePools`、`trackedDBs`、`dbPathMap`、`schemaReady`、`srangesCache`、`compactStates/compactWorkers`、`heldKlineInsertLocks`、`insKlineLocks`、`legacyDump`、`adjSyncSeen/finSyncSeen/rollSyncSeen`；`IsQuestDB` | 47 个；`srangesCache` 是读路径热点，同时是 QuestDB WAL 写后读语义的一部分，应归属 `Storage` 实例 |
| 通知 | rpc：23 个（`channels`、`rpcReady/rpcClosed/rpcJoined/rpcName/rpcGeneration/rpcStopDone`、`telegramInstances`、`clientMap`、`creds`、`keyLastMap`、`dashBot`） | 手写的单例状态机，应封装为 `Notifier` 实例，由 Runtime 持有 |
| 核心 | core：`ExitCalls`、`killOn/killState/killSubs`、`Cache`（ristretto）；config：`DataDir/stratDir/langMsgs/venueCredsCache/systemProxyURL`；utils：`banClient/banServer/mailSender/emailQueue/langCache/tipRetryTimes`；com：`cronObj` | 熔断开关是故意设计为进程级（`core.TripKillSwitch`），其余应实例化 |
| 生成代码 | biz/aifea.pb.go、orm/kdata.pb.go 的描述符 | 忽略（pb 生成物） |

## 7. 构建与测试健康

- `go vet ./...`：0 条输出（干净）。
- 构建时间：冷缓存（独立 GOCACHE）`go build ./...` 墙钟 22.6s，user 139.5s，sys 18.7s（约 7 倍并行）；热缓存 3.3s。包数 61，其中 `orm`（43k 行）、`execution`（37k）、`biz`（28k）为关键路径上最长的单体编译单元，拆包可提高增量编译并行度。
- 测试文件比（测试行/源码行，见第 1 节表）：整体良好（biz 0.93、orm 0.92、entry 1.09、execution 0.79、data 0.82）。偏低的：`llm` 0.13、`opt/repro` 0.24、`core` 0.21、`research` 0.20、`orm/ormo` 0.31（含 sqlc 生成代码）、`derive` 0.35、`script` 0.37、`rpc` 0.40、`factor/research` 0.41、`utils` 0.42、`web/dev` 0.44、`factor/statistics` 0.48（18.5k 行统计算法仅 8.9k 行测试）。零测试：`orm/ormu`、`web`、`web/openapi`、`cmd/orderinspect`、`scripts/...`、`strat/examples`（几乎无）。
- 测试对分层的破坏：见 2.1。`runtime` 的测试代码是源码的 3.36 倍（16k 行测试对 4.8k 行源码），说明 Runtime 是装配+行为混合体，测试被迫做集成式验证。
- 仓库有 `go.work.sum` 与注释掉的 `replace banta => ../banta`，与 AGENTS.md “可直接修 banexg/banta”一致，但构建依赖的固定版本为 `banexg v1.0.0`、`banta v0.5.1`。

## 8. 目标架构（理想包布局与依赖方向）

设计原则：（1）依赖单向、可由 `go list` 自动校验；（2）契约（类型/接口/事件）与实现分离，下层定义“数据与端口”，上层给“实现”；（3）`DataSeries` 保持在最底层的 `series` 契约里，不加 typed OHLCV 快路径；（4）所有运行期状态挂在 `Runtime`，包级只允许常量、不可变表、冻结后的注册表；（5）Web/MCP/CLI 只做传输和装配，业务服务单一实现。

```
L0  kernel/     core(常量/版本) clock(btime+Clock 接口) xutil(utils 拆成 fsx/netx/textx/yamlx) errx(统一错误模型) logx(统一日志) registry(泛型注册表) lifecycle(原 internal/lifecycle + goroutine supervisor)
L0  conf/       config 类型与加载（只依赖 kernel，不依赖 rule/llm；校验器通过端口由上层注册）
L1  market/     calendar rule pricing（纯包，保持）  +  instrument(Instrument/Catalog/SID 契约类型，自 orm 抽出)
L2  series/     DataSeries、Values map[string]any、BarFamily、AggRule、DataSub/DataSubKey/FinDemand/DataEvent 契约、SeriesReader/SeriesWriter 端口（自 orm/strat/data 抽出）
L3  store/      Backend 接口 + questdb/ pg/（时序），sqlitedb/（订单、UI 任务、钱包；合并 ormo/ormu 的 db.go），catalog/、corp/、fin/、roll/、calendar_store；统一的一致性测试夹具（含 WAL 可见性等待）
L3  exg/        banexg 适配（场所会话、MarketCtx、日历/规则转换），依赖 market + series
L4  data/       provider feeder spider watcher refseries（只依赖 series 契约与 store，不再依赖 strat）  +  derive/
L4  ledger/     execution 拆分：ledger/book(多资产账本+dnum) ledger/owner(AccountOwner/SharedAccount) ledger/hub(RPC/恢复) ledger/venue(banexg 适配/Paper)
L4  quant/      statistics（纯数值，不依赖 factor） expr（表达式编译，不依赖 research）
L5  factor/     DAG/Session/policy（只依赖 series、quant）  factor/research  factor/backtest（复用 ledger/book）
L5  strat/      策略接口、StratJob、State（拆 State 为 Facts/Outputs/Jobs 子结构）；goods/ 选品（依赖 strat 契约反向，或上移到 L6）
L6  engine/     biz 拆分：engine/orders(odmgr、本地/共享/Hub 订单管理) engine/trader engine/roll(换月) engine/remote(远程命令与审批，依赖 notify 端口)  opt/ live/（依赖 engine，不依赖 web）  script/（goja 引擎）+ script/hosts（依赖 series 读服务端口，而不是 web/base）
L6  notify/     Notifier 端口 + adapters/{telegram,wework,webhook,email}（原 rpc 拆成端口与适配器，实例化）
L7  runtime/    Process/Runtime 组合根，持有所有实例化状态；Runtime 内部按子系统拆 builder
L8  app/        entry(CLI) + serve/{dev,live,mcp}：
                web/svc（共享服务：查询、任务、审批、agent、script，单一实现）+ web/dev web/live（仅路由与鉴权）+ web/mcp（工具注册）
```

依赖规则（可写成 `internal/archtest` 的 go list 断言，或 depguard 配置）：
- 下层不得 import 上层；同层仅允许规则表中明示的边。
- `data` 与 `ledger` 不得 import `strat/engine`；`script/hosts` 不得 import `web/*`；`notify` 适配器不得被 `engine` 直接 import（只经端口）。
- 包级可变变量白名单：生成代码与冻结注册表。

此布局对热路径的影响：包拆分与端口提取不改变数据结构与调用形态（端口接口值仅在装配时引入，热点 `DataSeries.Values` 读写、K 线聚合、订单撮合保持直接调用），预期性能损失 <1%。

## 9. 排序后的发现

### XC-1 数据层依赖策略层（`data -> strat`）：抽出 `series` 契约包
- 证据：data 非测试代码约 10 个文件 import strat；`strat.DataSub` 引用 113 次、`strat.StratJob` 93 次、`strat.NewState` 24 次、`NewWsSubJobRegistryWithState` 16 次；`data` 测试 21 个文件导入 strat。
- 问题：数据订阅契约定义在策略层，导致 data 只能放在 strat 之上；`strat` 又依赖 goods/derive/orm，形成 `orm -> strat -> data -> biz` 的单链，无法单独测试/发布数据层，也阻碍“任意时序数据”独立于策略使用。
- 建议方案：把 `DataSub/DataSubKey/FinDemand/DataEvent` 以及 `SeriesSource`、`SeriesReader` 端口迁到 `series` 契约包（与 DataSeries 同层）；`data` 对 job 的调用改为 `JobSink` 接口（`OnBar/OnSeries/OnFin`），由 `strat`/`engine` 实现；`NewWsSubJobRegistryWithState` 迁到 `engine`。
- 收益：恢复 data 在 strat 下方；data 测试不再引入策略层；可独立复用于研究与 MCP。
- 性能影响：接口调用在每根 K 线每 Job 一次，约 2ns 量级，<0.5%；保持 `Values map[string]any` 不变。
- 风险/工作量：L（改动面约 20 个文件、测试 30 余个）；优先级 P0。

### XC-2 基础层被反向污染：重排 L0/L1 并清理 6 条反向边
- 证据：`audit -> execution/factor/orm`、`com -> orm`、`config -> rule/llm`、`utils -> calendar`、`kb -> script`、`factor/runner -> script`；L0 内部 `config -> {btime,core,llm,utils}` 等 12 条同层边。
- 问题：“基础层”不是基础：任何包改动都可能触发全量重编；循环依赖随时可能出现（实际已靠把代码放在“恰好无环”的位置避免）；`core`（Ca 27）又含全局状态。
- 建议方案：`audit` 上移到 L5（或拆出 `audit/model` 供 L0 引用）；`com/price_state` 迁入 `market` 或 `store`；`utils/tf_utils` 迁入 `calendar`；`config` 去掉对 `rule/llm` 的类型依赖（校验用在上层注册的校验端口）；`kb` 不 import `script`，由 `script` 反向注册知识条目；`factor/runner` 的脚本钩子改为 `runner` 内定义接口 + `script` 实现并在 runtime 注入；`utils` 按职责拆成 `fsx/netx/textx/yamlx`（utils 目前 5.7k 行 16 文件，含 banio 1.6k 行）。
- 收益：编译图变浅，L0 真正稳定；`go list` 校验可落地。
- 性能影响：无。
- 风险/工作量：M；优先级 P0。

### XC-3 业务层缺少端口：`biz -> rpc`、`live -> web`、`script/hosts -> web/base|opt`
- 证据：biz 有 9 个文件 import rpc（order_notify.go、remote_command.go、telegram_order_manager.go 等）；`live/crypto_trader.go` 使用 `web.StartApiWithRuntimeDeps`；`script/hosts/data.go` 使用 `base.QuerySeries/SeriesArgs/SeriesResult`；`script/hosts/pairpicker.go -> opt`；atomic.Pointer 钩子（`approvalNotifier`、`scriptFilterHost`、`strat.scriptHost`、`web/scriptmcp.devEnv/liveEnv`）就是为绕开这些反向依赖而存在。
- 问题：下层通过全局钩子被上层“注入”，运行期状态不可见；`live` 启动 web，使 web 与 live 互相牵制；时序读取服务在 web 层，脚本引擎要穿透 web 才能读数据。
- 建议方案：`QuerySeries` 迁到 `data`（或 `series` 的读服务）；定义 `notify.Notifier`、`engine.ScriptHost`、`engine.ApprovalSink` 等小接口，由 `runtime` 在装配时传入 Runtime 持有；`live` 只提供 `Start/Stop`，Web 服务由 `entry/serve` 启动；`pairpicker` 迁到 `goods` 或 `opt` 反向注册。
- 收益：消除所有 L5->L7、L5 内部网状依赖；钩子全局变量消失（约 12 个）。
- 性能影响：无（装配期）。
- 风险/工作量：M；优先级 P0。

### XC-4 单体大包拆分：orm、execution、biz、web/dev、factor/statistics
- 证据：orm 43k 行 143 个导出类型，文件前缀聚类：kline(10)、series(7)、fin(5)、compact(5)、roll(4)、instrument(4)、bar(4)、questdb(3)、pg(3)、membership(3)、corp(3)；execution 37k 行 263 个导出类型：pending(12)、hub(11)、account(10)、store(9)、book(8)、storage(7)、banexg(6)、paper(5)；biz 28k 行：hub(16)、roll(6)、remote(6)、ts(4)；web/dev 22.7k 行 96 文件，`DevServer` 308 个方法；factor/statistics 18.5k 行 249 个导出类型 0 个接口。
- 问题：改一个文件即重编 40k 行；包内没有边界，因此 `orm` 全局状态 47 个、`orm.Catalog` 120 个方法；单测只能整包跑。
- 建议方案：`orm` 拆为 `series`（模型/聚合/复权）、`store`（Backend 接口与 questdb/pg 两实现及共享一致性夹具）、`catalog`（Instrument、别名、市场绑定）、`corp/fin/roll`（版本化表，用泛型 `versionedTable[T]`）、`sqlitedb`（ormo+ormu）；`execution` 拆为 `ledger/book`、`ledger/owner`、`ledger/hub`、`ledger/venue`、`ledger/store`；`biz` 拆为 `engine/orders`、`engine/hub`、`engine/roll`、`engine/remote`；`factor/statistics` 迁到 `quant/stat`（纯数值、去掉对 factor 的依赖）；`web/dev` 按路由域拆成子包，`DevServer` 用多个小 handler 结构。
- 收益：增量编译与测试并行度提升（冷构建关键路径缩短，估计 25~35%）；清晰的所有权边界；`Backend` 接口天然承载 QuestDB/TimescaleDB 双后端一致性测试，WAL 可见性逻辑只实现一次。
- 性能影响：纯包移动无影响；`Backend` 接口只用于 DB 层调用（毫秒级），0 影响。
- 风险/工作量：L（可分阶段，每个包一个 PR，依赖规则测试先行）；优先级 P1。

### XC-5 运行态全局变量收口：Runtime 关联的全局 map 与钩子
- 证据：第 6 节；`runtime` 的 7 个 `map[*Runtime]X` 全局 + 7 个锁；`web/live` 的 `loginGuards/stratGuards/powStates` 以 `*apiHandlers` 为键；`orm` 的 `defaultStorage/pool/srangesCache` 等 47 个；rpc 23 个；hook 约 12 个。
- 问题：与 README “运行状态只经显式依赖传递”矛盾；同进程内多个 Runtime（多任务）会互相影响，需要手工清理（泄漏风险）；`orm.IsQuestDB` 等全局让后端选择不可并存；测试需要串行并还原全局。
- 建议方案：每个子系统的状态改为 Runtime/handler 的字段（`runtime.notifier`、`perf`、`signalPush`、`liveHooks`），`Runtime.Close()` 统一回收；`orm` 全局存储移入 `Storage`，`srangesCache` 作为 `Storage` 字段；`rpc` 单例状态机改为 `Notifier` 实例；注册表合成泛型 `registry.Registry[V]`（`Register` 仅在 init 阶段，`Freeze()` 后无锁读）；仅保留 `core.TripKillSwitch`、版本常量与 pb 描述符为合法全局，并用 `internal/archtest` 的 AST 扫描白名单保障（本次评审的脚本 tool2 可直接复用）。
- 收益：多 Runtime 隔离可验证；消除泄漏；测试可并行。
- 性能影响：把 map 查找换为字段访问，通常略有收益；`srangesCache` 迁入实例后需保持同一把读锁，无损耗。
- 风险/工作量：M-L（逐子系统）；优先级 P1。

### XC-6 上帝函数与上帝对象：按状态机/表驱动拆分
- 证据：`factor/runner.Run` 1191 行/圈复杂度 392；`LifecyclePolicy.Propose` 508 行/213；`NormalizePortfolioPolicyConfig` 262 行/185；`storeTxn.memoryRead` 517 行/181；`Process.NewRuntime` 413 行/149；`SharedOrderMgr.projectSnapshot` 463 行/143；`TSOrderMgr.poll` 368 行/121；`StratJob.openOrder` 289 行/121；`strat.State` 72 字段/117 方法；`StratJob` 42 字段/142 方法；`config.Config` 80 字段；`opt.BTResult` 71 字段。
- 问题：无法单测、合并冲突集中、新增能力只能往里加分支；AGENTS 要求的“任意时序数据”路径上，这些函数同时处理 K 线与扩展列，修改风险高。
- 建议方案：`runner.Run` 拆成 `plan -> prepare -> loop(step) -> finalize` 的阶段对象，每阶段独立输入输出；`memoryRead` 用“操作类型 -> handler”的表；`NormalizePortfolioPolicyConfig/validateAdvanced` 用声明式字段校验表（tag 或 schema）；`NewRuntime` 拆成子系统 builder 链（每个 builder 返回 `Close`）；`strat.State` 按 Facts/Outputs/Jobs/Subs 拆为组合结构；`StratJob` 的 142 个方法按“订单操作/数据访问/事件”拆接口并保留 facade。
- 收益：圈复杂度峰值预期降到 <60；可独立测试。
- 性能影响：拆函数无影响；热路径（Job 分发、撮合）不引入接口，保持 <1%。
- 风险/工作量：L；优先级 P1。

### XC-7 统一横切基础设施：日志、错误、context、时钟
- 证据：5.1~5.4。zap 与 banexg/log 双入口；fmt.Errorf 2488 行仅 507 处 `%w`；`context.Background()` 401 处（orm 210）；`time.Now()` 266 处（execution 67）；92 处裸 `go func`。
- 问题：错误链丢失使排障困难；orm 不接收 ctx 使取消无法到达 SQL；直接 `time.Now` 破坏回测/回放确定性；日志字段不统一不利于检索。
- 建议方案：（1）`logx`：单一入口，`logx.FromContext(ctx)` 带 run/account/sid 字段，底层仍 zap；（2）`errx`：内部用 `fmt.Errorf("%w")`/sentinel，边界统一转换为带 code 的 `errs.Error`，加 `errorlint`/`forbidigo` 规则禁止 `errors.New` 丢链与 `context.Background()`；（3）orm/store API 全部 `ctx` 首参，删除 `context.Background()` 兜底；（4）`Clock` 注入到 execution/biz/data，禁止直接 `time.Now`（CI 用 forbidigo 排除 `btime`/`clock` 包）；（5）`lifecycle.Group` 包装 errgroup，统一管理 goroutine 与关闭顺序。
- 收益：取消语义完整、可确定性回放、排障友好。
- 性能影响：`ctx` 传递约 1 个指针参数，无可测影响；`logx.FromContext` 在热路径不得调用，使用预绑定 logger（与现有一致）。
- 风险/工作量：M（可按包逐步，lint 做门禁）；优先级 P1。

### XC-8 Web 层双份实现：抽 `web/svc` 共享服务
- 证据：`web/dev`（22.7k 行）与 `web/live`（12.4k 行）各有 `agent_api.go/connect_api.go/openapi.go/script_api.go/mcp_script.go`；二者均依赖 `web/base/mcp/scriptmcp/agent/openapi`，`web/dev.DevServer` 308 个方法，`web/live.apiHandlers` 247 个方法；`entry` Ce 43、web/dev Ce 31、web/live Ce 26。
- 问题：同一能力两处维护，行为漂移；巨型 handler 结构；Web 层直接装配业务（`QuerySeries` 在 web/base）。
- 建议方案：服务（查询、任务、审批、agent、脚本、openapi 文档）下沉到 `web/svc`（只依赖业务端口，不依赖 fiber），`web/dev` 与 `web/live` 只保留“路由 + 鉴权 + 序列化”；MCP 工具通过同一服务注册，REST 与 MCP 共用一套 schema 以保持 OpenAPI 一致；`DevServer/apiHandlers` 按资源拆小 struct。
- 收益：约可删除 5~8k 行重复/近重复代码（估计）；dev/live 行为一致。
- 性能影响：HTTP 层间接 1 次函数调用，可忽略。
- 风险/工作量：M-L；优先级 P1。

### XC-9 账本与回测的“双轨”：评估合并 `factor/backtest.Book` 与 `execution.Book`
- 证据：两个 Book（35 字段/35 方法 与 23 字段/74 方法）；`factor/backtest` 依赖 `execution` 与 `execution/dnum`；`strat.State`、`biz.AccountLedger`、`SharedAccount` 也各持账户视图；`execution` 里 `legacy_sender.go` 内部克隆。
- 问题：同一语义（现金、持仓、保证金、期权/债券）两份实现，易产生回测与实盘分歧；README 的目标是“资金、持仓、保证金统一由 execution.Book 记账”。
- 建议方案：因子回测用 `ledger/book` + 内存 `Store` 实现；`factor/backtest` 只留撮合与 PIT 规则；删除重复记账。需先做一致性对拍（现有 `opt/repro` 可扩展）。
- 收益：回测/实盘同源，减少对账分歧；删除约数千行。
- 性能影响：取决于 Book 内存实现的热路径开销，必须以基准验证，目标 <5%；若 Book 使用 `dnum` 精确十进制而回测用 float64，需评估（可保留 float 快路径适配，注意不引入 typed OHLCV 快路径，该约束仅针对 DataSeries）。
- 风险/工作量：L；优先级 P2。

### XC-10 双后端与存储样板：`Backend` 接口 + 泛型版本化表
- 证据：orm/pg_srange.go 与 srange.go 重复 24 行；questdb_visibility.go 内部重复 24 行；kline_series_store/series_repo、calendar_store/corp_action_store 的样板克隆；orm/ormo/db.go 与 orm/ormu/db.go 逐行相同；`orm.IsQuestDB` 全局布尔。
- 问题：QuestDB 与 TimescaleDB 的差异散落在条件分支，难以保证两者同步（AGENTS 要求同时维护）；WAL 可见性等待逻辑不集中。
- 建议方案：`store.Backend`（Insert/ReadRange/Replace/VisibilityWait/Alter）+ `questdb`、`pg` 两个实现，共享一套契约测试夹具（含 WAL 可见性/表替换前验证）；版本化元表用 `versionedTable[T]`。
- 收益：两后端对等性可由同一测试证明；删除克隆。
- 性能影响：热读路径（K 线批读）仍在后端实现内，接口只在 Repository 边界一次调用，<1%。
- 风险/工作量：L；优先级 P1（与 XC-4 的 orm 拆分同批做）。

### XC-11 抽象缺失导致测试依赖真实库
- 证据：A≈0（`orm` 3 个接口/143 类型；`execution` 9/263；`factor/statistics` 0/249；`opt` 0/35）；`runtime` 测试 16k 行对 4.8k 行源码；`data` 测试需要 strat/biz/factor 全套。
- 问题：包间只能整体集成测试，单元边界不稳。
- 建议方案：在消费方定义小接口（Go 习惯），例如 `SeriesReader`、`OrderStore`、`Clock`、`Notifier`、`VenueSession`，并提供内存实现作为测试替身；新增 `internal/archtest` 做依赖方向与全局变量白名单断言。
- 收益：测试更快、更局部；分层可自动守护。
- 性能影响：无（接口只在装配与慢路径使用）。
- 风险/工作量：M；优先级 P2。

### XC-12 复制粘贴的收尾项
- 证据：第 4 节克隆族（29 对，主要是 execution 终局结算、orm 存储样板、因子装配、数据源模板）。
- 问题：重复面小，不构成架构风险，但 `option_expiry`/`terminal_settlement` 两份终局结算流程若一方修改容易漂移。
- 建议方案：并入 XC-4/XC-10 的拆包工作顺带合并，不单独立项；合并 `ormo/ormu` 的 `db.go`。
- 收益/性能：小；无性能影响；工作量 S；优先级 P2。

### 附：优先级摘要
- P0：XC-1（data->strat）、XC-2（基础层反向边）、XC-3（端口缺失）。先写 `archtest` 锁定拓扑，再逐条清理。
- P1：XC-4（大包拆分）、XC-5（全局状态）、XC-6（上帝函数/对象）、XC-7（横切统一）、XC-8（web 双份）、XC-10（双后端 Backend）。
- P2：XC-9（账本合并）、XC-11（抽象/测试替身）、XC-12（克隆收尾）。

### 实施顺序建议
1. 加 `internal/archtest`（go list 依赖方向 + 全局变量 AST 白名单），先以“已知违规豁免清单”形式落地。
2. XC-1/2/3 契约包抽取（series、notify、script 端口），测试里的上行依赖同步迁到 testkit。
3. XC-5 全局状态收口与 XC-7 横切统一（lint 门禁）。
4. XC-4/10 按 orm -> execution -> biz -> web 的顺序拆包，每步以基准（K 线读取、回测吞吐、撮合）验证损失 <=5%。
5. XC-6/8/9 的重写在拆包后进行。
