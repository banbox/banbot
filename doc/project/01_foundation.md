# 01 基础层模块：core / config / utils / btime / com / internal / cmd / main / scripts / docker / audit

本文描述基础层的职责、文件地图、核心类型、配置加载链路、与其他模块的边界，以及修改时的注意事项。
内容描述当前源码的实现，改动具体行为前请以源码为准。
`utils/banio.go` 的协议细节见 [doc/banio.md](../banio.md)，本文只说明它在基础层中的位置。

## 定位与职责

基础层是所有业务包的地基，包括：

- **core**：常量、错误码、进程级版本号、`core.State`（单个 Runtime 的可变运行状态）、符号解析（`SymbolParser`）、少量兼容用的进程全局变量。
- **config**：配置体系。把 YAML 分层合并为 `UnifiedConfig`，产出只读的 `RunSpec`，再投影为 `Config`（旧 TS 视图）或 `Snapshot`（运行时视图）。也负责 run_policy 解析、账户/密钥、数据目录解析、语言包、原子写回。
- **btime**：时间语义。`ClockState` 是每个 Runtime 独立的回测/实盘时钟；另保留旧的包级时间函数与 `CurTimeMS` 全局。
- **com**：实时价格缓存（`PriceState`）、爬虫进度（`PairCopiedState`）、cron 调度器工厂（`Scheduler`）、旧版价格门面。
- **utils**：通用工具库。包括 BanIO TCP 通信（`banio.go`）、邮件、进度条、文件/CSV/gob、数学与指标（Sortino/Sharpe/Ulcer）、YAML 文本合并、时间周期换算、加解密等。
- **audit**：只读审计。数据刷新的差异分层（`StageRefresh`）、平盘告警（`DetectFlatMarket`）、历史资金费审计（`AuditFunding`）。只产出报告，不写库、不发单。
- **internal/testutil**：仅测试使用的集成测试门槛（`BANBOT_TEST_INTEGRATION=1`）。
- **cmd/ 与 main.go**：`main.go` 只调用 `entry.RunCmd()`。`cmd/orderinspect` 是一次性排查工具。
- **scripts/、docker/**：验收/性能脚本、镜像构建与 compose 样例。[`scripts/perf/`](../../scripts/perf/README.md) 对每项离线回测和实盘工作负载紧邻运行基线与候选，按中位数执行 5% 门禁。`--core-features` 增加配置化因子回放、时序信号与订单诊断的独立和联合采集校验，以及因子目录、Hub 查询、订单账本读取、停机记录和显式确定性比对。独有操作报告绝对成本及可用的候选对照差值，时序采集各模式要求订单、权益和统计逐字节一致。
  时序探针沿用 CLI 默认设置，关闭仅用于调试的死锁检测。采集对照两侧使用相同的 `opt` 测试包。配置化因子回放使用 280 根 bar 的归档。

## 目录/文件地图

| 路径 | 作用 |
| --- | --- |
| `main.go` | 进程入口，调用 `entry.RunCmd()` |
| `core/core.go` | `SetRunMode/SetRunEnv`（写全局）、`Sleep`（基于全局 `Ctx`） |
| `core/bt_features.go` | `BtFeatureLevel`（当前 17）：本构建的回测能力级别，必须单行 `const BtFeatureLevel = N`；bansite 编译前从源码解析它，拒绝无法满足配置中 `bt_*` 键的构建。1=滑点/资金费/空洞/回测末退市；2=退市与空洞按最后有效 bar 成交、运行中退市巡检、因子 PIT 宇宙、未知 `bt_*` 键 WARN；3=空洞/退市成交价规则与 `bt_delist_penalty_bps`、`gapExitPnlShare/delistExitPnlShare`、配对暂停与 `pausedPeriods`；4=因子/统计套利 `manifest.costs.funding_apr`（多头名义额近似资金费）、lifecycle policy 下未上市标的的 PIT 剔除；5=有序回测（issue 111）：所有影响成交的 map/集合遍历（同一根 bar 内逐品种 job 顺序、账户/挂单/批处理/轮动/钱包结算与钱包订单视图）在**所有**回测中按稳定键排序，不再依赖 `bt_strict`；<5 的构建对多品种策略同参数重跑结果不逐位一致，无新增配置键；6=同一 bar 时间内多品种的回放顺序改为中性哈希序 `hash(bar 时间, 品种, bt_bar_order_seed)`（issue 112，见 02_data_storage），不再按品种名升序，资金不足时不再系统性偏向字母靠前的品种；对单品种结果无影响，bansite 编译要求 ≥6；7=`bt_no_kline_download` 不依赖 `bt_strict`：回测不下载 K 线，`orm.FastBulkOHLCV`（静态品种池成交量过滤、品种/周期打分）改读库内已有数据；`bt_strict` 仍须带 `historical_coverage`，否则 FastBulk 以 “K-line download is disabled for strict backtests” 拒绝；上市时间未知（`ListMs==0`）的品种在非 strict 下只 WARN 并按库内数据读取；8=因子 PIT 修正：时点宇宙缩减对生产的五池相同静态池生效（仅 Reference 独有的标的不剔除）、statarb 按配对暂停同样生效、lifecycle policy 下持仓中退市/空洞的标的平仓并清洗 policy 状态后继续决策（见 07_factor_engine）、因子 Weights 存储回放中交易所当前市场表已不再列出、但库内 K 线范围与回测窗口相交的静态品种按库内记录解析并保留在池内（`orm.RetiredSymbolReplayable`、`goods.keepRetiredStaticPairs`，其余模式不放行）、PIT 比例门槛改为滚动分母（上一次被接受决策时的存活数）、策略条目键 `pit_min_universe_ratio`/`pit_delist_penalty_bps`，以及配对级结果 `Result.Pairs`、多空归因 `Result.Attribution`、panel 输出开关；9=因子 Weights 回放中，库内已知但窗口内无存量 K 线的静态池成员（窗口在其退市之后/上市之前）不再让回测以 InvalidSymbol 失败，而是本窗口跳过（WARN），全部成员都不可用才报错，statarb 腿不变；10=账户爆仓（`charge_on_bomb` 关闭时的 wallet BOMB）在**所有**回测模式（普通、优化试验、留出/全区间）下统一正常结束（退出码 0），不再以 "context canceled" 失败：爆仓 bar 上持仓以 `liquidation` 标签平仓，权益从爆仓时刻到回测窗口末为 0（总收益 −100%、最大回撤 100%、零权益曲线，Sharpe/Sortino/Ulcer/UPI 有限且无 NaN），`detail.json` 增加仅爆仓时出现的 `liquidated`/`liquidated_at_ms`/`liquidated_symbol`/`liquidated_reason`（见 08_entry_opt_web_rpc）；不爆仓的回测输出字节不变；11=统计套利中窗口内无任何已存 K 线的腿（池刷新已把该成员拿掉）不再让回测以 "pair ... has a symbol missing from this run's universe" 失败：含该腿的配对整次运行跳过（`PairResult.Unavailable/UnavailableLeg`，`run.json.skipped_pairs` 追加 `reason=leg_unavailable` 且带 `pair` 的条目，每对 `Gross` 份额不变、其余配对不放大），其余配对照常运行；全部配对都被跳过时回测正常结束（无交易、权益恒为初始值、`run.json.all_pairs_unavailable`）；ts 与 factor 输出、腿都有数据的 statarb 输出字节不变（见 07_factor_engine）；12=账户破产（issue 162）：任一时刻账户价值（钱包余额 + 由未平仓订单**当下**求和的浮动盈亏，`BanWallets.EquityWithOrders`；不用只在 `UpdateOds` 刷新的缓存 `ItemWallet.UnrealizedPOL`）≤ 0 即按爆仓处理，原因 `equity_depleted`（钱包保证金检查的强平仍为 `margin_liquidation`，`detail.json.liquidated_cause`），此后不再开仓，权益到窗口末为 0、总收益 −100%、最大回撤 100%、UPI 为负的有限值；回测收尾后余额仍 ≤ 0（末次平仓的滑点/手续费/资金费吃掉最后的正权益）同样是破产；爆仓前日收盘权益 ≤ 0（破产那一根 bar 或缓存浮盈的陈旧样本）按 0 计入 Ulcer，不再令 UPI 无定义；factor/statarb：决策点 NAV ≤ 0 时 `Book.Liquidate` 按最后标价平仓并核销为 0、不再决策，`run.json.Results[0].Liquidated/LiquidatedAtMS/LiquidatedCause/LiquidatedReason/LiquidatedNAV/WindowEndMS`；`charge_on_bomb: true`（余额重置后继续，等于中途追加本金）仍由该键单独启用，工作流不得启用；配置键 `bt_fresh_equity`（默认开，`*bool`，未设置即开）：权益曲线（plots/日权益/回撤/Sharpe/Ulcer/UPI）与破产判定共用同一份“余额 + 未平仓订单当下浮盈”，修正缓存浮盈陈旧样本造成的伪负权益与重复计亏；订单、成交、终值不变，多品种 ts 的曲线类指标与级别 11 不同；显式 `bt_fresh_equity: false` 只用于与旧结果对照（曲线回到缓存浮盈口径，破产判定仍用新鲜权益）；`EquityWithOrders` 仅对合约市场叠加订单浮盈，现货的 base 币已按市价计入钱包估值；13=因子/统计套利的近似资金费 `manifest.costs.funding_apr` 改按账户整体净多头名义额计：每个计价时刻 `max(0, 多头名义额合计 − 空头名义额合计) × funding_apr × 间隔`，净空头为 0（不付不收），纯多头组合与旧口径逐位一致、完全对冲组合为 0，缺 bar 的腿按最后有效名义额参与对冲，资金费只记账户级、不进品种归因（见 07_factor_engine `Book.accrueFunding`/`settleFunding`）；决策、目标权重与成交笔数不变，但下单量按 权重×NAV 缩放，所以含空头的组合 NAV 变高后成交额/手续费/滑点随之略变；ts（订单引擎）`bt_funding_apr` 不变（仅多头）；级别 12 没有单独发布的版本，`v0.7.90-trend.19` 即级别 13；14=因子/统计套利组合引擎的决策周期支持“聚合周期”（30m/2h/4h/8h/12h/3d/1w 等，由已存周期整除，读取时按时序引擎同一聚合规则合成；<14 的构建对此报 `series event missing field "open"`），已存周期与时序引擎结果逐笔不变；15=时序引擎近似资金费 `bt_funding_apr` 双边对称结算（正向费率下线性永续多头支付 `+cost`、空头收取 `-cost`，等名义 1:1 多空对冲净资金费为 0；`bt_legacy_approx_funding: true` 恢复单边仅扣多头口径），并支持策略级 `TradeStrat.RefineTF` 默认值与 `refine_tf` 子 K 线内因果序 `OnOrderChange` 补单撮合 |
| `core/data.go` | 全局变量与常量：运行模式/环境、`Version`、`UIVersion`、标签常量（EnterTag/ExitTag）、订单类型、`Ctx/StopAll/BotRunning` |
| `core/runtime_state.go` | `State` 及其类型安全访问器（pairs 准入快照、ban、no_enter、timeframe、JobPerf/PerfSta、OdBook、订单撮合开关、tf hits、exit 回调、Stop/Close）；另有大量 `Legacy*` 进程级门面 |
| `core/runtime_logger.go` | `(*State).Log()`：绑定的 logger，零值 State 返回 nop logger |
| `core/symbol_parser.go` | `SymbolParser`：带热/温缓存的 `Split(pair)`，策略可注入 |
| `core/common.go` | `Cache`（ristretto）与 `Setup()`；perf 导出；`IsFiat`；`Param` 超参数采样（正态映射）；`MarshalYaml`；legacy OdBook 索引；`AddExitCall/RunExitCalls` |
| `core/utils.go` | `SplitSymbol`（按 `/ : -` 切分）、`GroupByPairQuotes` |
| `core/calc.go` | `Ema`、`NumSet`（时间桶聚合） |
| `core/types.go` | `PerfSta/JobPerf`、`Param`、`TimeValueRange`、`ApiClient` 等数据结构 |
| `core/errors.go` | 错误码（-100 ~ -202）与 `errs.UpdateErrNames` 注册 |
| `config/types.go` | 旧 TS 视图的数据结构（`Config`、`RunPolicyConfig`、`AccountConfig`、`DatabaseConfig`、`APIServerConfig`…）；以及大量包级全局（`Accounts`、`Pairs`、`StakeAmount`…） |
| `config/unified.go` | `UnifiedConfig`、`PolicyV2`；`parseUnifiedLayers`、`decodeUnified`、`Validate`、`TimeSeriesConfig`、`MarshalYAML`；引擎常量 `time_series` / `factor` |
| `config/run_spec.go` | `RunSpec`（只读、不可变）、`FieldOrigin`（字段来源）、`LoadRunSpec`、`EffectiveYAML`、`Hash`、`ResolvePath`、CLI 覆盖记录 |
| `config/shallow.go` | v2 扁平化：`normalizeConfigLayer`（处理 `engine`、`factor` 块展开含 `universe`/`rolling_universe`、`execution.accounts` 别名、密码规范化） |
| `config/advanced.go` | `validateAdvanced`：data/execution/accounts/run_policy.factor（含 `.universe`/`.rolling_universe` 滚动池配置与 `.snapshot.universe` 分离校验）的允许键白名单与类型校验 |
| `config/migration.go` | 配置文件读取校验（`loadUnifiedSources`）与原子写回（`WriteConfigAtomic`，带路径锁、过期字节校验、临时文件 + rename） |
| `config/migration_unix.go` / `migration_windows.go` | 文件锁（unix 为 `flock`，windows 为 `LockFileEx` 独占锁，锁文件为 `<path>.migration.lock`）、权限保留、目录 fsync 的平台实现 |
| `config/runtime_config.go` | `LoadRuntimeSnapshot`（旧式直接构造 Snapshot）、`(*Config).NormalizeRuntime`（运行默认值与校验）、`NormalizeRunPolicies` |
| `config/snapshot.go` | `Snapshot`：运行时不可变配置视图（DataDir/StrategyDir/location），`cloneSnapshotConfig` 深拷贝 |
| `config/biz.go` | 旧全局安装器：`LoadConfig`、`GetConfig`、`ApplyConfig`（写 ~60 个包级全局 + `core.*` + `banexg.SetProxy`）、`SetRunPolicy`、`StaticPairs`、账户初始化、`Clone/Desensitize`、perf 加载、语言包、`ParsePairs` |
| `config/notify_runtime.go` | `(*Config).CopyNotifications`：`Config.Clone` 有意不带通知段（`Desensitize` 与 Web 视图依赖这一点），按账户运行时配置经它把 `rpc_channels`、`mail`、`webhook` 及该账户的 `rpc_channels` 引用深拷贝进来；`inbound=false` 时去掉所有 `type: telegram` 渠道（会开 bot 监听或仪表盘连接）及账户对它们的引用，并返回被去掉的渠道名 |
| `config/historical_coverage.go` | `HistoricalCoverageConfig`（回测历史覆盖声明的归一化与查询） |
| `config/common.go` | 代理解析 `GetExchangeProxy` / `ExchangeProxyOption`（进程内只解析一次；macOS 读 `scutil --proxy`；无代理时返回显式 `"no"`）、`refine_tf` 解析与缓存（`EnsureStratRefineTF`） |
| `config/exchange_capabilities.go` | 通过 banexg 适配器查询能力：`ExchangeUsesOpaqueSymbols`、`ExchangeDefaultLocation`；每个交易所名只创建一次适配器并缓存结果，且固定传 `Proxy="no"`（仅元数据，不发请求） |
| `config/output_dir.go` | `AllocateOutputDir`：用 `Mkdir` 作为原子占位，冲突时加 `_N` 后缀 |
| `config/cmd_types.go` | `CmdArgs`（CLI 参数集合）、`ArrString` |
| `config/cmd_biz.go` | `CmdArgs.Init`（会写全局 `DataDir`）、`parseTimeZone`、`SetLog`（安装 banexg 全局 logger） |
| `config/*_test.go` | 配置行为回归测试（含 `testdata/v0.5.7.yml` 旧版样例） |
| `btime/state.go` | `ClockState`：每 Runtime 时钟（回测为原子递增的模拟时间，实盘为 NTP 校正时间） |
| `btime/main.go` | 旧包级时间函数（`Time/TimeMS/Now`，读写全局 `CurTimeMS`）、`ParseTimeMS`、`ToDateStr*`、`ToTime`、`init()` 设置 `time.Local=UTC` |
| `btime/session_helpers.go` | UTC 虚拟交易日切与会话/Killzone 纯函数原语（`UTCSessionWindow`、`SessionUTC0/Asia/London/NewYork/USCash/CME`、`Killzone*`、`InUTCWindow`、`SessionDayIndex`、`SessionStartMS`、`MinutesIntoSession`、`IsNearSessionEnd`） |
| `btime/calendar_helpers.go` | UTC 日历分解、闰年/月末月初（TOM）、周内/月内第 N 个星期几、月度交割日、季节性月份窗口与跨周期定投触发原语（`UTCCalendarParts`、`IsLeapYearUTC`、`DaysInMonthUTC`、`DaysFromMonthStartUTC`、`DaysBeforeMonthEndUTC`、`IsTurnOfMonthUTC`、`DayOfWeekUTC`、`ISODayOfWeekUTC`、`NthWeekdayOfMonthUTC`、`LastWeekdayOfMonthUTC`、`IsNthWeekdayOfMonthUTC`、`IsMonthlyExpiryDayUTC`、`WeekOfMonthUTC`、`InMonthRangeUTC`、`IsFirstBarOfPeriodUTC`） |
| `btime/common.go` | `RetryWaits`：按 key 的指数退避等待表 |
| `com/price_state.go` | `PriceState`：bid/ask/bar 价格表、过期判断、基于 `SymbolParser` 的基础币映射 |
| `com/price.go` | 旧版价格门面（`GetPrice/SetPrice/...`）：按 exchange 懒绑定 `PriceState`，`init()` 初始化 |
| `com/price_live.go` | 实盘价格刷新（`EnsureLatestPrice`、`RefreshLatestPrice`、`GetBookTickers`，3 秒节流） |
| `com/market_state.go` | `PairCopiedState`（爬虫进度，原子 max）、`MarketState`（Prices + PairCopied，Runtime 所有） |
| `com/cron.go` | `Scheduler` 接口与 `NewScheduler*`（隔离 cron 实例）；`Cron()` 为旧单例 |
| `com/common.go` | 旧版 `PairCopied` 门面，`SetPairMs` 同时写 `core.LastBarMs` 全局 |
| `utils/banio.go` | BanIO：`BanConn`、`ServerIO`、`ClientIO`，消息编解码、压缩、可选 AES、重连、心跳（详见 banio.md） |
| `utils/misc.go` | `SplitSolid`、泛型集合工具（有序 `MapKeys` 一次构建并排序键切片）、`ParallelRun`（按序返回最小出错索引）、AES-GCM 加解密、语言检测、CPU profile（fgprof）、cron 对齐 |
| `utils/email.go` | 邮件队列 worker、`MailSender`（SMTP、附件、multipart） |
| `utils/yaml_merge.go` | `MergeYamlStr`：基于文本规则合并多份 YAML（保留键顺序、深合并） |
| `utils/file_util.go` | 目录复制/移动/删除、CSV 读写（可压缩）、通过 Excelize v2 读取 XLSX、K 线转字符串、文件尾部读取、gob 编解码 |
| `utils/biz_utils.go` | `PrgBar`、`StagedPrg`（分阶段进度）、`FillOHLCVLacks` |
| `utils/tf_utils.go` | `BuildOHLCV`（子周期合成粗周期）、`RoundSecsTF`、`SecsToTfNum`；`init()` 注册 `ws` 周期到 banexg |
| `utils/math.go` `num_utils.go` `metrics.go` `ulcer.go` `asset_score.go` `correlation.go` | 收益/风险指标（Sharpe/Sortino/Ulcer/回撤/期望）、KMeans、数值辅助、资产评分、相关性矩阵与图片渲染 |
| `utils/text_utils.go` `net_utils.go` `index.go` `file_util.go` | 文本/哈希/周期辅助、HTTP 响应包装、`utils.Setup()`（设置 `core.SysLang`） |
| `audit/funding.go` | `AuditFunding`：venue 资金费快照与账本的只读对账 |
| `audit/market.go` | `StageRefresh`（候选行与基线行比对，写入 staged 版本记录）、`DetectFlatMarket`（同周期多标的 OHLC 相同且零量的告警） |
| `audit/README.md` | 审计命令的使用说明与边界（只读，不 apply） |
| `cmd/orderinspect/main.go` | 一次性排查工具（读取 gob 订单，打印固定下标的订单） |
| `internal/testutil/integration.go` | `RequireIntegration(t)` 集成测试跳过门槛 |
| `scripts/` | `accept_backtest_baseline.sh`、`normalize_backtest_orders.py`、`architecture_performance.py`（及其测试与 .md）、`run_architecture_race.ps1`、`check_documentation_links.py`、`module_isolation_test.go`（build tag）、`typednil_test.go`（typed-nil 门禁，见「常见易踩坑」）、`china.py`（tushare 数据下载脚本） |
| `docker/Dockerfile` | 应用镜像：基于 golang:1.26.8，克隆 banstrats，内置 QuestDB 9.3.2，`bot init` |
| `docker/base/base.Dockerfile` `docker/base/Dockerfile` | 分阶段构建：基础镜像（预下载依赖）与增量镜像（`FROM banbot/banbase`） |
| `docker/bot.yml` `docker/db.yml` | compose 样例：应用容器（8000/8001）与 QuestDB 容器（9000/8812/9009） |
| `docker/READMD.md` `docker/base/README.md` | 镜像构建说明（文件名拼写 `READMD` 为原样） |

## 核心类型与接口

### core

- **`core.State`**（`core/runtime_state.go`）：一个 Runtime 的可变状态。字段分两类：
  - 公开字段（兼容直接访问，但并发读写需走访问器）：`Logger`、`RunMode`、`RunEnv`、`EnvReal`、`LiveMode`、`BackTestMode`、`ExgName`、`Market`、`IsContract`、`ContractType`、`Pairs`、`StopAll`、`BotRunning`、`ConcurNum`、`NumTaCache`、`ParallelOnBar`、`SysLang` 等。
  - 私有字段（必须走访问器，锁分别为 `flagsMu`、`admissionMu`(atomic 快照)、`lockOdMatch`、`tfPairHitsLock`）：`tFSecs`、`stgPairTfs`、`banPairsUntil`、`noEnterUntil`、`jobPerfs`、`stratPerfSta`、`odBooks`、`orderMatchTfs`、`ctx/cancel`、`exitCalls`。
  - 访问器族：`PairEnabled/SetPairs/SetAdmissionPair/SetAdmissionSnapshot`（准入快照）、`IsPairBanned/SetPairBanUntil`、`NoEnterUntilFor/SetNoEnterUntil`、`StrategyTimeFrame/SetStrategyTimeFrame/ReplaceTimeFrameState`、`JobPerf/JobPerfValue/SetJobPerf/PerfSta/SetPerfSta/PerformanceSnapshot/WithPerformance`、`GetOdBook/SetOdBook`、`OrderMatchEnabled/SetOrderMatchEnabled/ReplaceOrderMatchTfs`、`AddTfPairHits/DrainTfPairHits`、`OnExit`、`Stop`（幂等，取消 ctx、置 BotRunning=false、调用 StopAll 与 exitCalls）、`Close`（等价于 Stop）、`Context/Done/Sleep`、`BeginSimOrderMatch/EndSimOrderMatch`（回测撮合计数）。
  - 构造：`NewState(parent)` 派生私有 ctx。零值 State 需 `EnsureRuntimeMaps()`。
- **准入快照**：`admission atomic.Pointer[admissionSnapshot]`，写入时整体替换 map，热路径只做一次 atomic load。
- **`core.SymbolParser`**（`core/symbol_parser.go`）：`Split(pair) (base, quote, settle, id)`，缓存分热/温两级；策略类型 `SymbolParserStrategy func(pair) [4]string`，cache miss 时调用。
- **全局量**（`core/data.go`）：运行模式/环境、`TFSecs`、`Pairs`、`PairsMap`、`BanPairsUntil`、`NoEnterUntil`、`TfPairHits`、`JobPerfs`、`StratPerfSta`、`OdBooks`、`OrderMatchTfs`、`ExitCalls`、`Ctx`、`StopAll`、`BotRunning`、`ConcurNum`、`Version`、`UIVersion`。这些是 legacy 兼容面，新代码应走 `State`。
- **常量**：`RunModeLive/BackTest/Data/Other`；`RunEnvProd/Test/DryRun`；`EnterTag*`、`ExitTag*`；`OrderType*`；`MinStakeAmount=5.5`；`DelayBatchMS=3000`；`PrefMinRate=0.001`；`AmtDust=1e-8`。
- **错误码**（`core/errors.go`）：ErrRunTime(-100)、ErrBadConfig(-110)、ErrDb*(-120..-123)、ErrLiquidation/ErrLowFunds 等交易类(-130..)、ErrNet*(-140..)、ErrIO*(-150..)、ErrAuthFail(-200)、ErrRemoteError(-201)、ErrOutOfResource(-202)。

### config

- **`UnifiedConfig`**（`config/unified.go`）：`ConfigVersion`、`Root *Config`（根键，`RunPolicy` 必须为空）、`RunPolicy []*PolicyV2`（唯一策略列表）、`Data`、`Execution`、`AccountExecution`（按账户名的执行覆盖）。
- **`PolicyV2`**：内嵌 `*RunPolicyConfig`，另有 `Engine`、`ID`、`Account`、`CapitalWeight`、`Factor`、`ExplicitEngine`。
- **`RunSpec`**（`config/run_spec.go`）：`value`、`effective`（生效 YAML 的 map 视图）、`origins`（字段 → `FieldOrigin{Source, Kind}`）、`dataDir`、`strategyDir`、`args`。所有导出方法返回副本。
  - `Config()`、`Origin/Origins`、`Engines()`、`WithExecutionMode(mode, source)`（返回带 CLI 来源的新副本）、`RuntimeSnapshot()`（仅取 time_series 策略，返回 `*Snapshot`）、`EffectiveYAML(redact)`、`Hash()`、`ResolvePath(field)`（按来源文件解析相对路径）。
- **`Config`**（`config/types.go`）：旧 TS 视图的根结构。关键字段：`Env`、`MarketType`、`ExtraMarkets`（同交易所显式准入的附加市场，经 `config/runtime_config.go:NormalizeExtraMarkets` 规范化校验）、`ContractType`、`StakeCurrency`、`StakeAmount/StakePct/MaxStakeAmt`、`TimeRangeRaw/TimeStart/TimeEnd`（`TimeRange *TimeTuple`）、`TimeFrames/RunTimeframes`、`Pairs`、`RunPolicy []*RunPolicyConfig`、`Accounts map[string]*AccountConfig`、`Exchange *ExchangeConfig`、`Database *DatabaseConfig`、`APIServer`、`Mail`、`Webhook`、`RPCChannels`、`PairMgr`、`PairFilters`、`StratPerf`、`HistoricalCoverage`、`LLMModels`、`BTInLive`、`WatchJobs`、`FatalStop`。
- **`RunPolicyConfig`**（`config/types.go`）：`Name`、`TimeFrames/RunTimeframes`、`Pairs`、`Params`、`PairParams`、`StakeRate`、`MaxPair/MaxOpen/MaxSimulOpen/OrderBarMax`、`Dirt`（long/short/any）、`RefineTF`、`StopLoss`、`More`（`,remain` 收集未知键）、`defs`（超参定义缓存）。方法：`ID()`、`Key()`、`Param/Def/DefInt`（超参取值与定义）、`Require/Requiref`（策略构造期参数约束断言）、`PairDup`、`Clone()`、`ToYaml()`、`HyperParams()`。
  - `config/biz.go:RunPolicyConfig.Def/DefInt` 的参数定义为 nil 时只取 `Params` 中的配置值或默认值，不登记或修改 `defs`；`DefInt` 使用 `math.Round` 取整（半整数远离零）。非 nil 时登记超参定义，`DefInt` 标记整数并将舍入后的搜索边界分别扩展 `-0.49/+0.49`。
  - `config/biz.go:RunPolicyConfig.Require/Requiref` 与 `BadParamError`（`config/types.go`）：当断言条件为假时抛出携带 `core.ErrBadConfig`（`[BadConfig]`）的 `*BadParamError`（实现 `Error()`/`Unwrap()`/`BanError()`），供策略工厂声明跨参数合法性约束并由上层转换为标准 `Error: [BadConfig] <msg>` 退出。
- **`Snapshot`**（`config/snapshot.go`）：`value *Config`（克隆）、`DataDir`、`StrategyDir`、`location`。`View()` 只读；`Clone()`；`DefaultAccount()`；`Location()`；`ParsePath()`。
- **`CmdArgs`**（`config/cmd_types.go`）：CLI 参数集合。关键：`ExplicitFlags`（只有显式指定的 flag 才覆盖 YAML 中的零值）、`Configs`、`ConfigData`、`DataDir`、`NoDefault`、`TimeRange/TimeStart/TimeEnd`、`Pairs/TimeFrames`（Raw 形式需 `Init()` 解析）、`StakeAmount/StakePct`、`LogLevel/Logfile`、`TimeZone`、`Inited`。
- **`AccountConfig`**：`NoTrade`、`StakeRate`、`MaxStakeAmt`、`Leverage`、`MaxPair`、`MaxOpenOrders`、`APIServer *AccPwdRole`、`Exchanges map[string]*ExgApiSecrets`（`,remain` 收集 `<exchange>: {prod, test}`）。`GetApiSecretFor(exchange, env)` 为显式版本。
- **`DatabaseConfig`**：`Url`、`AutoCreate`、`DbType`（questdb/timescale，空则自动探测）、`SIDRegistryURL`、`MaxPoolSize`、`QdbMemPct`、`QdbMaxMemMB`、`Retention`。
- **`Snapshot`/`UnifiedConfig` 的关系**：`UnifiedConfig` 是输入模型（允许 v2 扁平策略与高级覆盖）；`Config` 是旧模型（不允许高级覆盖，`TimeSeriesConfig()` 会显式拒绝）；`Snapshot` 是运行时的克隆视图。

### btime

- **`ClockState`**（`btime/state.go`）持有原子模拟时间和展示时区。`Now()` 返回 UTC，实盘 `TimeMS()` 使用经 bntp 校正的 `UTCStamp()`，`DisplayLocation()` 供策略输出格式化。
- **`UTCSessionWindow` 与日内会话原语**（`btime/session_helpers.go`）：预定义锚点分钟常量（`UTC0Minutes`、`AsiaOpenMinutes/AsiaCloseMinutes`、`LondonOpenMinutes/LondonCashOpenMinutes/LondonCloseMinutes`、`NYKillzoneOpenMinutes/NewYorkOpenMinutes/USCashCloseMinutes/NewYorkCloseMinutes`、`CMEOpenMinutes/CMECloseMinutes`）及会话窗口（`SessionUTC0`、`SessionAsia`、`SessionLondon`、`SessionNewYork`、`SessionUSCash`、`SessionCME`、`KillzoneAsia/London/NewYork/LondonExit`）。函数：`NormalizeDayMinutes`、`InUTCWindow(ms, startMin, endMin)`（半开区间，支持 `startMin > endMin` 跨午夜窗口）、`SessionDayIndex(ms, anchorMinutesUTC)`（欧几里得向下整除切分锚点交易日）、`SessionStartMS`、`MinutesIntoSession`、`MinutesOfDayUTC`、`IsNearSessionEnd(barStartMS, barStopMS, closeMinutesUTC)`（自适应小于 1d 的任意 K 线周期判定 `(barStartMS, barStopMS]` 跨越日终时刻，`>= 1d` 返回 false）。
- **UTC 日历、季节性与跨周期定投原语**（`btime/calendar_helpers.go`）：基于外推格里高利历整数算术的零堆分配纯函数：`UTCCalendarParts(ms)`、`IsLeapYearUTC(year)`、`DaysInMonthUTC(year, month)`、`DaysFromMonthStartUTC(ms)`（1 日为 `0`）、`DaysBeforeMonthEndUTC(ms)`（当月最后一天为 `0`）、`IsTurnOfMonthUTC(ms, lastNDays, firstMDays)`、`DayOfWeekUTC(ms)`（`0=Sun..6=Sat`）、`ISODayOfWeekUTC(ms)`（`1=Mon..7=Sun`）、`WeekOfMonthUTC(ms)`（`1..5`）、`NthWeekdayOfMonthUTC(year, month, weekday, n)` / `IsNthWeekdayOfMonthUTC(ms, weekday, n)`、`LastWeekdayOfMonthUTC(year, month, weekday)` / `IsMonthlyExpiryDayUTC(ms, weekday)`、`InMonthRangeUTC(ms, startMonth, endMonth)`（`1..12` 闭区间，`startMonth > endMonth` 支持跨年季节窗口）、`IsFirstBarOfPeriodUTC(prevBarMS, curBarMS, period)`（支持 `"day"`/`"week"`[UTC 周一]/`"month"`/`"quarter"`/`"year"` 及其 `1d/1w/1M/1q/1y` 别名；`prevBarMS <= 0` 或非递增时间戳返回 `false`，跨周期精确每期触发一次）。
- **`RetryWaits`**（`btime/common.go`）：`SetFail(key)` 返回下次可重试时间戳；`NextRetry`、`Reset`。等待表默认 `3s, 6s, 12s, 30s`。

### com

- **`PriceState`**（`com/price_state.go`）：`bidPrices/askPrices`（按 side，加 `lockPrices`）、`barPrices`（加 `lockBars`）、`parser *core.SymbolParser`。方法：`GetPriceSafeExpAt`（无效返回 -1，法币直接返回 1）、`GetLastBarPriceAt`、`GetLastBarTimeAt`（最后一根 bar 价格的登记时间，无则 0；旧门面 `com.GetLastBarTime`）、`SetBarPriceAt/SetPriceAt/SetPricesAt`、`IsPriceEmpty`、`Reset`、`RefreshLatestPriceAt`（实盘刷新）。
- **`MarketState`**（`com/market_state.go`）：`Prices *PriceState`、`PairCopied *PairCopiedState`。`NewMarketStateWithExchange(exg, exchange)` 绑定适配器的符号解析。
- **`PairCopiedState`**：`values map[string][2]int64`（pair → [barMS, waitMS]），`lastBarMs`/`lastCopiedMs` 为 atomic，只增不减（`atomicMax`），删除时重算。
- **`Scheduler`**（`com/cron.go`）：`AddFunc/Start/Stop`，内部是 `banbox/cron/v3` 并使用 NTP 时钟。

### audit

- **`FundingSnapshot`**（venue 侧）、**`FundingLedgerSnapshot`**（账本侧）、**`FundingReport`**（`Matched/Missing/Conflicts/LedgerOnly`）。`AuditFunding(venue, ledger)` 为纯函数式比较，拒绝跨账户、重复 ID、窗口外行、未知 instrument。
- **`RefreshReport` / `RowChange`**：`StageRefresh` 的输出，基线行与候选行按 `(source, timeframe, sid, time)` 对齐。`FlatPolicy{MinSymbols, MinFraction}` 必须显式给出（`MinSymbols>=2`，`0<MinFraction<=1`）。

### utils（精选）

- **BanIO**：`IBanConn` 接口；`BanConn`（单连接的读写、订阅标签、等待结果、ping、Stop/Join）；`ServerIO`（`RunForever`、`Broadcast`、`SetVal/GetVal`、`WrapConn`）；`ClientIO`（`NewClientIOWithState` 绑定 State 生命周期，`NewClientIO*` 为兼容入口，会写全局 `banClient`）。
- **邮件**：`EmailTask`、`MailSender`（`SendMail`、`buildMessage`）；`StartEmailWorker` 启动一次性队列 worker；`SendEmail` 在未设置发件人时返回错误。
- **进度**：`PrgBar`（终端进度）、`StagedPrg`（多阶段加权进度 + 触发回调）。
- **并发**：`ParallelRun[T](items, concurNum, handle)`，返回出错下标最小的错误，出错后不再启动新任务。
- **YAML**：`MergeYamlStr(paths, skips...)`（文本规则合并）。
- **指标**：`UlcerAccumulator`、`CalcMaxDrawDown`、`CalcExpectancy`、`SharpeRatio*/SortinoRatio*`（float 与 decimal 两套）、`KMeansVals`（只返回非空簇，`RowGIds` 已按保留簇重编号）。
- **周期**：`BuildOHLCV`（子周期合成，支持额外列求和）、`RoundSecsTF`、`SecsToTfNum`。

## 关键流程

### 1. 配置分层与 RunSpec 构造（只读路径，推荐）

`config.LoadRunSpec(args, showLog)`（`config/run_spec.go`）按以下顺序执行：

1. 规范化 `args`：解析 `RawPairs/RawTimeFrames`（`utils.SplitSolid`）。
2. `ResolveDataDir(args.DataDir)`：显式值优先，其次环境变量 `BanDataDir`。`BanStratDir` 只从环境读取。
3. 组装源文件列表：未设 `NoDefault` 时依次加入 `$DATA/config.yml`、`$DATA/config.local.yml`（存在才加）；再追加 `args.Configs`，`$` 或 `@` 前缀相对 DataDir 解析；`ConfigData`（stdin/内联）作为 inline 层。
4. `loadUnifiedSources`（`config/migration.go`）读取文件，拒绝 `.json`；`parseUnifiedLayers`（`config/unified.go`）逐层处理：
   - `configDocument`：要求单个 YAML 文档、根为 mapping、不能有重复键。
   - `extractLLMSection`：单独抽出 `llm_models`（经 `llm.SubstituteEnvValue`）。模型的 `agent_share_trading_data` 缺省为 `false`，需在助手实际使用的模型上显式开启，模型继承不传递此权限。
   - `os.ExpandEnv` 作用在整段原始文本上后再 Unmarshal（见文末“已知限制与设计取舍”）。
   - `normalizeConfigLayer`（`config/shallow.go`）：去掉 `config_version`，展开 `factor` 块为扁平键，处理 `execution.accounts` 别名，规范密码为文本。
   - `validateV2Fields`：data/execution/accounts/run_policy 的结构与允许键校验。
   - `recordLayerOrigins` 记录每个字段的来源（用于 `EffectiveYAML` 与路径解析）；`mergeConfigLayer` 合并（`noExtends` 键整块替换，`timerange` 与 `time_start/time_end` 互斥）。
5. `decodeUnified`：根键经 mapstructure 解码到 `Config`；`accountExecutionKeys` 从账户中拆出；`run_policy` 逐项解码为 `PolicyV2`。
6. `applyLLMConfig`、`llm.ResolveModels`、`UnifiedConfig.Validate()`（单独校验：Root.RunPolicy 必须为空、账户存在、engine 合法、ID 唯一、capital_weight 合计不超过 1 等）。
7. `applyUnifiedArguments`：仅当存在 time_series 策略或显式时间范围时才调用 `Root.Apply(args)`（解析时间范围）。
8. `applyCLIOrigins`：把显式 CLI 覆盖写入 effective 与 origins（`Kind="cli"`）。

产出的 `RunSpec` 再由调用方转换：

- `spec.Config().TimeSeriesConfig()`：拒绝 factor 引擎、拒绝高级覆盖、拒绝 capital_weight/account/id，得到旧 `Config`。
- `spec.RuntimeSnapshot()`：只带 time_series 策略，经 `Config.NormalizeRuntime()` 补默认值并解析交易对，返回 `*Snapshot`。
- `spec.WithExecutionMode(mode, source)`：返回带 CLI 来源的副本（因子回测的 mode 选择）。

### 2. 旧全局安装路径（兼容）

`config.LoadConfig(args)`（`config/biz.go:92`）→ `GetConfig` → `LoadRunSpec` + `TimeSeriesConfig` → `ApplyConfig(args, cfg)`（`config/biz.go:~337`）。`ApplyConfig` 会：

- 设置 `Loaded=true` 并把配置写入约 60 个包级变量（`Accounts`、`Pairs`、`StakeAmount`、`Database`、`APIServer`…）。
- 调用 `core.SetRunEnv`、写 `core.ExgName/Market/ContractType/ConcurNum`。
- 调用 `initExgAccs`，写 `btime.LocShow`（时区）。
- 调用 `GetExchangeProxy` 并 `banexg.SetProxy`（进程级 HTTP 代理，所有后续 `NewHttpClient` 继承）；无代理时调用 `SetProxy("no")`。所有 `bex.New` 调用（`exg/biz.go` `createConfigured`、`config/exchange_capabilities.go`）都显式传 `Proxy` 选项，避免 banexg 在 `Init` 中再次探测系统代理并报错。
- 调用 `SetRunPolicy` 写 `RunPolicy` 全局。

唯一的业务调用方是 `biz/biz.go:60`。`LoadConfig` 在 `Loaded==true` 时直接返回，不会用新参数重新安装。

### 3. Runtime 运行配置归一化

`(*Config).NormalizeRuntime()`（`config/runtime_config.go`）为 Runtime 路径补默认值（LimitVolSecs=10、PutLimitSecs=180、AccountPullSecs=60、ConcurNum=2、CloseOnStuck=20、OrderBarMax=500、FatalStopHours=8、MarginAddRate=0.66、OpenVolRate=1、MinOpenRate=0.5、BTNetCost=15、OdBookTtl=500、NTPLangCode=none、ShowLangCode=zh-CN、SpiderAddr=127.0.0.1:6789、Env=dry_run），校验 `exchange`、`stake_currency`、`low_cost_action`，并通过 `parsePairs` 把短名转换为标准 pair（如 `BTC` → `BTC/USDT` 或 `BTC/USDT:USDT`），再 `NormalizeRunPolicies` 处理每个策略的 pairs、params、pair_params。

### 4. 原子写回

所有对配置文件的编辑应使用 `config.WriteConfigAtomic(path, expected, candidate)`（`config/migration.go:164`）：

- 同一路径加进程内锁 + 平台文件锁（`migration_unix.go` flock）。
- `expected` 必须是编辑器读取时的字节，不匹配则拒绝（防止覆盖并发修改）。
- 写入同目录临时文件 → 校验内容 → 再次校验源文件未变 → `os.Rename` → 目录 fsync；权限沿用原文件。

调用方：`web/dev/api_dev.go`（编辑配置文件、新建配置）、`entry/unified_backtest.go`、`entry/factor_resolved.go`。

### 5. 时间语义

- 每个 Runtime 应持有一个 `btime.ClockState`（回测推进模拟时间，实盘读取 NTP 时间）。
- 旧路径调用 `btime.TimeMS()/Time()/Now()` 读写包级 `CurTimeMS`（回测时为全局模拟时间）。当前仍有约 52 处 `btime.TimeMS()` 调用。
- `btime` 在把 Go 的 `time.Local` 设为 UTC 前保留主机时区。运行时展示使用 `Snapshot.Location()`，优先级为 `--tz`、顶层 `display_timezone`、主机时区。值使用 IANA 名称，`Local` 显式跟随主机，`UTC` 固定为 UTC。旧全局入口使用 `btime.DisplayLocation()`。CLI 将解析出的展示时区设为 Banexg 与 Banta 诊断日志的进程默认值。运行时 logger 使用自己的配置快照，日志前缀与结构化时间字段包含 UTC 偏移。
- K 线区间、内部时钟和运行时默认 cron 使用 UTC。无偏移的 YAML 时间按 UTC 解析。接收运行区间的 CLI 参数按展示时区解释无偏移输入，并转换为 Unix 毫秒。Unix 秒、Unix 毫秒与含偏移的 RFC3339 表示绝对时刻。区间支持紧凑日期的 `YYYYMMDD-YYYYMMDD` 写法，含连字符的时间可用 `..` 分隔。夏令时跳过或重复的本地时刻会被拒绝。有效配置导出将 CLI 区间边界固化为 UTC。

### 6. 价格与爬虫进度

- 新代码：Runtime 持有 `com.MarketState`，直接调用 `PriceState` 方法（带时间戳参数，便于测试）。
- 旧代码：`com.SetPrice/GetPriceSafe/...`（`com/price.go`）通过 `syncLegacyPriceParser()` 按当前 `core.ExgName` 懒绑定一个 `PriceState`，切换交易所时保留各自的价格表。
- 实盘价格：`com.EnsureLatestPrice`/`RefreshLatestPrice` 调 `exg.Default.FetchTickers`，3 秒节流，结果缓存 1.5 秒（`core.Cache`）。

### 7. 停止与清理

- `(*State).Stop()`：幂等。取消私有 ctx → 标记 `stopped` 并取出 `exitCalls` → 调用 `StopAll` → 置 `BotRunning=false` → 依次执行 exitCalls。`OnExit` 在 Stop 之后注册会立即执行。
- `(*State).Close()`：等价于 `Stop()`，不清空 map。
- 进程级：`core.AddExitCall` / `core.RunExitCalls`（旧路径，信号处理与 defer 共用）。`utils.StartCpuProfile` 通过它注册清理。

### 8. 审计（只读）

`entry/audit.go` 注册 `banbot tool data-audit` 子命令，调用：

- `audit.StageRefresh(baseline, candidate)`：以 `factor.VersionStore` 归档形式输出 staged 结果，只写候选记录，不删除基线独有行，不覆盖已存在的 stage 文件。
- `audit.DetectFlatMarket(rows, policy)`：统计同一 `(source, timeframe, time)` 下 OHLC 全相同且成交量为 0 的标的比例。
- `audit.AuditFunding(venue, ledger)`：比较交易所资金费与账本结算事件，输出差异报告。

## 配置项与外部依赖

### 数据目录与环境变量

| 名称 | 作用 |
| --- | --- |
| `BanDataDir` / `-datadir` | 数据目录（配置、日志、K 线、输出的根） |
| `BanStratDir` | 策略目录（`strat_dir`） |
| 环境变量展开 | `config` 文本内的 `${VAR}` / `$VAR` 会被展开（见文末“已知限制与设计取舍”） |

### 顶层配置键（节选，`config/types.go`）

- 交易环境：`env`（prod/test/dry_run，默认 dry_run；实盘只支持 prod/dry_run，`test` 在实盘启动时被拒绝）、`exchange.name`、`market_type`（spot/linear/inverse/margin…）、`stake_currency`（必填）、`pairs`、`pairlists`、`pairmgr`。
- 资金：`stake_amount`、`stake_pct`、`max_stake_amt`、`wallet_amounts`、`draw_balance_over`、`low_cost_action`（ignore/keepBig/keepAll）、`leverage`、`margin_add_rate`。
- 执行：`order_type`、`limit_vol_secs`、`put_limit_secs`（execution 路径忽略）、`stop_enter_bars`、`close_on_stuck`、`order_bar_max`、`max_open_orders`、`max_simul_open`、`fatal_stop`、`fatal_stop_hours`、`relay_sim_unfinish`、`take_over_strat`。
- 回测：`timerange` 或 `time_start/time_end`、`bt_net_cost`、`bt_strict`、`bt_bar_order_seed`（uint64 盐，默认 0；回测中同一 bar 时间多品种处理顺序的哈希盐，改变它即换一种确定性的"抽签"）、`bt_no_kline_download`（回测不下载 K 线写回共享库，缺数据时静默使用库内已有数据；单独开启可用，`bt_strict` 才要求 `historical_coverage`）、`bt_legacy_*`（历史兼容开关，含 `bt_legacy_approx_funding` 单边近似资金费兼容开关）、`bt_slippage_bps`（市价/止损成交的单边不利滑点，bp，0=关）、`bt_funding_apr`（回测中线性永续合约持仓的双边对称近似资金费，年化百分比，正向时多头支付、空头收取，0=关）、`bt_gap_bars` / `bt_gap_min_hours`（K 线空洞守卫与退市判定，见 05）、`bt_delist_penalty_bps`（退市强平在 `bt_slippage_bps` 之外额外的不利 bp，0=关）、`bt_fresh_equity`（默认开；权益曲线〔plots、日权益、回撤、Ulcer〕按未平仓订单当下求和而不是钱包缓存的 `UnrealizedPOL`，见 `opt/reports.go:BTResult.equityNow`、`config.Config.FreshEquity`；`false` 仅用于与旧结果对照）、`historical_coverage`。解析时 `config/biz.go:warnUnknownBtKeys` 按 `Config` 结构体 yaml 标签（`knownBtKeys`）对本构建不认识的顶层 `bt_*` 键打 WARN（非严格解析会静默忽略它们，WARN 带 `BtFeatureLevel`）。
- 时间与 K 线：`timeframes`、`run_timeframes`、`kline_source`、`concur_num`、`odbook_ttl`（execution 路径忽略）、`ntp_lang_code`、`show_lang_code`。
- 服务：`database`（url、auto_create、db_type、sid_registry_url、max_pool_size、qdb_mem_pct、qdb_max_mem_mb）、`api_server`（bind_ip、port、jwt_secret_key、users、CORS_origins）、`spider_addr`（默认 127.0.0.1:6789）、`mail`、`webhook`、`rpc_channels`、`signal_push`（enable、addr、secret、accounts、strategies、max_delay_secs；`Desensitize` 清空 secret）、`bt_in_live`、`llm_models`、`strat_perf`。
- 实盘 API 用户和账户的登录配置支持 bcrypt `pwd_hash`，并兼容原有 `pwd`。脱敏配置隐藏这两个字段。旧写路由角色及图表鉴权开关见 [实盘 API](08_entry_opt_web_rpc.md#47-实盘-api)。
- 实盘 MCP 由 `api_server.mcp.enable` 启用，默认关闭。`api_server.mcp.level` 和 `api_server.users[].mcp_level` 设定全局与用户上限，按 `read < operate < trade` 取较低者。缺省、未知级别及账户自动生成的登录用户均按 `read` 处理。
- `api_server.mcp.gateway_read` 单独启用节点侧只读入口。`token_env` 与 `token_file` 二选一，`grants` 为网关主体到账户列表，路由仅接受机器人运行时绑定的账户。网关进程使用独立 JSON 配置，见 [独立只读 MCP 网关](08_entry_opt_web_rpc.md#独立只读-mcp-网关)。
- `api_server.mcp.gateway_link` 让机器人主动出站注册到网关（`enable`、`url`、`node_id`、`label`、`token_env`/`token_file`、`dashboard_url`、`grants`、`write_actions`），仅在运行时绑定单账户时启用，脱敏配置省略。协议与写申请规则见 [反向注册节点](08_entry_opt_web_rpc.md#反向注册节点banbotnodev1)。
- MCP 写审批需要 `api_server.mcp.approvals.enable: true` 和 `api_server.enforce_legacy_write_roles: true`，仅支持 `RuntimeDeps` 的 `env: dry_run`。申请人在所有可访问账户上均须使用只读仪表盘角色，例如 `guest`。`approvals.node` 为稳定的节点标识，长度 1–64，仅允许 ASCII 字母、数字、`_` 和 `-`。每个账户和 JWT 用户名须恰好匹配一条 `rules` 规则，其中 `account` 和 `principal` 精确匹配，`actions`、`pairs`、`strategies` 分别精确列出允许的动作、品种和策略。审批配置及规则列表、白名单、额度映射随运行时配置快照复制。
- 规则的 `max_calls`（1–600）分别限制滚动一小时内新建的审批数和派发次数，`max_in_flight`（1–8）限制尚未收到回执或完成对账的派发数。每个节点、账户和申请人最多同时有 10 条未过期的待审批请求。`max_order` 与 `max_cumulative` 按币种分别限制单目标和滚动一小时的派发预览名义金额，涉及金额的币种须提供正有限值。平仓使用报价币，`force_enter` 使用 `legal`。中断派发对账后释放并发额度，滚动次数与名义金额仍计入原派发。
- `api_server.mcp.approvals.blocked: true` 阻止新申请和批准派发。在运行中的数据目录下创建固定文件 `mcp-approvals.block` 无需重启即可阻止后续派发检查通过，包括同一批次内尚未通过检查的平仓目标。文件存在或查询结果无法确认文件缺失时均按阻断处理。启用审批要求绝对数据目录路径和可用的本地审批库。动作映射及接口见 [实盘 MCP](08_entry_opt_web_rpc.md#实盘-mcp)。
- 真实账户审批：`api_server.mcp.allow_real_account`（默认 `false`）与 `approvals.enable`、`enforce_legacy_write_roles: true`、恰有一个可交易账户同时满足才生效，否则启动日志逐条列出缺项并保持关闭。生效时每条规则必须设置 `max_order`、`max_cumulative`、`daily_max_notional`（均为正的币种映射）、`daily_max_calls`、`max_calls`、`max_in_flight`、`pairs`、`strategies` 与 `valid_until`（RFC3339，不得超过加载时刻后 30 天，已过期不得加载），且 `account` 为该唯一账户；不满足的规则被拒绝加载并记录原因，一条也不剩则审批保持关闭。规则另可设 `valid_from`、`reduce_only`（只允许 `pause_entries`、`close_order`、`close_all_orders`、`disable_job`，在任何账户上与其它动作并列均为配置错误）、`allow_symbols`（在 `pairs` 之外再收窄）、`allow_params`（`set_job_params` 的名称及 `min`/`max`，仍须落在策略声明区间内）。`approvals.slippage_buffer`（0–0.1，真实账户缺省 0.005，模拟盘缺省 0）按 `价格×(1+缓冲)` 计预览名义金额；`approvals.max_consecutive_failures`（真实账户缺省 3，模拟盘缺省关闭）连续出现 `unknown`/`partial` 派发后自动触发熔断。
- 策略：`run_policy[]`（见 `RunPolicyConfig`）。v2 额外支持 `engine`（time_series/factor）、`id`、`account`、`capital_weight`、`factor{...}`（展开为扁平键）。
- 实盘（execution 路径）忽略或拒绝的键与能力：见 `05_biz_orders_live.md`「支持矩阵」。
- 高级覆盖：`data`（namespace、page_rows、prefetch_rows、prefetch_concurrency、page_bytes、archive、max_records、pit_policy）、`execution`（mode、store、history、sender_lease_dir、hub_socket、live_provider、funding_policy、order_mode、paper_fill_model、instruments、margin_rate…）、`accounts.<name>.<exec key>`。白名单见 `config/advanced.go` 的 `validateAdvanced`。

### 外部依赖

- banexg：价格符号语义（`exg.Default`、适配器能力 `PriceSymbolCapability`）、`banexg.SetProxy`、订单/K 线类型、`errs`、`log`（全局 logger）。
- bntp：NTP 校正时间（`bntp.Now/UTCStamp`，`bntp.LangCode`）。
- banbox/cron/v3：调度（NTP 时钟）。
- ristretto：`core.Cache`（进程级缓存，需 `core.Setup()`）。
- go-deadlock：多处互斥量（检测死锁，`deadlock.Opts.Disable` 默认关闭，`--deadlock` 打开）。
- zap、gopkg.in/yaml.v3、go-viper/mapstructure/v2、shopspring/decimal、felixge/fgprof、jackc/pgx（`pgconn` 错误判断）。
- 系统：`/proc/1/cgroup` 与 `/.dockerenv` 用于 `IsDocker`；`xdg-open/open/cmd start` 用于 `OpenBrowser`。

### 交易所语义的边界

`config` 只通过 banexg 适配器能力查询（`ExchangeUsesOpaqueSymbols`、`ExchangeDefaultLocation`），不按交易所名写分支。`parsePairs` 对 spot/linear/inverse 之外的市场只支持带 `/` 的完整 pair。

## 与其他模块的交互边界

- **entry**：唯一的命令入口。`entry/runtime_entry.go` 使用 `config.LoadRunSpec`，`entry/common.go` 注册命令，`entry/audit.go` 调用 `audit`。`main.go` 仅转发给 `entry.RunCmd()`。
- **biz**：`biz/biz.go` 调用 `core.Setup()`、`config.LoadLangMessages()`、`utils.Setup()`，并仍使用旧的 `config.LoadConfig`。
- **runtime / strat / orm / data / opt / live / web**：通过 `core.State`、`btime.ClockState`、`com.MarketState`、`config.Snapshot` 获取 Runtime 资源；旧代码仍使用包级 `core.*`、`config.*`、`btime.*`、`com.*`。
- **web**：`web/live/auth.go` 调 `config.GetApiUsers()`（旧路径）；`web/dev` 调 `config.WriteConfigAtomic`、`config.MergeConfigPaths`。
- **banexg / banta / banstrats**：通过 `exg`（`exg.Default`、`exg.NewPriceSymbolParser`）和 banexg 能力接口接入；策略仓库使用 `core.Param`（`PNorm` 等）和 `RunPolicyConfig.Def/DefInt`。
- **execution / factor**：`audit` 依赖 `execution.AccountKey`、`execution.CommittedEvent` 与 `factor.VersionStore`；`config` 的 factor 段由 `config/advanced.go` 校验，编译在 `entry/factor_*`。
- **llm**：`config` 解析 `llm_models` 并调用 `llm.ResolveModels`，`llm.SubstituteEnvValue` 负责环境变量替换。

## 扩展与修改指南

### 新增配置键

1. 在 `config/types.go` 的 `Config`（或 `RunPolicyConfig`）中加字段，带 `yaml` 与 `mapstructure` tag。根键会由 `decodeUnified` 自动解码。
2. 若字段是 map 或 list 且希望整块替换（而不是深合并），加入 `config/types.go` 的 `noExtends`。
3. 若含指针、map、slice，需同步更新深拷贝：`(*Config).Clone()`（`config/biz.go:830`）、`cloneSnapshotConfig`（`config/snapshot.go:55`）、`RunPolicyConfig.Clone()`（`config/biz.go:1133`）。
4. 若是密钥、口令，需更新 `(*Config).Desensitize()`（`config/biz.go:930`）与 `redactConfigFields`（`config/run_spec.go`）。
5. 默认值写在 `NormalizeRuntime`（Runtime 路径）。若旧路径 `ApplyConfig` 也需要，同步修改（注意两处默认值需保持一致）。
6. 若是高级覆盖（data/execution/accounts/factor），还要加入 `config/advanced.go` 的白名单，并在 `config/shallow.go` 的 `accountExecutionKeys` / `factorPolicyKeys` 中登记。
7. 修改 `Config` 结构后需检查 `DumpYaml` / `HashCode` / `EffectiveYAML` 的输出是否仍可回读（`config/shallow_test.go` 有往返测试）。

### 新增 CLI 参数

1. 在 `config/cmd_types.go` 的 `CmdArgs` 加字段。
2. 若需要覆盖 YAML，在 `config/run_spec.go` 的 `applyCLIOrigins` 中加分支（记录为 `Kind="cli"`），并在 `config/biz.go` 的 `applyArguments` 中同步。
3. 若参数需要 `Raw` 字符串拆分，在 `CmdArgs.Init()`（`config/cmd_biz.go`）中处理。
4. 注意 `ExplicitFlags`：只有显式指定才覆盖 YAML 的零值。

### 新增引擎或策略字段

- `UnifiedConfig.Validate`（`config/unified.go:422`）负责语义校验；`TimeSeriesConfig` 必须拒绝未知引擎或 time_series 不支持的字段。
- `PolicyV2` 的 `MarshalYAML`（`config/unified.go:45`）需要同步输出新字段。
- `PolicyV2` 的 `v2PolicyKeys` 与 `decodeUnified` 的 extras 结构需同步。

### 新增 Runtime 状态

- 在 `core.State` 中加私有字段，并配套访问器，锁与其他字段分开、粒度尽量细。
- 只读快照用 `maps.Clone` 返回副本，不要返回内部 map。
- 零值 State 的初始化放进 `EnsureRuntimeMaps()`。
- 不要新增包级全局；如果必须兼容旧代码，只在 `Legacy*` 门面中增加，并说明迁移路径。

### 新增时间或价格函数

- 优先接收 `*btime.ClockState` 或 `nowMS` 参数，不要直接读 `btime.TimeMS()`。
- 价格读写放在 `com.PriceState` 方法上，通过 `MarketState` 注入。旧门面只用于兼容。

### 新增错误码

- 在 `core/errors.go` 中加常量（沿用分组区间），并在 `init()` 的 `errs.UpdateErrNames` 中注册名称。

### 新增交易所相关逻辑

- 禁止在 banbot 中按交易所名写分支（参见 AGENTS.md）。应在 banexg 适配器补充 `PriceSymbolCapability` 或 `Info()` 元数据，然后在 `config/exchange_capabilities.go` 中读取。

### 版本与镜像

- 发版：修改 `core/data.go` 的 `Version`，并使用 `git tag`。
- 若 `web/ui` 有变化，需要重新编译前端，并更新 `UIVersion`。程序从 `UIVersion` 对应的 Release 下载 `dist.zip`。
- Docker：`docker/base/*.Dockerfile` 的 `go get -u` 与 `git pull` 会拉取最新依赖，修改时注意可复现性。

### 常见易踩坑

- 不要在 Runtime 路径调用 `config.LoadConfig` / `ApplyConfig` / `ParseConfig*`，它们会写全局。
- `config.GetDataDir()` 在未设置时直接 panic；Runtime 路径应使用 `ResolveDataDir` 或 `RunSpec.ResolvePath`。
- `core.Cache` 在 `core.Setup()` 之前为 nil，调用 `GetCacheVal` 或 `GetBookTickers` 会 panic。
- `btime.Time()` 等函数在 `core.BackTestMode` 为 true 且 `CurTimeMS==0` 时会用实际 UTC 时间初始化，之后需要有人推进。
- `utils.ParallelRun` 出错后不再启动新任务，但已启动的任务仍会执行完。
- `com.GetPrice` 使用 10 秒过期（10000 毫秒），`GetPriceSafe` 使用 60 秒过期（`PriceExpireMS`），两者不一致，请按调用场景选择。
- `core.IsFiat` 只检查子串 `USD` / `CNY`，凡包含这两个子串且不含 `/` 的符号都会按价格 1 返回。
- **`*errs.Error` 转 `error` 的 typed-nil 门禁**（`scripts/typednil_test.go`，根目录运行 `go test ./scripts/ -run TestNoUnguardedErrsErrorToError -count=1`）：banexg 的 `*errs.Error` 为 nil 指针时转成 `error` 接口是非 nil，会把「成功」变成「失败」（如 `func() error` 里 `return session.Start()`）。门禁一次性对整个模块做类型检查，凡静态类型 `*errs.Error` 的值未经 nil 守卫流入静态类型 `error` 的位置即失败；检查的种类为 assign、assign-tuple、return、return-tuple、var、var-tuple、field、send，不检查调用实参；`if x != nil` / `x == nil` 的 else 内对 `x` 的返回、直接的 `errs.New*(...)` 调用视为已守卫。修复优先（`if e := f(); e != nil { return e }; return nil`）；确认已被检查器看不到的方式守卫时，才加入 `typedNilAllowlist`（`文件|所在函数|种类: 表达式文本` → 理由，不含行号）。白名单里不再命中的条目同样使门禁失败，修好或改名后须删除。`testing.Short()` 时跳过；构建不通过的包会被跳过（只记日志），所以门禁只覆盖当前能编译的包。

## 已知限制与设计取舍

- 配置中的 `os.ExpandEnv` 作用于整段原文（含注释与密码里的字面量 `$`）；改为值级展开会让未加引号的 `port: ${PORT}` 变成字符串，因此保持整段展开。`llm_models` 段由 `extractLLMSection` 另行做值级展开。
- legacy 全局入口（`ApplyConfig` 写大量包级变量、`LoadConfig` 在 `Loaded==true` 后直接返回）为兼容保留；新路径使用 `RunSpec`/`Snapshot`/`Runtime` 隔离。
- `core.IsFiat` 为子串匹配，有意把 USDT/USDC 等稳定币视为价格 1。
- `State.LiveMode/EnvReal` 是供热路径直接读取的导出字段，读取不加锁，setter 仅在启动阶段调用。
- `scripts/china.py` 的 tushare token 从环境变量 `TUSHARE_TOKEN` 读取，端点可用 `TUSHARE_HTTP_URL` 覆盖，密钥不得写入代码库。
- `cmd/orderinspect` 为一次性排查工具，不属于正式功能。
