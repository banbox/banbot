# 01 基础层模块：core / config / utils / btime / com / internal / cmd / main / scripts / docker / audit

本文描述基础层的职责、文件地图、核心类型、配置加载链路、与其他模块的边界，以及修改时的注意事项。
内容描述当前源码的实现，改动具体行为前请以源码为准。
`utils/banio.go` 的协议细节见 [doc/banio.md](../banio.md)，本文只说明它在基础层中的位置。

## 定位与职责

基础层是所有业务包的地基，包括：

- **core**：常量、错误码、进程级版本号、`core.State`（单个 Runtime 的可变运行状态）、`Mode`/`EnvKind` 枚举。运行模式与环境只存在于 `core.State`，没有进程级标志；市场身份（`State.Markets()`）、品种、周期、ban/no_enter、绩效与订单簿状态也只存在于 `core.State`。
- **rtenv**（`rtenv/env.go`，位于 orm 同层）：`Env` 是一个 Runtime 构造一次、之后只读的共享句柄集合（`Core`、`Clock`、`Config *config.Snapshot`、`Symbols *orm.Catalog`、`Storage`、`Markets`），加 `ConfigView()`、`DataDir()`、`MarketOf(ins)`/`MarketOfSymbol`（品种所在市场，单市场回退，多市场且未命中返回 nil）和派生新 Env 的 `With(fn)`。`biz`、`data`、`goods`、`strat.State` 的依赖结构都内嵌同一个 `*Env`，只再加本包独有的句柄；`Env` 永不为 nil（空 Env 即“无依赖”）。
- **config**：配置体系。把 YAML 分层合并为 `UnifiedConfig`，产出只读的 `RunSpec`，再投影为 `Config`（旧 TS 视图）或 `Snapshot`（运行时视图）。也负责 `markets`/`venues`/`base_currency` 与账户场所绑定的校验和默认值、run_policy 解析、账户/密钥、数据目录解析、语言包、原子写回。配置只存在于 `Config`/`Snapshot` 值中，包内没有保存配置的包级变量。
- **btime**：时间语义。`ClockState` 是每个 Runtime 独立的回测/实盘时钟；没有包级模拟时钟：包级只有读真实时间的 `UTCStamp/UTCTime`，回测时间只存在于各 Runtime 自己的 `ClockState`。
- **com**：实时价格缓存（`PriceState`）、爬虫进度（`PairCopiedState`）、cron 调度器工厂（`Scheduler`）。价格与进度只有 `*PriceState` / `*PairCopiedState` / `*MarketState` 方法，没有包级读写函数。
- **utils**：通用工具库。包括 BanIO TCP 通信（`banio.go`）、邮件、进度条、文件/CSV/gob、数学与指标（Sortino/Sharpe/Ulcer）、YAML 文本合并、时间周期换算、加解密等。
- **audit**：只读审计。数据刷新的差异分层（`StageRefresh`）、平盘告警（`DetectFlatMarket`）、历史资金费审计（`AuditFunding`）。只产出报告，不写库、不发单。
- **internal/testutil**：仅测试使用的集成测试门槛（`BANBOT_TEST_INTEGRATION=1`）。
- **internal/archtest**：架构护栏测试。`TestLayerRules` 用 `go list` 读取包导入图，按 `layerOf` 层级表断言只能向下或同层依赖（L0 基础 < L1 市场事实 < L2 数据底座 < L3 数据/执行 < L4 因子 < L5 交易业务 < L6 runtime < L7 入口/web），并禁止 `sidewaysForbidden` 中的同层边；已知违规在 `allowedViolations` 中逐条登记，新增违规或已消失的登记项都会使测试失败。`TestGlobals` 用 AST 扫描非测试、非生成文件中的包级可变状态（map、`sync.*`、`atomic.*` 类型，或在函数体内被赋值/变更的 `var`，忽略 `Err*`），与 `globals_allowlist.txt` 比对；新增条目或遗留的已删除条目均失败，有意调整后用 `UPDATE_GLOBALS_ALLOWLIST=1 go test ./internal/archtest/ -run TestGlobals` 重新生成。`TestNoEnvMutationThroughValueCopies` 禁止在非测试代码中对值拷贝的依赖结构（内嵌共享 `*rtenv.Env` 指针）直接改写 `Core/Clock/Config/Symbols/Storage/Markets`：拷贝须先 `c.Env = deps.Env.With(nil)` 派生自己的 Env。
- **internal/registry**：泛型 `Registry[K, V]`：`Register`（重复键报错）、`MustRegister`、`Lookup/Get`、`Snapshot`、`Keys`（注册序）、`Names`（有序键排序）、`Clone`；`Freeze()` 后读取走不可变快照（无锁）且 `Register` 返回 `ErrFrozen`。每个实例相互独立。
- **internal/lock**：`Mutex`/`RWMutex` 默认是 `sync` 的类型别名；加构建标签 `-tags deadlock` 时切换为 `github.com/sasha-s/go-deadlock` 的类型。
- **cmd/ 与 main.go**：`main.go` 只调用 `entry.RunCmd()`。`cmd/orderinspect` 是一次性排查工具。
- **scripts/、docker/**：验收/性能脚本、镜像构建与 compose 样例。[`scripts/perf/`](../../scripts/perf/README.md) 对每项离线回测和实盘工作负载紧邻运行基线与候选，按中位数执行 5% 门禁。`--core-features` 增加配置化因子回放、时序信号与订单诊断的独立和联合采集校验，以及因子目录、Hub 查询、订单账本读取、停机记录和显式确定性比对。独有操作报告绝对成本及可用的候选对照差值，时序采集各模式要求订单、权益和统计逐字节一致。
  时序探针沿用 CLI 默认设置，关闭仅用于调试的死锁检测。采集对照两侧使用相同的 `opt` 测试包。配置化因子回放使用 280 根 bar 的归档。

## 目录/文件地图

| 路径 | 作用 |
| --- | --- |
| `main.go` | 进程入口，调用 `entry.RunCmd()` |
| `core/core.go` | `Sleep`（基于进程级 `Ctx`） |
| `core/mode.go` | `Mode`（`ModeOther/Live/Backtest/Data`）、`EnvKind`（`EnvDryRun/Test/Prod`）与 `ParseMode/ParseEnv`、`String()`（线协议名仍是 `RunMode*`/`RunEnv*` 常量）、`ModeBy(backtest, live)` |
| `core/bt_features.go` | `BtFeatureLevel`（当前 18）：本构建的回测能力级别，必须单行 `const BtFeatureLevel = N`；bansite 编译前从源码解析它，拒绝无法满足配置中 `bt_*` 键的构建。每一级引入的行为（滑点/资金费/空洞与退市成交规则、有序回测与中性同 bar 优先级、`bt_no_kline_download`、因子 PIT 宇宙、爆仓/破产的统一结束与 `bt_fresh_equity`、统计套利缺腿跳过、聚合决策周期、双边近似资金费与 `refine_tf`、`btime.BarInUTCWindow` 等策略辅助、回放边界与 `min_tf_score`）逐级写在该文件的声明注释里，以注释为准 |
| `core/killswitch.go` | 进程级熔断开关：`KillSwitchTripped`、`KillSwitch`、`TripKillSwitch`、`ResetKillSwitch`、`OnKillSwitch`；只阻止新的代理式真实账户写入，不平仓 |
| `core/data.go` | 进程级变量与常量：`Version`、`UIVersion`、标签常量（EnterTag/ExitTag）、订单类型、`Ctx/StopAll`、`ExitCalls`、`SysLang`；不含交易所、市场、品种或策略状态 |
| `core/runtime_state.go` | `State` 及其类型安全访问器（pairs 准入快照、ban、no_enter、timeframe、JobPerf/PerfSta、OdBook、订单撮合开关、tf hits、exit 回调、Stop/Close）；这些状态只能经 `*State` 方法访问 |
| `core/market.go` | `MarketRef`（一个已配置市场的纯数据身份：`Label`、`Profile`、`DataVenue`、`TradeVenue`、`Type`）与 `(*State).MarketRefs/MarketRef/MarketLabels` |
| `core/runtime_logger.go` | `(*State).Log()`：绑定的 logger，零值 State 返回 nop logger |
| `core/currency.go` | `IsFiat`：ISO 4217 代码精确匹配（大小写不敏感），稳定币/代币不是法币 |
| `core/common.go` | `(*State).DumpPerfs` perf 导出；`Param` 超参数采样（正态映射）；`MarshalYaml`；`AddExitCall/RunExitCalls`（进程级清理回调） |
| `core/utils.go` | `SplitSymbol`（按 `/ : -` 切分）、`FormatPairGroups`（日志分组输出，不解析品种） |
| `core/calc.go` | `Ema`、`NumSet`（时间桶聚合） |
| `core/types.go` | `PerfSta/JobPerf`、`Param`、`TimeValueRange`、`ApiClient` 等数据结构 |
| `core/errors.go` | 错误码（-100 ~ -202）与 `errs.UpdateErrNames` 注册 |
| `config/types.go` | 旧 TS 视图的数据结构（`Config`、`RunPolicyConfig`、`AccountConfig`、`DatabaseConfig`、`APIServerConfig`…）；常量 `DefAcc`（`"default"`）；包级 `DataDir`/`stratDir`（进程目录缓存，本包仅有的包级配置值） |
| `config/markets.go` | `MarketConfig`（`markets.<label>`）、`MarketKinds/MarketTypes/MarketAssets`、`(*Config).NormalizeMarkets`（市场、场所、基准货币、账户场所绑定、策略 `markets` 的校验与默认值）、`SingleMarket`、`MarketLabels`、`PolicyMarkets`、`TradeVenues`、`QuoteCurrencies`、`VenueOptions`、`(*AccountConfig).HasCredentials/TradesOn/Secret` |
| `config/credentials.go` | 账户凭据块 `ApiSecretConfig` 的方法（`Empty`、`Clone`、`Options`、`SecretValues`）、`CheckCredentials(venue, secret)`（按 `bex.Describe(venue).Creds` 校验必填字段，每个场所只读取一次描述）、`normalizeCredentialLayer`（`prod`/`test` 块的未知键与形状检查）、`redactAccountCredentials`（`EffectiveYAML` 的凭据遮蔽） |
| `config/universe.go` | `UniverseConfig`（`markets.<label>.universe` 与 `run_policy[].universe`：producer `symbols`/`index`/`future`/`producer`+`args`，排名 `top_by`/`max`/`min_value`/`back_period`，`filters`）、`FutureUniverseConfig`、`UniverseOf`、`normalizeUniverses` 校验 |
| `config/roll.go` | `RollConfig`（`markets.<label>.roll`：`rule` lead/calendar/venue、`rank`、`lead_days`、`expiry_days`、`guard_days`、`close_retry_bars`）与策略级 `roll` 取值常量 `RollPolicyAuto/Manual/CloseOnly`、`RollPolicyOf` |
| `config/api_security.go` `config/approval_real.go` | 实盘 API 登录防护/PoW 验证码/凭据强度的默认值与解析；MCP 审批规则的动作清单、有效期窗口与真实账户限额校验（见 08） |
| `config/unified.go` | `UnifiedConfig`、`PolicyV2`；`parseUnifiedLayers`、`decodeUnified`、`Validate`、`TimeSeriesConfig`、`MarshalYAML`；引擎常量 `time_series` / `factor` |
| `config/run_spec.go` | `RunSpec`（只读、不可变）、`FieldOrigin`（字段来源）、`LoadRunSpec`、`EffectiveYAML`、`Hash`、`ResolvePath`、CLI 覆盖记录 |
| `config/market_rules.go` | `MarketRules`（`markets.<label>.rules`：`class`/`symbols` 规则补丁，`Patches` 校验并解析为 `rule.Patch`，语义见 `10_rule.md`） |
| `config/shallow.go` | v2 扁平化：`normalizeConfigLayer`（处理 `engine`、`factor` 块展开含 `universe`/`rolling_universe`、`execution.accounts` 别名、密码规范化）；`normalizeMarketLayer`（拒绝已移除的根键 `removedRootKeys` 与嵌套在场所名下的账户凭据、拒绝 `markets.<label>` 下的未知键 `marketKeys` 与 `rules` 下除 `class`/`symbols` 之外的键、把标量写法的 `asset/kind/quote/settle` 与策略 `markets` 规范为列表） |
| `config/advanced.go` | `validateAdvanced`：data/execution/accounts/run_policy.factor（含 `.universe`/`.rolling_universe` 滚动池配置与 `.snapshot.universe` 分离校验）的允许键白名单与类型校验 |
| `config/migration.go` | 配置文件读取校验（`loadUnifiedSources`）与原子写回（`WriteConfigAtomic`，带路径锁、过期字节校验、临时文件 + rename） |
| `config/migration_unix.go` / `migration_windows.go` | 文件锁（unix 为 `flock`，windows 为 `LockFileEx` 独占锁，锁文件为 `<path>.migration.lock`）、权限保留、目录 fsync 的平台实现 |
| `config/runtime_config.go` | `LoadRuntimeSnapshot`（旧式直接构造 Snapshot）、`(*Config).NormalizeRuntime`（运行默认值与校验，含 `NormalizeMarkets`）、`NormalizeRunPolicies` |
| `config/snapshot.go` | `Snapshot`：运行时不可变配置视图（DataDir/StrategyDir/location），`cloneSnapshotConfig` 深拷贝 |
| `config/biz.go` | 目录解析（`GetDataDir/GetDataDirSafe/ResolveDataDir/GetLogsDir/GetStratDir`）、只解析不安装的读取入口（`GetConfig`、`ParseConfigs`、`ParseConfig`、`ParseYmlConfig`、`MergeConfigPaths`、`UpdateLocal`）、`(*Config).Apply`（CLI 覆盖与时间范围）、`StaticPairs`、`Clone/Desensitize/DumpYaml/HashCode`、`RunPolicyConfig` 方法、`LoadPerfsWithCoreState`、语言包（`LoadLangMessages`、`SetLangMsgs`、`GetLangMsgBy(lang, code, def)`） |
| `config/notify_runtime.go` | `(*Config).CopyNotifications`：`Config.Clone` 有意不带通知段（`Desensitize` 与 Web 视图依赖这一点），按账户运行时配置经它把 `rpc_channels`、`mail`、`webhook` 及该账户的 `rpc_channels` 引用深拷贝进来；`inbound=false` 时去掉所有 `type: telegram` 渠道（会开 bot 监听或仪表盘连接）及账户对它们的引用，并返回被去掉的渠道名 |
| `config/historical_coverage.go` | `HistoricalCoverageConfig`（回测历史覆盖声明的归一化与查询） |
| `config/common.go` | 代理解析 `ExchangeProxyOption(params)`（取场所参数中的 `proxy`，否则探测系统代理，进程内只探测一次；macOS 读 `scutil --proxy`；无代理时返回显式 `"no"`） |
| `config/output_dir.go` | `AllocateOutputDir`：用 `Mkdir` 作为原子占位，冲突时加 `_N` 后缀 |
| `config/cmd_types.go` | `CmdArgs`（CLI 参数集合）、`ArrString` |
| `config/cmd_biz.go` | `CmdArgs.Init`（`DataDir` 非空时写包级 `config.DataDir`）、`(*Config).ResolveDisplayLocation`、`SetLog`（安装 banexg 全局 logger） |
| `config/*_test.go` | 配置行为回归测试（含 `testdata/v0.5.7.yml` 旧版样例） |
| `btime/state.go` | `ClockState`：每 Runtime 时钟（回测为原子递增的模拟时间，实盘为 NTP 校正时间） |
| `btime/main.go` | 真实时间函数（`UTCStamp/UTCTime/MSToTime`，不依赖运行模式）、`ParseTimeMS`、`ToDateStr*`、`ToTime`、`init()` 设置 `time.Local=UTC` |
| `btime/session_helpers.go` | UTC 虚拟交易日切与会话/Killzone 纯函数原语（`UTCSessionWindow`、`SessionUTC0/Asia/London/NewYork/USCash/CME`、`Killzone*`、`InUTCWindow`、`BarInUTCWindow`、`BarTouchesUTCWeekdays`、`SessionDayIndex`、`SessionStartMS`、`MinutesIntoSession`、`IsNearSessionEnd`） |
| `btime/calendar_helpers.go` | UTC 日历分解、闰年/月末月初（TOM）、周内/月内第 N 个星期几、月度交割日、季节性月份窗口与跨周期定投触发原语（`UTCCalendarParts`、`IsLeapYearUTC`、`DaysInMonthUTC`、`DaysFromMonthStartUTC`、`DaysBeforeMonthEndUTC`、`IsTurnOfMonthUTC`、`DayOfWeekUTC`、`ISODayOfWeekUTC`、`NthWeekdayOfMonthUTC`、`LastWeekdayOfMonthUTC`、`IsNthWeekdayOfMonthUTC`、`IsMonthlyExpiryDayUTC`、`WeekOfMonthUTC`、`InMonthRangeUTC`、`IsFirstBarOfPeriodUTC`） |
| `btime/common.go` | `RetryWaits`：按 key 的指数退避等待表 |
| `com/price_state.go` | `PriceState`：按 sid 的 bid/ask/bar 价格表、按币种代码的价格表、过期判断、`RefreshLatestPriceAt`（实盘价格刷新，3 秒节流） |
| `com/price.go` | 价格过期常量（`const`，不可变）：`PriceExpireMS`（60 秒）、`PriceStrictExpireMS`（10 秒）、`Day10MSecs` |
| `com/market_state.go` | `PairCopiedState`（爬虫进度，键为 sid，原子 max）、`MarketState`（Prices + PairCopied，Runtime 所有）；构造 `NewMarketState` |
| `com/cron.go` | `Scheduler` 接口与 `NewScheduler*`（每个 Runtime 一个隔离 cron 实例；没有进程级单例） |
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
| `internal/lifecycle/` | 机器人生命周期事件日志（`journal.go`，各平台文件锁 `lock_*.go`），见 [05](05_biz_orders_live.md)「实盘停机记录」 |
| `_testcom/all.go` | 测试共享的 K 线样本数据（包名 `testcom`），无生产引用 |
| `internal/testutil/integration.go` | `RequireIntegration(t)` 集成测试跳过门槛 |
| `internal/archtest/` | `layers_test.go`（包分层规则与违规登记）、`globals_test.go` + `globals_allowlist.txt`（包级可变状态白名单）、`env_copy_test.go`（禁止经值拷贝改写共享 Env） |
| `internal/registry/registry.go` | 泛型注册表 `Registry[K,V]` |
| `internal/lock/lock.go`、`lock_deadlock.go` | `Mutex/RWMutex`，`deadlock` 构建标签切换为 go-deadlock |
| `scripts/` | `accept_backtest_baseline.sh`、`normalize_backtest_orders.py`、`architecture_performance.py`（及其测试与 .md）、`run_architecture_race.ps1`、`check_documentation_links.py`、`module_isolation_test.go`（build tag）、`typednil_test.go`（typed-nil 门禁，见「常见易踩坑」）、`china.py`（tushare 数据下载脚本）、`test_*.py`（脚本自测） |
| `scripts/perf/` `scripts/mcp-smoke/` `scripts/install/` | 离线性能门禁（`compare.py` 与 `probes`）、MCP 冒烟测试程序（`main.go`、`clients.go`）、安装脚本（`install.sh`/`install.ps1`） |
| `docker/Dockerfile` | 应用镜像：基于 golang:1.26.8，克隆 banstrats，内置 QuestDB 9.3.2，`bot init` |
| `docker/base/base.Dockerfile` `docker/base/Dockerfile` | 分阶段构建：基础镜像（预下载依赖）与增量镜像（`FROM banbot/banbase`） |
| `docker/gateway.Dockerfile` `docker/gateway.compose.yml` `docker/gateway.example.json` `docker/gateway.md` | 独立只读 MCP 网关的镜像、compose 与配置样例（见 [08](08_entry_opt_web_rpc.md)「独立只读 MCP 网关」） |
| `docker/bot.yml` `docker/db.yml` | compose 样例：应用容器（8000/8001）与 QuestDB 容器（9000/8812/9009） |
| `docker/READMD.md` `docker/base/README.md` | 镜像构建说明（文件名拼写 `READMD` 为原样） |

## 核心类型与接口

### core

- **`core.State`**（`core/runtime_state.go`）：一个 Runtime 的可变状态。
  - 构造期固定的字段全部私有，经 `core.NewState(parent, opts...)` 的 Option 写入（`WithMode/WithEnv/WithStartAt/WithMarkets/WithLogger/WithNetDisable/WithParallelOnBar/WithNumTaCache/WithConcurNum`），读取不加锁：`Mode()`、`EnvKind()`、`IsLive()`、`IsBacktest()`、`IsReal()`（live 且环境不是 dry_run）、`StartAt()`、`Markets()`、`NetDisabled()`、`ParallelOnBar()`、`NumTaCache()`、`ConcurNum()`、`Log()`。`NewStateWith(opts...)` 用后台 ctx 建派生/测试状态。`SetMode/SetEnv/SetNetDisable/SetMarkets/SetLogger/SetLogFile/SetStopAll` 只用于装配期和测试，不得与运行中的读取并发。
  - 其余私有字段必须走访问器，锁分别为 `flagsMu`、`admissionMu`(atomic 快照)、`lockOdMatch`、`tfPairHitsLock`：`tFSecs`、`stgPairTfs`、`banPairsUntil`、`noEnterUntil`、`jobPerfs`、`stratPerfSta`、`odBooks`、`orderMatchTfs`、`ctx/cancel`、`exitCalls`、`pairs`、`botRunning`、`checkWallets`。
  - 访问器族：`PairEnabled/SetPairs/SetAdmissionPair/SetAdmissionSnapshot/AdmissionPairs`（准入快照）、`IsPairBanned/SetPairBanUntil`、`NoEnterUntilFor/SetNoEnterUntil`、`StrategyTimeFrame/SetStrategyTimeFrame/ReplaceTimeFrameState`、`JobPerf/JobPerfValue/SetJobPerf/PerfSta/SetPerfSta/PerformanceSnapshot/WithPerformance`、`GetOdBook/SetOdBook`、`OrderMatchEnabled/SetOrderMatchEnabled/ReplaceOrderMatchTfs`、`AddTfPairHits/DrainTfPairHits`、`IsBotRunning/SetBotRunning`、`ShouldCheckWallets/SetCheckWallets`、`OnExit`、`Stop`（幂等，取消 ctx、置 botRunning=false、调用 `SetStopAll` 注册的回调与 exitCalls）、`Close`（等价于 Stop）、`Context/Done/Sleep`、`BeginSimOrderMatch/EndSimOrderMatch`（回测撮合计数）。
  - 零值 State 需 `EnsureRuntimeMaps()`；profiling 开关与 UI 语言不在 `State` 中（来自命令行参数与 `utils.GetSystemLanguage()`）。
- **准入快照**：`admission atomic.Pointer[admissionSnapshot]`，写入时整体替换 map，热路径只做一次 atomic load。
- **品种键**：运行期所有按品种登记的状态（价格、job/env、订单、ban、绩效、订阅、订单簿、成交）都以品种 sid（`orm.Instrument.ID`，int32）为键，同一代码可以同时出现在多个市场（各自是独立品种）。字符串只出现在配置与线协议边界：`Catalog.Lookup(symbol, market...)` 把名字解析为品种，同一代码在多个市场时返回 `symbol X is ambiguous: markets a, b; pass the market label`，写成 `label@symbol` 即指定市场；之后代码一直携带 `*Instrument`。
- **进程级变量**（`core/data.go`）：只有 `SysLang`、`ExitCalls`、`Ctx`、`StopAll`、`Version`、`UIVersion`（运行模式/环境、`netDisable`、`concurNum`、`numTaCache`、`startAt` 等只存在于 `core.State`）。`core` 不再持有缓存（异常合并缓存属于 `rpc`）。市场身份、品种列表、周期、ban/no_enter、tf hits、Job 绩效、订单簿和撮合周期没有包级变量或包级函数，只有 `*State` 字段与方法。
- **`core.MarketRef`**（`core/market.go`）：一个已配置市场的纯数据身份，用于日志、报告与 Web 载荷；带场所会话与账户的市场上下文是 `exg.MarketCtx`，由品种经 `orm.Catalog.MarketOf` 取得（见 [03](03_exchange_goods.md)）。
- **常量**：`RunModeLive/BackTest/Data/Other`、`RunEnvProd/Test/DryRun`（线协议与配置里的名字，对应 `Mode`/`EnvKind`）；`EnterTag*`、`ExitTag*`；`OrderType*`；`DelayBatchMS=3000`；`PrefMinRate=0.001`；`AmtDust=1e-8`。
- **错误码**（`core/errors.go`）：ErrRunTime(-100)、ErrBadConfig(-110)、ErrDb*(-120..-123)、ErrLiquidation/ErrLowFunds 等交易类(-130..)、ErrNet*(-140..)、ErrIO*(-150..)、ErrAuthFail(-200)、ErrRemoteError(-201)、ErrOutOfResource(-202)。

### config

- **`UnifiedConfig`**（`config/unified.go`）：`ConfigVersion`、`Root *Config`（根键，`RunPolicy` 必须为空）、`RunPolicy []*PolicyV2`（唯一策略列表）、`Data`、`Execution`、`AccountExecution`（按账户名的执行覆盖）。
- **`PolicyV2`**：内嵌 `*RunPolicyConfig`，另有 `Engine`、`ID`、`Account`、`CapitalWeight`、`Factor`、`ExplicitEngine`。
- **`RunSpec`**（`config/run_spec.go`）：`value`、`effective`（生效 YAML 的 map 视图）、`origins`（字段 → `FieldOrigin{Source, Kind}`）、`dataDir`、`strategyDir`、`args`。所有导出方法返回副本。
  - `Config()`、`Origin/Origins`、`Engines()`、`WithExecutionMode(mode, source)`（返回带 CLI 来源的新副本）、`RuntimeSnapshot()`（仅取 time_series 策略，返回 `*Snapshot`）、`EffectiveYAML(redact)`、`Hash()`、`ResolvePath(field)`（按来源文件解析相对路径）。
- **`Config`**（`config/types.go`）：旧 TS 视图的根结构。关键字段：`Env`、`Markets map[string]*MarketConfig`、`Venues map[string]map[string]any`（按场所 id 的 banexg 参数）、`BaseCurrency`、`StakeAmount/StakePct/MaxStakeAmt`、`TimeRangeRaw/TimeStart/TimeEnd`（`TimeRange *TimeTuple`）、`TimeFrames/RunTimeframes`、`Pairs`、`RunPolicy []*RunPolicyConfig`、`Accounts map[string]*AccountConfig`、`Database *DatabaseConfig`、`APIServer`、`Mail`、`Webhook`、`RPCChannels`、`PairMgr`、`PairFilters`、`StratPerf`、`HistoricalCoverage`、`LLMModels`、`BTInLive`、`WatchJobs`、`FatalStop`。
- **`MarketConfig`**（`config/markets.go`）：`Profile`、`Venue`（行情与下单同一场所的简写）、`Data`、`Broker`、`Type`、`Asset/Kind/Quote/Settle`（品种过滤）、`Adjust`（none/pre/post）、`Options`（覆盖在 `venues.<id>` 之上）、`Roll *RollConfig`（连续合约换月规则）、`Universe *UniverseConfig`（该市场的默认品种池）。`DataVenue()` = `Data` 否则 `Venue`；`TradeVenue()` = `Broker` 否则 `Venue`，空表示只能研究与回测。
- **`RunPolicyConfig`**（`config/types.go`）：`Name`、`Markets`（运行的市场标签，空 = 全部）、`Filters`、`Universe`、`Roll`（`auto`/`manual`/`close_only`，默认 auto）、`MinTfScore`、`TimeFrames/RunTimeframes`、`Pairs`、`Params`、`PairParams`、`StakeRate`、`MaxPair/MaxOpen/MaxSimulOpen/OrderBarMax`、`Dirt`（long/short/any）、`RefineTF`、`StopLoss`、`More`（`,remain` 收集未知键）、`defs`（超参定义缓存）。方法：`ID()`、`Key()`、`Param/Def/DefInt`（超参取值与定义）、`Require/Requiref`（策略构造期参数约束断言）、`PairDup`、`Clone()`、`ToYaml()`、`HyperParams()`。
  - `config/biz.go:RunPolicyConfig.Def/DefInt` 的参数定义为 nil 时只取 `Params` 中的配置值或默认值，不登记或修改 `defs`；`DefInt` 使用 `math.Round` 取整（半整数远离零）。非 nil 时登记超参定义，`DefInt` 标记整数并将舍入后的搜索边界分别扩展 `-0.49/+0.49`。
  - `config/biz.go:RunPolicyConfig.Require/Requiref` 与 `BadParamError`（`config/types.go`）：当断言条件为假时抛出携带 `core.ErrBadConfig`（`[BadConfig]`）的 `*BadParamError`（实现 `Error()`/`Unwrap()`/`BanError()`），供策略工厂声明跨参数合法性约束并由上层转换为标准 `Error: [BadConfig] <msg>` 退出。
- **`Snapshot`**（`config/snapshot.go`）：`value *Config`（克隆）、`DataDir`、`StrategyDir`、`location`。`View()` 只读；`Clone()`；`DefaultAccount()`；`Location()`；`ParsePath()`。
- **`CmdArgs`**（`config/cmd_types.go`）：CLI 参数集合。关键：`ExplicitFlags`（只有显式指定的 flag 才覆盖 YAML 中的零值）、`Configs`、`ConfigData`、`DataDir`、`NoDefault`、`TimeRange/TimeStart/TimeEnd`、`Pairs/TimeFrames`（Raw 形式需 `Init()` 解析）、`StakeAmount/StakePct`、`LogLevel/Logfile`、`TimeZone`、`Inited`。
- **`AccountConfig`**：`Venue`（下单场所）、`Prod`/`Test *ApiSecretConfig`（`api_key`/`api_secret`/`password`/`uid`/`token`/`extra`；`extra` 是场所专有的账户选项；`Empty()` 判空，`Options()` 生成 banexg 账户选项：`ApiKey`/`ApiSecret`/`Password` 总是输出，`UID`/`Token` 非空时输出，`extra` 的键经 `utils.SnakeToCamel` 后原样输出且不能覆盖凭据字段；`SecretValues()` 列出除 `uid` 外的全部密钥字符串，供日志/报错清洗）、`NoTrade`、`StakeRate`、`MaxStakeAmt`、`Leverage`、`MaxPair`、`MaxOpenOrders`、`RPCChannels`、`APIServer *AccPwdRole`。`Secret(venue, env)` 按环境取凭据（账户绑定到其他场所时返回空凭据，永不为 nil）；`TradesOn(venue)` 在账户绑定该场所或未绑定（纸面账户）时为真；`HasCredentials()`。
- **`DatabaseConfig`**：`Url`、`AutoCreate`、`DbType`（questdb/timescale，空则自动探测）、`SIDRegistryURL`、`MaxPoolSize`、`QdbMemPct`、`QdbMaxMemMB`、`Retention`。
- **`Snapshot`/`UnifiedConfig` 的关系**：`UnifiedConfig` 是输入模型（允许 v2 扁平策略与高级覆盖）；`Config` 是旧模型（不允许高级覆盖，`TimeSeriesConfig()` 会显式拒绝）；`Snapshot` 是运行时的克隆视图。

### btime

- **`ClockState`**（`btime/state.go`）持有原子模拟时间和展示时区。`Now()` 返回 UTC，实盘 `TimeMS()` 使用经 bntp 校正的 `UTCStamp()`，`DisplayLocation()` 供策略输出格式化。
- **`UTCSessionWindow` 与日内会话原语**（`btime/session_helpers.go`）：预定义锚点分钟常量（`UTC0Minutes`、`AsiaOpenMinutes/AsiaCloseMinutes`、`LondonOpenMinutes/LondonCashOpenMinutes/LondonCloseMinutes`、`NYKillzoneOpenMinutes/NewYorkOpenMinutes/USCashCloseMinutes/NewYorkCloseMinutes`、`CMEOpenMinutes/CMECloseMinutes`）及会话窗口（`SessionUTC0`、`SessionAsia`、`SessionLondon`、`SessionNewYork`、`SessionUSCash`、`SessionCME`、`KillzoneAsia/London/NewYork/LondonExit`）。函数：`NormalizeDayMinutes`、`InUTCWindow(ms, startMin, endMin)`（半开区间，支持 `startMin > endMin` 跨午夜窗口）、`SessionDayIndex(ms, anchorMinutesUTC)`（欧几里得向下整除切分锚点交易日）、`SessionStartMS`、`MinutesIntoSession`、`MinutesOfDayUTC`、`IsNearSessionEnd(barStartMS, barStopMS, closeMinutesUTC)`（自适应小于 1d 的任意 K 线周期判定 `(barStartMS, barStopMS]` 跨越日终时刻，`>= 1d` 返回 false）。
- **UTC 日历、季节性与跨周期定投原语**（`btime/calendar_helpers.go`）：基于外推格里高利历整数算术的零堆分配纯函数：`UTCCalendarParts(ms)`、`IsLeapYearUTC(year)`、`DaysInMonthUTC(year, month)`、`DaysFromMonthStartUTC(ms)`（1 日为 `0`）、`DaysBeforeMonthEndUTC(ms)`（当月最后一天为 `0`）、`IsTurnOfMonthUTC(ms, lastNDays, firstMDays)`、`DayOfWeekUTC(ms)`（`0=Sun..6=Sat`）、`ISODayOfWeekUTC(ms)`（`1=Mon..7=Sun`）、`WeekOfMonthUTC(ms)`（`1..5`）、`NthWeekdayOfMonthUTC(year, month, weekday, n)` / `IsNthWeekdayOfMonthUTC(ms, weekday, n)`、`LastWeekdayOfMonthUTC(year, month, weekday)` / `IsMonthlyExpiryDayUTC(ms, weekday)`、`InMonthRangeUTC(ms, startMonth, endMonth)`（`1..12` 闭区间，`startMonth > endMonth` 支持跨年季节窗口）、`IsFirstBarOfPeriodUTC(prevBarMS, curBarMS, period)`（支持 `"day"`/`"week"`[UTC 周一]/`"month"`/`"quarter"`/`"year"` 及其 `1d/1w/1M/1q/1y` 别名；`prevBarMS <= 0` 或非递增时间戳返回 `false`，跨周期精确每期触发一次）。
- **`RetryWaits`**（`btime/common.go`）：`SetFail(key)` 返回下次可重试时间戳；`NextRetry`、`Reset`。等待表默认 `3s, 6s, 12s, 30s`。

### com

- **`PriceState`**（`com/price_state.go`）：`bidPrices/askPrices`（按 side，键为 sid，加 `lockPrices`）、`barPrices`（键为 sid，加 `lockBars`）、币种价格表 `ccyBids/ccyAsks/ccyBars`（键为币种代码）。同一代码在两个市场是两个 sid，价格各自独立；币种价由 `SetCcyPricesAt` 直接写入，或在登记报价/结算币均为"平价币种"的品种价格时由其基础币种别名得到（币种取自 `orm.Instrument` 字段，不解析符号文本）。平价币种是价值恰为 1 单位账户基础币的币种，由 `SetParityCurrencies` 声明（Runtime 创建时取 `Config.ParityCurrencies()`：`base_currency` 加配置的 `pegged_currencies`；`CopyParityFrom` 供隔离副本沿用），未声明的币种（含其它法币、稳定币）没有价格假设，需要自己的行情/汇率。方法：`GetPriceSafeExpAt(now, sid, side, exp)`（无效返回 -1）、`GetCcyPriceAt(now, code, side, exp)`（币种价；平价币种直接返回 1，`IsParityCurrency` 可查询）、`GetLastBarPriceAt(sid)`、`GetCcyLastBarPrice(code)`、`GetLastBarTimeAt`（最后一根 bar 价格的登记时间，无则 0）、`SetBarPriceAt(now, ins, price)`、`SetPriceAt(now, ins, ask, bid)`、`SetPricesAt(now, []PricePoint, side)`、`SetCcyPricesAt`、`IsPriceEmpty`、`Reset`、`RefreshLatestPriceAt(nowMS, exchange, catalog, ins)`（实盘刷新；`PriceState` 或 `exchange` 为 nil 时返回错误）。
- **`MarketState`**（`com/market_state.go`）：`Prices *PriceState`、`PairCopied *PairCopiedState`，`NewMarketState()` 创建空表，`Reset()` 清空。
- **`PairCopiedState`**：`values map[int32][2]int64`（sid → [barMS, waitMS]），`lastBarMs`/`lastCopiedMs` 为 atomic，只增不减（`atomicMax`），删除时重算。
- **`Scheduler`**（`com/cron.go`）：`AddFunc/Start/Stop`，内部是 `banbox/cron/v3` 并使用 NTP 时钟。

### audit

- **`FundingSnapshot`**（venue 侧）、**`FundingLedgerSnapshot`**（账本侧）、**`FundingReport`**（`Matched/Missing/Conflicts/LedgerOnly`）。`AuditFunding(venue, ledger)` 为纯函数式比较，拒绝跨账户、重复 ID、窗口外行、未知 instrument。
- **`RefreshReport` / `RowChange`**：`StageRefresh` 的输出，基线行与候选行按 `(source, timeframe, sid, time)` 对齐。`FlatPolicy{MinSymbols, MinFraction}` 必须显式给出（`MinSymbols>=2`，`0<MinFraction<=1`）。

### utils（精选）

- **BanIO**：`IBanConn` 接口；`BanConn`（单连接的读写、订阅标签、等待结果、ping、Stop/Join）；`ServerIO`（`RunForever`、`Broadcast`、`SetVal/GetVal`、`WrapConn`）；`ClientIO`（`NewClientIOWithState` 绑定 State 生命周期；`NewClientIOWithContext` 使用传入的 ctx；两者都不读进程级运行模式：`ClientIO.RunMode` 非 live 时 `RunForever` 拒绝运行，`BanConn.RunForever` 只服务 live）。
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
   - `extractLLMSection`：单独抽出 `llm_models`（经 `SubstituteEnvValue`（`config/llm_models.go`））。模型的 `agent_share_trading_data` 缺省为 `false`，需在助手实际使用的模型上显式开启，模型继承不传递此权限。
   - `os.ExpandEnv` 作用在整段原始文本上后再 Unmarshal（见文末“已知限制与设计取舍”）。
   - `normalizeConfigLayer`（`config/shallow.go`）：去掉 `config_version`，展开 `factor` 块为扁平键，处理 `execution.accounts` 别名，规范密码为文本。
   - `validateV2Fields`：data/execution/accounts/run_policy 的结构与允许键校验。
   - `recordLayerOrigins` 记录每个字段的来源（用于 `EffectiveYAML` 与路径解析）；`mergeConfigLayer` 合并（`noExtends` 键整块替换，`timerange` 与 `time_start/time_end` 互斥）。
5. `decodeUnified`：根键经 mapstructure 解码到 `Config`；`accountExecutionKeys` 从账户中拆出；`run_policy` 逐项解码为 `PolicyV2`。
6. `applyLLMConfig`、`ResolveLLMModels`、`UnifiedConfig.Validate()`（单独校验：Root.RunPolicy 必须为空、账户存在、engine 合法、ID 唯一、capital_weight 合计不超过 1 等）。
7. `applyUnifiedArguments`：仅当存在 time_series 策略或显式时间范围时才调用 `Root.Apply(args)`（解析时间范围）。
8. `applyCLIOrigins`：把显式 CLI 覆盖写入 effective 与 origins（`Kind="cli"`）。

产出的 `RunSpec` 再由调用方转换：

- `spec.Config().TimeSeriesConfig()`：拒绝 factor 引擎、拒绝高级覆盖、拒绝 capital_weight/account/id，得到旧 `Config`。
- `spec.RuntimeSnapshot()`：只带 time_series 策略，经 `Config.NormalizeRuntime()` 补默认值并校验市场，返回 `*Snapshot`。配置中的品种名此时保持原样，由 Runtime 启动时的 `Runtime.SyncMarkets` 解析为规范代码（见 [04](04_strategy_runtime.md)）。
- `spec.WithExecutionMode(mode, source)`：返回带 CLI 来源的副本（因子回测的 mode 选择）。

### 2. 市场、场所与账户配置（`config/markets.go`）

配置以 `markets` 声明运行实例的市场，没有“当前交易所”或“主市场”：

```yaml
markets:
  crypto:   {venue: binance, type: linear, kind: perp, quote: USDT}  # venue = 行情与下单同一场所
  cn_stock: {data: tushare}                                          # 无 broker：只能研究与回测
  us_stock: {data: eodhd, broker: longbridge}
venues:
  binance: {fees: {linear: {taker: 0.0005, maker: 0.0002}}}          # 按场所 id 的 banexg 参数
base_currency: USD
accounts:
  main: {venue: binance, prod: {api_key: k, api_secret: s}}
run_policy:
  - name: Demo
    markets: [crypto]                                                # 省略 = 全部市场
```

`(*Config).NormalizeMarkets()`（`NormalizeRuntime` 调用）只查询 banexg 注册表（`bex`）与内置规则 profile（`rule.NewResolver().Profiles()`），不创建场所、不访问网络。规则：

- `markets` 必填；标签须匹配 `^[a-z][a-z0-9_]*$`；`venue` 与 `data`/`broker` 互斥，行情场所必填。
- 行情场所须已注册且具备 `banexg.OHLCVFetcher`；下单场所须已注册且具备 `banexg.OrderTrader`。
- `profile` 省略时取标签，前提是标签为内置 profile（`bond`、`cn_future`、`cn_stock`、`crypto`、`forex`、`hk_stock`、`us_future`、`us_stock`）；否则必填且须是内置 profile。
- `type` 取 `MarketTypes`（spot/margin/linear/inverse/option），`asset` 取 `MarketAssets`，`kind` 取 `MarketKinds`（spot/perp/future/option）；`quote`/`settle` 转大写；四个过滤字段去重。
- `adjust` 取 `MarketAdjusts`（none/pre/post），去空白转小写；省略为 pre。它是该市场 K 线读取时的复权方式（见 04_strategy_runtime“复权变化与预热重放”），库中始终存原始价。
- `venues` 的键须是已注册场所。
- `base_currency` 省略时，仅当所有声明了 `quote` 的市场的首个 `quote` 恰为同一种货币才取该值，否则报错。
- 账户（`normalizeAccountVenues`）：写了 `venue` 的账户，其值须是某个市场的下单场所；未写时，只有一个下单场所则绑定它；有多个下单场所且账户带凭据则报错；无凭据且未写 `venue` 的账户保持未绑定（纸面账户，可在 dry_run/回测中交易所有市场）。已绑定场所的账户，其非空的 `prod`/`test` 须满足 `CheckCredentials`：场所描述 `Creds` 列出的必填字段齐全（`A|B` 表示其一即可），否则报 `accounts.<name>.prod: venue <id> requires credential <yaml 键>`；空块或省略合法；描述未列出的字段（可选字段）不检查；`extra` 中不得出现凭据字段名。
- `roll` 经 `RollConfig.Normalize` 校验（`rule` 取 lead/calendar/venue，`rank`/`lead_days`/`expiry_days` 不得为负）；`markets.<label>.universe` 与 `run_policy[].universe` 经 `UniverseConfig.Normalize` 校验（未知键、多个 producer、`top_by` 取 amount/quote/volume、`back_period` 格式、负数、`min_value`/`back_period` 缺 `top_by`、`future.mode` 取 main/chain）。
- `run_policy[].markets` 须引用已配置的标签，去重保序；空表示全部市场（`PolicyMarkets`）。

解析层 `normalizeMarketLayer`（`config/shallow.go`）先于解码执行：出现 `exchange`、`market_type`、`contract_type`、`extra_markets`、`stake_currency` 任一根键即报错并给出替代写法；账户下把凭据嵌套在场所名下（`accounts.<name>.<venue>.{prod,test}`）同样报错；`markets.<label>` 下的未知键报错；`accounts.<name>.prod|test` 须是映射，其下的未知键报错（`... is not a credential key`，`extra` 内的键不限），整数写法的凭据标量（如 `uid`）转为字符串。

辅助：`SingleMarket(label, venue, type)`（代码中构造单市场配置）、`MarketLabels()`（标签字典序，即市场的稳定处理顺序）、`TradeVenues()`、`QuoteCurrencies()`（基准货币在前，随后各市场 `quote`）、`VenueOptions(id, market)`（`venues.<id>` 叠加市场 `options`）。

配置不改写品种名：`pairs`、`run_policy[].pairs`、`pair_params` 的键在 Runtime 启动时由 `orm.Catalog.ResolveConfigSymbols` 经场所品种表与证券主表解析（见 [02](02_data_storage.md)「市场绑定与启动同步」）。

### 3. Runtime 运行配置归一化

`(*Config).NormalizeRuntime()`（`config/runtime_config.go`）为 Runtime 路径补默认值（LimitVolSecs=10、PutLimitSecs=180、AccountPullSecs=60、ConcurNum=2、CloseOnStuck=20、OrderBarMax=500、FatalStopHours=8、MarginAddRate=0.66、OpenVolRate=1、MinOpenRate=0.5、BTNetCost=15、OdBookTtl=500、NTPLangCode=none、ShowLangCode=zh-CN、SpiderAddr=127.0.0.1:6789、Env=dry_run），调用 `NormalizeMarkets` 校验市场配置，再 `NormalizeRunPolicies` 处理每个策略。品种名保持配置中的写法。

### 4. 原子写回

所有对配置文件的编辑应使用 `config.WriteConfigAtomic(path, expected, candidate)`（`config/migration.go:164`）：

- 同一路径加进程内锁 + 平台文件锁（`migration_unix.go` flock）。
- `expected` 必须是编辑器读取时的字节，不匹配则拒绝（防止覆盖并发修改）。
- 写入同目录临时文件 → 校验内容 → 再次校验源文件未变 → `os.Rename` → 目录 fsync；权限沿用原文件。

调用方：`web/dev/api_dev.go`（编辑配置文件、新建配置）、`entry/unified_backtest.go`、`entry/factor_resolved.go`。

### 5. 时间语义

- 每个 Runtime 应持有一个 `btime.ClockState`（回测推进模拟时间，实盘读取 NTP 时间）。
- 没有进程级模拟时钟：`btime.UTCStamp()/UTCTime()` 读真实时间（BanIO、rpc 通知发送、orm 无选项辅助函数使用），Runtime 路径一律用 `deps.Clock`。
- `btime` 在把 Go 的 `time.Local` 设为 UTC 前保留主机时区。运行时展示使用 `Snapshot.Location()`，优先级为 `--tz`、顶层 `display_timezone`、主机时区。值使用 IANA 名称，`Local` 显式跟随主机，`UTC` 固定为 UTC。没有配置快照的进程级入口使用 `btime.DisplayLocation()`。CLI 将解析出的展示时区设为 Banexg 与 Banta 诊断日志的进程默认值。运行时 logger 使用自己的配置快照，日志前缀与结构化时间字段包含 UTC 偏移。
- K 线区间、内部时钟和运行时默认 cron 使用 UTC。无偏移的 YAML 时间按 UTC 解析。接收运行区间的 CLI 参数按展示时区解释无偏移输入，并转换为 Unix 毫秒。Unix 秒、Unix 毫秒与含偏移的 RFC3339 表示绝对时刻。区间支持紧凑日期的 `YYYYMMDD-YYYYMMDD` 写法，含连字符的时间可用 `..` 分隔。夏令时跳过或重复的本地时刻会被拒绝。有效配置导出将 CLI 区间边界固化为 UTC。

### 6. 价格与爬虫进度

- Runtime 持有 `com.MarketState`，调用方经 `deps.Market.Prices` / `deps.Market.PairCopied` 直接调用 `PriceState`、`PairCopiedState` 方法（带时间戳参数，便于测试）；没有包级价格表或进度表。
- 实盘价格：`(*PriceState).RefreshLatestPriceAt(nowMS, exchange, catalog, ins)` 用传入的交易所调 `FetchTickers`（ticker 符号经 `Catalog.ResolveExchange` 映射为品种），每个 `PriceState` 3 秒节流；刷新后该品种仍无 `PriceExpireMS` 内的有效价格则返回错误。

### 7. 停止与清理

- `(*State).Stop()`：幂等。取消私有 ctx → 标记 `stopped` 并取出 `exitCalls` → 调用 `StopAll` → 置 `BotRunning=false` → 依次执行 exitCalls。`OnExit` 在 Stop 之后注册会立即执行。
- `(*State).Close()`：等价于 `Stop()`，不清空 map。
- 进程级：`core.AddExitCall` / `core.RunExitCalls`（进程级清理列表，信号处理与 defer 共用）。`utils.StartCpuProfile` 通过它注册清理。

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

- 交易环境：`env`（prod/test/dry_run，默认 dry_run；实盘只支持 prod/dry_run，`test` 在实盘启动时被拒绝）、`markets`（必填）、`venues`、`base_currency`、`pairs`、`pairlists`、`pairmgr`。完整键说明与示例见 [`doc/config.yml`](../config.yml)。
- 资金：`stake_amount`、`stake_pct`、`max_stake_amt`、`wallet_amounts`、`fx_rates`（固定汇率 `FROM/TO: 率`，供回测账本估值与定量；无行情也无固定汇率的货币对视为不可用）、`draw_balance_over`、`leverage`、`margin_mode`（`cross`/`isolated`，另有 `accounts.<名>.margin_mode`、`markets.<标签>.margin_mode`，见 05「资金检查」）、`margin_add_rate`。
- 执行：`order_type`、`limit_vol_secs`、`put_limit_secs`（execution 路径忽略）、`stop_enter_bars`、`close_on_stuck`、`order_bar_max`、`max_open_orders`、`max_simul_open`、`fatal_stop`、`fatal_stop_hours`、`relay_sim_unfinish`、`take_over_strat`。
- 回测：`timerange` 或 `time_start/time_end`、`bt_net_cost`、`bt_strict`、`bt_bar_order_seed`（uint64 盐，默认 0；回测中同一 bar 时间多品种处理顺序的哈希盐，改变它即换一种确定性的"抽签"）、`bt_no_kline_download`（回测不下载 K 线写回共享库，缺数据时静默使用库内已有数据；单独开启可用，`bt_strict` 才要求 `historical_coverage`）、`bt_record_signals`、`bt_legacy_*`（历史兼容开关：`bt_legacy_intrabar`、`bt_legacy_order_metrics`、`bt_legacy_wallet_price`、`bt_legacy_approx_funding` 单边近似资金费）、`bt_slippage_bps`（市价/止损成交的单边不利滑点，bp，0=关）、`bt_funding_apr`（回测中线性永续合约持仓的双边对称近似资金费，年化百分比，正向时多头支付、空头收取，0=关）、`bt_gap_bars` / `bt_gap_min_hours`（K 线空洞守卫与退市判定，见 05）、`bt_rules_before_first`（`relaxed`〔默认〕/`earliest`，最早规则版本之前的时点如何取规则，见 02 §10）、`bt_rules_floor_notional` / `bt_rules_floor_qty`（`relaxed` 下的最小成交额/最小数量下限，0=不设，缺省即去掉该项最小值）、`bt_delist_penalty_bps`（退市强平在 `bt_slippage_bps` 之外额外的不利 bp，0=关）、`bt_fresh_equity`（默认开；权益曲线〔plots、日权益、回撤、Ulcer〕按未平仓订单当下求和而不是钱包缓存的 `UnrealizedPOL`，见 `opt/reports.go:BTResult.equityNow`、`config.Config.FreshEquity`；`false` 仅用于与旧结果对照）、`historical_coverage`。解析时 `config/biz.go:warnUnknownBtKeys` 按 `Config` 结构体 yaml 标签（`knownBtKeys`）对本构建不认识的顶层 `bt_*` 键打 WARN（非严格解析会静默忽略它们，WARN 带 `BtFeatureLevel`）。
- 时间与 K 线：`timeframes`、`run_timeframes`、`kline_source`、`concur_num`、`odbook_ttl`（execution 路径忽略）、`ntp_lang_code`、`show_lang_code`。
- 服务：`database`（url、auto_create、db_type、sid_registry_url、max_pool_size、qdb_mem_pct、qdb_max_mem_mb、ilp_addr）、`api_server`（bind_ip、port、jwt_secret_key、users、CORS_origins）、`spider_addr`（默认 127.0.0.1:6789）、`mail`、`webhook`、`rpc_channels`、`signal_push`（enable、addr、secret、accounts、strategies、max_delay_secs；`Desensitize` 清空 secret）、`bt_in_live`、`llm_models`、`strat_perf`。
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

- banexg：场所注册表与能力查询（`bex.Find`/`bex.Supports`，用于市场配置校验）、价格符号语义（适配器能力 `PriceSymbolCapability`）、订单/K 线类型、`errs`、`log`（全局 logger）。
- bntp：NTP 校正时间（`bntp.Now/UTCStamp`，`bntp.LangCode`）。
- banbox/cron/v3：调度（NTP 时钟）。
- ristretto：`rpc/exc_notify.go` 自有的异常合并缓存（`excCacheOrNil`，首次使用时创建，`core` 不再持有缓存）。
- go-deadlock：多处互斥量（检测死锁，`deadlock.Opts.Disable` 默认关闭，`--deadlock` 打开）。
- zap、gopkg.in/yaml.v3、go-viper/mapstructure/v2、shopspring/decimal、felixge/fgprof、jackc/pgx（`pgconn` 错误判断）。
- 系统：`/proc/1/cgroup` 与 `/.dockerenv` 用于 `IsDocker`；`xdg-open/open/cmd start` 用于 `OpenBrowser`。

### 交易所语义的边界

`config` 只通过 banexg 注册表按能力接口查询场所（`bex.Supports[banexg.Venue/OHLCVFetcher/OrderTrader]`），不按场所名或市场名写分支；场所 id、标签、profile 都是数据。

## 与其他模块的交互边界

- **entry**：唯一的命令入口。`entry/runtime_entry.go` 使用 `config.LoadRunSpec`，`entry/common.go` 注册命令，`entry/audit.go` 调用 `audit`。`main.go` 仅转发给 `entry.RunCmd()`。
- **biz**：`biz.InitDataDirAt(dir)` 在显式目录初始化数据目录与语言包；`biz.RuntimeDeps` 内嵌共享的 `*rtenv.Env`（`Core`/`Clock`/`Config`/`Symbols`/`Storage`/`Markets`），再加 `Market`/`Strategies`/`Orders`/`Trading` 等 biz 独有句柄。
- **runtime / strat / orm / data / opt / live / web**：只通过显式传入的 `core.State`、`btime.ClockState`、`com.MarketState`、`config.Snapshot` 获取 Runtime 资源；缺依赖时返回错误或中性值，不读包级状态。
- **web**：`web/live/auth.go` 从 Runtime 的配置快照（`Accounts` 与 `APIServer.Users`）构造登录用户；`web/dev` 调 `config.WriteConfigAtomic`、`config.MergeConfigPaths`、`config.LoadRunSpec`/`GetConfig`（只解析，不安装）。
- **banexg / banta / banstrats**：通过 `exg`（`exg.NewMarkets`）和 banexg 能力接口接入；策略仓库使用 `core.Param`（`PNorm` 等）和 `RunPolicyConfig.Def/DefInt`。
- **execution / factor**：`audit` 依赖 `execution.AccountKey`、`execution.CommittedEvent` 与 `factor.VersionStore`；`config` 的 factor 段由 `config/advanced.go` 校验，编译在 `entry/factor_*`。
- **llm**：`config/llm_models.go` 持有 `LLMModelConfig`、继承解析 `ResolveLLMModels` 与环境变量替换；`config` 不依赖 `llm`（`llm` 反向依赖 `config`）。

## 扩展与修改指南

### 新增配置键

1. 在 `config/types.go` 的 `Config`（或 `RunPolicyConfig`）中加字段，带 `yaml` 与 `mapstructure` tag。根键会由 `decodeUnified` 自动解码。
2. 若字段是 map 或 list 且希望整块替换（而不是深合并），加入 `config/types.go` 的 `noExtends`。
3. 若含指针、map、slice，需同步更新深拷贝：`(*Config).Clone()`（`config/biz.go:830`）、`cloneSnapshotConfig`（`config/snapshot.go:55`）、`RunPolicyConfig.Clone()`（`config/biz.go:1133`）。
4. 若是密钥、口令，需更新 `(*Config).Desensitize()`（`config/biz.go:930`）与 `redactConfigFields`（`config/run_spec.go`）。账户凭据已整体覆盖：`Desensitize` 丢弃整个 `prod`/`test`；`EffectiveYAML(true)` 经 `redactAccountCredentials` 遮蔽除 `uid` 外的全部字段及 `extra` 的每个值；Web 设置 YAML（`web/dev/service_setup_yaml.go`）遮蔽敏感键名及 `accounts.<name>.(prod|test).extra` 下的每个值。
5. 默认值写在 `NormalizeRuntime`；市场、场所、账户绑定相关的默认值与校验写在 `NormalizeMarkets`，`markets.<label>` 的新键还须加入 `config/shallow.go` 的 `marketKeys`。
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

- 在 `core.State` 中加私有字段，并配套访问器，锁与其他字段分开、粒度尽量细；构造期固定的设置加 `Option`，不加公开可写字段。
- 只读快照用 `maps.Clone` 返回副本，不要返回内部 map。
- 零值 State 的初始化放进 `EnsureRuntimeMaps()`。
- 不要新增包级可变状态或包级访问函数；状态只挂在 `State` 上并经依赖显式传递。

### 新增时间或价格函数

- 优先接收 `*btime.ClockState` 或 `nowMS` 参数，不要在回测路径读 `btime.UTCStamp()`。
- 价格读写放在 `com.PriceState` 方法上，通过 `MarketState` 注入。

### 新增错误码

- 在 `core/errors.go` 中加常量（沿用分组区间），并在 `init()` 的 `errs.UpdateErrNames` 中注册名称。

### 新增交易所相关逻辑

- 禁止在 banbot 中按交易所名写分支（参见 AGENTS.md）。应在 banexg 适配器补充能力接口或 `Info()` 元数据，banbot 经 `exg.Capability/Require/Supports` 按能力读取。

### 版本与镜像

- 发版：修改 `core/data.go` 的 `Version`，并使用 `git tag`。
- 若 `web/ui` 有变化，需要重新编译前端，并更新 `UIVersion`。程序从 `UIVersion` 对应的 Release 下载 `dist.zip`。
- Docker：`docker/base/*.Dockerfile` 的 `go get -u` 与 `git pull` 会拉取最新依赖，修改时注意可复现性。

### 常见易踩坑

- 配置只经 `deps.Config` 快照读取；`config` 包没有保存配置的包级变量，不要新增。
- `config.GetDataDir()` 在未设置时直接 panic；Runtime 路径应使用 `ResolveDataDir` 或 `RunSpec.ResolvePath`。
- `utils.ParallelRun` 出错后不再启动新任务，但已启动的任务仍会执行完。
- `GetPriceSafeExpAt` 的过期时间由调用方传入：`com.PriceExpireMS`（60 秒）或 `com.PriceStrictExpireMS`（10 秒），请按调用场景选择。
- 币种价格 1 只属于 `PriceState` 的平价币种（`base_currency` 与 `pegged_currencies`）；`base_currency: CNY` 的账户里 USD 不是 1，`base_currency: USDT` 的账户里 USDC 需要写入 `pegged_currencies` 才按 1 计。`core.IsFiat` 仅用于判定币种代码是不是 ISO 4217 法币，不再产生价格。
- **`*errs.Error` 转 `error` 的 typed-nil 门禁**（`scripts/typednil_test.go`，根目录运行 `go test ./scripts/ -run TestNoUnguardedErrsErrorToError -count=1`）：banexg 的 `*errs.Error` 为 nil 指针时转成 `error` 接口是非 nil，会把「成功」变成「失败」（如 `func() error` 里 `return session.Start()`）。门禁一次性对整个模块做类型检查，凡静态类型 `*errs.Error` 的值未经 nil 守卫流入静态类型 `error` 的位置即失败；检查的种类为 assign、assign-tuple、return、return-tuple、var、var-tuple、field、send，不检查调用实参；`if x != nil` / `x == nil` 的 else 内对 `x` 的返回、直接的 `errs.New*(...)` 调用视为已守卫。修复优先（`if e := f(); e != nil { return e }; return nil`）；确认已被检查器看不到的方式守卫时，才加入 `typedNilAllowlist`（`文件|所在函数|种类: 表达式文本` → 理由，不含行号）。白名单里不再命中的条目同样使门禁失败，修好或改名后须删除。`testing.Short()` 时跳过；构建不通过的包会被跳过（只记日志），所以门禁只覆盖当前能编译的包。

## 已知限制与设计取舍

- 配置中的 `os.ExpandEnv` 作用于整段原文（含注释与密码里的字面量 `$`）；改为值级展开会让未加引号的 `port: ${PORT}` 变成字符串，因此保持整段展开。`llm_models` 段由 `extractLLMSection` 另行做值级展开。
- 进程级状态清单见 [runtime_context.md](../runtime_context.md)「进程级状态」：`config.DataDir` 与语言包、`orm.DefaultConfig()`/`orm.DefaultRun`（由 `orm.SetDefaultConfig`/`orm.SetDefaultRun` 安装）、`rpc` 默认配置、熔断开关。
- `State.Mode()/IsLive()/IsBacktest()/IsReal()` 与 `ParallelOnBar()/ConcurNum()/NumTaCache()` 是供热路径直接读取的私有字段，读取不加锁，只在构造期（Option）或装配期 setter 写入。
- `scripts/china.py` 的 tushare token 从环境变量 `TUSHARE_TOKEN` 读取，端点可用 `TUSHARE_HTTP_URL` 覆盖，密钥不得写入代码库。
- `cmd/orderinspect` 为一次性排查工具，不属于正式功能。
