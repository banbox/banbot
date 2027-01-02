# 01 基础层模块：core / config / btime / 工具包（banio、stats、fsx、textx、colls、sysx、cliui、sched、notify/mail）/ marketstate / internal / cmd / main / scripts / docker / audit

本文描述基础层的职责、文件地图、核心类型、配置加载链路、与其他模块的边界，以及修改时的注意事项。
内容描述当前源码的实现，改动具体行为前请以源码为准。
`pkg/banio/banio.go` 的协议细节见 [doc/banio.md](../banio.md)，本文只说明它在基础层中的位置。

## 定位与职责

基础层是所有业务包的地基，包括：

- **core**：常量、错误码、进程级版本号、`core.State`（单个 Runtime 的可变运行状态）、`Mode`/`EnvKind` 枚举。运行模式与环境只存在于 `core.State`，没有进程级标志；市场身份（`State.Markets()`）、品种、周期、ban/no_enter、绩效与订单簿状态也只存在于 `core.State`。
- **rtenv**（`rtenv/env.go`，位于 orm 同层）：`Env` 是一个 Runtime 构造一次、之后只读的共享句柄集合（`Core`、`Clock`、`Config *config.Spec`、`Symbols *catalog.Catalog`、`Storage`、`Markets`，另有进程所有者共享的熔断开关 `Kill`），加 `Context()`（运行时 ctx；未绑定运行时状态的 Env 无生命周期，返回 `context.Background()`，这是唯一的兜底）、`ConfigView()`、`DataDir()`、`MarketOf(ins)`/`MarketOfSymbol`（品种所在市场，单市场回退，多市场且未命中返回 nil）和派生新 Env 的 `With(fn)`。`biz`、`data`、`goods`、`engine.State` 的依赖结构都内嵌同一个 `*Env`，只再加本包独有的句柄；`Env` 永不为 nil（空 Env 即“无依赖”）。`AccountBook`（`rtenv/account_book.go`）是 Runtime 共享的不可变账户配置加按百分比开单的实时金额（自带锁）。
- **config**：配置体系，由两层构成：`Raw`（分层 YAML 合并出的一棵树，保留每个键的来源：文件/内联/CLI/环境变量/默认值）经校验冻结为 `Spec`（类型化的 `Config` 主体 + 来源 + 内容哈希 + 目录与展示时区）。所有引擎、Runtime 与工具都只持有 `*Spec`；引擎差异由 `Spec.View().Policies[i].Engine` 表达，没有独立的 TS 投影。键、枚举、范围、必填、默认值与文档全部由结构体 tag（`yaml` + `schema` + `doc`）声明，已知键校验、JSON Schema（`config.JSONSchema()` / `doc/config.schema.json`）与 bandoc 键参考表都由同一份 tag 生成。也负责 `markets`/`venues`/`base_currency` 与账户场所绑定的校验和默认值、run_policy 解析、账户/密钥、数据目录解析、原子写回。配置只存在于 `Config`/`Spec` 值中，包内没有保存配置的包级变量。
- **btime**：时钟与时间解析。`ClockState` 是每个 Runtime 独立的回测/实盘时钟；没有包级模拟时钟：包级只有读真实时间的 `UTCStamp/UTCTime`，回测时间只存在于各 Runtime 自己的 `ClockState`。会话/UTC 日历原语在 `market/calendar`，不在 `btime`。
- **marketstate**（L2，依赖 `orm`）：实时价格缓存（`PriceState`）、爬虫进度（`PairCopiedState`）、Runtime 的 `MarketState`。价格与进度只有 `*PriceState` / `*PairCopiedState` / `*MarketState` 方法，没有包级读写函数。
- **sched**：cron 调度器工厂（`Scheduler`、`NewSchedulerWithConfig`）与 cron 表达式辅助（`NewCronScheduler`、`CronAlign`）。
- **工具包**（`pkg/` 下的通用库，目录名即包名，均为 L0；`TestPkgImportGuard` 限定它们只 import 标准库、`pkg/*`、`btime`、`core`、`internal/goroutine`、`internal/registry`（测试另可用 `internal/testutil`）与批准表内的第三方模块，不得 import 其他 banbot 包）：`pkg/banio`（BanIO TCP 通信，被 `data`、`orm`、`notify/channel` 使用）、`pkg/stats`（Sharpe/Sortino/Ulcer/回撤/期望/KMeans/数值辅助/资产评分，纯数学）、`pkg/stats/corr`（相关性矩阵与图片渲染）与 `pkg/stats/risk`（协方差、线代、组合分配，见 [07](07_factor_engine.md)）、`pkg/fsx`（文件/目录/CSV/gob/字体与 YAML 文本合并）、`pkg/textx`（文本、哈希、随机串）、`pkg/childenv`（运行或编译策略代码的子进程环境，只依赖标准库，见下文「子进程环境」）、`pkg/colls`（泛型集合助手）、`pkg/sysx`（Docker/语言/CPU profile/加解密/HTTP 包装/`Setup`）、`pkg/exprlang`（标量表达式的词法/解析/AST、解析限额、实参个数与常量折叠检查；只依赖标准库，被 `orm/derive` 与 `factor/expr` 共用）、`pkg/cliui`（终端进度条、分阶段进度、进度事件输出、继承进度描述符的复制、交互确认、打开浏览器）、`notify/mail`（SMTP 邮件队列与发送器）。周期辅助 `RoundSecsTF`、`SecsToTfNum` 在 `market/calendar`，周期合成 `BuildOHLCV`、`FillOHLCVLacks` 在 `market/calendar/ohlcv`。
- **audit**（L5，业务层）：只读审计。数据刷新的差异分层（`StageRefresh`）、平盘告警（`DetectFlatMarket`）、历史资金费审计（`AuditFunding`）。只产出报告，不写库、不发单；依赖 `execution`/`factor`/`orm`，因此位于业务层。
- **internal/archtest**：架构护栏测试（`go test ./internal/archtest/`，CI 必跑），守卫清单与各规则见「进程与运行时 → internal/archtest 守卫一览」。带 allowlist 的守卫（`globals_allowlist.txt`、`complexity_allowlist.txt`、`clone_allowlist.txt`、`xc7_*_allowlist.txt`、`sdk_reach_allowlist.txt`）都只许减少，条目消失即失败，用对应 `UPDATE_*` 环境变量重新生成。`internal/testenv`（L8）仅供测试 import。
- **internal/fsroot**：把配置给出的文件路径限定在一个目录树内（机制见「策略 SDK 边界」）。`Open(dirs...)` 要求每个目录已存在，各持一个 `os.Root` 句柄，第一个是相对路径的基准（`Close` 释放；`With(dir)` 追加宿主选定的输出目录；`Dir()` 返回基准目录，`Confined()` 区分受限与零值/`Unconfined()`）；`Unconfined()` 是命令行操作者的受信配置，只取绝对路径；`(*Root).Resolve(path)` 把相对路径落在根下，含 `..`、根外绝对路径、经符号链接（对最长已存在前缀求值）逃出根的路径一律拒绝并包装 `ErrEscape`，零值/nil 拒绝全部。文件操作 `Open/Create/OpenFile/MkdirAll/Rename/Remove/ReadFile` 都经 `os.Root` 完成，检查之后目录被换成符号链接时操作失败（fail closed）；`Resolve` 只用于提前报错与命名。同进程里直接使用 `os` 的代码不受约束，宿主须另行限制 `os`/`syscall`（bandoc `strat_custom#sdk_trust`）。配置结构体里携带无方法的 `Grant`（`GrantOf`/`UnconfinedGrant`/`RootOf`），使配置值不暴露任何文件操作；类型在 `internal/` 下，策略代码无法构造非零根。调用点：`entry/factor_config.go`（数据目录 + 配置文件所在目录为根，无数据目录时命令行用 `Unconfined`）、`factor/runner`（`InputConfig.Files`、`WriteRunArtifact`）。
- **internal/botlease / internal/botstatus**：托管实盘机器人的下单租约与运行状态文件（环境变量与规则见 [05](05_biz_orders_live.md)、[06](06_execution.md)）。
- **internal/sdkset**：策略作者可 import 的稳定 import 集合的唯一定义，架构守卫与 `banbot tool sdk-imports [--json]`（`cli/tool/sdk_imports.go`）共用同一份：`Packages()`（banbot 包路径 → 收窄的顶层名单，`nil` 为整包）、`EngineOnly()`（整包条目里仍导出但不属稳定集合的引擎侧名字，现为 `strat` 的 `Kernel`、`JobEngine`、策略注册表修改器等）、`ExternalModules()`（按 go.mod 版本管理的整模块：banta、gonum 的 `floats/mat/mathext/stat/stat/distuv` 等）、`ExternalSymbols()`（banexg、`banexg/errs`、`banexg/log`、`go.uber.org/zap`、gonum `optimize` 的收窄名单；`optimize` 不含持有标准输出写句柄的 `Printer`/`NewPrinter`）、`Allowed(path)`、`Build()`（版本化 `Export`）与嵌入的导出名快照 `sdk_import_set.txt`。机制见「策略 SDK 边界」。
- **internal/strathooks**：`Token`（带不可导出字段的能力令牌）与 `Mint()`；`strat.Kernel`、`strat.ReplaceStrategy`、`strat.RegisterStrategyResolver`、`strat.UnregisterStrategy` 首行 `tok.Require()`，零值或伪造令牌 panic。机制见「策略 SDK 边界」。
- **internal/defs / internal/trial**：opt、因子 runner 与 research 共用的 Definition 与试验记录。`defs` 是命名、带版本、带 `Schema`（`Param` 声明类型/路径/范围，驱动校验、默认值、扫描与超参空间 `Axes`）与构建函数的定义单元及 `Registry[B]`（见 [07](07_factor_engine.md)）；`trial` 是单个已评估参数集的 `Record`/`Metrics` 与 JSONL 追加/读取（`Append`、`Lines`、`Read`，撕裂的尾行有统一策略；`<log>.trials.jsonl`，见 [08](08_entry_opt_web_rpc.md)）。
- **internal/registry**：泛型 `Registry[K, V]`（`New(name)`）：`Register`（重复键报错）、`Set`（添加或替换，保持原注册位置）、`MustRegister`、`Lookup/Get`、`GetOrCreate`、`Update`（对已有键原子替换）、`Unregister`、`Len`、`Snapshot`、`Keys`（注册序）、`Clone`（独立、未冻结的副本）与包函数 `Names`（有序键排序）；`Freeze()` 后读取走不可变快照（无锁），所有写入返回 `ErrFrozen`。每个实例相互独立。
- **internal/lock**：`Mutex`/`RWMutex` 默认是 `sync` 的类型别名；加构建标签 `-tags deadlock` 时切换为 `github.com/sasha-s/go-deadlock` 的类型。`KeyedMutex[K]`（按键串行，零值可用，`Lock/TryLock` 返回解锁函数；键空间须小且有界）与 `LastSeen[K]`（按键记最近一次毫秒时间戳）在 `keyed.go`。
- **internal/shutdown / internal/goroutine / internal/lifecycle**：有序关停钩子栈 `shutdown.Stack`（见 §7）、后台 goroutine 启动器（见 §7.1）与机器人生命周期事件日志 `lifecycle.Journal`（`Open/Record/BeginStop/Finish/Snapshot/Changes`，各平台文件锁；见 [05](05_biz_orders_live.md)「实盘停机记录」）。
- **internal/testenv / internal/testutil**：仅供测试 import。`testenv.Setup()` 是测试进程的显式初始化（等同入口的 `btime.Setup` 与 `ohlcv.RegisterTimeframes`），`klinefx`/`factorfx` 是共享的 K 线与因子夹具（L8）；`testutil` 提供 `RequireLive`（实网门，见「测试隔离」）、`RequireIntegration(t)`（`BANBOT_TEST_INTEGRATION=1` 门槛）、`HermeticDBConfig`（集成测试的数据库配置，取自 `BANBOT_TEST_PG_URL`/`BANBOT_TEST_QDB_URL`，不读开发者自己的 `$BanDataDir/config.yml`）与 `UniqueSID`（写共享真库的测试用随机 sid）。
- **cmd/ 与 main.go**：`main.go` 只调用 `cli.RunCmd()`。`cmd/orderinspect` 是一次性排查工具。
- **scripts/、docker/**：验收/性能脚本、镜像构建与 compose 样例。[`scripts/perf/`](../../scripts/perf/README.md) 对每项离线回测和实盘工作负载紧邻运行基线与候选，按中位数执行 5% 门禁。`--core-features` 增加配置化因子回放、时序信号与订单诊断的独立和联合采集校验，以及因子目录、Hub 查询、订单账本读取、停机记录和显式确定性比对。独有操作报告绝对成本及可用的候选对照差值，时序采集各模式要求订单、权益和统计逐字节一致。
  时序探针沿用 CLI 默认设置，关闭仅用于调试的死锁检测。采集对照两侧使用相同的 `opt` 测试包。配置化因子回放使用 280 根 bar 的归档。

## 目录/文件地图

| 路径 | 作用 |
| --- | --- |
| `main.go` | 进程入口，调用 `cli.RunCmd()` |
| `core/mode.go` | `Mode`（`ModeOther/Live/Backtest/Data`）、`EnvKind`（`EnvDryRun/Test/Prod`）与 `ParseMode/ParseEnv`、`String()`（线协议名仍是 `RunMode*`/`RunEnv*` 常量）、`ModeBy(backtest, live)` |
| `core/bt_features.go` | `BtFeatureLevel`（当前 21）：本构建的回测能力级别，必须单行 `const BtFeatureLevel = N`；bansite 编译前从源码解析它。各级含义见下文「回测能力级别」 |
| `core/killswitch.go` | 熔断开关实例 `KillSwitch`（`NewKillSwitch`、`Tripped`、`State`、`Trip`、`Reset`、`Subscribe`；nil 开关永不触发；已触发时再 `Trip` 不改变原因/时间、不通知订阅者）：由进程根 `entry.Root` 创建，经 `rtenv.Env.Kill` 交给其名下的全部 Runtime；只阻止新的代理式真实账户写入，不平仓 |
| `core/data.go` | 进程级变量与常量：`Version`、`UIVersion`、`SysLang`、标签常量（EnterTag/ExitTag）、订单类型；不含交易所、市场、品种或策略状态 |
| `core/runtime_state.go` | `State` 及其类型安全访问器（pairs 准入快照、ban、no_enter、timeframe、JobPerf/PerfSta、OdBook、订单撮合开关、tf hits、退出钩子栈 `shutdown.Stack`、`Fail/Fault`、`Sleep`、Stop/Close）；这些状态只能经 `*State` 方法访问 |
| `core/market.go` | `MarketRef`（一个已配置市场的纯数据身份：`Label`、`Profile`、`DataVenue`、`TradeVenue`、`Type`）与 `(*State).MarketRefs/MarketRef/MarketLabels` |
| `core/runtime_logger.go` | `(*State).Log()`：绑定的 logger，零值 State 返回 nop logger |
| `core/currency.go` | `IsFiat`：ISO 4217 代码精确匹配（大小写不敏感），稳定币/代币不是法币 |
| `core/common.go` `core/perf_file.go` | `Param` 超参数采样（正态映射）；`MarshalYaml`；`(*State).DumpPerfs`/`DumpScopedPerfs` 评分导出与 `PerfScope` |
| `core/utils.go` | `SplitSymbol`（按 `/ : -` 切分）、`FormatPairGroups`（日志分组输出，不解析品种） |
| `core/calc.go` | `Ema`、`NumSet`（时间桶聚合） |
| `core/types.go` | `PerfSta/JobPerf`、`Param`、`TimeValueRange` 等数据结构 |
| `core/errors.go` | 错误码（-100 ~ -202）与 `errs.UpdateErrNames` 注册 |
| `config/types.go` | 配置数据结构（`Config`、`RunPolicyConfig`、`AccountConfig`、`DatabaseConfig`、`APIServerConfig`…），键声明在 `yaml`/`schema`/`doc` tag；常量 `DefAcc`（`"default"`） |
| `config/markets.go` | `MarketConfig`（`markets.<label>`）、`MarketKinds/MarketTypes/MarketAssets`、`(*Config).NormalizeMarkets`（市场、场所、基准货币、账户场所绑定、策略 `markets` 的校验与默认值）、`SingleMarket`、`MarketLabels`、`PolicyMarkets`、`TradeVenues`、`QuoteCurrencies`、`VenueOptions`、`(*AccountConfig).HasCredentials/TradesOn/TradesSession/Secret` |
| `config/account_binding.go` | 账户 ↔ 场所会话的唯一解析：`TradeSession`/`(*Config).TradeSessions`（市场按场所、`type`、场所 `options` 与合约类型分组为交易会话）、`(*Config).BindAccount`/`BindAccounts`（`AccountBinding`；类型化 `Issue`：`account_venue_invalid`、`account_market_type_invalid`、`account_session_ambiguous`，`market_without_account`（有策略运行其上为错误，否则警告））、`ContractType` |
| `config/account_pairs.go` | 账户的品种：`(*Config).AccountPairs`（按 `BindAccount` 的市场、策略品种、`标签@名称`、策略 `markets` 与 `(*MarketConfig).MayHold` 静态归属）、`SplitPairName`、`PolicyScope`、`PolicyPairNames`、`DeclaredSettlement`；`SymbolFitsMarketType` 仍在 `account_binding.go`（现货无 settle，反向以 base 结算，线性以 base 以外的币结算，如 `BTC/USD:USDC`；其他类型全收） |
| `config/account_capital.go` | 账户资本与结算币种：`(*Config).AccountCapital`（`accounts.<名>.wallet_amounts` 优先于根级）、`AccountSettlement`、`PairSettlement`、`AccountWallet`（预检的 1/3 下限所比较的金额）、`StaticSettlement`、`SettlementOf` |
| `config/credentials.go` | 账户凭据块 `ApiSecretConfig` 的方法（`Empty`、`Clone`、`Options`、`SecretValues`）、`CheckCredentials(venue, secret)`（按 `bex.Describe(venue).Creds` 校验必填字段，每个场所只读取一次描述）、`normalizeCredentialLayer`（`prod`/`test` 块的未知键与形状检查）、`redactAccountCredentials`（`EffectiveYAML` 的凭据遮蔽） |
| `config/universe.go` | `UniverseConfig`（`markets.<label>.universe` 与 `run_policy[].universe`：producer `symbols`/`index`/`future`/`producer`+`args`，排名 `top_by`/`max`/`min_value`/`back_period`，`filters`）、`FutureUniverseConfig`、`UniverseOf`、`normalizeUniverses` 校验 |
| `config/roll.go` | `RollConfig`（`markets.<label>.roll`：`rule` lead/calendar/venue、`rank`、`lead_days`、`expiry_days`、`guard_days`、`close_retry_bars`）与策略级 `roll` 取值常量 `RollPolicyAuto/Manual/CloseOnly`、`RollPolicyOf` |
| `config/api_security.go` `config/approval_real.go` | 实盘 API 登录防护/PoW 验证码/凭据强度的默认值与解析；MCP 审批规则的动作清单、有效期窗口与真实账户限额校验（见 08） |
| `config/envexpand.go`, `config/envscrub.go` | `EnvPolicy`（零值禁用；`EnvDisabled/EnvExpandAll/EnvAllow/EnvLookup/EnvKeepLiteral`）、`expandEnvText/expandLayerEnv`、`EscapeEnvText`；`envScrub`：记住展开值与展开字段，所有返回的消息（Issue/错误/警告）按字段关系遮蔽（`Raw.Spec`、`parseRawLayers`、`Config.Normalize*` 经 `Config.scrub`） |
| `config/raw.go` | `Raw`、`FieldOrigin`（`Source/Kind/Env`）、`LoadRaw`/`ParseRaw(raws, paths, env)`、分层读取与合并（`parseRawLayers`、`configDocument`、`mergeConfigLayer`、`recordLayerOrigins`、`${VAR}` 展开的 env 来源、`parseRawLayers` 的用户级层标记）、`Raw.decode`（拆出账户执行键、按 tag 拒绝未知键、解码策略） |
| `config/spec.go` | `Spec`：`View/DataDir/StrategyDir/Location/ParsePath/DefaultAccount`、派生（`Derive/DeriveForRun/WithDirs/Clone/WithExecutionMode`）、`ForRuntime`、`EffectiveYAML`、`Hash`、`ResolvePath`、`Origin(s)`、`Resolve`（运行时解析品种名的唯一就地写入点）、`MarshalYAML`；`Raw.Spec`、`LoadSpec`、`ParseSpec`、`ParseSpecFiles`、`LoadRuntimeSpec` |
| `config/market_rules.go` | `MarketRules`（`markets.<label>.rules`：`class`/`symbols` 原始补丁，`Raw()` 取出后由 `rule.ParseMarketPatches` 解析为 `rule.Patch`，语义见 `10_rule.md`） |
| `config/market_block.go` | `MarketCatalogItem`（`tool markets` 条目的配置侧形状，`(*MarketConfig).CatalogItem`）、`MarketBlock`/`MarketBlockYAML`：由目录条目生成最小合法 `markets.<标签>` 块并经 `normalizeMarket` 校验（`MarketCatalogItemSchemaVersion` = 1） |
| `config/shallow.go` | `normalizeConfigLayer`（处理 `engine`、`factor` 块展开、`execution.accounts` 别名、密码规范化）；`normalizeMarketLayer`（拒绝已移除的根键 `removedRootKeys` 与嵌套在场所名下的账户凭据、把标量写法的 `asset/kind/quote/settle` 与策略 `markets` 规范为列表）；市场、账户、规则的未知键由 tag 驱动的已知键检查报告 |
| `config/advanced_docs*.go` | 高级区块每个键的中英文说明：`advancedDocs()` 汇总 `advDocsRuntime`（data/execution/account/instrument）、`advDocsFactor`、`advDocsPortfolio` 三张表，键为 `<区块名>.<键>`；供 `JSONSchema()` 的 `description` 与 bandoc 高级区块表使用 |
| `config/advanced.go` | 因子引擎高级区块（data/execution/accounts/run_policy 因子键）的声明式表：`advancedSections`（各嵌套层级允许的键，按顺序首个匹配）与 `advancedRules`（值的类型/枚举/范围），`validateAdvanced` 据此校验；`ParseDurationOverride` |
| `config/migration.go` | 配置路径规范化与原子写回（`WriteConfigAtomic`，带路径锁、过期字节校验、临时文件 + rename；`WriteSourceAtomic` 用于从不迁移的项目文件，不建锁文件） |
| `config/migration_unix.go` / `migration_windows.go` | 文件锁（unix 为 `flock`，windows 为 `LockFileEx` 独占锁，锁文件为 `<path>.migration.lock`）、权限保留、目录 fsync 的平台实现；`stale_locks.go` 的 `RemoveStaleSourceLocks` 清理旧版本留在策略源码旁的空且无人持有的 `*.go.migration.lock`（开发服务启动时扫描策略目录，配置文件的锁不动） |
| `config/runtime_config.go` | `(*Config).NormalizeRuntime`（tag 默认值、枚举/范围校验、`NormalizeMarkets`、保证金模式、`NormalizeRunPolicies`；`Spec.ForRuntime` 调用它并把默认值记为 `default` 来源） |
| `config/margin_mode.go` | 合约保证金模式 `MarginCross`/`MarginIsolated`、`NormalizeMarginMode`（空 = cross，未知值报错）、`(*Config).MarginModeOf(account, market)` 与 `ResolveMarginMode`（优先级 `markets.<市场>.margin_mode` > `accounts.<账户>.margin_mode` > 根 `margin_mode` > cross；语义见 05「资金检查」） |
| `config/run_plan.go` | 实盘运行计划的无资源合法性规则，CLI 入口与 Web 预检共用同一批：`RunPlanRule`（`live_env`、`hub_funding_policy`、`embedded_forbidden`、`strategy_registered`）、类型化 `RunPlanError`、`ValidateLiveEnv`（只许空/prod/test/dry_run）、`ValidateLiveTopology`（dry_run 禁用内嵌实盘适配器）、`(*Config).ValidateLiveRunPlan(LiveRunFacts, registered)`（dry_run Hub 须 `funding_policy: explicit-zero`；时序策略名须已注册）；纸面资金费策略常量 `FundingExplicitZero`/`FundingVenueRate` |
| `config/upgrade.go`, `config/upgrade_nodes.go` | 旧配置升级器 `UpgradeConfigWith(raw, env, UpgradeOptions) (yaml, *UpgradeReport)`（`UpgradeConfig` 等于 `BtCompat: never`；`tool config-upgrade` 与批量命令 `tool migrate-strategy` 的实现）：在 `yaml.Node` 上做确定性、顺序固定的规则（`UpgradeRuleIDs`）：`env: backtest`→`dry_run`、`exchange.*/market_type/contract_type/extra_markets/stake_currency`→`markets`/`venues`/`base_currency`、`accounts.<账户>.<场所>.{prod,test}`→`venue`+`prod/test`、`pair_params` 冒号简写笔误、根与 `run_policy` 的逗号分隔 `timeframes`→`run_timeframes: [..]`（已有 `run_timeframes` 时删除旧键）；`UpgradeRemovedKeys`（`low_cost_action`、`api_server.enforce_legacy_write_roles`、`api_server.verbosity`、`database.retention`、`bt_in_live`、`kline_source`、`watch_jobs`、`account_pull_secs`、`odbook_ttl`、`put_limit_secs`、`margin_add_rate`、`bt_legacy_wallet_price`、`llm_models.*.{timeout_rate,prompt_price,completion_price,cache_price}`；路径段 `*` 匹配映射的所有条目；唯一的一张表，`tool config-upgrade` 与 `tool migrate-strategy` 共用，`TestEveryRemovedKeyHasACase` 与 `TestRemovedDeadKeysAreRejectedAndUpgraded` 逐键校验）删除，其余 schema 不再声明的键由 `ParseStored` 的未知键警告驱动的扫描删除（与 schema 同步，无第二份键表）；`bt_legacy_*`/`bt_compat` 合法，原样保留；`BtCompat: auto|always` 时，旧形状的回测配置（有 `timerange`/`time_start`/`time_end`/`wallet_amounts` 且发生过改写）末尾追加 `bt_compat: v0.9`（规则 `bt-compat-preset`；已有 `bt_compat`/`bt_legacy_*` 键不追加），并在 `UpgradeReport.Notes`（`schema_version` 2）里写明删除该键即得当前默认。输出再以 `ParseSpec` + `NormalizeRuntime`（同 `validate-config`；每个 `${NAME}` 改写为 `${NAME:-x}`，变量按 `env` 策略读取，读不到取占位）校验，剩余问题写入 `review`；已是当前形状的输入原样返回（幂等）。报告确定：所有遍历 map 的规则与校验（`normalizeMarketLayer`、`sanitizeStoredLayer`、`validateAdvanced`、`Raw.decode` 的账户执行键）按键排序，同一输入逐字节同一输出（`TestUpgradeConfigIsDeterministic` 跑 50 次比较）。`UpgradeReport{schema_version, changed, valid, applied[{rule,from,to}], removed[{key,reason}], review[{key,reason}]}` 只含键路径与原因，不含取值。夹具：`config/testdata/upgrade/legacy`（历史标签的 `doc/config.yml`、bansite 语料；`fragments/` 为无 `exchange.name`/`stake_currency` 的叠加片段，只能得到 `valid:false`）与 `golden/`（`UPDATE_UPGRADE_GOLDEN=1` 重生成）；`cli/tool/config_upgrade.go` 是 CLI 外壳 |
| `config/issue.go` | 类型化配置问题：`Issue{Code, Field, Message, Severity}`、`IssueList`（一次校验的全部问题）、稳定规则码常量 `Code*`、`NewIssue`（消息经 `RedactText` 遮蔽连接串）、`IssuesOf`（从 `errs.Error` 链取问题）、`IssueOf`（无类型问题时按回退码生成，并用 `Scrub` 与 `Spec.SecretValues()` 抹去凭据）、`invalidf`/`ruleErrorf`（尚无专属码的规则，字段取自消息开头的路径）、`yamlIssue`（YAML 语法错只保留文件名与行号）、`decodeIssues`（mapstructure 类型错）。加载、schema、策略、市场、周期各层的校验函数返回这些类型，`validate-config --json` 与致命错误行据此给出规则码和字段路径 |
| `config/live_check.go` | `Config.LiveAccessIssues`：实盘静态预检的 API 访问项——`APIServerConfig.Validate` 与账户/用户角色（`LiveRoles` 之外为警告 `role_unknown`）；`LiveRoles` 为仪表盘写路由识别的角色集。 |
| `config/schema.go` | 结构体 tag 引擎：`schema:"required enum= min= max= default= init hint"` 与 `doc`/`doc_zh`；`KnownKeys`、`collectUnknownKeys`（未知键报错并给出最接近的键，`x-` 前缀根键忽略）、`applyDefaults`、`validateSchema`、`LookupField` |
| `config/schema_json.go` `config/schema_doc.go` | `JSONSchema()`/`JSONSchemaBytes()`（Web 编辑器与 MCP 的配置 schema，生成 `doc/config.schema.json`）；`ReferenceMarkdown(lang)` 生成 bandoc 配置指南中的键参考表（`<!-- config-reference:begin/end -->` 之间），`schema_docs_test.go` 的过期测试比对它们，`UPDATE_CONFIG_DOCS=1 go test ./config -run TestGeneratedConfig` 重新生成 |
| `config/paths.go` | 目录解析：`ResolveDataDir`（显式 `--datadir` 优先于 `BanDataDir`）、`ResolveScriptDir`（`BanScriptDir`，缺省 `<data_dir>/scripts`）、`ScriptManaged`（`BanScriptManaged`）；没有无参数据目录读取与包级目录缓存，路径解析用 `Spec.ParsePath` |
| `config/overrides.go` | CLI 覆盖与时间范围：`(*Config).Apply/applyArguments/applyTimeRange`、`applyCLIOrigins`（`Kind="cli"`） |
| `config/policy.go` | 引擎常量 `time_series`/`factor`、`RunPolicyConfig` 的引擎字段（`Engine/StrategyID/Account/CapitalWeight/Factor`）与 `MarshalYAML`、`decodePolicy`、`(*Config).PoliciesOf/TimeSeriesPolicies/Engines/PolicyAccounts（无 `account` 的策略在所有环境都运行在全部可交易账户上）/validate/CheckTimeSeriesOnly` |
| `config/policy_params.go` | `RunPolicyConfig` 的参数方法（`ID/Key/OdDirt/Param/Def/DefInt/Require/Requiref/HyperParams/MergeDefsFrom/KeepHyperOnly/ToYaml/PairDup`）与 `BadParamError` |
| `config/accessors.go` | `Config` 的只读访问器（`StaticPairs/Strats/RunTimeFrames/ShowPairs/FreshEquity/RulesBeforeFirst`）、`DumpYaml/HashCode`、`SplitTimeFrames`、`StratPerfConfig.Validate` |
| `config/secret_snapshot.go` | `SnapshotText`（落盘用：按 `RedactConfigText` 规则连键删除凭据，无凭据时原样返回）与 `RestoreSecrets`（从本地配置补回快照缺失的凭据键） |
| `config/workspace_layer.go` | 提交配置叠加工作区配置的规则（`CleanSubmitted`、`WorkspaceLayer`，见 08）与缺省文件顺序 `DefaultFileNames`/`OrderLayers` |
| `config/redact_text.go` | `RedactConfigText(text)`：配置文本（YAML/JSON）的展示用遮蔽，不要求通过校验（可解析则按 yaml.Node 只掩取值：键名、键序、嵌套、锚点/别名、注释、flow 写法保留，别名指向凭据时掩被指向的节点，注释内的 `key: 值` 行按同一规则掩；不可解析或只有注释时 `redactLines` 按缩进跟踪路径，凭据键/块之下的所有行都掩，失败即关闭、不会原样返回；`TestRedactConfigTextProperties*` 对 21 份升级夹具、示例配置与对抗形态断言：输出可解析、键路径集相等、密值不出现、`${VAR}` 保留、幂等）；规则复用 `SecretKey`、`channelSecretKey`（`redactChannel` 的键集合）与 `redactedValue`：凭据键名（含未知键）、`mail`/`venues`/`accounts.*.prod|test`/`markets.*.options`/`api_server.mcp.gateway_*` 整块、`database.url`/`sid_registry_url`、含 `dsn`/`webhook` 的键、含 `user:password@` 的值；`${VAR}` 占位符保留（`:-默认值` 被遮蔽） |
| `config/secret_mask.go` | 配置文档的单值级凭据判定与原地遮蔽/还原（`SecretScalar`、`MaskSecrets`、`MaskConfigFile`、`RestoreConfigFile`），供 Web 编辑器与草稿使用；`Config.SecretStrings()` 与 `Spec.SecretValues()` 列出日志/报错清洗用的密值，判定同 `SecretScalar`，但 `venues`/`markets.*.options` 内只计凭据键名与 `username`（不把 `linear` 之类的普通选项值替换成 `***`）。凭据键名只在 `config.SecretKey`（`user_level.go`）定义一处：忽略大小写与 `_-.`，含 secret、password/passwd、passphrase、pwd、token、api/app/access/private/signer key、authorization、cookie、credential、`*creds`，`*_env`/`*_file` 除外 |
| `config/clone.go` `config/desensitize.go` | 反射一次性深拷贝（`Config.Clone`、`CloneForRun` 去掉 `api_server/rpc_channels/mail`、`RunPolicyConfig.Clone` 另复制超参定义缓存）；`Config.Desensitize`（去掉凭据与密钥后的副本）；`Config.SnapshotYAML`（结果目录的 `config.yml`：`Desensitize` 后再按 `RedactConfigText` 的规则删除其余凭据键，含自由参数里的密钥、连接串里的 `password=`、URL 的 `token=`；删键而非写占位符，重放时由本地配置补齐）；`Config.PublicYAML`（接口返回用：`Desensitize` 后再经 `RedactConfigText`，遮蔽 `universe.args` 等自由映射中的密钥键与任意值内嵌的 `user:password@`） |
| `config/llm_section.go` `config/local_config.go` | `llm_models` 段读取与 `GetLLMModel(Names)`（条目含 `api_type`、单价 `price_in`/`price_out`/`price_cache_read`、`knowledge_cutoff`；`ResolveLLMModels` 拒绝负单价与非 `YYYY-MM-DD` 的日期）；`UpdateLocal(dataDir, …)`/`MergeConfigPaths`（docker 启动时把额外 YAML 合并写入 `config.local.yml`） |
| `config/ai_advice.go` | 实验段 `ai_advice`（`Config.AIAdvice`，省略即 `off`）及校验。`validateAdvice`（`validateSections` 末尾，所有加载路径）查与运行方式无关的内容：时长、`replay.file`、`review`（`deadline` 5s–60s 默认 20s，`exits_every` 空或 15m–24h，`model` 省略沿用 `ai_advice.model`，`budget` 默认每日 150 次、400000 token、4 美元（模型条目无单价时不设美元上限；显式 0 为不限），`apply` 的边界 `veto_cooldown`（默认 15m，`0s` 关闭，≤24h）、`max_actions_per_position`（默认 3）、`max_actions_per_day`（默认 20），见 `AIAdviceReview.ApplyLimits`）；`ValidateAdviceLive`（`entry/run_plan.go:planTrade` 与所有实盘路径都经过的 `entry/engine_live.go:runLive`）：`env` 为 prod/test 时，`propose.enabled` 或 `review.apply` 为 true 即拒绝启动（即使 `mode: off`），其余情况非 `off` 一律拒绝；`mode` 非 `off` 的交易运行中 `review.apply` 需 `paper` 或 `shadow` 且开启复核（`run_policy[].no_review_apply` 让单个策略退出），`propose.enabled` 在 `dry_run` 下接受（需模型、密钥、单价与机器人 `name`，`usd_per_run` 需模型单价）；`propose`（`model` 省略沿用 `ai_advice.model`，`deadline` 5s–60s 默认 20s，`calls_per_run`、`usd_per_run` 为单次运行上限、0 不限、不得为负）；二者任一为 true 时 `posture.source` 允许 `off`；`propose.enabled` 在 `shadow`/`paper` 交易运行与 `mode: replay` 的回测中生效；`replay` 只用于回测，`shadow`/`paper` 要求姿态来源、模型条目与密钥（`posture.source: push` 不需要模型）、`usd_per_day` 要求单价，开启 `review` 时还要求模型、其美元上限所需单价与机器人 `name`，`paper` 还要求机器人 `name` 与留有余量的 `calls_per_day`；`ValidateAdviceReplay` 供回测（`policies` 须匹配 `run_policy`）。`relay_sim_unfinish` 与 `replay`/`shadow`/`paper` 都不能同用。`posture.every` ≤ `posture.ttl` ≤ 24h。`ValidateAdviceEngines`（`entry/engine.go:runBacktestEngines`、`opt/advice_replay.go:bindAdvice`）：运行中有 `factor` 策略时拒绝 `replay`。`NarrowAdvice` 供 `backtest --separate`：先按完整配置校验 `policies`，再只留下拆出的策略。`off` 时这些校验都直接返回。回测中 `shadow`/`paper` 等同 `off`，混合回测在每个结果的 `issues` 中报 `ADVICE_NOT_APPLIED` |
| `config/perf_io.go` `config/timerange.go` `config/export_config.go` | `LoadPerfsWithCoreState`/`LoadScopedPerfs`；`ParseTimeRange`；`GetExportConfig/ExportConfig.Validate` |
| `config/notify_runtime.go` | `(*Config).CopyNotifications`：`Config.CloneForRun` 有意不带通知段（`Desensitize` 与 Web 视图依赖这一点），按账户运行时配置经它把 `rpc_channels`、`mail`、`webhook` 及该账户的 `rpc_channels` 引用深拷贝进来；`inbound=false` 时去掉所有 `type: telegram` 渠道（会开 bot 监听或仪表盘连接）及账户对它们的引用，并返回被去掉的渠道名 |
| `config/historical_coverage.go` | `HistoricalCoverageConfig`（回测历史覆盖声明的归一化与查询） |
| `config/common.go` | 代理解析 `ExchangeProxyOption(params)`（取场所参数中的 `proxy`，否则探测系统代理，进程内只探测一次；macOS 读 `scutil --proxy`；无代理时返回显式 `"no"`） |
| `config/output_dir.go` | `AllocateOutputDir`：用 `Mkdir` 作为原子占位，冲突时加 `_N` 后缀 |
| `config/load_options.go` | `LoadOptions`（加载器覆盖项：`ExplicitFlags`、`Configs`、`ConfigData`、`DataDir`、`NoDefault`、`Env`、`UserLevel`、`TimeRangeOptional`、`TimeRange/TimeStart/TimeEnd`、`Pairs/TimeFrames`、`StakeAmount/StakePct`、`BTStrict`、`TimeZone`、`MaxPoolSize`），`ArrString`；各命令的专属参数在 `cli/<group>` 的 `Options` 与对应包的 `*Options` 里 |
| `config/log_options.go` | `LogOptions`（`File/Level/TimeZone/Buffered`，`Install` 安装 banexg 全局 logger）、`(*Config).ResolveDisplayLocation`、`NewDisplayLogEncoder` |
| `config/*_test.go` | 配置行为回归测试（含 `testdata/v0.5.7.yml` 旧版样例） |
| `btime/state.go` | `ClockState`：每 Runtime 时钟（回测为原子递增的模拟时间，实盘为 NTP 校正时间） |
| `btime/main.go` | 真实时间函数（`UTCStamp/UTCTime/MSToTime`，不依赖运行模式）、`ParseTimeMS`、`ToDateStr*`、`ToTime`、`Setup()`（把 `time.Local` 设为 UTC，由入口显式调用，包本身没有 `init()`） |
| `btime/common.go` | `RetryWaits`：按 key 的指数退避等待表 |
| `marketstate/price_state.go` | `PriceState`：按 sid 的 bid/ask/bar 价格表、按币种代码的价格表、过期判断、`RefreshLatestPriceAt`（实盘价格刷新，3 秒节流） |
| `marketstate/price.go` | 价格过期常量（`const`，不可变）：`PriceExpireMS`（60 秒）、`PriceStrictExpireMS`（10 秒）、`DecisionPriceMaxAgeMS`（5 分钟）、`Day10MSecs`；`StampMS` 优先用场所的行情时间 |
| `marketstate/market_state.go` | `PairCopiedState`（爬虫进度，键为 sid，原子 max）、`MarketState`（Prices + PairCopied，Runtime 所有）；构造 `NewMarketState` |
| `rtenv/env.go` `rtenv/account_book.go` | `Env`（共享只读句柄 `Core/Clock/Config/Symbols/Storage/Markets/Kill`、`Context()`、`ConfigView()`、`DataDir()`、`MarketOf/MarketOfSymbol`、`With(fn)`）；`AccountBook`（`NewAccountBook`、`Get/Map/Names/Len`、`StakePctAmt/SetStakePctAmt/UpdateStakePctAmt`，自带锁） |
| `pkg/sched/cron.go` `pkg/sched/cron_expr.go` | `Scheduler` 接口与 `NewScheduler*`（每个 Runtime 一个隔离 cron 实例；没有进程级单例）；`NewCronScheduler*`、`CronAlign` |
| `pkg/banio/banio.go` | BanIO：`BanConn`、`ServerIO`、`ClientIO`，消息编解码、压缩、可选 AES、重连、心跳（详见 banio.md） |
| `pkg/exprlang/exprlang.go` | 标量表达式前端：`Parse(src, Limits, *nodes)` 产出 `Node` AST（`Kind`）、解析限额、`Error`/`Locate`（字节偏移 → 行列）、`ArgCount`（实参个数检查）、`Const`/`ConstInt`（常量折叠，窗口实参不产生指令）、`IsIdent`；只依赖标准库，`orm/derive` 与 `factor/expr` 各自在其上做名称绑定与降级 |
| `notify/mail/email.go` | `MailSender`（SMTP、附件、multipart）；没有进程级发件人或队列，channel `Session` 按配置 `mail` 创建 |
| `pkg/fsx/yaml_merge.go` `pkg/fsx/file_util.go` | `MergeYamlStr`（文本规则合并多份 YAML）；目录复制/移动/删除、CSV 读写（可压缩）、K 线转字符串、文件尾部读取、字体加载、gob 编解码（XLSX 读取在唯一调用方 `cli/tool/offline/xlsx.go`） |
| `pkg/cliui/progress.go` `pkg/cliui/term.go` | `PrgBar`、`StagedPrg`（分阶段进度）；`ReadInput/ReadConfirm`、`OpenBrowser` |
| `pkg/cliui/progress_sink.go` | `NewProgressSink(w, jsonLines, prefix, now)`：`StagedPrg.AddTrigger` 的回调，文本模式写 `<prefix>: <rate>`，JSON 模式写 `ProgressEvent{schema_version, ts, phase, done, total, pct, message}` 行（`total` 为 `core.StepTotal`，每 200ms 至多一行，末行必写） |
| `pkg/cliui/progress_fd_unix.go` `pkg/cliui/progress_fd_other.go` | `DupProgressFD(fd)`：复制继承的 `--progress-fd` 描述符（私有副本，`CloseOnExec`），调用方拥有副本、原描述符保持其所有者；不得直接 `os.NewFile(fd)`——其 finalizer 会在对象不可达后关闭该号码，而号码可能已被别的打开文件（租约锁文件）复用；非 unix 返回错误，调用方回退 stdout |
| `market/calendar/tf.go` | `RoundSecsTF`、`SecsToTfNum`（纯标准库） |
| `market/calendar/ohlcv/` | `BuildOHLCV`（按 `Calendar` 把子周期合成粗周期）、`FillOHLCVLacks`；`RegisterTimeframes()` 向 banexg 注册 `ws` 周期（由入口显式调用）。这些依赖 banexg 的函数不在纯包 `calendar` 内 |
| `market/calendar/session.go` `market/calendar/utc_date.go` | UTC 虚拟交易日切与会话原语（`UTCSessionWindow`、`NamedSession` 数据表、`InUTCWindow`、`BarInUTCWindow`、`BarTouchesUTCWeekdays`、`SessionDayIndex`…）与 UTC 日历、月度交割日、季节性与跨周期定投触发原语 |
| `pkg/stats/` | 收益/风险指标（Sharpe/Sortino/Ulcer/Steady/回撤/期望）、KMeans、年化 Sharpe 的区块自助区间（`bootstrap.go`）、数值辅助（`IsFinite`/`AllFinite`/`NanInfTo`，全仓统一的有限值判断）、资产评分；`pkg/stats/corr` 相关性矩阵与图片渲染 |
| `pkg/textx/` `pkg/colls/` `pkg/sysx/` | 文本/哈希辅助；泛型集合助手（`KeysOfMap`、`MapKeys`、`ParallelRun`…）；Docker/系统语言/CPU profile/AES-GCM/HTTP 响应包装、`sysx.Setup()`（设置 `core.SysLang`） |
| `entry/process_setup.go` | `SetupProcess()`：各 main 启动时调用的显式进程初始化（`btime.Setup`、`ohlcv.RegisterTimeframes`、`sysx.Setup`）；基础层唯一的 `init()` 是 `core/errors.go` 的错误码名注册，不改进程状态；测试用 `internal/testenv.Setup()` |
| `biz/audit/funding.go` | `AuditFunding`：venue 资金费快照与账本的只读对账 |
| `biz/audit/market.go` | `StageRefresh`（候选行与基线行比对，写入 staged 版本记录）、`DetectFlatMarket`（同周期多标的 OHLC 相同且零量的告警） |
| `biz/audit/README.md` | 审计命令的使用说明与边界（只读，不 apply） |
| `cmd/orderinspect/main.go` | 一次性排查工具（读取 gob 订单，打印固定下标的订单） |
| `internal/goroutine/` | 后台 goroutine 唯一启动器（`Go`/`Detached`/`Capture`、`Sink`），见 §7.1 |
| `internal/lifecycle/` | 机器人生命周期事件日志（`journal.go`，各平台文件锁 `lock_*.go`），见 [05](05_biz_orders_live.md)「实盘停机记录」 |
| `internal/testenv/` | `testenv.go`（`Setup()`）、`klinefx/all.go`（K 线样本数据，带键字面量）、`factorfx/factorfx.go`（因子 YAML 夹具与真实临时目录）、`realdb_lock_*.go`（`LockRealDB`：`BANBOT_TEST_INTEGRATION=1` 时串行化共享集成数据库的各包测试二进制的文件锁）；L8 测试专用，无生产引用 |
| `internal/testutil/` | `RequireIntegration(t)` 集成测试跳过门槛、`RequireLive(t, hosts...)` 实网门（`integration.go`）、`HermeticDBConfig`（`dbconfig.go`）、`UniqueSID`（`sid.go`） |
| `internal/archtest/` | 全部守卫测试与 allowlist：`layers_test.go`（包分层与各子树方向）、`orm_pkgs_test.go`（orm 子包方向、测试支撑包）、`pkg_imports_test.go`（`pkg/` import 集合）、`banexg_concrete_test.go`、`web_size_test.go`、`globals_test.go` + `globals_immutable_test.go` + `globals_allowlist.txt`、`complexity_test.go` + `complexity_allowlist.txt`、`clone_test.go` + `clone_allowlist.txt`、`env_copy_test.go`、`spec_readonly_test.go`、`xc7_test.go` + `goroutine_test.go` + `xc7_*_allowlist.txt`、`gofmt_test.go`、`sdk_import_set_test.go`/`sdk_export_test.go`/`sdk_import_docs_test.go`/`sdk_surface_test.go`/`sdk_reach_test.go` + `sdk_reach_allowlist.txt`（策略 SDK 边界）、`testdata/`（`reachfix` 夹具）；逐项见「internal/archtest 守卫一览」 |
| `internal/fsroot/fsroot.go` | `Root`（`Open/With/Unconfined/Resolve/Close` 与经 `os.Root` 的文件操作）、`ErrEscape`、`Grant`；见「策略 SDK 边界」 |
| `internal/sdkset/sdkset.go` `internal/sdkset/sdk_import_set.txt` | 稳定 import 集合的定义（`Packages/EngineOnly/ExternalModules/ExternalSymbols/Allowed`）、`Build()` 导出与嵌入的导出名快照；`cli/tool/sdk_imports.go` 与 `internal/archtest` 共用 |
| `internal/strathooks/strathooks.go` | `Token`/`Mint`/`Valid`/`Require`：`strat` 引擎侧入口的能力令牌 |
| `internal/defs/defs.go` `internal/trial/trial.go` | `Param/Schema/Definition/Registry`（参数声明与定义注册表）；试验 `Record/Metrics` 与 JSONL `Append/Lines/Read` |
| `internal/shutdown/shutdown.go` | `Stack`：LIFO 关停钩子（`Add/AddFunc/Run/Started`）与 join 相位（`TryAddJoin/AddJoin/Join`），见 §7 |
| `internal/registry/registry.go` | 泛型注册表 `Registry[K,V]` |
| `internal/lock/lock.go`、`lock_deadlock.go`、`keyed.go` | `Mutex/RWMutex`，`deadlock` 构建标签切换为 go-deadlock；`KeyedMutex[K]`、`LastSeen[K]` |
| `scripts/` | `accept_backtest_baseline.sh`、`db_rollback_0_4.sh`、`normalize_backtest_orders.py`、`architecture_performance.py`（及其测试与 .md）、`run_architecture_race.ps1`、`check_documentation_links.py`、`module_isolation_test.go`（build tag）、`typednil_test.go`（typed-nil 门禁，见「常见易踩坑」）、`china.py`（tushare 数据下载脚本）、`test_*.py`（脚本自测） |
| `scripts/perf/` `scripts/mcp-smoke/` `scripts/install/` | 离线性能门禁（`compare.py` 与 `probes`）、MCP 冒烟测试程序（`main.go`、`clients.go`）、安装脚本（`install.sh`/`install.ps1`） |
| `docker/Dockerfile` | 应用镜像：基于 golang:1.26.8，克隆 banstrats，内置 QuestDB 9.3.2，`bot init` |
| `docker/base/base.Dockerfile` `docker/base/Dockerfile` | 分阶段构建：基础镜像（预下载依赖）与增量镜像（`FROM banbot/banbase`） |
| `docker/gateway.Dockerfile` `docker/gateway.compose.yml` `docker/gateway.example.json` `docker/gateway.md` | 独立只读 MCP 网关的镜像、compose 与配置样例（见 [08](08_entry_opt_web_rpc.md)「独立只读 MCP 网关」） |
| `docker/bot.yml` `docker/db.yml` | compose 样例：应用容器（8000/8001）与 QuestDB 容器（9000/8812/9009） |
| `docker/README.md` `docker/base/README.md` | 镜像构建说明 |

## 核心类型与接口

### core

- **`core.State`**（`core/runtime_state.go`）：一个 Runtime 的可变状态。
  - 构造期固定的字段全部私有，经 `core.NewState(parent, opts...)` 的 Option 写入（`WithMode/WithEnv/WithStartAt/WithMarkets/WithLogger/WithNetDisable/WithParallelOnBar/WithNumTaCache/WithConcurNum`），读取不加锁：`Mode()`、`EnvKind()`、`IsLive()`、`IsBacktest()`、`IsReal()`（live 且环境不是 dry_run）、`StartAt()`、`Markets()`、`NetDisabled()`、`ParallelOnBar()`、`NumTaCache()`、`ConcurNum()`、`Log()`。`NewStateWith(opts...)` 用后台 ctx 建派生/测试状态。`SetMode/SetEnv/SetNetDisable/SetMarkets/SetLogger/SetLogFile/SetStopAll` 只用于装配期和测试，不得与运行中的读取并发。
  - 其余私有字段必须走访问器，锁分别为 `flagsMu`、`admissionMu`(atomic 快照)、`lockOdMatch`、`tfPairHitsLock`：`tFSecs`、`stgPairTfs`、`banPairsUntil`、`noEnterUntil`、`jobPerfs`、`stratPerfSta`、`odBooks`、`orderMatchTfs`、`ctx/cancel`、`fault`、`exit`、`pairs`、`botRunning`、`checkWallets`。
  - 访问器族：`PairEnabled/SetPairs/SetAdmissionPair/SetAdmissionSnapshot/AdmissionPairs`（准入快照）、`IsPairBanned/SetPairBanUntil`、`NoEnterUntilFor/SetNoEnterUntil`、`StrategyTimeFrame/SetStrategyTimeFrame/ReplaceTimeFrameState`、`JobPerf/JobPerfValue/SetJobPerf/PerfSta/SetPerfSta/PerformanceSnapshot/WithPerformance`、`GetOdBook/SetOdBook`、`OrderMatchEnabled/SetOrderMatchEnabled/ReplaceOrderMatchTfs`、`AddTfPairHits/DrainTfPairHits`、`IsBotRunning/SetBotRunning`、`ShouldCheckWallets/SetCheckWallets`、`OnExit/OnExitCtx/TryOnExitWait/JoinExit/ExitContext`、`Fail/Fault`（后台 goroutine panic 的汇报点，见「进程与运行时」）、`Stop`（幂等，取消 ctx、置 botRunning=false、调用 `SetStopAll` 注册的回调，再按逆序执行退出钩子）、`Close`（等价于 Stop）、`Context/Done/Sleep`、`BeginSimOrderMatch/EndSimOrderMatch`（回测撮合计数）。
  - 零值 State 需 `EnsureRuntimeMaps()`；profiling 开关与 UI 语言不在 `State` 中（来自命令行参数与 `sysx.GetSystemLanguage()`）。
- **准入快照**：`admission atomic.Pointer[admissionSnapshot]`，写入时整体替换 map，热路径只做一次 atomic load。
- **品种键**：运行期所有按品种登记的状态（价格、job/env、订单、ban、绩效、订阅、订单簿、成交）都以品种 sid（`orm.Instrument.ID`，int32）为键，同一代码可以同时出现在多个市场（各自是独立品种）。字符串只出现在配置与线协议边界：`Catalog.Lookup(symbol, market...)` 把名字解析为品种，同一代码在多个市场时返回 `symbol X is ambiguous: markets a, b; pass the market label`，写成 `label@symbol` 即指定市场；之后代码一直携带 `*Instrument`。
- **进程级变量**（`core/data.go`）：只有 `SysLang`、`Version`、`UIVersion`（运行模式/环境、`netDisable`、`concurNum`、`numTaCache`、`startAt` 等只存在于 `core.State`）。`core` 不持有缓存。市场身份、品种列表、周期、ban/no_enter、tf hits、Job 绩效、订单簿和撮合周期没有包级变量或包级函数，只有 `*State` 字段与方法。
- **`core.MarketRef`**（`core/market.go`）：一个已配置市场的纯数据身份，用于日志、报告与 Web 载荷；带场所会话与账户的市场上下文是 `market.MarketCtx`，由品种经 `catalog.Catalog.MarketOf` 取得（见 [03](03_exchange_goods.md)）。
- **常量**：`RunModeLive/BackTest/Data/Other`、`RunEnvProd/Test/DryRun`（线协议与配置里的名字，对应 `Mode`/`EnvKind`）；`EnterTag*`、`ExitTag*`；`OrderType*`；`DelayBatchMS=3000`；`PrefMinRate=0.001`；`AmtDust=1e-8`。
- **错误码**（`core/errors.go`）：ErrRunTime(-100)、ErrBadConfig(-110)、ErrDb*(-120..-123)、ErrLiquidation/ErrLowFunds 等交易类(-130..)、ErrNet*(-140..)、ErrIO*(-150..)、ErrAuthFail(-200)、ErrRemoteError(-201)、ErrOutOfResource(-202)。

### config

- **`Raw`**（`config/raw.go`）：分层 YAML 合并出的一棵树（`Fields()`）、每个键的来源（`Origins()`：`FieldOrigin{Source, Kind(file|inline|cli|default), Env}`，`Env` 表示值来自 `${VAR}` 展开）、命令行输入与目录。`LoadRaw(args)` 读取，`ParseRaw` 解析内存文档，`Raw.Spec()` 校验并冻结。
- **`Spec`**（`config/spec.go`）：一次运行经校验并冻结的配置：私有的 `*Config`、生效 YAML 的 map 视图、来源、目录、展示时区与内容哈希。所有引擎、Runtime 与工具都只持有 `*Spec`。
  - `View() *Config` 共享且只读（`internal/archtest` 的 `TestSpecViewIsReadOnly` 拒绝非测试代码经 `View()` 写入）；需要改动时派生新 Spec：`Derive(fn)`（深拷贝后改动）、`DeriveForRun`（同时去掉 `api_server/rpc_channels/mail`）、`WithDirs`、`WithExecutionMode(mode, source)`、`Clone()`。深拷贝是 `config/clone.go` 的一次反射遍历，没有逐字段手写版本。
  - `ForRuntime()`：补齐 tag 声明的默认值（记为 `default` 来源）、校验 markets/venues/accounts（只查 banexg 注册表）并准备 time_series 策略；因子策略原样保留。`LoadSpec`/`ParseSpec`/`ParseSpecFiles` 产出的 Spec 只做不依赖注册表的校验（未知键、策略、预算、高级区块、枚举与范围），未设置的键仍保持“未设置”，供运行前的规划与预检读取。
  - `Origin/Origins`、`Engines()`、`EffectiveYAML(redact)`、`Hash()`（脱敏有效配置的 SHA-256，只算一次）、`ResolvePath(field)`（按来源文件解析相对路径）、`DataDir()/StrategyDir()/Location()/ParsePath()/DefaultAccount()`、`Resolve(fn)`（Runtime 启动时安装解析后的品种名，是唯一的就地写入点）。
- **`Config`**（`config/types.go`）：类型化的配置主体（`Spec.View()`）；键、枚举、范围、必填、默认值、文档由字段 tag 声明（`yaml`、`mapstructure`、`schema`、`doc`、`doc_zh`）。关键字段：`Env`、`Markets map[string]*MarketConfig`、`Venues map[string]map[string]any`（按场所 id 的 banexg 参数）、`BaseCurrency`、`StakeAmount/StakePct/MaxStakeAmt`、`TimeRangeRaw/TimeStart/TimeEnd`（`TimeRange *TimeTuple`）、`RunTimeframes`、`Pairs`、`Policies []*RunPolicyConfig`（YAML 键 `run_policy`，唯一策略列表）、`Data`/`Execution`（因子引擎高级区块）、`AccountExecution`（按账户名的执行覆盖，从 `accounts.<名>` 中拆出）、`Accounts map[string]*AccountConfig`、`Database *DatabaseConfig`、`APIServer`、`Mail`、`Webhook`、`RPCChannels`、`PairMgr`、`PairFilters`、`StratPerf`、`HistoricalCoverage`、`LLMModels`、`FatalStop`。
- **`MarketConfig`**（`config/markets.go`）：`Profile`、`Venue`（行情与下单同一场所的简写）、`Data`、`Broker`、`Type`、`Asset/Kind/Quote/Settle`（品种过滤）、`MarginMode`（该市场合约的保证金模式，见 `config/margin_mode.go`）、`Adjust`（none/pre/post）、`Rules *MarketRules`（`class`/`symbols` 规则补丁）、`Options`（覆盖在 `venues.<id>` 之上）、`Roll *RollConfig`（连续合约换月规则）、`Universe *UniverseConfig`（该市场的默认品种池）。`DataVenue()` = `Data` 否则 `Venue`；`TradeVenue()` = `Broker` 否则 `Venue`，空表示只能研究与回测。
- **`RunPolicyConfig`**（`config/types.go`）：`Name`、`Markets`（运行的市场标签，空 = 全部）、`Filters`、`Universe`、`Roll`（`auto`/`manual`/`close_only`，默认 auto）、`MinTfScore`、`TimeFrames/RunTimeframes`、`Pairs`、`Params`、`PairParams`、`StakeRate`、`MaxPair/MaxOpen/MaxSimulOpen/OrderBarMax`、`Dirt`（long/short/any）、`RefineTF`、`StopLoss`、`StratPerf`（按表现调整仓位）、`More`（`,remain` 收集未知键）、`defs`（超参定义缓存）。方法：`ID()`、`Key()`、`Param/Def/DefInt`（超参取值与定义）、`Require/Requiref`（策略构造期参数约束断言）、`PairDup`、`Clone()`、`ToYaml()`、`HyperParams()`。引擎字段：`Engine`（`time_series` 默认 / `factor`；`EngineKind()`、`IsEngine()`）、`StrategyID`（YAML `id`）、`Account`、`CapitalWeight`、`ExplicitEngine`、`Factor`（因子引擎键，YAML 中直接写在策略下）。`engine` 是保留键：写了就必须是已知引擎名（`checkPolicyEngine`，拼错报 `policy_engine_unsupported` 并提示最接近的名字），不能当作策略的开放参数；省略 `engine` 的策略保持开放的 `More`（`id/account/capital_weight/factor` 原样存入，写回 YAML 时与类型化字段并列，`MarshalYAML`），只有显式 `engine` 才启用身份语义；资金占比经 `internal/capweight.Read` 读取，与是否写 `engine` 无关。`Config.TimeSeriesPolicies()`/`PoliciesOf(engine)` 按引擎过滤，没有独立的 TS 投影
  - `config/policy_params.go:RunPolicyConfig.Def/DefInt` 的参数定义为 nil 时只取 `Params` 中的配置值或默认值，不登记或修改 `defs`；`DefInt` 使用 `math.Round` 取整（半整数远离零）。非 nil 时登记超参定义，`DefInt` 标记整数并将舍入后的搜索边界分别扩展 `-0.49/+0.49`。
  - `config/policy_params.go:RunPolicyConfig.Require/Requiref` 与 `BadParamError`（`config/types.go`）：当断言条件为假时抛出携带 `core.ErrBadConfig`（`[BadConfig]`）的 `*BadParamError`（实现 `Error()`/`Unwrap()`/`BanError()`），供策略工厂声明跨参数合法性约束并由上层转换为标准 `Error: [BadConfig] <msg>` 退出。
- **`LoadOptions`**（`config/load_options.go`）：命令行对配置的覆盖项。关键：`ExplicitFlags`（只有显式指定的 flag 才覆盖 YAML 中的零值）、`Configs`、`ConfigData`、`DataDir`、`NoDefault`、`Env`（`EnvPolicy`，见 §1.1）、`UserLevel`（见 §1）、`TimeRangeOptional`（无时间范围的配置也可加载）、`TimeRange/TimeStart/TimeEnd`、`Pairs/TimeFrames`、`StakeAmount/StakePct`、`TimeZone`；日志参数在独立的 `LogOptions`。
- **`AccountConfig`**：`Venue`（下单场所）、`MarketType`（账户交易的会话的市场类型，同一场所有多个市场类型时必写）、`Prod`/`Test *ApiSecretConfig`（`api_key`/`api_secret`/`password`/`uid`/`token`/`extra`；`extra` 是场所专有的账户选项；`Empty()` 判空，`Options()` 生成 banexg 账户选项：`ApiKey`/`ApiSecret`/`Password` 总是输出，`UID`/`Token` 非空时输出，`extra` 的键经 `textx.SnakeToCamel` 后原样输出且不能覆盖凭据字段；`SecretValues()` 列出除 `uid` 外的全部密钥字符串，供日志/报错清洗）、`NoTrade`、`StakeRate`、`MaxStakeAmt`、`Leverage`、`MarginMode`、`MaxPair`、`MaxOpenOrders`、`RPCChannels`、`APIServer *AccPwdRole`。`Secret(venue, env)` 按环境取凭据（账户绑定到其他场所时返回空凭据，永不为 nil）；`TradesOn(venue)` 在账户绑定该场所（任意市场类型）或未绑定（纸面账户）时为真；`TradesSession(venue, marketType)` 在账户绑定该场所且未写 `market_type` 或与之相同时为真；`HasCredentials()`。
- **`DatabaseConfig`**：`Url`、`AutoCreate`、`DbType`（questdb/timescale，空则自动探测）、`SIDRegistryURL`、`MaxPoolSize`、`QdbMemPct`、`QdbMaxMemMB`、`IlpAddr`、`Retention`、`Migrate`（允许删除/丢弃/重命名既有数据的升级步骤，否则此类步骤中止启动）。
- **类型链**：`Raw`（原样合并 + 来源）→ `Spec`（校验、冻结、含来源与哈希）。没有第二份视图或第二次手写深拷贝；`AccountConfig` 是不可变的，按百分比开单的实时金额 `StakePctAmt` 属于 `rtenv.AccountBook`（`StakePctAmt/SetStakePctAmt/UpdateStakePctAmt`，book 自带锁）。

### btime

- **`ClockState`**（`btime/state.go`）持有原子模拟时间和展示时区。`Now()` 返回 UTC，实盘 `TimeMS()` 使用经 bntp 校正的 `UTCStamp()`，`DisplayLocation()` 供策略输出格式化。
- **`RetryWaits`**（`btime/common.go`）：`SetFail(key)` 返回下次可重试时间戳；`NextRetry`、`Reset`。等待表默认 `3s, 6s, 12s, 30s`。

### marketstate / sched

- **`PriceState`**（`marketstate/price_state.go`）：`bidPrices/askPrices`（按 side，键为 sid，加 `lockPrices`）、`barPrices`（键为 sid，加 `lockBars`）、币种价格表 `ccyBids/ccyAsks/ccyBars`（键为币种代码）。同一代码在两个市场是两个 sid，价格各自独立；币种价由 `SetCcyPricesAt` 直接写入，或在登记报价/结算币均为"平价币种"的品种价格时由其基础币种别名得到（币种取自 `orm.Instrument` 字段，不解析符号文本）。平价币种是价值恰为 1 单位账户基础币的币种，由 `SetParityCurrencies` 声明（Runtime 创建时取 `Config.ParityCurrencies()`：`base_currency` 加配置的 `pegged_currencies`；`CopyParityFrom` 供隔离副本沿用），未声明的币种（含其它法币、稳定币）没有价格假设，需要自己的行情/汇率。方法：`GetPriceSafeExpAt(now, sid, side, exp)`（无效返回 -1）、`GetCcyPriceAt(now, code, side, exp)`（币种价；平价币种直接返回 1，`IsParityCurrency` 可查询）、`GetLastBarPriceAt(sid)`、`GetCcyLastBarPrice(code)`、`GetLastBarTimeAt`（最后一根 bar 价格的登记时间，无则 0）、`SetBarPriceAt(now, ins, price)`、`SetPriceAt(now, ins, ask, bid)`、`SetPricesAt(now, []PricePoint, side)`、`SetCcyPricesAt`、`IsPriceEmpty`、`Reset`、`RefreshLatestPriceAt(nowMS, exchange, catalog, ins)`（实盘刷新；`PriceState` 或 `exchange` 为 nil 时返回错误）。
- **`MarketState`**（`marketstate/market_state.go`）：`Prices *PriceState`、`PairCopied *PairCopiedState`，`NewMarketState()` 创建空表，`Reset()` 清空。
- **`PairCopiedState`**：`values map[int32][2]int64`（sid → [barMS, waitMS]），`lastBarMs`/`lastCopiedMs` 为 atomic，只增不减（`atomicMax`），删除时重算。
- **`Scheduler`**（`pkg/sched/cron.go`）：`AddFunc/Start/Stop`，内部是 `banbox/cron/v3` 并使用 NTP 时钟。

### audit

- **`FundingSnapshot`**（venue 侧）、**`FundingLedgerSnapshot`**（账本侧）、**`FundingReport`**（`Matched/Missing/Conflicts/LedgerOnly`）。`AuditFunding(venue, ledger)` 为纯函数式比较，拒绝跨账户、重复 ID、窗口外行、未知 instrument。
- **`RefreshReport` / `RowChange`**：`StageRefresh` 的输出，基线行与候选行按 `(source, timeframe, sid, time)` 对齐。`FlatPolicy{MinSymbols, MinFraction}` 必须显式给出（`MinSymbols>=2`，`0<MinFraction<=1`）。

### 工具包（精选）

- **BanIO**（`pkg/banio`）：`IBanConn` 接口；`BanConn`（单连接的读写、订阅标签、等待结果、ping、Stop/Join）；`ServerIO`（`RunForever`、`Broadcast`、`SetVal/GetVal`、`WrapConn`）；`ClientIO`（`NewClientIOWithState` 绑定 State 生命周期；`NewClientIOWithContext` 使用传入的 ctx；两者都不读进程级运行模式：`ClientIO.RunMode` 非 live 时 `RunForever` 拒绝运行，`BanConn.RunForever` 只服务 live）。
- 可重连的 `BanConn`（设置了 `DoConnect`）在任何读失败（含帧中途断开）后等待 3 秒重拨并继续读，不把订阅端的数据流判为结束（`banio.go:reconnectRead`）。
- **邮件**（`notify/mail`）：`Attachment`、`MailSender`（`SendMail`、`buildMessage`）；发件人由 `notify/channel` 的 `Session` 持有（`Deps.Mailer`），未配置 `mail` 时发送返回“未配置 SMTP”错误。
- **进度**（`pkg/cliui`）：`PrgBar`（终端进度）、`StagedPrg`（多阶段加权进度 + 触发回调）。
- **并发**（`pkg/colls`）：`ParallelRun[T](items, concurNum, handle)`，返回出错下标最小的错误，出错后不再启动新任务。
- **YAML**（`pkg/fsx`）：`MergeYamlStr(paths, skips...)`（文本规则合并）。
- **指标**（`pkg/stats`）：`CalcSteadyScore`/`CalcSteadyScoreWith`/`CalcSteadyParts`（稳健分 Steady，默认的策略质量分，定义见 [08](08_entry_opt_web_rpc.md)「Steady 稳健分」；可被外部代码直接调用）、`UlcerAccumulator`、`CalcMaxDrawDown`、`CalcExpectancy`、`SharpeRatio*/SortinoRatio*`（float 与 decimal 两套）、`KMeansVals`（只返回非空簇，`RowGIds` 已按保留簇重编号）。
- **周期**（`market/calendar`）：`BuildOHLCV`（子周期合成，支持额外列求和）、`RoundSecsTF`、`SecsToTfNum`。
- **会话窗口**（`market/calendar`）：`UTCSessionWindow{Name, StartMin, EndMin}`，预定义窗口是数据表（`NamedSession(name)`：UTC0、Asia、London、NewYork、USCash、CME、KillzoneAsia/London/NewYork/LondonExit），banbot 内没有按场所或时区名称的分支。

### 策略 SDK 边界（internal/strathooks、internal/sdkset、internal/fsroot）

策略代码编译进引擎进程，所以边界不靠“策略写不出这个名字”，而靠“策略拿不到这个值”。三件事构成这条边界：稳定 import 集合、引擎侧入口的能力令牌、路径限定；对策略作者意味着什么见 [04](04_strategy_runtime.md) 与 bandoc `strat_custom`。

- **稳定 import 集合**（`internal/sdkset`）：策略项目只能 import 标准库、`sdkset.Packages()` 中的 banbot 包（整包或收窄到列出的顶层名及所列类型的方法）、`ExternalModules()` 的整模块（版本由 go.mod 管，不进快照）、`ExternalSymbols()` 收窄的 banexg/`errs`/`log`/zap 名单，以及作者自己的包；`sdkset.Allowed(path)` 是这条规则的判定函数。banbot 包里属于“整包稳定、但个别名字只给引擎”的符号列在 `EngineOnly()`（现仅 `strat`：`Kernel`、`JobEngine`、策略注册表的修改器、`NewJob`/`NewDataHub` 等构造器与引擎自用的收集/检查函数），导出时该包以收窄模式呈现。`sdk_import_set.txt` 每行 `包 种类 名字`（外部包用完整 import path）是稳定面的导出名快照，改动稳定面的任何导出名会让所有策略项目失败，因此快照差异使 `TestSDKImportSetSurface` 失败，须有意重新生成并同步 bandoc `strat_api_migration`。`banbot tool sdk-imports [--json]` 输出同一份数据（`sdkset.Build()` 的版本化 `Export{schema_version, module, packages[{import_path, mode(package|symbols|module), names, symbols}]}`），宿主据此同步自己的 import 白名单；`TestSDKExportMatchesGuard` 保证它与守卫一致。
- **能力令牌**（`internal/strathooks`）：`strat` 把 job 的逐 bar 状态保持不导出，引擎侧经 `strat.Kernel(job, tok)` 取得 `JobEngine`；策略注册表的修改（`ReplaceStrategy`、`UnregisterStrategy`、`RegisterStrategyResolver`）用同一令牌。策略代码能调用这些函数（`strat` 在稳定集合里），但造不出有效令牌：包在 `internal/` 下，包外不能命名 `Mint` 或 `Token`；`Token` 有不导出字段，包外的复合字面量与 `struct{}{}` 都构造不出非零值；泛型推断可在包外得到零值，所以每个受限函数首行 `tok.Require()`，零值或伪造值 panic；稳定集合里没有任何导出符号返回 `Token`。引擎侧用法：`engine.Of(job).Eng()` 内联为常量 `Mint()`，没有额外分配。令牌不防 `reflect`/`unsafe`/`//go:linkname`，宿主须拒绝这些 import（bandoc `strat_custom#sdk_trust`）。
- **可达面守卫**（`sdk_reach_test.go`）：用 go/types 对稳定集合求策略代码能取得的值的传递闭包（根为导出函数的结果、导出变量、导出类型的方法；沿导出字段、方法集、容器元素、函数值结果与回调参数前进，进入本模块、banexg、banta 的类型），遇到禁止类型即为发现：交易所句柄与凭据（`banexg.Venue/Exchange/Account/Credential/Token`、`bex`、各适配器、HTTP/网络/websocket 客户端）、完整配置（`config` 除策略读取的策略类型外）、存储与数据库句柄（`orm/storage`、`qdbx`、`sqlitex`、pgx、QuestDB、`os.File/Root`）、执行写入者（`execution/store|hub|venue|account`、账本写入类型）、`rtenv`、`internal/shutdown|lifecycle`、`internal/strathooks`、`os/exec`、`plugin`、`syscall`。除类型禁止表外还有凭据规则：策略代码取得的值上，导出字段或方法结果若名字像凭据（按词匹配 token、secret、password/pwd、passphrase、credential、API key、private key、DSN、JWT、cookie、authorization 等）且承载文本或字节，或其类型名像凭据，即为发现 `<成员> -> credential`（计数器、开关等非文本成员不算）。`OnPostApi` 回调的调用方记录因此是不含令牌的 `strat.ApiCaller{User, Roles}`。`reachGated` 登记只有引擎能产生的受限类型（`strat.JobEngine`，只由要求令牌的 `Kernel` 返回，零值不持有 job），不再向内遍历。第二半 `TestSDKStableSurfaceDoesNotTouchDeniedPackages` 检查稳定符号的函数体是否调用禁止的包（无需返回句柄也能以进程权限行事）。发现要么修掉（换成窄接口，或符号离开稳定集合），要么写入 `sdk_reach_allowlist.txt` 并说明理由，条目失配即失败。
- **路径限定**（`internal/fsroot`）：配置里携带的文件路径（回放归档、运行产物）在打开前经 `Root` 限定，策略自己拼装的配置拿不到非零根，见上面的 `internal/fsroot` 条目；`runner.Run/RunMany` 对带路径而无根的配置报错。
- 边界不包含的部分：同进程里的策略仍可直接使用 `os`、`net`、`syscall`；宿主（bansite 等）必须在编译前按 `tool sdk-imports` 的白名单拒绝其他 import。

## 关键流程

### 1. 配置分层与 Spec 构造（只读路径，推荐）

`config.LoadSpec(args, showLog)`（`config/spec.go`）= `LoadRaw` + `Raw.Spec()`，按以下顺序执行：

1. 复制 `args`（`ExplicitFlags/Configs/Pairs/TimeFrames` 深拷贝，不改调用方的值）。
2. `ResolveDataDir(args.DataDir)`：显式值优先，其次环境变量 `BanDataDir`。`BanStratDir` 只从环境读取。
3. 组装源文件列表：未设 `NoDefault` 时依次加入 `$DATA/config.yml`、`$DATA/config.local.yml`（存在才加）；再追加 `args.Configs`，`$` 或 `@` 前缀相对 DataDir 解析；`ConfigData`（stdin/内联）作为 inline 层。
4. `readRaw`（`config/raw.go`）读取文件，拒绝 `.json`；`parseRawLayers` 逐层处理：
   - `configDocument`：要求单个 YAML 文档、根为 mapping、不能有重复键、根上没有因子引擎键；`config_version` 只能是整数 1/2 且被忽略。
   - `extractLLMSection`：单独抽出 `llm_models`（经 `SubstituteEnvValue`（`config/llm_models.go`））。模型的 `agent_share_trading_data` 与 `agent_share_strategy_source` 缺省为 `false`，需在助手实际使用的模型上显式开启，模型继承不传递这两项权限。
   - `expandLayerEnv`（`config/envexpand.go`）：YAML 解码成 `yaml.Node` 后按 `LoadOptions.Env`（`EnvPolicy`）对每个字符串值展开 `${VAR}`，规则与问题码见 §1.1。问题先记下，各层合并后只保留字段仍由该层提供的（`fatalEnvIssues`：被后面的层覆盖的占位符不要求变量），一并报出。
   - 用户级层（`LoadOptions.UserLevel`，`tool validate-config --user-level`）：除数据目录默认文件外，所有 `--config` 文件与 `--config-data` 为用户级，`userLevelSecrets`（`config/user_level.go`）把其中的字面凭据（键名含 secret/password/token/api_key 等、`accounts.*.prod|test` 下除 `uid` 外的值、带内嵌凭据的 URL）报为警告 `secret_in_user_config`（`Spec.LayerIssues()`；来自 `${VAR}` 的值、`*_env`/`*_file` 键不报）。
   - `normalizeConfigLayer`（`config/shallow.go`）：去掉 `config_version`，展开 `factor` 块为扁平键，处理 `execution.accounts` 别名，规范密码为文本。
   - `validateLayerSections`：data/execution/accounts/run_policy 的结构与允许键校验（`advanced.go` 的声明式表）。
   - `recordLayerOrigins` 记录每个字段的来源；`mergeConfigLayer` 合并（`noExtends` 键整块替换，`timerange` 与 `time_start/time_end` 互斥）。
5. `Raw.decode`：拆出 `accountExecutionKeys`，忽略 `x-` 前缀根键，用 `collectUnknownKeys` 按 tag 拒绝未知键（报出来源文件与最接近的已知键；带 inline map 的结构如策略的 `More` 保持开放），根键经 mapstructure 解码到 `Config`，`run_policy` 逐项经 `decodePolicy` 解码（显式 engine 的因子键进 `Factor`，无 engine 的策略把 `id/account/...` 留在 `More`）。
6. `applyLLMConfig`、`ResolveLLMModels`、`(*Config).validate`（账户执行覆盖的账户存在、engine 合法、ID 唯一、capital_weight 规则 `checkCapitalWeights`：按账户判定，合计不超过 1（有未设权重的策略时须小于 1）、时序策略不为 0、值在 0..1；有 factor 策略或显式 engine 的权重时多策略须全部设置；单个无 engine 策略的权重忽略——加载即按启动时的划分拒绝）。
7. `applyUnifiedArguments`：仅当存在 time_series 策略或显式时间范围时才解析时间范围（`ParseSpec` 这类无命令行的解析不要求也不解析时间范围）。
8. `applyCLIOrigins`：把显式 CLI 覆盖写入 effective 与 origins（`Kind="cli"`），未设来源的策略引擎记 `default`；最后 `validateSchema` 检查 tag 声明的枚举与范围。

产出的 `Spec` 由各调用方直接使用，没有再投影：

- 引擎差异看 `Policies[i].Engine`：时序路径读 `TimeSeriesPolicies()`，因子路径读 `PoliciesOf(EngineFactor)`；`Config.CheckTimeSeriesOnly()` 供仅时序工具（优化器）拒绝因子策略、`data/execution` 覆盖与 `capital_weight/account/id`。
- `spec.ForRuntime()`：补齐默认值并校验市场（见 §3），返回新的 `*Spec`。配置中的品种名此时保持原样，由 Runtime 启动时的 `Runtime.SyncMarkets` 经 `Spec.Resolve` 解析为规范代码（见 [04](04_strategy_runtime.md)）。
- `spec.WithExecutionMode(mode, source)`：返回带 CLI 来源的副本（因子回测的 mode 选择）。

只读已存配置快照的读取路径（Web 报告/对比/元数据、任务收集、研究草稿与基准）使用 `config.ParseStored`/`LoadStored`/`Raw.SpecLenient`：已删除/未知键（`sanitizeStoredLayer`、`collectUnknownKeys`）、高级区块与枚举/范围错误降为 `Spec.Warnings()`，不报错；严格路径（`LoadSpec`/`ParseSpec`，含重跑与提交）一次报出全部未知键。

### 1.1 `${VAR}` 展开与 `EnvPolicy`（`config/envexpand.go`、`config/envscrub.go`）

**展开规则**：只展开配置各层的字符串**值**（映射键、注释、结构不展开）：`${VAR}` 取变量值，`${VAR:-默认}` 在变量未设置或为空时取默认值；`$${` 是字面 `${`；裸 `$` 与 `$VAR` 不展开。未加引号的标量展开后按文本重新定型（`port: ${PORT}` 得整数），引号标量保持字符串。变量未设置或为空且无默认值是 `env_var_missing`，引用语法不合法是 `env_var_invalid`；它们是类型化 `config.Issue`，字段为值的路径，消息只含变量名、不含值，`env_var_invalid` 不回显引用文本。展开自 `${VAR}` 的叶子在 `FieldOrigin.Env` 记 `true`（来源标记）。

**策略 `EnvPolicy`**（`LoadOptions.Env`；`ParseRaw/ParseSpec/ParseSpecFiles/ParseStored/UpgradeConfig` 的必填末参）决定引用能读什么：

| 策略 | 行为 |
| --- | --- |
| 零值 / `EnvDisabled()` | 禁用：每个引用是 `env_expand_disabled`（字段仍由该层提供时致命；`$${` 转义照常） |
| `EnvExpandAll()` | 读整个进程环境 |
| `EnvAllow(names...)` / `EnvLookup(fn)` | 只读调用方给的名字或查找函数，其余按未设置 |
| `.TolerateMissing()` | 修饰任一展开策略：未设置的 `${VAR}`（`env_var_missing`）降为 `Spec.Warnings()` 警告、字段为空；无效引用等其他问题仍是错误。仅 Web 工作台使用，使其无交易所密钥也能打开 |
| `EnvKeepLiteral()` | 把引用当普通文本原样保留（无问题、不读变量、`$${` 也不反转义），供只存储与回显配置、不运行它的宿主：解析出的 `Spec` 带 `envLiteral`（`Spec.EnvLiteral()`），`ForRuntime()` 以 `env_literal_not_runnable` 拒绝（所有运行入口都经它），写出 YAML（`EffectiveYAML`/`MarshalYAML`）不转义 `${`，占位符所在字段在 `FieldOrigin.Env` 标记为环境引用（不算 `secret_in_user_config` 的字面凭据） |

**谁用哪个策略**：命令行 `cmdkit.Common` 默认 `EnvExpandAll()`，`--no-env-expand` 改禁用（每个读配置的命令都有，由 `cmdkit.EnvFlag` 统一提供，策略经 `config.EnvForCommand`）；Web 服务自己的 `--config` 用 `EnvExpandAll().TolerateMissing()`（缺失的变量只警告，不让整个工作台降级为设置模式），请求提交的配置（`entry.Process.RequestEnv` → `dev.DevDeps.RequestEnv` → `web/dev/common.Core`：内联编辑器配置、草稿、优化请求、预检）默认禁用，`web --env-expand` 才放开；已存快照读取（`ParseStored`）用零值，把同样的问题降为 `Spec.Warnings()` 警告（文本前缀为文档名）并展开为空串；`tool config-upgrade` 不展开（按 YAML 节点改写，输出保留 `${VAR}` 原文），其有效性检查把每个 `${NAME}` 改写为 `${NAME:-x}` 后按 `env` 策略读变量，读不到取占位，不当作配置问题；检视服务文件与 `llm_models` 段经 `SubstituteEnvVars(text, policy)`/`SubstituteEnvValue`（`cli/tool/inspect.go` 传 `EnvExpandAll()`），未设置的变量展开为默认值或空串而不报错。

**回写与遮蔽**：`EffectiveYAML`/`Spec.MarshalYAML` 写出前对字符串值做 `EscapeEnvText`（`${`→`$${`），产物在别的进程重新加载时不会二次展开（托管部署 `marshalConfig` 同）。展开出的值进入 `envScrub`（值与叶子路径）：`parseRawLayers` 的错误、`Raw.Spec` 的错误/警告、`Config.NormalizeRuntime/NormalizeMarkets/NormalizeRunPolicies/CheckTimeSeriesOnly` 的错误与 `Spec.SecretValues()` 都据此把值换成 `***`（与该值字段相关〔本字段及父子〕的消息遮蔽任意长度，其余只遮蔽 4 字符及以上）。守卫：`config/envscrub_test.go` 的 `TestEnvValueNeverEchoedByMessages` 对枚举/类型/范围/时间/市场/策略/凭据各形态的失败配置断言密值不出现在任何 Issue、错误、警告与 JSON；`config/envexpand_test.go`、`config/env_keep_test.go` 覆盖展开与保留字面量策略。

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

`(*Config).NormalizeMarkets()`（`NormalizeRuntime` 调用）只查询 banexg 注册表（`bex`）与内置规则 profile（`profile.NewResolver().Profiles()`），不创建场所、不访问网络。规则：

- `markets` 必填；标签须匹配 `^[a-z][a-z0-9_]*$`；`venue` 与 `data`/`broker` 互斥，行情场所必填。
- 行情场所须已注册且具备 `banexg.OHLCVFetcher`；下单场所须已注册且具备 `banexg.OrderTrader`。
- `profile` 省略时取标签，前提是标签为内置 profile（`bond`、`cn_future`、`cn_stock`、`crypto`、`forex`、`hk_stock`、`us_future`、`us_stock`）；否则必填且须是内置 profile。
- `type` 取 `MarketTypes`（spot/margin/linear/inverse/option），`asset` 取 `MarketAssets`，`kind` 取 `MarketKinds`（spot/perp/future/option）；`quote`/`settle` 转大写；四个过滤字段去重。
- `adjust` 取 `MarketAdjusts`（none/pre/post），去空白转小写；省略为 pre。它是该市场 K 线读取时的复权方式（见 04_strategy_runtime“复权变化与预热重放”），库中始终存原始价。
- `venues` 的键须是已注册场所。
- `base_currency` 省略时（`normalizeCurrencies`），仅当每个声明了 `quote` 的市场都只写一个 `quote`、这些 `quote` 是同一种货币且没有 `type: inverse` 的市场才取该值；多个 `quote` 或币本位市场报 `config.CodeBaseCurrencyAmbiguous`（`base_currency_ambiguous`），其余无法推导报 `CodeBaseCurrencyRequired`（`base_currency_required`），不静默取首个 `quote`。币本位持仓以结算币记账（`wallet_amounts` 写结算币），`base_currency` 决定报表与单笔金额的币种，结算币到它的换算走汇率口径（`02_data_storage.md` §14）。
- 账户（`normalizeAccountVenues`）：写了 `venue` 的账户，其值须是某个市场的下单场所；写了 `market_type` 须是已知市场类型（`market_type_unknown`）且该场所有此类型的市场（`account_market_type_invalid`）；未写 `venue` 时，只有一个下单场所则绑定它，或只写 `market_type` 而只有一个场所有该类型的市场也绑定它；有多个下单场所且账户带凭据则报错；无凭据且未写 `venue` 的账户保持未绑定（纸面账户，回测里交易所有市场；`dry_run`/实盘由 `BindAccount` 在启动与 `validate-config --for live` 时解析，多场所的纸面账户须写 `venue`）。同一场所多个市场类型、同类型因 `options` 分成多个会话等不可由加载时判断的情形，由 `BindAccount` 在 `trade` 与 `validate-config --for live` 报告。已绑定场所的账户，其非空的 `prod`/`test` 须满足 `CheckCredentials`：场所描述 `Creds` 列出的必填字段齐全（`A|B` 表示其一即可），否则报 `accounts.<name>.prod: venue <id> requires credential <yaml 键>`；空块或省略合法；描述未列出的字段（可选字段）不检查；`extra` 中不得出现凭据字段名。
- `roll` 经 `RollConfig.Normalize` 校验（`rule` 取 lead/calendar/venue，`rank`/`lead_days`/`expiry_days` 不得为负）；`markets.<label>.universe` 与 `run_policy[].universe` 经 `UniverseConfig.Normalize` 校验（未知键、多个 producer、`top_by` 取 amount/quote/volume、`back_period` 格式、负数、`min_value`/`back_period` 缺 `top_by`、`future.mode` 取 main/chain）。
- `run_policy[].markets` 须引用已配置的标签，去重保序；空表示全部市场（`PolicyMarkets`）。

解析层 `normalizeMarketLayer`（`config/shallow.go`）先于解码执行：出现 `exchange`、`market_type`、`contract_type`、`extra_markets`、`stake_currency` 任一根键即报错并给出替代写法；账户下把凭据嵌套在场所名下（`accounts.<name>.<venue>.{prod,test}`）同样报错；`markets.<label>` 下的未知键报错；`accounts.<name>.prod|test` 须是映射，其下的未知键报错（`... is not a credential key`，`extra` 内的键不限），整数写法的凭据标量（如 `uid`）转为字符串。

辅助：`SingleMarket(label, venue, type)`（代码中构造单市场配置）、`MarketLabels()`（标签字典序，即市场的稳定处理顺序）、`TradeVenues()`、`QuoteCurrencies()`（基准货币在前，随后各市场 `quote`）、`VenueOptions(id, market)`（`venues.<id>` 叠加市场 `options`）。

配置不改写品种名：`pairs`、`run_policy[].pairs`、`pair_params` 的键在 Runtime 启动时由 `catalog.Catalog.ResolveConfigSymbols` 经场所品种表与证券主表解析（见 [02](02_data_storage.md)「市场绑定与启动同步」）。

### 3. Runtime 运行配置归一化

`(*Config).NormalizeRuntime()`（`config/runtime_config.go`）为 Runtime 路径补默认值并校验：默认值由字段 tag 的 `default=` 声明（`env=dry_run`、`limit_vol_secs=10`、`concur_num=2`、`close_on_stuck=20`、`order_bar_max=500`、`fatal_stop_hours=8`、`open_vol_rate=1`、`min_open_rate=0.5`、`bt_net_cost=15`、`ntp_lang_code=none`、`show_lang_code=zh-CN`、`spider_addr=127.0.0.1:6789`），`init` 的 `pairmgr/strat_perf` 在为空时分配；随后 `validateSchema`（`enum/min/max/required`）、`NormalizeMarkets`、保证金模式与 `NormalizeRunPolicies`（仅 time_series 策略）。品种名保持配置中的写法。`Spec.ForRuntime` 在拷贝上调用它并把应用的默认值记为 `default` 来源。

### 4. 原子写回

所有对配置文件的编辑应使用 `config.WriteConfigAtomic(path, expected, candidate)`（`config/migration.go`）：

- 同一路径加进程内锁 + 平台文件锁（`migration_unix.go` flock）。
- `expected` 必须是编辑器读取时的字节，不匹配则拒绝（防止覆盖并发修改）。
- 写入同目录临时文件 → 校验内容 → 再次校验源文件未变 → `os.Rename` → 目录 fsync；权限沿用原文件。

调用方：`web/workspace/setup/yaml.go`（配置编辑）、`web/workspace/editor/text.go`、`web/workspace/task/sched/submit.go` 与 `web/workspace/artifact/batch.go`（回测配置落盘）、`config/local_config.go`、`entry/engine_factor_backtest.go`、`entry/factor_resolved.go`。

### 5. 时间语义

- 每个 Runtime 应持有一个 `btime.ClockState`（回测推进模拟时间，实盘读取 NTP 时间）。
- 没有进程级模拟时钟：`btime.UTCStamp()/UTCTime()` 读真实时间（BanIO、通知发送、orm 无选项辅助函数使用），Runtime 路径一律用 `deps.Clock`。
- `btime` 在把 Go 的 `time.Local` 设为 UTC 前保留主机时区。运行时展示使用 `Spec.Location()`，优先级为 `--tz`、顶层 `display_timezone`、主机时区。值使用 IANA 名称，`Local` 显式跟随主机，`UTC` 固定为 UTC。没有配置快照的进程级入口使用 `btime.DisplayLocation()`。CLI 将解析出的展示时区设为 Banexg 与 Banta 诊断日志的进程默认值。运行时 logger 使用自己的配置快照，日志前缀与结构化时间字段包含 UTC 偏移。
- K 线区间、内部时钟和运行时默认 cron 使用 UTC。无偏移的 YAML 时间按 UTC 解析。接收运行区间的 CLI 参数按展示时区解释无偏移输入，并转换为 Unix 毫秒。Unix 秒、Unix 毫秒与含偏移的 RFC3339 表示绝对时刻。区间支持紧凑日期的 `YYYYMMDD-YYYYMMDD` 写法，含连字符的时间可用 `..` 分隔。夏令时跳过或重复的本地时刻会被拒绝。有效配置导出将 CLI 区间边界固化为 UTC。

### 横切约定：错误、context、时间、日志

由 `internal/archtest/xc7_test.go`（AST 扫描非测试 Go 文件）守卫；存量违规登记在 `internal/archtest/xc7_<规则>_allowlist.txt`（`文件 次数  # 理由`），次数只能下降，清理后用 `UPDATE_XC7_ALLOWLIST=1 go test ./internal/archtest/ -run TestXC7` 重新生成。

- **错误**：`fmt.Errorf` 带 error 操作数时必须用 `%w`（规则 `errorf`），保证 `errors.Is/As` 可用。包内函数返回 `error`，只在 API/协议边界转换为带码的 `*errs.Error`；`*errs.Error` 不得直接赋给 `error`（`./scripts` 的 typed-nil 守卫）。
- **context**：ctx 只承载取消树、deadline 与 I/O；实例状态经构造参数、具体 receiver、窄接口或闭包绑定，不用 `context.WithValue` 做服务定位（ORM series 表的重入锁标记同样由调用方显式传递边界）。`context.Background()/TODO()` 只允许出现在组合根（`main.go`、`cli/`、`entry/`、`cmd/`、`scripts/`、测试支撑包），下层接收并传递调用方 ctx（规则 `ctxbg`）。不再写 `if ctx == nil { ctx = context.Background() }`，nil ctx 是调用方错误。运行时内的代码取 `Env.Context()`（`rtenv`，未绑定运行时状态时的唯一兜底）；必须在取消后继续的收尾写入用 `context.WithoutCancel(ctx)`；自带生命周期的组件（连接、会话、服务器）在自己的构造/Start 处派生根 ctx 并在 allowlist 说明。
- **时间**：业务/策略时间只经 `btime.ClockState`（`deps.Clock`），数据源用 `envNowMS(runtime clock)`；`time.Now()` 仅用于墙钟场景（超时、截止、看门狗、审计与日志时间戳、限流、实盘账户 hub/venue），并在 `xc7_timenow_allowlist.txt` 逐文件写明理由（规则 `timenow`）。守卫结构化放行纯耗时/截止算术的读取（`time.Since`/`Sub`/`Before`/`After` 比较、`Set*Deadline`/`WithDeadline`/`WriteControl` 的截止参数，或仅被这些用途消费的局部变量），其余需登记；`context.WithoutCancel(parent)` 与 `Background/TODO` 同样登记（需要在父 ctx 取消后完成的有界收尾：关停、最终落库、回滚清理），每处写明为何必须脱离取消；无 ctx 的便捷包装一律删除，调用方传自己的 ctx（`notify.Send(ctx, …)`、`research.Run` 各方法、`BackTest.RunContext`、`PairPicker(ctx, r)`）。
- **函数复杂度**：新增或改动的函数保持圈复杂度 ≤ 40（`complexity_test.go`）。超限函数按「校验 → 纯计划（返回值，可表驱动测试）→ 执行/提交」或具名阶段拆分，阶段之间用小结构体或返回值传递状态，而不是闭包共享可变变量；存量超限函数登记在 `complexity_allowlist.txt`，其中 `orm/ strat/ factor/ biz/ execution/account|store exg/` 属于正在重构的树，待其包拆分完成后再拆。
- **日志**：唯一发射入口是 `github.com/banbox/banexg/log`（底层 zap）；`go.uber.org/zap` 只用于字段构造器与注入的 `*zap.Logger`，禁止 `zap.L()/zap.S()` 与标准库 `log`（规则 `logfacade`）。字段名统一：`error`（`zap.Error` 同键）、`account`、`strategy`、`symbol`、`sid`、`tf`、`pair`；不用 `err/acc/strat/sym/timeframe`。

### 6. 价格与爬虫进度

- Runtime 持有 `marketstate.MarketState`，调用方经 `deps.Market.Prices` / `deps.Market.PairCopied` 直接调用 `PriceState`、`PairCopiedState` 方法（带时间戳参数，便于测试）；没有包级价格表或进度表。
- 实盘价格：`(*PriceState).RefreshLatestPriceAt(nowMS, exchange, catalog, ins)` 用传入的交易所调 `FetchTickers`（绕过适配器的行情磁盘缓存；ticker 符号经 `Catalog.ResolveExchange` 映射为品种），每个 `PriceState` 3 秒节流；刷新后该品种仍无 `PriceExpireMS` 内的有效价格则返回错误。

### 7. 停止与清理

- `(*State).Stop()`：幂等。取消私有 ctx → 置 `botRunning=false` → 调用 `SetStopAll` 注册的回调 → `internal/shutdown.Stack.Run`：按注册**逆序**执行 `OnExit/OnExitCtx` 钩子，钩子 panic/报错被记录并合并为一个 error（记日志），不跳过后续钩子，只执行一次。`OnExit` 在 Stop 之后注册会立即执行。
- `(*State).Close()`：等价于 `Stop()`，不清空 map。
- 唯一的关停机制是 `internal/shutdown.Stack`（LIFO、带 ctx、错误合并、幂等、panic 隔离、Run 之后注册立即执行；第二阶段 join 钩子：`TryAddJoin/AddJoin` 注册、`Join(ctx, drained)` 在 `Run` 之后按 LIFO 执行等待 goroutine 的钩子，期间新注册的钩子并入同一轮排空，`drained`（调度器停止信号）关闭且队列为空才结束，ctx 到期则不再等待 `drained`，错误合并、只执行一次，结束后注册的钩子由调用方决定何时执行；`core.State.TryOnExitWait/JoinExit` 暴露该阶段），由 `core.State` 持有；`Runtime.OnClose`、各组件的停止钩子与进程退出共用它（进程退出走 `entry.Root.StopAndWaitProcesses` → `ProcessSet` → `Runtime.Close`）。没有进程级的退出回调/`StopAll` 全局；`internal/lifecycle` 只是进程转换日志（journal），不是钩子注册表。`sysx.StartCpuProfileScoped` 返回清理函数，由调用方注册到 `OnExit`。

### 7.1 后台 goroutine 启动策略（`internal/goroutine`）

- 非测试代码的 goroutine 一律经 `goroutine.Go(ctx, name, fn)`（受所属运行管辖）或 `goroutine.Detached(name, fn)`（尽力而为/无属主：通知、web 辅助、CLI 小工具）启动；裸 `go` 仅限 `xc7_goroutine_allowlist.txt` 中写明原因的存量（只许减少），由 `TestGoroutineLauncher` 守卫。
- 启动器 recover panic，用 `banexg/log` 记录 goroutine 名称、panic 值与堆栈，再交给 ctx 上绑定的 `Sink`（`WithSink`/`SinkOf`）；没有 Sink 时只记日志，不吞没也不杀进程。稳态只有 goroutine 自带的一次闭包分配（基准 `BenchmarkGo` 1 alloc/op，裸 `go func` 同为 1），不用于逐 bar 派生。
- `core.NewState` 把 `State.Fail` 绑成其 ctx 的 Sink：panic 记为 `State.Fault()`（首个错误胜出）并取消运行时 ctx。实盘/模拟盘由持有该 ctx 的机器人循环（`entry.hubRobotRuntimeError`）走既有有序停止并返回该错误，状态落盘后进程非零退出（先持久化再发送，重启安全）；回测的 `BackTest.RunContext` 在循环后与收尾前检查 `Fault`，以 `ErrRunTime` 返回。`entry.runLive` 另在 run 级 ctx 上绑定 Sink（`bindRunFault`），覆盖不属于任何 Runtime 的 goroutine（行情、Hub、spider），取消 run 并把 panic 并入结果。
- 汇合型 fork-join 工作者用 `goroutine.Capture(name, &err)` 把 panic 变成汇合方返回的错误（`colls.ParallelRun`、`factor/runner.RunMany`、`lab/afml.DispatchReduce`、`entry.LiveEnv.start`）；逐 bar 账户扇出（`biz/trader.fanOut.recoverFail`）同理，保持裸 `go` 以免每 bar 多一次闭包分配。
- 回调租约里恢复策略 panic 的 recover（策略/脚本回调、通知逐条保护）语义不同，保留。

### 8. 审计（只读）

`cli/tool/audit.go` 注册 `banbot tool data-audit` 子命令，调用：

- `audit.StageRefresh(baseline, candidate)`：以 `fstore.VersionStore` 归档形式输出 staged 结果，只写候选记录，不删除基线独有行，不覆盖已存在的 stage 文件。
- `audit.DetectFlatMarket(rows, policy)`：统计同一 `(source, timeframe, time)` 下 OHLC 全相同且成交量为 0 的标的比例。
- `audit.AuditFunding(venue, ledger)`：比较交易所资金费与账本结算事件，输出差异报告。

## 子进程环境（`pkg/childenv`）

banbot 为运行或编译策略代码而启动的进程不继承父进程环境（`os.Environ()`）。

- **运行策略代码**（工作台回测/优化子进程、`tool list_strats`、`mcp doctor` 启动的策略二进制、`script/sandbox.Run` 未给 `cmd.Env` 时）：`Strategy(refs...)` = 基础名单（`PATH`、`TMPDIR`、`TZ`、语言、证书、`GOMAXPROCS`/`GOMEMLIMIT`）、路径与开关类控制变量（`BanDataDir`、`BanStratDir`、`BanScriptDir`、`BanScriptManaged`、`BANBOT_ERROR_FORMAT`、`BANBOT_VERIFY_VALUE`、`BANBOT_PLAN_HISTORY_KEEP`）、代理变量（URL 里的口令随之进入）、配置文件以 `${NAME}` 引用的名字（`ConfigRefs`：数据目录的 `*.yml`/`*.yaml` 与 `-config` 指向的文件）、`BanChildEnvPass`（逗号分隔的名字，运营者追加）。`Isolate` 把 `HOME` 换成每次新建、结束即删的空目录。
- **编译**（工作台构建与打包）：`Build(dir)` = 基础名单、代理与 `go env` 读出的 Go 设置和缓存目录；`HOME` 为 `<用户缓存目录>/banbot-build/home`，`GOENV=off`、`GOAUTH=off`、git 全局配置指向空设备（经 netrc 或 git 配置认证的私有模块需改用带凭据的 `GOPROXY`）。
- 模拟盘部署与因子研究子进程只拿各自固定的几个变量。

守卫 `internal/archtest/childenv_test.go:TestProcessLaunchesUseChildenv`：新增进程启动须经 `pkg/childenv` 或带理由列入豁免。

这不是文件系统沙箱：子进程与父进程同一系统用户，仍可按绝对路径读取该用户能读的文件。

## 进程与运行时

运行状态只有一条显式路径：组合根创建 `runtime.Process`，Process 创建 `runtime.Runtime`，Runtime 持有一个构造后只读的 `*rtenv.Env`，并直接构造各包的依赖（`BizDeps()` 给 `*biz.RuntimeDeps`，`DataDeps()` 给 `*data.RuntimeDeps`，品种筛选用 `goods.FilterContext`）。每个依赖结构内嵌同一个 `*Env` 并以指针传递，包与包之间没有 Deps 投影或值拷贝。不提供通用 typed Context key，也没有 goroutine-local 或全局“当前 Runtime”查找：`context.Context` 只传递取消、deadline 与 I/O 生命周期，回调需要的实例状态经构造参数、具体 receiver 或闭包绑定；Runtime 之间的隔离来自各自持有的 typed state，没有进程级 gate。

### 所有权树

```
cli.App ── entry.Root ──┬─ core.KillSwitch          （经 Process 注入每个 Runtime 的 Env.Kill）
                        ├─ script.SharedSet         （Root.Scripts()：同目录共享脚本宿主）
                        └─ runtime.ProcessSet       （信号处理 Root.StopAndWaitProcesses 停止并汇合全部 Process）
                              └─ runtime.Process ── runtime.Runtime（可多个）
```

- **`cli.App`**（`cli/`）拥有一个 `entry.Root` 与命令注册表；`ExecuteContext` 把 Root 放进 cobra 上下文（`entry.WithRoot/RootFrom`），命令经 `cmdkit` 取出。嵌入调用或测试没有 Root 时，entry 为该次运行自建私有 Root；多个 Root 互不影响。
- **`entry.Root`**（`entry/root.go`）：`KillSwitch()`、`Scripts()`、`NewProcess()`（经 `WithKillSwitch/WithProcessSet` 把开关与进程登记交给 Process）、`StopProcesses/StopAndWaitProcesses()`、`OwnProcessDisplay()`。热路径（逐 bar/逐笔成交）不经过 Root。
- **`runtime.Process`**（`runtime/runtime.go`）：Runtime ID 计数、脚本/过滤宿主接线、共享账户服务（账户 owner registry、`SharedAccount`、围栏发送者）、调度器占用登记（外部 scheduler 仅在所有绑定都声明 borrowed 时可共享）、按存储身份共享的 `*catalog.SIDAllocator` 与按 URL 复用的 `*catalog.SymbolSIDRegistry`。同一 Process 的 Runtime 共享 SIDAllocator，避免某个 `Catalog.Reset` 后复用已分配 SID；allocator 只保存最大 SID、逻辑 identity（`scope`+`symbol`）到 SID 的 reservation 与分配串行区，不持有品种元数据、订阅、数据库连接或配置。QuestDB 配置 `database.sid_registry_url` 时，独立 PostgreSQL registry（`instrument_sid_registry`，主键 `(scope, symbol)`）是跨进程权威；未配置时只保证同机 single-writer。Timescale 的 `instrument.sid` 取自 `instrument_sid_seq`。
- **`runtime.Runtime`**：

| 字段 | 职责 |
| --- | --- |
| `Env`（内嵌 `*rtenv.Env`） | `Core`（`core.State`）、`Clock`（`btime.ClockState`）、`Config`（`config.Spec`，Runtime 自有拷贝，只有 `SyncMarkets` 经 `Spec.Resolve` 就地安装解析后的品种名）、`Symbols`（`catalog.Catalog`）、`Storage`、`Markets`、`Kill` |
| `Market` | `marketstate.MarketState` |
| `Batch` / `Strategies` | `engine.BatchState` / `engine.State`（`strat/engine`） |
| `Orders` / `Trading` | `ormo.OrderState` / `biz.TradingState` |
| `Accounts` | `rtenv.AccountBook`：不可变账户配置 + 按百分比开单的实时金额（自带锁；Trader、钱包、策略共享同一个 book） |
| `exec`（`Exec`） | 执行组合，构造后不变，三选一：`localExec`（本进程账本：回测、dry_run、围栏 SDK 本地账户）、`sharedExec`（借用 Process 拥有的 `SharedAccount`）、`hubExec`（经 Hub 端口下单）；`BizDeps()` 取其 `binding()`（`biz.ExecBinding`） |
| `life` | 停止/关闭状态机：停止所有权、调度器停止记录、回调租约计数、join 相位 |
| `Cron` / `Notifications` / `FactorState` | 实例 scheduler（`sched.Scheduler`）；`channel.Session`（通知通道，biz 经 `notify.Notifier` 等窄接口使用，不导入 `notify/channel`）；可选因子组件 |

领域类型由原包定义，`runtime` 负责构造、组合与关闭。`Storage` 与 `Markets`（及其共享的场所会话）是显式依赖，由创建它们的入口关闭；Runtime 关闭不会误关另一个 Runtime 共享的连接。relay/Fork 派生的 Runtime 经 `Env.With` 取得私有 Core、Clock、Config，借用父任务的目录、存储与市场。

### 关闭顺序

- `Runtime.Stop()`：非阻塞、可重入；依次 `exec.stop()`、停调度器、`Core.Stop()`（取消 ctx → `botRunning=false` → `SetStopAll` 回调 → 按注册逆序运行 `OnClose/OnExit` 钩子，见 §7）。
- `Runtime.Close()`：首个调用者是关闭所有者，执行 `Stop`、等待 `OnCloseWait` 钩子（`Core.JoinExit(drained)`，`drained` 为调度器停止信号）、等待回调租约清零，再清空 `Market`、`Symbols`（共享目录除外）、`Batch`、`Strategies`、`Orders`、`Trading`，最后 `Core.Close()`；从回调内或 Stop 钩子里重入 `Close` 只记录请求并返回，由 `Join()`/`Shutdown()`（= Close + Join）等待。
- `Process.Close()`：先 `Stop` 账户 owner，逐个 `Runtime.Close` 再逐个 `Join`，随后关闭共享账户与 SID registry，最后从 `ProcessSet` 注销；构造中的 `NewRuntime` 会先完成再被登记或关闭。`Process.Stop()` 只发布取消，不等待。
- 实盘：`LiveShell` 经 `Runtime.OnClose/OnCloseWait` 注册停止钩子（先禁止新的延迟 batch 回调并关闭 `LiveProvider`，provider 先关 handler 接纳、再停 `banio` 的 socket、最后等待已接纳的 handler）；`t.Run()` 返回后才执行 deferred `rt.Close()`，正常路径因此先 join provider、socket 与 trader 回调再重置状态。`Runtime.Close` 本身不拥有所有 live goroutine，嵌入调用需自行保证等价顺序。

### 后台 goroutine 与退出码

启动器契约见 §7.1。要点：非测试代码一律 `goroutine.Go(ctx, name, fn)`（有属主）或 `goroutine.Detached(name, fn)`（无属主，只记日志）；汇合型 fork-join 工作者 `defer goroutine.Capture(name, &err)` 把 panic 变成汇合方的错误；裸 `go` 仅限 `xc7_goroutine_allowlist.txt`（`TestGoroutineLauncher`，只许减少，豁免 `internal/goroutine|testenv|testutil|archtest`）。panic 经 ctx 上的 `goroutine.Sink` 汇报：`core.NewState` 把 `State.Fail` 绑成 Sink（记 `Fault()`、取消运行时 ctx），`entry.bindRunFault` 在 run 级 ctx 上再绑一个以覆盖不属于任何 Runtime 的 goroutine。

- **实盘/模拟盘**：机器人循环（`entry.hubRobotRuntimeError`）读到 `Fault()` 后走既有有序停止，错误并入结果，命令以非零退出码结束（`cli.App.RunCmd` 在返回错误时 `os.Exit(code)`，缺省 1），状态落盘后才退出。
- **回测**：`BackTest.RunContext` 在循环后与收尾前检查 `Fault()`，以 `errs.New(core.ErrRunTime, fault)` 返回，不输出 panic 之后计算出的结果。
- 命令层 panic（含 `config.BadParamError`）由 `RunCmd` 的 recover 转为退出码 1（`--error-format json` 或 `--progress-format json` 时写结构化致命行），退出前均 `StopAndWaitProcesses`。

### 时钟与 ctx 规则

- 每个 Runtime 一个 `btime.ClockState`（回测原子模拟时间，实盘 NTP 校正时间）；`btime.UTCStamp/UTCTime` 读真实时间，不依赖运行模式。业务/策略时间只经 `deps.Clock`（数据源用 runtime clock 的 `nowMS`）。
- ctx 由所有者创建、向下传递：根 ctx 只在组合根（`main.go`、`cli/`、`entry/`、`cmd/`、`scripts/`、测试支撑包）创建；Runtime 内取 `Env.Context()`；自带生命周期的组件（连接、会话、服务器）在自己的构造/Start 处派生根并在 allowlist 说明原因；必须在取消后完成的收尾用 `context.WithoutCancel`（关停钩子的 ctx 即 `State.ExitContext()`，保留值、脱离取消）。
- 机械守卫是 `internal/archtest/xc7_test.go` 的 `TestXC7`（规则 `errorf`、`ctxbg`、`timenow`、`logfacade`，allowlist 见 §「横切约定」），无 ctx 的便捷包装一律删除。

### 测试隔离（testguard）

- 每个含测试的目录都要 `import _ "github.com/banbox/banbot/testguard"`（`testguard/hermetic_test.go:TestEveryTestDirIsHermetic` 强制）。测试进程启动时移除提供方凭据、代理与 `SSH_AUTH_SOCK`，丢弃 `BanStratDir`，把 `BanDataDir` 设为该测试进程专用的新建空临时目录（进程结束后删除），不读取继承值（测试二进制重新执行自身时靠标记 `testguard.DoneEnv` 跳过二次清理；子进程只拿白名单环境的测试须自行传入该标记，如 `web/workspace/deploy/deploy_process_test.go:deployTestChild`）；对非回环地址的域名解析或默认 transport 拨号直接结束进程。
- `BAN_TEST_LIVE=1` 整体关闭；`BAN_TEST_ALLOW_HOSTS=binance.com,binance.vision` 保留清理但放行这些域名（公共行情类测试，仍受各自开关控制）。需要实网的测试用 `testutil.RequireLive`（内部是 `testguard.LiveAllowed`：`BAN_TEST_LIVE=1`，或放行名单覆盖它要连的全部域名），未放行时跳过而不是被守卫结束进程。自带 transport 直连公网 IP 的情况进程内看不到，需用只放行回环的沙箱运行。

### internal/archtest 守卫一览

`go test ./internal/archtest/` 是本节全部守卫的入口（CI 的架构护栏步骤同时跑 `./scripts/`）。每个测试函数都在下表，新增测试须同时登记到这里。

**分层与依赖**

| 测试 | 守卫内容 |
| --- | --- |
| `TestLayerRules`（`layers_test.go`） | 用 `go list` 读取包导入图，按 `layerOf` 层级表断言只能向下或同层依赖：L0 基础 < L1 市场事实 < L2 数据底座 < L3 数据/执行 < L4 因子 < L5 交易业务 < L6 runtime < L7 入口/web，L8 为 `lab` 与 `internal/testenv`；`sidewaysForbidden` 禁止指定的同层边（如 `entry`→`cli`、`biz`→`notify/channel`、`strat`→`strat/engine`）；`bizDirection` 约束 `biz/*` 内部的单向顺序（`dashboard < account < biz < control/dataio < rolls < orders < trader`）。`allowedViolations` 当前为空，新增违规失败，日后登记的项一旦消失也失败。基础层归属：`biz/audit` 在 L5，`marketstate`/`rtenv` 在 L2，`market/rule` 与 `market/rule/profile` 是无 banbot 依赖的纯包（L0，`config` 直接用 `profile.Profiles/ValidatePatches` 校验 `markets`），周期辅助在 `market/calendar`（L1） |
| `TestDataSubpackageDependencies`、`TestLabIsolated`、`TestExecutionDoesNotDependOnORM`、`TestExecutionLayering`、`TestFactorLayering`、`TestExgLayering` | `data` 子包方向（source/spider 不 import replay/live，replay 与 live 互不 import）；`lab` 不被 `lab` 之外的包 import；实盘 `execution/**`（除 `sim`、`dnum`）不传递依赖 `orm`；`execution`/`factor`/`exg` 内部的单向顺序表（`executionMayImport`、`factorMayImport`、`exgMayImport`，未登记的新包失败） |
| `TestPurePackagesImportStdlibOnly` | `market/calendar`、`market/rule`、`market/pricing` 只 import 标准库（与表内放行项） |
| `TestBizDoesNotImportExecutionInternals`、`TestExecutionInternalsOnlyImportedByRootsAndDomain` | `biz/**` 不 import `execution/store`、Hub 与场所适配器；具体的 `store/hub/venue` 只有组合根与 `execution/**` 可 import（测试文件同样受限，夹具经 `execution/testkit`） |
| `TestPkgImportGuard`（`pkg_imports_test.go`） | `pkg/` 只 import 标准库、`pkg/*`、`pkgBaseAllowed`（`btime`、`core`、`internal/goroutine`、`internal/registry`、`internal/testutil`）与 `pkgThirdParty` 批准表内的模块（生产与测试文件都算）；两张表只许减少，已无 importer 的条目视为过期 |
| `TestOrmPackageDirection`、`TestTestSupportOnlyImportedByTests`（`orm_pkgs_test.go`） | orm 子包自底向上的单向堆叠；`*test` 测试支撑包只被测试文件 import |
| `TestBanexgConcreteTypesAreNeverAsserted`（`banexg_concrete_test.go`） | 全模块（含测试）不 import 具体交易所包 `banexg/exchanges/...`，不对 `*banexg.Exchange` 或交易所包类型做类型断言/类型开关，不经 `GetExg` 取基础结构 |
| `TestWebAdapterPackagesStaySmall`（`web_size_test.go`） | web 适配包规模上限：单包 3000 行，`web/dev` 单包 1000 行、整树 5000 行 |

**状态、结构与格式**

| 测试 | 守卫内容 |
| --- | --- |
| `TestGlobals`（`globals_test.go` + `globals_allowlist.txt`）、`TestScanGlobalsDetect`、`TestImmutableMapsClassifier` | 用 AST 扫描非测试、非生成文件中的包级可变状态（map、`sync.*`、`atomic.*` 类型，或在函数体内被赋值/变更的 `var`；忽略 `Err*` 与 `registry.New` 实例），与白名单比对，新增条目或遗留的已删除条目均失败。字面量初始化的 map 查表若全模块只被读取（取元素右值、`range`、`len`、`maps.Keys/Values/All`，元素类型不别名可变存储：基础类型、扁平 struct、函数，或只经 range/len/索引/`slices.Clone` 读取的 `[]基础类型`），以及构造闭包不写包级变量的 `sync.OnceValue/OnceValues/OnceFunc` 惰性常量，视为常量、不计数（`globals_immutable_test.go`，分类由 `TestImmutableMapsClassifier` 固定）。有意调整后 `UPDATE_GLOBALS_ALLOWLIST=1 go test ./internal/archtest/ -run TestGlobals` |
| `TestComplexity`、`TestCyclomaticCount`（`complexity_test.go`） | 以 gocyclo 口径（1 + if/for/range/非 default 的 case 与 select-case/`&&`/`||`，函数字面量计入外层函数）统计每个非测试函数的圈复杂度，超过 40 失败，除非登记在 `complexity_allowlist.txt`（`文件 函数 上限  # 理由`）；上限只能下降，函数降到 40 以下或被删除后条目必须移除；`UPDATE_COMPLEXITY_ALLOWLIST=1 go test ./internal/archtest/ -run TestComplexity` 重新生成（保留已有理由）；`TestCyclomaticCount` 固定计数口径 |
| `TestCloneFamilies`（`clone_test.go` + `clone_allowlist.txt`） | 对非测试、非生成文件做 AST 指纹（局部标识符归一、字面量归一、保留选择器名；1~4 条连续语句、跨度 ≥15 行且 ≥70 个节点），把重复片段按“所在函数集合”聚成克隆族，必须登记（`文件:函数 | 文件:函数  # 理由`），只许减少，合并后须删除条目；`CLONES_REPORT=1 go test ./internal/archtest/ -run TestCloneFamilies -v` 输出按行数×重复次数排序的现存族 |
| `TestNoEnvMutationThroughValueCopies`（`env_copy_test.go`） | 非测试代码不得对值拷贝的依赖结构（内嵌共享 `*rtenv.Env`）直接改写 `Core/Clock/Config/Symbols/Storage/Markets`：拷贝须先 `c.Env = deps.Env.With(nil)` 派生自己的 Env |
| `TestSpecViewIsReadOnly`（`spec_readonly_test.go`） | 非测试代码不得经 `Spec.View()` 写入共享的 `*Config` |
| `TestGoFilesAreGofmtClean`（`gofmt_test.go`） | 全部 Go 文件 gofmt 干净 |

**横切约定**（规则见「横切约定：错误、context、时间、日志」）

| 测试 | 守卫内容 |
| --- | --- |
| `TestXC7`（`xc7_test.go`，`xc7_{errorf,ctxbg,timenow,logfacade}_allowlist.txt`）、`TestXC7Detect`、`TestXC7ElapsedClassifier` | 错误包装（`%w`）、根 ctx（`ctxRoots`：`main.go`、`cli/`、`entry/`、`cmd/`、`scripts/`、`internal/{testutil,testenv,archtest}/`）、墙钟读取、日志入口；`TestXC7Detect` 固定检测器，`TestXC7ElapsedClassifier` 固定“纯耗时/截止算术”放行的分类 |
| `TestGoroutineLauncher`（`goroutine_test.go`，`xc7_goroutine_allowlist.txt`）、`TestGoroutineDetect` | 非测试代码的裸 `go` 只许登记在 allowlist 的存量（豁免 `internal/goroutine|testenv|testutil|archtest`）；检测器自测 |

**策略 SDK 边界**（机制见「策略 SDK 边界」）

| 测试 | 守卫内容 |
| --- | --- |
| `TestSDKImportSetSurface`（`sdk_import_set_test.go`，快照 `internal/sdkset/sdk_import_set.txt`） | 稳定 import 集合的导出名快照：对 `sdkset.Packages()` 与 `ExternalSymbols()` 的每个包求导出面（扣除 `EngineOnly()`），与快照逐行比对；有意变更用 `UPDATE_SDK_SURFACE=1 go test ./internal/archtest/ -run TestSDKImportSetSurface` 重新生成，并同步 bandoc `strat_api_migration` |
| `TestEngineOnlyNamesExistAndStayOutOfTheSnapshot`（同上） | `EngineOnly()` 的每个名字真实存在（改名不会让符号悄悄回到稳定集合），且不在快照里 |
| `TestSDKExportMatchesGuard`（`sdk_export_test.go`） | 机器可读导出 `sdkset.Build()` 的包、模式、名单、符号与守卫的包集合、源码实时导出面、`sdkset.Allowed` 一致；每个导出的 import 路径通过守卫的 import 检查，稳定集合之外的 banbot 包不通过 |
| `TestSDKExamplesUseStableImports`、`TestSDKDocsUseStableImports`、`TestSDKImportTableMatchesGuard`（`sdk_import_docs_test.go`） | `strat/examples` 与 kb、bandoc 策略文档（`sdkDocFiles`）中 Go 示例的 import 只能是标准库、稳定集合（`sdkset.Allowed`）或作者自己的包；bandoc `strat_custom` 的稳定导入表必须列出守卫里的每个包 |
| `TestStrategySDKHasOneWayPerThing`（`sdk_surface_test.go`） | `strat` 的 `StratJob`/`Spec`/`Handlers` 一事一法：`StratJob` 只导出身份、数据 hub 句柄与策略自有状态，已移除的重复机制（如 `Handlers.OnPairInfos/OnStratExit`、`Spec.WsSubs/BatchInOut/BatchInfo`）不得回来 |
| `TestSDKReachabilityDenyList`、`TestSDKStableSurfaceDoesNotTouchDeniedPackages`、`TestSDKExternalModulesAreClean`、`TestReachWalkerFindsEveryShape`、`TestReachGuardRejectsExchangeSymbolsOfBanexg`、`TestCredentialNames`（`sdk_reach_test.go`，`sdk_reach_allowlist.txt`） | 可达面守卫（见「策略 SDK 边界」）：前者从稳定符号出发求策略代码能取得的值的传递闭包，后者检查稳定符号的函数体是否调用禁止的包，外部整模块两半都走；`TestReachWalkerFindsEveryShape` 用 `testdata/reachfix` 夹具固定遍历器本身（结果字段、根类型方法、回调参数、内嵌提升与缺令牌的受限类型等每种禁止形状必须被发现，干净形状不得误报），`TestReachGuardRejectsExchangeSymbolsOfBanexg` 固定收窄的 banexg 名单若放进交易所句柄会被发现；凭据规则（名字或类型像凭据的字段与方法结果）由夹具的 `Caller` 与 `TestCredentialNames` 的词表固定。允许项带理由、只许减少（现 1 项：`ambient strat.JobWallet.MarginMode -> rtenv`，只返回解析后的字符串） |

守卫之外的不变量及其执行者：

- 「基础包没有 `init()` 副作用」：基础层（`core`、`config`、`btime`、`marketstate`、`rtenv`、`pkg/*`、`internal/*`）里只有 `core/errors.go` 的 `init()`（向 `errs.UpdateErrNames` 注册错误码名，不改进程状态），没有专门守卫；进程设置由 `entry.SetupProcess`/`testenv.Setup` 显式调用。
- 「`*errs.Error` 不得未经 nil 守卫流入 `error`」：`scripts/typednil_test.go` 的 `TestNoUnguardedErrsErrorToError`（见「常见易踩坑」）。
- 「配置不在包级变量里」由 `TestGlobals` 间接守卫（`config` 包内无包级可变状态白名单条目）。


### 市场、场所与账户模型

- 配置的 `markets` 声明运行实例的市场，没有“当前交易所”或“主市场”（键与校验见 §2）。市场标签对应规则 profile（日历、手数、T+N、费用模板、默认复权、计价币）；行情场所与下单场所分离，同一品种的行情可来自数据商、订单发往券商，二者落在同一 sid。banbot 内不按交易所名或市场名写分支，市场差异来自 banexg 字段与随版本发布的 profile 数据表（见 [10](10_rule.md)）。
- 查找链：`sid → Instrument → Calendar / RuleSet / MarketCtx`。`market.NewMarkets(cfg, MarketOptions)`（`exg/market`）为每个市场建立 `MarketCtx`（标签、profile、类型、品种过滤、行情场所 `Data`、下单场所 `Trade`、交易它的账户），同一（场所 id、参数、环境）只建一个会话并由用到它的市场共享。`DataExchange()` 取行情场所；`TradeExchange()` 取下单场所（无 broker 时返回 `errs.CodeNotSupport`）；`PaperExchange()` 取模拟成交规则场所（有 broker 用 broker，否则用行情场所）。
- `Process.NewRuntime` 校验每个场所会话的适配器身份与场所 id 一致，把市场绑定到证券目录（`Symbols.BindMarkets`），并把 `Markets.Refs()` 写入 `Core.Markets()`。品种所在市场用 `Env.MarketOf(ins)`；不属于任何市场的品种（多市场下 `MarketOf` 为 nil）是参考数据：只作回测的 K 线参考，不交易、不计入回测账户。
- `Runtime.SyncMarkets(ctx)` 在选品与任何消费者启动前执行一次：各市场从其行情场所同步证券主表（下单场所与行情场所不同时下单场所是规则权威；回测、数据与离线运行只新增主表未知的品种并补齐无事实的品种），再把配置中的品种名解析为规范代码写回该 Runtime 的配置快照，最后校验准入品种都属于某个市场。
- 调用点规则：手头有品种时取该品种的市场；按市场执行的操作（选品、下载、订阅、同步）遍历 `Markets.List()` 或 `Select(pol.Markets...)`；只有针对某一场所的命令行维护工具、混合回放与未指定市场标签的 dev 接口用 `Markets.Sole(op)`（多市场时返回错误）；账户相关用 `AccountExchange/AccountMarkets/TradeMarkets`。
- 账户：一个执行账户绑定一个场所会话（`accounts.<name>.venue` + `market_type`，`config.BindAccount`），其 Runtime 持有全部市场而只交易该会话的市场；订单经 `Catalog.MarketOf(品种)` → `MarketCtx.TradeExchange()` 路由，品种不属于账户交易的市场或市场没有 broker 时在下单时返回 `errs.CodeNotSupport`（见 [05](05_biz_orders_live.md)）。权益与风控在 `base_currency` 上汇总，金额类选项以账户基准币表示。

### 进程级状态

Runtime 路径不读取下列状态；它们服务于无 Runtime 的命令行维护工具、测试与少量基础设施代码。

| 状态 | 位置 | 说明 |
| --- | --- | --- |
| 版本与语言 | `core/data.go`：`Version`、`UIVersion`、`SysLang` | `SysLang` 由 `sysx.Setup`（经 `entry.SetupProcess`）写入 |
| 数据/策略目录 | `config/paths.go` | 无缓存：`ResolveDataDir(explicit)` 取 `--datadir`，缺省读 `BanDataDir`，结果随 `Spec.DataDir()`/`LoadOptions.DataDir`/`OpenStorage` 参数显式传递；`BanStratDir` 只读环境 |
| 展示时区 | `btime/main.go` | 展示时区回退值与主机时区；没有包级模拟时钟 |
| 启动设置 | `entry/process_setup.go`：`SetupProcess` | 各 main 与测试（`internal/testenv.Setup`）显式调用 `btime.Setup`（`time.Local=UTC`）、`ohlcv.RegisterTimeframes`、`sysx.Setup`；基础包没有 `init()` 副作用 |
| 静态注册表 | 策略、数据源、品种挑选器（`RegisterPairPicker`）、banexg 场所注册表（`bex`） | 启动时注册的只读表 |
| 其余包级可变状态 | `internal/archtest/globals_allowlist.txt` | 全部登记在案，只许减少：身份计数器（`execution/account.nextGeneration`、`factor/inputs.finStoreSeq`）与性能池/类型记忆（`factor/store`），均为必须进程唯一或无状态复用 |

熔断开关、进程登记、脚本接线、BanIO 连接都不是包级状态：前三者由 `entry.Root` 持有，BanIO 连接由创建者持有（连接提示限流是各 `ClientIO` 自己的）。`orm` 没有进程级默认配置、运行模式或存储：连接池、表租约、写入锁、sranges 缓存、K 线插入锁表属于各自的 `storage.Storage`，SQLite 连接池属于 `sqlitex.Registry`。

### 密钥处理（当前实现）

- 凭据只存在于 `accounts.<name>.prod|test`（`ApiSecretConfig`）；`Config.Desensitize()`（结果落盘经 `SnapshotYAML`、接口展示经 `PublicYAML`，两者都以它为第一步）丢弃账户的整个 `prod/test`、`venues`、市场 `options`、`database.url`/`sid_registry_url`、`llm_models.*.base_url`（展开 `${VAR}` 后可能是私有网关；`RedactConfigText`、`SnapshotText` 与 `EffectiveYAML(true)` 同样遮蔽，`RestoreSecrets` 由本地配置补回）、`signal_push.addr` 内嵌的账号口令、通知渠道的 secret/token、`signal_push.secret`、`api_server.jwt_secret_key`、`api_server.users[*].{pwd,pwd_hash}` 与 `llm_models.*.api_key` 等；`EffectiveYAML(true)` 经 `redactAccountCredentials` 遮蔽除 `uid` 外的凭据字段与 `extra` 的每个值。
- 凭据的位置分两级：用户级 YAML 只写 `markets`、`run_policy`、`data`、`execution` 等策略与数据选择；`venues`、`accounts`、`database`、通知渠道等凭据与账户绑定放 worker 本地 `config.local.yml`，或在任一层用 `${VAR}` 引用环境变量。层顺序固定为 `config.yml` → `config.local.yml` → 各 `--config`（按出现顺序）→ `--config-data`，后者覆盖前者。`Desensitize()` 对通知渠道（含账户级 `rpc_channels`）丢弃名含 secret/token/password/key 等的键及 `corp_id/chat_id/agent_id/url/proxy/touser/webhook/key`；回测/优化/组合结果里写出的配置快照都经它。
- 配置文本展示前经 `config.RedactConfigText`（含无法通过校验的输入）；配置问题与日志经 `config.RedactText`（连接串）与 `Scrub(msg, Spec.SecretValues())` 清洗；Web 设置 YAML（`web/workspace/setup/yaml.go`）按同一 `config.SecretKey` 遮蔽敏感键名。
- `scripts/china.py` 的 tushare token 来自环境变量 `TUSHARE_TOKEN`；密钥不得写入代码库。

## 配置项与外部依赖

### 数据目录与环境变量

| 名称 | 作用 |
| --- | --- |
| `BanDataDir` / `--datadir` | 数据目录（配置、日志、K 线、输出的根） |
| `BanScriptDir` | 脚本目录（脚本版本、启用记录、`ctx.state`、预授权规则）；缺省 `<data_dir>/scripts`。多个所有者的机器人共用一个数据目录时，宿主须为每个机器人单独设置 |
| `BanScriptManaged` | 真值表示脚本只由管理站点写入：本机 MCP/Web/Telegram 拒绝保存、激活、回滚（仍可停用）；用环境变量使机器人配置无法关闭（`config.ScriptManaged`） |
| `BanStratDir` | 策略目录 |
| 环境变量展开 | 配置各层字符串值内的 `${VAR}` / `${VAR:-默认}` 在 YAML 解码后按 `EnvPolicy` 展开（`config/envexpand.go`，见 §1；命令行全部展开，嵌入宿主与 Web 请求默认禁用）；未设置报 `env_var_missing`，禁用时报 `env_expand_disabled`；`$${` 转义；`$VAR` 不展开；展开出的值不进入任何消息 |

### 顶层配置键（节选，`config/types.go`）

- 交易环境：`env`（prod/test/dry_run，默认 dry_run；实盘接受三者（`config.ValidateLiveEnv`），`test` 要求场所有测试环境）、`markets`（必填）、`venues`、`base_currency`、`pairs`、`pairlists`、`pairmgr`。完整键说明与示例见 [`doc/config.yml`](../config.yml)。
- 资金：`stake_amount`、`stake_pct`、`max_stake_amt`、`wallet_amounts`、`fx_rates`（固定汇率 `FROM/TO: 率`，供回测账本估值与定量；无行情也无固定汇率的货币对视为不可用）、`draw_balance_over`、`leverage`、`margin_mode`（`cross`/`isolated`，另有 `accounts.<名>.margin_mode`、`markets.<标签>.margin_mode`，见 05「资金检查」）。
- 执行：`order_type`、`limit_vol_secs`、`stop_enter_bars`、`close_on_stuck`、`order_bar_max`、`max_open_orders`、`max_simul_open`、`fatal_stop`、`fatal_stop_hours`、`relay_sim_unfinish`、`take_over_strat`。
- 回测：`timerange` 或 `time_start/time_end`、`bt_net_cost`、`bt_intrabar_policy`（`adverse` 默认 | `legacy`，bar 内顺序歧义的悲观裁决，`bt_compat: v0.9` 下恒为 legacy）、`bt_intrabar_adverse_tf`（adverse 裁决的分辨率，默认 `5m`，`bar`/`0` 恒用整根 bar；取值校验见 `config.Config.validateIntrabarAdverseTF`）、`bt_reserve_pending_margin`（默认关，可选严格模式：挂单按余额提交）、`bt_liquidation_intrabar`（默认开）、`bt_volume_cap_pct`（默认 0；以上见 `05_biz_orders_live.md`）、`bt_strict`、`bt_bar_order_seed`（uint64 盐，默认 0；回测中同一 bar 时间多品种处理顺序的哈希盐，改变它即换一种确定性的"抽签"）、`bt_no_kline_download`（回测不下载 K 线写回共享库，缺数据时静默使用库内已有数据；单独开启可用，`bt_strict` 才要求 `historical_coverage`）、`bt_record_signals`、`bt_legacy_*`（历史兼容开关：`bt_legacy_intrabar`、`bt_legacy_order_metrics`、`bt_legacy_approx_funding` 单边近似资金费、`bt_legacy_exit_price` 出场价不取整）、`bt_slippage_bps`（市价/止损成交的单边不利滑点，bp，0=关）、`bt_funding_apr`（回测中线性永续合约持仓的双边对称近似资金费，年化百分比，正向时多头支付、空头收取，0=关）、`bt_gap_bars` / `bt_gap_min_hours`（K 线空洞守卫与退市判定，见 05）、`bt_rules_before_first`（`relaxed`〔默认〕/`earliest`，最早规则版本之前的时点如何取规则，见 02 §10）、`bt_rules_floor_notional` / `bt_rules_floor_qty`（`relaxed` 下的最小成交额/最小数量下限，0=不设，缺省即去掉该项最小值）、`bt_delist_penalty_bps`（退市强平在 `bt_slippage_bps` 之外额外的不利 bp，0=关）、`bt_fresh_equity`（默认开；权益曲线〔plots、日权益、回撤、Ulcer〕按未平仓订单当下求和而不是钱包缓存的 `UnrealizedPOL`，见 `opt/result_state.go` 的 `BTResult.equityNow`、`config.Config.FreshEquity`；`false` 仅用于与旧结果对照）、`historical_coverage`。
- 时间与 K 线：`run_timeframes`、`concur_num`、`ntp_lang_code`、`show_lang_code`。
- 服务：`database`（url、auto_create、db_type、sid_registry_url、max_pool_size、qdb_mem_pct、qdb_max_mem_mb、ilp_addr）、`api_server`（bind_ip、port、jwt_secret_key、users、CORS_origins）、`spider_addr`（默认 127.0.0.1:6789）、`mail`、`webhook`、`rpc_channels`、`signal_push`（enable、addr、secret、accounts、strategies、max_delay_secs；`Desensitize` 清空 secret）、`llm_models`、`ai_advice`、`strat_perf`。
- 实盘 API 用户和账户的登录配置支持 bcrypt `pwd_hash`，并兼容原有 `pwd`。脱敏配置隐藏这两个字段。旧写路由角色及图表鉴权开关见 [实盘 API](08_entry_opt_web_rpc.md#47-实盘-api)。
- 实盘 MCP 由 `api_server.mcp.enable` 启用，默认关闭。`api_server.mcp.level` 和 `api_server.users[].mcp_level` 设定全局与用户上限，按 `read < operate < trade` 取较低者。缺省、未知级别及账户自动生成的登录用户均按 `read` 处理。
- `api_server.mcp.call_log`（`disable`、`retention_days` 1–365 缺省 30、`max_rows` 每账户 1–200000 缺省 20000）控制实盘 MCP 工具调用记录，缺省开启，越界值收敛到范围内；记录内容与读取见 [AI 客户端调用记录](08_entry_opt_web_rpc.md)。
- `api_server.mcp.gateway_read` 单独启用节点侧只读入口。`token_env` 与 `token_file` 二选一，`grants` 为网关主体到账户列表，路由仅接受机器人运行时绑定的账户。网关进程使用独立 JSON 配置，见 [独立只读 MCP 网关](08_entry_opt_web_rpc.md#独立只读-mcp-网关)。
- `api_server.mcp.gateway_link` 让机器人主动出站注册到网关（`enable`、`url`、`node_id`、`label`、`token_env`/`token_file`、`dashboard_url`、`grants`、`write_actions`），一条链路上报进程内全部账户（节点令牌与 `grants` 须覆盖），脱敏配置省略。协议与写申请规则见 [反向注册节点](08_entry_opt_web_rpc.md#反向注册节点banbotnodev1)。
- MCP 写审批需要 `api_server.mcp.approvals.enable: true` 与 `RuntimeDeps` 的 `env: dry_run`（真实账户另见下文）。`rules[].principal` 为 API 登录用户名，或配对密钥身份 `agent:*`（全部密钥，限额合计）/`agent:<密钥 id>`（优先于 `agent:*`，其他 `agent:` 写法为配置错误；动作另含只用于密钥脚本申请的 `script_preauth`、`script_change`；principal 不得有首尾空格）。`agent:` 前缀保留给配对密钥：`api_server.users[].username` 与带独立登录的账户名不得使用（大小写、空格、全角冒号变体同样拒绝，`config.looksPaired`）。登录用户申请人在所有可访问账户上均须使用只读仪表盘角色，例如 `guest`；配对密钥见 [实盘审批包](08_entry_opt_web_rpc.md)。`approvals.node` 为稳定的节点标识，长度 1–64，仅允许 ASCII 字母、数字、`_` 和 `-`。每个账户和申请人须恰好匹配一条 `rules` 规则，其中 `account` 和 `principal` 精确匹配，`actions`、`pairs`、`strategies` 分别精确列出允许的动作、品种和策略。审批配置及规则列表、白名单、额度映射随运行时配置快照复制。
- 规则的 `max_calls`（1–600）分别限制滚动一小时内新建的审批数和派发次数，`max_in_flight`（1–8）限制尚未收到回执或完成对账的派发数。每个节点、账户和申请人最多同时有 10 条未过期的待审批请求。`max_order` 与 `max_cumulative` 按币种分别限制单目标和滚动一小时的派发预览名义金额，涉及金额的币种须提供正有限值。平仓使用报价币，`force_enter` 使用 `legal`。中断派发对账后释放并发额度，滚动次数与名义金额仍计入原派发。
- `api_server.mcp.approvals.blocked: true` 阻止新申请和批准派发。在运行中的数据目录下创建固定文件 `mcp-approvals.block` 无需重启即可阻止后续派发检查通过，包括同一批次内尚未通过检查的平仓目标。文件存在或查询结果无法确认文件缺失时均按阻断处理。启用审批要求绝对数据目录路径和可用的本地审批库。动作映射及接口见 [实盘 MCP](08_entry_opt_web_rpc.md#实盘-mcp)。
- 真实账户审批：`api_server.mcp.allow_real_account`（默认 `false`）与 `approvals.enable`、该账户的运行时恰有一个可交易账户（机器人运行时只持有自己的一个账户，进程内多账户时每个账户的运行时各自判定）同时满足才生效，否则启动日志逐条列出缺项并保持关闭。生效时每条规则必须设置 `max_order`、`max_cumulative`、`daily_max_notional`（均为正的币种映射）、`daily_max_calls`、`max_calls`、`max_in_flight`、`pairs`、`strategies` 与 `valid_until`（RFC3339，不得超过加载时刻后 30 天，已过期不得加载），且 `account` 为该运行时的账户（进程内其他账户的规则由它们各自的运行时加载，指向无人交易的账户的规则被拒绝）；不满足的规则被拒绝加载并记录原因，一条也不剩则审批保持关闭。规则另可设 `valid_from`、`reduce_only`（只允许 `pause_entries`、`close_order`、`close_all_orders`、`disable_job`，在任何账户上与其它动作并列均为配置错误）、`allow_symbols`（在 `pairs` 之外再收窄）、`allow_params`（`set_job_params` 的名称及 `min`/`max`，仍须落在策略声明区间内）。`approvals.slippage_buffer`（0–0.1，真实账户缺省 0.005，模拟盘缺省 0）按 `价格×(1+缓冲)` 计预览名义金额；`approvals.max_consecutive_failures`（真实账户缺省 3，模拟盘缺省关闭）连续出现 `unknown`/`partial` 派发后自动触发熔断。
- 策略：`run_policy[]`（见 `RunPolicyConfig`）。v2 额外支持 `engine`（time_series/factor）、`id`、`account`、`capital_weight`、`factor{...}`（展开为扁平键）。
- 实盘（execution 路径）忽略或拒绝的键与能力：见 `05_biz_orders_live.md`「支持矩阵」。
- 高级覆盖：`data`（namespace、page_rows、prefetch_rows、prefetch_concurrency、page_bytes、archive、max_records、pit_policy）、`execution`（mode、store、history、sender_lease_dir、hub_socket、live_provider、funding_policy、order_mode、paper_fill_model、instruments、margin_rate…）、`accounts.<name>.<exec key>`。白名单见 `config/advanced.go` 的 `validateAdvanced`。账户区块只匹配 `execution.accounts.<名>` / `accounts.<名>` 本身；`instruments`（`execution`、账户下）的键是正整数 SID（YAML 数字或字符串均可），条目是 `ledger.Instrument` 字段（`instrument` 区块，`entry.TestInstrumentConfigKeysMatchLedger` 保证与 ledger 一致），键或字段不合法报 `advanced_invalid` / `advanced_unknown_field`；生成的 `doc/config.schema.json` 里 `instruments` 以 SID 为键（`propertyNames`）且不再递归。

### 回测能力级别（`core.BtFeatureLevel`）

`core/bt_features.go` 的 `const BtFeatureLevel = N`（当前 21，必须单行）标识本构建的回测能力。bansite 编译前从源码解析该常量，拒绝无法满足配置中 `bt_*` 键的构建；新增会改变回测结果或策略 API 的能力时递增。各级含义：

| 级别 | 能力 |
|---|---|
| 1 | `bt_slippage_bps`、`bt_funding_apr`、`bt_gap_bars`/`bt_gap_min_hours`、回测结束时的退市退出 |
| 2 | 退市/数据空洞按该品种最后有效 bar 成交（资金费、持仓跨度、保证金与席位释放随之）；回测内退市扫描；因子 PIT 宇宙（缺失品种按决策剔除）；未知 `bt_*` 键告警 |
| 3 | 退出策略：`data_gap` 退出按最后收盘价与空洞后首个开盘价中较差者、在 min(最后 bar + 确认延迟, 恢复) 成交；退市退出支付 `bt_delist_penalty_bps`；`BTResult` 增加 `gapExitPnlShare`/`delistExitPnlShare`；因子/统计套利 PIT 退出遵循同一规则，统计套利按配对暂停 |
| 4 | 因子/统计套利 `manifest.costs.funding_apr`；生命周期策略下未上市品种从 PIT 宇宙剔除 |
| 5 | 有序回测：所有影响成交的 map/集合遍历（同 bar 内按品种的 job 顺序、账户、未平订单、批次、轮换、钱包结算与视图）在每次回测中使用稳定键序，不再仅限 `bt_strict`；相同输入逐位可复现 |
| 6 | 中性同 bar 优先级：同一 bar 时间到期的品种按 hash(bar 时间, 品种, `bt_bar_order_seed`) 排序，而非品种升序；bansite 要求 >= 6 |
| 7 | `bt_no_kline_download` 不依赖 `bt_strict`：不下载，`orm.FastBulkOHLCV` 读库；`bt_strict` 仍需 `historical_coverage`；上市时间未知的品种按库内数据读取并告警 |
| 8 | 因子 PIT 修复：生产静态池（Reference == Investable == Tradable == Evaluation == Tracked）也支持 PIT 缩减，统计套利按配对生效；生命周期策略下持仓中退市/空洞的品种按最后标价平仓并从策略检查点遗忘；`pit_min_universe_ratio` 使用滚动分母；当前市场表缺失的静态品种仅在因子 Weights 存储回放且已存 K 线范围与回测窗口重叠时从目录解析；因子策略键 `pit_min_universe_ratio`/`pit_delist_penalty_bps`；`Result.Pairs`、`Result.Attribution` 与面板输出开关 |
| 9 | 因子 Weights 回测：交易所不再列出、目录身份已知但回测窗口内无 K 线的静态池成员从该窗口的池中剔除（告警，`goods.FilterContext.SkippedPairs`），而非 `InvalidSymbol` 失败；全部不可用仍失败；统计套利腿不变 |
| 10 | 账户爆仓（钱包 BOMB 且 `charge_on_bomb` 关闭）使所有回测（普通、优化试验、holdout/全程）以退出码 0 正常结束：在爆仓 bar 以 `liquidation` 标签平仓，此后权益为 0（总收益 -100%、最大回撤 100%、权益曲线为零、夏普/ulcer/UPI 有限）；`detail.json` 含 `liquidated`、`liquidated_at_ms`、`liquidated_symbol`、`liquidated_reason` |
| 11 | 统计套利中窗口内无存储数据的腿（已退市/未上市）不再使整次运行失败：用到它们的配对整次跳过（`PairResult.Unavailable`，`run.json` 的 `skipped_pairs` 含 `leg_unavailable` 与配对，各配对 Gross 占比不变），其余配对照常交易；全部跳过时运行正常结束（无交易、权益平坦、`all_pairs_unavailable`）；其他原因缺腿仍报错 |
| 12 | 账户破产：任一 bar 账户价值（钱包余额 + 未平订单未实现盈亏）<= 0 即爆仓，原因 `equity_depleted`（`detail.json` 的 `liquidated_cause`；钱包保证金检查保持 `margin_liquidation`）：权益 0 至窗口末、总收益 -100%、最大回撤 100%、不再开仓；账户价值仅在合约市场从未平订单读取，现货持仓是已按市价估值的钱包币种。权益曲线（图表、日权益、回撤、夏普、Ulcer/UPI）默认使用同一新鲜账户价值（`bt_fresh_equity`，默认开；`false` 回到缓存 UnrealizedPOL 曲线，破产检查始终新鲜）；因子/统计套利决策 NAV <= 0 时按标价平仓，`run.json` 记录 `liquidated`/`liquidated_cause` |
| 13 | 因子/统计套利资金费近似（`manifest.costs.funding_apr`）按账本净多头名义额 max(0, 多 - 空) 计费（不按每条多头腿计费）：纯多头不变，完全对冲为 0，净空头为 0；订单与成交不变；时序引擎 `bt_funding_apr` 不受影响 |
| 14 | 因子/统计套利决策周期可用任何被已存周期（1m/5m/15m/1h/1d）整除的周期（30m、2h、4h、8h、12h、3d、1w 等），读取时按与时序引擎相同的规则聚合（UTC 桶，3d/1w 锚定同引擎，丢弃未完成的尾桶，桶收盘可见）；不支持的周期提前拒绝并列出支持集 |
| 15 | 时序引擎 `bt_funding_apr` 双边对称：线性永续空头收取多头所付的同一基准费率（等名义额多空对冲的净资金费为 0；`bt_legacy_approx_funding: true` 恢复仅多头计费）；`TradeStrat.RefineTF` 默认值与因果 `refine_tf` 子 bar `OnOrderChange` 补单 |
| 16 | 策略 API：`btime.BarInUTCWindow`、`btime.BarTouchesUTCWeekdays`（bar 重叠的时段与星期过滤）；回测行为同 15 |
| 17 | 回放边界与记账：已存资金费止于 `TimeRange.EndMS`，报告 K 线曲线不读窗口之后；入场同 bar 的保护触发按整根 bar 计时；订单拆分不再留下带未实现盈亏的零成交余量；`run_policy[].min_tf_score` 覆盖 `TradeStrat.MinTfScore`（0 保持固定宇宙完整）；`detail.json` 的 `fundShortage` 记录被拒/缩减的入场与失败的保证金追加 |
| 18 | 带日期的交易规则：回测按 bar 时间所处的规则版本检查与定量（库内品种版本）；早于最早版本的时间遵循 `bt_rules_before_first`（默认 relaxed：保留 tick/step 取整，`min_qty`/`min_notional` 去除或降至 `bt_rules_floor_qty`/`_notional`） |
| 19 | `bt_intrabar_adverse_tf`：adverse 裁决的悲观窗口由整根 bar 改为该周期（默认 5m）下包含入场的子 bar；`detail.json` 增加 `intrabarPolicy`/`intrabarAdverseTF`；告警 `ADVERSE_FALLBACK_WHOLE_BAR` |
| 20 | 权益曲线按“该 bar 时间的所有 bar 处理完后”采样（`slotSampler`，`bt_legacy_equity_sampling` 恢复旧口径；订单序列不变）；`bt_legacy_equity_sampling` 键 |
| 21 | 运行结束的最终平仓（`CleanUp` 的 bot_stop）与其他强平类出场一样按 `bt_slippage_bps` 加不利滑点（`planPendingAction` 无 bar 分支）；`bt_slippage_bps` 为 0 时无变化 |

### 旧引擎等价（`bt_compat`）

目标：让新构建在需要时复现 v0.9.x 时序引擎的回测结果。所有“只为对比旧结果”的开关归在这一组，其余 `bt_*` 键是新能力，不改变旧语义。组由一个预设键加若干单项键构成；预设 `bt_compat: v0.9` 等于把下表标“预设”的每一项都打开，**显式设置的单项键优先于预设**（`config/accessors.go`：`LegacyExitPrice`/`LegacyOpenEquity`/`LegacyStability`/…，调用点不再直接读字段）。平铺的旧键保留，因为 bansite 的已存配置使用它们；`config.ParseStored` 照常读取，无需映射。

基线是 v0.9.7（`v0.9.7-6`）的真实重跑，不是“v0.9.x 之前的行为”：v0.9.7 的默认值已经包含 bar 内价格路径（`bt_legacy_intrabar` 是 v0.4.2 之前的更早路径）、hash 同 bar 顺序（v0.7.2）、新鲜权益曲线（v0.7.3）、双边对称近似资金费（v0.7.5）；这些旧键在 v0.9.7 里默认都是关/默认值，因此**不在预设里**，只能单独打开去复现更早的版本。预设只打开 v0.9.7 与当前引擎真正不同、且已被真实重跑验证的六处（`bt_legacy_exit_price`、`bt_legacy_open_equity`、`bt_legacy_stability`、`bt_legacy_tf_score`、`bt_legacy_date_groups`、`bt_legacy_equity_sampling`）：

| 单项键 | 预设 | 恢复的旧行为（v0.9.7 实际行为） | 影响 |
|---|---|---|---|
| `bt_legacy_exit_price` | 是 | 回测出场按未取整的模拟成交价入账（`bookExitWith` 不再 `RoundPrice`）；v0.9.x 只把入场价取整到价格 tick，出场市价成交价（如 `2245.77248333`）不取整。仅回测；默认（关）出场与入场一样取整到 tick | 出场价、`exitGot`、出场费、利润 |
| `bt_legacy_open_equity` | 是 | 权益曲线 = 钱包余额（不含浮盈）+ 各未平订单利润（`opt/result_state.go:legacyOpenEquity`）。余额已扣入场费，订单利润又扣一次，所以曲线比账本价值低未平订单的入场费之和；默认用账本的权益。破产检查不受影响 | 日权益、回撤、夏普、Ulcer、`stability` 的输入 |
| `bt_legacy_equity_sampling` | 是（`Config.LegacyEquitySampling()`） | 权益曲线在每个 bar 时间的第一根 bar 处理完后记录一次（`opt.BackTest.FeedDataSeries` 在喂入后调用 `logState`），同一 bar 时间的其他品种仍按上一根 bar 的收盘价估值，多品种曲线、日权益、回撤与夏普因此滞后一根 bar，最后一个 bar 时间的采样又被平仓后的终值覆盖；默认由 `slotSampler`（`opt/slot_sampler.go`）在该 bar 时间的所有 bar 都处理完（下一个 bar 时间的第一根 bar 喂入之前，或运行结束、`CleanUp` 之前）再 `logState`，按该 bar 时间的收盘价估值 | 日权益、回撤、夏普、Ulcer、权益曲线 |
| `bt_legacy_stability` | 是 | 稳定性分数沿用 v0.9.x 的归一化系数（`stats.CalcAssetStabilityScoreV09`：`scaleRate = 1/(1+minBtm) - 1e5`，笔误，应为 `1e-5`，回撤部分因此失去意义）；默认用修正后的 `CalcAssetStabilityScore` | `detail.json` 的 `stability` |
| `bt_legacy_date_groups` | 是（经 `Config.LegacyDateGroups()`） | 报告的日期表 `dateGrps` 按订单入场时间归组，同 v0.9.x；默认按出场时间（利润实现的那一期，与 `today_num`/`statistics` 同口径），周期按 UTC（`1d` 粒度按品种交易日；季度为自然季度，旧开关下保留 v0.9.x 的定长桶与显示时区标签）。月度表 `monthGrps` 按每单同一时间逐单归自然月，不由 `dateGrps` 的周/季行二次归并 | `detail.json` 的 `dateGrps` 及文本报告的 Date 组 |
| `bt_legacy_tf_score` | 是（`bt_compat: v0.9` 同样生效，经 `Config.LegacyTfScore()`） | 固定品种池且只有一个候选周期时，K 线评分低于 `min_tf_score` 的品种也建 Job（评分无从选择周期，只是剔除品种，见 [04](04_strategy_runtime.md)）；`true` 恢复 v0.9.7 的行为：一律剔除。动态/带过滤的品种池、多周期策略不受影响 | `detail.json` 的 `tfScoreMisses` |
| `bt_legacy_intrabar` | 否 | v0.4.2 之前的 bar 内价格路径：`SimMarketPrice/Rate`、止损入场触发、`OHLCProfile` 的切分（`execution/sim/ohlc_profile.go`）；仅回测生效 | 更早版本的价格 |
| `bt_legacy_order_metrics` | 否 | 旧版订单回撤/最大浮盈统计（`ormo` `LegacyOrderMetrics`）；只在严格历史回放（`bt_strict` + `historical_coverage`）下生效 | 更早版本的订单指标 |
| `bt_legacy_approx_funding` | 否 | `bt_funding_apr` 仅多头单边计费（空头不付不收；v0.7.5 之前） | 资金费 |
| `bt_bar_order` | 否（`symbol` 单独设置） | 同一 bar 到期的品种按品种升序，而不是 hash(bar 时间, 品种, `bt_bar_order_seed`)；回放堆（`data/replay/driver_hist.go`）、批量任务排序与再平衡优先级（`strat/engine/batch_*.go`）一致。取值 `hash`（默认）/`symbol` | 资金竞争下的成交顺序 |
| `bt_fresh_equity` | 否（`false` 单独设置） | 权益曲线/日权益/回撤/夏普/Ulcer 用钱包缓存的 UnrealizedPOL（v0.7.3 之前）；破产检查仍用新鲜权益 | 权益曲线 |

`bt_bar_order_seed` 不是旧引擎开关：它是 hash 顺序的盐（默认 0，v0.9.7 同）。`bt_strict`、`bt_no_kline_download`、`historical_coverage` 控制重放覆盖而不改变撮合结果；`bt_legacy_order_metrics` 需要它们同时打开。

已知残余差异（无开关）：钱包吃紧时的下单量：钱包可用资金被占满后，新旧引擎对“还能开多大”的判断不同（旧 `ItemWallet.Available` 与账本 `FreeFunds`，原因同下），表现为 `entry_reduced`（因资金缩量）的单数与缩量后的数量不同；等价对照的用例都用不吃紧的钱包（`strat/migrate/testdata/equiv`），在 10000 USDT 钱包上让资金耗尽的病态策略（每根 bar 开两单加止损）订单数相差约 1%–3%。`maxFundOccup`/`maxOccupForPair` 以“回撤中的某根 bar 上 `MaxReal − 可用资金`”取最大值，权益口径已由 `bt_legacy_open_equity` 对齐，剩下的差在“可用资金”。新引擎取账本 `AccountLedger.FreeFunds`：账户权益（含浮盈）− Σ(按标记价的保证金 + 挂单占用)，这是通用的“权益减已用保证金”定义，也是新引擎的正确口径。v0.9.7 取 `ItemWallet.Available`：保证金每根 bar 按标记价重算（`updateOdsView`→`setMargin`），并优先用未实现盈亏充当保证金（`UsedUPol`，且只抵一次），亏损单还会触发追加保证金（`MarginWithLossTopUp`）；它是旧钱包可变状态的副产物，无法由账本状态推出，复现等于重新实现整个旧钱包。试过“余额 − 入场价保证金”和“账本值 − 浮盈”两种近似，探针用例上都比账本值离旧值更远（旧 371.46；账本 374.70；两种近似 380.4 与 383.1），故不提供开关，作为残余差异保留（探针用例上约 0.87%，只影响这两项统计，不影响订单、权益曲线与其余指标）。同一差异也出现在权益曲线上：权益 = 不含浮盈的钱包余额 + 持仓订单的 `Profit`，各单 `Profit` 两边逐位一致，只有余额项不同（旧余额里被 `UsedUPol` 冲抵的保证金不冻结，且保证金每根 bar 重算）；一天复现（`takeprofit`，2024-02-05）中 `real` 曲线在 05:00 的采样点首次分叉（-0.71，约为同时开出的 6 单入场手续费的 1.25 倍；彼时持仓浮盈合计 +22.98），真实窗口上表现为 `takeprofit` 最大回撤 0.07124% 对 0.08634%、`sl_tp` 0.13097% 对 0.13061%（订单与利润不变）。回撤取决于采样点（`bt_compat: v0.9` / `bt_legacy_equity_sampling` 下；默认在该 bar 时间的所有 bar 处理完后采样，不依赖品种顺序）：权益曲线在每个 bar 时间的第一次喂入之后记录一次（`opt.BackTestLite.FeedDataSeries` 在 `curTime` 前进时置 `checkWallets`，`BackTest.FeedDataSeries` 在该次喂入后调用 `logState`），同一 bar 时间内各品种的喂入顺序是 `hash(seed, bar 时间, 品种名)`（`data/replay.BarPriority`，`bt_bar_order: symbol` 改为品种升序）；因此品种名不同（CI 里品种名带运行标签以隔离共享 QuestDB）会让排在后面的品种按上一根 bar 的价格估值，回撤随之变化（`trail_stop` 0.0206 对 0.0212–0.0221），订单与利润不变。该顺序对固定的品种集合与 `bt_bar_order_seed` 是确定的，旧引擎同样如此，所以 TimescaleDB 的 CI 用例用原品种名、保持默认容差 0.001，只有 QuestDB 冒烟用例使用带标签的品种名与 0.02 的回撤容差。

每个 BtFeatureLevel 对旧结果的影响与恢复方式（级别 → 与引入该级别之前的版本的差异 → 恢复手段）。v0.9.7 已带有 1–15 级的默认行为，所以这些单项键复现的是 v0.9.7 之前的版本，不属于 `bt_compat`；16 级起的新增（17、18、19、20、21）才是相对 v0.9.7 的变化：

| 级别 | 对 v0.9.x 结果的影响 | 恢复手段 |
|---|---|---|
| 1 | 新增 `bt_slippage_bps`/`bt_funding_apr`/`bt_gap_bars`/退市退出，默认全关 | 不设置即与旧版相同；回测结束时的退市退出无开关 |
| 2 | 退市/空洞成交价、回测内退市扫描、因子 PIT 宇宙 | 无开关（旧版此处失败或无定义） |
| 3 | 空洞/退市退出价与 `bt_delist_penalty_bps`（默认 0）；`BTResult` 新增字段 | 退出价规则无开关；惩罚默认关 |
| 4 | 因子 `manifest.costs.funding_apr`；生命周期策略未上市剔除 | 因子引擎新能力，旧版无对应 |
| 5 | 有序回测：map/集合遍历用稳定键序 | 无开关；旧版顺序随机，无法复现 |
| 6 | 同 bar 品种优先级由品种升序变为 hash | `bt_bar_order: symbol` |
| 7 | `bt_no_kline_download` 不依赖 `bt_strict` | 与结果无关（只影响是否下载） |
| 8–9、11、14 | 因子/统计套利 PIT、不可用品种剔除、聚合周期 | 因子引擎新能力，旧版无对应 |
| 10 | 账户爆仓以退出码 0 结束并把权益记为 0 | 无开关；`charge_on_bomb: true` 的重置语义不变 |
| 12 | 破产检查（`equity_depleted`）与新鲜权益曲线 | 曲线：`bt_fresh_equity: false`；破产检查无开关 |
| 13 | 因子/统计套利资金费按净多头名义额 | 因子引擎，无开关 |
| 15 | 时序 `bt_funding_apr` 双边对称；`RefineTF` 默认值与因果 `refine_tf` 补单 | 资金费：`bt_legacy_approx_funding`；`refine_tf` 补单无开关 |
| 16 | `btime` 时段/星期过滤（仅策略 API） | 不影响结果 |
| 17 | 已存资金费止于 `TimeRange.EndMS`、报告曲线不读窗口后 K 线、入场同 bar 保护触发按整根 bar、零成交余量修复、`min_tf_score` 覆盖 | 无开关（均为修正） |
| 18 | 带日期的交易规则：回测按 bar 时间所在版本检查与定量；早于最早版本按 `bt_rules_before_first` | 近似旧行为：`bt_rules_before_first: earliest`（沿用最早已存版本；旧版用当时唯一的规则） |
| 19 | 默认 adverse 的悲观区间由整根 bar 变为入场所在的 5m 子 bar（粗周期结果不再偏悲观，细周期不再把入场前形成的高低点算作入场之后） | `bt_intrabar_adverse_tf: bar`（恒用整根 bar，即 17–18 级行为）；`bt_intrabar_policy: legacy` / `bt_compat: v0.9` 为按颜色的旧路径 |
| 20 | 多品种回测的权益曲线、日权益、回撤、夏普、Ulcer 不再滞后一根 bar（旧口径：同一 bar 时间只有第一个处理的品种按本 bar 收盘估值，其余按上一收盘），回撤通常变大、UPI 变小；单品种、`bar` 内订单序列与成交不变 | `bt_legacy_equity_sampling: true`（`bt_compat: v0.9` 同样恢复） |
| 21 | 仍持仓到运行结束的订单，最终平仓价多（空）一次滑点：平仓价更差、出场费与利润随之微降（量级 = 滑点 bps × 名义额） | 无开关；`bt_slippage_bps: 0` 时与旧结果一致 |

“等价”只承诺上面“预设”五项与已知残余差异之外没有差异（用探针用例 `crypto_perp_15m_ma_cross` 验证：54 笔订单全部字段、汇总指标与权益曲线一致，仅占用统计除外）；无开关的行（5、10、17、18 等）要么不属于 v0.9 的结果路径，要么是修正，其他场景新旧结果可能因此不同。回归保护：`config/bt_compat_test.go`（预设只含上表标“是”的五项、单项键独立可用）、`data/replay/provider_test.go:TestRunHistFeedersBarOrderSymbolCompat`（`bt_bar_order: symbol` 的回放顺序；预设保持 hash 顺序）、`opt/legacy_open_equity_test.go`（未平订单利润计入权益）、`pkg/stats/asset_score_norm_test.go:TestCalcAssetStabilityScoreV09ReproducesV097`（夹具 `pkg/stats/testdata/v0.9.7_stability.json`：v0.9.7 `detail.json` 的权益曲线与记录的 `stability`）、`biz/trader/bt_compat_test.go`（`TestBtCompatPresetKeepsV097Defaults`：预设不改变 v0.9.7 本来就有的默认：bar 内价格路径、对称资金费）、`biz/trader/bt_compat_equiv_test.go`（夹具 `biz/trader/testdata/v0.9.7_equiv/`：v0.9.7 真实重跑的 ETH 永续 15m 均线交叉用例〔27 笔订单，行情为该次运行的存储 K 线，订单为其 `orders.csv`〕；`TestBtCompatV09ReproducesV097Orders` 在 `bt_compat: v0.9` 下经 `report.WriteOrdersCSV` 逐列核对价格〔8 位〕、数量、`entCost`/`exitGot`〔4 位〕、费用、利润与最终钱包余额，`TestDefaultRoundsExitPricesToTick` 钉住默认出场价取整）。成交数量由 `ledger.Instrument.Quantity` 以十进制相乘再转 float64（87 步 × 0.001 = 0.087，不是 0.08700000000000001），使 `entCost` 的 4 位输出与旧引擎在恰好落在舍入平局的订单上一致。

### 历史结果文件兼容

新构建读取旧引擎（v0.9.x 起，gob 形态自 v0.3.8 不变）写出的结果文件；夹具来自 v0.9.7 的真实回测输出（212 笔永续合约订单，时序引擎）：

| 文件 | 读取入口 | 夹具与测试 | 覆盖 |
|---|---|---|---|
| `orders.gob` | `ormo.LoadOrdersGob` | `orm/ormo/testdata/v0.9.7/orders.gob`，`TestLoadOrdersGobV097Fixture`；`TestLoadOrdersGobV038Shape` 用 v0.3.8 的字段集（无 `OCOGroup`）现场编码 | 全部导出字段：`IOrder`（ID…Profit、`Info` 文本）、`Enter`/`Exit`（`ExOrder`）、`Info` 映射（`LegalCost`/`funding`）、`Dirty*` 标志（gob 会写出 json 为 `-` 的导出字段，读取方忽略）；未导出的 `idKey`/`state`/`infoHook`/`ledger` 不在文件里，`Key()` 由导出字段重建、`Info` 由 `IOrder.Info` 文本重建；v0.9.7 订单无 `Ledger()`；读后可 `Clone`、重写再读 |
| `detail.json` | `opt.ParseBtResult` | `opt/testdata/v0.9.7/detail.json`，`TestParseBtResultV097Detail` | 指标（利润、手续费、回撤、夏普/索提诺/Ulcer）、计数与时间范围、`plots`、分组（pair/date/enter/exit/profit）、`dailyEquity`、`tfHits`；新版新增键（`liquidated*`、`fundShortage` 等）在旧文件上为零值 |
| 配置快照 | `config.ParseStored`（宽松） | `config/testdata/v0.5.7.yml`（`TestParseStoredV057Template`；严格加载拒绝它，见 `TestShallow*`）、`config/testdata/v0.9.7_factor.yml`（`TestParseStoredV097Snapshot`）、`config/bt_compat_test.go` | 单场所 `exchange` 块、嵌套凭证、未知/已删除键、枚举越界以警告返回而不失败；`bt_legacy_*`（已删除的 `bt_legacy_wallet_price` 与旧 `timeframes`/`kline_source` 只给未知键警告）、`bt_fresh_equity`、`bt_bar_order_seed`、`bt_compat`、`bt_bar_order` 全部可读；结构性错误（策略、预算、YAML 形态）仍报错 |
| `engine_report.json` | 无 | — | 由 bansite 把因子/统计套利的 `run.json` 转换后写出，banbot 既不写也不读；banbot 一侧的来源是 `run.json`（`web/workspace/report.DecodeUnified`），其格式见 02 文档 |

`DumpOrdersGobItems` 当前写出的字段集与 v0.3.8 相同，只多 `OCOGroup`；新增导出字段必须保持“旧读者忽略、旧文件零值”（gob 按字段名匹配），删除或改名导出字段会破坏旧文件的读取，须同时更新上述测试。

### 外部依赖

- banexg：场所注册表与能力查询（`bex.Find`/`bex.Supports`，用于市场配置校验）、价格符号语义（适配器能力 `PriceSymbolCapability`）、订单/K 线类型、`errs`、`log`（全局 logger）。
- bntp：NTP 校正时间（`bntp.Now/UTCStamp`，`bntp.LangCode`）。
- banbox/cron/v3：调度（NTP 时钟）。
- go-deadlock：多处互斥量（检测死锁，`deadlock.Opts.Disable` 默认关闭，`--deadlock` 打开）。
- zap、gopkg.in/yaml.v3、go-viper/mapstructure/v2、shopspring/decimal、felixge/fgprof、jackc/pgx（`pgconn` 错误判断）。
- 系统：`/proc/1/cgroup` 与 `/.dockerenv` 用于 `IsDocker`；`xdg-open/open/cmd start` 用于 `OpenBrowser`。

### 交易所语义的边界

`config` 只通过 banexg 注册表按能力接口查询场所（`bex.Supports[banexg.Venue/OHLCVFetcher/OrderTrader]`），不按场所名或市场名写分支；场所 id、标签、profile 都是数据。

## 与其他模块的交互边界

- **entry**：唯一的命令入口。`entry/entry.go` 经 `config.LoadRuntimeSpec`、`entry/runtime_logger.go` 经 `config.LoadSpec` 加载配置，命令定义在 `cli/<group>`，`cli/cli.go` 注册，`cli/tool/audit.go` 调用 `biz/audit`；`main.go` 仅转发给 `cli.RunCmd()`。
- **biz**：`datadir.InitDataDirAt(dir)` 在显式目录初始化数据目录与语言包；`biz.RuntimeDeps` 内嵌共享的 `*rtenv.Env`（`Core`/`Clock`/`Config`/`Symbols`/`Storage`/`Markets`），再加 `Market`/`Strategies`/`Orders`/`Trading` 等 biz 独有句柄。
- **runtime / strat / orm / data / opt / live / web**：只通过显式传入的 `core.State`、`btime.ClockState`、`marketstate.MarketState`、`config.Spec` 获取 Runtime 资源；缺依赖时返回错误或中性值，不读包级状态。
- **web**：`web/live/access/auth.go` 从 Runtime 的配置快照（`Accounts` 与 `APIServer.Users`）构造登录用户；`web/dev/*`、`web/workspace/*` 调 `config.WriteConfigAtomic`、`config.LoadSpec`/`ParseSpec`（只解析，不安装），`entry/runtime_web.go` 调 `config.MergeConfigPaths`。
- **banexg / banta / banstrats**：通过 `exg`（`market.NewMarkets`）和 banexg 能力接口接入；策略仓库使用 `core.Param`（`PNorm` 等）和 `RunPolicyConfig.Def/DefInt`。
- **execution / factor**：`biz/audit` 依赖 `ledger.AccountKey`、`store.CommittedEvent` 与 `fstore.VersionStore`；`config` 的 factor 段由 `config/advanced.go` 校验，编译在 `entry/factor_*`。
- **llm**：`config/llm_models.go` 持有 `LLMModelConfig`、继承解析 `ResolveLLMModels` 与环境变量替换；`config` 不依赖 `llm`（`llm` 反向依赖 `config`）。

## 扩展与修改指南

### 新增配置键

1. 在 `config/types.go` 的 `Config`（或相应嵌套结构、`RunPolicyConfig`）中加字段，带 `yaml` 与 `mapstructure` tag，并在 `schema`/`doc`/`doc_zh` tag 中声明必填、枚举、范围、默认值与说明（见 `config/schema.go` 的语法）。已知键检查、JSON Schema 与 bandoc 键参考表都从这些 tag 派生，不需要另外登记。
2. 若字段是 map 或 list 且希望整块替换（而不是深合并），加入 `config/types.go` 的 `noExtends`。
3. 深拷贝是 `config/clone.go` 的反射遍历，新增字段自动覆盖；只有非导出状态需手写（`RunPolicyConfig.defs`）。
4. 若是密钥、口令，需更新 `(*Config).Desensitize()`（`config/desensitize.go`）与 `redactConfigFields`（`config/spec.go`）。账户凭据已整体覆盖：`Desensitize` 丢弃整个 `prod`/`test`；`EffectiveYAML(true)` 经 `redactAccountCredentials` 遮蔽除 `uid` 外的全部字段及 `extra` 的每个值；Web 侧视图另见 `config.SecretScalar`；Web 设置 YAML（`web/workspace/setup/yaml.go`）遮蔽敏感键名及 `accounts.<name>.(prod|test).extra` 下的每个值。
5. 默认值用 `schema:"default=…"`；需要把 nil 子结构分配出来的用 `init`。接受拼写变体的枚举（如 `markets.<label>.type`）加 `hint`，只作文档与 Schema，由各自的 normalizer 强制。市场、场所、账户绑定相关的跨字段校验写在 `NormalizeMarkets`。
6. 若是高级覆盖（data/execution/accounts/factor），在 `config/advanced.go` 的 `advancedSections`（允许键）与 `advancedRules`（值规则）中登记，并在 `accountExecutionKeys` / `factorPolicyKeys` 中保持一致，同时在 `config/advanced_docs_*.go` 补 `<区块名>.<键>` 的中英文说明。`config/doc_coverage_test.go` 的 `TestEveryConfigKeyIsDocumented` 与 `TestJSONSchemaDescribesEveryProperty` 要求每个结构体键有 `doc`/`doc_zh`、每个高级键有说明，没有例外；改完运行 `UPDATE_CONFIG_DOCS=1 go test ./config -run TestGeneratedConfig` 重新生成 `doc/config.schema.json` 与 bandoc 键参考表。
7. 改完运行 `UPDATE_CONFIG_DOCS=1 go test ./config -run TestGeneratedConfig` 重新生成 `doc/config.schema.json` 与 bandoc 配置指南的键参考表（过期测试会在漏掉时失败），并检查 `DumpYaml` / `HashCode` / `EffectiveYAML` 的输出是否仍可回读（`config/shallow_test.go` 有往返测试）。
8. 删除或改名的键：在 `shallow.go` 的 `removedRootKeys` 写明替代写法，未知键错误会给出最接近的键，用户可见的变化记入 bandoc 升级指南（`bandoc/zh-CN/guide/upgrade_0_4.md`）。

### 新增 CLI 参数

1. 在 `cli/<group>` 里对应命令的 `Options` 加字段并在 `Bind` 绑定（可复用 `cli/cmdkit` 的 flag 组）；要覆盖 YAML 的，字段加到 `config.LoadOptions`。
2. 若需要覆盖 YAML，在 `config/overrides.go` 的 `applyCLIOrigins` 中加分支（记录为 `Kind="cli"`），并在同文件的 `applyArguments` 中同步。
3. 逗号分隔的列表参数（`--pairs`/`--timeframes`）由 `cli/cmdkit` 的 `PairFlags`/`TimeFrameFlags` 拆分后写入 `LoadOptions`。
4. 注意 `ExplicitFlags`：只有显式指定才覆盖 YAML 的零值。

### 新增引擎或策略字段

- 引擎名常量在 `config/policy.go`；`(*Config).validatePolicies` 负责语义校验（引擎合法、ID 唯一、预算、账户），`CheckTimeSeriesOnly` 必须拒绝仅 factor 引擎支持的字段。
- 新字段加在 `RunPolicyConfig`（带 tag）；`policyEngineKeys` 与 `decodePolicy` 决定哪些键只在显式 `engine` 下有意义，`RunPolicyConfig.MarshalYAML` 负责把它们写回。
- 因子键放进 `factorPolicyKeys` 与 `advancedSections`/`advancedRules`。

### 新增 Runtime 状态

- 在 `core.State` 中加私有字段，并配套访问器，锁与其他字段分开、粒度尽量细；构造期固定的设置加 `Option`，不加公开可写字段。
- 只读快照用 `maps.Clone` 返回副本，不要返回内部 map。
- 零值 State 的初始化放进 `EnsureRuntimeMaps()`。
- 不要新增包级可变状态或包级访问函数；状态只挂在 `State` 上并经依赖显式传递。

### 新增时间或价格函数

- 优先接收 `*btime.ClockState` 或 `nowMS` 参数，不要在回测路径读 `btime.UTCStamp()`。
- 价格读写放在 `marketstate.PriceState` 方法上，通过 `MarketState` 注入。

### 新增错误码

- 在 `core/errors.go` 中加常量（沿用分组区间），并在 `init()` 的 `errs.UpdateErrNames` 中注册名称。

### 新增交易所相关逻辑

- 禁止在 banbot 中按交易所名写分支（参见 AGENTS.md）。应在 banexg 适配器补充能力接口或 `Info()` 元数据，banbot 经 `venue.Capability/Require/Supports` 按能力读取。

### 版本与镜像

- 发版：修改 `core/data.go` 的 `Version`，并使用 `git tag`。
- 若 `web/ui` 有变化，需要重新编译前端，并更新 `UIVersion`。程序从 `UIVersion` 对应的 Release 下载 `dist.zip`。重建、冒烟与打包步骤见 [08](08_entry_opt_web_rpc.md)「前端重建与打包」。
- Docker：`docker/base/*.Dockerfile` 的 `go get -u` 与 `git pull` 会拉取最新依赖，修改时注意可复现性。

### 常见易踩坑

- 配置只经 `deps.Config` 快照读取；`config` 包没有保存配置的包级变量，不要新增。
- 没有无参 `GetDataDir`：数据目录由 `ResolveDataDir(--datadir)`（显式值优先于环境变量 `BanDataDir`）解析一次，经 `Spec.DataDir()`/`OpenStorage` 参数传递；回归测试 `config/flag_datadir_test.go`、`orm/storage/flag_datadir_test.go` 固定仅 `--datadir`、`BanDataDir` 为空时各路径使用该目录。
- `colls.ParallelRun` 出错后不再启动新任务，但已启动的任务仍会执行完。
- `GetPriceSafeExpAt` 的过期时间由调用方传入：`marketstate.PriceExpireMS`（60 秒）或 `marketstate.PriceStrictExpireMS`（10 秒），请按调用场景选择。
- **价格新鲜度**（实盘装配 `runtime/runtime_build.go` 调 `SetDecisionBound`，回测与回放不设上限）：

| 用途 | 规则 |
|---|---|
| 决策（下单定量、保证金、风控、止损触发、用于定量的权益） | 价格表任何读取最多 5 分钟旧（调用方要求更严的照旧，如 60 秒）；场所报价沿用自身 TTL；没有可用价格即失败关闭：权益按尘埃值、可用 0、调仓中止、入场拒绝、止损不按价格 0 触发 |
| 展示 | 可用旧价（`LastKnownAt`/`LastKnownCcyAt`），必须带时间戳：估值 `stale` + `price_at_ms`，订单 `cur_price_ms`，余额行 `price_ms` |

  时间戳取场所成交/行情时间（早于接收时间时），K 线收盘价记 bar 结束时间；哪些 `banexg` 适配器没有场所时间见 banexg `docs/upgrading.md`。
- 币种价格 1 只属于 `PriceState` 的平价币种（`base_currency` 与 `pegged_currencies`）；`base_currency: CNY` 的账户里 USD 不是 1，`base_currency: USDT` 的账户里 USDC 需要写入 `pegged_currencies` 才按 1 计。`core.IsFiat` 仅用于判定币种代码是不是 ISO 4217 法币，不产生价格。
- **`*errs.Error` 转 `error` 的 typed-nil 门禁**（`scripts/typednil_test.go`，根目录运行 `go test ./scripts/ -run TestNoUnguardedErrsErrorToError -count=1`）：banexg 的 `*errs.Error` 为 nil 指针时转成 `error` 接口是非 nil，会把「成功」变成「失败」（如 `func() error` 里 `return session.Start()`）。门禁一次性对整个模块做类型检查，凡静态类型 `*errs.Error` 的值未经 nil 守卫流入静态类型 `error` 的位置即失败；检查的种类为 assign、assign-tuple、return、return-tuple、var、var-tuple、field、send，不检查调用实参；`if x != nil` / `x == nil` 的 else 内对 `x` 的返回、直接的 `errs.New*(...)` 调用视为已守卫。修复优先（`if e := f(); e != nil { return e }; return nil`）；确认已被检查器看不到的方式守卫时，才加入 `typedNilAllowlist`（`文件|所在函数|种类: 表达式文本` → 理由，不含行号）。白名单里不再命中的条目同样使门禁失败，修好或改名后须删除。`testing.Short()` 时跳过；构建不通过的包会被跳过（只记日志），所以门禁只覆盖当前能编译的包。

## 已知限制与设计取舍

- `${VAR}` 只对字符串值展开，注释和键里的 `$` 不受影响；含字面 `${` 的值写 `$${`。各入口的展开策略与例外（`config-upgrade`、检视服务文件）见 §1.1。
- 进程级状态清单见「进程与运行时」：`core.SysLang`、版本常量、语言消息表等；熔断开关、进程登记、脚本接线、BanIO 连接、数据/策略目录都不是包级状态（熔断开关、进程登记与脚本接线由 `entry.Root` 持有，BanIO 连接由创建者持有，目录只读环境变量）；`orm` 没有进程级默认配置与默认存储。
- `State.Mode()/IsLive()/IsBacktest()/IsReal()` 与 `ParallelOnBar()/ConcurNum()/NumTaCache()` 是供热路径直接读取的私有字段，读取不加锁，只在构造期（Option）或装配期 setter 写入。
- `scripts/china.py` 的 tushare token 从环境变量 `TUSHARE_TOKEN` 读取，端点可用 `TUSHARE_HTTP_URL` 覆盖，密钥不得写入代码库。
- `cmd/orderinspect` 为一次性排查工具，不属于正式功能。
