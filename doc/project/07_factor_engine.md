# 07 因子引擎（factor/）模块介绍

> 读者：要修改、增删 `factor/` 功能的开发者或 AI。
> 依据：当前工作区源码（非测试 `.go`，不含 `lab/` 研究工具箱）。文档按源码分组整理，修改前请以源码为准。
> 配套阅读：用户指南在 `bandoc/*/guide/factor.md`（含组合与持仓生命周期、实盘）与 `statarb.md`；`doc/factor_expression_guide.md`（构建与使用）、`doc/factor_indicators.md`（指标参考）、`doc/factor_research_extensions.md`（研究扩展）。表达式架构原理见本章“关键流程 13”。

## 定位与职责

`factor/` 是截面因子与多因子组合策略的计算与装配内核，同时承载统计套利（配对）与研究基础设施。它把“因子定义”变成可复用的计算计划，在回测、回放、实盘三种场景下按同一套语义计算因子值，再经组合策略（portfolio policy）生成目标持仓，最后交给账户/执行层落地。

核心边界：

- **计算内核**（`factor/core`，包名 `fcore`）：节点 DAG、编译为 `Plan`、增量 `Session`、整段 `Batch`、截面算子、技术指标、快照冻结、旁路输入叶子、决策轮次屏障。除 factor 内的 `factor/store` 外只依赖标准库、`banta`、`orm`、`data/sector`、`internal/registry`、`pkg/stats`、`pkg/stats/risk`。
- **版本存储**（`factor/store`，`fstore`）：`VersionRecord`/`VersionStore`/`RecordHasher`/`ContentHash`，最底层。
- **外部输入与面板**（`factor/inputs`〔`finputs`〕、`factor/panel`〔`fpanel`〕）：基本面加载与成分/滚动宇宙；日频物化面板。
- **组合**（`factor/portfolio`，`fportfolio`）：`TargetPortfolio`、`PortfolioSpec`、生命周期策略管线、分配与约束。
- **历史输入**（`factor/input`，`finput`）与**账户接纳**（`factor/account`，`faccount`）：从 runner 拆出的输入与 sink。
- **统计套利策略**（`factor/strategies/statarb`，`fstatarb`）：配对/篮子/残差套利 builder，依赖 `runner`。
- **表达式前端**（`factor/expr`）：受限算术语法 → 原生 `fcore.Node`。不查库、不下单、不执行任意代码。
- **回测账本**（`factor/backtest`）：数量型账本 `Book`，支持权重模式与绝对数量分配（allocation）两条执行路径。
- **研究**（`factor/research`）：标签、IC 合成、诊断、实验台账、模型训练与发布、风险优化、生命周期统计。
- **运行装配**（`factor/runner`）：回放 `Run`、实盘 `Live`、决策引擎、`Config`/`Result`/`Sink`、显式 `Registry`、组合策略运行时。输入与账户接纳分别在 `factor/input`、`factor/account`；factor 内 `runner` 只被 `statarb` 与 `runnertest` import（`entry`/`runtime`/`web` 等装配层可直接 import）。
- **统计内核**（`factor/stat`）：生产路径调用的数值原语：协整与配对（`Johansen`、`EngleGranger`、`FitOU`、`KalmanPair`）、价差估计器与带状/Copula 交易器、`FitPCA`、`FactorNeutralWeights`、随机森林。不依赖 `factor/core`。
- **风险与组合分配**（`pkg/stats/risk`，顶层包）：协方差估计（样本/收缩/对角/Ledoit-Wolf、`CovarianceStream`）、Cholesky/求解（小矩阵标量核，N≥256 用 gonum）、`LeastSquares`、`Allocator` 接口与 `NewAllocators()` 注册表（`min-variance`、`mean-variance`、`erc`/`risk-parity`、`hrp`）、有约束投影梯度优化器 `Optimize`。`factor/core`、`factor/portfolio`、`factor/research`、`factor/stat`、`factor/runner` 共用这一份实现。
- **研究工具箱**（`lab/afml`、`lab/chan`）：AFML 与 Chan 系列、期权、订单流、Vidyamurthy 等研究用函数（索引见 `lab/README.md`）。不被任何生产包 import，由 `internal/archtest` 的 `TestLabIsolated` 强制。

不负责：数据采集与数据库写入（由 `orm`/数据源层完成）、交易所对接（由 `banexg`/`execution` 层完成，见 AGENTS.md 开发规约）、配置文件的 YAML 解析（由 `entry/` 完成）。

## 目录/文件地图

### factor/ 分层概览

依赖方向由 `internal/archtest/layers_test.go` 的 `TestFactorLayering`（表 `factorMayImport`）强制，分层概览见本章末「与其他模块的交互边界」下的依赖方向段：`store ← core ← {inputs, portfolio, input}`；`panel` 依赖 `core`+`inputs`；`backtest` 依赖 `portfolio`；`account` 依赖 `portfolio`/`research`/`backtest`；`runner` 依赖以上全部；`strategies/statarb` 依赖 `runner`。`runner` 只被 `statarb` 与 `runnertest` import。内置加密赛道字典在 `data/sector`（包 `sector`：`Crypto`/`CryptoCode`/`NormalizeBase`/`Name*`/`Code*`），引擎只在未配置成分赛道体系时把它当默认分类。

### factor/store（fstore，最底层）

`VersionRecord`/`VersionStore`/`RecordHasher` 与内容哈希；`hash.go` 的 `ContentHash`/`CloneValues`（类型头映射固定，计划哈希、快照 ID、回放摘要逐位稳定）。不依赖其他 factor 包。

| 文件 | 作用 |
|---|---|
| `hash.go` | `ContentHash`（按位哈希，`-0` 与 `+0` 不同；唯一编码器 `appendCanonical`（`append*` 原语写入 `[]byte`，无 fmt），`map[string]any` 与 `VersionRecord` 按类型分派到 `RecordHasher` 的专用追加器，其余走反射，三者共用同一套写入原语；类型头映射固定，哈希字节稳定）、`CloneValues`（标量行直接拷贝 map，其余走反射深拷贝） |
| `version_store.go` | `VersionStore`：有界内存分片；`Export`（gob + `os.Link` 原子发布）、`OpenVersionStore(path)` 与 `ReadVersionStore(reader)`（校验 hash；后者由调用方决定如何打开文件，如经 `fsroot`） |
| `record_hash.go` | `RecordHasher`：`VersionRecord` 按布局缓存直接追加 canonical 字节再 sha256，摘要与 `ContentHash(record)` 逐位相同（回放 `InputDigest` 逐记录折入的就是它；`appendCanonical` 遇到 `VersionRecord`/`map[string]any` 时调用 `appendRecord`/`appendValues`，同一份键序缓存与标量编码，不存在第二套实现）。键序按键集缓存。Values 中的非标量（嵌套 map/slice、`int32` 等）只对该值走反射编码，记录外壳与其余标量仍在快路径。`VersionRecord`/`orm.DataSeries` 字段布局与预期不符，或记录带 `Ins`/`Adj`/私有聚合缓存时才整条退回反射路径——结果不变且仍是唯一正确口径，故没有做成“拒绝”（持久化记录与扩展字段必须可哈希）；`TestRecordHasherMatchesLegacy` 对照反射实现并断言快路径仍启用 |
| `version_store.go`（接管/浅复制） | `CloneVersionRecord` 深复制；`AdoptVersionRecord` 校验身份并去掉运行时对象，标量 Values 按引用接管（调用方独占该 map），否则深复制，返回是否全标量；`CloneScalarRecord` 对已接管的全标量记录用 `maps.Clone` 复制 |

### factor/core（fcore，计算内核）

节点 DAG、`Plan`、`Session`、`Batch`、算子注册表、技术指标、`Snapshot`、`SideInputs`、`FinSet`/成分/陈旧/赛道叶子节点、`RoundBarrier`。factor 内只依赖 `factor/store`（`TestFactorLayering`），其余依赖为标准库、`banta`、`orm`、`data/sector`、`internal/registry`、`pkg/stats`、`pkg/stats/risk`；不依赖 `portfolio`/`inputs`/`panel`。`RoundBarrier` 留在 core，因为它提交 `Session` 的 fork。共享测试夹具在 `factor/core/coretest`。

| 文件 | 作用 |
|---|---|
| `dag.go` | `NodeSpec`/`Node`/`Builder`/`Stage`；`Compile` 生成 `Plan`（循环检测、按作用域周期校验、拓扑排序、`StageTS`/`StageCS` 分阶段拓扑划分、公共子表达式去重、跨阶段与跨周期 warmup/retention 推导、`Inputs()`/`ScopedInputs()`/`ReferenceSymbols()`） |
| `mtf_ref.go` | 真多周期源级求值（`AsOfNode`/`SubTF`/`SubTFContext`，源周期子图仅在新闭合 bar `barEnd <= GridTime` 到达时推进时序窗口再因果 `AsOf` 投影至目标周期，含可选 `MaxAge` 超龄判定）与特定参考标的广播（`RefAssetField`/`AsOfRefAssetField`、`Snapshot.ResolveSymbolSID`/`RefNumeric`、`ScopedInputSpec`） |
| `session.go` | 有状态增量计算 `Session`（`NewSession`、`Warmup`、`Evaluate`、`fork`/`commit`，按 `Plan` 拓扑阶段与子周期状态槽交替推进逐资产时序与截面状态）；`Frame` |
| `batch.go` / `batch_span.go` | `Plan.Batch` 整段历史计算；按拓扑阶段交替求值。节点列是稠密 slab（`batchGrid`：每节点一块 `[]Numeric`，时刻 t 占 `[off[t], off[t+1])`，按该时刻排序活跃集中的 SID 位置索引，与 Session 单轮列同形）。`StageTS` 对每个标的连续活跃区间（`sidSpan`）把依赖列 gather 成连续输入，叶子读快照、逐点/自定义逐行求值、技术指标按完整有效元组压缩后调用节点绑定的 `BatchFn`（`banta/tav`）再还原到逻辑网格、窗口算子直接调用 `BatchFn`；算子没有 `Batch` 覆盖时 `replaySpan` 以同一 `Step` 核逐步重放（与 Session 逐位一致）；子周期节点只在闭合 bar 步上求值再前向填充。`StageCS` 把各节点 slab 的时刻视图绑定到 `roundColumns` 后直接调用 `crossSection`；输出 Frame 时才 materialize 为 map |
| `value.go` | `Numeric`（值 + `Validity`；`Validity` 为 `uint8` 枚举，`String`/`MarshalText`/`UnmarshalText` 输出原名称 `valid/missing/null/not-numeric/non-finite/warmup/stale`，零值为空串；持久化、哈希与 JSON 只见名称，`Numeric` 16 字节无指针）、`Number()` |
| `opdef.go` / `opdef_expr.go` / `ops_core.go` | 算子注册表：`OpDef` 是算子的唯一声明——`Name`/`Kind`（`OpPointwise`/`OpTechnical`/`OpWindow`/`OpCrossSection`/`OpGroup`）/`Arity`/`Params []ParamDef`（参数名与 `ParamKind`）/`MinPeriod`/`Lookback`/`Check`，求值核 `Bind`（逐点）或 `Step`+可选 `Batch`（指标与窗口算子，`Step(spec)` 在 Compile 时把参数解析成闭包），以及表达式前端声明 `Expr *ExprDef`（调用名与别名、节点参数个数、kline 简写字段、数值参数规格与按参数个数的变体、`Build`、帮助文本）。`RegisterOp` 在 init 注册并建立表达式名索引；`validateNode`、`Compile` 的 warmup/retention、`bindNode` 都只读注册表，`bindNode` 把节点绑定为 `nodeKind` 与 `step`/`batch`/`bound`，`evaluateTS` 无算子名比较。`ops_core.go` 注册逐点/窗口（`lag`/`return`/`ema`/`stddev`）/截面/分组算子；`LookupExpr`/`ExprCatalog`/`ExprNames` 是 `expr` 的名称白名单与帮助来源，`RegisterExprForm` 为前端自行解析的特殊形式（`field`、`mtf.asof`、`fin.*`、`member`、`group.*` 等）登记名称与帮助 |
| `columns.go` | 单轮稠密列 `roundColumns`（按排序后的活跃 SID 位置索引的 `[]Numeric`，slab 由 Session 持有并跨轮复用；Batch 通过 `bind` 把外部 slab 视图挂到列槽，`alloc` 优先返回已挂列）、`opScratch`（CS 排序缓冲）；`Frame` 边界才 materialize 为 `map[int32]Numeric`，warmup 不生成 Frame |
| `pointwise.go` | 逐点算子 builder：算术、`sign`、`clip`、比较（`gt`/`ge`/`lt`/`le`）与条件选择 `where`（`cond` 有效时仅要求被选中的分支有效） |
| `operators.go` | 截面算子：rank、pct-rank（`[0, 1]` 归一化，`M == 1` 为 `0.5`）、zscore、robust-zscore、winsorize、quantile、cs-mean / cs-sum（全池算术均值 / 求和截面广播）、group 系列、residual |
| `sectors.go` | 赛道节点与算子；默认分类字典来自 `data/sector`（`sector.NormalizeBase`、`sector.Crypto`、`sector.CryptoCode`：`L1`/`L2`/`DeFi`/`AI_DePin`/`Meme`/`Gaming`/`Infra`/`Other`）、只对加密品种分类：`SnapshotSpec.Assets`（sid → 资产类别，不进快照内容哈希，由 `entry` 的存储装配与实盘合并填入）声明了非 crypto 类别的 sid，`sector-code` 输出 `Missing` 而不是归入 `Other`；未声明类别的 sid 仍按字典；零外部表赛道节点与中性化算子（`SectorCode`、`SectorDemean`、`SectorZScore`）及连续指标动态分位桶组内算子（`QuantileGroupDemean`、`QuantileGroupZScore`、`QuantileGroupRank`、`QuantileGroupPctRank`） |
| `indicators_registry.go` / `indicators_ma.go` / `indicators_momentum.go` / `indicators_trend.go` / `indicators_volatility.go` / `indicators_volume.go` / `indicators_rolling.go` / `indicators_state.go` / `rolling.go` | 技术指标与滚动统计按族分文件：每个文件同时放 Go builder 与 `RegisterOp(OpDef{...})`（契约、`Step` 增量核、`Batch` 向量化核、`Expr` 表达式形式），新增指标只改一处。`indicators_registry.go` 放共用的参数/字段声明与 `stepOf`/`batchOf`/`periodExpr` 助手，`indicators_state.go` 放需要 `DupMore` 的有状态核（RSI/DMI/SAR/ADOSC）。覆盖均线与自适应滤波（`SMA`/`RMA`/`WMA`/`DecayLinear`/`DEMA`/`TEMA`/`HMA`/`KAMA`/`KAMABy`/`ALMA`/`TRIMA`/`ER`/`Kalman1D`/`Hurst`）、趋势/方向/通道（`TR`/`ATR`/`NATR`/`ADX`/`PlusDI`/`MinusDI`/`DMI`/`CHOP`/`Aroon*`/`Vortex*`/`Donchian*`/`Keltner*`/`Supertrend`/`SupertrendDir`/`SAR`/`STC`/`IchimokuConversion`/`IchimokuBase`/`MACD*`/`BBands*`）、动量/成交量/原生订单流（`RSI`/`ROC`/`MOM`/`CCI`/`Stoch`/`WillR`/`OBV`/`MFI`/`CMF`/`ADL`/`ChaikinOsc`(`ADOSC`)/`VWMA`/`VolumeDelta`/`CVD`/`RollingCVD`/`TakerBuyRatio`/`Highest`/`Lowest`）、OHLC 极值波动率估计（`ParkinsonVol`/`GarmanKlassVol`/`YangZhangVol`）及时序滚动统计（`ts-corr`/`ts-cov`/`ts-beta`/`ts-sum`/`ts-product`/`ts-rank`/`ts-zscore`/`ts-argmax`/`ts-argmin`/`ts-skew`/`ts-kurt`/`ts-slope`/`ts-rsquare`）；`ops_property_test.go` 对注册表中全部指标/窗口算子断言 Session 增量 == Batch 向量化 == Step 重放 |
| `snapshot.go` | `Universe`、`SnapshotSpec`、`Freeze` 冻结输入（PIT 视图）、`Requirement`/`StreamKey`/`SnapshotStatus`（含 `InvalidRows`） |
| `grid_clock.go` | `GridClock`：决策网格的唯一规则（会话日历的 bar 结束时刻或 UTC 倍数），回放、实盘、共享实盘源共用 |
| `side_inputs.go` | 旁路时点输入：`SideInputs{Fin, Membership}`、`Session.SetSideInputs`、`Plan.BatchWith`；`Validity` 新状态 `Stale`（值存在但超过节点允许的陈旧度）；编译期 `compileSideMeta`（旁路叶子只在决策网格采样，禁止出现在 `AsOfNode` 子周期作用域内）；Session 每网格 `sessionSide.begin` 推进游标，`fork`/`commit` 随候选会话复制与提交 |
| `fin_input.go` | 基本面叶子 `Fin(statement, period, field, tf, maxAgeMS)` / `FinSourceField`（算子 `fin-field`，`Field` 为 `name[@prev\|yoy\|growth\|yoy_growth]`，元字段 `period_end`/`pub_ms`/`age_ms`）；`Plan.FinInputs()` 汇总每个报表视图需要的字段；`FinSet`（不可变时间线集合）、`FinSource` 接口（`FinStore`、`FinLoader`/`LoadFinSet` 在 `factor/inputs`）；逐标的游标状态 `finAssetState` 与取值 `finValue` |
| `membership_input.go` | 成分输入 `MembershipSource`（`*refdata.MembershipIndex` 满足）；布尔叶子 `Member`/`IndexMember`/`FlagMember`（后两者接受裸代码或规范 id）；可选能力 `groupCatalog`（`HasGroup`/`HasGroupPrefix`，`*refdata.MembershipIndex` 满足）与 `Plan.checkMembershipGroups`：每个成分源首次求值时（`checkSideInputs` 按源缓存结果，所有会话、批量与实盘共用）计划读取的组或行业体系在成分库中不存在则报错；按分类体系的行业组算子 `SectorDemeanBy`/`SectorZScoreBy`/`SectorRankBy`/`SectorPctRankBy` |
| `stale.go` | 混合日历的陈旧标记：`StaleFlag`（as-of 流在当前决策区间内没有新 bar 时为 1）与 `Fresh`（被标记时输出 `Stale`） |
| `barrier.go` | `RoundBarrier`：一个决策轮的 Begin(parent ctx，轮次 ctx 派生自它)/Observe/Freeze/Compute/Cancel/Stop |

### factor/inputs（finputs，外部输入）

| 文件 | 作用 |
|---|---|
| `universe_rolling.go` | `RollingUniverseConfig`、`NormalizeRollingUniverseConfig`、`RollingUniverseSelector`：按时点（PIT）滚动成交额排名与最短上市天数筛选，定时重组 `Universe.Investable` |
| `fin_load.go` | `FinLoader`/`FinLoaderFunc`、`LoadFinSet`、`FinStore`（`Reload` 后原子替换 `fcore.FinSet`）、`FinWindow` |
| `membership_filter.go` | `MembershipFilter`/`MembershipUniverse`：按成分关系过滤/重组 `Universe` |

### factor/panel（fpanel，日频物化面板）

依赖 `core` 与 `inputs`。

| 文件 | 作用 |
|---|---|
| `panel.go` / `panel_fin.go` / `panel_cs.go` | 日频物化面板：`PanelGrid`（参考日历的交易日 × 收盘时刻）、`Panel`/`PanelChunk`（按参考日历自然年分块的 dates × sids `float64` 矩阵 + 陈旧位图）、`AlignBars`（跨日历按 bar END 对齐）、`PanelFromFrames`；`PanelStore.FinPanel`（游标扫描构建、内存 LRU + 可选磁盘 gob 缓存、按发布窗口指纹失效）与 `BuildFinPanel`；面板截面算子 `PanelRank`/`PanelPctRank`/`PanelZScore`/`PanelGroup*`、`MembershipGroups`/`MembershipPanel`、`Fresh`/`Where`/`PanelMap2` |

### factor/portfolio（fportfolio，组合与生命周期）

`TargetPortfolio`、`PortfolioSpec`/`PortfolioPolicy` 管线（`lifecycle-v1`）、分配、约束、cohort、风险分配、`FullZeroOmissions`。依赖 `core`；不被 `core` 依赖。

| 文件 | 作用 |
|---|---|
| `allocation.go` | `PortfolioTarget`、`Allocation`；十进制精确数量运算（`big.Rat`）、默认量子 1e-18 |
| `portfolio.go` | `PortfolioSpec`、`FrozenBudget`、`TargetPortfolio`（Full/Patch 生效目标）、`TopBottomK*` / `ScoreGate`（含 `long_min_score`/`short_max_score` 绝对分数门控与 `unfilled_slot_policy`）、`ExposureScales` 与保留输出列判定（`IsExposureScaleOutput`/`IsRiskOutput`/`IsReservedOutput`） |
| `policy.go` | `LifecyclePolicy`、`lifeRound`（单次 `Propose` 的工作集）与 `Propose` 编排：`normalizeContext`→`openState`→`syncLifecycle`→`evaluateStops`→（cohort 分派 \| `proposeLifecycle`：选股→分配→持仓/过渡→调仓混合→约束→漂移缓冲→写回→`finish`）；只做编排，各阶段在下列文件 |
| `policy_types.go` / `policy_state.go` / `policy_schedule.go` | 证据与上下文类型（`PortfolioContext`、`PositionEvidence`…）、`LifecycleState`/`AssetLifecycle`/`PortfolioCohort`；checkpoint 编解码、`openState`/`syncLifecycle`/`adoptPosition`/`evaluateStops`/`recordTargets`、`finish`、`AssetForgetter`/`ForgetAssets`；调仓调度 `RebalanceDue` |
| `policy_selector.go` | `Selector` 注册表（`score`＝`SelectPortfolioScoreCooldown`、`ideal`＝外部给定目标；按 `PortfolioContext.Ideal` 择一，风险轮不选股）、`allocateDesired`（分配→`applyRetention`→成员变化时重分配）与 `applyRetention`（排名保留/dropout） |
| `policy_allocator.go` | `Allocator` 注册表（键＝`Allocation.Method`：`equal`/`score`/`inverse-volatility`/`vol-target`/`fixed-notional`/`erc`/`hrp`/`min-variance`/`mean-variance`，`risk-parity` 为 `erc` 别名，未知名报错）与 `AllocateSelectedContext`（多空预算、冷现金、`asset_cap`） |
| `policy_stops.go` | `StopRule` 注册表（`stop-loss`、`trailing-stop`，按注册序首个命中生效）与 `evaluateAssetStop`（先推进有利极值，再逐规则判定，基于 `BarClose`/`BarHigh`/`BarLow`） |
| `policy_transition.go` | `Transition` 注册表（键＝`Transition.Mode`：`direct`/`target-step`/`linear-exit`/`geometric`；`Retire` 处理被淘汰且已过最短持有的持仓，`Blend` 在调仓轮混合目标）与 `applyHolding`（强制退出、风险回夹、再入选、最短持有保护） |
| `policy_config.go` | 组合策略 JSON/YAML 配置结构（Rebalance/Selection/Holding/Transition/Allocation，含 `drift_threshold`、`stop_loss_pct`/`trailing_stop_pct`/`cooldown_bars`、`erc`/`risk-parity`/`hrp`/`min-variance`/`mean-variance` 及风险窗口/收缩/厌恶/列名字段）与 `NormalizePortfolioPolicyConfig` |
| `policy_cohort.go` | cohort 模式（`cohortProposers` 注册表，键 `cohort`，整轮替代 `proposeLifecycle`）：批次创建、成交对账、过期与内部转移 |
| `zero_omissions.go` | `FullZeroOmissions`：标的退出执行成员后无需新报价的合成清零声明（显式目标保留，调用方仍须核对已平仓结算证据） |
| `policy_constraints.go` | `Constraint` 注册表（按注册序：`visible-inputs`、`asset-cap`、`side-budget`、`group-cap`、`net-beta-cap`、`capital-limit`、`turnover`；`ConstraintState.Scale` 统一缩放与记录原因；换手限制后以 `turnover=0` 重跑全部约束）、保留 `allocateRemainder`、漂移缓冲 `applyDriftThreshold` |
| `policy_selection.go` / `policy_risk_alloc.go` | 分数排序与多空选股 `SelectPortfolioScoreCooldown`、`AllocateSelected`；`pkg/stats/risk` 分配器调用（ERC/HRP/最小方差/均值方差）、协方差收缩与预热回退 |

### factor/expr（表达式前端）

| 文件 | 作用 |
|---|---|
| `help.go` | `Catalog`/`HelpMarkdown`：由 `fcore` 算子注册表生成函数目录与帮助文本 |
| `parser.go` | 适配 `pkg/exprlang`：`parse` 以本包上限（maxText/maxNodes/maxDepth）调用共享解析器并把字节偏移转成 `path:行:列`；定义上限常量（含 maxDefinitions） |
| `compile.go` | `Spec`/`Binding`/`compiler`；名称绑定、参数检查（常量折叠用 `exprlang.Const`）、`lower` 为 `fcore.Node`（二元算子表 `binaryBuilders` 只含 `+ - * / > < >= <=`；前端同样解析的 `^ == != && || !` 与带引号符号在此以明确错误拒绝）；每个定义先单独 `fcore.Compile` 校验，再整体编译 |
| `mtf_ref.go` | `mtf.asof`/`asof_tf` 源周期作用域切换（内部字段、常量、`lets` 与 `ts.*` 自动绑定至源周期）及 `ref.field` 特定参考标的字段解析 |
| `sectors.go` | 内置赛道中性化与动态分位桶表达式下降（`compiler.sectorOrQuantileCall`：`sector_code()`、`cs.sector_demean`/`cs.sector_zscore`、`group.sector_demean`/`group.sector_zscore`、`group.demean(x, sector)`/`group.zscore(x, sector)`、`group.quantile_{demean,zscore,rank,pct_rank}`） |
| `diagnose.go` | 带位置的诊断：`Diagnostic{Severity,Code,Path,Line,Column,Message}`（也是编译器返回的 `error`，文本仍为 `path:line:col: message`）、进程内公开入口 `Diagnose(spec)`（首个错误或 `unknown_field` 警告）、`KnownFields(source)`（内置列清单：kline 取各 `orm.BarFamilies()` 列的并集，另有 mark/index/premium kline、open_interest、funding_rate）；`fcore.ExprHelp` 另带结构化调用形状 `Inputs`/`ParamNames`/`ParamKinds`（前端自行下降的形式 `Inputs` = -1），由 `tool expr-catalog` 输出 |
| `side.go` | 基本面、成分与陈旧度语法下降（`compiler.sideCall`/`finReference`）：`fin_<表>.[视图.]字段`、`fin.prev/yoy/growth/yoy_growth/asof/field`、`member`/`in_index`/`has_flag`（`expr.groupArg`/`membershipGroupArg` 校验：`member` 只收规范组 id，`in_index`/`has_flag` 收裸代码或本类规范 id，其他前缀、空代码、含 `:` 的代码编译报错）、`group.*(x, sector("体系"))`、`stale(alias)`/`fresh(x, alias)`；绑定别名 `fin` 与 `fin_*` 表名保留 |

### factor/backtest（回测账本）

| 文件 | 作用 |
|---|---|
| `book.go` | `Book`：持有 `ledger.Sleeve`（float64 快速账本，`Book.Ledger()` 以 `ledger.Ledger` 暴露）加回放状态（上一目标、策略检查点、首笔成交、终局清算）；`Mark`/`ApplyFunding`/`Liquidate` 转调 sleeve，权重目标执行（`Execute`）与免调仓权重漂移缓冲（`Book.SetDriftThreshold`/`Book.withinDriftBand`）在此；现金/数量/标记/费用/资金费/滑点/现货守卫与所有资金费、PIT、爆仓规则都在 `execution/ledger/ledger_*.go`（06 文档） |
| `pit.go` | `Book.SetFundingApr`（转调 `ledger.Sleeve`，规则实现于 `execution/ledger/ledger_funding.go`：近似资金费，BtFeatureLevel 13 起按账户整体净多头名义额计：`max(0, Σ多头名义额 − Σ空头名义额) × 年化% × 两次标记间隔`，净空头为 0 不付不收；按计费步（`Mark` 的 `now`，同一批价格）归并，不按各品种的报价时间 `AtMS`：各品种逐个标记，各自带符号项〔多头为正、空头为负，各按自己的间隔加权〕累加后对 0 取下限，现金随累加增量扣减，该步结束后即净额，与标记顺序无关；步内报价时间错位仍抵消；持仓腿在该步缺 bar 时，只要账本持有空头，`Settle` 就以其最后有效价的名义额补上该步的项并记 `billed`，该腿下次标记不再重复计这段时间；没有空头的账本不补项，每条多头腿仍在自己的标记点按自己的间隔计；`SettleFunding` 在读写现金/持仓的入口与下一步开始时调用；资金费只记账户级（`AttributionReport.Funding`），不进品种的 `Costs`/`Net`，品种 `Net` 合计 = NAV 变动 + `Funding`；单次最多计 3 天，记入 `State.Funding` 并扣现金，配置键 `manifest.costs.funding_apr`）、`Book.NeverSeenAll`（标的从未有标记/持仓，可安全剔除）、`Book.ExitAtLastMark`（宇宙剔除标的按最后标记价平仓，记账在 `Sleeve.ExitAtLastMark`，含费用、滑点与 `SetPITDelistPenaltyBps` 的退市惩罚）、`Book.ForgetPolicyAssets`（lifecycle policy 清洗被剔标的状态）、包级函数 `DropTargets`（从目标组合移除被剔标的） |
| `attribution.go` | 多空腿/逐标的归因累加器（`Book.EnableAttribution`、`SampleExposure`、`Attribution`）：只在价格变动点累加，不读写账本数值 |
| `policy.go` | 绝对数量分配执行（`ExecuteAllocation`）、`PolicyEvidence`、`RestorePolicy`、`AcceptProposal` |
| `terminal.go` | 终止结算与终止标的报价豁免（`ApplyTerminalSettlement`） |

### factor/screen（选股漏斗）

| 文件 | 作用 |
|---|---|
| `screen.go` | 纯函数包，不依赖运行时：`Definition{Steps[]{Name,Expr}, Rank{Expr,Order}, Top, Detail}`（`run_policy[].factor.screen`）、`Validate`（名称 `^[a-z][a-z0-9_]{0,31}$`、`rank` 保留、至多 `MaxSteps` = 32 步、`rank` 与 `top` 同现、`order` 为 asc/desc）、`Outputs`/`Columns`（计划列 `screen_<名称>` 与 `screen_rank`）、`Apply(def, frame, candidates) Report`。条件步保留“取值有效且 > 0”的品种，取值无效的计入 `invalid`；排名步按取值排序（并列按 sid）后取前 `Top`。`Report{schema_version,decision_time,steps[]{name,kind,expr,remaining,dropped,invalid,sids?},selected}`，`kind` 为 `candidates`/`filter`/`rank`，`sids` 仅 `Detail` 时输出；`DiagnosticCode` = `screen-funnel`。 |

接入：`runner.DecisionConfig.Screen`（`decision.go` 的 `screenedExpressions` 把漏斗各步并入克隆的 `expr.Spec` 输出，与用户输出重名为错误；默认合成列不含 `screen_*`）；`decisionEngine.buildPortfolio` 是回放与实盘共用的唯一入口，`screen == nil` 时只多一次空指针判断，否则 `applyScreen` 把 `Investable`/`Tradable` 收窄为选中的品种（宇宙版本不变）并追加 `screen-funnel` 诊断（Detail 为 JSON 的 `Report`）。配置键 `screen`/`steps`/`rank`/`top`/`detail`/`expr`/`order` 在 `config/advanced.go` 校验。漏斗只服务因子策略，不是 goods 的 `markets.<标签>.universe` 生成器。预览（`entry/factor_screen.go`）与运行共用同一编译与评估，所以逐决策选出同一批品种（`TestScreenPreviewEqualsTheRun`）。

### factor/research（研究）

| 文件 | 作用 |
|---|---|
| `analysis.go` | 单因子分析结果 `Analysis`/`StrategyAnalysis`（`BuildStrategyAnalysis`、`AnalysisSchemaVersion`，见「核心类型与接口」；`Analysis.Issues` 为运行问题列表，`Analysis.Incomplete` 为各策略输入快照不完整的决策汇总）；`AnalysisQuantiles`（默认 5）与 `MaxAnalysisQuantiles`（50） |
| `analysis_events.go` | `AnalyzeEvaluationEvents`：从运行目录事件流（`evaluation`、`run-completed`）构建 `Analysis` |
| `icstats.go` | `ICStats`：每个标签的 IC / Rank IC 序列的 HAC（Newey-West，Bartlett 权重）显著性、有效样本数、偏度峰度，以及 `adjustICStats` 的 Benjamini-Hochberg 校正 |
| `layered.go` | 分层分位组合回测：`LayerBook`（评估间保存各列各标签的漂移持仓）、`LayerSection`（每次调仓一条，写入报告）、`LayeredBacktest`/`LayerStats`（`buildLayers` 汇总净值与绩效） |
| `decay.go` | 延迟衰减：`LaggedColumns`/`LagIC`、`lagICs`/`lagAutocorrelations`（逐决策）、`DecayAnalysis`（`buildDecay`）与指数拟合 `fitHalfLife` |
| `groups.go` | 分组拆分：`groupMetrics`（逐决策，含对全截面 Pearson IC 的精确可加贡献）、`GroupAnalysis`（`buildGroups`） |
| `redundancy.go` | `buildRedundancy`：按 \|平均截面相关\| 完全连接聚类，只输出报告 |
| `factor_returns.go` | `factorReturnSections`（逐决策的多因子截面回归）与 `FactorReturnAnalysis`（`buildFactorReturns`，Fama-MacBeth 式时间序列汇总） |
| `experiment.go` | `Trial`/`TrialLedger`（经 `internal/trial` 的 JSONL 追加 + fsync，打开时严格拒绝未结尾的记录；`Records()`/`Trial.Record()` 转成与 opt `trials.jsonl` 相同的 `trial.Record`：窗口→`start_ms/end_ms`、`Parameters`→`params`、`Metrics`→`metrics.extra`、`OutOfSample`→`out_of_sample`，试验视图可统一读取）、`CompareTrials`、`SelectParameters`/`ResolveParameters`（按 AvailableAt 做 PIT 选择）、`ResearchCache`、`FactorRegistry`（`NewFactorRegistry`，`internal/registry` 值，重复名报错）、随机基线 |
| `rundir.go` | 因子运行目录清单 `RunManifest`（`run-manifest.json`，`RunDirSchemaVersion` = 1，`kind` = `factor_run`，`command`/`status`/`strategies`/`artifacts[{role,path}]`，role 见 `Role*`）：`BuildRunManifest` 按目录根的文件名索引已存在的产物，`ReadRunManifest` 拒绝未知版本、其他 kind 与越出目录的路径（`ErrBadRunManifest`；缺文件为 `ErrNoRunManifest`），`OpenRunEvents` 按清单（无清单则回退 `events.jsonl`、`run/events.jsonl`）打开事件流。`entry` 在 `run.json` 之后最后写入；`research --out` 与因子 `backtest --out` 写同一布局 |
| `manifest.go` | `ManifestSpec`/`Manifest`（身份哈希，`BuildManifest`）、`WritePanel`（面板输出到任意 `io.Writer`） |
| `model.go` | `TrainingSample`/`TrainingWindow`、`RollingWindows`、`Trainer`/`Predictor` 接口、显式模型注册表值 `Models`（`NewModels`/`DefaultModels`＝内置 `linear-ridge-v1` 与随机森林，`Register`/`Factory`）、`LinearModel`、`Models.Fit`/`Restore`/`Publish`/`Load`（无包级可变注册表） |
| `forest.go` | 随机森林 trainer，调用 `factor/stat` 的 `TrainRandomForest` |
| `combine.go` | `ComboSpec`、`ICHistory`（滚动 IC）、`Combine`（截面打分）、动量/波动因子默认计划（`MomentumVolPlan`） |
| `labels.go` | `LabelSpec`/`Label`、`ReturnLabel`、`LabelQueue`（Schedule/Resolve/Drain） |
| `diagnostics.go` | `Evaluate`（IC、排序相关、分位收益、换手、延迟 IC、分组、分层调仓、多因子回归等逐决策报告；`EvaluationSpec` 带 `Quantiles`/`Lagged`/`Groups`/`Layers`）、`Accumulator`（跨期累加） |
| `lifecycle.go` | `SummarizeLifecycles`（`MaxDrawdown` 经 `stats.CalcMaxDrawDown` 计算，路径从 0 起）、`SummarizeCapital`、`EstimateCapacityCost`、`Attribute`、`HACMean` |
| `portfolio_definition.go` | `PortfolioDefinition`：组合定义 → `PortfolioPolicyConfig`，校验与解析；`PortfolioPolicyDefinition()` 返回共享的 `defs.Definition`（名称、版本、数值旋钮的 `ParamSchema`、`Build`＝`PolicyConfig`），`WithParams` 按 schema 校验后替换旋钮，供 `ScanPortfolioTrials` 等扫描使用 |

### factor/runner（运行装配）

| 文件 | 作用 |
|---|---|
| `runner.go` | `Config`（`Mode` + 四个内嵌阶段子结构 `InputConfig`〔归档/存储输入、价格/资金费/期权到期/终局结算源、快照、PIT 宇宙、Fin/Membership〕/`DecisionConfig`〔定义/表达式/组合 builder/决策间隔/延迟与过期窗口/PIT 规则〕/`AccountConfig`〔策略与账户标识、资金、纸面执行单元、现货 SID〕/`OutputConfig`〔Manifest、产物路径、`MaxRecords`/`MaxPending`、`Panel`、`ResearchQuantiles`/`ResearchLags`/`ResearchGroup`〕，另有 `Observers`/`Registry`）、`Result`、`Mode`（Research/Weights/Events/Trade）；输出接口 `Sink`/`Output`。内嵌字段被提升，读取写 `c.Chunks` 即可，构造字面量须写 `Config{InputConfig: InputConfig{...}}`；每个子结构自带 `clone`（`config.go`）与校验方法（`validate.go` 回放、`live_validate.go` 实盘），阶段函数只接收自己的切片（如 `resolveFinSource(InputConfig)`、`AccountConfig.isSpotSID`） |
| `engine.go` | 回放入口 `Run` 与状态机 `replayRun`：`init`（`prepareConfig`→`buildEngine`→`buildAccounting`）→ 每个 chunk `replayChunk` → 每批 `begin`→`step`（`feed`→`checkLiquidation`→`settle`〔`settlePolicy`/`settleTargets`/`settleLabels`〕→`decisionGrid`→`snapshotStage`〔`rollingUniverse`/`freezeSnapshot`/`reducePIT`/`monitorIncomplete`〕→`decide`〔`buildDecision`/`recordDecision`/`trackEvaluations`〕）→ `finalizeResult` → `finalize`（产物与输入摘要）。关闭动作登记在 `closers`，按登记逆序执行以保持原 `defer` 语义。`Config` 由 `InputConfig`/`DecisionConfig`/`AccountConfig`/`OutputConfig` 四个内嵌子结构组成（JSON 形状保持扁平；配置文件格式由 `config.Spec` 决定，不受影响）；`alignment.go` 决策网格错位统计与 `factor_grid_misaligned` 问题；`issue.go`（`factor/research`）定义 `Issue`/`GridIssue`；`entry/factor_grid.go` 绑定参考日历 |
| `step.go` | 回放与实盘共用的回合步进核 `roundStep`：`targetsReady`/`commitTargets`/`targetAccepted`（待执行目标的就绪判定、提交、回报）、`acceptProposal`/`proposalAccepted`/`receiptError`（策略提案接纳与回报）、`plan`/`spec`（证据、计划序号、理想组合与冻结 `PortfolioSpec`）、`navAt`、`monitor`（不完整轮次的仅风控提案）。核不持有可变回合状态，不加锁、不读时钟；回放与实盘各自拥有状态并决定何时、在什么锁下调用 |
| `live.go` | 实盘 `Live`（推送源+屏障驱动）：`NewLive`、`Warmup`、`Observe`、`FlushAt`、`prepareRound`、`process`（喂入报价/资金费）、`settle`（普通策略，调 `roundStep`）、`Stop`/`Join` |
| `live_dashboard.go` | `Live.DashboardPairs` 按需读取配对与篮子模型状态 |
| `live_policy.go` | 实盘组合策略路径：`proposePolicyRound`、`monitorPolicy`、`settlePolicy`（均调 `roundStep`，其余为锁、过期/代际检查与屏障） |
| `policy_run.go` / `risk_alloc.go` | 组合策略运行态 `policyRun`：`propose`、`refresh`、`proposalReady`、待提案 `pendingProposal`；PIT 决策网格滚动收益率/波动率/市场 Beta 缓冲 `riskHistoryTracker`，保留风险列绑定；协方差组合分配统一走 `pkg/stats/risk` 的 `Allocator`（`PortfolioContext.RiskOptimizer` 仅作可选覆盖） |
| `policy_scope.go` | `Live.RetainPolicyScope`（保留旧 SID 的代际切换） |
| `registry.go` | 显式 `Registry` 值：definition（`internal/defs.Registry`：名称、版本、`ParamSchema`、构造函数）、portfolio builder/factory、默认数据要求、组合策略、配对腿解析器（均为 `internal/registry` 值）与绑定/身份/脚本名映射、`Models`（`research.Models`）。`NewRegistry(DefaultBuiltins())` 以内置 `momentum-vol`、`lifecycle-v1` 与内置模型播种；`Config.Registry` 指定解析所用注册表，为 nil 时用进程级 `Default()`（仅供 CLI 入口）。互不共享状态，同进程多引擎/测试互相隔离，无需清理钩子 |
| `registry_default.go` | 包级 `RegisterDefinition`/`RegisterFactor`/`RegisterPortfolioBuilder`/`RegisterPortfolioFactory`/`RegisterPortfolioPolicy`/`RegisterModelPortfolioBuilder`/`RegisterRiskPortfolioBuilder`/`RegisterScriptPortfolio` 与 `DefinitionCatalog`/`DescribeDefinition`/`NewPortfolioPolicy` 对 `Default()` 的薄封装 |
| `files.go` / `artifact.go` | `Config.confineFiles`：`Run`/`RunMany` 开头把 `Chunks[].Path` 与 `ArtifactPath` 经 `InputConfig.Files`（`internal/fsroot.Grant`，`json:"-"`，只有宿主设置；每个 `Chunk.Files` 同步写入，`finput.OpenChunk`/`OpenChunkStore` 经 `os.Root` 打开归档，检查后换成符号链接会失败）解析为数据目录内的绝对路径（`..`、根外绝对路径、指向根外的符号链接被拒；带路径却无根的配置报错）；`WriteRunArtifact(grant, path, artifact)` 的目录创建、临时文件、写入与改名同样经根完成 |
| `sinks.go` | 账户 sink 构造包装：`NewPaperSink`/`NewPaperSinks`/`NewPaperSinkWithAccount(s)`/`NewHubAccountSink`（带运行时完成时钟 `clock`）接受 `Config` 后委托 `factor/account` |
| `script_hooks.go` | 脚本钩子运行时：`ScriptRef`/`ScriptHookOptions`/`CallPure`/`ScriptHookAudit` |
| `runnertest/` | 引擎测试夹具（只被测试 import） |
| `policy_registry.go` | `Registry` 的组合策略注册（`RegisterPortfolioPolicy`/`NewPortfolioPolicy`/`PortfolioPolicyCatalog`），内置 `lifecycle-v1` → `NewLifecyclePolicy` |
| `definition.go` | `Registry` 的 definition、builder 与 portfolio factory 注册与解析；`RegisterDefinition`（仅名称+构造）与 `RegisterDefinitionSpec`（`defs.Definition{Name, Version, Schema, Build}`）；`PreparePortfolioConfig` |
| `definition_metadata.go` | `DescribeDefinition` 读取策略 ID、版本、参数声明（`DefinitionParameter` 即 `defs.Param`）及默认数据要求；`Registry.RegisterDefinitionMetadata` 一次性为已注册定义补充版本/参数声明（`defs.Registry.Describe`），`DefinitionSchema` 返回 `ParamSchema` |
| `params.go` | `Config.Params()` 读取数值参数（`Float`/`Int`/`Bool`，首次读取登记类型与默认值）；`Declared()` 返回读取过的参数 `defs.Schema`（路径 `params.<name>`），`Validate(schema)` 按 schema 校验已提供的值，`Unused()` 提示拼写错误 |
| `scan.go` | `ScanPortfolioTrials`（组合定义变体）与 `ScanParameters`（按 `ParamSchema` 校验的运行参数点，叠加到 `Manifest.Parameters`；schema 缺省取 `Config.DefinitionSchema()`）；两者都要求显式试验预算且只跑隔离的 weights 模拟 |
| `simple.go` | 简单因子注册（`RegisterFactor`/`FactorContext`：提供 `Open/High/Low/Close/Volume/Quote/BuyVolume/Field/SourceField/RefField/RefSourceField/SubTF/SectorCode`，其中 `SourceField`/`RefSourceField` 对跨周期内置源如 `funding_rate` 8h 自动应用无前视 `AsOf` 对齐） |
| `report.go` | 结果类型（`PairResult`、`PairEpisode`、`Attribution`、`SymbolContribution`、`buildAttribution`） |
| `computation.go` | 共享计算：`ComputationGroup`、`sharedComputation`、`computationKey`、`RunMany`（多消费者 lockstep） |
| `decision.go` | `compileDecision`（默认合成列自动剔除 `exposure_scale`/`long_scale`/`short_scale`/`volatility`/`beta` 及显式 `volatility_column`/`beta_column` 保留列）、`decisionEngine`（`evaluate`→`combine`→`buildPortfolio`，支持动态敞口缩放与绝对分数门控） |
| `validate.go` / `live_validate.go` | 回放/实盘配置校验，`ResolveDecisionPortfolio` |
| `research_options.go` | 评估设置 `OutputConfig.ResearchQuantiles`/`ResearchLags`/`ResearchGroup` 的校验（`validateResearchOptions`）、`NormalizeLags`、延迟帧环 `lagRing`、分组流的订阅（`ResearchInputs`，不是快照必需项，缺行只会使标的未标注）与按决策读取分组（`decisionGroups`） |
| `risk_builder.go` / `model_builder.go` | 自定义风险优化与模型组合 builder 的配置与构造 |
| `config.go` | `CloneConfig` 与四个子结构的 `clone`；`Config.InputRules()`（`runner.go`）派生 `finput.Rules`，`Config.AccountSpec()`（`sinks.go`）派生 `faccount.Spec` |
| `source_events.go` / `timeline.go` / `incomplete.go` / `rolling_universe.go` | 数据源事件、同账户回放时间线排序、未完整数据处理（`IncompleteStream` 汇总；`pitReduceUniverse` 推导决策网格的时点宇宙）、滚动流动性宇宙重组与退池持仓优雅平仓桥接 |
| `side_inputs.go` | 旁路输入装配：`Config.Fin`/`Config.FinLoader`/`Config.Membership`；`resolveFinSource`（回放按 chunk 窗口一次性 `LoadFinSet`，实盘建 `FinStore` 并首次加载）；`Live.RefreshFundamentals`；`FinQueries`（`*storage.Queries` 满足）与生产实现 `OrmFin`/`NewOrmFin`（同时实现 `finputs.FinLoader` 与 `fpanel.FinChangeFeed`） |
| `output.go` / `artifact.go` | 输出适配（`TargetAccepted` 优先，回退 `Executed`；可选扩展 `NavOutput.Nav`，`JSONOutput` 实现为 `nav` 事件 `{Kind, AtMS, NAV, Cash}`；`JSONOutput.NoPanel` 跳过每个决策的 panel 行；`JSONOutput.StrategyID` 写入 `evaluation` 事件的 `StrategyID`（空则省略，回测的 `factor_config.go` 与混合回放按 `Config.StrategyID` 设置），供 `tool factor-analysis` 在同一 `events.jsonl` 内区分策略）、运行产物 `.run-*.json` 原子写入 |

### factor/input（finput，历史输入）

`Chunk`/`Rules`/`HistoricalInput`/`HistoricalInputFactory`/`HistoricalBatch`；`Config.InputRules()` 派生 `Rules`，`HistoricalInputFactory.Open` 接收 `finput.Rules` 而非 `Config`。依赖 `core`/`store`，不依赖 `runner`。

| 文件 | 作用 |
|---|---|
| `input.go` | `Chunk`（`Files` 为 `fsroot.Grant`）与 `OpenChunk`/`OpenChunkStore`（有根时经 `os.Root` 打开）；归档输入 `ArchiveInput`（`OpenChunkStore` 全量加载后分批）与 `replayInput` |
| `storage_input.go` | 分页存储输入：strict（需 `VersionPageFactory`）与 static-approximation（`QueryPage`）两种可见性策略；static 路径对 K 线流在后台预读下一页（页内容与顺序不变，`QueryPage` 对 K 线流须可并发调用）。后台并发由 `data.prefetch_concurrency`（缺省 4，范围 1..32，不进入输入身份）限制，且在同一 factory 的所有输入间共享：**每个回测进程额外占用的 Postgres 连接 ≤ `prefetch_concurrency`（缺省 4），另加每个正在回放的输入同步读取的 1 个**。已预读但未消费的页（每流至多一页，≤ `prefetch_rows` = 页大小×流数 ≤ `max_records/2` 行）不计入保留预算，常驻行数上界为 1.5×`max_records`；`pctx` 派生自首次 `Next` 的 ctx，调用方须全程传同一个运行级 ctx。页大小 = `prefetch_rows / 流数`，`prefetch_rows` 缺省取 `max_records / 2`，`max_records` 缺省 500000（`entry/factor_config.go:defaultFactorMaxRecords`；它进入输入身份哈希，因此改默认值会改变 ManifestID，不影响指标与事件） |
| `input_digest.go` | `inputDigester`：按投递顺序把回放每条记录的内容摘要折入运行的输入摘要；无 `ObserveBatch` 回调时在独立 goroutine 中计算（`Run` 返回前等待），摘要字节与同步计算相同 |

### factor/account（faccount，账户接纳）

`AccountSink`、`ExecutionConfig`、`Spec`（由 `Config.AccountSpec()` 派生）与纸面/远程 hub 账户。依赖 `portfolio`/`research`/`backtest`；`runner` 的 `NewPaperSink` 等包装委托此包。

| 文件 | 作用 |
|---|---|
| `account_sink.go` | `AccountSink`：`RegisterExecution(ctx)`、`ObserveQuote`、`StrategyState`（NAV）、`ProcessSnapshot`、资金费观测 |
| `account_policy_sink.go` | `PolicyEvidence` 重建持仓、`RestorePolicy`、`AcceptProposal`（checkpoint 提交）、`CancelIncreasingPending` |
| `account_application.go` | `AccountQueries`/`AccountCommands`/`AccountApplication` 接口与校验 |
| `hub_account_application.go` | 远程 hub 版 application：writer lease、命令序号、`NewHubAccountSink`；hub 经 `account.StrategyHub` 接口接入（不导入 `execution/hub`/`store`） |
| `paper.go` / `paper_sink.go` / `paper_group.go` | 本地纸面账户（经 `execution/sim` 的模拟盘门面与 `account.PaperFillModel`，不导入 `execution/venue`）；同账户多策略共享 borrow 与 paperMarket |
| `terminal.go` / `option_expiry.go` | 终止标的与期权到期结算相关处理 |

### factor/strategies/statarb（fstatarb，统计套利策略）

依赖 `runner`（`*runner.Registry`、`Params`、`FactorContext`、`Registration`）。

| 文件 | 作用 |
|---|---|
| `pairs.go` / `rolling_pairs.go` / `baskets.go` / `pca_statarb.go` / `script_pairs.go` | 固定配对 builder（`RegisterPairs`/`PairsSpec`：支持 `LongOnlySpot` 在期现套利下拦截会做空现货腿的入场）、周期性“形成期+交易期”滚动重选配对 builder（`RegisterRollingPairs`/`RollingPairsSpec`：支持 7 类在线价差估计器 `SpreadModel`〔含 Copula 条件概率模型〕、协整 `EngleGranger`+`FitOU` 与 Gatev 最小距离法 `distance`、`graceful`/`immediate` 换期交接、正 Beta 守卫、OU 半衰期/滚动收益相关/Hurst 指数/价差 Wilder RSI 在线入场门控、逐腿自定义因子特征 `ExtraFeatures`/`FeatureExprs` 与可编程入场过滤钩子 `EntryFilter`、均值回归/顺势突破 `BandConfig.Mode`、冻结对冲比退出 Z / `DynamicHedge`、`DriftBand`、`WeightMode: "inverse_vol"`）、多腿协整篮子 builder（`RegisterBaskets`/`RegisterBasketsParams`/`BuildBasketsRegistration`/`BuildBasketsParamsRegistration`/`BasketsSpec`：支持 2..12 腿 `"fixed"` / `"johansen"` / `"multivariate_ols"` 权重估计、Johansen 临界值在线协整门控与 OU 半衰期门控、冻结篮子退出 Z、`DriftBand`、`WeightMode: "inverse_vol"`）、截面 PCA / 基准残差 OU `s-score` 套利 builder（`RegisterResidualStatArb`/`RegisterResidualStatArbParams`/`BuildResidualStatArbRegistration`/`BuildResidualStatArbParamsRegistration`/`ResidualStatArbSpec`：支持 `"pca"` 与 `"benchmarks"` 因子抽离、中心化 Avellaneda-Lee `s-score` 状态机、经 `FactorNeutralWeights` 的美元中性与因子 Beta 中性投影）。注册为显式函数 `fstatarb.RegisterPairs(runner.Default(), name, build)`（同理 `RegisterRollingPairs`/`RegisterBaskets`/`RegisterBasketsParams`/`RegisterResidualStatArb`/`RegisterResidualStatArbParams`/`RegisterScriptPairs`/`RegisterScriptRollingPairs`），首参为 `*runner.Registry`：策略包在 `init` 里传进程级默认注册表 `runner.Default()`（`runner.Config` 未设 `Registry` 时从它解析名称，也是 `bot backtest`/实盘所用，无其它全局访问器；`runner.NewDefaultRegistry()` 仅用于测试隔离并写入 `Config.Registry`）；`Pair`/`PairFilterContext`/`PairsSpec` 等类型也在此。`factor/core`、`factor/stat`、`factor/strategies/statarb` 整包以及 `factor/runner`（按符号限定：配置、`Run`/`RunMany`、`Registry` 与注册函数等，不含 `NewLive`、账户 sink、存储装配）、`factor/research`（`ComboSpec`/`Equal`/`PortfolioDefinition`）、`factor/portfolio`（自定义组合构造器契约：`PortfolioSpec`/`TargetPortfolio`/`NewTargetPortfolio` 等）属策略作者的稳定 import 集合：包清单由 `internal/sdkset` 定义（`tool sdk-imports` 导出），导出名快照 `internal/sdkset/sdk_import_set.txt` 由 `internal/archtest` 的 `TestSDKImportSetSurface` 守卫（机制见 [01](01_foundation.md)「internal/archtest 守卫一览」，作者侧含义见 [04](04_strategy_runtime.md)「策略 SDK 与引擎边界」，bandoc「自定义策略 · 稳定的 import 集合」） |
| `pairs_report.go` | 每对独立结果的记账（`pairStats`、`pairsTracker`/`rollingPairsTracker`、`buildPairResult`），经 `runner.RunObservers`/`Config.Observers` 把 factory 内创建的配对状态带回 `Result`；脚本入场过滤钩子与配对报告 |

### factor/stat（生产统计内核）

文件（约 4k 行，不含测试）：`johansen.go`（`Johansen` VECM、匹配确定性项的渐近临界值、秩检验）、`stationarity.go`（ADF 与 EngleGranger，非 p 值）、`pairs.go`（`Regress`、`FitOU`、`KalmanPair`、`MeanStd`）、`pair_signal.go`（`BandTrader` z 分数滞回，`reversion`/`momentum`；`RollingSpread`）、`spread_model.go`（`SpreadEstimator`：`log_ols`/`raw_ols`/`tls`/`kalman`/`ratio`/`return_diff`/`copula`，`HurstExponent`、`WilderRSI`、`RollingReturnCorr`）、`copula.go`（滚动中位秩变换、二元 Copula 条件概率、`CopulaTrader`）、`pca.go`（`FitPCA`）、`neutral_allocation.go`（`FactorNeutralWeights`）、`forest.go`（随机森林，`ImpurityGains` 供 `lab` 计算 MDI）、`events.go`（`EventSpan`、`EventUniqueness`、`SequentialBootstrap`）。有限值判断统一用 `stats.IsFinite`/`stats.AllFinite`；最小二乘来自 `pkg/stats/risk`。

### pkg/stats/risk（协方差、线代与分配）

`cov.go`（`EstimateCovariance(returns, CovOptions{Kind, Shrinkage})`，经 `CenterScaled` 做 2 的幂缩放，不可表示的协方差报错）、`cov_stream.go`（`CovarianceStream`，并行可合并）、`linalg.go`（`Cholesky` 在最大对角归一化后判定，枢轴阈值 1e-13；`SolveCholesky`、`IsPositiveDefinite`、`ShrinkOffDiagonal`）、`regression.go`（`LeastSquares`：二次重正交 QR，相关列按声明顺序剔除，权重须严格为正）、`allocator.go`（`Input`/`Allocator`、`NewAllocators()`、`Allocate(method, in)`）、`weights.go`（`EqualRiskContribution`、`SimplexMinVariance`、均值方差投影梯度）、`hrp.go`（`HierarchicalRiskParity`）、`minvar.go`（`LongOnlyMinVariance` 有效集 + KKT 校验，n≤128）、`optimize.go`（`Optimize`：带 gross/单名/净/Beta/波动/换手/分组约束的投影梯度基线，不可行结果保留 violations）。最小方差分配器先用 `LongOnlyMinVariance`，失败或 n>128 回退 `SimplexMinVariance`。

### lab（研究工具箱，不进生产二进制）

`lab/afml`（AFML 系列、期权、订单流、`bet_sizing`/`capital` 等）与 `lab/chan`（包名 `chanlab`：Chan 系列、Vidyamurthy、时序/因子分析等，可依赖 `lab/afml` 与 `factor/stat`）。分层表中 `lab` 为 L8，任何非 `lab` 包 import 都会使 `TestLayerRules`/`TestLabIsolated` 失败。任务索引见 `lab/README.md`。

## 核心类型与接口

| 类型 | 位置 | 要点 |
|---|---|---|
| `Node` / `NodeSpec` | `core/dag.go:node` | 节点身份 = 规范化 NodeSpec 与有序依赖 ID 的内容哈希；相同 ID 合并 |
| `Plan` / `Stage` | `core/dag.go:Compile` / `Plan.Stages` | 拓扑排序节点、交替 `StageTS`/`StageCS` 拓扑执行阶段、输出映射、`Inputs()`（实际可达的 source/timeframe/字段与预热长度）、warmup 与 retention |
| `Session` | `core/session.go:NewSession` | 有状态增量计算；按资产维护 `assetState`；按拓扑阶段推进 `Warmup`/`Evaluate`；`fork`/`commit` 深拷贝跨阶段时序与指标状态（序列只复制最近 `StateRetention` 个观察，`latest` 帧只读共享） |
| `Frame` | `factor/core/session.go` | 一个决策网格上的因子列结果 |
| `Numeric` / `Validity` | `factor/core/value.go` | 值 + 有效性（如 Missing、NonFinite、Warmup）；无效值不参与截面统计 |
| `Universe` / `SnapshotSpec` / `Snapshot` | `factor/core/snapshot.go` | 冻结的输入视图；`Freeze` 按 Requirement 选取可见数据 |
| `PortfolioTarget` / `Allocation` | `portfolio/allocation.go` | 目标持仓（十进制数量）与分配项；`NewPortfolioTarget` 规范化数值 |
| `PortfolioSpec` / `TargetPortfolio` / `FrozenBudget` | `portfolio/portfolio.go` | 组合规格、生效目标、冻结预算 |
| `defs.Definition[B]` / `defs.Schema` | `internal/defs` | 全引擎共用的“定义”：`{Name, Version, Schema, Build}`。`Schema`（`defs.Param` 列表：名称、类型 integer/number/boolean/string、YAML 路径、默认值、上下界、可选项、可选的正态搜索分布）驱动 `Validate`（未知名/越界/非整数/非 0-1）、`Defaults`、`Narrow` 与搜索轴 `Axes`（opt 采样器按同一 schema 取值）。runner 的 definition（`Registry.RegisterDefinitionSpec`）、`research.PortfolioPolicyDefinition()`（`PortfolioDefinition` → 策略配置）、`Params`-构造的 stat-arb/篮子注册（`Registration.Schema`，由 `Params.Declared()` 探测得到，版本 `"1"`）与 opt 的超参空间（`defs.SchemaFromHyper`）都使用它 |
| `trial.Record` / `trial.Metrics` | `internal/trial` | 全引擎共用的试验记录（opt `trials.jsonl` 行与 `TrialLedger` 的 `Records()` 同形）及 JSONL 追加/读取（`Append`、`Lines`、`Read`：严格模式拒绝未结尾的末行，宽松模式忽略仍在写入的末行） |
| `PortfolioPolicyConfig` | `portfolio/policy_config.go` | 组合策略完整配置，子项 `RebalanceConfig`、`SelectionConfig`、`HoldingConfig`、`TransitionConfig`、`AllocationConfig` |
| `LifecyclePolicy` | `portfolio/policy.go` | `Propose(PortfolioContext) → PortfolioProposal`；构造后配置不可变（已 clone）；阶段接口 `Selector`/`Allocator`/`StopRule`/`Transition`/`Constraint`/`CohortProposer` 由包内 `internal/registry` 值按配置名装配 |
| `LifecycleState` / `AssetLifecycle` / `PortfolioCohort` | `portfolio/policy_types.go` | 跨轮次状态，经 checkpoint 持久化；需 `ConfigHash`、`SIDMappingVersion`、`AssetIdentities` 兼容 |
| `RoundBarrier` / `RoundKey` / `RoundToken` | `factor/core/barrier.go` | 一个决策代的并发屏障，保证同一轮只计算一次 |
| `VersionRecord` / `VersionStore` | `store/version_store.go` | 版本化数据记录的有界存储与不可变归档 |
| `Book` | `backtest/book.go` | 回测账本；`Mark`、`ApplyFunding`、`Execute`、`ExecuteAllocation`、`ApplyTerminalSettlement`；`SetSpotSIDs` 登记现货 SID（拒绝负权重/负数量做空，且在 `ApplyFunding` 与常值 `SetFundingApr` 下资金费恒为 0） |
| `expr.Spec` / `expr.Binding` | `expr/compile.go` | 表达式规格与绑定别名（`kline.close` 中 `kline` 为绑定别名） |
| `ComboSpec` / `ICHistory` | `factor/research/combine.go` | 合成方法（等权、IC 加权、质量加权等）与滚动 IC 窗口 |
| `Analysis` / `StrategyAnalysis` / `ColumnAnalysis` / `LabelAnalysis` | `factor/research/analysis.go` | 单因子分析的稳定 JSON 结果（`AnalysisSchemaVersion` = 1）：`BuildStrategyAnalysis` 把一个策略按决策时点排序的 `Report`（`Evaluate` 的逐决策截面结果；运行时每个决策、每个标签期限成熟后各写一条 `evaluation` 事件，所以同一决策时点会有多条，按决策时点分组，同一标签重复才报错）经同一个 `Accumulator` 汇总，得到每因子列×标签的 IC/RankIC 均值与 IR（与 `run.json` 的 `Summary` 一致）、分位（`Analysis.Quantiles`，默认 `AnalysisQuantiles` = 5，由 `research.quantiles` 配置）均值、逐决策 `SectionResult`（`Pairs`、IC、RankIC、分位收益、`Monotonicity`）序列，及最高分位换手序列（`RankAutocorrelation` 有效性非空才表示存在前一决策）。`LabelMetrics.HorizonMS`（`EndAt-BeginAt`）使标签按期限排序成 IC 衰减曲线；某期限在某决策上尚未成熟则该决策不进该标签的统计，只计入 `LabelAnalysis.UnmaturedSections`（`MaturedSections` + `UnmaturedSections` = `StrategyAnalysis.Decisions`），不会拒绝整份产物。另有 `SectionResult.LongShort`/`MeanLongShort`/`LongShortIR`（最高减最低分位）、`StrategyAnalysis.Portfolio`（`Report.Performance` 逐标签的毛/净收益、单边换手、成本序列，从未有仓位的标签省略）与 `Correlations`（`Report.Correlations` 的因子列相关矩阵，逐决策取均值）。新增字段不提升 `AnalysisSchemaVersion`。不可得的数值为 `null`。扩展对象见下方「单因子分析的扩展统计」。入口 `banbot tool factor-analysis DIR --json`（`cli/tool/factor_analysis.go`，经运行目录清单读 `DIR` 的 `events` 产物，旧目录读 `DIR` 或 `DIR/run` 下 `events.jsonl`，读其中的 `evaluation` 事件，按 `StrategyID` 分组；无标签的运行得到空 `strategies`；`--json` 契约与错误码见 08） |
| `Manifest` / `ManifestSpec` | `factor/research/manifest.go` | 研究产物身份；strategy hash 排除部分字段 |
| `Trial` / `TrialLedger` | `research/experiment.go` | 实验试验记录与追加式台账 |
| `Trainer` / `Predictor` / `ModelArtifact` | `factor/research/model.go` | 模型训练接口与内容寻址产物 |
| `Label` / `LabelQueue` | `factor/research/labels.go` | 标签与延迟解析队列 |
| `Runner` 配置与模式 | `runner/runner.go`（`Config`、`Mode`） | Research / Weights / Events / Trade |
| `roundStep` | `runner/step.go` | 回放与实盘共用的回合步进核（无状态，借用驱动的 sink/out/engine/policy/book）|
| `Live` | `runner/live.go` | 实盘驱动；`mu`/`workMu` 双锁，持有 rows、quotes、pending、policyPending、barrier |
| `AccountSink` | `account/account_sink.go` | 账户视图与下单接纳，依赖 `AccountApplication` |
| `AccountApplication` | `account/account_application.go` | 查询 + 命令接口；本地与 hub 两种实现 |
| `policySinkCheckpoint` | `account/account_policy_sink.go` | 组合策略接纳的原子 checkpoint（Version、State、Target、Sequence 等） |
| `HistoricalInput` / `StorageInput` | `input/input.go` / `input/storage_input.go` | 回放输入抽象与分页存储实现 |
| `BandConfig` / `BandTrader` / `CopulaTrader` | `stat/pair_signal.go` / `copula.go` | 价差 z 分数滞回状态机与 Copula 双向条件概率滞回状态机（`Mode`: `""`/`"reversion"` 均值回归或 `"momentum"` 顺势突破），+1 多价差，-1 空价差 |
| `RollingSpread` / `SpreadEstimator` / `RollingCopula` / `KalmanPair` | `stat/pair_signal.go` / `spread_model.go` / `copula.go` / `pairs.go` | 滚动 OLS 价差、统一两腿在线价差估计器（`log_ols`/`raw_ols`/`tls`/`kalman`/`ratio`/`return_diff`/`copula`）、滚动中位秩 Copula 估计器与 Kalman 预更新新息状态空间模型 |

## 关键流程

### 1. 因子定义 → 计算计划（编译）

1. 表达式路径：`expr.Compile`（`expr/compile.go:Compile`）调用 `parse`（`expr/parser.go:parse` → `exprlang.Parse`）→ `compiler.named` → `compiler.lower` → `compiler.call`（依次尝试 `mtfOrRefCall`、`sideCall`、`sectorOrQuantileCall`，再由 `operatorCall` 按 `fcore.LookupExpr` 的 `ExprDef` 通用降级所有注册算子，最后是 `field`/`group.demean`/`group.ols` 等特殊形式），产出原生 `fcore.Node`（支持任意无环 `TS ↔ CS/GROUP` 多阶段嵌套、跨周期 `mtf.asof`/`asof_tf` 子图及 `ref.field` 基准资产广播）。
2. Go builder 路径：直接调用 `fcore.Field`/`RefAssetField`/`AsOfNode`/`SubTF`/`EMA`/`Rank`/`Residual` 等 builder（`dag.go:node`、`mtf_ref.go:AsOfNode`、`mtf_ref.go:RefAssetField`）。
3. 两条路径汇合于 `fcore.Compile`（`core/dag.go:Compile`）：递归访问依赖并调用 `validateNode` 与 `OpDef.lookback`，做循环检测、按作用域周期校验、公共子表达式去重、跨阶段预热累加与子周期预热换算（`mtf_ref.go:asofNodeWarmup`，`Plan.Inputs`/`ScopedInputs` 对子周期流按源周期 bar 数输出预热长度），再由 `buildPlanStages` 与 `compileSubTFMeta`（`mtf_ref.go:compileSubTFMeta`）划分为交替的 `StageTS`/`StageCS` 屏障与子周期步进域，输出 `*Plan`。存储装配（`entry/factor_storage.go:assembleFactorStorageInputs`）与运行器需求屏障（`runner/runner.go:requirements`）通过 `Plan.ReferenceSymbols`/`Plan.ScopedInputs` 自动解析并预加载非 `Investable` 的参考标的流。
4. 计划是只读可复用的；会话状态由具体运行拥有。当前没有跨任务的表达式编译缓存。

### 2. 在线增量计算（实盘与逐步回放）

`NewSession`（`session.go:NewSession`）→ `Freeze`（`snapshot.go:Freeze`）→ `Warmup`（`session.go:Session.Warmup`）→ 每个决策网格 `Evaluate`（`session.go:Session.Evaluate`）→ `Session.evaluate`（`admit` 准入检查 → `Plan.snapshotIdentity` → `syncAssets` → 逐阶段 `runTSStage`/`runCSStage` → `trimAssets`）：按 `Plan` 的拓扑阶段依次求值——`StageTS` 对每个活跃标的推进 `Session.evaluateTS` 与技术指标 `assetState.evaluateTechnical`（调用编译期绑定的 `compiledNode.step`），`StageCS` 调用 `crossSection`（`operators.go:crossSection`，写入稠密列；排名类算子对目标排序一次后与已排序参考点双指针扫描）；主决策周期仅为 `lag`、`return`、`ema` 和 `stddev` 的直接输入在 `assetState.nodes` 保留历史，其余节点通过当前网格的列传值。技术指标维护独立序列，子周期使用各自的状态槽与缓存；主决策周期的历史序列使用较小的缓冲区扩容步长；`Session.fork`/`Session.commit` 完整克隆各阶段序列与指标内部状态。

### 3. 整段历史计算

`Plan.Batch`（`batch.go:Plan.Batch`；`validateBatchSnapshots` 做校验，`runBatchStage` 按阶段求值）：校验上下文一致性、时间单调递增、宇宙版本与活跃标的身份连续性（与 `Session` 一致），提取各标的连续活跃时间区间（`buildActiveSIDSpans`），再按相同的拓扑阶段交替求值：`StageTS` 在每个标的连续活跃区间上调用 `banta/tav` 向量化算子与逐点求值器，`StageCS` 在每个时刻跨时点参考池调用 `crossSection` 产出二维结果矩阵供后续阶段继续按资产向量化求值。`Session` 路径在 `Warmup` 之后不再记录上一个 DecisionTime。

### 4. 回放运行（archival / storage 输入）

`runner.Run`（`engine.go`）：
1. `PreparePortfolioConfig`（`runner.go`，`definition.go`）解析组合定义。
2. `compileDecision` → `newDecisionEngine`（`decision.go`，`decision.go` 调用 `expr.Compile`）。
3. 按 chunk 循环 `driver.Next`，每批：更新报价与资金费、终止结算、`ObserveBatch`、策略 propose/accept、`ProcessSnapshot`、`finish`。
4. 在决策网格上：`barrier.Begin/Observe/Freeze`（Weights 模式下快照不完整时见下文时点宇宙）→ Weights 模式向 `NavOutput` 输出该决策时刻的逐价值权益 → `engine.evaluate` → `combine` → `buildPortfolio`（`decision.go`）。
5. 输入：归档路径 `OpenArchiveInput`（`input/input.go`）全量读取 `OpenVersionStore` 记录后按可见性分批；分页路径 `StorageInputFactory.Open`（`input/storage_input.go`，`Open` 接收 `finput.Rules`，由 `Config.InputRules()` 派生）→ `fill` → `Next` → `Visible`。
6. 共享回放 `RunMany`（`computation.go`）为每个配置启动 goroutine 调用 `Run`（`computation.go`），同账户事件经 `replayTimeline`（`timeline.go`）排序。

NAV 破产（BtFeatureLevel 12）：Weights 模式在每个决策点（价格/资金费/终局结算处理之后、挂单执行之前）检查 `Book.State().NAV`；≤ 0 时 `Book.Liquidate` 按最后标价平掉全部仓位并把现金核销为 0（NAV 0，不计强平成本），`Result.Liquidated/LiquidatedAtMS/LiquidatedCause(equity_depleted)/LiquidatedReason/LiquidatedNAV/WindowEndMS` 写入 `run.json.Results[0]`，最后一个 `nav` 事件为 0，之后不再决策（剩余 chunk 不读）；最后一次决策之后的标价把 NAV 打到 ≤ 0 的同样处理（时刻为最后一个事件）。统计套利配对路径共用同一账本，同样适用；`PairsNAVReturn` 记 −100%。`NewTargetPortfolio` 要求冻结时 NAV 有限且为正，故 NAV ≤ 0 必须在进入下一决策前处理。报告层（bansite）把 NAV 0 延到 `WindowEndMS`，总收益 −100%、最大回撤 100%、UPI 为负的有限值。破产字段均 `omitempty`，NAV 始终 > 0 的运行不输出它们。

时点宇宙（PIT）：Weights 模式（账本存在）下，网格上缺输入或输入无效的 Investable 标的（数据终止/未上市/空洞）被剔除，决策在缩减后的宇宙上继续，而不是整次跳过。生产形态下五个池相同（`Reference=Investable=Tradable=Evaluation=Tracked`，见 `entry/factor_storage.go:assembleFactorStorageInputs`）：可剔除集合是 Investable，属于 `Reference` 而不属于 `Investable` 的标的（仅作参照）缺数据则不缩减；缩减后各池（含 Reference，截面算子 `crossSection` 以它为总体）都去掉被剔标的。若缺失的还有 Investable 之外的流，或剩余 Investable 少于 `PITMinUniverseRatio × 上一次被接受决策时的存活数`（滚动分母，首个决策用名义池大小；默认 0.5，被拒绝的决策不更新分母，完整快照与被接受的缩减决策都会把分母更新为当时的存活数；`< 0` 关闭 PIT），则不缩减（回到跳过整次决策）。逐个退市（30→29→28…）始终被接受，单轮内大面积缺失被拒绝；连续多轮“每轮少一点”的慢中断与逐步退市无法区分，同样被接受；单轮之内就永久失去超过 `1−ratio` 的标的则一直被拒绝（视为数据中断）。缩减后存活不足 2 个但通过门槛时（名义池 ≥3），被剔标的照常平仓并暂停该周期（计入 `PausedPeriods` 与 `UniverseDrops`，不计 `Incomplete`）；名义池只有 2 个时仍拒绝缩减。配对模式 `pitReducePairs` 没有比例门槛。`UniverseNominal` 仍是静态名义池，平均有效宇宙口径不变。`Config.PITMinUniverseRatio` 与 `Config.PITDelistPenaltyBps` 可由策略条目的 `pit_min_universe_ratio`（≤1，0=默认，<0 关 PIT）与 `pit_delist_penalty_bps`（有限数）配置；`PITDelistPenaltyBps`（0=默认 100bp，<0 关）为被剔除持仓平仓时额外的不利惩罚；若该标的数据之后恢复，惩罚被退回并改按“缺口前后更差价”规则计价（累计成本见 `Result.PITGapLoss/PITDelistLoss`）。缩减宇宙的 `Version` 带 `#pit-<hash>` 后缀；被剔除且仍持仓的标的由 `Book.ExitAtLastMark` 按最后有效标记价（含费用与滑点）平仓，并从 pending/executed/previous 目标中移除（`DropTargets`）。`Result` 记录 `UniverseDrops`、`UniverseDropDecisions`、`DelistExits`、`DroppedBySID` 与有界的 `UniverseDropLog`（上限 2000）；决策诊断带 `pit-universe-drop`。配对模式下 PIT 按配对判定（`Config.PITPairs`，显式给出或由已注册配对策略的 `registeredPairLegs` 推导）：某腿缺数据的配对平仓并暂停（诊断 `pair-closed-missing-leg`，`BandTrader.Reset`），其余配对继续，“宇宙过小”回退不适用；两腿恢复后可重新开仓；所有配对同期暂停的周期计入 `Result.PausedPeriods`，不计入 `Incomplete`。**不可用的腿（BtFeatureLevel 11）**：配对在形成期按当时信息选定，运行窗口内完全没有数据的腿（退市品种在留出段）已被池刷新从本次运行的宇宙里拿掉（`goods.RuntimeDeps.SkippedPairs` → `Config.UnavailableSymbols`，由 `entry/factor_storage.go:prepareFactorStorageInputsReport` 写入，`json:"-"`）；`newTrackedPairsBuilderSkipping` 对“腿既不在宇宙里、又在 `UnavailableSymbols` 中”的配对不再报错，而是整次运行跳过该配对（不计价差、不开仓、`PairResult.Unavailable="leg_unavailable"`、`UnavailableLeg` 为缺失的腿），其余配对照常运行。腿既不在宇宙也不在该集合（拼写错误、不在池中）仍报 `has a symbol missing from this run's universe`。每对敞口保持 `Gross`（默认 `1/配对总数`，按原配对数分配）：被跳过配对的敞口闲置，其余配对**不放大**，留出段不会因配对减少而自动加杠杆。全部配对都被跳过时 builder 每个决策给出显式空目标（诊断 `pairs-all-unavailable`），回测正常结束，权益恒为初始值、0 笔交易，`Result.AllPairsUnavailable=true`。窗口中途退市的腿不走这条路径，仍按上面的 PIT 规则在数据结束时平仓并暂停该配对。`run.json` 的变化见 02_data_storage（`skipped_pairs` 条目、`all_pairs_unavailable`）。`Result` 另含 `UniverseNominal/UniverseDecisions`（平均有效宇宙 = Nominal − Drops/Decisions）。

lifecycle policy 下的 PIT：被剔标的若已有标记/持仓/policy 状态（退市、空洞，非“从未出现过”），先由 `Book.ExitAtLastMark` 按最后有效价平仓（与无 policy 路径一致），再由 `Book.ForgetPolicyAssets` 清洗：policy checkpoint（经 `fportfolio.AssetForgetter.ForgetAssets`，`LifecyclePolicy` 删除其 `Assets`/`AssetIdentities` 与 cohort 贡献，空 cohort 丢弃）、`previousAllocation` 与未确认成交事实；有变化时 `stateVersion++`，`policyRun` 据此重载状态；在途 `policyPending` 作废（计入 `Result.Skipped`），随后决策在缩减宇宙上继续，被剔标的对 policy 等同未曾持有（不占名额/持有期/冷却）。数据恢复后该标的当作新标的重新入选。策略未实现 `AssetForgetter`，或账本证据来自外部 `PolicySink` 时，回到“整轮不缩减、计入 `Incomplete`”。

滚动流动性宇宙重组（`RollingUniverseConfig` / `RollingUniverseSelector`，`factor/inputs/universe_rolling.go`、`runner/rolling_universe.go`、`entry/factor_storage.go`）：可在策略条目 `universe`（别名 `rolling_universe`）、`portfolio.universe` 或 `runner.Config.RollingUniverse` 配置 `mode`（`rolling_liquid_top`/`liquid_top`/`static`）、`top_n`、`lookback_days`/`lookback_bars`（默认 30 天回看可见成交额 `quote`，缺失或 `<= 0` 时回退 `close * volume`）、`min_listing_days`/`min_age_bars`（默认 14 天最短可见上市跨度，`< 0` 关闭）、`reconstitute_days`/`reconstitute_bars`/`schedule`（默认每 30 天，或 `daily`/`weekly`/`monthly` UTC 日历边界）及 `always_include`（常驻核心标的，支持完整符号或裸币名）。存储回放自动为候选超集（`pairs`）在决策周期订阅 `close`/`volume`/`quote` 及覆盖回看与上市跨度的预热窗口；回放中所有当前已上市且具闭合输入的候选保留在 `Universe.Tracked`（`TrackedQuotesOnly=false`）提前推进 `StageTS` 指标预热，而不污染截面参考池；在每个重组边界 `t_r`，仅用 `<= t_r` 已可见数据筛出满足最短上市跨度且当期存活的候选按回看总成交额降序（同额按符号名升序）取前 `top_n` 并合并存活的 `always_include` 作为 `Investable`/`Reference`/`Tradable`/`Evaluation`。退池标的若仍有可见报价，在 `TopBottomK`（含 `Full`/`Patch` 与 `insufficient-scores` 兜底）及 `lifecycle-v1`（`!investable[sid]` 强制零分配退出）下均于下一可执行步按市场报价平仓至 0 权重；若在退池同时停牌/退市无报价，则走 `Book.ExitAtLastMark` 与 `ForgetPolicyAssets` 清理，`Result.UniverseNominal` 记目标池大小 `min(候选数, top_n)`。

滚动成交额窗口按时间顺序保留样本。过期时推进切片起点，窗口清空时释放切片，现存样本保留原有累加顺序。存储回放分别维护已加载的未读行数和可见性保留行数，以常数时间校验 `MaxRecords`；后台预读页仍按原有规则单独计量。

回测账本在 `Run` 中的调用：`NewBook`（`runner.go`）→ `Mark` → `ApplyFunding` → `ApplyTerminalSettlement` → `AcceptProposal`（allocation 路径）或 `Execute`（Weights 模式）→ `EndChunk`。资金费策略（`execution.funding_policy` / `manifest.costs.funding_policy`）支持 `explicit-zero`、`required-stream` 与存储回放专用的 `storage`：在存储回放中，`required-stream` 与 `storage` 未显式指定 `funding_source` 时默认使用内置 `"funding_rate"`（`8h` 周期，表 `funding_rate_8h`），按池内标的结算时刻驱动 `Book.ApplyFunding`（`cost = qty × mark × rate`，多空与正负费率四向对称结算）并关闭 `funding_apr` 近似项避免重复计费；标的尚无标记价且持仓为 0 时跳过空结算。因子侧亦可通过 `fcore.AsOfField("funding_rate", "rate", "8h", decisionTF, maxAge)` 或表达式 `asof` 绑定读取已闭合的资金费率信号。

**存储输入的 1m 价格流**：`StorageInputOptions.OwnedPages`（仅 `entry/factor_storage.go` 对数据库 K 线读取器打开，默认 false）声明 `QueryPage` 返回的是新解码、无他处引用的行：`fill` 用 `AdoptVersionRecord` 接管其 Values，`Next` 给保留历史用 `CloneScalarRecord`。约定：`QueryPage` 返回的行不得被别处引用或复用；给读取器加缓存时必须返回新建的 map，或关闭该开关。批次按 (Sid, Source, TimeFrame) 序访问游标组装（`fill` 顺序不变），`SortHistoricalRecords` 在批次已严格有序时跳过排序（无并列，结果同排序）。以上不改变记录内容、`MaxRawRecords` 与各摘要。`BenchmarkStorageReplay1m` 度量该路径。

**保留历史的裁剪与共享**：`StorageInput.latest` 按流保存 `latestStream`。非源事件决策（`SourceEventDecisions=false`）且 `Snapshot.ReplayTime==0` 时，`Next` 在追加记录后按“下界”裁剪：此后所有 `Visible` 查询满足 `now >= 上一批 AtMS`、`grid = now - DecisionDelayMS`，故 `EventTime <= 下界-delay`、`AvailableAt/IngestedAt <= 下界` 的行对所有后续查询都可见，只有其中 (EventTime, Revision) 最大者可能被选中，其余行直接丢弃并记入 `latestStream.pruned`；`retained` 仍按未裁剪口径计数（在本该移除它们的 `Visible` 中扣减），因此 `MaxRetainedRecords`/`MaxRawRecords` 与 `checkBound` 判定不变。扫描由 `trigger`（保留行数的 2 倍 + 4）摊销。`Visible` 的调用必须满足该查询形状（`runner.Run` 满足）。`Run` 在没有 `ObserveBatch` 回调时调用 `ShareBatchRecords`：批次记录只读，保留历史直接引用同一 Values map（不再 `maps.Clone`；`Visible` 仍返回克隆）。输入摘要由 `inputDigester` 折入：没有 `ObserveBatch` 时在独立 goroutine 中按批次顺序计算（`Run` 返回前 `Finish` 等待），摘要字节与同步计算相同。

**聚合决策周期**（BtFeatureLevel 14）：因子/统计套利的 K 线决策周期（`run_timeframes`、`fcore.Field(...)` 的周期）可以是已存周期（1m/5m/15m/1h/1d）或被其整除的任意周期（30m、2h、4h、8h、12h、3d、1w 等）。分页输入对聚合周期仍调用同一个 `QueryPage`→`series.Store.Read`（`orm/series`），读取时从最近的子周期合成（`Store.readStored`：聚合周期自动把投影补全为 open/high/low/close/volume 再重采样，结束后只保留所请求的列；批量路径 `Store.querySeriesBatchFieldsRaw` 同理），与时序引擎的 `data.QuerySeries` 走同一套 `orm.ResampleDataSeries`，两条路径对同一品种同一周期读到的 bar 序列逐根相同。语义：桶的划分与决策网格由同一规则决定（见下文“决策网格与 bar 时间戳”）。24x7 市场（加密）按 UTC 对齐（3d/1w 沿用 `GetTfAlignOrigin` 的 1970-01-02/01-05 锚点），`EndMS=TimeMS+周期`；会话日历市场（A 股、美股等）按该日历分桶；`EndMS` 为事件时间，桶收盘前不可见（无前视），在其后的 1m 价格 bar 成交；末尾不完整的桶丢弃；分页起点向上对齐到桶边界，下一页从 `lastTime+1` 续读，不会读到半个桶；warmup 仍是 `锚点 - WarmupNum×周期`，读取起点向上对齐后恰有 WarmupNum 个桶先于首个范围内的桶；`every_bars`、窗口与 `Lag` 都以聚合后的 bar 计数。不被已存周期整除的周期由 `entry/factor_storage.go:validateFactorKlineTimeframes`（经 `orm/series.ValidateKlineTimeframe`）在打开数据库前报错并列出已存周期；预检同样覆盖 `prices.timeframe`。

### 5. 组合策略（lifecycle-v1）提案

`LifecyclePolicy.Propose`（`portfolio/policy.go`）只做编排，阶段按 `Selector → Allocator → Stops/Transition → Constraints → Cohort` 划分，每段为小接口，经 `internal/registry` 注册表按配置名装配（`portfolio/policy_*.go`）：
- 前置：`NormalizePortfolioPolicyConfig`（构造时）、`normalizeContext`（默认网格/评分列、校验持仓与过渡规则）、`openState`（`DecodeLifecycleState`、checkpoint 身份校验、重复网格返回 `duplicate-grid`）、`syncLifecycle`（`pruneReleasedLifecycle`、调仓调度、已平仓重置、`adoptPosition`）、`evaluateStops`（`StopRule` 逐持仓因果止损/追踪止盈，严格排除建仓决策当根 K 线极值；触发标的进入 `cooldown_bars` 冷却集）；
- cohort 分支：`Transition.Mode=cohort` 命中 `cohortProposers`，整轮交给 `proposeCohort`（`portfolio/policy_cohort.go`：`ReconcileCohortContributions`、`TransferCohortContributions`）；
- 普通分支 `proposeLifecycle`：`effectiveConfig`（按当期 `Frame` 中可选 `exposure_scale` / `long_scale` / `short_scale` 动态缩放多空预算，不修改静态 `ConfigHash`）→ `Selector`（`score`：`SelectPortfolioScoreCooldown`，含 `long_min_score` / `short_max_score` 门控、`unfilled_slot_policy`、冷却跳过；`ideal`：外部目标）→ `Allocator`（`AllocateSelectedContext`，`equal`/`score`/`fixed-notional`/`inverse-volatility`/`vol-target`/`erc`(`risk-parity`)/`hrp`/`min-variance`/`mean-variance`；协方差族走 `pkg/stats/risk`）→ `applyRetention`（阈值门控不通过或处于冷却期的持仓不被 `retain_rank`/`dropout` 保留；成员变化时重算非等权分配）→ `applyHolding`（逐资产强制退出/风险回夹/再入选/最短持有，淘汰资产交 `Transition.Retire`）→ 调仓轮 `Transition.Blend` 与 `allocateRemainder` → `runConstraints`（`Constraint` 链）→ `applyDriftThreshold`（同向非零持仓 `|w_target - w_cur| < drift_threshold` 时保留精确持仓数量以避免微调换手）→ `recordTargets` → `finish`（非调仓步仅触发强制风险/止损清仓时以 `Patch` 模式单独输出清仓腿，其余持仓自然随市价漂移零换手）→ `NewPortfolioTarget`（`portfolio.go`）。
- 注册表键与配置名一致，未知的分配方法/过渡模式返回错误；新增阶段实现只需在对应文件 `init` 注册一次，不改 `portfolio/policy.go`。

运行态在 `runner/policy_run.go`：`policyRun.propose`与 `refresh`产出 `pendingProposal`，版本号递增。

### 6. 实盘 Live

`NewLive`（`live.go`）→ `Warmup`（加载历史）→ `Observe`（provider 推送，在调用方 goroutine 同步 `process`）→ `FlushAt`（外部 provider 驱动决策）→ `prepareRound` → `process` → `settle`（普通策略）或 `settlePolicy`（`live_policy.go`，组合策略）。

回放与实盘共用同一回合步进核 `roundStep`（`step.go`）：回放 = 归档输入源 + 循环（`replayRun.step`：feed→settle→decide），实盘 = 推送源 + 屏障（`Observe` 喂入、`FlushAt` 触发决策）。回合语义由核统一，驱动层保留的差异：输入喂入（回放按批次、实盘按记录经 `process`）；快照形成（回放 `freezeSnapshot`+PIT，实盘 `RoundBarrier`）；状态与并发（回放单 goroutine 无锁，实盘在 `Live.mu` 下转移状态，并在每步用真实时钟检查过期、`Stop`/代际检查陈旧）；`roundStep.live` 决定报价是否已是调用方快照（回放交给 sink 前再拷贝）以及输出状态是否必须来自对账的 `StateSource`（回放可回退到 `Book`）。就绪判定对所有待执行标的求值（含豁免检查的错误），实盘与回放一致。唯一自起 goroutine 的是 `Join`；时间来自注入的 `clock`，没有内部定时器。`Stop`结束运行。

`Live.DashboardPairs` 按需复制固定配对、滚动配对或篮子的模型方向（`-1` 空、`0` 平、`1` 多）。滚动配对列出当期入选配对和仍在退场的配对。读请求尝试取得已有的状态锁，正在计算或提交决策、已停止或策略未提供配对时返回不可用。形成期可返回可用的空列表。

### 7. 账户接纳与 checkpoint

组合策略提案经 `AccountSink.AcceptProposal`（`account_policy_sink.go`）：计算 quote 与 steps，调用 `application().AcceptPolicyBatchContext`；远程 hub 由 `HubAccountApplication` 注入 epoch 与 sequence（`hub_account_application.go` 的同一 PlanID 序号固定）。持仓与 NAV 由 `PolicyEvidence`（`account_policy_sink.go`）与 `StrategyState`（`account_sink.go`）重建。普通再平衡走 `ProcessSnapshot`（`account_sink.go`）。

### 8. 研究流程

- 运行主链（`runner/runner.go` 调用）：`BuildManifest`（`manifest.go`，`runner.go`）→ `ReturnLabel`（`labels.go`，`runner.go`）→ `Evaluate`（`diagnostics.go`，`runner.go`）→ `Accumulator.Add`/`Summary`（`diagnostics.go`，`runner.go`）。
- 合成：`decision.go` 调用 `Combine`（`combine.go`）；IC 历史 `ICHistory`（`combine.go`）滚动窗口默认 256（`runner/engine.go` 硬编码）。
- 模型：`Models.Fit`（`model.go`）按窗口训练 → `Models.Publish`（内容寻址、同 ID 幂等写入）→ `Models.Load`/`Models.Restore` 按 AvailableAt 校验。
- 实验：`TrialLedger.Append`（`experiment.go`）追加 JSONL 并 fsync；`SelectParameters`（`experiment.go`）→ `ResolveParameters`按 PIT 选择。
- 落盘只发生在 `TrialLedger`、`Models.Publish` 与 `WritePanel`（任意 writer）三处；Manifest 本身不在本包落盘。

**单因子分析的扩展统计**。数据流：`settleLabels` 在标签成熟时对每个（决策、标签期限）调用一次 `Evaluate`，产生的 `Report` 写成 `evaluation` 事件；分析只读这些事件，不读 panel、不重算因子。`Evaluate` 把评估设置（`research.quantiles`/`lags`/`group`）经 `EvaluationSpec` 带入，逐决策产出 `LabelMetrics.LagIC`/`Groups`/`Layers`、`ColumnMetrics.LagAutocorrelation` 与 `Report.FactorReturns`；`BuildStrategyAnalysis` 再汇总出 `Analysis`：

| 类型 | 汇总位置 | 内容 |
|---|---|---|
| `ICStats` | `LabelAnalysis.ICStats`/`RankICStats` | 有效 IC 截面不足 10 个为 nil；重叠阶数 `lag = ceil(horizon / 决策间隔中位数) - 1`（`overlapLag`），有重叠时 HAC 带宽 `2(lag+1)`、方差乘 `n/(n-带宽)`（`hacTTest`，误报率由 `TestICStatsCalibration` 固定），序列不足 10 个互不重叠标签窗口（`n/(lag+1) < 10`）、方差为 0 或重叠未知时 `StdErr`/`TStat`/`PValue`/`EffectiveSamples` 为 nil，p 值用 Student-t（自由度无重叠 `n-1`、有重叠 `n/(2(lag+1))`）；`AdjustedP` 是 Benjamini-Hochberg，族为该策略**本次运行**所有有 `PValue` 的列（含 `score`）与标签，IC 与 Rank IC 分开 |
| `LayeredBacktest` | `LabelAnalysis.Layers` | 每个分位等权满仓、持有到标签期末；仅当决策不早于上次调仓决策 + 标签期限时才调仓（`LayerBook.section`，其余决策无 `LayerSection`），所以各期互不重叠、可连乘；缺标签收益的成员收益记 0 并保持权重（`Missing`）；空分位为现金；全截面同一取值的决策（如 `exposure_scale` 列）无从排序，不调仓；换手对比按已实现收益漂移并归一的旧持仓，`OneWayTurnover = Σ\|Δw\|/2`，`Cost = CostRate × Σ\|Δw\|`（`CostRate` = manifest 手续费率 + 滑点率，与 `fillPerformance` 同口径），首次建仓 `Σ\|Δw\| = 1`；事件中按列存数组（`layerSectionJSON`：`Members`/`Gross`/`OneWayTurnover`，全为 0 时省略 `Missing`，成本由 `CostRate` 还原）；`long_short` 层是最高层多头、最低层空头各 0.5，收益、成本、换手均为两腿的 0.5 倍和，即各截面 `long_short` 的一半；绩效按期净收益、以经过的日历时间（365 天/年）年化，跨度不足 30 天或少于 2 期时年化类指标为 nil |
| `DecayAnalysis` | `ColumnAnalysis.Decay` | `lagRing` 保留最近若干决策的因子列；延迟 `L` 的 IC 是 `L` 个决策前冻结的因子值对当前标签的相关，`Retention` = 该延迟平均 Rank IC / 同一批决策上延迟 0 的平均 Rank IC；半衰期对 `Retention`（及排名自相关）随**延迟**做 `ln\|v\|` 的最小二乘拟合（同号点、至少 3 个、速率为正，否则 `Reason`），不拟合标签期限上的 IC 曲线，因为更长期限是另一个累计收益 |
| `GroupAnalysis` | `LabelAnalysis.Groups` | 分组由 `decisionGroups` 在决策时刻按 `research.group` 的 DataSeries 字段读出；缺失/NULL/空串的标的并入 `Unlabeled` 组（`Group` 为空），只影响本报告；`Contribution` = 组内 `Σ(x-x̄)(y-ȳ)` / `√Sxx√Syy`（全截面均值与方差），所以各组之和精确等于该决策的 Pearson IC；`MeanContribution` 对有效决策数取均值（缺席的组该次计 0），各组之和等于平均 IC；组内多空是按因子值三等分（每侧 `配对数/3`，至少 6 个配对）的最高减最低 |
| `RedundancyAnalysis` | `StrategyAnalysis.Redundancy` | 报告而非筛选，不删除任何列：对非 `score` 列按 \|平均截面相关\| 做完全连接层次聚类，阈值固定 `RedundancyThreshold` = 0.7，null 相关视为不相似；代表列取 `\|RankICIR\|` 最大者（在最短期限标签上），样本内选出，仅作建议；少于两个非 `score` 列时为 nil |
| `FactorReturnAnalysis` | `StrategyAnalysis.FactorReturns` | 逐决策把每个标签的收益对所有非 `score` 因子列同时回归（各列截面 z-score、含截距）；覆盖不足有标签标的一半的列该次不参与，完整样本少于 3×参数数时整次无效；系数是每一个截面标准差暴露的收益，样本内描述，不是因果；时间序列汇总的 `t_stat`/`p_value` 与 `ICStats` 同一 HAC 检验，**未做多重检验校正** |

不变量：（1）评估设置只改变报告，不进入 `StrategyHash`/`ManifestID`，实盘不使用；（2）每个新统计只用传入 `Evaluate` 时已成熟、可见的标签与已冻结的因子值，没有前视；（3）旧事件缺少新字段时照常分析，对应对象为 nil/空，不推断；（4）不可得的数值一律为 null，不输出 0、NaN、Inf；（5）对 map 的累加按排序后的键进行，结果逐位确定。

开发端 `/factor` 的预览编译独立表达式规格。启用研究后，工作台将 `BanDataDir/factor-archives` 中的归档快照传给现有 `research` 命令，使用表达式或内置 `momentum-vol` 定义及 `top-bottom-k-v1` 组合。默认执行账户隔离，资金费口径可声明 `execution.funding_policy: explicit-zero` 或 `required-stream`。结果查看器直接读 CLI 的清单与统计摘要、评估事件（标签名、IC、Rank IC、五分位收益）、组合事件与 panel 行。未成熟标签与关闭 panel 的行为遵循 CLI。任务上限为单个开发端实例同时运行一个，每任务 10 分钟、归档快照 128 MiB、输出 64 MiB，`BanDataDir/factor-research` 最多保留 32 个任务目录，由本地管理员清理。结果页展示运行问题与不完整决策的逐流明细；评估已成熟但没有任何可计价的前向收益时提示 `decision.expiry_ms`。页面自带示例用 1h 收盘价作价格流，因此设 `decision: {expiry_ms: 3600000}`。

### 9. 统计套利（配对、多腿篮子与截面残差套利）

`strategies/statarb/pairs.go`（固定配对 `fstatarb.RegisterPairs`）、`strategies/statarb/rolling_pairs.go`（滚动重选配对 `RegisterRollingPairs`）、`strategies/statarb/baskets.go`（多腿协整篮子 `RegisterBaskets` / `BuildBasketsRegistration`）与 `strategies/statarb/pca_statarb.go`（截面残差 `RegisterResidualStatArb` / `BuildResidualStatArbRegistration`）共用 `compilePairsPlan` / `compilePairsLogPlan`（未挂载自定义特征时统一为 `pairs-log-v1` 对数价格节点，满足 CSE 与 `ComputationGroup` 共享计算要求）；两腿与多腿篮子共用 `stat.NewBandTrader`/`stat.NewCopulaTrader` 与统一在线价差估计器 `stat.NewSpreadEstimator`（每个实例服务单一价差/篮子，Stop / MaxHold 平仓后阻塞再入场，直到 z 回到回归带或越过平仓时所在一侧的零线：`BandTrader.blockSign`，`Exit=0` 时只有过零才解锁）。自定义组合 builder 搭配 `lifecycle-v1` 时，`ResolvePolicy` 会把默认 allocation 写入 manifest，因此 `runner.Config.AllocationDefaulted`（在 `resolvePortfolioPolicy` 中、用户原本未写 allocation 时置位，不入 manifest/JSON）区分“默认填充”与“用户显式配置”：未显式配置时 `PreserveIdealWeights` 为真，builder 给的权重（配对对冲比、篮子腿比例）原样交给策略选择/过渡；显式写了 allocation 则仍按其重新分配。参数扫描的每个 trial 以自己的 allocation 重新判定。`Registration`（`runner/definition.go`）封装定义编译、每运行私有组合工厂与校验器，`Registry.Install` 将其装入某个注册表，便于在不改动 `Default()` 的前提下检查或单测策略装配。

- **在线两腿价差估计器**（`SpreadModel`、`Copula`、`KalmanDelta`、`KalmanVe`、`DynamicHedge`）：
  - `""` / `"log_ols"`（默认）：对数价格滚动窗口 OLS `ln(Y) = α + β·ln(X)`，名义对冲比 `NotionalBeta = β`。
  - `"raw_ols"`：原始价格滚动窗口 OLS `Y = α + β_raw·X`，1 单位 Y 配 `-β_raw` 单位 X，换算为美元名义对冲比 `NotionalBeta = β_raw · (priceX / priceY)` 输出至 `TargetPortfolio`，跨配对风险平价使用无量纲 `Std / priceY`，`pairsTracker` 仍按精确简单收益率记账。
  - `"tls"`：对数价格二维对称正交回归（Deming / Total Least Squares），满足交换 Y/X 时斜率严格互为倒数 `β_YX · β_XY = 1` 且 `Z_YX = −Z_XY`，消除因变量选择偏差。
  - `"kalman"`：复用 `stat.KalmanPair`（中心化对数坐标下随机游走斜率/截距，`KalmanDelta` 默认 `1e-4` 对应 `ProcessVariance = δ/(1−δ)`，`KalmanVe` 默认 `1e-3`），预热满 `Window` 步后激活，以更新前一步预测新息 `Z = Error / sqrt(Variance)` 作为无前视在线 Z-Score；设 `DynamicHedge: true` 时持仓对冲比随在线斜率连续更新，默认（`false`）入场冻结。
  - `"ratio"`：价格比值 `R = Y / X` 滚动均值与标准差布林带 `Z = (R − mean) / std`，固定等额美元中性对冲 `NotionalBeta = 1.0`（`wY = +0.5·pos·G, wX = −0.5·pos·G`）。
  - `"return_diff"`：滚动窗口累计收益率差 `(Y/Y_0) − (X/X_0)` 的 Z-Score，固定等额美元中性对冲 `NotionalBeta = 1.0`。
  - `"copula"`（`stat/copula.go:RollingCopula`、`CopulaTrader`、`CopulaConfig`）：在长度为 `Window` 的滑动窗口上对双腿做无前视中位秩经验分布变换 `u_t = (less + 0.5·eq) / N ∈ (0, 1)`（`u` 为 Y 腿、`v` 为 X 腿），估计滚动 Kendall `τ` 并计算双向解析条件分布概率 `ProbYGivenX = P(U ≤ u_t | V = v_t) = ∂C(u,v)/∂v` 与 `ProbXGivenY = P(V ≤ v_t | U = u_t) = ∂C(u,v)/∂u`，名义对冲比取同窗口对数 OLS 斜率 `NotionalBeta = β`，`Z` 为满足交换反对称性 `Z(X,Y) = −Z(Y,X)` 的保守正态分位错价分 `CopulaProbitScore`。支持 6 种 `CopulaFamily`：`"empirical"`（Nadaraya–Watson 高斯核平滑经验条件分布，基于窗口前 `N−1` 个秩样本消除当期自包含偏置）、`"gaussian"`（`ρ = sin(πτ/2)`）、`"clayton"`（下尾相依，`τ > 0` 时 `θ = 2τ/(1−τ)`）、`"gumbel"`（上尾相依，`τ ≥ 0` 时 `θ = 1/(1−τ)`）、`"frank"`（对称无尾偏，基于 16 点 Gauss–Legendre 求积计算一阶 Debye 函数 `D_1(θ)` 并由保护牛顿-二分法确定性反解 `τ(θ)`）以及默认 `""`/`"auto"`（按窗口最大对数似然/最小 AIC 在 `gaussian`/`frank`/`clayton`/`gumbel` 中自动择优，`τ ≤ 0` 时安全回退至 `gaussian`/`frank`）。均值回归模式下（`Band.Mode` 默认），同时满足 `P(U ≤ u | V = v) ≤ LowerProb`（默认 `0.05`）且 `P(V ≤ v | U = u) ≥ 1 − LowerProb` 时开多价差 `+1`（买 Y 卖 X）；同时满足 `P(U ≤ u | V = v) ≥ UpperProb`（默认 `0.95`）且 `P(V ≤ v | U = u) ≤ 1 − UpperProb` 时开空价差 `−1`（卖 Y 买 X）；持仓期当双向条件概率回到或穿越 `[0.5 − ExitBand, 0.5 + ExitBand]`（`ExitBand` 默认 `0`，即穿越 `0.5`）时平仓，支持 `CopulaConfig.StopProb`（或 `Band.Stop` 转换尾部概率）止损与 `Band.MaxHold`；当 `SpreadModel == "copula"` 且 `Band.Entry/Exit` 留零时自动从 `LowerProb/UpperProb/ExitBand` 推导等效分位阈值。
- **交易方向模式**（`BandConfig.Mode`）：`""` / `"reversion"`（默认均值回归：`z ≤ −Entry` 做多价差 `+1`、`z ≥ Entry` 做空价差 `−1`，`|z| ≤ Exit` 平仓（`Exit == 0` 时为 z 过零平仓：多头 `z ≥ 0`、空头 `z ≤ 0`），`|z| ≥ Stop` 止损并阻塞）；`"momentum"`（顺势突破：`z ≥ Entry` 追多价差 `+1`、`z ≤ −Entry` 追空价差 `−1`，回落至 `z ≤ Exit`〔多〕或 `z ≥ −Exit`〔空〕平仓，`Stop > Exit` 时反向跌破 `z ≤ −Stop`〔多〕或 `z ≥ Stop`〔空〕止损并阻塞直至 `|z| ≤ Exit`；Copula 模式下对应 `pYX ≥ UpperProb && pXY ≤ 1 − UpperProb` 追多、`pYX ≤ LowerProb && pXY ≥ 1 − LowerProb` 追空）。
- **入场外生状态门控与可编程特征过滤**（`checkPairEntryAllowed`，**仅在空仓拟开新仓时判定，绝不阻拦已有持仓的止盈、止损、到期或缺腿平仓**）：
  - **Beta 守卫与 OU 半衰期门控**（`MinBeta`、`AllowNegativeBeta`、`MinHalfLife`、`MaxHalfLife`、`RollingPairsSpec.OnlineHalfLifeGate`）：默认要求 `NotionalBeta > max(0, MinBeta)`（`AllowNegativeBeta && MinBeta > 0` 时要求 `|NotionalBeta| > MinBeta`）；启用半衰期门控时对当前窗口价差序列调用 `stat.FitOU` 校验 `DiscreteHalfLife ∈ [MinHalfLife, MaxHalfLife]`。
  - **滚动对数收益相关门控**（`MinRollingCorr`、`CorrWindow`）：经 `stat.RollingReturnCorr` 追踪 `CorrWindow` 根决策 bar（`MinRollingCorr > 0 && CorrWindow == 0` 时缺省取 `Window`，`≥ 4`）内连续 1-bar 对数收益的 Pearson 相关系数，要求 `RollingCorr ≥ MinRollingCorr`（缺腿恢复首根重置锚点，不计跨缺口跳变）。
  - **价差 Hurst 指数门控**（`MinHurst`、`MaxHurst`）：经 `stat.HurstExponent` 在当前价差窗口（`Window ≥ 8`）上按多滞后阶数方差尺度回归 `0.5·ln E[(s_{t+τ} − s_t)^2] ~ H·ln τ` 估计广义 Hurst 指数 `H ∈ [0, 1]`（均值回归平稳序列 `H < 0.5`，随机游走 `H ≈ 0.5`，趋势发散 `H > 0.5`），要求落入 `[MinHurst, MaxHurst]`。
  - **价差 Wilder RSI 门控**（`SpreadRSIPeriod`、`SpreadRSIUpper`、`SpreadRSILower`）：经 `stat.WilderRSI` 计算当前价差窗口（`Window ≥ SpreadRSIPeriod + 1`；设 `Upper/Lower` 未设周期时默认 `14`，设周期未设阈值时默认 `70 / 30`）的 Wilder RSI；均值回归模式下做空价差 `−1` 要求 `RSI ≥ SpreadRSIUpper`、做多价差 `+1` 要求 `RSI ≤ SpreadRSILower`，顺势突破模式下方向相反。
  - **逐腿自定义因子特征与可编程入场钩子**（`ExtraFeatures`、`FeatureExprs`、`EntryFilter`、`PairFilterContext`）：可通过 `ExtraFeatures func(runner.FactorContext) map[string]*fcore.Node` 或表达式 `FeatureExprs map[string]string` 将任意 K 线字段及 `factor` 技术/时序算子（如成交量均线、个币 RSI/ATR/波动率）以 `feat:<name>` 输出列并入同一 `fcore.Plan`（自动纳入存储输入字段订阅、预热长度推导与 `kline.close` 节点 CSE 去重）；当拟开仓通过前置声明式门控后，调用 `EntryFilter(ctx PairFilterContext) bool`（暴露当期无前视 `DecisionTime`、`Pair`、`ProposedSide`、`Z`、`Beta`、`HalfLife`、`RollingCorr`、`Hurst`、`SpreadRSI`、`CopulaProbYGivenX`、`CopulaProbXGivenY` 及两腿有效特征映射 `FeaturesY`/`FeaturesX`），返回 `false` 则拦截开仓且不污染状态机。
  - **脚本钩子**（`runner/script_hooks.go` 与 `strategies/statarb/script_pairs.go`，只依赖 runner 自己定义的 `ScriptCaller`/`ScriptCall`/`ScriptRef`，不 import `script`；由 `script/hosts.RunnerScriptRef(prog)` 适配编译后的脚本，适配器负责 dry-run 并拒绝 notify/trade/ui 副作用；Pure 槽位：无能力、时钟=决策时间、种子由身份推导）：`RegisterScriptPairs`/`RegisterScriptRollingPairs` 把 slot=`entry_filter` 脚本 `allow(ctx)->bool` 适配为 `EntryFilter`（与原生过滤 AND，只拦截新开仓；脚本异常默认拒绝并写入 `ScriptHookAudit`，`OnError:"allow"` 须显式），注册名 `<base>-js-<identity12>`；`RegisterScriptPortfolio` 把 slot=`portfolio` 脚本 `build(ctx)->{weights}` 注册为 `PortfolioFactory` `js-<name>-v<identity12>`（输入为冻结 Frame 的 symbol 视图，保留 `validity`；输出校验 symbol∈investable∩tradable、有限数、`MaxWeight`/`MaxGross`；异常使决策失败）。`identity12` = sha256(脚本内容哈希+Params+OnError+Timeout+MaxGross+MaxWeight) 前 12 位，版本变化即新名，旧持仓按旧名恢复（旧版须先注册）。无新增 YAML 键；未注册的 `js-`/`-js-` 名字报错带版本提示。不支持脚本标量因子与脚本退场，脚本版 `PortfolioPolicy` 未实现（阻塞点：`Propose` 同时决定持仓/退场/账本对账，状态需 `StateVersion/LedgerCursor` 与 `MaxPortfolioStateBytes` 约束，且与“退场由状态机决定”冲突）。
- **持仓期冻结对冲比退出 Z 一致性**（`SpreadEstimator.EvalFrozenZ`、`DynamicExitZ`）：入场后模型斜率与名义对冲比冻结（除非 `DynamicHedge: true`）；默认（`!DynamicExitZ && !DynamicHedge`）在线性回归模型（`log_ols`/`raw_ols`/`tls`）下按当前滚动窗口与入场冻结斜率计算退出/止损 Z-Score（`ddof=1`），在 `kalman`/`ratio`/`return_diff` 下保持与入场同尺度的当期模型 Z-Score，在 `copula` 下直接由 `CopulaTrader` 按当期双向条件概率判定退场。
- **持仓期免漂移调仓缓冲带**（`DriftBand`）：当 `DriftBand > 0` 且某配对当前决策轮未发生开平仓或方向切换（`st.pos == prev`）时，按上一轮输出权重随两腿价格和策略 `Budget.NAV` 自然漂移后的交易前权重 `(preWY, preWX)` 与当前决策轮理论目标权重比较；若 L1 偏离 `|idealWY − preWY| + |idealWX − preWX| < DriftBand`，保持 `(preWY, preWX)` 不触发微调（若所有配对总敞口因漂移超 `1` 则将超额的缓冲配对回退到理论权重，保证总敞口严格 `≤ 1`）。`pairStats` 以 `(preWY, preWX)` 为换手基准记账（缓冲轮次主动换手为 0），与账本成交和 `PairsResidual` 精确对账。
- **跨配对风险平价分配**（`WeightMode`、`MaxPairGross`）：`WeightMode` 为 `""`/`"equal"`（默认）时每对开仓固定分配 `Gross`；为 `"inverse_vol"` 时将可用配对总预算 `TotalGross = Gross × 可用配对槽位数` 按当前持仓配对价差残差标准差 `point.Std` 的倒数归一化分配（注水法裁剪单对上限 `MaxPairGross`，未设时默认 `min(TotalGross, 2×Gross)`，被不可用跳过的配对仍不放大总预算），总敞口严格 `≤ 1`。
- **周期性滚动重选配对**（`RegisterRollingPairs`、`RollingPairsSpec`）：注册定义名 `<name>` 与组合工厂 `<name>-rolling-pairs-v1`。
  - **候选池与 PIT 交互**：`Candidates` 为空时默认取运行宇宙 `Universe.Investable` 全部品种（由 YAML `pairs` 提供，无需在 Go 代码硬编码符号），非空时取子集（在 `UnavailableSymbols` 中的缺数据品种自动跳过，其余缺失品种报错；有效候选不足 2 个且因 `UnavailableSymbols` 缩减时输出 `pairs-all-unavailable` 空仓）。因不静态绑定 `PITPairs`，Weights 回测走通用 `pitReduceUniverse`：中途退市/缺数据的品种从当轮宇宙剔除，含该品种的持仓配对立即以 `leg_missing` 平仓，且重选仅在当轮可交易且观测有效的品种中筛选，其余配对继续交易不跳过决策轮。
  - **形成期与筛选规则**：维护有界环形历史缓冲区 `max(FormationBars, Window)`，满 `FormationBars`（`≥ 20`）起每隔 `ReselectBars`（`≥ 1`）根决策 bar 严格使用 `≤ t` 已收盘观测无前视重选至多 `PairCount`（默认 `5`）对，且同一品种当期最多入选 `MaxPerSymbol`（默认 `2`）次；并列得分严格按 `(Y 符号, X 符号, SID)` 确定性打破，保证重复运行逐位一致；当期 0 对通过筛选时附诊断 `rolling-pairs-empty-selection`（无退场仓位时输出显式空 `map[int32]float64{}`）。支持两种 `SelectionMethod`：
    - `"cointegration"`（默认）：要求形成期对齐有效覆盖率 `≥ MinCoverage`（默认 `0.9`）且对数收益相关系数 `≥ MinCorr`（默认 `0.5`），双向运行 `stat.EngleGranger`（含截距，`ADFLags`）与 `stat.FitOU`，筛选斜率通过 Beta 守卫、残差 `ADF.TStatistic ≤ MaxADF`（默认 `-2.86`）且 `DiscreteHalfLife ∈ [MinHalfLife, MaxHalfLife]`（`MaxHalfLife` 默认 `FormationBars`）的候选方向（双向通过取 ADF 更负者），按 ADF 升序贪心选取。
    - `"distance"`（Gatev 最小距离法）：覆盖率达标且对数收益正相关（`MinCorr == 0` 时要求 `> 0`，否则 `≥ MinCorr`），将形成期首根共同有效价归一化为 `1.0` 计算归一化价格平方偏差之和（按覆盖率折算到 `FormationBars`），选斜率合法且距离最小者（双向均合法时取 `|β − 1|` 更小者）。
  - **预热与换期交接（`HandoffMode`）**：新入选配对用 `t` 之前的可见历史观测预热 `RollingSpread`（`Window` 默认 `FormationBars`），当轮即可产生信号，已连任配对保留原状态机与持仓。`HandoffMode` 为 `""`/`"graceful"`（默认）时，未连任但仍持仓的旧配对转入只退不进池（保留冻结 `Beta` 与 `BandTrader` 直至止盈/止损/到期退出，绝不再开仓）并占用配对槽位，新配对按排名使用剩余槽位（同品种对反向亦阻塞至退场完成），任意时刻总开仓对数 `≤ PairCount`、总名义敞口 `≤ 1`；为 `"immediate"` 时换期当根直接平掉未连任持仓配对（`Episode.Reason = "reselect"`）。
- **多腿协整篮子**（`strategies/statarb/baskets.go:RegisterBaskets`、`RegisterBasketsParams`、`BuildBasketsRegistration`、`BuildBasketsParamsRegistration`、`BasketsSpec`）：注册定义名 `<name>` 与组合工厂 `<name>-baskets-v1`，每个 `BasketDef` 声明 2..12 个互异标的。
  - **篮子权重估计（`WeightMethod`、`UseRawPrice`）**：`"fixed"`（当显式给出 `BasketDef.Weights` 且 `WeightMethod == ""` 时自动选用，按单位篮子总敞口 `Σ|w_i| = 1` 归一化）；`"johansen"`（`Weights` 为空时的默认方式，在滚动 `Window` 对数价格或 `UseRawPrice: true` 原始价格上运行 `stat.Johansen(levels, JohansenSpec{Intercept: true, DifferenceLags})`，取首特征向量 `CointegratingVectors[0]` 并固定符号使首个非零分量 `beta[0] > 0`，可选开启 `RequireCointegration` 按 `Confidence ∈ {0.90, 0.95, 0.99}` 执行 `IsCointegrated` 入场门控）；`"multivariate_ols"`（以 `risk.LeastSquares` 将第 0 腿对 `[1, leg_1, ..., leg_{k-1}]` 中心化回归，共线退化时启用微幅岭回归回退，取 `[+1, -b_1, ..., -b_{k-1}]`）。`UseRawPrice: true` 时自动按 `beta_i · price_i` 换算为美元名义单位权重。
  - **持仓与风控**：入场前支持 `FitOU` 半衰期门控 `[MinHalfLife, MaxHalfLife]`；默认（`!DynamicWeights`）持仓期冻结入场单位权重并在滚动窗口上按冻结向量评估退出/止损 Z-Score（`evalBasketCombinationZ`），`DynamicWeights: true` 时随每轮重估连续更新；支持 `BandConfig`（`"reversion"` 与 `"momentum"`）及 `MaxHoldBars`、`DriftBand`、`WeightMode`（`"equal"` / `"inverse_vol"` 按无量纲单位名义波动率分配）、`GrossPerBasket` 与 `MaxGross`。PIT 缺腿时当轮立即以 `leg_missing` 平仓并暂停，`UnavailableSymbols` 整轮优雅跳过；多腿记账器 `basketStats` 写入 `Result.Pairs` 并与 `PairsGrossPnL`/`PairsNAVReturn`/`PairsResidual` 精确对账。
- **截面 PCA / 基准残差 `s-score` 统计套利**（`strategies/statarb/pca_statarb.go:RegisterResidualStatArb`、`RegisterResidualStatArbParams`、`BuildResidualStatArbRegistration`、`BuildResidualStatArbParamsRegistration`、`ResidualStatArbSpec`）：注册定义名 `<name>` 与组合工厂 `<name>-residual-statarb-v1`，直接作用于时点可投资池 `Universe.Investable`。
  - **公共因子抽离（`FactorModel`）**：`"pca"`（默认，在滚动 `Window` 根 1-bar 简单收益率上运行标准化 `stat.FitPCA` 提取前 `NumFactors`〔默认 3〕个特征组合收益率，再用 `risk.LeastSquares` 逐币种回归提取特质收益残差 `eps_{i,t}`）；`"benchmarks"`（显式指定 `Benchmarks` 如 BTC/ETH，将各币种收益率对基准收益率做多元 OLS 提取残差与基准 Beta）。
  - **OU 拟合与中心化 Avellaneda-Lee `s-score`**：在尾部 `OUWindow`（默认 `Window`）上累加残差序列 `X_i` 并运行 `stat.FitOU(X_i)`，计算平稳标准差 `sigma_eq = InnovationStd / sqrt(1 - (1+b)^2)`；跨截面存在至少 2 个有效 OU 资产时对偏离 `X_{i,last} - Equilibrium` 去截面均值得到中心化 `s_i = (X_{i,last} - m_eq_centered) / sigma_eq`，入场要求离散半衰期落入 `[MinHalfLife, MaxHalfLife]`。
  - **单资产状态机与中性化组合构造**：`s_i ≤ -EntryS`（默认 1.25）开多残差（`+1`），`s_i ≥ +EntryS` 开空残差（`-1`），多头 `s_i ≥ -ExitLongS`（默认 0.50）平仓，空头 `s_i ≤ +ExitShortS`（默认 0.50）平仓，`|s_i| ≥ StopS` 或达到 `MaxHoldBars` 止损并阻塞至回归带内，标的离开 `Investable` 或数据缺失时立即强制平仓。活跃意愿（`"equal"` 下 `±1` 或 `"inverse_vol"` 下 `±1/sigma_eq`）经 `stat.FactorNeutralWeights`（活跃标的较少时自动引入基准或宇宙内可交易被动对冲腿）投影到严格美元中性（`Σ w_i = 0`）与因子 Beta 中性（`B^T w = 0`）子空间，缩放到 `TargetGross`（默认 1.0），在保持双中性约束下交替投影施加单币上限 `MaxWeightPerAsset`，并支持 `DriftBand` 免漂移缓冲。

### 10. 结果统计（`Result.Attribution` / `Result.Pairs`）

`Result` 与运行产物（`run.json` 的 `Results[]`、`run-completed` 事件）按 Go 字段名序列化（无 json 标签，键名即字段名，首字母大写）；以下字段均 `omitempty`，消费方按结构体解码时忽略未知字段即可。

**多空腿归因 `Result.Attribution`**（仅 Weights 模式，账本存在时；factor 与 statarb 通用）。`Run` 对 `Book` 调用 `EnableAttribution`，并在每个决策时刻（NAV 事件处）调用 `SampleExposure`。累加器位于账本所有改变持仓数量/标记价/现金的入口：`Mark`（按旧数量重估到新标记价）、`Execute` 与 `ExecuteAllocation`（成交前先把旧数量重估到成交报价，再按持仓变化拆分多/空腿换手）、`ExitAtLastMark`（含惩罚）、`resolveRecovered`（惩罚退回与缺口损失）、`ApplyTerminalSettlement`（按结算价与最后标记价之差）、`ApplyFunding`/`accrueFunding`（只改账户级 `Funding`）。补丁（Patch）模式与 policy 路径共用 `Execute`/`ExecuteAllocation`，无其他入口。字段（货币额，成本为正数）：

- `InitialNAV`、`FinalNAV`；`LongPnL`/`ShortPnL`（价格变动盈亏，按价格变动时持仓方向归入多/空腿，未扣成本）及 `LongPnLPct`/`ShortPnLPct`（占初始 NAV）。
- `LongTurnover`/`ShortTurnover`：成交名义额按腿拆分（多头腿数量 `max(q,0)`、空头腿 `min(q,0)` 的变动），符号翻转两腿都计，二者之和等于 `Book.Turnover`。
- `AvgLongExposure`/`AvgShortExposure`：决策时刻多/空头总市值 / NAV 的均值，`ExposureSamples` 为样本数。
- `Fees`、`Slippage`、`Funding`、`PITCost`（= `PITGapLoss + PITDelistLoss`）。
- 对账：`FinalNAV − InitialNAV = LongPnL + ShortPnL − Fees − Slippage − Funding − PITCost + Residual`，`Residual` 仅为浮点舍入（测试断言 `|Residual| < 1e-9 × InitialNAV`）。
- `TopSymbols`（至多 20 个，按 `|Net|` 降序）：`Symbol`、`PnL`、`Costs`（该标的的费用+滑点+PIT 成本，不含资金费：资金费是账户级一项，只在 `Funding`）、`Net = PnL − Costs`、`NetPct`（占初始 NAV）、`Share = Net / Σ|Net|`（范围 [-1,1]，接近 ±1 表示单一标的决定结果）；所有标的的 `Net` 之和等于 NAV 变化加 `Funding`（`Share` 与集中度只看品种 `Net`）。
- 累加器是账本的纯旁路观察者，开启前后 NAV 序列逐位一致（`attribution_test.go`）。

**配对与篮子独立结果 `Result.Pairs`**（`RegisterPairs`、`RegisterRollingPairs` 与 `RegisterBaskets` 策略；滚动配对按运行中曾入选的不同有向配对 `Pair{Y, X}` 首次入选顺序汇总，多腿篮子以 `Y=篮子名, X=对冲腿拼接` 汇总）：`PairResult{Y, X, Episodes, EpisodeCount, PnL, Trades, Wins, WinRate, InMarketBars, Bars, PausedBars, AvgHoldBars, LastBeta, Turnover, Unavailable, UnavailableLeg}`（后两项仅整次运行被跳过的配对/篮子有值，见上“不可用的腿”）。

- `Episodes[]` 为 `PairEpisode{StartMS, EndMS, Dir(+1 做多价差/-1 做空), EntryZ, ExitZ, Beta(入场冻结), Bars, Reason, PnL}`；总量上限 400 条在各对间均分（每对至少 10 条，保留最早的），真实数量见 `EpisodeCount`；`run-completed` 事件行整体序列化 `Result`，体量受该上限约束。`Reason`：`exit`（|z| ≤ Exit；`Exit == 0` 为过零）、`stop`（|z| ≥ Stop）、`maxhold`、`reselect`（`RegisterRollingPairs` 在 `HandoffMode: "immediate"` 换期平仓）、`leg_missing`（腿缺数据被平仓并暂停，`ExitZ=0`）、`end`（运行结束时仍持仓，`EndMS` 为最后一次决策时间）。`Bars` 为持仓决策数（含入场当期，不含平仓当期）。
- 记账：`pairsTracker` 随 builder 一起由 portfolio factory 创建（`Config.observe` 经 `RunObservers` 在运行结束时汇总；`PreparePortfolioConfig` 在其为空时创建，`Run` 只在为空时创建，所以入口先 Prepare 再 Run 的路径同样有效；`Run` 开始时调用 `reset` 清空记账，同一已 Prepare 的 Config 再次运行也不会累计，但 builder 自身的交易状态按既有约定仍应只用于一次运行），只写不读，不改变 builder 输出的权重。每个决策，该对上一次决策的目标权重（`wY`、`wX`，即叠加进净权重之前的两项）持有到本次决策，收益为 `wY·rY + wX·rX`（`rY/rX` 为两腿在相邻决策之间的简单收益，取自 builder 输入的对数价字段）乘以上一次决策的 `Budget.NAV`；`PnL` 为累计值占初始 NAV 的比例，持仓期的收益同时累加到当前 `Episode.PnL`。同一品种出现在多对时按各对权重自然拆分。
- `Bars` = 双腿有效且回归窗口已满的决策数；`PausedBars` = 因某腿缺数据暂停的决策数；`InMarketBars` = 持仓决策数；`AvgHoldBars = InMarketBars / Trades`（运行结束时仍持仓的一次计入 `Trades`，`Wins` 以 `PnL>0` 计）；`LastBeta` 为最近一次入场冻结的 Beta；`Turnover` 为决策时刻 `|Δ wY| + |Δ wX|` 的累计（NAV 比例，是成本的代理，成本不分摊到各对）。
- 对账（`Result` 上）：`PairsGrossPnL` = 各对 `PnL` 之和，`PairsNAVReturn` = `Book.NAV / InitialNAV − 1`，`PairsResidual = PairsNAVReturn − PairsGrossPnL`，即成本（费用、滑点、资金费、PIT 成本）加执行近似残差（账本按延迟后的价格成交、权重在决策之间随价格漂移、各对共享品种时账本按净权重成交）。成交价与决策价一致且无延迟差时残差等于成本的相反数。

**Panel 行开关**：`research.panel: none`（`Config.Panel`，默认 `all`）使 `JSONOutput` 不再写每个决策的“品种数×列数” panel 行（`Decision` 与 `DecisionAllocation`）；`{"Kind"...}` 事件行、`Result.Summary`（由 runner 的 `Accumulator` 在内存中累计，不读取已写出的行）与所有账本数值不受影响。

### 11. Web 因子视图

因子目录用 `factor:<注册名>` 标识定义，独立于配置中的运行策略 ID。内置 `momentum-vol` 声明版本 `1`、默认决策周期的 `kline.close` 输入，以及窗口、组合规模、研究面板和源事件决策参数。扩展策略可以注册自己的声明。旧注册只有名称和 ID，声明查询返回独立的数据副本，不运行策略构造器。声明描述已有 YAML 字段，实际参数校验由各自的 CLI 解析器和策略定义执行。

开发端统一回测报告用 `run.json` 确定策略与账户，用 `resolved.json` 展示解析值及来源，并分页读取 `events.jsonl` 中的目标决策。选择一条决策可查看权重或分配值、按组合 ID 关联的接受事件，以及同快照的因子列。因子值保留产物中的 JSON 类型和有效性。损坏事件行会标记为部分可读。快照无法归属单一因子计划时，仅显示可确认的决策与接受事件。

实盘 `/dash/factor` 和 `/dash/exec` 从内嵌账户或 Hub 只读传输取得因子虚拟持仓与最新已接受计划中的目标步数。再平衡时间取该计划中非沿用的因子目标对应的决策时间。实盘启动入口在启用 API 时发布当前订阅，`/dash/factor` 通过订阅当前代按策略查询配对模型状态。

### 12. 基本面、成分与日频面板

**基本面是旁路输入，不是快照流。** 快照流的语义是“每个标的在 `EventTime <= GridTime` 的最新一行，缺失即屏障不完整”。基本面不满足它：当前报告是已发布版本中报告期最新的一期（不是 `EventTime` 最新的一行），派生视图需要上一期与去年同期，没有报告的标的应得到无效值而不是让整轮决策失败。因此 `fin-field` 节点不进入 `Plan.Inputs()` 与快照需求，由 `SideInputs.Fin` 提供 `fin.FinTimeline`，每个标的每个报表视图持有一个 `fin.FinCursor`。

时点规则只有一条：网格时刻 `GridTime`（bar 的 END）只能看到 `pub_ms <= GridTime` 的行，恰好在网格时刻发布的报告当根可见，两根 bar 之间发布的报告下一根可见，修订从其自身发布时间起可见。各运行形态走同一段代码：

| 形态 | 时间线来源 | 游标推进 |
|---|---|---|
| `Session.Evaluate` | `SetSideInputs` | `sessionSide.begin` 每网格对活跃标的 `Advance(GridTime)`；未发布新行时每视图一次比较、零分配 |
| `Plan.BatchWith` | 参数 `SideInputs` | 每个标的连续区间内 `SeekTo` 起点后顺序推进 |
| 回放 `Run` | `Config.Fin`，否则 `Config.FinLoader` 按 chunk 窗口加载一次 | 同 Session |
| 实盘 `Live` | `Config.Fin`，否则由 `Config.FinLoader` 建 `FinStore` | 候选会话 `fork` 复制游标，`commit` 后生效；`RefreshFundamentals` 原子替换集合，下一轮决策重新定位游标 |

取值有效性：首份报告发布前、视图不含该字段、所需基期不存在为 `Missing`；单元格未披露为 `Null`；增长率基期为 0 为 `NonFinite`；当前报告发布时间距网格超过 `MaxAge` 为 `Stale`。节点身份包含报表与视图（`Source`）、字段与派生视图（`Field`）、陈旧上限（`MaxAge`）。基本面没有入库时间维度，`ReplayTime` 不限制它。

**成分** 由 `SideInputs.Membership` 提供，三个用途：布尔叶子（`Member` 等，`[start, end)` 区间包含网格时刻为 1）；行业组算子的分组键（`GroupField` 为分类体系名，逐网格取 `GroupCode(refdata.SectorPrefix(体系), sid, GridTime)`，无分类的标的输出 `Missing`；`GroupField` 为空时沿用内置赛道字典）；宇宙筛选（`RollingUniverseConfig.Group`/`ExcludeGroups`：`mode: members` 每个网格取该组的存活成分，`rolling_liquid_top` 下排名只在合格成分内进行且两次重组之间离开成分的标的立即移出）。

**决策网格与 bar 时间戳。** 日历市场的 K 线标签约定（`doc/project/09_calendar.md`）：日线及更长周期 bar 的 `TimeMS` 是其首个交易日在日历时区的当地零点（A 股日线为前一日 16:00 UTC），`EndMS` 是最后一个出 bar 时段的真实收盘（15:00/16:00 当地），日内 bar 从首个出 bar 时段的开盘起算、按日截断（A 股 1h：09:30、10:30、13:00、14:00）。因子存储输入把 `EventTime` 与 `AvailableAt` 设为 `EndMS`，所以日线在收盘时可见，而不是在标签时刻。决策网格只有一条规则，`fcore.GridClock`（`factor/core/grid_clock.go`）：会话日历下网格点就是 `market/calendar.Grid` 的 bar 结束时刻（与时序引擎的 `cal.Bind(tf).Align`、聚合器同源，含夏令时），24x7 下是 `offset + k*interval` 的 UTC 倍数（3d/1w 取 `barGridOrigin`）。回放（`decisionGrid`、`replayInput`）、实盘（`Live.ValidateWarmup/advanceWarmGrids`、`runtime/shared_sources.go:closesDecisionGrid`）与研究面板（`fpanel.NewPanelGrid`，1d 的 `Times` 与 `GridClock` 逐点相同）使用同一个时钟。`classify` 要求 `row.EventTime == required.EventTime`：网格即 bar 结束时刻时，恰好在 T 收盘的那根 bar 才是被要求的 bar，该等式正确；其他日历的流必须使用 `AsOfField`（最新 `END <= T`）。
 - 参考日历：`Config.Decision.GridCalendar`/`GridCalendarID`（不进 YAML）由 `entry/factor_grid.go:bindFactorGridCalendar` 在存储回放与实盘入口按多数日历（`fpanel.MajorityCalendar`，平局取最小 id，24x7 记为“24x7”）自动绑定；参考日历为 24x7 时保持 UTC 网格；日历不覆盖运行窗口时以 `factor_grid_calendar_range` 失败。无法解析日历的品种（`Instrument.CalendarUnresolved()`）按 24x7 处理，其会话日历数据会与网格错位，见下条。
 - 错位诊断：回放结束时，被判无效、且已收盘、其 `EndMS` 不在网格上的必需行计入 `alignmentTally`。占必需行比例 `>= research.GridMisalignErrorShare`（0.5）时 `Result.Issues` 含错误 `factor_grid_misaligned`，运行状态为 `incomplete`；低于该比例为警告 `factor_grid_partly_misaligned`。`research.Issue` 为 `{severity, code, path, strategy_id, message, grid}`，`grid` 含周期、日历 id、必需/错位行数与占比、阈值、期望与实际 bar 相位（当日偏移）、最多 5 个样本（sid、symbol、source、结束时间、偏移、下一个网格点）与涉及的流。统计只观察决策轮次中不完整的快照，部分错位会被低估（例如未绑定日历的 A 股 1h 约报告 10% 而实际近半 bar 不被决策）。`tool factor-analysis --json` 的 `issues` 读取 `events.jsonl` 中 `run-completed` 行的这些问题（空列表表示干净）。
 - 不完整决策：同一 `run-completed` 行的 `Incomplete>0` 时，分析的 `incomplete` 按策略给出 `decisions`/`incomplete` 与逐流 `streams`（`sid`、`source`、`timeframe`、`missing`、`invalid`、首末决策时点；`found_event_ms`/`want_event_ms` 为首个无效行的事件时间与应等于的决策时点）。`Result.IncompleteStreams` 同样记录首个无效行。开发端因子结果页与回测报告页展示 `issues` 与该汇总。

**混合日历。** 决策网格跟随一个参考日历。其他日历的标的按 bar END 对齐：取 `END <= GridTime` 的最新 bar，同日较晚收盘的市场只贡献上一交易日的收盘。自上一网格以来没有新 bar 的标的沿用旧值并被标记为陈旧。陈旧值默认参与 rank/zscore/组内中性化（它是该时刻的最新已知信息），`Fresh`（DAG）或 `CSOptions.DropStale`/`Panel.Fresh`（面板）把它排除；硬上限（as-of 流的 `MaxAge`、`AlignOptions.MaxStaleMS`）使其无效。DAG 中该规则由 `AsOfField` + `StaleFlag` 表达，面板中由 `AlignBars` 实现（`StaleByInterval` 默认，`StaleBySameDate` 要求 bar 属于网格当日）。

**面板。** `Panel` 是 dates × sids 的 `float64` 矩阵，NaN 表示无效，另有陈旧位图。行按参考日历的自然年分块：年份是稳定键（追加日期不会移动旧块），与基本面到达方式一致（`P` 时刻发布的行只影响 `>= P` 的日期），5000 标的单字段单块约 10 MB。`PanelStore.FinPanel` 对缺失或失效的块做游标扫描构建。缓存键为（字段身份含视图/派生视图/陈旧上限，标的列表，日历与该块的网格时刻）；内存按字节 LRU，可选目录下每块一个 `panel-<key>.gob`（临时文件 + 原子改名，带数据哈希，损坏视为不存在），不新增数据库表。失效通过 `FinChangeFeed` 判断，每块记录三个发布窗口的指纹：上一自然年之前、上一自然年、本年至块内最后网格时刻。最旧窗口变化（回填）整块重建；仅近两个窗口变化时，只重算 `FinPublishedBetween` 返回的标的所在列（写时复制，已交出的面板不变）；结束于 `P` 之前的块不受 `P` 时刻发布的行影响。没有 `FinChangeFeed` 时不缓存。指纹为（行数，最大发布时间），依赖报表行只追加的存储约定。

### 13. 表达式架构与计算语义

数据流：`YAML / expr.Spec → 解析 AST、绑定名称与参数 → fcore.Node ← Go builder`；`Compile`（校验、拓扑排序、公共节点去重）得 `Plan`；`Freeze`（PIT 快照与完整性屏障）得快照；二者交给 `Session`（增量）或 `Batch`（有界整段）产出 `Frame`；其后 `research.Combine` 合成分数、可选 `PortfolioPolicy` 生成 `PortfolioTarget`，由 owner 原子接纳（本节上方 5、7 节），`Frame` 另供研究诊断（`LabelQueue` 提供成熟且可见的标签）。依赖方向 `expr → factor/core`；表达式不查库、不访问账户、不提交订单、不执行任意 Go 或脚本。

- **规格与降级**：`expr.Spec` 含 schema 版本、决策周期、数据源绑定、数值参数、`lets` 与 `outputs`（同一定义集合，可前向引用，不可同名或成环；未使用但非法的 `let` 仍报错，未使用的合法引用不进 `Plan.Inputs()`）。名称必须显式属于 `alias.field`、`factor.name` 或 `param.name`，特殊字段用 `field("alias", "key")`；参数编译期绑定为有限数值，窗口参数还受上限约束。语法由 `pkg/exprlang`（与 `derive` 共用）解析，因子语言只降级 `+ - * / > < >= <=` 与一元 `+ -`，算术具有独立的原生算子身份，不包成 `Custom` 回调。
- **计划身份**：节点 ID 是规范化 `NodeSpec` 与有序依赖 ID 的内容哈希，相同 ID 合并；计划 hash 含节点 ID 序列与输出名到节点的映射。源码形式（空白、绑定别名）不进 hash，相同输出映射、算子版本、参数、依赖与采样契约的 Go builder 与表达式得到相同 hash。只做结构去重，不做代数重写（`x*0`、`x/x`、交换/重结合都会改变舍入与无效原因）。编译复制节点声明与参数 map；计划可复用，`Session` 状态归具体运行，没有跨任务的编译缓存或因子结果缓存。
- **任意字段与有效性**：输入契约始终是 `orm.DataSeries.Values map[string]any`，冻结快照按具体类型克隆并哈希，保留字段、类型与 NULL；不引入 typed OHLCV 快速路径，也不把原始 map 改写成浮点列。算子显式读取字段时 `Number` 才派生 `Numeric{Value, Validity}`：缺字段 `Missing`、`nil` 为 `Null`、非数值类型 `NotNumeric`、NaN/Inf `NonFinite`、窗口未满 `Warmup`、超过允许陈旧度 `Stale`；无效值不进入截面统计。整数转 float64 可能损失精度，不得用于 SID 等精确标识；字符串与布尔不自动转数值。多输入逐点算子传播第一个无效输入；`where(cond,a,b)`（别名 `if_else`）只要求被选中的分支有效，未选分支的域错误不污染输出；`max(x, eps)`/`clip` 不填补 NULL。窗口算子的缺样本规则由对应 banta 内核决定（Batch 的 EMA 用有效值压缩视图再还原位置，以对齐 Session）。
- **时点与屏障**：`Freeze` 按 `(SID, source, timeframe)` 取当时可见的最新事件与修订：`EventTime <= GridTime`、`AvailableAt <= DecisionTime`，指定 `ReplayTime` 时另要求 `IngestedAt <= ReplayTime`；schema、source version、SID 映射、Universe、复权版本与可见性策略随快照固定，迟到数据或历史修订须新建快照重放。`GridTime` 是逻辑观察时间，`DecisionTime` 是可见性截止，二者可不同；屏障区分“流已到达但字段 NULL”与“流未到达”，只有 Ready 快照可执行。同周期默认 source-events（要求当前网格已闭合事件），异周期/事件源用 `asof`/`asof-latest` 叶子或 `mtf.asof` 子图，参考标的用 `ref.field`。基本面与成分走旁路（见 12 节），不进快照需求。
- **Session 与 Batch**：`Session` 为每个活跃 SID 保存 banta 环境与各节点 Series，锁内串行推进；活跃集合来自 Reference、Investable 与（默认）Tracked，离开集合的资产状态被删除、重入时重新预热。重复求值同一快照返回 Frame 副本；时间倒退、同网格冲突、源/schema 变化被拒绝；`Warmup` 不发布 Frame。预热按依赖推导（lag/return 加 period，EMA/std 加 period−1），计划取所有节点的最大保留长度，保留的是递归内核状态而非全部历史。指标节点按完整有效输入元组推进（任一输入无效则不推进），MACD/布林带按输出分别建标量节点。`Batch` 必须给显式 `maxRows`，不得对每块重新调用并期待与整段一致（跨块延续 EMA 等状态用 `Session`）。实盘经 `RoundBarrier` 处理 generation、冻结、取消与发布，候选计算 fork 有界 `Session`，仅有效当轮可 `commit`，新增递归状态必须满足安全克隆契约。
- **截面、合成与研究隔离**：截面算子在 Reference 资产池拟合统计量再作用于活跃目标，Investable/Tradable/Evaluation 分别承担可投资、可交易与研究角色；`cs.rank` 为 0 起始平均名次，`group.residual` 单暴露、`group.ols/wls` 多暴露，`group.demean/zscore` 从绑定源原始字段读取分类。`research.Combine` 支持 equal、fixed 与历史 IC/RankIC/ICIR/EWMA（默认 equal 且选全部输出）；非零权重输入无效则分数无效，不重分配权重，固定权重不自动归一化，历史方法只用成熟且当时可见的样本，各 horizon 独立成熟、共享当期 `Frame`。表达式与原生推断计划拒绝 label 依赖，未来收益只进有界 `LabelQueue` 与 `research.Evaluate`；隔离不等于自动完成时间外验证。`Manifest` 区分因子计划 hash、策略定义 hash 与完整运行 ID（后者含执行模式、延迟假设、Universe 与快照 lineage），只记录当前运行输入，不是版本化的用户因子目录。
- **共享边界**：多个消费者仅当完整 `computationKey`（Plan hash、输入身份或归档摘要、数据/时钟/采样上下文、快照上下文、决策间隔与延迟）一致时才经 `ComputationGroup` 共享 `Session`，各自持有组合、研究、预算、目标与账户状态；不同计划即使子图相同也不共享状态，需要共享的候选应编入同一个多输出 `Plan`。表达式入口不能同时提供显式 `Plan` 或非空 definition；`expressions` 补齐周期并校验与 `run_timeframes`/决策间隔一致；成交价格走独立 PriceStream 依赖，不能把资金费率等因子输入推断为成交价。`validate`/`explain`（`cli/research/expression.go`）执行同一严格独立 YAML 编译检查（输出 hash、周期、输出列、节点数、预热、保留长度、实际 inputs 与组合），不加载行情或账户，也不验证真实字段存在。
- **静态上限**（`factor/expr/parser.go`）：单式 16 KiB，全部表达式文本 256 KiB，AST 总计 8192 节点，深度 64（同时检查展开后的引用 DAG），`lets+outputs`/`bindings`/`params` 各 512 项；独立 CLI spec 仅接受一个 YAML 文档并拒绝未知字段。这些是结构上限，不是内存 admission。语言没有循环、模块导入与任意代码调用，允许任意无环多阶段 `TS ↔ CS/GROUP` 嵌套。
- **`Custom` 的边界**：`Custom(version, inputs, evaluate)` 是显式依赖的纯逐点函数；闭包不得持有可变状态或读外部数据，hash 不含闭包代码，须以 version 区分实现，原生表达式不保证比融合的 `Custom` 更快。

## 配置项与外部依赖

### 配置来源

- YAML 由 `entry/factor_config.go` 解析为结构体，本包的 `PortfolioPolicyConfig` 只有 JSON 标签（`policy_config.go`）。YAML 键到字段的映射在调用方完成。
- 组合策略主要键（`policy_config.go`）：
  - `rebalance`：`every_bars`、`anchor`、`phase`、`duration`、`calendar`（daily/weekly/monthly）、`calendar_version`、`timezone`、`drift_threshold`（`[0, 1)` 免调仓权重漂移带宽，也可配在顶层 `portfolio.drift_threshold` 或 `allocation.drift_threshold`）。
  - `selection`：`long_k`、`short_k`、`long/short_quantile`、`long_min_score` / `short_max_score`（`*float64`，区分未设 `nil` 与显式 `0`，多头要求 `score >= *long_min_score`、空头要求 `score <= *short_max_score`）、`unfilled_slot_policy`（`cash` 默认按固定槽位留现 / `rescale` 集中分配并受 `asset_cap` 约束）、`retain_rank`、`dropout`、`group_quota`、`missing_scores`（skip/shrink/cash）。无 `policy` 的默认 `TopBottomK` 路径同样可在 `portfolio` 下直接配置 `long_min_score`、`short_max_score`、`unfilled_slot_policy`、`asset_cap`、`drift_threshold`。
  - 保留输出列：因子 `Outputs`（`RegisterFactor` 或 `expressions.outputs`）若声明敞口缩放列 `exposure_scale`、`long_scale`、`short_scale`，或风险列 `volatility`、`beta`（以及 `allocation.volatility_column` / `beta_column` 指定的列名），默认合成列自动排除它们；敞口列跨有效标的取均值钳制到 `[0, 1]` 乘到当期 `LongNotional` / `ShortNotional`；风险列自动填入 `PortfolioContext.Volatility` / `Beta`。未显式输出风险列时，`runner` 基于 PIT 决策网格历史价格（回看 `allocation.risk_window`，默认 20）自动计算滚动收益率标准差、市场 Beta 与收益率序列。
  - `holding`：`min/max_bars`、`min/max_duration`、`stop_loss_pct`（`[0, 1)`，相对建仓均价不利跌幅止损）、`trailing_stop_pct`（`[0, 1)`，相对建仓后可见有利极值 `high`/`low`/`close` 回撤追踪止盈；存储回放自动订阅决策周期 `high`/`low`/`close`，见 `entry/factor_storage.go:assembleFactorStorageInputs`）、`by_asset`、`adopt`（adopt/reject）、`cooldown_bars`（强制/止损退出后冻结重入的后续 bar 数）。
  - `transition`：`mode`（direct/target-step/linear-exit/geometric/cohort）、`basis`、`exit_steps`、`ratio`、`final_threshold`、`alpha`、`period_bars`、`startup`、`sizing`、`on_reselect`、`entry_window_bars`、`by_asset`。
  - `allocation`：`method`（`equal`/`score`/`fixed-notional`/`inverse-volatility`/`vol-target`/`erc`/`risk-parity`/`hrp`/`min-variance`/`mean-variance`；`risk-parity` 规范化为 `erc`，协方差样本不足 `risk_window` 时优雅回退为 `inverse-volatility` 或 `equal`）、`volatility_column`、`beta_column`、`risk_window`（默认 20，范围 `[2, 10000]`）、`shrinkage`（`[0, 1]`）、`risk_aversion`（仅 `mean-variance`，默认 `1.0`）、`drift_threshold`（`[0, 1)`）、`reserve_ratio`、`fixed_notional`、`vol_target`、`asset_cap`、`group_caps`、`turnover_limit`、`net_cap`、`beta_cap`。在 `portfolio` 下配置 `rebalance`/`selection`/`holding`/`transition`/`allocation` 且未设 `policy_params` 时，若省略 `policy` 自动启用 `lifecycle-v1`。
  - cohort 要求 `every_bars > 0`，calendar/duration 调度与 cohort 互斥（`policy_config.go`）。
- `research` 键（直接写在 `run_policy[]` 的因子策略条目下；也可写在该条目的 `factor:` 映射里，规范化时合并到条目层，同一键不能两处都写）：`labels`、`label_wait_ms`、`quantiles`（2–50，默认 5）、`lags`（决策次数的正整数列表，排序去重，至多 32 个，每个 ≤1000）、`group`（`{source, field}`，两者必填）、`panel`（字符串 `all`/`none`，其他类型或取值报错，见第 10 节）；未知键报错。`quantiles`/`lags`/`group` 属 `OutputConfig`，只改评估报告，不改策略哈希、manifest 与运行身份，实盘忽略。
- 运行配置：`runner/runner.go` 的 `Config`（含 `Chunks`、`HistoricalInput`、`ComputationGroup`、`Execution`、`Manifest`、`DecisionInterval`、`LatencyMS`、`ExpiryMS`、`MaxRecords`、`Snapshot.VisibilityPolicy` 等）。`Execution` 中含 `StorePath`、`SenderLeaseDir`、`HistoryPath`、`MarginRate` 等。
- 研究默认值：动量因子窗口 24、1h、winsor 0.01（`factor/research/combine.go`）；优化迭代默认 500、上限 10000（`pkg/stats/risk/optimize.go`）；滚动窗口上限 100000（`factor/research/model.go`）；Kalman 拟合 4000 次评估（`lab/chan/kalman_fit.go`）。
- 旁路输入：`runner.Config.Fin`/`FinLoader`/`Membership` 为运行时对象（`json:"-"`），由装配方注入；生产实现为 `runner.NewOrmFin(*storage.Queries)` / `runner.NewStorageFin(*storage.Storage)`（每次读取各取一个池化连接，可与运行同寿）与 `runner.LoadStorageMembership`（经 `refdata.LoadMembershipIndex` 载入完整成分历史）。存储回放入口 `entry/factor_storage.go:assembleFactorStorageInputs` 在配置未给 `Fin`/`FinLoader`/`Membership` 时用后两者注入，所以经 YAML 启动的存储回放可直接读取基本面与成分。宇宙配置键 `group`、`exclude_groups` 与 `mode: members` 见 `universe_rolling.go`。
- 节点版本串：普通节点 `"builtin-1/banta-0.4.1"`、截面/分组节点 `"builtin-2/banta-0.4.1"`（`factor/core/dag.go:node`）与技术指标 `"indicators-1/banta-0.4.1"`（`factor/core/indicators_registry.go:technicalNode`）进入节点身份哈希；它们是固定的语义基线标签，不随 `go.mod` 的 banta 版本（现为 v0.5.2）自动变化，改动算子语义时才升级（见「扩展与修改指南」）；窗口上限 `MaxIndicatorPeriod = MaxExprWindow = 10000`（`factor/core/indicators_registry.go`、`opdef_expr.go`）。

### 外部依赖

- 上游：`banta`、`banta/tav`（`go.mod` 固定版本，本地联调用的 `replace` 为注释）、`banbot/orm`（`DataSeries`，`store/version_store.go`）、`execution/{account,ledger,sim,dnum}`（`account.SharedAccount`、`account.StrategyHub`、`account.PaperFillModel`、`account.PolicyReceipt`、`ledger.Quote`）、`gonum`（统计子包）、`shopspring/decimal`（`backtest/terminal.go`）。
- 文件系统：`VersionStore.Export/Open`（gob，`store/version_store.go`）、`TrialLedger`（JSONL）、`Models.Publish`（JSON）、`Execution.StorePath/HistoryPath`、运行产物 `.run-*.json`（`artifact.go`）。runner 对归档 chunk 做 sha256（`computation.go`、`runner.go`）。
- 数据库：factor 各包本身不直接访问 QuestDB/TimescaleDB。分页输入经 `VersionPageFactory` 或 `QueryPage` 间接读取（`input/storage_input.go`），由调用方提供实现。
- 基本面与成分：`factor/core` 只依赖 `orm` 的内存类型（`FinTimeline`/`FinCursor`/`MembershipIndex`）与注入接口，不直接查询；`runner.OrmFin` 经 `FinQueries` 读取 `LoadFinTimelines`/`GetFinFingerprint`/`FinPublishedBetween`。
- 无环境变量，无外部服务。

## 与其他模块的交互边界

| 调用方 / 被调方 | 方向与内容 |
|---|---|
| `entry/` | 唯一的装配入口：`entry/factor_config.go`（YAML → 配置；`factorFileRoot` 设置 `Config.Files`：有数据目录时归档与产物路径限定在其内，无数据目录时为命令行操作者的 `Unconfined`）、`entry/engine_factor_live.go`（`PreparePortfolioConfig` → `NewLive`）、`entry/engine_factor_hub.go`、`entry/factor.go`（`FactorSinkFactory`）；`factor_config.go` 打开归档 `VersionStore` |
| `runtime/` | `Runtime.InstallFactorReplay` 持有回放配置并经 `runner.RunMany` 运行 |
| `cli/research` | 离线表达式编译检查（`AddExpressionCommands`）与 `research` 命令 |
| `biz/audit/` | `biz/audit/market.go` 把 `orm.DataSeries` 转成 `fstore.VersionRecord` 做对账 |
| `execution`（经 `runner` 的 Sink） | 账户、纸面、hub 的下单与成交接纳；runner 只通过 `AccountApplication` 接口调用，不直接写交易所逻辑（符合 AGENTS.md 规约） |
| `banta` / `banta/tav` | 技术指标与向量化计算后端（`indicators_*.go` 的 `Step`/`Batch`） |
| `orm` | `DataSeries` 与版本记录（`store/version_store.go`、`input/storage_input.go`） |
| `web/dev/research`、`web/workspace/research` | 开发端 `/factor` 工作台的预览编译（`web/dev/research/ops_factor.go`）与研究任务（`web/workspace/research/factor_jobs.go`，见第 8 节）；`web/live/portfolio` 的因子面板读取 |

依赖方向（`internal/archtest/layers_test.go`）：

- `TestFactorLayering` 强制（`factorMayImport`，factor 内的 import）：`store` 无；`core` 只许 `store`；`core/coretest` 许 `core`/`store`；`inputs`、`input`、`portfolio` 许 `core`/`store`；`panel` 许 `core`/`store`/`inputs`；`backtest` 许 `core`/`store`/`portfolio`；`account` 许 `core`/`store`/`portfolio`/`research`/`backtest`；`stat` 无；`strategies/statarb` 许 `core`/`store`/`portfolio`/`research`/`expr`/`stat`/`runner`/`inputs`。另一条规则：`factor/runner` 只被 `strategies/statarb` 与 `runner/runnertest` import（`entry`/`runtime`/`web` 等 factor 外的装配层不受限）。
- 表外的包（`expr`、`research`、`runner`）只受上面的 runner 规则与全仓层级约束（`TestLayerRules`）约束。现状：`expr` 依赖 `core` 与 `research`；`research` 依赖 `core`/`inputs`/`portfolio`/`stat`；`runner` 依赖 `account`/`backtest`/`core`/`expr`/`input`/`inputs`/`panel`/`portfolio`/`research`/`store`。`core` 永不 import `portfolio`/`inputs`/`panel`；`backtest` 与 `expr` 互不依赖。
- `factor/stat` 与 `pkg/stats/risk` 不依赖 `factor/core`（`core → pkg/stats/risk`；`pkg/stats` 属 L0 层，不能 import factor）；`lab → factor/stat、pkg/stats/risk`，反向由 `TestLabIsolated` 禁止。
- `backtest`、`account` 对 `execution` 的 import 只到 `execution/{account,dnum,ledger,sim}`（见 [06](06_execution.md)）。

## 扩展与修改指南

### 新增原子算子或函数（表达式可用）

1. `factor/core/dag.go`、`factor/core/pointwise.go` 或 `factor/core/operators.go` 增加节点 builder，并实现 `validateNode` 分支。
2. 在对应族文件（`factor/core/ops_core.go` 逐点/窗口/截面，`factor/core/indicators_<族>.go` 指标）加一次 `RegisterOp(OpDef{...})`：契约、`Bind` 或 `Step`（可选 `Batch` 向量化覆盖，缺省由 Step 重放）、`Expr` 表达式形式与 `Doc` 都在这一处；截面算子的求值分支仍在 `operators.go:crossSection`。`go test ./factor/core/ -run OperatorProperty` 自动覆盖新指标的 Session/Batch 一致性。
3. `factor/expr`：带 `Expr` 声明的算子无需改前端；`expr.Catalog()`/`HelpMarkdown()` 由注册表生成，`TestDocumentationCoversRegistry` 要求 `doc/factor_indicators.md`/`factor_expression_guide.md` 提到每个注册函数名。
4. 若修改了既有算子语义，升级 `factor/core/dag.go:node` 或 `factor/core/indicators_registry.go:technicalNode` 的版本串，否则 CSE 与历史计划哈希会误合并。

易踩坑：窗口上限有两处常量（`fcore.MaxExprWindow` 用于 `ts.lag/return/ema/std`，`fcore.MaxIndicatorPeriod` 用于指标）；带更高最小窗口的统计量与指标（如 `HMA`/`CHOP`/`YangZhangVol` ≥ 2、`TsSkew` ≥ 3、`TsKurt` ≥ 4、`Hurst` ≥ 8）只需在 `OpDef.MinPeriod` 声明一次，节点校验（`validateTechnical`）与表达式前端共用；在 `Session` 内维护自定义状态（`Series.More`）的指标必须注册 `Series.DupMore` 以满足 `Session.fork` 深拷贝契约。

### 新增 Custom 节点

`Custom` 节点的身份只有 version 字符串（`factor/core/dag.go`）。同一 version 不同闭包会被 CSE 合并。闭包捕获外部可变状态时必须升级 version。

### 新增组合策略 / 选股 / 过渡 / 约束

- 配置字段加在 `portfolio/policy_config.go`（JSON 标签 + `NormalizePortfolioPolicyConfig` 校验）。
- 逻辑加在 `portfolio/policy.go` 的 `Propose` 分支，或 `portfolio/policy_selection.go`/`policy_constraints.go`/`policy_cohort.go`。
- 注意 checkpoint 兼容：状态依赖 `ConfigHash`、`SIDMappingVersion`、`AssetIdentities`（`portfolio/policy.go`），改动可能使旧 checkpoint 失效，需同步升级相关版本字段。
- 新配置键需在 `entry/factor_config.go` 做 YAML 映射，并更新 bandoc `guide/factor.md` 的组合策略一节与 `doc/config.yml`。
- 注册的新 policy 名称需加入 `runner/policy_registry.go`。

### 新增回放/实盘数据源或可见性策略

- 归档输入改 `factor/input/input.go`；分页存储改 `factor/input/storage_input.go`（strict 与 static-approximation 两种可见性）。
- 若涉及数据库读取可见性或重试，须遵守 AGENTS.md 的 QuestDB WAL 规则：写后读要等待预期行可见，首次空读不能清除恢复标记，并补充针对超时/轮询路径的回归测试。

### 新增研究模型或标签

- 模型：实现 `Trainer`/`Predictor`（`factor/research/model.go`），经 `Models.Register` 注册到显式 `Models` 值（参考 `forest.go`、`model.go`）。注意 `Models.Restore` 当前不校验系数个数。
- 标签：扩展 `LabelKind` 与 `ReturnLabel`（`factor/research/labels.go`），注意“成熟且可见”原则。

### 新增 definition / 参数声明

用 `Registry.RegisterDefinitionSpec(defs.Definition[DefinitionBuilder]{Name, Version, Schema, Build})` 一次注册构造函数与参数 schema（`Path` 为 run_policy 下的 YAML 路径，必填）；只有 `Params` 读取的 stat-arb/篮子策略经 `Registration.Schema` 自动得到 `params.<name>` 声明。扫描参数用 `runner.ScanParameters`（按 schema 校验每个点）；组合旋钮用 `PortfolioDefinition.WithParams`。

### 新增统计套利配对 builder

在 `strategies/statarb/pairs.go` 增加 builder，用 `fstatarb.RegisterPairs(runner.Default(), name, build)` 注册；需保证闭包无状态或 version 正确，BandTrader 实例不可跨价差复用。`runner/simple.go` 的 `RegisterFactor` 在 build 之后统一检查 `Params.Err()`；其他 builder 自行返回 `c.Params.Err()`。

### 修改回测账本或接纳语义

`backtest/book.go` 的 `Execute` 与 `policy.go` 的 `ExecuteAllocation` 是两条路径（成交记账同走 `ledger.Sleeve.Trade`），修改时需同时检查 `PolicyEvidence` 的 FillEvents 归因（`backtest/policy.go`、`factor/portfolio/policy_cohort.go`）。

### 测试与验证

- 测试文件数量大，修改后优先运行 `factor/core/`、`factor/portfolio/`、`factor/runner/`、`factor/research/` 的单元测试。
- 涉及 QuestDB 可见性、表替换的修改，必须包含专项回归测试（AGENTS.md）。

## 已知限制与设计取舍

- live 路径的 `combine` 没有 IC 历史，回退为等权或固定权重。
- `Result.Pairs` 的逐对盈亏是按决策时刻价格与各对自身目标权重的近似归因，不等于账本成交盈亏；成本不分摊到各对；仅回放（`Run`）路径汇总，实盘不输出；运行出错提前返回时 `Pairs`/`Attribution` 可能缺失。
- `Result.Attribution.TopSymbols` 只统计账本（Weights 模式）持仓的标的，其他模式（Events/Trade 由账户 sink 记账）不输出 `Attribution`。
- `storage_input` 对输入做 prune，属设计行为。
- `Session` 路径在 `Warmup` 之后不再记录上一个 DecisionTime；`research.Models.Restore` 不校验系数个数；`Manifest` 的 strategy hash 排除部分字段。
- 只读基本面/成分的计划没有快照需求，屏障无从就绪；计划至少要有一个快照流（通常是决策周期 K 线）。
- 旁路叶子只在决策网格采样，不能放进 `mtf.asof`/`AsOfNode` 子周期作用域。
- 成分宇宙（`mode: members`、`group`/`exclude_groups`）只在回放 `Run` 的滚动宇宙选择器中生效；`Live` 的作用域由装配方给定，实盘内按成分取舍用 `member()` 叶子。
- 仅 `entry/factor_storage.go` 的存储回放装配注入 `Config.FinLoader`/`Config.Membership`；其他装配方（实盘入口、自写 Go 装配）读取基本面或成分时须自行设置，缺少输入时运行报错（`runner: the plan reads fundamentals; set Config.Fin or Config.FinLoader`）。
- 单因子分析的 `adjusted_p` 只校正本次运行的因子列与标签，不含参数、策略或其他运行的试验；`factor_returns` 的 `t_stat`/`p_value` 不做多重检验校正；`redundancy` 阈值固定为 0.7 且只是样本内建议。
- 分层回测的调仓间隔等于标签期限（期限越长期数越少），年化按经过的日历时间折算；`long_short` 层的收益是各截面 `long_short` 的一半。
- 延迟扫描的半衰期按执行延迟（决策次数）拟合，不按标签期限；因子收益的 HAC 检验把某列实际参与回归的相邻决策视为相邻观测。
- 面板缓存的指纹不能发现“相同发布时间原地改写”的行；`Config.Chunks` 为空的回放其基本面加载窗口不设上界。

## 实盘轮次的瞬时失败

实盘/模拟盘中，某一轮观测、决策或派生序列刷新遇到场所/Hub 瞬时错误（`account.DegradedError`）或决策轮超时（`ErrRoundExpired`）时只告警、由下一轮重做（`runtime/tolerate.go:Runtime.tolerates`）；其他错误仍结束运行。跳过的决策轮不重放：下一轮按当前数据与持仓决策，重放会按已过去时刻的价格和目标下单；运行状态文件记 `round_skipped`，之后有一轮成功即解除。
