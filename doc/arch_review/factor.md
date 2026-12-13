# factor/ 架构评审（只读）

## 状态总览

状态口径：已完成 / 部分完成 / 未做（未排期或进行中，写明原因）/ 不做（有意决策）。波次与分支见 [progress.md](progress.md)，目标态与现状见 [../architecture.md](../architecture.md)。

| 编号 | 状态 | 波次 / 分支 | 说明 |
|---|---|---|---|
| FAC-1 | 已完成 | W2-FACTOR / refactor/w2-factor | `factor/stat`（约 4.1k 行生产内核）+ `lab/*`（`TestLabIsolated`） |
| FAC-2 | 已完成 | W1-FACTOR、W3-FACTOR | `OpDef` 注册表；expr 读算子注册表；81 个算子 Batch==增量性质测试 |
| FAC-3 | 已完成 | W1-FACTOR、W3-FACTOR | `Validity uint8`、稠密列、写时复制改为保留窗口复制（逐资产 COW 无收益且有并发风险）；500 资产基准 −35% |
| FAC-4 | 已完成 | W2-FACTOR、W8-FACTORPKG、W10-FACTORLIVE | `runner.Run` 拆 Engine 阶段；runner 拆 input/account/strategies；`TestFactorLayering`；W10-FACTORLIVE：回放与实盘共用 `runner/step.go` 的 `roundStep` 回合步进核（就绪/提交/提案接纳/计划/监控），`Live.execute`、`executePolicy` 与 policy 提案镜像逻辑删除；输入喂入、快照形成、锁与过期检查留在驱动层；W10-FACCFG：`Config` 拆为内嵌的 `InputConfig`/`DecisionConfig`/`AccountConfig`/`OutputConfig`，字面量按子结构构造，校验与 clone 按子结构分发，阶段函数只收自己的切片；死字段 `PolicySIDMappingVersion` 删除 |
| FAC-5 | 已完成 | W2-FACTOR | `quant/risk` 统一协方差/分配器 |
| FAC-6 | 已完成 | W3-FACTOR、W8-DEFS | 显式 `Registry` 值 |
| FAC-7 | 已完成 | W5-FLEDGER / refactor/w5-fledger | `execution.Ledger`：float64 `Sleeve` + dnum `BookLedger`，共用资金费/爆仓规则（未合并成单一 Book，保留 float64 快速路径） |
| FAC-8 | 已完成 | W3-FACTOR | `policy.go` 1138→148 行，Selector/Allocator/Constraints 管线 |
| FAC-9 | 保留现状（有实测） | W3-FACTOR、W11-FACCORE | 语义核已是单一的：每个算子的 `OpDef.Step` 是唯一语义，Batch 缺省即重放 Step（`replaySpan`），侧输入/子周期叶子与 Session 共用 `finValue/memberValue/staleFlagValue/freshValue/resolveScopeBarTime`；43 个 tav `Batch` 向量化覆盖是性能实现，由 81 个算子的 Batch==重放==增量性质测试守护。全部改为重放 Step 的实测：`BenchmarkBatchOperators`（50 资产×600 点，sma/ema/rsi/atr/stddev/return/macd）向量化 19.9ms/45.9k allocs，纯重放 37.0ms/1.09M allocs（+87% 时间、allocs ×24），超过 ≤2% 门槛，故保留覆盖 |
| FAC-10 | 已完成 | W8-FACTORPKG | 拆 `factor/{core,store,inputs,panel,portfolio}`；赛道字典迁 `data/sector` |
| FAC-11 | 保留现状（有实测） | W1-FACTOR、W3-FACTOR、W11-FACCORE | Batch 稠密列已做；W11-FACCORE：哈希只剩一条编码路径——`store/hash.go` 的 `appendCanonical` 是唯一编码器，`append*` 写入原语唯一，`map[string]any` 与 `VersionRecord` 按类型分派到 `RecordHasher.appendValues/appendRecord`（同一键序缓存、同一标量编码 `appendScalarAny`），删除 `canonicalScalar`/`canonicalRecord`/`contentHashRecord`/`bytes.Buffer` 写入器与独立的 map 快路径；摘要逐位不变（旧类型头映射、固定摘要夹具、`legacyContentHash` 参考实现 3 万条随机记录对拍）；`ContentHash(record)` 224B/2 allocs（原 288B/3），`RecordHasher.Digest` 0 allocs 且 −11%，克隆/存储边界 −21%/−23%。三套数据域（`Values`/`Numeric`/面板 float64）保留：`Values map[string]any` 是 AGENTS.md 要求的边界，`Numeric` 是求值输出类型，面板矩阵属另一层，Freeze 时列式抽取经实测评估后保留现状（W12-FACTOR）：`Session.loadFields` 已按 (轮, 标的, stream) 只读一次 `Values` 行并对每个所需字段做一次 `Number` 断言，即每轮每字段每标的恰好一次 map 读取，列式抽取只能把同样次数的读取从求值移到 `Freeze`；而 `Freeze` 不知道 Plan 的 `Inputs()`（需把 Plan 引入快照冻结，打破 `Freeze` 与计划无关的边界），并对未被 Plan 引用的行也要付抽取成本。CPU 剖面（`MomentumVolatility500Assets` + `ArchitectureHotPath/TS/columns-32`，3s）中 `loadFields`/`Number` 不足 0.3% 采样（`Freeze` 自身 9.5%，其中几乎全是 `CloneRecord` 与内容哈希，`Session.evaluate` 4.9%），故收益上限可忽略，且会增加 Freeze 分配 |
| FAC-12 | 已完成 | W8-DEFS / refactor/w8-defs | `internal/defs` Definition + `internal/trial`（`trials.jsonl` 格式不变） |
| FAC-13 | 已完成 | W1-FACTOR | 无引用导出函数已清理；W10-FACCFG：`factor/stat`、`quant/risk`（`finiteAll`→`stats.AllFinite`）、`lab/chan`、`lab/afml`、`derive`、`research`、`execution/ledger` 的同义 finite 本地副本全部改用 `stats.IsFinite`/`AllFinite`（语义逐位相同）；`orm/ormo.finite`（返回 float64）语义不同保留 |
| FAC-14 | 已完成（前端统一，函数目录保留分离） | W11-EXPR | `pkg/exprlang` 是 `derive` 与 `factor/expr` 共用的词法/解析/AST/限额/元数与常量折叠前端；两个函数目录因 NaN/有效性语义不兼容保留各自实现，重叠区由属性测试守护；derive 编译 allocs 199→82，factor 编译 allocs 1373→1284 |

范围：`factor/`（非测试 ≈ 33k 行：顶层 13.8k、runner 14.6k、statistics 18.5k（含 README/测试另计）、research 2.9k、expr 1.6k、backtest 1.1k）。
按用户最新口径：不考虑兼容/改动大小，只描述理想终态。硬约束：`DataSeries.Values map[string]any` 不动；性能损失 ≤10%（倾向收益）。
基线（本机 `go test ./factor -bench`，benchtime=3x）：
- `MomentumVolatility500Assets`：5.1ms/round、17.3k allocs、2.9MB（500 资产）。
- `ArchitectureHotPath/CS/columns-32/consumers-1`：97ms、247k allocs，每个 asset-event 约 320 次分配（768 个 asset-event）。
- `columns-128/consumers-10`：136ms、647k allocs、83MB。
下列「性能影响」均相对这些基线。

---

## FAC-1 `factor/statistics` 是 18.5k 行的研究工具箱，生产路径只用 19/260 个导出函数
- 证据：`factor/statistics` 102 个非测试文件、18526 行（afml_* 49 个、chan_* 25 个，合 12.6k 行，测试 6.4k 行）。我用脚本统计导出函数在仓库非测试代码中的外部引用：260 个导出函数里只有 19 个被 `factor/runner`、`factor/research` 生产代码引用（`BandConfig/BandTrader`、`FitOU`、`Copula*`、`SpreadEstimator`、`MeanStd`、`HurstExponent`、`FitPCA`、`EngleGranger`、`Johansen*`、`TrainRandomForest`、`HierarchicalRiskParity`、`LongOnlyMinimumVariance`、`FactorNeutralWeights` 等）。约 90 个文件、约 14.7k 行没有任何生产调用方，只被自己的测试引用（粗略估计，传递依赖未精确剔除）。TripleBarrier、PurgedKFold、ARIMA、期权定价、跨场所套利等都属于此类。
- 问题：一个包同时放「生产内核」和「教科书移植」。`07_factor_engine.md` 自己也写“不含 statistics 约 3.4 万行”。`go vet/build/test` 成本、认知负担和 API 稳定性承诺（README 的契约表）都被研究代码拖累。`runner` 的 import 面包含整个 statistics。
- 建议（终态）：拆成三个包。
  - `factor/stat`（或 `quant/statarb`）：只留生产依赖的约 4–5k 行，即价差/Band/Copula/Johansen/EG/OU/Kalman/PCA/neutral/HRP/minvar/RF。
  - `lab/afml` 与 `lab/chan`：独立 module 或 `//go:build lab`，放研究工具箱，不被 `runner` import。
  - 配套把 `statistics/README.md` 的“按任务索引”迁到 `lab/README.md`，生产包 README 只列契约。
- 收益：核心包体积下降约 75%，编译/vet/测试变快，生产与研究的稳定性边界清晰。
- 性能影响：0（纯搬迁）。
- 工作量 M（机械搬迁，主要是 import 与文档）；优先级 P1。

## FAC-2 没有算子注册表，新增一个算子要改 5–6 处 `switch`
- 证据：以 `sma` 为例，出现在 `indicators.go:25`（构造）、`indicators.go:413`（arity/校验 case 列表）、`indicators_runtime.go:63`（增量）与 `:242`（批量）、`expr/compile.go:574`（名字白名单）与 `:726`（lower）。`case "…"` 数量：`indicators_runtime.go` 124、`expr/compile.go` 138、`indicators.go` 35、`pointwise.go` 23、`dag.go` 13。`NodeSpec.Operator` 是 string，`session.evaluateTS` 对其逐 bar 逐资产逐节点做字符串比较链（`"field"`/`opRefField`/`"sector-code"`/`"linear"`/`technicalOperatorArity`/`switch`）。`pointwiseArity`、`technicalOperatorArity`、`crossSection` 里的 `strings.HasPrefix(op,"quantile-group-")` 都是同类问题。
- 问题：扩展点缺失，增量（Session）与批量（Batch）两套实现靠测试对齐；字符串分派在热路径上；表达式前端、DAG 校验、运行时三份算子知识没有单一事实来源。
- 建议（终态）：引入 `OpDef` 注册表。单个 `Register(OpDef{Name, Kind(TS/CS/Pointwise/Leaf), Arity, Params schema, Lookback(params), Incr: func(...) Evaluator, Batch: func(...)}`，并带 `expr` 名称/别名/参数位置声明。`Compile` 时把 `OpDef` 解析并绑定进 `compiledNode`（函数指针或接口值），运行时零字符串比较；`expr` 自动从注册表生成语法与帮助；`indicators` 再按族（ma/volatility/orderflow…）分文件注册。Session 与 Batch 可共享同一 `OpDef`：算子提供 `Step(state, in)` 单步核，Batch 默认用核循环，特定算子可 override 向量化（`tav`）。
- 收益：新增算子只改一处；去掉 Session/Batch 重复逻辑；热路径省掉字符串分派（预期 evaluateTS 约 5–10% 提速）。
- 性能影响：预期正收益（分派前置到编译期）；Batch 默认核循环需对 `tav` 向量化算子保留 override，避免回退。
- 工作量 L；优先级 P0（后续所有算子与表达式扩展的前提）。

## FAC-3 Session 热路径：`map[int32]Numeric` 列 + 30+ 次/资产的分配 + `Validity` 为 string
- 证据：`session.go:164-168` 每轮每节点 `make(map[int32]Numeric, N)`；`Numeric{Value float64; Validity string}` = 24 字节且含指针（`value.go:25`），map value 对 GC 可扫描；`session.go:375` `inputs := make([]Numeric, …)` 每节点每资产分配；`session.go:391`、`batch.go:278` 在 `linear` 内每次求值 `fmt.Sprintf("weight%d")` 查 `Parameters`（map[string]float64）；`operators.go:45-47` CS 每个节点再建 `result` map、`targets`、`points`（排序）；`sort.Search` 逐点二分（`operators.go:71`）。实测约 320 allocs/asset-event，128 列×10 消费者 83MB/op。`Frame.Values map[string]map[int32]Numeric`，`fork()` 对每个候选克隆整个 frame（`cloneFrame`）与所有 Series 切片。
- 问题：map[int32] 查找在 500–5000 资产下是主要常数；`Validity` 用 string 浪费带宽并让所有 map/slice 带指针。
- 建议（终态）：
  - `Validity` 改 `uint8` 枚举（JSON 保持字符串名），`Numeric` 变 16 字节无指针；
  - 列用稠密 `[]float64 + []uint8 validity`（按 `Universe` 内 SID→列下标映射，一轮一个 slab、跨轮复用，对 map 的需求只在 `Frame` 导出边界）；
  - `Frame` 导出时按需 materialize 为 map，或提供 `Column(node).At(idx)` 视图；
  - CS 排序用复用缓冲 + 一次 `slices.SortFunc` 并产出 rank 数组，替换逐点 `sort.Search`；`linear` 的权重在编译期展开为 `[]float64`；
  - `fork/commit` 改成写时复制或双缓冲（只对本轮被改动的 `assetState` 深拷）。
- 收益：预计 allocs 降 80%+，CS 与 TS 节点各 20–40% 提速（按稠密列与无指针估计，需基准证实）。`Values map[string]any` 仍是输入/输出边界，不受影响。
- 性能影响：明确正收益；风险在 `Frame` API 大改（所有消费者：decision/policy/research）。
- 工作量 L；优先级 P0。

## FAC-4 `runner.Run` 是一个 1191 行的函数，runner 包 14.6k 行混装五种职责
- 证据：`runner.go:240` 起 `Run` 共 1191 行（文件 1526 行）；`Config` 约 39 个字段。runner 内文件分组（行数）：统计套利 builder（pairs/rolling_pairs/baskets/pca_statarb/pairs_report/report 合计约 5.0k）、纸面/账户 sink（paper*+account*+hub_* 约 2.3k）、live（约 1.1k）、输入层（storage_input/input/input_digest 约 1.1k）、脚本/简单因子（script_hooks+simple 约 0.8k）、decision/computation/definition 注册。
- 问题：回放、实盘与 policy 三条路径各自维护循环（`Run` vs `Live.process/execute` vs `policy_run.propose`），逻辑重复由 `parity_test.go` 约束；统计套利 builder 属于「策略层」而不是「运行装配层」，却放在 runner；一个函数 1.2k 行无法单测。
- 建议（终态）：
  - `Run` 拆为 `Engine` 状态机（`Init → feed(round) → decide → execute → settle → finalize`），回放与实盘共用同一 `Round` 步进核，`Run` 只是「输入源 + 循环」，`Live` 只是「推送源 + 屏障」；
  - 包拆分：`factor/runner`（Engine/Config/Result/Sink）、`factor/input`（archive/storage/digest）、`factor/account`（sink/paper/hub）、`factor/strategies/statarb`（pairs/rolling/baskets/pca/report，作为注册式 Definition 的使用者）；
  - `Config` 拆为 `Replay/Live/Policy/Output` 子结构。
- 收益：可测试性，职责清晰，回放与实盘一致性由结构保证而非测试。
- 性能影响：0（结构重排；`computation.go` 的共享 lockstep 保持）。
- 工作量 L；优先级 P1。
- 状态（W8-FACTORPKG）：包拆分已落地。`runner` 保留 Engine/Run/Live/Config/Result/Sink/Registry；`factor/input`（归档/分页存储/摘要）、`factor/account`（sink/paper/hub）、`factor/strategies/statarb`（配对/篮子/残差/报告，经 `fstatarb.RegisterPairs(runner.Default(), …)` 显式注册）从 runner 拆出，`runner` 只被 `statarb` 与 `runnertest` import（`TestFactorLayering`）。`Config` 子结构拆分与 `Run` 的 Round 步进核共用不在本次范围。
- 状态（W10-FACTORLIVE）：Round 步进核已落地为 `factor/runner/step.go` 的 `roundStep`；`replayRun.settleTargets/settlePolicy/buildDecision/monitorIncomplete` 与 `Live.settle/settlePolicy/FlushAt/monitorPolicy` 都调用它，Live 的 `execute`/`executePolicy` 重复循环删除。驱动差异（喂入、快照/屏障、锁、实时钟过期）保留在驱动层。

## FAC-5 协方差/Cholesky/最小方差在三处各自实现，且手写线代而 `gonum` 已在依赖里
- 证据：`policy_risk_alloc.go`：`sampleCovarianceShrunk:214`、`choleskyLower:272`、`solveCholeskyVec:525`、`standaloneMinVariance:546`、`simplexProjectedMinVariance:647`、`standaloneMeanVariance:756`；`research/risk.go:18 EstimateCovariance` 与 `OptimizePortfolio`（投影梯度，迭代上限 10000）；`statistics/afml_minvariance.go LongOnlyMinimumVariance`、`afml_stream_covariance.go`、`johansen.go:185`（用 gonum `mat`）；`runner/risk_alloc.go` 再做一层桥接。`factor/regression.go LeastSquares` 另有手写 QR。顶层 `factor` 包文档声明“只依赖标准库”，因此被迫自带线代。
- 问题：同一概念（收缩协方差、最小方差、MV 优化）三处实现，数值行为各异；顶层包不依赖 gonum 的理由已不成立（`statistics` 与 go.mod 均有）。
- 建议（终态）：一个 `factor/linalg`（或 `quant/risk`）包：`Covariance(estimator: sample|LW|diag, shrinkage)`、`Solve/Chol`（gonum）、`MinVariance/MeanVariance/ERC/HRP` 统一接口 `Allocator`。`policy_risk_alloc.go`、`research/risk.go`、`runner/risk_alloc.go` 全部改用它，`LeastSquares` 迁入。`AllocationConfig.method` 到 `Allocator` 用注册表（见 FAC-8）。
- 收益：约 1.5k 行重复数值代码合并；单点数值回归测试。
- 性能影响：持平或改善（gonum 的 BLAS/LAPACK 对 N≥100 的 Cholesky 更快）；N<30 的小矩阵需基准确认，必要时保留小矩阵快路径。
- 工作量 M；优先级 P1。

## FAC-6 全局可变注册表 + 包级单例
- 证据：`runner/definition.go:34`（`sync.RWMutex` 全局 definition/builder/portfolio factory）、`runner/policy_registry.go:14`（策略注册）、`research/model.go:106`（`RegisterModel`）、`runner/side_inputs.go:78` 的包级 var 组、`barrier.go:10` var 组、`factor/value.go:339`。`RegisterPairs/RegisterRollingPairs/RegisterBaskets/RegisterResidualStatArb/RegisterFactor` 全部依赖 init 期注册。
- 问题：测试之间互相污染（需要 `main_test.go`/清理钩子），多实例（同进程多 `Engine`）无法隔离；注册顺序依赖 init；与“时序+因子混跑 SharedAccount”的多租户方向冲突。
- 建议（终态）：`Registry` 为显式值，`Engine`/`Config` 持有（`runner.NewRegistry(DefaultBuiltins())`），保留一个全局 `Default` 仅供 CLI 入口；算子（FAC-2）、Definition、Policy、Model 共用同一泛型 `Registry[T]`（名称、版本、元数据）。
- 收益：可并行测试、可组合、可热插。
- 性能影响：0（只在配置期查找）。
- 工作量 M；优先级 P2。

## FAC-7 `factor/backtest.Book`（float64 账本）与 `execution`/`opt` 的账务并行
- 证据：`backtest/book.go` 自维护 cash/fees/slippage/funding/turnover/quantities（float64）、资金费规则（`pit.go` 321 行含一大段规则历史，BtFeatureLevel 13）、PIT 退市惩罚、归因（`attribution.go`）；而同一 runner 已通过 `execution.SharedAccountBorrow` 与纸面账户走 `execution`（`paper_sink.go:18,84`）。`opt/` 则有自己的 `reports.go`（1.8k+ 行含 Ulcer）与 `equity_replay.go`。`factor/allocation.go` 用 `big.Rat` 量子 1e-18，Book 用 float64，runner 内两套数值域并存。`factor` 包没有 Sharpe/回撤/净值报表，`research/lifecycle.go:66` 自己算 MaxDrawdown，而 `utils/math.go`/`ulcer.go` 已有 Sharpe/Sortino/Ulcer。
- 问题：同一账户语义（费用、资金费、滑点、爆仓）至少三处：Book、execution paper、opt BTResult；指标计算重复；改 BtFeatureLevel 规则要双改。
- 建议（终态）：把 Book 降为 `execution` 内一个「strategy sleeve ledger」实现（`execution.Ledger` 接口：`Mark/Execute/Funding/Liquidate/State`），因子回放 = 纸面账户 + 极速内存实现，共用同一套资金费/爆仓规则；报表统一经 `utils` 指标库产出，由 `opt` 与 factor 共用一个 `perf.Report`。Book 的 float64 数值路径作为 `Ledger` 的快速实现保留（性能基线）。
- 收益：消除规则双写与回归基线分叉（与 v0.9.7 回归基线直接相关）；报表一致。
- 性能影响：持平（保留 float64 快路径，接口调用每步 O(1)）。
- 工作量 L；优先级 P1（风险：资金费规则数值逐位对齐，需 parity 测试）。

## FAC-8 `policy*.go` 与 `policy_config.go`：5 个文件 3.1k 行的生命周期 God Policy，分配器/选择器无注册式扩展
- 证据：`policy.go` 1136、`policy_risk_alloc.go` 803、`policy_cohort.go` 441、`policy_constraints.go` 362、`policy_selection.go` 271、`policy_config.go` 501、`portfolio.go` 397。`method` 是字符串（`erc/risk-parity/hrp/min-variance/mean-variance`），`IsCovarianceMethod` 硬编码；`runner/policy_registry.go` 只内置 `lifecycle-v1`。`Propose` 把调仓、止损、追踪止盈、漂移缓冲、cohort、约束、风险分配耦合在单一主流程。
- 问题：新增选择/分配/约束策略需要改 `LifecyclePolicy` 内部；`LifecyclePolicy` 是 God Type。
- 建议（终态）：把 `LifecyclePolicy.Propose` 拆为管线 `Selector → Allocator → Constraints[] → Transition/Stops → Cohort`，每段为小接口并通过注册表（FAC-6）按配置名装配；`Allocator` 与 FAC-5 统一。`policy.go` 只留编排（<300 行）。
- 收益：可扩展，可单测，新策略不碰核心。
- 性能影响：每决策轮多几次接口调用（可忽略）；注意避免管线间 map 拷贝（沿用稠密向量，见 FAC-3）。
- 工作量 M-L；优先级 P1。

## FAC-9 Session 与 Batch 双实现 + 手写 mtf_ref/side_inputs 求值路径
- 证据：`session.go`（442）与 `batch.go`（379）分别遍历节点；`mtf_ref.go` 982 行（`AsOfNode/SubTF`）、`side_inputs.go` 301、`fin_input.go` 450、`membership_input.go` 151、`stale.go`；Session 在 `evaluate` 中对 sub-TF 与 side 另走 `isSubTFNode`/`evaluateSideTS` 分支（`session.go:176-190`）。`07_factor_engine.md` 描述 `fork/commit`、`subAssetScopeState` 等并行状态机。
- 问题：同一语义（因果 AsOf、陈旧度、成分）在增量与批量两路径各一份，对齐靠 `fa0x_*_test`。
- 建议（终态）：以「逐步 Step 核」为单一语义来源（FAC-2 的 `OpDef.Step`），Batch 默认等于对 Step 的重放，仅对纯 TS 窗口算子用 `tav` 向量化 override，并用 property test（随机序列 Batch == 增量）守护；侧输入/子周期抽象成统一 `Leaf`（带游标状态）。
- 收益：降低语义漂移风险，减少约 1k 行重复。
- 性能影响：Batch 对非向量化算子可能略慢（需对 `tav` 保留 override；预算 ≤5%）。
- 工作量 L；优先级 P2（依赖 FAC-2）。
- 状态（W11-FACCORE）：见状态表。Step 已是单一语义来源，Batch 缺省重放；全量重放实测 +87% 时间、allocs ×24，不满足 ≤2%，保留 tav 覆盖作为“共享核 + 向量化驱动”变体。

## FAC-10 `factor` 顶层包 13.8k 行混装四类东西（DAG/运行时、面板、基本面/成分输入、组合策略）
- 证据：`panel*.go`+`panel_fin.go`+`panel_cs.go`（约 1.24k）、`fin_input.go`/`membership_input.go`/`side_inputs.go`/`sectors.go`/`stale.go`（约 1.4k，且 sectors 内置加密赛道字典 `cryptoSectorByBase`）、`policy*`+`portfolio.go`+`allocation.go`（约 4k）、`version_store.go`/`record_hash.go`/`barrier.go`、`universe_rolling.go`（630）。
- 问题：包内「引擎」与「组合策略」互相可见，内部类型泄漏（如 `policy` 直接读 `Frame`/`TargetPortfolio` 未导出字段），`sectors.go` 的业务数据（加密赛道映射）属于数据层。
- 建议（终态）：`factor/core`（dag/session/batch/ops/value/snapshot）、`factor/panel`、`factor/inputs`（fin/membership/side/stale/universe_rolling）、`factor/portfolio`（policy/alloc/constraints/cohort/target）、`factor/store`（version_store/record_hash/barrier）；赛道字典迁到 `data/sector`（可经成分输入配置，而非内置）。核心只依赖 `orm.DataSeries`。
- 收益：依赖方向清晰（portfolio→core，不反向）；各包 <4k 行。
- 性能影响：0（Go 跨包内联仍可行；热路径在 core 内部）。
- 工作量 M-L；优先级 P2（建议在 FAC-2/3 之后做，避免两次大改）。
- 状态（W8-FACTORPKG）：顶层 `factor` 已拆为 `factor/core`、`store`、`inputs`、`panel`、`portfolio`（依赖 `store ← core ← {inputs, portfolio, input}`，`panel` 在 core+inputs 之上），旧导入路径不再存在；加密赛道字典迁到 `data/sector`；`RoundBarrier` 留在 core（它提交 `Session` fork）。内容哈希的旧类型头映射在 `store/hash.go`，计划哈希/快照 ID/回放摘要逐位不变。

## FAC-11 Numeric 数据域有三套：`Values map[string]any`、`Numeric`、`float64 Panel`，转换与哈希多处重复
- 证据：`value.go` 的 `contentHash`/`cloneValues`（反射与标量快路径）、`record_hash.go`（301 行，专门为绕开反射并要求“摘要与 ContentHash 逐位相同”，并带“字段名/类型不符自动退回反射”的回退）、`version_store.go` 的 `AdoptVersionRecord/CloneScalarRecord`；`snapshot.Numeric()` 每次读取从 `map[string]any` 做类型断言；面板另有 `float64` 矩阵。
- 问题：快路径/慢路径双实现靠对照测试维持；每个 asset-event 每个 `field` 节点都要对 `any` 断言。
- 建议（终态）：保持 `Values map[string]any` 为边界（符合 AGENTS.md），但在 `Freeze` 时一次性把所需字段按 Plan 的 `Inputs()` 抽取为稠密 `[]float64+validity`（snapshot 内部列式视图），`field` 节点直接读列；哈希在同一遍扫描中完成；把 `RecordHasher` 的“反射回退”改为以 schema 版本拒绝（失败即报错而非静默变慢）。
- 收益：`field` 节点读取 O(1) 无断言；哈希与抽取合并一遍。
- 性能影响：正收益（每轮多一个抽取 pass，但消除每节点断言与 map 查找，预计 ≥0）。
- 工作量 M；优先级 P1（与 FAC-3 协同）。

## FAC-12 `research/` 与 `runner/` 间的重复概念：`FactorRegistry`/`ModelRegistry`/`Definition`/`ResearchCache` 并行
- 证据：`research/experiment.go` 的 `FactorRegistry`、`ResearchCache`、`TrialLedger`；`research/model.go` 的 `RegisterModel`；`runner/definition.go`+`definition_metadata.go` 的 definition 注册；`runner/scan.go`+`params.go` 参数扫描；`opt/hyper_opt.go`、`opt/web_trials.go` 另有超参试验。`research/portfolio_definition.go` 又定义 `PortfolioDefinition`，`runner/pca_statarb.go` 等各自 `Spec`+`Params`。
- 问题：参数/试验/注册三个概念在 factor 与 opt 各一份；`PortfolioDefinition → PortfolioPolicyConfig` 与 runner 的 `Spec` 并行。
- 建议（终态）：一个统一 `Definition`（名称、版本、`ParamSchema`、`Build`）+ 一个 `Trial/Ledger`（opt 与 factor 共享），`Params` 用 schema 驱动校验与扫描；`opt/hyper_opt` 调用同一 `Scan`。
- 收益：时序与因子引擎的试验管理、网页 trial UI 统一（混跑场景需要）。
- 性能影响：0。
- 工作量 M；优先级 P2。
- 状态（W3）：模型/definition/组合策略/配对腿/脚本名等注册表已成为显式值（`runner.Registry`、`research.Models`，见 07_factor_engine.md）。`Definition{Name, Version, ParamSchema, Build}` 统一与 `opt` 试验/账本合并尚未做：`runner.DefinitionMetadata`（版本+参数声明）已是 ParamSchema 的雏形，下一步让 `research.PortfolioDefinition` 与 runner `Spec` 经同一 `Definition.Build` 构造，并由 `opt` 的超参试验调用该 `Definition` 的 schema 校验与扫描（需改动 opt 内部，故本次仅记录计划）。

## FAC-13 小项：死代码与不一致
- `finite/isFiniteFloat/finiteFloat/finiteOrNil/finitePairFloat` 等 10 个同义 helper 散落（`backtest/book.go`、`expr/compile.go`、`rolling.go`、`policy_risk_alloc.go`、`runner/pairs.go`、`script_hooks.go`、`statistics/pairs.go`、`orm/ormo/ledger.go`），另有 68 处 `math.IsNaN(x) || math.IsInf(x,0)` 手写。建议统一到 `utils.IsFinite`（Go 内联，零开销）。
- 脚本我统计到约 20 个导出函数在非测试代码中完全无引用（`bet_sizing.go`、`afml_hrp_experiment.go`、`afml_reserve_sizing.go`、`pole_source_tools.go` 等），随 FAC-1 迁出或删除。
- 性能影响：0；工作量 S；优先级 P2。

---
## 不建议改动
- `DataSeries.Values map[string]any` 边界与 `contentHash` 位级语义（-0/+0 区分）：AGENTS.md 硬约束，且是复现性（InputDigest）基础。
- `factor/statistics` 中正在被生产使用的 Johansen/Copula/Band/PCA 数值实现：测试覆盖充分，只做搬迁，不做重写。
- `computation.go` 的多消费者 lockstep 共享计算（`RunMany`）：基准里 10 消费者摊销明显（5.1ms→2.65ms），结构正确。
- `storage_input.go` 的预读 + 连接预算设计：已有并发上限与文档化的内存上界，不要动。
- `allocation.go` 的 `big.Rat` 精确量化：属于执行边界正确性，不要为速度改成 float。
- Session 的 `fork/commit` 事务语义本身（仅优化实现，见 FAC-3）。

## FAC-14 两个表达式编译器（`derive` 与 `factor/expr`）

- 问题：策略派生序列（`derive`，标量程序，逐 bar 对齐）与因子表达式（`factor/expr`，DAG/列式）各带一套词法、解析器、AST、限额与元数检查；语法与错误格式已出现分歧（`^ == && ||` 只有一边、窗口常量规则不同）。
- 结论：统一前端、保留各自目录与执行器。`pkg/exprlang` 提供手写词法 + 优先级攀升解析（并集文法）、带字节偏移的 AST、深度/节点/字节限额、`ArgCount`/`Const`/`ConstInt`；`derive` 的 `lower`/`call` 与 `factor/expr` 的 `lower`/`reference` 只做各自的引用解析和降级，不再含解析代码。
- 为什么不合并函数目录：同名函数的 NaN/无效值语义不同——derive 严格传播 NaN，滚动统计要求整窗有效，`std` 为总体差，`ema` 遇 NaN 重新播种，`if` 对 NaN 条件返回 NaN；factor 用 Missing/Null/NonFinite 有效性、窗口内跳过无效观察、`ts.std` 带 ddof、`where` 惰性选分支，并有 cs/group/mtf/fin/side 等 derive 没有的阶段。统一成一份语义必然改变其中一方既有结果。有限数据上的重叠区（`abs log sqrt sign pow min max clip if/where lag ret ema ma highest lowest tsum zscore corr beta` 与四则、比较）数值一致，由 `factor/expr/derive_overlap_test.go` 守护（固定目录 + 150 个随机表达式，经 derive 逐 bar 与 factor `Plan.Batch` 对拍；另有“只在一边实现的语法在另一边明确报错”的测试）。
- 用户可见变化：derive 新增一元 `+`、Unicode 字段名、窗口实参可带一元号（`ma(x, +5)`；仍不接受算术式）；窗口实参不再产生孤立的 `number` 指令（规范化身份哈希随之变化，仅进程内共享键）；因子表达式对 `^ == != && || !` 与带引号符号由“语法错误”变为降级期明确错误，解析错误文案改为 `期望…`/`unexpected trailing token` 等共享前端措辞，位置仍为 `path:行:列`。
- 性能（交错 A/B，`-benchmem`）：derive `BenchmarkCompile` 16.6→11.5µs（−30%）、allocs 199→82、B/op 14.3→21.0KB；`BenchmarkEval` 0 allocs 不变；`Aligner/AlignerMulti` allocs 3/5 不变（求值代码未改）；factor/expr `BenchmarkCompile` 149.9→148.0µs（−1.2%）、allocs 1373→1284。
