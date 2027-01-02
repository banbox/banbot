# 因子研究扩展与原生 Go 接口

使用入口与支持范围见 [bandoc 统计套利指南](../bandoc/zh-CN/guide/statarb.md) 与[因子指南](../bandoc/zh-CN/guide/factor.md)；数值工具见[stat 内核](../factor/stat/README.md) 与 [lab 研究工具箱](../lab/README.md)。

本页说明因子研究接口。普通配置继续使用现有 `engine: factor`、表达式和组合配置；模型、风险优化和试验接口作为 Go 扩展提供，不需要新增 ML/求解器依赖。所有价格、暴露和分组字段继续从 `DataSeries.Values` 读取。

## 稳健变换和中性化

稳健截面处理与多暴露中性化的表达式函数（参数表见[表达式指南](factor_expression_guide.md#截面和回归函数)）：

```text
cs.mad_winsorize(kline.close, 3)
cs.robust_zscore(kline.close)
group.ols(factor.signal, style.size, style.beta)
group.wls(factor.signal, style.weight, style.size, style.beta)
group.demean(factor.signal, "style", "industry")
group.zscore(factor.signal, "style", "industry")
```

`style` 必须在 bindings 中声明；较慢暴露源使用已有 asof binding，并提供 `max_age_ms`。行业支持原始字符串/其他可序列化字段及 NULL。统计拟合只使用冻结的 Reference 池，然后应用到活跃资产；Evaluation 池不参与拟合。

MAD 使用参考中位数和 `1.4826 × median(abs(x-median))`。MAD 为零时 robust zscore 返回零，MAD winsorize 返回中位数；它们不把 NULL 变成数值。Go 对应 `fcore.RobustZScore`、`MADWinsorize`、`MultiResidual`、`WeightedResidual`。多暴露 OLS/WLS 含截距，WLS 拟合权重必须为正。求解使用两次重正交 QR，按声明顺序丢弃线性相关暴露，样本不足返回 Warmup。

## 成熟历史合成和信号衰减

历史合成方法为 `history-ic`、`history-rank-ic`、`history-icir`、`history-rank-icir`、`history-ewma`。`ComboSpec.Label` 选择驱动中的成熟标签；单标签省略时保留原身份，多标签省略时选最短 horizon，同期限按名称排序，并将选择写入 manifest。`MinSamples` 是截面样本数，`MinPairs` 是每个截面有效资产对数。`MinConfidence` 是均值/标准误阈值，`Decay` 是 EWMA alpha，零值使用 0.2；`Direction` 为 signed（默认）或 positive；`Fallback` 为 equal（默认）、fixed 或 error。

实盘驱动拒绝全部历史方法。所有样本在入库和选权重时检查成熟、可见与原始决策时间，不通过未来标签筛选当期证券池。合成的 `MinConfidence` 仍是未经重叠调整的“均值/朴素标准误”门槛，不能据此宣称独立显著性；单因子分析的 IC 检验已用 HAC，见下节 `ICStats`。重叠收益研究可使用 `HACMean(values, lag)`，lag 由实际持有/采样周期决定。

`ColumnMetrics.RankAutocorrelation` 比较上次与本次冻结参考值，`Decay()` 提供分期限 IC。Accumulator 各 column/label 维护独立顺序，允许短期限的较新决策先于长期限的较旧决策成熟，同期限重复报告仍拒绝。

## 单因子分析与多期限

`research.labels` 可声明多个收益期限（配置见[表达式指南](factor_expression_guide.md#5-放入策略配置并运行)）。各期限共享冻结 Frame，独立捕获价格与成熟；每个决策在每个期限成熟后由 `Evaluate` 各产出一份 `Report`，写为 `events.jsonl` 的一条 `evaluation` 事件（带 `StrategyID`）。

`BuildStrategyAnalysis(strategyID, reports)` 把一个策略的全部 `Report` 按决策时点分组，经与运行摘要相同的 `Accumulator` 汇总为 `StrategyAnalysis`，因此均值与 IR 与 `run.json` 的 `Summary` 一致；同一决策时点同一标签重复则报错。某期限对某决策未成熟时只是没有该份报告：该决策仅从这个期限剔除，并计入 `LabelAnalysis.UnmaturedSections`，其他期限不受影响。结果 `Analysis`（`AnalysisSchemaVersion` = 1，`Quantiles` 默认 `AnalysisQuantiles` = 5，由 `research.quantiles` 配置为 2 到 `MaxAnalysisQuantiles` = 50）包含：

- `ColumnAnalysis`：每个因子列的平均覆盖率、最高分位换手、排名自相关，以及每个标签期限的 `LabelAnalysis`（截面数与成熟/未成熟计数、IC/RankIC 均值与 IR、多空均值与 IR、分位均值、逐决策 `SectionResult`，以及下面的 `ICStats`、`Layers`、`Groups`）；`labels` 按期限、名称排序，逐项 `mean_ic` 是 IC 随标签期限的曲线；`ColumnAnalysis.Decay` 另给出随**执行延迟**的衰减。
- `PortfolioAnalysis`：目标权重在各标签期限上的毛/净收益与单边换手；有非零仓位而标签未成熟时该点为 null，从未有过目标权重的标签不出现。
- `CorrelationMatrix`：因子列截面相关系数在各决策上的均值。
- `ICStats`（`LabelAnalysis.ICStats`/`RankICStats`）：检验平均 IC 是否为 0。重叠标签使相邻决策的 IC 自相关，标准误用 Newey-West（Bartlett 权重，总体方差）`HACMean`，重叠阶数 `lag = ceil(标签期限 / 决策间隔中位数) - 1`（期限不超过间隔时为 0，此时是普通标准误），带宽 `2(lag+1)`，方差乘 `n/(n-带宽)`（直接用 `lag` 作带宽时纯噪声的误报率是名义水平的两到三倍，`TestICStatsCalibration` 固定这一点），`t = 均值/标准误`，p 值用 Student-t，自由度无重叠时 `n-1`、有重叠时 `n/(2(lag+1))`，有效样本 = 样本数 × 朴素方差 / HAC 方差（不超过样本数）。序列不足 10 个互不重叠的标签窗口（`样本数/(lag+1) < 10`）时 HAC 估计偏小，会报出并不存在的显著性，所以 `StdErr`/`TStat`/`PValue`/`EffectiveSamples` 为 null；重叠未知（旧事件无标签期限）、方差为 0 时同样为 null；有效 IC 少于 10 个时整个对象为 null。另含偏度、超额峰度与 IC 为正的占比。`AdjustedP` 是 Benjamini-Hochberg 校正，族只含**本次运行**该策略的全部因子列（含 `score`）与标签，IC 与 Rank IC 分开；不含参数、策略或 `TrialLedger` 里的试验，所以仍低估选择偏差。
- `LayeredBacktest`（`LabelAnalysis.Layers`，`layered.go`）：每个分位是等权满仓组合，持有到该标签期末。只在距上次调仓决策至少一个标签期限的决策上调仓，所以各期互不重叠、净值可连乘。缺失标签收益的成员记 0 收益并保持权重（`MissingReturns` 计数）；成员为空的分位是现金（`EmptyPeriods`）。全截面只有一个取值的决策没有顺序可分，不调仓；始终为常数的列（如 `exposure_scale`）因此没有 `layers`。换手对比按已实现收益漂移并归一的旧持仓：`OneWayTurnover = Σ|Δw|/2`，成本 `CostRate × Σ|Δw|`（`CostRate` 为 manifest 手续费率 + 滑点率，买卖对称），首次建仓 `Σ|Δw| = 1`；单边换手与成本是两个量，成本按双边换手收取。`long_short` 层最高分位多头、最低分位空头，各 0.5 名义（总敞口 1），收益、成本、换手都是两腿的一半，所以是各截面 `long_short` 的**一半**。绩效基于每期净收益；年化按经过的日历时间（365 天/年）折算，跨度不足 30 天或少于 2 期时年化指标为 null。
- `DecayAnalysis`（`ColumnAnalysis.Decay`，`decay.go`）：`research.lags` 里的每个延迟 L（决策数）度量 L 个决策前冻结的因子值对当前标签的 IC/Rank IC 与排名自相关。`Retention` 是该延迟平均 Rank IC 与同一批决策上延迟 0 平均 Rank IC 之比。半衰期对 `ln|Retention|` 随**延迟**做最小二乘（只用与延迟 0 同号的点，至少 3 个点，衰减率为正，否则 `Reason` 为 `too-few-points`/`no-baseline`/`no-decay`），换算成决策数与毫秒（乘决策间隔中位数）。不在标签期限上拟合：更长期限的 IC 是另一个更长的累计收益，不是同一信号的衰减。
- `GroupAnalysis`（`LabelAnalysis.Groups`，`groups.go`）：按 `research.group` 指定的 DataSeries 字段把标的分组，给出组内 IC、Rank IC、均值收益、`MeanFactorRank`（组在全截面因子排名中的位置）、组内多空（按因子值三等分的最高减最低，每侧 `配对数/3`，少于 `MinGroupLongShort` = 6 个配对为 null）。没有分组值（缺失、NULL、空串）的标的并入 `Unlabeled` 组，只影响报告。`MeanContribution` 是该组对全截面平均 IC 的贡献：每个决策组的贡献为 `Σ(x-x̄)(y-ȳ)/(√Sxx√Syy)`（全截面均值与方差），各组之和精确等于 Pearson IC，对有效决策取均值（缺席计 0），所以各组 `MeanContribution` 之和等于平均 IC。
- `RedundancyAnalysis`（`StrategyAnalysis.Redundancy`，`redundancy.go`）：对非 `score` 因子列按 `|平均截面相关|` 做完全连接层次聚类，阈值 `RedundancyThreshold` = 0.7，null 相关视为不相似；代表列是最短期限标签上 `|RankICIR|` 最大者，负相关的被淘汰列标 `Inverted`。**只是报告，不删除任何列**；代表列在评估样本内选出，是需要样本外确认的建议。需要把一个因子对另一些正交化时用表达式 `group.ols(f, x1, x2)` 的残差，不新增语法。
- `FactorReturnAnalysis`（`StrategyAnalysis.FactorReturns`，`factor_returns.go`）：Fama-MacBeth 式。每个决策把标签收益对全部非 `score` 因子列同时回归（各列截面 z-score，含截距，覆盖不足有标签标的一半的列该次不参与），斜率是**每一个截面标准差暴露**的因子收益；再对决策序列求均值、IR 与 HAC t/p（条件同 `ICStats`）。小于舍入误差的斜率记为 0，共线被剔除的列为 null；收益序列为常数时 IR 为 null。它是样本内描述，不是因果也不是预测；t/p **没有**做多重检验校正，也不并入 `AdjustedP`。

不可得的数值（配对过少、常数列）为 null，不填 0。输入快照不完整的决策不参与评估，按策略与流汇总在 `Analysis.Incomplete`（JSON `incomplete`），运行问题在 `Issues`。命令行入口是 `banbot tool factor-analysis RUN_DIR --json`，JSON 字段与读法见 [CLI JSON 契约](../bandoc/zh-CN/guide/cli_json.md)的 `tool factor-analysis --json` 一节（bandoc 里的 `bot` 指用户编译出的策略可执行文件，本目录文档的命令统一写 `banbot`）。

评估设置 `research.quantiles`、`lags`、`group` 位于 `OutputConfig`（`ResearchQuantiles`/`ResearchLags`/`ResearchGroup`），只改变评估报告：不进入策略哈希、manifest 和运行身份，实盘不使用。写法见[因子指南](../bandoc/zh-CN/guide/factor.md)。

把多个运行的日收益合成一条组合曲线后计算年化夏普/索提诺，用 `opt/metrics` 的 `MeasuresByReturns(returns, annualDays)`：`annualDays` 取合成组合自身交易日历的年化天数（24×7 市场 365，A 股约 242），无风险利率为 0，空序列返回 0。返回值 `ReturnMeasures` 含 `Sharpe`、`Sortino` 与同一口径的年化收益 `AnnualReturn`（观测日几何收益按 `annualDays` 折算；观测日少于 30、权益归零或序列为空时 `Rate` 为 nil 并给出 `Reason`）。

## 执行生命周期、成本、归因

`SummarizeLifecycles([]TradeLifecycle)` 消费真实入场/退出请求/退出成交事件，按资产、分组和批次给出持仓时长、实际退出延迟、费用、冲击、funding、成本后收益和累积 PnL 回撤。输入收益和费用必须来自同一冻结 NAV 口径；funding 可为负数（收入）。它不把目标接纳时间伪装成成交年龄。默认聚合 lot 无法提供真实逐批成交归因时，调用者不应伪造 BatchID 事实。

这些报告是原生 Go API，事件由调用者从可核验账本提供；普通 CLI 不会自动采集完整逐批成交归因报告。

`EstimateCapacityCost` 使用报价币计价成交额与 ADV，输出手续费、滑点、平方根冲击、资金费率和最大参与率可行性。Funding 用带符号的持有名义额计算。成本是预估；执行器仍负责真实订单与费用。

`Attribute` 提供 benchmark 超额和 selection/transition/sizing/执行成本的加法分解，保留未解释 residual。style/group 是独立归因视图，不能与上述阶段再次求和以免重复计数。

## 持仓参数研究产物

`SelectParameters(observations, spec)` 接受训练窗口内成本后周期实验观测。它按非重叠 episode 计独立样本，对稀疏资产先使用组/全局建议，达到最低独立样本后按 prior sample 数向上级均值收缩。不同候选按成本后均值减 `ConfidencePenalty × HAC标准误` 比较；候选按名称稳定排序，避免随机 map 顺序影响选择。

产物包含 ManifestID、算法版本、训练起止、样本截至、可用时间、扫描次数及 scope。可通过 `ParameterSelectionSpec.Candidates` 声明候选名称到数值参数的映射，例如 `{"16h":{"min_bars":16,"exit_steps":8}}`，可见候选参数拥有副本并纳入产物 hash。`ResolveParameters` 验证 content hash，只加载推理时已发布且训练结束的匹配数据 manifest 版本。选择窗口不包含测试窗口；测试结果应单独写 trial 的 `OutOfSample`。观测的持仓规则模拟与账本事件采集由既有 runner/policy 或用户扩展完成，本接口不复制一套撮合引擎。

## fit/predict、滚动和模型恢复

原生扩展契约为显式的 `research.Models` 注册表：`Models.Register(versionedName, ModelFactory)`、`Trainer.Fit/Restore`、`Predictor.Predict/Snapshot`。`research.DefaultModels()` 每次返回带内置模型（`linear-ridge-v1`、随机森林）的新实例，互不共享状态；`runner.Registry.Models` 持有运行引擎使用的那一份。工厂每次 fit 创建独立 trainer；推理接口只接特征，不能接未来标签。

```go
models := research.DefaultModels()
artifact, predictor, err := models.Fit(
    "linear-ridge-v1", manifestID, []string{"momentum", "volatility"},
    json.RawMessage(`{"Ridge":0.01}`), samples, window, publishedAt,
)
if err != nil { return err }
prediction, err := predictor.Predict([]float64{momentum, volatility})
path, err := models.Publish(modelDirectory, artifact)
_, restored, err := models.Load(path, inferenceAsOf)
```

内置基线是含截距 ridge/OLS；ridge 不惩罚截距。`VisibleTrainingRows` 检查特征在原始决策时已发布、标签成熟及 fit 截止可见，purge 会排除触及测试区间的标签，embargo 在测试之前保留隔离区。`RollingWindows` 构建有界滚动训练/测试窗口；调用者按窗口 `Models.Fit`，按模型可见时间切换推理。

模型产物保存特征顺序、训练窗口、样本截至、样本数、版本、参数、payload 和内容 hash。发布使用临时文件、Sync、Rename，重复发布验证已有内容；恢复校验 hash/PIT。没有自动线上训练服务、数据库模型中心或第三方 ML 后端，自定义模型可实现同一原生接口。

运行引擎也可通过 `runner.RegisterModelPortfolioBuilder(name, ModelBuilderConfig{ManifestID: trainingManifestID, Artifacts: artifacts})` 注册模型选股 builder，并在 `portfolio.builder` 选择注册名字。每轮从已发布模型中选最新版本，用冻结 Frame 中与产物同顺序的特征 Predict，再复用原 selector。未来版本不参与预测，缺少当期可见模型则跳过新目标。模型 builder 的配置 hash 纳入 StrategyHash。它产生预测的理想目标；lifecycle 的 retain/dropout 默认仍比较基础组合 score，如需使用预测排名，应同时用 `Config.PolicyContext` 显式提供对应分数。

## 风险模型与优化 builder

`risk.EstimateCovariance(timeRows, risk.CovOptions{Kind, Shrinkage})`（`pkg/stats/risk`；可选样本/收缩/对角/Ledoit-Wolf） 估计同资产顺序的样本协方差，支持对角模型与向对角矩阵收缩。`risk.Optimize` 是有界 projected-gradient 基线，检查 PSD，支持 gross、单资产、分组、net、beta、同周期波动率目标和目标单边换手。`LimitNet/LimitBeta/LimitTurnover` 区分零上限与未启用；long-only 显式配置。结果包含 Converged、Status、Violations、现金和剩余约束信息。不能把 infeasible 结果当普通目标，也不会静默放松换手。

原生运行 builder 可用：

```go
err := runner.RegisterRiskPortfolioBuilder("my-diagonal-risk-v1", runner.RiskBuilderConfig{
    ScoreColumn: "score", VolatilityColumn: "volatility",
    RiskAversion: 2, Gross: 1, MaxWeight: 0.1, LongOnly: true,
})
```

然后在 `portfolio.builder` 选择该名字。预拟合协方差还需声明稳定 SIDs、TrainingEnd、AvailableAt；未来风险矩阵拒绝使用。注册配置会深复制，其规范化 hash 纳入 StrategyHash，并在目标诊断记录。这个 builder 无历史状态，换手约束由有状态 policy 或直接 risk.Optimize 的 Previous 输入承担。基线不承诺全局最优；是否收敛与可行性分别报告。

## 元信息、试验目录和缓存

`FactorRegistry.Register/Snapshot` 保存版本化因子名称、方向、说明、数据源和 tags，返回拥有副本。`OpenTrialLedger(path, maxTrials)`/`Append` 提供带上限、内容寻址、幂等追加的 JSONL 试验目录。每条 trial 包含 manifest、算法版本、参数、seed、baseline 标识、扫描次数、训练/测试窗口和分离的训练/样本外指标。torn record 或冲突拒绝恢复并保留原文件；不会悄悄丢弃证据。一个 ledger 句柄支持并发调用；多进程写同一文件需由外层 owner 串行管理。

`CompareTrials` 稳定展示训练与样本外指标，不按测试表现排序做模型选择。`RandomBaselineScores(frozenSIDs, seed)` 提供只依赖冻结成员和 seed 的可重复随机排名；用户将这些分数送入相同 selector，trial 记录 seed 和 baseline 名称。每轮重新随机时，seed 日程应显式记录。

`NewResearchCache(maximumBytes)` 是按字节预算的 LRU，读写均复制 bytes。CacheIdentity 必须包含 manifest、算法、schema、universe、源 revision 与窗口，任一变更产生不同 key。预算包含 key 和 value 长度，不承诺覆盖 Go map/list 本身的常数开销；不替代 Session/Batch，也不保留无限面板。

## 验证

定向测试覆盖稳健数值、共线暴露、组表达式、成熟历史权重、未来标签扰动、模型 hash/PIT/恢复、硬约束不可行、capacity/funding、生命周期、trial 幂等/损坏恢复、参数收缩与 LRU 失效。运行：

```sh
go test ./factor/core ./factor/expr ./factor/research ./factor/runner
go vet ./factor/...
```

真实数据容量、模型有效性和成本参数需要独立样本外研究；本实现的确定性单元测试不会给出“最佳持仓周期”或性能胜于外部框架的结论。
