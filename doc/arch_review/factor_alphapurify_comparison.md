# 因子研究能力优化方案：对照 AlphaPurify

> 性质：优化提案，不是当前实现说明（当前实现见 `doc/project/07_factor_engine.md`）。
> 参考项目：github.com/eliasswu/AlphaPurify（Python/Polars，约 1 万行，浅克隆后只读分析，未运行）。
> 依据：5 份并发阅读笔记（AlphaPurify 的分析器、工具与暴露、提纯与数据库；banbot 的文档与代码）。
> banbot 侧结论来自文档和签名/grep 调研；`research/analysis.go`、`research/diagnostics.go` 已人工核对。其余落地前仍需读实现确认。

## 1. 结论摘要

banbot 的因子体系在**研究严谨性与工程化**上明显强于 AlphaPurify：
- 时点可见（PIT）：`LabelQueue` 只放行已成熟标签，`VersionStore` 按 asOf/replayAt 可见。
- 表达式 DAG 与 Validity 语义，试验账本、内容哈希、可复现 manifest。
- 重叠标签诊断、按时间（而非按行）定义持有期。

AlphaPurify 的价值集中在**分析广度**，banbot 目前较弱的是下面几块：

| 优先级 | 项 | banbot 现状 | AlphaPurify 做法 |
|---|---|---|---|
| P0 | IC 显著性（t/p，重叠修正） | 只有均值/ICIR，明确不宣称显著性 | 单样本 t/p、偏度、峰度（但未做重叠修正） |
| P0 | 分层回测净值与分层绩效 | 仅各分位平均标签收益 + 多空均值/IR | 每分位净值、Sharpe/Sortino/Calmar/MaxDD/胜率、多空、含成本 |
| P0 | 分位数可配置与并列/缺失口径 | 常量 5 分位 | `bins` 可配；但其分箱口径有 bug，不照搬 |
| P1 | 分层换手与成本 | 仅头部分位换手 | 漂移权重 + 调仓日双权重，一次求出各分位换手与成本；买卖非对称费率 |
| P1 | 衰减分析（半衰期/滞后扫描） | 仅各持有期 IC 曲线 | 因子自相关 + 多 horizon IC（也无半衰期） |
| P1 | 因子正交化与去重 | 无（仅相关矩阵报告） | 提纯链：多种中性化、正交化、去极值、标准化 |
| P1 | 行业 IC 贡献 / 行业分解 | 无内置行业；需外部 group | `symbol→industry` 映射，IC 按行业贡献 |
| P2 | 因子暴露/收益归因 | 回测 PnL/成本归因；无因子暴露归因 | `Exposures` 做暴露回归（实现有多处错误） |
| P2 | IC 滚动/累计序列、分布诊断 | 已有逐决策序列，缺滚动/累计/偏峰度 | 滚动、累计、Q-Q |
| P2 | 白盒快照（trace） | 无 | 某时点权重、贡献、调仓前后权重 |
| P3 | 文档/配置一致性 | 3 处文档不一致（见 §5.4） | — |

> **复核订正（读实现后）**，与下文冲突时以此为准：
> - 重叠修正不是从零开始：`research.HACMean`（Bartlett/Newey-West）已存在，只用于参数选择，未接入单因子分析。P0-1 是接线加多重检验修正。
> - 分箱前已剔除无效因子值；并列值按 SID 稳定切分。P0-3 只需把分位数改为可配置，默认口径不变。
> - 因子正交化已有：`group.ols(f, x1, x2)` 的残差即对前序因子正交，不新增 `orth()` 语法。P1-3 只做相关聚类去重。
> - 重叠标签的收益不能直接连乘：分层净值只取互不重叠的决策。
> - 买卖非对称费率暂不做：它会改变 `CostSpec` 与策略哈希，且执行路径 `Book` 没有对应口径。

## 2. 先看 AlphaPurify 不该学的地方

调研发现其实现问题很多。可借鉴的是思路，不是代码：
- **前视/方向错误**：`Exposures.py:205-208` 用 `shift(k)`（k>0）求“未来收益”，实际取到过去价格；`APr_utils.py:3317-3336` 的 EWMA 标准化用了反向累计和，含未来数据。
- **跨标的错位**：`Database.py:362-367` 对按 `[date,symbol]` 排序的整表做 `shift`，未 `.over(symbol)`，防前视滞后基本失效。
- **分箱口径**：先按含 null 的行数计算箱位，null 排在前面，Q1 可能为空；并列值按行序被拆开。
- **指标口径**：P/L 用 `mean_ret/mean_loss`（为负）；Sortino 下行标准差口径不对；行业多空符号疑似错误；ICIR 未说明是否年化。
- **静默失败**：多处 `except Exception` 吞错并返回原值（RANSAC winsorize 实际不生效）；读取失败返回空表。
- **工程**：单文件 4000 行、分层回测与 trace 近乎复制粘贴；测试没有数值断言，且有用例必然失败；README 与参数名不符；声称并行实际串行。
- **没有**：PIT、缓存/版本、重叠标签处理、停牌/涨跌停/容量约束。

教训：每个新增统计量都要有**手算小样本的数值断言**，并有“因子取负则 IC 取反”之类的性质测试（AlphaPurify 唯一有效的测试就是这一类）。

## 3. 建议采纳的优化（按优先级）

### P0-1 IC 显著性（带重叠修正）
- 现状：`running.ir()`（`research/diagnostics.go:354`）仅为 `mean/sample_std`；`Decay()` 注释明确不宣称重叠标签下的显著性。
- 方案：在 `LabelAnalysis` 增加 `ic_t_stat`、`ic_p_value`、`ic_skew`、`ic_kurt`、`effective_n`。
  - 持有期 h 大于决策间隔时，标签重叠，直接用 `sqrt(N)` 会高估显著性。采用 Newey-West（lag = 重叠步数 −1）或按非重叠子采样给出保守 t 值。
  - AlphaPurify 的单样本 t/p 不做重叠修正，**不能照搬**；banbot 已有 `overlapping-labels` 诊断，正好把它升级为“给出修正后统计量”。
  - 多因子/多参数试验：把 `TrialLedger` 的试验数接入，输出多重检验折扣（至少 Bonferroni/BH 标志位）。
- 新字段不改变已有字段语义，按 `AnalysisSchemaVersion` 约定“增字段不升版本”。
- 验收：合成序列已知自相关下，修正 t 值小于朴素 t 值；独立样本下两者一致。

### P0-2 分层回测净值与分层绩效
- 现状：`QuantileMeans` 是各分位平均标签收益，没有净值曲线、回撤、分层 Sharpe；多空仅 `MeanLongShort/LongShortIR`。
- 方案：在 `research` 增加 `LayeredBacktest`（独立于现有 `Book`，专用于因子评估，不进交易执行路径）：
  - 输入：每个决策时点的截面（因子值、标签收益）；输出每分位的净值序列、年化收益/波动、Sharpe、Sortino、Calmar、MaxDD、胜率、盈亏比（`mean_win / |mean_loss|`，正确口径）。
  - 多空净值 = 头部分位 − 底部分位，两腿各 0.5 名义（总敞口 1，净敞口 0），并同时输出多头腿、空头腿。
  - 年化口径随决策间隔显式给出，不用日历天硬编码。
- 与现有口径一致：沿用成熟标签，不引入新的前视。

### P0-3 分位数可配置，并统一并列/缺失口径
- 现状：`AnalysisQuantiles = 5` 常量（`research/analysis.go:17`），`QuintileMean [5]` 数组固定。
- 方案：`Analysis.Quantiles` 已存在于 schema，改为由配置决定（默认 5，支持 3/5/10/20）。
- 口径（避免 AlphaPurify 的 bug）：**先剔除无效因子值，再排名分箱**；并列值按平均秩分箱，同秩不拆开（或明确声明按稳定次序拆开并记录）；样本数小于 `2×bins` 的截面标记无效而非硬分。
- 注意：`[5]running` 等固定数组改为切片，需检查序列化/哈希对 schema 的影响。

### P1-1 分层换手与成本（漂移权重 + 双权重）
- 借鉴点（`FactorAnalyzer.py:682-939`）：把“调仓前漂移后的旧权重”和“调仓后的新目标权重”成对比较，`buy=max(Δw,0)`、`sell=max(−Δw,0)`，一次求出各分位换手与成本；买卖费率分开，印花税类费用可只算卖出。
- 方案：在 P0-2 的 `LayeredBacktest` 里实现；费率取 `Manifest.Costs`，保持与 `Book.Execute` 的 fee/slip 同一来源，另加 `sell_only_fee` 之类的可选项时需同步 manifest 哈希与文档。
- 现有 `TopQuantileTurnover` 保留；新增“每分位换手”和“多空换手”。
- 注意：权重漂移用标签区间收益推进，加密货币 24×7、无涨跌停；A 股/期货的停牌、涨跌停不在本期范围。

### P1-2 因子衰减：半衰期与滞后扫描
- 现状：`Decay()` 只返回各持有期标签的 IC（`research/diagnostics.go:461`），属于“IC 随持有期曲线”。
- 方案：
  1. 对 IC 曲线拟合指数衰减，给出 `half_life`（拟合不稳定时返回 null，附原因）。
  2. 增加**滞后扫描**：因子延迟 L 个决策后对同一标签的 IC，回答“信号滞后执行还剩多少”。
  3. 把现有 `MeanRankAutocorr` 扩展为多滞后自相关。
- AlphaPurify 在这一块也只有自相关，无半衰期，所以是 banbot 自己做的增量。

### P1-3 因子正交化与去重
- 现状：无因子值层面的正交化；`stat.FactorNeutralWeights` 是**组合权重**对暴露中性，不是因子正交化；`CorrelationMatrix` 仅报告。
- 方案：
  - 表达式层增加 `orth(y, x1, x2, …)`：对多个因子做截面顺序正交（Gram-Schmidt）。实现可直接复用已有 `MultiResidual`（残差即对前序因子正交），工作量小，主要是语法、文档与诊断。
  - 研究层增加 `Dedup`：基于相关矩阵（时序平均截面相关）做层次聚类，按 ICIR 或 t 值保留代表，输出被淘汰因子与原因。依赖 P0-1 的显著性才有可靠的“保留谁”。
  - 要求输出时保持有效性语义：残差化所需样本不足时标无效，不静默丢整个截面（AlphaPurify 在回归自变量为空时直接返回 None 丢截面，是反例）。

### P1-4 行业/分组贡献
- 现状：分组来源需外部提供（`core/sectors.go`、`panel/panel_cs.go` 的 `MembershipGroups`）；`research` 层没有按组拆分 IC 与多空收益。
- 方案：`Analysis` 增加可选的 `by_group`：每组的 IC 均值、样本占比、对总 IC 的贡献 `mean_t(IC_{g,t}·n_{g,t}/N_t)`，以及组内多空收益。
- 对加密货币场景，“组”可以是板块/赛道/市值档位，分组数据由 `inputs` 的成员关系提供，不在 research 层内置行业字典。
- 实现时多空符号要单独写手算用例（AlphaPurify 此处疑似符号错误）。

### P2 其他
- **因子暴露/收益归因**：做每个决策时点的截面回归，得到因子收益序列及其 t 值（Fama-MacBeth 风格）。这比 AlphaPurify 的 `Exposures` 更可靠，因为我们已有 `MultiResidual` 与截面算子。价值高但改动大，建议在 P0/P1 完成后再立项。
- **IC 序列诊断**：滚动 IC、累计 IC、偏度/峰度、分布分位，输出到 `Series` 之外的汇总字段；滚动窗口按决策数定义。
- **白盒快照**：按 `decision_time` 导出该时点各分位成员、权重、标签收益、对多空收益的贡献，用于排查“为什么这天亏”。可作为 `factor-analysis` 的子命令，复用 events 数据，不重算。
- **IC 年化口径**：明确 ICIR 是否年化并写入字段说明；AlphaPurify 的 IR 不年化，banbot 现行也是不年化，建议文档里写明。

## 4. 不建议采纳

- 单文件巨型类、复制粘贴的绘图代码、Plotly 固定行高布局：banbot 已有 Web 面板与 JSON schema 输出，保持“结构化结果 + 前端渲染”。
- 按行位移的 horizon：banbot 以 `HorizonMS` 按时间定义，更稳，保持。
- RANSAC/随机森林/Lasso 等多种“中性化器”：对因子值截面中性化，OLS/WLS/分组去均值已足够；复杂回归器会降低可复现性与解释性。
- 日历周期调仓（W/M/Q/H/Y）：banbot 已有 `RebalanceDue` 绝对锚点与 `EveryBars`，不重复造。

## 5. 落地建议

### 5.1 分阶段
1. **阶段 A（统计严谨性）**：P0-1、P0-3，改动集中在 `research/diagnostics.go`、`research/analysis.go`，不影响运行路径。
2. **阶段 B（分层回测）**：P0-2 + P1-1，新增 `research/layered.go`，并在 `Analysis` 增字段。
3. **阶段 C（因子库治理）**：P1-2、P1-3、P1-4。
4. **阶段 D**：P2 项按需。

### 5.2 约束
- **性能**：研究评估按决策时点发生，不在逐 bar 热路径；但若触及 `runner/engine.go` 的评估调用或逐 bar/逐成交代码，需按项目规约做 `-benchmem` A/B，分配次数不得上升。
- **文档同步**：任何代码改动须同次更新 `doc/project/07_factor_engine.md` 与 `doc/factor_*.md`，只写当前实现，不写流水账。
- **QuestDB/Timescale**：因子研究结果落在 run 目录 JSON/事件文件，不触及两种数据库后端；若后续要把分析结果入库，需两者同时支持。
- **schema**：新增字段不升 `AnalysisSchemaVersion`；重命名或改语义要升。无效值输出 null，不输出 0。

### 5.3 测试要求（吸取 AlphaPurify 教训）
- 每个新统计量至少一个**手算小样本**数值用例。
- 性质测试：因子取负 → IC 取反、多空收益取反；因子单调变换 → RankIC 不变；加常数/缩放 → 不变。
- 前视测试：把标签未来值扰动，任何已成熟前的统计量不得变化。
- 重叠修正：合成自相关序列下校验有效样本数与 t 值。
- 分箱：含 null、含并列、样本不足三类边界。

### 5.4 现有文档不一致（调研顺带发现，落地前核对）
1. `lifecycle-v1` 的自动启用条件：`factor_portfolio_guide.md` 约 L116 写“未指定 `policy`”，`07_factor_engine.md` 约 L463 写“未设置 `policy_params`”。
2. `research` 配置位置：`factor_expression_guide.md` 约 L237 写在 `run_policy[]` 条目下，`07` 约 L465 写 `run_policy[].factor.research`。
3. CLI 前缀：多数文档用 `banbot`，`factor_research_extensions.md` 约 L43 与 `07` 约 L239 用 `bot tool factor-analysis`。

以上三条由文档阅读得出，未对照源码确认哪边正确。

## 6. 调研置信度

- AlphaPurify 的“确定性 bug”（元组默认值、测试必败、README 参数名不符）来自直接阅读；涉及 polars/sklearn 版本行为的条目（如 RANSAC、`shift` 方向）**未运行验证**。
- banbot 的“缺失项”均为 grep 确认（无 orthogon 因子正交、无 t-stat/p-value、无半衰期、无市值字段）；各模块语义细节以实现为准。
