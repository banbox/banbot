# 因子研究能力对照 AlphaPurify：提案与落地状态

> 性质：对照审阅与提案的落地记录；当前实现以 `doc/project/07_factor_engine.md`、`doc/factor_research_extensions.md` 和 bandoc 的因子指南为准。
> 参考项目：github.com/eliasswu/AlphaPurify（Python/Polars，约 1 万行，浅克隆后只读分析，未运行）。
> 依据：5 份并发阅读笔记（AlphaPurify 的分析器、工具与暴露、提纯与数据库；banbot 的文档与代码），之后逐项对照 banbot 实现复核。
> 每项提案标记为：**已实现**、**已存在**（原有能力，无需新增）、**有意不做**（附原因）。

## 1. 结论摘要

banbot 的因子体系在**研究严谨性与工程化**上强于 AlphaPurify：
- 时点可见（PIT）：`LabelQueue` 只放行已成熟标签，`VersionStore` 按 asOf/replayAt 可见。
- 表达式 DAG 与 Validity 语义，试验账本、内容哈希、可复现 manifest。
- 重叠标签诊断、按时间（而非按行）定义持有期。

AlphaPurify 的价值集中在**分析广度**。对照后，下表的各项分析能力已补齐或确认已存在：

| 优先级 | 项 | 状态 | 落地方式 |
|---|---|---|---|
| P0-1 | IC 显著性（t/p，重叠修正） | 已实现 | `ICStats`：HAC（Newey-West）标准误、Student-t、有效样本数、偏度峰度、Benjamini-Hochberg 校正 |
| P0-2 | 分层回测净值与分层绩效 | 已实现 | `LayeredBacktest`：互不重叠调仓的各分位与多空净值、成本后绩效 |
| P0-3 | 分位数可配置与并列/缺失口径 | 已实现 | `research.quantiles`（2–50，默认 5），口径不变 |
| P1-1 | 分层换手与成本 | 已实现（对称费率） | 漂移权重对比，单边换手与成本；买卖非对称费率有意不做 |
| P1-2 | 衰减：半衰期、滞后扫描、多滞后自相关 | 已实现 | `DecayAnalysis`，按执行延迟拟合 |
| P1-3 | 因子正交化 | 已存在 | `group.ols(f, x1, x2)` 的残差，不新增 `orth()` |
| P1-3 | 因子去重 | 已实现（报告） | `RedundancyAnalysis`：聚类与代表列建议，不删除任何列 |
| P1-4 | 行业/分组贡献 | 已实现 | `GroupAnalysis`，由 `research.group` 指定的 DataSeries 字段分组 |
| P2 | 因子暴露/收益归因 | 已实现 | `FactorReturnAnalysis`：Fama-MacBeth 式因子收益 |
| P2 | IC 序列诊断 | 部分实现 | 偏度、峰度、正值占比已有；滚动/累计/Q-Q 有意不做 |
| P2 | 白盒快照（trace） | 已实现 | `tool factor-snapshot`，不含逐标的收益 |
| P2 | IC 年化口径 | 有意不做 | IR 不年化，文档写明 |
| P3 | 文档/配置不一致 | 已解决 | 见 §5.4 |

## 2. AlphaPurify 不该学的地方

调研发现其实现问题很多。可借鉴的是思路，不是代码：
- **前视/方向错误**：`Exposures.py:205-208` 用 `shift(k)`（k>0）求“未来收益”，实际取到过去价格；`APr_utils.py:3317-3336` 的 EWMA 标准化用了反向累计和，含未来数据。
- **跨标的错位**：`Database.py:362-367` 对按 `[date,symbol]` 排序的整表做 `shift`，未 `.over(symbol)`，防前视滞后基本失效。
- **分箱口径**：先按含 null 的行数计算箱位，null 排在前面，Q1 可能为空；并列值按行序被拆开。
- **指标口径**：P/L 用 `mean_ret/mean_loss`（为负）；Sortino 下行标准差口径不对；行业多空符号疑似错误；ICIR 未说明是否年化。
- **静默失败**：多处 `except Exception` 吞错并返回原值（RANSAC winsorize 实际不生效）；读取失败返回空表。
- **工程**：单文件 4000 行、分层回测与 trace 近乎复制粘贴；测试没有数值断言，且有用例必然失败；README 与参数名不符；声称并行实际串行。
- **没有**：PIT、缓存/版本、重叠标签处理、停牌/涨跌停/容量约束。

教训：每个新增统计量都要有**手算小样本的数值断言**，并有“因子取负则 IC 取反”之类的性质测试（AlphaPurify 唯一有效的测试就是这一类）。

## 3. 提案与落地

### P0-1 IC 显著性（带重叠修正）：已实现
- 起点：`running.ir()` 只有 `mean/sample_std`；`research.HACMean`（Bartlett/Newey-West）原本只用于参数选择，没有接入单因子分析，所以这一项是接线加多重检验校正，不是从零开始。
- 实现：`LabelAnalysis.ICStats`/`RankICStats`（`research/icstats.go`）。
  - 标准误用 `HACMean`，重叠阶数 `lag = ceil(标签期限 / 决策间隔中位数) - 1`；期限不超过间隔时为 0（标签从决策之后开始，相等不算重叠）。有重叠时带宽取 `2(lag+1)` 并做小样本修正：模拟 5 期重叠标签的纯噪声，直接以 `lag` 为带宽时 p<0.05 的比例为 10%–17%，现为 4%–7%（`TestICStatsCalibration`）。
  - 序列不足 10 个互不重叠的标签窗口（`样本数 / (lag + 1) < 10`）时 HAC 估计偏小，会报出并不存在的显著性，所以此时 `std_err`/`t_stat`/`p_value` 为 null，而不是给出偏乐观的数字；标签期限未知（旧事件）或方差为 0 时同样为 null；有效 IC 少于 10 个时整个对象为 null。
  - p 值用 Student-t（自由度无重叠 `n-1`、有重叠 `n/(2(lag+1))`），因为有效样本可能很小；有效样本 = 样本数 × 朴素方差 / HAC 方差，不超过样本数；另输出偏度、超额峰度、正值占比。
  - 多重检验：`adjusted_p` 是 Benjamini-Hochberg。校正族只含**本次运行**该策略的全部因子列（含 `score`）与标签，IC 与 Rank IC 分开。它**没有**接入 `TrialLedger`：分析只读本次运行的事件，台账是另一份产物，两者不在同一份数据里；所以 `adjusted_p` 仍低估选择偏差（参数、策略与其他运行的试验不在族内），用户须自己对这些试验折扣。Bonferroni 标志位与非重叠子采样的保守 t 值没有做：BH 已给出校正，HAC 已处理重叠。
- 与提案的差别：新字段在 `ic_stats`/`rank_ic_stats` 对象内，而不是平铺的 `ic_t_stat` 等；增字段不升 `AnalysisSchemaVersion`。

### P0-2 分层回测净值与分层绩效：已实现
- 实现：`research/layered.go`，独立于交易 `Book`，不进执行路径。每个分位等权满仓、持有到标签期末；`LayerBook` 在评估之间为每个（因子列、标签）保存各分位的漂移持仓；输出每层与 `long_short` 的总收益、年化收益/波动、Sharpe、Sortino、Calmar、最大回撤、胜率、盈亏比（`平均盈利 / |平均亏损|`，正确口径）、换手、成本、缺失收益与空仓计数。
- **重叠标签的收益不能直接连乘**，所以只在互不重叠的决策上调仓（距上次调仓决策至少一个标签期限），其余决策不产生分层区间；期限越长调仓越稀疏。
- 缺失标签收益的成员按持平处理（收益 0、保持权重）并计数，不静默丢掉；没有成员的分位是现金。
- `long_short` 层：最高分位多头、最低分位空头各 0.5 名义（总敞口 1，净敞口 0），收益是各截面 `long_short`（高减低）的**一半**，成本为两腿之和。`q1` 与 `qN` 层分别给出最低、最高分位各自的多头净值，可据此拆看两条腿。
- 与提案的差别：年化按经过的日历时间折算（365 天/年，每年期数 = 期数 / 经过年数），不是按决策间隔单独标注；跨度不足 30 天或少于 2 期时年化类指标为 null。

### P0-3 分位数可配置，统一并列/缺失口径：已实现
- 实现：`research.quantiles`（2–50，默认 5），贯穿分位收益、最高分位换手、分层回测；`Analysis.Quantiles` 取自运行。
- 口径沿用既有实现，没有照搬 AlphaPurify：分箱前已剔除无效因子值；有效值按因子值升序（并列按 SID）排列，第 `i` 个按 `i × quantiles / 个数` 取整落桶，**并列值按 SID 稳定拆开**，而不是按平均秩同箱。这样每个桶大小几乎相等，结果确定。
- **有意不做**“样本数小于 `2 × bins` 的截面标记无效”：有效值少于桶数时部分桶为空，对应分位收益与多空为 null；IC 不依赖分位数，该决策的 IC 照常计入，不因分位数设置而丢截面。

### P1-1 分层换手与成本：已实现（对称费率）
- 实现：`LayerBook` 保存每个分位按已实现收益漂移并归一的持仓，调仓时与新等权目标比较：`dw = Σ|w_new - w_drifted|`，单边换手 = `dw / 2`，成本 = `CostRate × dw`（`CostRate` = manifest 手续费率 + 滑点率，与 `fillPerformance` 同口径，买卖对称）。首次建仓 `dw = 1`，所以成本等于 `CostRate`。区分单边换手（报告用）与成本（按双边收取）。
- **有意不做**买卖非对称费率与只卖出收的印花税类费用：它会改变 `CostSpec` 与策略哈希，且执行路径 `Book` 没有对应口径，分析与执行的费用来源会分叉。
- `TopQuantileTurnover` 保留；每层与多空的换手在 `layers[].mean_turnover`。A 股/期货的停牌、涨跌停不在范围内。

### P1-2 因子衰减：已实现
- 实现：`research/decay.go`，由 `research.lags`（决策次数的延迟列表）驱动：
  1. **滞后扫描**：延迟 L 个决策冻结的因子值对当前标签的 IC、Rank IC，`retention` = 该延迟平均 Rank IC / 同一批决策上延迟 0 的平均 Rank IC。
  2. **多滞后自相关**：因子与 L 个决策前的值的平均截面排名相关。
  3. **半衰期**：对 `ln|retention|` 随**延迟**做最小二乘（只用与延迟 0 同号的点，至少 3 个点，衰减率为正），无法拟合时数值为 null 并给 `reason`（`too-few-points`/`no-baseline`/`no-decay`）。
- 与提案的差别：提案写的是“对 IC 曲线拟合指数衰减”，指标签期限上的 IC 曲线。实现改为按**执行延迟**拟合，因为更长的标签期限是另一个更长的累计收益，不是同一个信号在衰减；各期限的 IC 曲线仍作为 `labels[]` 的 `mean_ic` 列出，但不拟合。AlphaPurify 在这一块只有自相关、没有半衰期。

### P1-3 因子正交化与去重
- **正交化：已存在，不新增语法**。`group.ols(f, x1, x2)` 的残差即对前序因子正交，复用 `MultiResidual`；因此不新增 `orth()`。残差化样本不足时仍按 Validity 语义标无效，不丢整个截面。
- **去重：已实现，只作报告**。`RedundancyAnalysis`（`research/redundancy.go`）：对非 `score` 因子列按 `|平均截面相关|` 做完全连接层次聚类（簇内任意两列都达阈值 0.7，null 相关视为不相似），代表列取最短期限标签上 `|rank_ic_ir|` 最大者，负相关的列标 `inverted`。**不删除任何列**：代表列在评估样本内选出，只是需样本外确认的建议。代表列的选择指标是 `|rank_ic_ir|`，不是 t 值；阈值固定，不可配置。

### P1-4 行业/分组贡献：已实现
- 实现：`research/groups.go`；分组来自 `research.group: {source, field}` 指定的 DataSeries 字段，按决策时刻 as-of 读取，研究层不内置行业字典，没有分组值的标的归入 `unlabeled` 组，只影响报告。
- 每组输出组内 IC/Rank IC、平均收益、`mean_factor_rank`（组在全截面因子排名中的位置，0.5 为中性）、组内多空（按因子值三等分的最高减最低，每侧 `配对数/3`，少于 6 个配对为 null）与对平均 IC 的贡献。
- 与提案的差别：贡献用**精确可加**的分解 `Σ_g∈组 (x-x̄)(y-ȳ) / (√Sxx·√Syy)`（全截面均值与方差），各组之和等于该决策的 Pearson IC，再对有效决策取均值（缺席的组计 0），所以各组 `mean_contribution` 之和等于平均 IC；不是提案里的 `IC_{g,t}·n_{g,t}/N_t` 近似。多空符号有手算用例。

### P2 其他
- **因子暴露/收益归因：已实现**。`FactorReturnAnalysis`（`research/factor_returns.go`）：每个决策把标签收益对全部非 `score` 因子列同时回归（各列截面 z-score，含截距），斜率是每一个截面标准差暴露的因子收益，再对决策序列求均值、IR 与 HAC t/p。这是样本内描述，不是因果或预测；单因子 IC 不控制其他因子，这里控制了。其 t/p **没有**做多重检验校正。
- **IC 序列诊断：部分实现**。偏度、超额峰度、正值占比在 `ic_stats`；逐决策序列在 `series[]`。滚动/累计 IC 与 Q-Q 有意不做：它们是图表加工，前端可由 `series[]` 直接得到，不必占用 schema。
- **白盒快照（trace）：已实现**。`tool factor-snapshot RUN_DIR --at TIME` 从 panel 行与决策事件给出一次决策的逐标的因子值、分位、目标权重及变化。逐标的标签收益不在运行产物里，加入会使事件文件成倍增大，因此没有提供单个标的的收益贡献。
- **IC 年化口径：有意不做**。ICIR 不年化（AlphaPurify 也不年化），在 CLI JSON 文档的字段说明里写明（均值/标准差，不年化）。

## 4. 不采纳

- 单文件巨型类、复制粘贴的绘图代码、Plotly 固定行高布局：banbot 已有 Web 面板与 JSON schema 输出，保持“结构化结果 + 前端渲染”。
- 按行位移的 horizon：banbot 以 `HorizonMS` 按时间定义，更稳，保持。
- RANSAC/随机森林/Lasso 等多种“中性化器”：对因子值截面中性化，OLS/WLS/分组去均值已足够；复杂回归器会降低可复现性与解释性。
- 日历周期调仓（W/M/Q/H/Y）：banbot 已有 `RebalanceDue` 绝对锚点与 `EveryBars`，不重复造。
- 买卖非对称费率：见 P1-1。

## 5. 约束与测试要求

### 5.1 性能
研究评估按决策时点发生，不在逐 bar 热路径；但触及 `runner/engine.go` 的评估调用或逐 bar/逐成交代码时，需按项目规约做 `-benchmem` A/B，分配次数不得上升。`Evaluate` 在回测里每决策每期限调用一次，新增统计避免对标的数做二次方运算。

### 5.2 文档与 schema
- 任何代码改动须同次更新 `doc/project/07_factor_engine.md` 与 `doc/factor_*.md`，只写当前实现，不写流水账。
- 因子研究结果落在运行目录的 JSON/事件文件，不触及两种数据库后端；若后续要把分析结果入库，需两者同时支持。
- 新增字段不升 `AnalysisSchemaVersion`；重命名或改语义要升。无效值输出 null，不输出 0。研究设置 `quantiles`/`lags`/`group` 只改变报告，不进入策略哈希与运行身份。

### 5.3 测试要求（吸取 AlphaPurify 教训）
- 每个新统计量至少一个**手算小样本**数值用例，期望值独立推导，不抄输出。
- 性质测试：因子取负 → IC 取反、多空收益取反；因子单调变换 → RankIC 不变；加常数/缩放 → 不变。
- 前视测试：把标签未来值扰动，任何已成熟前的统计量不得变化。
- 重叠修正：合成自相关序列下校验有效样本数与 t 值；不足 10 个互不重叠窗口时检验为 null。
- 分箱：含 null、含并列、样本不足三类边界。
- 旧事件缺少新字段时照常分析。

### 5.4 文档不一致的核对结果
调研时发现三处文档互相矛盾，已对照源码确认并统一：
1. `lifecycle-v1` 的自动启用条件：以代码为准（`research.PortfolioDefinition.EffectivePolicy`）——未指定 `policy`、未设 `policy_params`，且配置了 `rebalance`/`selection`/`holding`/`transition`/`allocation` 任一子块时自动启用。`factor_portfolio_guide.md` 原写法漏了 `policy_params` 条件，已改正。
2. `research` 配置位置：直接写在 `run_policy[]` 的因子策略条目下（配置规范化把条目内 `factor:` 映射的键合并到条目层，同一键不能两处都写，所以 `run_policy[].factor.research` 是等价的另一种写法，不是另一个位置）。两处文档已写明。
3. CLI 前缀：可执行文件名是 `banbot`（cobra 根命令 `Use: "banbot"`）。bandoc 用户指南用 `bot` 指代用户用 `go build -o bot` 编出的策略可执行文件；`doc/` 与 `kb/` 的开发文档用 `banbot`。跨文档引用 bandoc 里的章节时只写 `tool factor-analysis --json`，不再带前缀。

## 6. 调研置信度

- AlphaPurify 的“确定性 bug”（元组默认值、测试必败、README 参数名不符）来自直接阅读；涉及 polars/sklearn 版本行为的条目（如 RANSAC、`shift` 方向）**未运行验证**。
- banbot 一侧的结论以实现为准：本文的“实现”描述对照 `factor/research/{analysis,icstats,layered,decay,groups,redundancy,factor_returns}.go` 与 `factor/runner/research_options.go` 写成。
