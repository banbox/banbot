# 组合策略、换仓与持仓生命周期

因子公式见 [表达式指南](factor_expression_guide.md)，高级研究 API 见 [研究扩展](factor_research_extensions.md)。

## 先区分三个周期

`run_timeframes` 推进因子计算；`rebalance` 决定普通调仓日程；`holding/transition` 决定持仓资格、退出曲线或批次寿命。它们独立配置。框架不猜测 `swapPerBars`/`holdBars` 的全局含义，也没有固定 16 小时或八步默认。

下面是已有市场、数据库、静态交易对池和 `time_range` 配置的覆盖片段，不能独立连接市场：

```yaml
execution: {mode: weights, funding_policy: explicit-zero}
data: {pit_policy: static-approximation}
run_policy:
  - name: momentum-vol
    id: rotation
    engine: factor
    run_timeframes: [1h]
    params: {window: 24, k: 10}
    prices: {source: kline, timeframe: 1m, field: close}
    decision: {latency_ms: 1, expiry_ms: 120000}
    portfolio:
      long_notional: 1
      short_notional: 0
      policy: lifecycle-v1
      rebalance: {every_bars: 2}
      holding: {min_bars: 16}
      transition: {mode: linear-exit, exit_steps: 8, basis: quantity}
      allocation: {method: equal, reserve_ratio: 0.02}
    research: {labels: []}
```

每小时计算，每两小时普通调仓；首次真实成交满 16 小时后，只有排名落选才进入八步退出。如果首次减仓在第 16h，之后每 2h 一步，最后目标在第 30h 形成。新仓按当前策略 NAV 分配，尾仓先占预算；side notional 表示名义敞口占策略净值的比例，不是杠杆或账户总资金。

## 模式选择

| 模式 | 用途 | 必需/相关字段 |
| --- | --- | --- |
| direct | 调仓时直接收敛到目标 | holding 可限制普通退出 |
| linear-exit | 落选后按原始基准分 N 步归零 | exit_steps、basis: quantity 或 weight |
| cohort | 每轮新建一批，旧批按计划窗口到期 | period_bars，必须为 every_bars 整数倍 |
| geometric | 每步按剩余份额比例退出 | ratio、final_threshold、basis |
| target-step | 每步向新目标移动 alpha 比例 | alpha，取值 (0,1] |

target-step 对新旧资产统一插值，新资产从零权重开始。例如旧仓权重为 1、下一轮完全换到新资产，alpha 为 0.1 时，下一步目标为旧仓 0.9、新仓 0.1；首次从空仓建仓也只分配理想目标的 0.1。最短持有期保护、强制退出及预算/风险约束仍优先，因此约束生效时最终目标可能偏离无约束插值。alpha 小于 1 的渐进退出可能长期保留小额尾仓，不等同于固定步数归零。

quantity 锚定退出开始时的已确认标准资产数量并向零取整；价格和 NAV 上涨不会补回退出仓，外部风险已减得更低时继续保持更低数量。weight 锚定权重，每轮乘最新冻结 NAV，可能因净值变化形成数量回补。第 N 个线性目标显式为零；最低交易额、在途和部分成交可能延迟真正清仓。

`holding.max_bars/max_duration` 在到期后第一个监控网格直接形成零目标，绕过调仓门与普通退出曲线；想“满期后才开始渐退”使用 min。`holding.stop_loss_pct`（如 `0.08` 表示建仓后不利变动 8% 止损）与 `holding.trailing_stop_pct`（如 `0.12` 表示建仓后相对可见有利极值 `high`/`low`/`close` 回撤 12% 追踪止盈，严格排除建仓决策当根 K 线极值以消除同根前视）在每个决策网格（含 `every_bars > 1` 的非调仓步）逐持仓检查：触发标的立即形成零目标（非调仓步以 `Patch` 模式仅平仓触发标的，其余持仓自然随市价漂移、零换手零手续费），并按 `holding.cooldown_bars` 冻结后续 `N` 根决策 bar 禁止重入该标的。`drift_threshold`（`[0, 1)`，可配在 `portfolio.drift_threshold`、`rebalance.drift_threshold` 或 `allocation.drift_threshold`）提供免调仓权重漂移缓冲带：当现有市值权重 `w_cur` 与目标权重 `w_target` 同号非零且 `|w_target - w_cur| < drift_threshold` 时保留精确持仓数量，不产生微调手续费，而清仓（`w_target == 0`）、方向翻转与新开仓始终正常执行。缺 score 不推进普通退出步骤，但仍检查最大期限、止损/追踪止盈和批次到期。反手默认等待原方向实际归零，未知在途不被当作已释放资金。

重入可用 `on_reselect: restore|resume|finish|new-cohort`；默认 restore 补回理想份额，resume 保留当前较小份额，finish 继续原退出。持仓清零后再次入场建立新生命周期；加仓不重置首次成交年龄。

## 固定寿命批次

将上例 holding/transition 替换为：

```yaml
rebalance: {every_bars: 2}
transition: {mode: cohort, period_bars: 16, startup: gradual, sizing: entry-nav}
```

gradual 每轮建立 1/8 预算的批次；seed-all 用当前排名一次建立八个具有不同到期窗口的初始批次。entry-nav 保持批次建仓数量，current-nav 显式重估活跃批次。两者新批都按当前 NAV 配置；cohort 的时间是计划批次窗口，不是所有成交订单统一持有十六小时。

同币批次先汇总净目标，到期与新建可以内部转移已确认贡献，不伪造两笔成交或手续费。计划八单位只成交四单位时，首批到期后的保留数量为 3.5，不会为旧批补成七单位。迟到成交按原计划归属。默认聚合贡献账不能替代严格独立 batch lot/PnL。

## 选股、覆盖和配置校验

`selection.long_k/short_k` 独立控制两侧，或使用 long_quantile/short_quantile。`long_min_score` 与 `short_max_score`（可选有限浮点数，区分省略与显式 `0`）提供绝对动量/分数门控：多头候选须满足 `score >= long_min_score`，空头候选须满足 `score <= short_max_score`。当通过门控的标的数 `m < K`（含 `m == 0` 全市场负动量）时，`unfilled_slot_policy` 默认 `cash`（每个入选标的分配固定单槽位预算 `side_notional / K`，剩余 `(K - m) / K` 留作空仓现金，`m == 0` 时发出显式空组合清仓避险，不会跳过调仓保留旧仓）；设为 `rescale` 时将预算集中在通过门控的标的（受 `asset_cap` 约束）。未启用 `policy` 的默认 `top-bottom-k-v1` 路径也可直接在 `portfolio` 块配置 `long_min_score`、`short_max_score`、`unfilled_slot_policy` 与 `asset_cap`。此外，因子输出若包含保留列 `exposure_scale`、`long_scale` 或 `short_scale`（如 `cs.mean(kline.close > ts.sma(kline.close, 200))` 市场宽度），默认合成自动忽略该列，并将其有效截面均值钳制在 `[0, 1]` 后动态缩放当期多空总敞口（不改变 `lifecycle-v1` 的 `ConfigHash`）。retain_rank 提供持仓排名缓冲（不会保留未通过分数门控的持仓），dropout 控制普通轮次替换数量，group_quota 使用调用者提供的可见分组。分位选择不要求旧 K；完整自定义 policy 不要求未使用的 K 或 side notional。显式旧 builder 继续校验自己的合同。

long_k/short_k 是当轮选择数量，不是实际持仓总数上限。最短持有期保护和渐进退出会保留落选旧仓，因此实际非零持仓可能超过 K；当前没有 max_long_positions/max_short_positions 配置。降低 K 会同时缩小候选范围。若只需控制调仓金额，可使用 allocation.turnover_limit；它不限制持仓数量，强制风险退出仍绕过普通换手预算。

默认存储回测使用固定标的池，快照要求 Reference 与 Investable 中每个标的的所有计划输入在当前网格有效。Weights 回测中 Investable 标的在某网格缺数据（新上市、退市、历史缺口）会被时点宇宙（PIT）剔除，决策在缩减后的宇宙上继续：各池（含 Reference）去掉该标的，持仓按最后有效价平仓（含费用、滑点与 `pit_delist_penalty_bps` 退市惩罚；`lifecycle-v1` 同样处理并清洗 policy 状态），数据恢复后当作新标的重新入选；记入 `UniverseDrops`/`DelistExits`/`DroppedBySID`。只有仅属 Reference 的标的缺数据、一轮内存活标的少于 `pit_min_universe_ratio × 上一次被接受决策时的存活数`（滚动分母，默认 0.5，<0 关闭 PIT；逐个退市始终被接受，单轮大面积缺失被拒绝）或非 Weights 模式才整轮跳过并计入 `Incomplete`。每个标的有大量历史行并不意味着各决策时刻都有完整覆盖。静态 `pairs` 中交易所当前市场表已不再列出（如已摘牌移除）的永续，仅在**因子存储回放的 Weights 模式**（全部 run_policy 都是 factor 引擎、模式为 Weights）下按库内记录解析并保留在池内，条件是库内 K 线范围（1d/1h/15m/5m/1m 的 range 元数据）与回测窗口相交，不依赖可能是合成标记的 `delist_ms`；窗口开始前就已无数据的品种仍报 `symbol not found`。Weights 账本不使用交易所市场元数据（数量不取整、费用来自 manifest），所以这类品种只是不参与“最小下单额”过滤；时序引擎、混合回放、Events/Trade 模式保持原行为，池里有这类品种会明确报 `symbol ... not found in the exchange market table`。因子窗口跨数据页累积，无需令 page_rows 大于最长窗口。

回测结果及 run-completed/run artifact 的 Result.IncompleteStreams 汇总每个失败流的 SID、Source、TimeFrame、Missing、Invalid、FirstGridTime 和 LastGridTime；Missing 表示没有可见记录，Invalid 表示已有记录但不满足所需时间、关闭状态或最大年龄。计数对应非预热阶段被跳过的决策网格，按流汇总而非逐轮保存。检查这些流的上市/退市时间、数据缺口和可见时间后再调整标的池；这些诊断不会改变严格快照语义。

Weights 回测的 `Result.Attribution` 把 NAV 变化拆为多头腿盈亏、空头腿盈亏与成本（费用、滑点、资金费、PIT 成本），并给出各腿换手、决策时刻平均多/空敞口（占 NAV）以及按 `|净贡献|` 排序的 `TopSymbols`（至多 20 个，`Share` 接近 ±1 说明单一品种决定结果）；`FinalNAV − InitialNAV = LongPnL + ShortPnL − 成本 + Residual`，`Residual` 只是浮点舍入。归因是账本的旁路累加，不改变任何成交或净值。`research.panel: none` 关闭每个决策的 panel 行（品种数×列数，长回测可达百万行），事件行、`Summary` 与账本数值不变，默认 `all`。

```yaml
holding:
  min_bars: 16
  max_bars: 48
  stop_loss_pct: 0.08
  trailing_stop_pct: 0.12
  cooldown_bars: 2
  by_asset:
    'BTC/USDT:USDT': {min_bars: 24, trailing_stop_pct: 0}
    'FAST/USDT:USDT': {min_bars: 4, max_bars: 12, stop_loss_pct: 0.05}
transition:
  mode: linear-exit
  basis: quantity
  exit_steps: 8
  by_asset:
    'FAST/USDT:USDT': {exit_steps: 2}
```

资产名来自统一数据 SIDMap；执行 ID 可以不同。每币显式零覆盖可取消对应限制。覆盖优先级为显式 by_asset → 当前可见 resolver 规则 → 默认值。bar 字段不接受浮点截断，未知/冲突/未使用的模式字段预检失败。已有仓位缺年龄证据时，有年龄限制的 policy 默认拒绝猜测；明确接管可用 `holding.adopt: adopt`，从接管时开始计龄。

日程支持 every_bars、绝对 anchor/phase、duration，或显式日/周/月民用 calendar、timezone、calendar_version；交易节假日及 score 变化触发由 Go 回调提供。周期不能同时混用。实际日历和未知资产身份变更不得静默迁移。

### 成分宇宙

回放的可投资集合可以逐网格取自成分数据。`universe`（或 `rolling_universe`）支持：

| 键 | 说明 |
|---|---|
| `mode: members`（别名 `index_members`） | 每个网格取 `group` 在该时刻的全部存活成分，不做流动性排名；只写 `group` 而不写 `mode` 与 `top_n` 时即为此模式 |
| `group` | 成分组 ID，如 `index:000300.SH` |
| `exclude_groups` | 排除在该时刻属于任一组的标的，如 `flag:risk_warning` |

`rolling_liquid_top` 也接受 `group`/`exclude_groups`：排名只在合格成分内进行，两次重组之间离开成分或被标记的标的立即移出。成分区间为 `[start, end)`：纳入当根生效，剔除当根离开，离开时仍有报价的持仓在下一个可执行步平仓。成分数据来自 `runner.Config.Membership`：配置文件启动的存储回放由 `runner.LoadStorageMembership` 自动载入已同步的成分关系，嵌入式 Go 程序自行设置，缺少时启动报错；实盘 `Live` 不做成分宇宙筛选，在公式中用 `in_index(...)`/`has_flag(...)` 取舍。

## Go 扩展与持久恢复

无状态 `RegisterPortfolioBuilder` 产生理想权重；显式 builder 优先，未配置 allocation 时保留其权重。builder 的第四个参数 `research.PortfolioDefinition` 是解析后的 `portfolio` 块（`Builder`、`K`、`LongNotional`/`ShortNotional`、`LongMinScore`/`ShortMaxScore`、`UnfilledSlotPolicy`、`AssetCap`、`DriftThreshold`、`Mode`、`Policy`/`PolicyParams`，以及 `Rebalance`/`Selection`/`Holding`/`Transition`/`Allocation`/`Universe` 子块指针），它也写入 manifest 参与策略身份；`EffectivePolicy()` 返回显式 policy 或自动提升的 `lifecycle-v1`，`PolicyConfig()` 给出对应的 `fportfolio.PortfolioPolicyConfig`。`RegisterPortfolioPolicy(versionedName, factory)` 每 run 创建实例，`policy_params` 由工厂验证。policy 消费只读 `PortfolioContext` 和已接纳 JSON 状态，返回目标/下一状态/诊断；不能直接写账户或提交订单。

`Config.PolicyContext` 可注入或覆盖可见分组、波动率、beta、ForceExit、HoldingRules/TransitionRules 和 RebalanceDue。对于 `inverse-volatility`、`vol-target`、`beta_cap` 以及协方差优化加权（`erc`/`risk-parity`、`hrp`、`min-variance`、`mean-variance`），运行时会自动从 `Frame.Values` 提取保留输出列 `volatility` / `beta`（或 `allocation.volatility_column` / `beta_column`，默认合成自动忽略这些保留列）；若策略未显式输出风险列，`runner` 基于严格 PIT 可见的决策网格收盘价自动维护回看 `allocation.risk_window`（默认 20）的滚动收益率矩阵、波动率与市场 Beta（协方差预热不足 `risk_window` 时平滑回退为 `inverse-volatility` 或 `equal`）。`portfolio` 块配置了 `rebalance`/`selection`/`holding`/`transition`/`allocation` 且既未指定 `policy` 也未设 `policy_params` 时自动启用 `lifecycle-v1`；分组上限/配额仍需 `Config.PolicyContext` 提供可见分组。参数 resolver 应使用 `ResolveParameters` 检查 manifest、hash、训练结束和发布时间。自定义完整 policy 可返回有界 opaque JSON，并遵守冻结目标身份、版本及账户风险合同。

`PortfolioTarget` 的 allocation 明确区分 NAVFraction 与 AbsoluteQuantity，标准资产单位使用精确十进制。`TargetPortfolio` 和 `PortfolioBuilder` 为纯权重；数量目标不能经只支持权重的 output/sink 丢失单位。JSON 输出使用版本化 allocation-decision/allocation-accepted，消费端需支持该合同。

owner 原子接纳执行计划、目标与 checkpoint，并校验 state version、ledger cursor 和 sequence。receipt 已接纳但 SendError 非空时，不回滚状态或生成新计划。近期缓存有界，历史重复通过持久记录校验、恢复原 frozen plan。启动先对账，随后加载匹配的 checkpoint 和成交来源；策略配置/schema 不兼容需要显式迁移。

热更新时仍有真实仓位、在途或活跃批次的资产保留价格/funding 订阅，仅加入 Tracked/执行范围，不重新加入排名/Reference/Evaluation。完全归零结算后释放。候选配置与状态私有，成功切换才生效。

## 回测、研究和示例

普通 `backtest` 的 weights 使用 Book 证据，events 使用共享 paper owner；live 使用真实账户证据。纯 CLI `research` 不创建持仓 Book，启用有状态 policy 会失败。做交易规则扫描使用 `ScanPortfolioTrials` 的隔离 weights，再将核验事件/观测交给研究 API；无状态因子预测期限研究直接用 `research.labels` 声明多个期限，再以 `tool factor-analysis` 读取各期限的 IC 与组合收益（见[研究接口](factor_research_extensions.md#单因子分析与多期限)）。

banstrats 的 `examples/crosssection/lifecycle/` 提供可直接合并基础配置的模式示例、多期限研究与可执行 Go resolver 演示。模型/风险 builder、试验 ledger、HAC、容量和归因详见 [研究接口](factor_research_extensions.md)。当前没有自动线上训练服务、第三方 solver 或 CLI 逐批成交归因报告。
