---
title: "多因子与截面策略"
---

Banbot 支持两种策略引擎：时序引擎 `time_series` 按品种驱动 `TradeStrat`，因子引擎 `factor` 在一个决策轮次冻结整个 Universe，计算因子、截面变换、组合分数并输出目标组合。两者使用同一份 YAML 和普通回测/交易入口，省略 `engine` 时仍选择时序引擎。

## 从数据到目标组合

因子图由字段、时序节点和截面节点组成。多列输出经等权、固定权重或历史 IC 组合后，由默认 top/bottom-k 或自定义 portfolio builder 生成 `TargetPortfolio`。Full 表示完整目标；Patch 只更新指定标的，省略的持仓不会隐式清零。

Universe 分别声明 investable、reference、tradable、evaluation 和 tracked 集合；参与截面估计不意味着允许下单。计算共享只发生于命名空间、时钟、采样、图和快照兼容的消费者，组合预算、目标和账户仍各自独立。

输入统一使用 `orm.DataSeries.Values map[string]any`，包含自定义列、具体类型和 NULL；缺失键和显式 NULL 不等价。时序指标的数值视图不会替换原始字段。


`backtest`/`trade`/`research` 默认从 `--datadir` 或 `BanDataDir` 找到市场基础配置。需要跳过默认文件时提供 `--no-default --config /absolute/config.yml`；`@`/`$` 配置路径仍要求数据目录。归档、输出和账户资源要求仍需满足。

## 统一命令

`banbot backtest` 和 `banbot trade` 加载一份 `run_policy`，按配置选择时序、因子或混合引擎路径，无需另选因子启动命令。回测模式依次取 `--mode weights|events`、`execution.mode`、默认 `events`；混合回放必须使用 `events`。纯时序任务保留已有回测行为。

因子诊断使用根命令 `research --config strategy.yml`，版本归档使用 `data archive --input records.jsonl --out chunk.gob`，独立表达式使用根命令 `validate --spec formula.yml` / `explain --spec formula.yml`（带 `--json` 的输出与失败码 `invalid_expression` 见 [CLI JSON 契约](./cli_json.md#bot-validate-json-bot-explain-json)）。策略配置统一使用 YAML。

因子或混合配置的 `trade --dry-run` 启动历史 `events` 回放，不是实时行情模拟。所有引擎的实时模拟使用 YAML `env: dry_run`，经 Hub 的持久化 paper 账户执行，并要求 `funding_policy: explicit-zero`。`--live-provider` 仅供含因子策略的 `trade` 覆盖执行来源；纯时序配置通过 YAML 选择。启动步骤见[共享账户与 Hub](./execution.md)。

每个任务拥有显式 `runtime.Runtime`、配置快照、时钟、策略状态和取消上下文。运行态隔离不意味着交易所余额隔离：主动绑定同一账户的策略共享账户执行协调器，保留各自的持仓归因和资本预算。要求交易执行也互不影响的任务应使用不同账户及资源身份。取消时先停止接收，再等待在途回调和计算结束后释放资源；释放一个消费者不会停止仍在借用共享服务的其他消费者。

## 配置一个内置策略

以下是添加到已有数据库、交易所、账户、交易对池和 `time_range` 配置的覆盖文件，不是独立可运行的完整市场配置：

```yaml
data:
  pit_policy: static-approximation
execution:
  mode: weights
  funding_policy: explicit-zero
run_policy:
  - name: momentum-vol
    id: momentum
    engine: factor
    run_timeframes: [1h]
    params: {window: 24, k: 10}
```

一个因子策略只接受一个决策周期。默认 24 期窗口至少需要 25 根已闭合小时观测才能形成有效动量。最新值数据库不能还原历史修订和发布时间，`static-approximation` 是明确的研究假设。严格 PIT 使用不可变版本归档或具有版本/可见性证明的历史 provider。

无需版本标记，普通加载不改写原文件。显式 `engine: time_series` 或 `engine: factor` 选择新引擎语义；未声明引擎的旧策略保留原自定义参数。`id` 是稳定策略身份，`account` 选择账户，`capital_weight` 分配同账户策略资本，不等同于 `stake_rate`。不要把非投资集合的参考资产分配成可交易持仓。

## 策略条目键、价格流与成交有效期

以下键直接写在 `run_policy[]` 条目下（与 `name`、`engine`、`id`、`account`、`capital_weight`、`run_timeframes`、`params`、`pairs` 并列）：

| 键 | 用途 |
| --- | --- |
| `expressions` / `definition` | 表达式或已注册 Go definition，二选一 |
| `portfolio` | 选股、名义额、调仓、持仓、退出与资金分配，见下文 |
| `combo` | 外层合成配置；设置 `method` 时整体覆盖 `expressions.combine` |
| `prices` | 成交价流 `{source, timeframe, field}` |
| `decision` | 决策与成交时点：`latency_ms`（默认 1）、`expiry_ms`（默认 60000，须大于 `latency_ms`）、`max_pending`（默认 64）、`interval_ms`、`delay_ms`、`source_event_decisions`/`source`/`timeframe` |
| `universe`（别名 `rolling_universe`） | 时点滚动流动性宇宙，见下文 |
| `research` | `labels`、`label_wait_ms`、`panel` |
| `screen` | 选股漏斗：条件、排名、前 N，见[选股漏斗](#选股漏斗) |
| `manifest.costs` | `fee_rate`、`slippage_rate`、`funding_policy`、`funding_apr` |
| `funding_source`、`initial_nav`、`max_records`、`archive` | 资金费流、初始净值、记录上限、不可变归档输入 |
| `option_expiry_source`、`terminal_settlement_source` | 仅 events 回放：驱动期权到期与终止结算的数据源名，live 不接受 |
| `pit_min_universe_ratio`、`pit_delist_penalty_bps` | 缺数据品种的时点剔除阈值与退市惩罚，见下文 |

未知键会在启动时报错。`funding_policy`（写在 `execution` 或 `manifest.costs`）取 `explicit-zero`、`required-stream` 或 `storage`；存储回放必须显式声明，`storage` 默认读取内置 `funding_rate` 数据源，只对合约腿结算。

内置 `momentum-vol` 的分数是 `z(动量) - z(波动率)`：动量为 `window` 期收益，波动率为 1 期收益的 `window` 期标准差，两者各做 1% 缩尾后标准化，默认 `window: 24`。它是带低波倾向的动量，不是纯动量。

### 零成交陷阱

Weights 回测在未写 `prices` 时使用决策周期收盘价流。目标只在决策时间加 `latency_ms` 之后、`expiry_ms` 之内的报价上成交：1h 决策配 1h 收盘价流时，下一个报价晚于默认 60 秒有效期，所有非空目标过期，成交为 0。请为 1h 及更粗周期的策略声明 1m 或 tick 价格流：

```yaml
prices: {source: kline, timeframe: 1m, field: close}
decision: {latency_ms: 1, expiry_ms: 120000}
```

Events 回放和实盘只接受 `event`（tick）或 `1m` 价格流。仅调大 `expiry_ms` 会让成交发生在下一根 K 线收盘价，通常不是预期口径。

### 聚合决策周期

`run_timeframes`（以及表达式 `timeframe`、`kline` 绑定的 `timeframe`）可以是已存周期（1m、5m、15m、1h、1d）或被它们整除的任意周期，例如 30m、2h、4h、8h、12h、3d、1w。聚合 K 线在读取时由较细周期合成：加密等 24x7 市场按 UTC 对齐，3d/1w 沿用与时序引擎相同的对齐锚点；A 股、美股等会话日历市场按各自交易日历分桶，日线标签为交易日当地零点（见[多市场配置](./multi_market.md#会话市场的-bar-时间戳)）。决策时刻是 bar 的收盘，桶收盘前不可见，末尾不完整的桶丢弃。`every_bars`、窗口和 `ts.lag` 都以聚合后的 bar 计数。不能被已存周期整除的周期会在打开数据库前报错并列出已存周期；`prices.timeframe` 同样受检。

### 时点滚动流动性宇宙

用根配置 `pairs` 作为候选超集，按已可见的成交额定期重选进入可投资集合的品种：

```yaml
universe:
  mode: rolling_liquid_top
  top_n: 20
  lookback_days: 30
  min_listing_days: 14
  reconstitute_days: 30
  always_include: ['BTC/USDT:USDT', 'ETH/USDT:USDT']
```

| 键 | 说明 |
| --- | --- |
| `mode` | `rolling_liquid_top`（别名 `liquid_top`）、`members`（别名 `index_members`，只按成分，不排名）或 `static`（关闭） |
| `top_n` | 每次入选数量，1–10000 |
| `lookback_days` / `lookback_bars` | 成交额回看窗口，二选一；默认 30 天，使用 `quote`，缺失时回退 `close * volume` |
| `min_listing_days` / `min_age_bars` | 最短可见上市跨度，二选一；默认 14 天，`-1` 关闭 |
| `reconstitute_days` / `reconstitute_bars` / `schedule` | 重选间隔，三选一；默认 30 天，`schedule` 取 `daily`、`weekly`、`monthly`（UTC 日历边界） |
| `always_include` | 常驻品种，可写完整符号 |
| `group` / `exclude_groups` | 成分分组 id（如 `index:000300.SH`）与要排除的分组（如 `flag:risk_warning`），每个决策网格按时点读取；`members` 模式至少要写其一，且不能带流动性参数；`static` 模式不能带它们 |

每个重选边界只使用该时刻已可见的 K 线；成交额降序，同额按符号排序。已上市但未入选的候选在后台预热指标，但不进入截面参考池。退出宇宙且仍有报价的持仓在下一个可执行步平仓。`universe` 与 `rolling_universe` 不能同时设置，也可写在 `portfolio` 下。

缺数据处理：Weights 回测中，某个可投资品种在决策网格上缺输入（退市、未上市、空洞）时，该品种被剔除并平仓，决策继续在缩减后的宇宙上进行；剩余可投资品种少于上次接受决策存活数的 `pit_min_universe_ratio`（默认 0.5，`< 0` 关闭剔除）时整轮跳过。被剔除持仓按最后有效价平仓，并额外扣除 `pit_delist_penalty_bps`（默认 100，`< 0` 关闭）。

## 独立调仓与持仓生命周期

在已有因子策略的 `portfolio` 中显式启用 `lifecycle-v1`，可分别控制调仓、选股、持仓、退出与资金分配。省略 policy 且没有这些子块时继续使用原有 builder 和纯权重目标（写了子块而未设 `policy_params` 时自动启用）。

| 未指定的设置 | `lifecycle-v1` 默认值 |
| --- | --- |
| rebalance | every_bars: 1；日历默认时区 UTC，必须声明 calendar_version |
| selection | 省略整个 selection 时，启用的多/空侧沿用 params.k；missing_scores: skip |
| holding | 无最短/最长限制，无冷却；启用年龄限制后，缺首次成交证据的已有持仓须显式 adopt，否则拒绝 |
| transition | direct；linear-exit/geometric 的 on_reselect: restore，basis 须明确指定 |
| cohort | startup: gradual、sizing: entry-nav、entry_window_bars 等于 every_bars |
| allocation | equal，无现金预留及额外上限；显式 builder 且省略 allocation 时保留其权重 |

selection 的多/空 K 与分位在同侧互斥；分位选择不要求旧 params.k。missing_scores 可选 skip/shrink/cash，分别跳过不足样本的普通选择、缩小选择数或显式现金目标。retain_rank 提供排名保留缓冲；dropout 为每侧每轮允许退出的落选持仓数量，优先退出排名最差者。纯 research 不默认创建持仓账本：以下 policy 示例用于 weights/events 或具备证据的 live；普通 CLI research 请使用未启用 policy 的配置。嵌入 research 开启 policy 必须自行提供 `runner.PolicySink`。adopt 从当前网格开始计龄，不会还原未知的历史成交时间。

以下片段表示基础时钟 1h、每 2 个 bar 调仓；首次实际成交满 16 个 bar 后，排名落选的持仓分 8 个合格轮次减到零：

```yaml
run_policy:
  - name: momentum-vol
    id: rotation
    engine: factor
    run_timeframes: [1h]
    params: {window: 24, k: 10}
    portfolio:
      long_notional: 1.0
      short_notional: 0.0
      policy: lifecycle-v1
      rebalance: {every_bars: 2}
      holding: {min_bars: 16}
      transition: {mode: linear-exit, exit_steps: 8, basis: quantity}
      allocation: {method: equal, reserve_ratio: 0.02}
```

这是已有市场/数据/账户配置的覆盖片段。`basis: quantity` 固定退出开始时的真实数量，后续净值上涨不会买回退出仓；`basis: weight` 按权重衰减并乘当轮净值。新增持仓按当前策略 NAV 配置，退出尾仓先占预算。目标接纳和成交分别记录，未成交减仓不能当成已释放现金。

如果需要“每两小时换一批、每批持有十六小时”，使用下列组合，替换上例的 holding/transition：

```yaml
rebalance: {every_bars: 2}
transition: {mode: cohort, period_bars: 16, startup: gradual, sizing: entry-nav}
```

`gradual` 首次投入一个批次的预算；`seed-all` 按当前排名一次创建所有初始批次。`entry-nav` 保持批次建仓数量，`current-nav` 每次重估活跃批次。cohort 按计划批次窗口到期，期限须为调仓间隔的整数倍。它与“满 16h 后才开始八次退出”具有不同持仓路径。

| 维度 | 内置能力 |
| --- | --- |
| rebalance | every_bars、anchor/phase、duration，日/周/月民用日历与时区/version |
| selection | long_k/short_k、long_quantile/short_quantile、retain_rank、dropout、group_quota、缺分数处理 |
| holding | min/max bars 或 duration、by_asset、cooldown_bars、stop_loss_pct、trailing_stop_pct、显式接管 adopt |
| transition | direct、linear-exit、cohort、geometric、target-step，适用模式的重入及每资产规则 |
| allocation | equal、score、inverse-volatility、fixed-notional、vol-target、erc、hrp、min-variance、mean-variance，risk_window、shrinkage、reserve、asset/group/net/beta cap、turnover_limit |

direct 在允许退出时直接归零；geometric 每轮乘 ratio，低于 final_threshold 后归零，两者参数须在 (0,1)。target-step 按 alpha 向新目标靠近，alpha 须在 (0,1]。linear-exit/geometric 的 on_reselect 可选 restore（恢复理想目标）、resume（保留当前退出水平，之后再落选时继续）、finish/new-cohort（先完成退出）；反向入场先等待归零。风险强制退出不受普通换手预算阻挡。

`holding.max_bars` 在第一个到期监控网格直接产生零目标，绕过普通调仓门和退出曲线；实际成交可能延迟。缺 score 不推进普通退出阶梯。持仓/在途的资产退出选股池后继续保留执行价格与 funding 订阅，归零且结算后才释放。

cohort 的入场窗口结束后不再补足原计划，迟到真实 fill 按原计划来源归属。同资产的批次贡献先内部转移再净额执行，不虚构成交或手续费。当前是聚合执行贡献，不提供独立逐批 execution lot、严格逐批成交期限和逐批 PnL。

例如 `holding.by_asset: {'BTC/USDT:USDT': {min_bars: 24}}` 覆盖默认期限；显式零值表示取消该资产的相应限制。资产名使用数据 SIDMap 的统一 symbol。分组、波动率、beta 或自定义条件通过 Go `Config.PolicyContext` 提供当时可见数据；需要这些输入的规则在数据缺失时返回诊断或错误。

自定义 `RegisterPortfolioPolicy` 工厂为每策略创建独立实例，使用带版本的名称与 `policy_params`。原 `RegisterPortfolioBuilder` 继续生成理想目标；显式 builder 优先，未配置 allocation 时保留其权重。复杂交易日历与其他退出曲线可通过调度回调或完整 policy 实现。

`swapPerBars`/`holdBars` 未作为全局别名：使用明确的 every_bars、min/max_bars 或 period_bars。未知字段、非整数 bar、冲突/未使用字段及不支持的目标消费端会拒绝运行。数量目标输出为版本化 `allocation-decision`/`allocation-accepted`，不会隐式转回旧权重格式。

多期限、稳健中性化、历史合成、参数扫描、模型与风险 builder 见 `doc/factor_research_extensions.md`。研究报告与高级插件提供原生 Go API；当前 CLI 不自动生成完整逐批成交归因。历史 IC 系列在 live 未接成熟历史 provider 前仍禁用。

### 绝对分数门控与动态敞口

`portfolio`（默认 top/bottom-k 路径）和 `selection`（`lifecycle-v1`）都支持：

| 键 | 说明 |
| --- | --- |
| `long_min_score` / `short_max_score` | 可选有限数值，区分省略与显式 `0`。多头候选须 `score >= long_min_score`，空头候选须 `score <= short_max_score`；`retain_rank` 不会保留未通过门控的持仓 |
| `unfilled_slot_policy` | 通过门控的标的数 `m < K` 时：`cash`（默认）每个入选标的分配 `side_notional / K`，其余留作现金，`m == 0` 输出显式空组合清仓；`rescale` 把预算集中到通过门控的标的，受 `asset_cap` 约束 |
| `asset_cap` | 单标的权重上限 |
| `drift_threshold` | `[0,1)` 的免调仓漂移缓冲，见下 |

因子输出若包含保留列 `exposure_scale`、`long_scale` 或 `short_scale`，默认合成会自动忽略该列；它的有效截面均值被钳制到 `[0,1]`（全部无效按 1）后，动态缩放当期多空总名义额（`long_scale`/`short_scale` 只缩放对应一侧）。例如以市场宽度控制总敞口：

```yaml
outputs:
  score: 'cs.pct_rank(ts.return(positive(kline.close), 42)) - 0.5'
  exposure_scale: 'cs.mean(kline.close > ts.sma(kline.close, 50))'
```

完整示例见 [regime-gate.yml](https://github.com/banbox/banstrats/blob/main/examples/crosssection/advanced/regime-gate.yml)，其中还用 `mtf.asof` 与 `ref.field` 加入 BTC 日线趋势门控。

### 风险列与资金分配

`allocation.method` 取 `equal`（默认）、`score`、`fixed-notional`（须 `fixed_notional`）、`inverse-volatility`、`vol-target`（须 `vol_target`）、`erc`（别名 `risk-parity`）、`hrp`、`min-variance`、`mean-variance`（可设 `risk_aversion`）。相关键：

| 键 | 说明 |
| --- | --- |
| `risk_window` | 滚动收益窗口，默认 20 |
| `shrinkage` | 协方差非对角收缩率 `[0,1]` |
| `reserve_ratio`、`asset_cap`、`group_caps`、`turnover_limit` | 现金预留与各类上限 |
| `net_cap` / `beta_cap` | 组合净敞口 / 市场 beta 上限 |
| `volatility_column` / `beta_column` | 风险列名，默认 `volatility` / `beta` |

`inverse-volatility`、`vol-target`、`beta_cap` 与协方差类方法读取因子输出中的保留列 `volatility` / `beta`（默认合成自动忽略它们）。未输出时，运行器用决策网格上当时可见的收盘价自动维护 `risk_window` 窗口的收益矩阵、波动率与市场 beta；协方差预热不足时平滑回退为 `inverse-volatility` 或 `equal`。分组上限仍需 Go `Config.PolicyContext` 提供分组。在 `portfolio` 中写了 `rebalance`/`selection`/`holding`/`transition`/`allocation` 且既未指定 `policy` 也未设 `policy_params` 时自动启用 `lifecycle-v1`。示例：[risk-hrp-exits.yml](https://github.com/banbox/banstrats/blob/main/examples/crosssection/advanced/risk-hrp-exits.yml)、[risk-minvar-beta.yml](https://github.com/banbox/banstrats/blob/main/examples/crosssection/advanced/risk-minvar-beta.yml)、[liquid-top-erc.yml](https://github.com/banbox/banstrats/blob/main/examples/crosssection/advanced/liquid-top-erc.yml)。

### 止损、追踪止盈与漂移缓冲

```yaml
portfolio:
  policy: lifecycle-v1
  rebalance: {every_bars: 5, drift_threshold: 0.03}
  holding:
    stop_loss_pct: 0.1        # 建仓后不利变动 10% 止损
    trailing_stop_pct: 0.15   # 相对建仓后可见有利极值回撤 15% 止盈
    cooldown_bars: 2          # 触发后 2 根决策 bar 内禁止重入
    by_asset:
      'BTC/USDT:USDT': {trailing_stop_pct: 0}   # 显式 0 取消该资产的限制
```

`stop_loss_pct`、`trailing_stop_pct` 取值 `[0,1)`，在每个决策网格（含 `every_bars > 1` 的非调仓步）逐持仓检查；追踪极值排除建仓当根 K 线。触发的标的立即归零，非调仓步只平触发标的，其余持仓随市价漂移、不产生换手。`drift_threshold`（可写在 `portfolio`、`rebalance` 或 `allocation` 下）：现有权重与目标权重同号非零且差小于阈值时保留原持仓，清仓、反手和新开仓照常执行。

## 用 Go 写策略：三种入口

将注册函数放入已被项目导入的 Go 包，再重新编译机器人；按示例需要导入 `factor/core`（别名 `fcore`）、`factor/runner`、`factor/strategies/statarb`（别名 `fstatarb`）和 `factor/stat`（均在 `github.com/banbox/banbot/` 下）。先选引擎，再选最短入口。三者共用同一份 YAML 与 `DataSeries.Values`，差别只在“信号如何变成仓位”：

| 需求 | 引擎 | 入口 |
| --- | --- | --- |
| 每个品种独立择时 | 时序 | `strat.AddStratGroup` + `TradeStrat`（见[自定义策略](./strat_custom.md)） |
| 全市场打分后多空 top/bottom-k | 因子 | `runner.RegisterFactor`（下例） |
| 两个及以上品种的价差回归（统计套利） | 因子 | `fstatarb.RegisterPairs` 等，见[统计套利与期现](./statarb.md) |
| 需要自定义组合/生命周期 | 因子 | `RegisterDefinition` + `RegisterPortfolioFactory`（本页上文） |

### 截面因子：一次注册

```go
func init() {
	if err := runner.RegisterFactor("my-mom", func(c runner.FactorContext) (runner.FactorSpec, error) {
		w := c.Params.Int("window", 24)
		return runner.FactorSpec{Outputs: map[string]*fcore.Node{
			"mom": fcore.ZScore(fcore.Return(c.Close(), w)),
		}}, c.Params.Err()
	}); err != nil {
		panic(err)
	}
}
```

```yaml
run_policy:
  - {name: my-mom, id: mom, engine: factor, run_timeframes: [1h], params: {window: 24, k: 10}}
```

`c.Params` 与时序策略的 `pol.Param` 作用一致：读取 `params`，缺省用默认值。`Int` 遇到小数、`Bool` 遇到非 0/1 会通过 `Err()` 报错而不是截断；`Unused()` 可列出拼错、从未被读取的参数名。多个输出默认等权合成，需要其他方式时设置 `FactorSpec.Combine`。

`FactorContext` 还提供以下辅助方法：

| 方法 | 说明 |
| --- | --- |
| `Open/High/Low/Close/Volume/Quote/BuyVolume()` | 决策周期上的 K 线字段节点（`Quote` 为计价成交额） |
| `Field(name)` | 任意 K 线字段 |
| `SourceField(source, name)` | 非 K 线数据源（`funding_rate`、`open_interest`、`premium_kline`、`index_kline`、`mark_kline`）；原生周期与决策周期不同时自动做无前视 AsOf 对齐 |
| `RefField(symbol, name)` / `RefSourceField(symbol, source, name)` | 指定基准品种的字段 |
| `SubTF(sourceTF, build, maxAge...)` | 在源周期子图上求值再对齐到决策周期 |
| `SectorCode()` | 内置赛道编码 |

### 统计套利

配对、滚动配对、协整篮子、残差 s-score 和期现 carry 使用 `fstatarb.RegisterPairs` 等专用注册接口，一次声明即可运行，详见[统计套利与期现](./statarb.md)。

## 用表达式编写多因子

表达式在启动时编译为原生图，运行时不逐事件解释字符串。以下替换上面的 `run_policy`；两个命名输出共享底层字段和时序节点：

```yaml
run_policy:
  - name: MyFactors
    id: my_factors
    engine: factor
    run_timeframes: [1h]
    params: {k: 3}
    portfolio: {long_notional: 0.5, short_notional: 0.5, mode: full}
    expressions:
      schema_version: 1
      timeframe: 1h
      bindings:
        kline: {source: kline, timeframe: 1h}
      params: {window: 24}
      outputs:
        momentum: 'cs.zscore(ts.return(positive(kline.close), param.window))'
        momentum_rank: 'cs.rank(ts.return(positive(kline.close), param.window))'
      combine: {method: equal}
```

`params.k` 是组合选股数量，`expressions.params.window` 是公式窗口，不会自动互相复制。表达式策略不需要注册同名 Go definition，不要同时指定 `definition`。组合可选 equal、fixed、history-ic、history-rank-ic、history-icir、history-rank-icir、history-ewma；历史方法只使用决策时已成熟可见的样本，当前实盘驱动拒绝全部 history 方法。

自定义 Go 策略通过 `runner.RegisterDefinition(name, builder)` 注册，builder 签名为 `func(runner.Config) (*fcore.Plan, research.ComboSpec, error)`。自定义组合通过 `runner.RegisterPortfolioBuilder` 注册唯一版本名。字段节点、缺失策略和算子版本都应显式声明。详细接口见 因子 API。

### 表达式算子速查

因子表达式与策略派生序列（`Feeds().Derive`）使用同一个解析前端，语法一致；因子语言只实现下表中的算子，`^ == != && || !` 与带引号符号 `"X".close` 属于派生序列语言，在因子表达式里会报“不支持”错误（幂请用 `pow`）。两种语言重叠的函数在有限数据上结果一致；因子表达式对无效值（缺失/NULL/非有限）使用有效性模型并在窗口内跳过无效观察，派生序列则严格传播 NaN。

| 类别 | 算子 |
| --- | --- |
| 逐点 | `+ - * /`，比较 `> >= < <=`（或 `gt/ge/lt/le`，真为 1、假为 0），`where(cond,a,b)`（别名 `if_else`；`cond` 有效时只要求被选中分支有效），`sign`、`clip(x,lo,hi)`、`positive`、`abs`、`log`、`sqrt`、`pow`、`min`、`max` |
| 时序基础 | `ts.lag`、`ts.return`（`ts.ret`）、`ts.ema`、`ts.std(x,n,ddof)`、`ts.sum`、`ts.product`、`ts.rank`、`ts.zscore`、`ts.argmax`、`ts.argmin`、`ts.corr`、`ts.cov`、`ts.beta` |
| 滚动统计 | `ts.skew`（n≥3）、`ts.kurt`（n≥4）、`ts.slope`、`ts.rsquare`、`ts.decay_linear` |
| 截面 | `cs.rank`、`cs.pct_rank`（`[0,1]`）、`cs.zscore`、`cs.robust_zscore`、`cs.winsorize`、`cs.mad_winsorize`、`cs.quantile`、`cs.mean`、`cs.sum`（后三者输出截面常数） |
| 回归与分组 | `group.residual`、`group.ols`、`group.wls`、`group.demean`、`group.zscore` |
| 加密赛道 | `cs.sector_demean`、`cs.sector_zscore`（别名 `group.sector_*`），按内置 8 类赛道（`L1`、`L2`、`DeFi`、`AI_DePin`、`Meme`、`Gaming`、`Infra`、`Other`）由符号推导，无需外部表；`sector_code()` 输出 0–7 编码 |
| 分位分层 | `group.quantile_demean/zscore/rank/pct_rank(x, metric, n)`：每期按连续指标 `metric`（如 `ts.sma(kline.quote,30)`）在参考池分成 `n`（2–1000）个等频桶，桶内处理 `x` |
| 跨周期与基准 | `mtf.asof("1d", expr[, max_stale_ms])`（别名 `asof_tf`）；`ref.field("BTC/USDT:USDT", "close")`（读基准品种的 K 线字段）；三参数写法 `ref.field("BTC/USDT:USDT", "来源或绑定别名", "字段")` 读其他来源；`field("别名", "字段")` 读绑定的任意原始字段 |
| 技术指标 | `ts.sma/rma/wma/dema/tema/hma/kama/alma/trima/er/kalman1d/hurst`、`ts.rsi/roc/mom/cci/macd*/bbands_*/stoch/willr`、`ts.tr/atr/natr/adx/dmi_*/chop/aroon_*/vortex_*/donchian_*/keltner_*/supertrend*/sar/stc/ichimoku_*`、`ts.highest/lowest/vwma/obv/mfi/cmf/adl/adosc`，订单流 `ts.volume_delta/cvd/rolling_cvd/taker_buy_ratio`，波动率 `ts.parkinson_vol/garman_klass_vol/yang_zhang_vol`；别名 `ts.plus_di`/`ts.minus_di`（= `dmi_plus`/`dmi_minus`）、`ts.chaikin_osc`（= `adosc`）、`ts.donchian_middle`、`ts.keltner_middle` |

声明 `kline` 绑定后可直接写 `open`、`high`、`low`、`close`、`volume`、`buy_volume`，OHLC 类指标可省略字段参数，如 `ts.adx(14)`、`ts.volume_delta()`。绑定别名不能使用 `factor`、`param`、`label`、`ts`、`cs`、`group`、`mtf`、`ref`。窗口必须是整数常量或 `param.name`，范围 1–10000。

`mtf.asof` 的源周期不得细于外层决策周期；内部指标只随已闭合的源 bar 推进，再因果对齐到决策网格，所以 4h 决策可以使用真正的日线均线。`ref.field` 读取指定基准品种字段并广播到全池，基准不必在可交易集合内。表达式支持任意无环的 CS→TS→CS 多阶段嵌套，例如 `cs.zscore(ts.sma(cs.pct_rank(ts.return(kline.close, 30)), 5))`（先排名再时间平滑再标准化，以降低换手），预热长度自动累加。完整示例：[operators.yml](https://github.com/banbox/banstrats/blob/main/examples/crosssection/advanced/operators.yml)、[neutral-sector-quantile.yml](https://github.com/banbox/banstrats/blob/main/examples/crosssection/advanced/neutral-sector-quantile.yml)。

### 基本面、成分与混合日历

基本面和成分无需在 `bindings` 中声明，直接在公式里引用。它们按决策网格时刻（bar 结束时间）做时点对齐：只能看到发布时间不晚于该时刻的报告，修订从其自身发布时间起生效。

| 写法 | 含义 |
| --- | --- |
| `fin_income.net_income` | 最新已发布报告的字段；表名 `fin_income`、`fin_balance`、`fin_cashflow`、`fin_valuation` |
| `fin_income.ttm.revenue` | 指定视图：`report`（默认）、`annual`、`quarter`、`ttm`；估值表为 `daily` |
| `fin_income.period_end` / `.pub_ms` / `.age_ms` | 当前报告的报告期末、发布时间、距网格时刻的毫秒数 |
| `fin.prev(x)`、`fin.yoy(x)`、`fin.growth(x)`、`fin.yoy_growth(x)` | 上一期、去年同期、环比增长率、同比增长率 |
| `fin.asof(x, "120d")` | 陈旧上限，超过后无效；所有 `fin.*` 函数都可带这个末位参数（`ms`/`s`/`m`/`h`/`d`/`w`） |
| `fin.field("fin_income.ttm", "任意键")` | 字段名不是标识符时使用 |
| `member("index:000300.SH")`、`in_index("000300.SH")`、`has_flag("risk_warning")` | 该时刻是否属于该组，1 或 0。组 id 的规范形式是 `<kind>:<id>`（`index:`、`sector:体系:代码`、`flag:`），与成分表和宇宙 `group` 一致：`member` 只接受规范 id；`in_index`、`has_flag` 接受裸代码或本类的规范 id（`in_index("index:000300.SH")` 与 `in_index("000300.SH")` 等价），其他前缀或空代码在编译时报错（如 `member: group "000300.SH" is not a canonical group id such as "index:000300.SH" (in_index and has_flag take the bare code)`）。参数必须是非空字符串字面量，且不能写在 `mtf.asof` 内部（成员关系只在决策网格上取样）。回放启动时，计划读取的组（或行业体系）在成分库里不存在会直接报错，而不是对所有标的悄悄无效 |
| `group.demean/zscore/rank/pct_rank(x, sector("SW2021"))` | 按分类体系在该时刻的行业归属做组内处理 |
| `stale(alias)`、`fresh(x, alias)` | asof 绑定在当前决策区间内没有新 bar 时 `stale` 为 1；`fresh` 把这类沿用值置为无效 |

盈利收益率在指数成分内排名后做行业中性，再与动量合成：

```yaml
expressions:
  schema_version: 1
  timeframe: 1d
  bindings:
    kline: {source: kline, timeframe: 1d}
  lets:
    ey: fin_income.ttm.net_income / fin_valuation.market_cap / in_index("000300.SH")
  outputs:
    value: group.zscore(cs.pct_rank(factor.ey), sector("SW2021"))
    momentum: cs.zscore(ts.return(kline.close, 20))
  combine: {method: fixed, weights: {value: 1, momentum: 1}}
```

除以 `in_index(...)` 让非成分得到无效值而不参与排名。首份报告发布前、缺少基期、未披露或超过陈旧上限的值同样无效，不会被填零。

混合日历的对齐规则：决策网格跟随一个参考日历；其他日历的标的通过 asof 绑定接入，每个网格取结束时间不晚于网格时刻的最新 bar，因此同日较晚收盘的市场只提供上一交易日的收盘。休市或停牌的标的沿用上一个值，该值默认参与截面统计，可用 `stale`/`fresh` 识别或剔除，超过绑定的 `max_age_ms` 后无效。

回放的宇宙也可以取自成分：`universe: {mode: members, group: "index:000300.SH", exclude_groups: ["flag:risk_warning"]}` 让可投资集合逐网格等于该指数的成分；`rolling_liquid_top` 加上 `group` 时只在成分内排名。

这些输入由装配提供：嵌入式 Go 程序设置 `runner.Config.FinLoader = runner.NewOrmFin(q)` 与 `runner.Config.Membership`（取 `refdata.LoadMembershipIndex` 的结果），实盘在新报告入库后调用 `Live.RefreshFundamentals`。配置文件启动的 `factor` 命令在存储可用时自动注入：基本面从存储读取（`runner.NewStorageFin`），成分关系载入一次（`runner.LoadStorageMembership`），数据需要已经同步，见[时点基本面数据](./fundamentals.md)。这些引用只能用于决策周期，不能放进 `mtf.asof`；公式至少要引用一个数据流字段。

研究用的日频面板（`fpanel.PanelStore.FinPanel`、`fpanel.AlignBars`、`fpanel.PanelRank` 等）使用相同的对齐与陈旧规则，按参考日历的自然年分块缓存，新报告只使其发布时间之后的块失效。

### 选股漏斗

`screen` 在每次决策时逐步收窄可投资与可交易集合：条件、排名、前 N。它用与 `expressions` 相同的表达式语言（`kline.close`、`fin_*`、`member("index:000300.SH")`、`in_index(...)`、`has_flag(...)`、`ts.*`、`cs.*`），没有第二种语言。各步作为 `screen_<名称>` 和 `screen_rank` 列编进因子计划，因此读到的就是策略本身读到的时点数据。

```yaml
run_policy:
  - name: Selected
    engine: factor
    factor:
      expressions: {...}
      screen:
        detail: true             # 同时输出每步之后的名单
        steps:                   # 条件：取值有效且 > 0 的品种保留
          - {name: index, expr: 'in_index("000300.SH")'}
          - {name: not_st, expr: '1 - has_flag("risk_warning")'}
          - {name: liquid, expr: 'ts.sma(kline.volume, 20) > 1e6'}
        rank: {expr: 'cs.zscore(ts.return(kline.close, 20))', order: desc}
        top: 20                  # rank 与 top 必须同时出现
```

名称为 `[a-z][a-z0-9_]*`（至多 32 个字符、至多 32 步，`rank` 保留），且不能与 expressions 的输出重名。没有有效取值的品种（未上市、已退市、当时无数据）读到它的每个条件都通不过，并在剔除它的那一步计入 `invalid`。每次决策把 `Investable` 与 `Tradable` 收窄为选出的品种，并在决策事件上加 `screen-funnel` 诊断（`{schema_version, decision_time, steps[]{name kind expr remaining dropped invalid sids?}, selected}`，`sids` 仅 `detail: true` 时输出）；`screen_*` 列也会出现在 panel 与评估输出中。漏斗属于因子策略，不是 `markets.<标签>.universe` 的生成器。

`bot screen --policy 名称 --asof T [--from T] --json` 无需运行即可预览：只读回放，止于不晚于 `T` 的最后一次决策，所以不读 `T` 之后的任何数据；输出每步的 `remaining`、`dropped`、`invalid` 与各步之后的名单（字段见 [CLI JSON 契约](./cli_json.md#因子会话查询)）。同一策略的运行在同一决策选出同一批品种。`ema` 这类递归指标取决于回放起点，要逐位复现请让 `--from` 等于运行起点。不给 `--from` 时，起点取 as-of 减预热段再减 30 天，并向下对齐到该策略决策周期的边界（日频为 UTC 零点，小时频为整点），所以 as-of 可以是任意时刻；自己给的 `--from` 应落在决策周期边界上，否则回放可能没有任何决策（`no_decision`）。

`bot factor-values --policy 名称 --spec formula.yml --sid 12 --sid 15 --from T --to T --json` 预览表达式文档在指定品种、有界窗口内的取值，经与运行相同的会话计算；品种数、天数、行数的上限与 `bounds_exceeded` 错误见同一节。

### 基本面字段

标准字段（`fin_<报表>.<字段>`）由适配器统一到下表的单位与符号；来源发布的其他数值保存在 `extra` 中，按来源自己的单位，不在表内。`bot tool expr-catalog --json` 输出同一份清单，另含表达式函数的调用形状与各表族的 K 线字段（类型与重采样聚合规则）。

| 报表 | 字段 | 单位 | 符号 | 含义 |
| --- | --- | --- | --- | --- |
| income | `revenue` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | total operating revenue |
| income | `cost_of_revenue` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | cost of goods and services sold (a positive amount) |
| income | `gross_profit` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | revenue minus cost of revenue |
| income | `operating_expense` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | total operating expenses excluding cost of revenue (a positive amount) |
| income | `rd_expense` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | research and development expense (a positive amount) |
| income | `sga_expense` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | selling, general and administrative expense (a positive amount) |
| income | `operating_income` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | operating profit; a loss is negative |
| income | `interest_expense` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | interest expense (a positive amount) |
| income | `pretax_income` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | profit before income tax; a loss is negative |
| income | `income_tax` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | income tax expense (a positive amount) |
| income | `net_income_total` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | net profit including minority interests; a loss is negative |
| income | `net_income` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | net profit attributable to the parent's (common) shareholders; a loss is negative |
| income | `ebit` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | earnings before interest and tax |
| income | `ebitda` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | earnings before interest, tax, depreciation and amortization |
| income | `eps_basic` | 每股币种单位 | 可正可负（亏损为负） | basic earnings per share |
| income | `eps_diluted` | 每股币种单位 | 可正可负（亏损为负） | diluted earnings per share |
| balance | `total_assets` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | total assets |
| balance | `current_assets` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | current assets |
| balance | `cash` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | cash and cash equivalents |
| balance | `receivables` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | accounts (trade) receivable |
| balance | `inventory` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | inventory |
| balance | `fixed_assets` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | property, plant and equipment, net |
| balance | `goodwill` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | goodwill |
| balance | `intangibles` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | intangible assets excluding goodwill |
| balance | `total_liabilities` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | total liabilities |
| balance | `current_liabilities` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | current liabilities |
| balance | `payables` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | accounts (trade) payable |
| balance | `short_debt` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | short-term borrowings |
| balance | `long_debt` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | long-term borrowings |
| balance | `total_equity_total` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | total equity including minority interests |
| balance | `total_equity` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | equity attributable to the parent's shareholders |
| balance | `minority_interest` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | minority interest |
| balance | `retained_earnings` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | retained earnings; accumulated losses are negative |
| cashflow | `cash_from_operations` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | net cash from operating activities; inflows positive, outflows negative |
| cashflow | `cash_from_investing` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | net cash from investing activities; inflows positive, outflows negative |
| cashflow | `cash_from_financing` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | net cash from financing activities; inflows positive, outflows negative |
| cashflow | `capex` | 货币单位（行的币种，非千元/万元） | 流出，通常为负 | purchase of fixed and intangible assets, an outflow (normally negative) |
| cashflow | `dividends_paid` | 货币单位（行的币种，非千元/万元） | 流出，通常为负 | dividends paid, an outflow (normally negative) |
| cashflow | `depreciation_amortization` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | depreciation and amortization |
| cashflow | `free_cash_flow` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | cash from operations plus capex |
| cashflow | `net_change_in_cash` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | net change in cash and cash equivalents |
| valuation | `market_cap` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | total market value |
| valuation | `float_market_cap` | 货币单位（行的币种，非千元/万元） | 通常为正（成本、费用记正数） | market value of the free-float (tradable) shares |
| valuation | `shares_total` | 股 | 通常为正（成本、费用记正数） | total shares outstanding |
| valuation | `shares_float` | 股 | 通常为正（成本、费用记正数） | tradable (float) shares |
| valuation | `pe` | 倍数 | 可正可负（亏损为负） | price over earnings of the last fiscal year |
| valuation | `pe_ttm` | 倍数 | 可正可负（亏损为负） | price over trailing twelve months earnings |
| valuation | `pe_forward` | 倍数 | 可正可负（亏损为负） | price over forward earnings |
| valuation | `pb` | 倍数 | 可正可负（亏损为负） | price over book value |
| valuation | `ps` | 倍数 | 通常为正（成本、费用记正数） | price over sales of the last fiscal year |
| valuation | `ps_ttm` | 倍数 | 通常为正（成本、费用记正数） | price over trailing twelve months sales |
| valuation | `dividend_yield` | 小数（0.05 = 5%） | 通常为正（成本、费用记正数） | decimal (0.05 = 5%), trailing twelve months unless the adapter says otherwise |
| valuation | `turnover_rate` | 小数（0.05 = 5%） | 通常为正（成本、费用记正数） | traded shares over total shares of the day, decimal |
| valuation | `enterprise_value` | 货币单位（行的币种，非千元/万元） | 可正可负（亏损为负） | enterprise value |
| valuation | `ev_ebitda` | 倍数 | 可正可负（亏损为负） | enterprise value over EBITDA |
| valuation | `roe` | 小数（0.05 = 5%） | 可正可负（亏损为负） | return on equity, decimal |
| valuation | `roa` | 小数（0.05 = 5%） | 可正可负（亏损为负） | return on assets, decimal |

## 使用常见技术指标

可将以下内容替换或加入 `expressions.outputs`，时序结果还可传给截面排名或组合：

```yaml
outputs:
  rsi_rank: 'cs.rank(ts.rsi(kline.close,14))'
  atr: 'ts.atr(kline.high,kline.low,kline.close,14)'
  cci: 'ts.cci((kline.high+kline.low+kline.close)/3,20)'
  macd_hist: 'ts.macd_hist(kline.close,12,26,9)'
  band_width: 'ts.bbands_upper(kline.close,20,2,2)-ts.bbands_lower(kline.close,20,2,2)'
```

技术指标、订单流和波动率估计函数（见上文算子速查）全部支持 Batch 与 Session。完整列表、参数、公式及预热长度见[常见技术指标](https://github.com/banbox/banbot/blob/main/doc/factor_indicators.md)和API。周期按完整有效元组计数，缺字段或 NULL 保留原始无效原因并暂停本指标状态。`ts.roc` 使用百分比单位，`ts.return` 使用比例；历史分块保持同一个 Session，混合源周期使用显式 asof binding。

## 稳健表达式与研究扩展

可在 outputs 中使用以下稳健截面处理和多暴露中性化：

```text
cs.mad_winsorize(kline.close, 3)
cs.robust_zscore(kline.close)
group.ols(factor.signal, style.size, style.beta)
group.wls(factor.signal, style.weight, style.size, style.beta)
group.demean(factor.signal, "style", "industry")
group.zscore(factor.signal, "style", "industry")
```

`factor.signal` 是已声明输出/中间因子，style 必须在 bindings 中声明；较慢暴露源使用 asof 与 max_age_ms。行业可来自原始字符串字段，保留 NULL。拟合只用当轮冻结 Reference 池，Evaluation 池不参与拟合。MAD 尺度为 1.4826 × 中位绝对偏差；尺度为零时稳健 zscore 返回零，winsorize 返回中位数，NULL 仍保留。OLS/WLS 含截距，WLS 权重须为正；共线暴露按声明顺序丢弃，样本不足返回 Warmup。

历史合成可通过 ComboSpec.Label 指定标签，MinSamples/MinPairs 分别限制历史截面数/有效资产对数。Direction 默认 signed；Fallback 默认 equal，也可 fixed/error；EWMA Decay 零值取 0.2。MinConfidence 未调整重叠收益，不能据此宣称独立显著性。

高级研究通过原生 Go API 使用，无需普通用户配置 ML 依赖。ScanPortfolioTrials 在 weights 模式隔离各试验账本并限制扫描数；SelectParameters/ResolveParameters 提供组/全局收缩与 PIT 参数产物。模型接口支持 ridge/OLS、滚动训练、purge/embargo、hash/PIT 发布恢复，风险接口支持对角/收缩协方差与投影优化。注册模型/风险 builder 后可在 portfolio.builder 选择版本名；无可见模型时跳过新目标，不可行风险结果不能当普通目标。

FactorRegistry、JSONL TrialLedger、样本外比较、随机基线和有界 LRU 帮助保留实验证据。生命周期、资本、capacity/funding 与归因报告消费调用者提供的可核验事件，当前 CLI 不自动生成完整逐批成交归因。没有自动线上训练平台或全局最优保证。完整合同见研究 API，仓库详细示例位于 `doc/factor_research_extensions.md`。

## 历史回测与研究

以 `--password` 启动开发端，打开「因子研究」可读取 YAML 草稿、编辑定义与组合参数、校验表达式并下载回写后的 YAML。提交任务还需启用 `--factor-research`。将归档放在 `BanDataDir/factor-archives`，在 YAML 中填写相对于该目录的路径。归档没有资金费数据时，声明 `execution: {funding_policy: explicit-zero}`。 完成后的结果页以「分析」标签展示与 `tool factor-analysis` 相同的单因子分析；延迟衰减与分组只在 YAML 的 `research` 下配置了 `lags`、`group` 时出现。

结果链接可在同一开发端重开，查看标签定义、IC、Rank IC、五分位收益、组合目标与面板。连接存储的研究和自定义 Go 构造器使用 CLI。浏览器工作台使用隔离的默认研究账户。

```sh
./bot backtest --config base.yml --config factors.yml
./bot research --config base.yml --config factors.yml
./bot backtest --mode weights --config base.yml --config factors.yml
./bot backtest --mode events --config base.yml --config factors.yml
```

| 模式 | 适用范围 |
| --- | --- |
| research | 因子截面、成熟标签及诊断，无默认执行账户/持仓证据；CLI 配置省略 policy |
| weights | 数量保持、变化名义额成本及近似权重账本 |
| events | 共享账户、整数数量/价格约束、保证金/风险校验和 paper 成交 |

价格源与因子源独立；events 需要 tick/event 或显式 1m 可观察执行价格、每个 SID 的标准化 instrument 单位和账户风险限制。粗周期已完成 K 线不能还原区间内成交。执行价格严格晚于决策完成加 LatencyMS，且早于 exclusive expiry。`explicit-zero` 是明确忽略 funding 的假设；`required-stream` 必须提供所需标的的结算流，已知零费率也使用显式记录。

用归档时，设置 `archive`，并使 Universe、SIDMap、schemas、source versions 和价格流匹配实际文件。归档制作命令：

```sh
./bot data archive --input records.jsonl --out chunk.gob --max-records 100000
```

输入为 `fstore.VersionRecord` JSON lines；整数宽度需要 `--schema fields.yml` 显式声明。所有原始修订保留；快照按 event time、available/published time 和本地接收门槛选取当轮可见版本。归档 `DecisionDelayMS` 调整可见性截止，不改变逻辑决策网格；实盘使用实际接收时间。

普通配置默认一个决策周期的 executable-return 标签。`research.labels` 可声明多个期限，各期限独立捕获执行价、成熟和记录未完成标签，共享冻结 Frame 与有界队列。每项的键：`name`、`kind`（`executable-return` 或 `close-to-close`）、`horizon`（毫秒）、`periods_per_year` 必填且为正，`overlapping` 可选。例如在策略中加入：

```yaml
research:
  labels:
    - {name: 2h, kind: executable-return, horizon: 7200000, periods_per_year: 4383}
    - {name: 16h, kind: executable-return, horizon: 57600000, periods_per_year: 547.875}
```

标签成熟后才进入 IC/诊断，未来收益不能进入当期推理。历史组合省略 Label 时，多标签选最短期限（同期限按名称排序）并纳入 manifest；单标签隐式身份保持兼容。`Result.Unresolved` 记录超出数据终点的标签。固定/等权纯交易可设置 `research: {labels: []}`，research 和全部 history 方法不能关闭标签。

## 时序与截面混合

同一 `run_policy` 可放入时序和因子策略。混合历史回放要求 `execution.mode: events`，且 `markets` 只能配置一个市场：共享的执行组合只驱动一个下单场所的纸面交易所，多于一个市场时报错 `mixed factor backtest works on one market, this runtime has N (...)`，并提示只配置要回放的市场（跨场所的混合回放目前没有排期；需要多市场时，分别回放纯时序与纯因子配置）。配置中每个策略设置稳定 id、account，同账户多个策略显式声明 capital_weight，并让每个因子策略都具备所需价格/资金费率/风险证据：

```yaml
execution: {mode: events, funding_policy: explicit-zero}
run_policy:
  - name: YourRegisteredTS
    engine: time_series
    id: ts_alpha
    account: default
    capital_weight: 0.5
    run_timeframes: [1h]
  - name: momentum-vol
    engine: factor
    id: cs_alpha
    account: default
    capital_weight: 0.5
    run_timeframes: [1h]
    params: {window: 24, k: 3}
```

`YourRegisteredTS` 必须替换为项目中实际注册的时序策略。账户服务保留各策略归属和发送分配，净额执行不意味着合并策略状态。不同账户隔离；Stop/Join 只释放自己的借用，不能关闭其他策略仍使用的账户或计算 Session。

## 实盘接入

默认 `trade`（`env: prod`、`test` 或 `dry_run`）通过本机 Hub 执行；`execution.live_provider` 省略、`banexg` 或 `hub` 都选择 Hub。先启动 `./bot hub --datadir /ban/data --config hub.yml`，再运行 `./bot trade --datadir /ban/data --config live.yml`。Hub 不可用会报错，不会回退本地发送。共享账户配置、持久化和重启步骤见[共享账户与 Hub](./execution.md)。

provider 选择顺序为 `--live-provider`、`accounts.<账户名>.live_provider`、`execution.live_provider`、默认 Hub。自定义进程内 provider 仅供显式生产嵌入：先用 `entry.RegisterFactorLiveBinding("verified-session", factory)` 注册，工厂提供会话 transport、标准元数据、publication/revision、funding 与账户证据。`verified-session` 只是示例名。同一机器人不能混用 Hub 和进程内 provider；`env: dry_run` 禁止进程内真实执行适配器。

移除历史 `archive` 输入，为每个 SID 配置与市场一致的 instrument 单位、风险限额和资金费政策。当前默认路径限线性永续；`prod` 与 `test` 的资金费要求 `required-stream` 及权威现金/结算证据，实时模拟显式使用 `explicit-zero`。预算来自已对账账户，`InitialNAV` 不向真实账户充值。已有现金和仓位须明确归属；不能靠改 `env` 或 provider 名获得真实交易能力。**当前文档不代表真实交易所端到端生产验收已完成。**

启动编译数据需求，预热历史并安装当前订阅，对账后才接纳策略执行。轮次使用闭合且当时可见的记录；外部数据源驱动 `Observe` 与 `Flush`/`FlushAt`，计算器没有独立行情定时器。候选代失败保留原代，停止时先 Stop 再 Join。全部 history 合成方法当前被 live 拒绝，使用 equal 或 fixed；source-event 决策、期权到期和终止结算回放能力不能直接用于 live。

`required-stream` 的实盘记录包含精确十进制字符串 `mark`、`rate`、`account_amount` 和稳定 `settlement_id`。重复结算幂等，跨持仓变更的迟到结算需要历史对账。`trade --dry-run` 仍是历史 paper 回放，与上述实时模拟不同。

## 读取结果与排障

因子引擎把 JSON lines 同时写到 stdout 和运行目录的 `events.jsonl`：panel 行（无 `Kind`，逐品种逐列；`research.panel: none` 时没有）、`decision`、`allocation-decision`、`target-accepted`、`allocation-accepted`、`nav`、每个已成熟标签期限的 `evaluation`，以及结尾的 `run-completed`（含 `Result`）。

因子运行目录由 `backtest --out` 或 `research --out` 指定（`backtest` 缺省 `<datadir>/backtest/factor`，已存在则加 `_1`、`_2` 后缀；`research` 不带 `--out` 时只输出 stdout，不写目录；`research init/status/advance` 等工作流子命令使用自己的 `RUN_DIR` 工作区，没有 `--out`）。两个命令写同一种布局，包含：

| 文件 | 内容 |
| --- | --- |
| `config.yml` | 生效配置 |
| `resolved.json` | 最终默认值及其来源 |
| `events.jsonl` | 上述事件流 |
| `strategy-N.json` | 第 N 个因子策略的运行产物 `{version, status, errors, result}` |
| `run-manifest.json` | 目录索引 `{schema_version, kind: "factor_run", command, status, strategies, artifacts[{role, path}]}`；最后写入，只列出实际存在的产物。`role` 取 `config`、`resolved_config`、`events`、`result`、`strategy`（每个策略一项）、`account`（events 模式的账户目录）；新增字段或 role 不升 `schema_version`，重命名、删除或改义才升。读取方遇到不认识的版本拒绝读取 |
| `run.json` | 汇总 `{Version, Status, Errors, Results[]}`，另有 `skipped_pairs`、`all_pairs_unavailable`（仅在出现时存在）；有 `Unresolved` 标签时 `Status` 为 `incomplete` |
| `account-<account>/` | 仅 events 模式：`manifest.json` 与版本化 event/posting Gob 块（`chunk-NNNNNN.gob`） |

成功必须在输出 sync/close 与资源 cleanup 之后判定，失败保留主错误和清理错误。

### 单因子分析

`bot tool factor-analysis RUN_DIR --json` 直接接受上述运行目录（`research --out` 或因子 `backtest --out`），按 `run-manifest.json` 找到 `events` 产物；没有清单的旧目录按 `events.jsonl`、`run/events.jsonl` 查找。它读取运行目录 `events.jsonl` 里的 `evaluation` 事件，输出每个因子列、每个标签期限的 IC、Rank IC、分位收益（默认五分位）、多空序列和最高分位换手，以及 IC 的 HAC 显著性、分层净值回测、延迟衰减、分组贡献、因子冗余与因子收益，和组合层的毛/净收益、单边换手与因子相关矩阵。配置多个标签期限时各期限独立成熟：每个因子列的 `labels[]` 按 `horizon_ms` 排列，逐项 `mean_ic` 即 IC 衰减曲线；未成熟的决策只对该期限排除并计入 `unmatured_sections`；`portfolio[]` 给出各期限上目标权重的毛/净收益，`correlations` 给出因子列两两相关。不连数据库、不重算因子。字段见 [CLI JSON 契约](./cli_json.md#bot-tool-factor-analysis-json)。

### 单因子分析的研究设置

这些设置写在因子策略条目的 `research` 下，与 `labels`、`panel` 并列，**只改变评估报告**：不改变策略、策略哈希和运行身份，实盘忽略它们。

```yaml
run_policy:
  - name: Momentum
    engine: factor
    # ... expressions / portfolio 略
    research:
      quantiles: 10                          # 分位数，2–50，默认 5
      lags: [1, 2, 4, 8]                     # 要扫描的执行延迟，单位是决策次数
      group: {source: sector, field: industry}   # 保存分组（行业、板块）的 DataSeries 字段
```

- `quantiles`：因子值分层的桶数。把截面按因子值升序排列，第 `i` 个按 `i × quantiles / 个数` 取整落入桶，所以并列值按标的顺序稳定拆开；有效因子值少于桶数时部分桶为空（对应分位收益为 `null`）。分层净值、最高分位换手、`quantile_means` 都用这个数。
- `lags`：正整数列表（加载时排序去重，至多 32 个，每个不超过 1000），每个延迟度量“更早那么多个决策时冻结的因子值”对**当前**标签的预测力，用来回答信号晚执行还剩多少。每个延迟要多保留一帧因子值；不配置不保留任何帧。
- `group`：`source` 与 `field` 都必填，指向保存每个标的所属分组的 DataSeries 字段，绑定方式与 `group.demean(x, "source", "field")` 相同，按每个决策时刻 as-of 读取，并为全部标的订阅。字符串、整数等标量按可读形式作为组名；NULL、空串或该时刻没有数据的标的归入“未标注”组（`unlabeled: true`）。分组只用于报告，缺失不影响任何决策。

### 怎样读单因子分析结果

字段定义见 [CLI JSON 契约](./cli_json.md#扩展字段)。先看 `issues`，再看 `matured_sections`：成熟截面太少时下面的数字都没有意义。

可以作为结论依据的：

- **`ic_stats.p_value` 与 `adjusted_p`**（Rank IC 同）。相邻决策的标签窗口重叠时 IC 序列自相关，朴素的“均值 / 标准差”会高估显著性，所以用 Newey-West（HAC）标准误，带宽取标签窗口的两倍，即 `2 × (lag + 1)`，其中 `lag = ceil(标签期限 / 决策间隔) - 1`。序列不足 10 个互不重叠的标签窗口（`samples / (lag + 1) < 10`）时标准误估计偏小，会报出并不存在的显著性，因此此时 `p_value` 为 `null`：要么拉长回测，要么缩短标签期限。`effective_samples` 是这条序列相当于多少个独立决策。
- **`adjusted_p`** 对同一策略、**本次运行**的所有因子列和标签做了 Benjamini-Hochberg 校正。它不知道你换过多少组参数、跑过多少个策略，所以挑了多个版本再看最好的那个，仍须自己折扣。
- **`layers` 的 `net_nav` 与 `long_short`**：只在互不重叠的决策上调仓，成本已扣，缺失标签收益的成员按持平处理。`long_short` 是最高层多头、最低层空头各 0.5 名义，收益是各截面 `long_short` 的一半，不要与 `mean_long_short` 直接比较数值。成本看 `total_cost`，它按双边换手计费；`mean_turnover` 是单边换手（双边的一半），两者不是同一个量。
- **`groups[].mean_contribution`**：各组之和精确等于平均 IC，用来判断因子的预测力来自哪些组、是否只靠一个行业；`mean_factor_rank` 远离 0.5 说明因子在系统性偏向某些组。
- **`decay`**：`retention` 与 `half_life` 度量的是**执行延迟**（决策次数），不是持有期；更长标签期限的 IC 是另一个更长的累计收益，不代表同一信号衰减，所以不拿它拟合。`half_life.reason` 非空时没有半衰期，不要当 0 或无穷。

不能单独作为结论的：

- `ic_ir`、`rank_ic_ir`、`mean_ic` 本身：描述性数字，重叠标签下不是独立样本的统计。
- `redundancy`：只是报告，不删除任何列；代表列是在同一评估样本内按 `|rank_ic_ir|` 选的，要样本外确认。簇内相关为负的列是同一信息的反方向（`inverted`）。需要把一个因子对另一些因子正交化，用表达式里的 `group.ols(f, x1, x2)`（残差即对 `x1`、`x2` 正交），不是靠这份报告。
- `factor_returns`：每一个标准差暴露的收益，是样本内描述，不是因果也不是预测；`t_stat`、`p_value` 没有做多重检验校正。
- `portfolio` 的毛/净收益：`close-to-close` 标签是统计收益，不是可执行收益。
- 所有数字都在同一段样本内算出，没有样本外含义；调参、选因子之后须另用样本外检验。

### 多空归因与大池输出

统计套利的逐对结果、对账字段与 `Result.Pairs` 见[统计套利与期现](./statarb.md#结果解读)。

`Result.Attribution` 仅在 weights 账本提供多/空腿价格盈亏、平均敞口、费用、滑点、资金费、PIT 成本与至多 20 个 `TopSymbols`。它不在 events/live 输出，也不是独立逐批成交报告。weights 的近似 `funding_apr` 以账户净多头名义额计费，净空头不收取也不获得资金费；资金费只记账户 `Funding`，不摊入 `TopSymbols[].Net`。

大池研究可在因子策略下设置 `research: {panel: none}`，省去逐品种逐列 panel 行；决策事件、summary 和账本数值保持不变。

大型模拟可用 `execution.history: cold/history.sqlite` 归档已结算记录；必须新路径，不是恢复快照，真实 trade 和 durable store 不接受。小回测默认 MemoryStore；page_bytes 限制解码逻辑载荷，不是进程 RSS 上限。

遇到启动失败先检查引擎选择、单周期、定义注册、Universe/SID/schema、价格周期、funding 政策和账户单位。预检本身不创建交易所、存储、账户或输出目录。`bot tool bt-factor` 仍是 orders.gob 的旧滚动筛选工具，不是新 factor runner。

继续阅读：[配置](./configuration.md)、[回测](./backtest.md)、[实盘](./live_trading.md)、[自定义数据](./custom_data.md)。

## 完整的普通存储回测配置

下面是一份配置结构完整的 weights 回测示例，可保存为 factors.yml。数据库 URL、市场和交易对是待替换的本地示例；执行前需要实际可读数据库、已导入行情和对应 metadata。无资源预检只能证明配置与静态装配合法，不能证明数据库内容或行情供应能力。存储回放的品种集合按优先级确定：根 `pairs`；没有时用 `markets.<label>.universe`；再没有时用根 `pairlists`；都没有则报 `market X has no pairs or universe: ...`（写法见[品种池](./universe.md#品种从哪里来)）。因子策略自己的 `run_policy[].pairs`（在该策略的 `markets` 内解析，名字须已在品种目录中，建议同时写在根 `pairs`）取代这个集合，成为该策略的 Universe。

纯 weights 回放（没有时序策略）里，没有配置 `pairlists` 且未开启 `pairmgr.force_filters` 时，显式 `pairs` 原样使用：不需要 `bt_strict` 与 `bt_no_kline_download`，不按成交额排名，也没有最小下单额检查；库内窗口内没有 K 线的品种被跳过，写入 `run.json` 的 `skipped_pairs`，其余品种照常运行。配置了 `pairlists` 时仍做最小下单额检查，`pairmgr.force_filters` 还会把 `pairlists` 的过滤器作用于显式品种。

```yaml
time_start: '20240101'
time_end: '20240201'
markets:
  crypto: {venue: binance, type: linear, kind: perp, quote: USDT}
pairs: ['BTC/USDT:USDT', 'ETH/USDT:USDT', 'SOL/USDT:USDT']
wallet_amounts: {USDT: 10000}
database:
  db_type: questdb
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
  auto_create: false
data:
  pit_policy: static-approximation
  page_rows: 1000
  max_records: 100000
execution:
  mode: weights
  funding_policy: explicit-zero
run_policy:
  - name: momentum-vol
    id: momentum
    engine: factor
    run_timeframes: [1h]
    params: {window: 24, k: 1}
```

```sh
./bot backtest --config factors.yml
```

用表达式时将 run_policy 替换为前面的多列示例，保持其余根配置。events 与实盘需要额外账户风险、单位和 verified capability；不能直接把 mode 改成 events/live 即认为就绪。
