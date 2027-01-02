---
title: "报告：交易日与基础货币"
---

回测报告和实盘统计面向多市场账户：金额统一折算为账户的 `base_currency`，“一天”按品种自己的交易日历划分，年化因子取自实际交易的市场。本页说明这些数字怎么算、报告里有哪些字段，以及缺少汇率时报告如何提示。

记账规则（下单金额换算、现金与保证金、手续费）见[回测指南](./backtest.md#记账模型)，市场与货币的配置见[多市场配置](./multi_market.md)，交易日历见[交易日历与时段](./calendar_sessions.md)。

## 相关配置

报告本身没有专用配置键，它使用账户的基础货币、固定汇率和各品种所属市场的日历：

```yaml
markets:
  crypto:
    venue: binance
    type: spot
    quote: USDT
  us_stock:
    data: eodhd
    asset: [stock, etf]
  cn_stock:
    data: tushare
    asset: stock
venues:
  eodhd: {api_key: your-eodhd-token}
  tushare: {api_key: your-tushare-token}
base_currency: USD
fx_rates: {USD/CNY: 7.2, USDT/USD: 1}
wallet_amounts: {USD: 100000}
stake_amount: 2000
run_timeframes: [1d]
run_policy:
  - name: Demo
pairs: [BTC/USDT, AAPL.US, 600519.SH]
```

- `base_currency`：报告中所有金额合计的货币。省略时，只有各市场 `quote` 的首个值恰为同一种货币才能自动推导。
- `fx_rates`：固定汇率，`"FROM/TO": 值` 表示 1 FROM 折合多少 TO；反方向自动取倒数。

## 基础货币折算

每笔订单有自己的结算货币，记录在订单 `Info` 的 `Ledger.currency` 中（例如 A 股订单是 CNY，USDT 本位合约是 USDT）。汇总时逐单折算为基础货币：

- 汇率时刻：订单的出场时间；尚未出场的订单取入场时间（实盘统计中未平仓订单取当前时间）。
- 汇率来源按顺序查找：`fx_rates` 中的固定汇率（正向或反向）→ 本地已存的汇率序列在该时刻的值 → 账户钱包当前使用的汇率。
- 结算货币就是基础货币、或订单没有记录结算货币时，不做折算。

折算后的字段包括：`totProfit`、`totFee`、`totCost`，各分组的 `profitSum`、`costSum`，以及用于分组夏普、索提诺和 Ulcer 的订单权益曲线。`orders.csv` 的逐单价格、金额、手续费与利润保持订单结算货币的原值，不折算；百分比类字段（`profitRate`、`profitPctSum`）与货币无关。

### 缺少汇率时 {#fx_unavailable}

查不到汇率的货币既不按 0 计，也不按 1 计，更不会被静默跳过：

- 该货币的订单被排除出金额合计，`detail.json` 的 `fxUnavailable` 列出这些货币；分组行（所有分组的元素）有各自的 `fxUnavailable`。这些字段始终存在，没有缺汇率时是空数组 `[]`，不是 `null` 也不省略。
- 文本报告的指标表多一行 `FX Unavailable (excluded)`。
- 实盘接口 `statistics`、`today_num` 返回 `fxUnavailable`（无缺失时为 `[]`）。

`fxUnavailable` 非空表示报告不完整：合计金额只覆盖能折算的订单。处理方法是为该货币对补一条 `fx_rates`，或用 `series ref-sync --fx USD/CNY` 这样的命令把该货币对的汇率序列存入本地。运行期间缺汇率还会让相应订单以 `fx_unavailable` 被拒，见[拒单统计](#rejects)。

## 交易日 {#trading_day}

“一天”是品种所属日历的交易日，而不是 UTC 日：

- 收盘时刻属于当日；落在两个交易日之间的时刻（周末、节假日、收盘后）归入下一个交易日。
- 实盘的“今日”取最近一个交易日：休市期间“今日”仍是上一个交易日，在品种自己的收盘时刻换日，而不是 UTC 零点。
- 全天候市场（加密货币）的交易日就是 UTC 日。

受交易日影响的输出：

| 输出 | 行为 |
| --- | --- |
| `dateGrps`（按日期分组） | 分组粒度由订单数量和时间跨度自动选择（年、季、月、周、日、6 小时、1 小时）。订单按出场时间归组（利润实现的那一期）；粒度为日时，标题是订单出场时刻在其品种日历上的交易日 `YYYY-MM-DD`。`bt_legacy_date_groups`（`bt_compat: v0.9` 已包含）改回 v0.9.x 的入场时间 |
| 分组的订单权益曲线 | 订单含非全天候品种时，按日的曲线建立在各品种交易日的并集上；某品种休市而其他品种开市的日期沿用它上一个收盘价，当日收益为 0 |
| 实盘 `today_num` | `dayDoneNum`、`dayDonePft` 统计在品种当前交易日出场的订单 |
| 实盘 `statistics` | 日盈亏序列按订单出场时刻所在的交易日累计已实现利润（与 `today_num` 同口径），用于 `expectancy`、`expectancyRatio`、`maxDrawdownPct`、`maxDrawdownVal` |

日口径只有一条：**已实现盈亏归属出场日**（`today_num`、`statistics` 的日盈亏序列，以及 `dateGrps` 的分组）。只有打开 `bt_legacy_date_groups` 或 `bt_compat: v0.9` 时 `dateGrps` 才按 v0.9.x 的入场时间归组。

混合市场的日序列以所有涉及品种的交易日并集为观测日：只要有一个市场开市，这一天就是一个观测日；含全天候品种时每个 UTC 日都是观测日。

## 年化与风险指标的采样单位 {#sampling}

| 指标 | 采样与年化 |
| --- | --- |
| `annualDays` | 年化因子，即每年的日观测数。取所交易品种日历的并集：以回测结束日为终点的 365 个日期中，至少一个日历开市的日期数，按 365 天折算。全天候市场或含全天候品种的组合恒为 365；单一市场等于它每年的交易日数（美股约 252，A 股约 243）；窗口内没有任何日历覆盖时为 365 |
| `annualDaysSource` | `annualDays` 的来源，按下列顺序判定，取第一个成立的：`no_bars`（回放没有任何 bar，365）、`no_orders`（没有订单，365）、`calendar_unresolved`（有成交品种的日历 ID 为空或未装载，按全天候计，因子可能退回 365，同时每个日历 ID 警告一次）、`calendar_uncovered`（已存日历没有覆盖回测结束前一年的任何日期，365）、`calendar`（涉及品种的日历均已解析并覆盖） |
| `sharpeRatio`、`sortinoRatio` | 由权益曲线 `plots.real` 计算，目标周期为日，每年周期数为 `annualDays`（取整）。曲线样本远少于应有的日观测数时，改用样本实际间隔作为周期 |
| `dailyReturns` | 观测日收益序列，每行 `[UTC 日末毫秒, 收益]`，由 `dailyEquity` 取相邻观测日收盘的简单收益；观测日与 `annualDays` 相同（非全天候组合只含并集交易日，周末与节假日不产生 0 收益行），首个收盘（初始权益）只作基准。恒输出，无数据时为 `[]`。用它在站点侧合成多份报告的组合夏普/索提诺时，年化因子用组合自己日历的 `annualDays`，不要用 365：`metrics.MeasuresByReturns(returns, annualDays)`（`opt/metrics`）按此年化，同时给出同一口径的年化收益 |
| `annualReturnPct` | 年化收益率（百分数），与夏普/索提诺同一口径：观测日上的几何（复利）收益按每年 `annualDays` 个观测日折算，`((1+r₁)·…·(1+rₙ))^(annualDays/n) − 1`，其中 `r` 为 `dailyReturns` 的各行、`n` 为 `annualReturnDays`。242 日市场按每年 242 期复利，全天候市场按 365 期；不按自然日折算。没有可靠数值时为 `null`，原因见 `annualReturnReason`。恒输出 |
| `annualReturnDays` | `annualReturnPct` 所用的观测日数 `n`（即 `dailyReturns` 的行数）。恒输出 |
| `annualReturnMethod` | 定义的名称，当前恒为 `cagr_observation_days`。恒输出 |
| `annualReturnReason` | `annualReturnPct` 为 `null` 的原因，有数值时为 `""`：`no_observations`（没有观测日收益）、`too_short`（观测日少于 30 个，外推倍数过大）、`total_loss`（某个观测日权益归零或为负，亏损 ≥ 100%，含爆仓）、`no_annual_days`（`annualDays` 不是正数）、`overflow`（复利结果不是有限数）。恒输出 |
| 分组的 `sharpe`、`sortino` | 由该分组订单的日权益曲线计算，年化因子取该分组订单涉及的日历 |
| `steadyScore` | 稳健分（Steady），默认的回测质量分：净值上升得越平稳越高，不含收益大小。`Steady = R² × C/(1+C) × (1−MDD)²`：把 bar 级盯市权益等间隔采样为 100 段并取对数，`R` 是它与时间的相关系数（不为正时得 0 分），`C` 是把采样曲线等分 12 段后各段对数收益的均值除以标准差（段内的震荡不计），`MDD` 是 `maxDrawDownIntrabarPct`（全分辨率的最大回撤，回撤 20% 打 0.64 折，50% 打 0.25 折）。盈利的回测取值 0–1；期末不高于期初时为总对数收益（负数）。没有 bar 观测时改用 `plots.real` 与 `maxDrawDownPct`；曲线不足 13 个点时为 `null`。旧报告没有该键。排序前建议另设最低收益和最少交易数的门槛 |
| `ulcerIndex`、`ulcerPerformanceIndex` | 来源 `ulcerSource: daily_equity`。`dailyEquity` 每个 UTC 日记录一行 `[UTC 日末毫秒, 权益]`，不抽样。组合含非全天候品种时，只有 UTC 日期属于交易日并集的行参与计算（初始权益总是第一个观测），周末和节假日的重复收盘不会稀释指数。UPI 的年数按日历时间（365.2425 天/年）计算，不随市场变化 |
| `upiIntrabar`、`ulcerIntrabar`、`maxDrawDownIntrabarPct`、`equitySamplingTF`、`upiFloorApplied`；别名 `upiDaily`、`maxDrawDownDailyPct` | bar 级盯市口径：在回测各 bar 级周期（主周期、`refine_tf`、决策/Info 订阅）中最小者每根 bar 收盘后，用已观测价格对权益盯市（含未平仓浮盈亏），流式累计 Ulcer 与最大回撤，`equitySamplingTF` 为该周期。`upiIntrabar` 的分母取 `max(ulcerIntrabar, 0.5)`（百分点），用了下限时 `upiFloorApplied=true`，不返回 null。`upiDaily`、`maxDrawDownDailyPct` 分别等于 `ulcerPerformanceIndex`、`maxDrawDownPct`（旧口径，语义不变，`bt_compat` 与默认都不变；日权益在在市率很低时 Ulcer≈0，UPI 会虚高或为 null，bar 级字段用于对照）。 |
| `intrabarPolicy`、`intrabarAdverseTF` | 实际生效的 bar 内歧义裁决（`adverse` 或 `legacy`；`bt_compat` 为 `legacy`）及 adverse 裁决的分辨率：`bt_intrabar_adverse_tf` 的周期（默认 `5m`），或 `bar`（整根 bar）；`legacy` 时不输出。 |
| 分组的 `ulcerIndex`、`ulcerPerformanceIndex` | 来源 `ulcerSource: daily_order_equity`，由该分组订单的日权益曲线计算 |

`annualDays` 不等于 365 时，文本报告的指标表多一行 `Trading Days / Year`。比较两份报告的夏普或索提诺之前，先确认它们的 `annualDays` 相同。文本报告的 `Annual Return %` 行恒输出：有数值时为 `12.3% (240 obs days, 242.0/yr)`，否则为 `n/a (原因, N obs days)`。分组行没有年化收益：分组曲线只覆盖该组订单自身的时间段，且以整个账户的初始资金为基数，年化后不可比。

`winRatePct` 是百分数，实盘 `statistics` 的 `winRate` 是 0–1 的比例；实盘 `expectancy` 按日盈亏采样，不是每笔订单的期望。

## 分组明细 {#groups}

`detail.json` 中的分组都是同一种行结构（`title`、`orderNum`、`winCount`、`profitSum`、`profitPctSum`、`costSum`、`sharpe`、`sortino`、`ulcerIndex`、`ulcerPerformanceIndex`、`ulcerSource`、`fxUnavailable`）：

| 字段 | 分组键 |
| --- | --- |
| `pairGrps` | 品种代码，按夏普降序 |
| `dateGrps` | 日期（见[交易日](#trading_day)） |
| `enterGrps` | `策略:入场标签` |
| `exitGrps` | `策略:出场标签` |
| `profitGrps` | 利润率区间 |
| `marketGrps` | 市场标签（无市场服务的品种为 `unknown`），按利润降序 |
| `assetGrps` | 资产类别（`crypto`、`stock` ……，未知为 `unknown`），按利润降序 |
| `settleGrps` | 结算货币（订单账本的结算货币，缺失时取品种的 `settle`、`quote`），按利润降序 |
| `policyGrps` | 策略名（组合/多策略报告里每个策略的贡献），按利润降序 |

后四组（`marketGrps`、`assetGrps`、`settleGrps`、`policyGrps`）是贡献分组：除上面的行字段外，每行有 `profitShare`（该行 `profitSum` 占本组全部行 `profitSum` 之和的比例，和为 1；亏损行为负，总和为 0 时省略），`marketGrps`/`assetGrps`/`settleGrps` 的行另带 `market`/`asset`/`settle`。这四组不计算 `sharpe`、`sortino` 与 Ulcer（为 0 或 null），要逐品种的风险指标看 `pairGrps`。`pairGrps` 的行也带 `market`、`asset`、`settle`，可直接按这三个维度重新汇总。没有订单时这些分组是空数组 `[]`。

### detail.json 的 schema_version {#detail_schema}

`detail.json` 顶层的 `schema_version` 是文件结构的版本：当前为 `1`；没有此字段的文件是版本 0（早于版本化的旧文件，字段是版本 1 的子集）。版本 1 只在旧字段之上追加：`schema_version`、`marketGrps`、`assetGrps`、`settleGrps`、`policyGrps`、`dailyReturns`、`feeBreakdown`、`strategyEquity`、`annualReturnPct`、`annualReturnDays`、`annualReturnMethod`、`annualReturnReason`，以及分组行的 `market`、`asset`、`settle`、`profitShare`。已有字段的名称与含义不变；新版读取旧文件时缺失的字段取零值。写出的文件形状固定：列表与对象字段（各分组、`drawDowns`、`entLabels`、`entDatasets`、`tfHits`、`fxUnavailable`、`rejectCounts`、`dailyReturns`、`feeBreakdown.daily`）始终存在，为空时是 `[]` 或 `{}`，不是 `null`；只有说明为“出现时才有”的字段（如 `liquidated*`、`fundShortage`、`ulcerSource`、分组行的 `market`/`asset`/`settle`/`profitShare`）才可能缺省。

## 分策略与分市场日净值 {#strategy_equity}

`detail.json` 的 `strategyEquity`（版本 1，追加字段，旧文件没有）给出每个策略、每个市场在 `dailyEquity` 同一日网格上的累计贡献，用来画组合里各策略的贡献曲线。它不读 K 线、不对每个分组重放，成本接近 0。

```json
{
  "schema_version": 1,
  "currency": "USDT",
  "initial": 1000,
  "dates": [1700006400000, 1700092800000],
  "equity": [1000, 1017],
  "strategies": {"series": {"trend": [0, 10], "revert": [0, 2]}, "unattributed": [0, 5]},
  "markets": {"series": {"crypto_main": [0, 10], "cn_stock": [0, 2]}, "unattributed": [0, 5]},
  "sum_rule": "equity[i] = initial + sum(strategies.series[*][i]) + strategies.unattributed[i] = initial + sum(markets.series[*][i]) + markets.unattributed[i]"
}
```

- `dates`、`equity` 与 `dailyEquity` 的两列逐行相同（含起始行与末尾的临时行）。
- `series` 是累计贡献而非净值水平，要净值水平请加 `initial`。策略名取订单的策略，市场取品种所属市场的标签，没有名字时为 `unknown`。
- 贡献 = 该组订单到当日末已平仓的净利润（含手续费、资金费，订单自身币种）+ 当日末仍持仓订单的未平仓盈亏；在当日末用当时汇率折基础货币，缺汇率的币种不计入。
- 和不变式：对 `strategies` 与 `markets` 各自，`equity[i] = initial + Σ series[k][i] + unattributed[i]` 逐日精确成立。
- 日末仍持仓订单的浮动盈亏在与账户日净值同一次读取里，按每笔订单自己的策略与市场归属，不进 `unattributed`。`unattributed` 是余项，只装没有订单归属的部分，穷举如下：
  - 回测（账户权益）：入金、出金、转账；闲置现金利息；不在任何订单上的费用或资金费；汇兑重估（非基础货币现金随汇率变动）；缺汇率的币种（该币种订单金额不折算）；强平后权益清零；浮点舍入。
  - 实盘/模拟（bot 曲线，充提不在曲线里）：浮点舍入；订单库里已不存在或事后被改写的订单；改动前写入、没有持仓拆分的快照里，多个策略（市场）同时持仓的那些日子的持仓盈亏。
  由订单驱动的账户其 `unattributed` 近似 0。
- 手续费与资金费随订单计入它所属的策略与市场，不单列；没有订单承载的部分进入 `unattributed`。
- 实盘/模拟账户的同形读取见 Go API 的 `trader.ReadStrategyEquity`：日网格取权益快照的 UTC 日，已平仓订单精确；每个权益快照（每 5 分钟一行）带有持仓盈亏按策略、按市场的拆分，往日持仓据此归属。改动前写入的快照没有拆分，其持仓盈亏只在该日持仓都属同一策略（市场）时归它，其余留在 `unattributed`。

## 拒单统计 {#rejects}

被规则集或账本拒绝的入场和出场请求按原因码计数：

- `detail.json` 的 `rejectCounts` 是 `原因码 -> 次数`；没有拒单时是空对象 `{}`。
- 文本报告的指标表有 `Rejections` 一行，格式为 `原因码=次数`，按原因码排序。

`rejectCounts` 的键是 `detail.json` 版本 1 契约的一部分，来自下面这份封闭列表（引擎只会产生这些键，代码中的单一来源是 `rule.RejectCodes()`；读取方遇到未知键应原样保留）：

| 原因码 | 含义 |
| --- | --- |
| `below_lot`、`below_min_qty`、`below_min_notional` | 数量不足一手/步长、低于最小数量、低于最小名义金额。`below_lot` 也包括策略的部分平仓数量不足半个数量步长：该次平仓不成交，订单继续持有 |
| `rounds_to_zero` | 按金额换算出的数量为 0 |
| `bad_trigger` | 止损/止盈价在当前价格的错误一侧，仅拒绝该单 |
| `no_short` | 品种不允许做空 |
| `not_sellable`、`exceeds_sellable` | 持仓尚不可卖（如 T+1），或卖出量超过可卖数量 |
| `suspended`、`close_only` | 品种停牌，或只允许平仓 |
| `limit_up`、`limit_down` | 触及涨停或跌停 |
| `insufficient_funds` | 资金不足 |
| `insufficient_funds_pending` | 开启可选严格模式 `bt_reserve_pending_margin` 时，扣除其他在途未成交入场单占用的保证金与手续费后资金不足，下单即被拒 |
| `fx_unavailable`、`value_unavailable` | 缺少汇率无法换算，或账户无法估值（缺标记价或汇率） |
| `bad_input` | 数量、价格或金额不是正的有限数 |
| `session_closed`、`unknown_instrument`、`position_closed`、`expired` | 账本准入：品种所在市场不在交易时段、账本不认识该品种、没有可减的持仓、合约已到期 |
| `price_off_tick` | 限价不是最小变动价位的整数倍 |
| `no_margin_model`、`underlying_unavailable` | 期权卖出开仓：没有任何来源声明保证金，或保证金所需的标的价格未知 |
| `roll_close_failed`、`roll_close_deferred` | 换月：实盘旧合约平不掉（持仓留在旧合约），或回测旧合约在重试上限内平不掉，按其最后已知价格平仓 |
| `protection_not_applied`、`order_edit_not_applied` | 实盘改单最终未生效：止损/止盈/追踪止损，或入场/出场限价；订单保持账户实际持有的值 |

策略在运行时通过 `OnEvent` 的 `EvtOrderRejected` 收到同样的原因码，见[自定义策略](./strat_custom.md#multi_market)。各市场的规则来源见[交易规则](./trading_rules.md)。

## 费用明细 {#fees}

`totFee` 是全部订单入场与出场手续费的基础货币合计。逐项费用记录在订单 `Info` 的 `Ledger` 中，金额为订单的结算货币：

| 字段 | 内容 |
| --- | --- |
| `currency` | 订单利润与费用的结算货币 |
| `enter_fees`、`exit_fees` | 入场、出场两腿的分项：`commission` 佣金、`tax` 印花税等交易税、`transfer` 过户费、`exchange` 交易所费、`other` 监管与清算等其他费用 |
| `funding` | 归属于该订单的资金费与隔夜利息，正数为收入，已计入订单利润 |
| `income` | 分红与票息，已计入订单利润 |
| `legs` | 各次成交的数量、价格、时间与费用 |

`detail.json` 的 `feeBreakdown` 给出分项合计，不必读 `orders.gob`：`commission`、`tax`、`transfer`、`exchange`、`other`（含义同上，基础货币，折算汇率与 `totFee` 相同）与 `unitemised`（账本没有记录分项的订单的费用），六项之和等于 `totFee`；`daily[]` 是逐交易日的同样六项加 `date`（`YYYYMMDD`，按订单品种的日历）：入场费计入入场成交所在交易日，出场费计入出场成交所在交易日，没有费用的日子不出现，按日期升序。

`orders.csv` 的 `entFee`、`exitFee` 是两腿的费用合计，`funding` 列单独给出订单的资金费，`exitFee` 不含这部分。

## 输出文件 {#files}

时序回测的结果目录包含：

| 文件 | 内容 |
| --- | --- |
| `detail.json` | 全部指标、分组、权益曲线 `plots`、`dailyEquity`，以及本页的 `annualDays`、`annualDaysSource`、`dailyReturns`、`feeBreakdown`、`fxUnavailable`、`rejectCounts`、`tfScoreMisses`（任务载入时 K 线评分低于 `min_tf_score` 的品种，每项含 `policy`、`symbol`、`minTfScore`、各周期的 `scores`（没有已存 K 线时为空对象）和 `action`：`dropped` 表示所有候选周期都低于阈值、该品种没有分到作业，`kept_fixed_pool` 表示它是只有一个周期的策略显式写出的固定品种，仍然运行；没有时省略） |
| `card.json` | 权益曲线预览（任务列表用），见 [card.json](#card_schema) |
| `orders.csv` | 逐单明细，列为 `sid, symbol, timeframe, direction, leverage, entAt, entTag, entPrice, entAmount, entCost, entFee, exitAt, exitTag, exitPrice, exitAmount, exitGot, exitFee, maxPftRate, maxDrawDown, profitRate, profit, strategy, funding`，金额为订单结算货币。内容按原值写出供程序读取，不做公式转义：用电子表格打开时需留意（以 `=`、`+`、`-`、`@` 开头的标签或名称可能被当作公式），或改用 Web 界面的导出（会转义） |
| `orders.gob` | 订单的二进制转储 |
| `run_card.json` | 本次运行用了什么、假设了什么、结果有多敏感，见[运行卡](#run_card) |
| `advice.json` | 仅 `ai_advice.mode: replay`：录制的来源与覆盖、放行/缩小/拒绝计数，见 [AI 建议](./ai_advice.md#replay_report) |
| `assets.html`、`enters.html` | 资产曲线与入场分布图；语言随 `show_lang_code`（`zh*` 为中文，其余英文），`report_tag_names` 指定图例中入场标签的显示名 |
| `config.yml` | 本次回测的配置，已删除凭据字段与 `llm_models` 的 `base_url` |
| `out.log` | 运行日志与文本报告 |

时区：`assets.html` 与 `detail.json` 的 `plots.labels` 是 UTC；`orders.csv`、按日期的分组和 `enters.html` 使用本次运行的 `display_timezone`（未配置时为服务器时区）。Web 回测详情与对比页把图表时间换算到浏览器时区偏好（不改动文件），日期分组仍按运行时区，两者不同时页面会注明。

文本报告的指标表在以下情况多出对应行：

| 行 | 出现条件 |
| --- | --- |
| `Trading Days / Year` | `annualDays` 不是 365 |
| `FX Unavailable (excluded)` | 有货币缺少汇率 |
| `Rejections` | 有拒单 |

### card.json 的 schema_version {#card_schema}

`card.json` 由 `BTResult.DumpCharts` 在 `assets.html` 旁写出（临时文件加改名），Web 任务列表读它来画权益缩略图。字段：

| 字段 | 含义 |
| --- | --- |
| `schema_version` | 当前为 `1`，位于最前 |
| `reals` | Real 资产曲线 |
| `used` | Available 曲线，为空时省略 |

两条曲线各最多 160 个点（等距抽样，保留首尾，丢弃非有限值）。没有 Real 曲线时不写该文件。读取方忽略未知字段，把缺失的 `schema_version` 当作 `0`（版本化之前的旧文件，字段是版本 1 的子集）。没有 `card.json` 的旧报告由 Web 解析 `assets.html` 并缓存为 `card.json`。

因子与混合回测使用它们自己的 NAV 与账本产物，见[因子指南](./factor.md)。

## 运行卡 {#run_card}

时序回测在写完结果文件后生成 `run_card.json`（`schema_version` 为 1）。回测详情页展示它，报告详情接口和 MCP 工具 `get_backtest_summary` 以 `run_card` 返回。其中不含时钟时间、路径和耗时，两次运行的运行卡可以逐字节比较；K 线发生变化或策略本身不确定时会不同。生成运行卡只读取运行结果，订单和指标不受影响。因子与混合回测、以及没有该文件的报告，没有运行卡。

| 字段 | 内容 |
| --- | --- |
| `engine` | banbot 版本与回测能力级别 |
| `strategy_source` | 随报告保存的策略源码副本（`strat_*`）中 `.go` 文件的 SHA-256；快照缺失（如未配置 `BanStratDir`）或不完整时给出 `reason` |
| `config_hash` | 脱敏 `config.yml` 的 SHA-256 |
| `data` | 运行区间，以及运行结束时分配给策略或有订单的品种集合哈希。**不对 K 线数值做哈希** |
| `assumptions` | 杠杆、已记手续费及其占成交额比例、滑点、退市惩罚、下单延迟、资金费（记账方式、APR、净支出）、K 线内规则、`bt_compat` |
| `determinism` | `ordered`（固定处理顺序）或 `strict`（`bt_strict` 回放覆盖）；`data_pinned` 恒为 `false`，因为两次运行之间已存 K 线可能变化 |
| `warnings` | 疑似失真警告代码 |
| `metrics` | `detail.json` 的主要指标 |
| `no_data` | 仅当没有处理任何 K 线时出现：处理条数 0、区间、配置的品种与周期、说明与下一步；此时 `metrics` 不代表结果 |
| `robustness` | 见下 |

金额为基础货币。稳健性中给不出的项目会省略并附 `reason`，而不是写成 0。

| 项目 | 定义 | 省略条件 |
| --- | --- | --- |
| `sharpe_interval` | `dailyReturns` 年化夏普（均值 / 总体标准差 × √`annualDays`，无风险利率 0）的 90% 百分位区间：循环区块自助法，重采样 1000 次，固定种子，块长为天数的立方根取整。`samples` 为天数。`sharpe` 是观测样本上的同一统计量，可能与按权益曲线抽样的 `sharpeRatio` 不同。区间只说明该样本的波动，不代表策略今后有效 | 日收益少于 60 个（`too_few_observations`）、收益从不变化（`zero_variance`）、没有 `annualDays` |
| `zero_cost`（估算） | 全部订单已实现利润加已记手续费加资金费净支出。不重跑：成交、仓位与交易选择不变，滑点仍含在成交价中 | `liquidated`、`fx_incomplete`、`no_orders` |
| `without_top`（估算） | 已实现利润减去盈利最多的 1 个、3 个品种的利润，以及盈利最大的 5 笔订单的利润。只剔除盈利项（`removed` 可能小于 `k`）。不重跑 | 同上，另有 `too_few_symbols` / `too_few_trades`（数量不超过 `k`）、`no_profitable_contributor` |

`profit_pct` 相对总投入计算，没有投入时省略。

## 实盘统计 {#live}

实盘面板的两个接口遵循同样的规则：

- `today_num`：`dayDoneNum`、`dayDonePft` 是在品种当前交易日出场的订单数与基础货币利润；`dayOpenNum`、`dayOpenPft` 是未平仓订单数与按当前汇率折算的浮动利润；有货币缺汇率时出现 `fxUnavailable`。
- `statistics`：利润合计（`doneProfitSum`、`allProfitSum` 等）为基础货币金额，缺汇率的订单不计入并列在 `fxUnavailable`；`markets` 给出运行中的市场（`label`、`profile`、`data_venue`、`trade_venue`、`type`）。
- 订单页的回撤金额以基础货币计，按各订单平仓时刻折算；缺汇率时不显示回撤金额并列出缺失币种，持仓时长仍可查看。

## 限制

- `dailyEquity` 的行始终按 UTC 日记录；交易日只决定哪些行参与 Ulcer 计算，以及分组曲线的观测日。
- `dateGrps` 只在分组粒度为日时使用品种交易日（出场时刻）；周、月等粒度按时间对齐。
- 报告的折算汇率取订单出场时刻，与账本在成交当时使用的汇率可能不同；固定 `fx_rates` 时两者一致。
- 没有记录结算货币的订单按“已是基础货币”处理。
