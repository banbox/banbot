# banbot 多市场架构设计

本文是 banbot 从"仅加密货币"重构为"多市场统一框架"的目标架构。实施计划与进度见 [multi_market_plan.md](multi_market_plan.md)。

- 不考虑历史包袱与向后兼容，按最佳结构设计。
- 本文可修改：实施中发现更好的方案时，先改本文再改代码，并在"决策记录"追加一行。
- 代码落地后，各模块的现状说明仍写入 `doc/project/`；本文只描述目标与取舍。

## 1. 目标与原则

1. 一套策略代码可同时运行在加密货币、美/港/A 股、期货、外汇、债券等市场，切换市场只改配置。
2. 性能优先：热路径只用整数 `sid`，规则与日历在启动时解析成查表结构。
3. 规则是数据不是代码：banbot 内不得出现任何交易所名、市场名分支；市场差异由 banexg 提供的字段和随版本发布的 profile 数据表达。
4. 数据源与交易场所分离：同一品种的行情可来自数据商，订单发往券商，二者落在同一 `sid`。
5. 保留 `orm.DataSeries.Values map[string]any` 作为唯一运行时数据模型，不引入 typed OHLCV 快速路径。
6. QuestDB WAL 的"写后读"规则保持不变（见 `AGENTS.md`）。

## 2. 分层

```
entry / web / live / opt
strat        策略 API：一套代码跑多市场
biz          Trader 调度、订单请求 → execution
execution    账本：多币种现金簿、持仓(今/昨/可卖)、结算、撮合
rule   [新]  市场规则：数据驱动的 RuleSet（纯包，无 banbot 依赖）
data         feeder / provider：跨市场堆归并、时段聚合、读时复权
factor       截面因子 DAG（接入基本面）
orm          SeriesStore + QuestDB；证券主表、日历、公司行为等参考表
calendar[新] 交易日历与分桶（纯包，无 banbot 依赖）
exg          banexg 接入：数据场所与交易场所分离
core/btime/utils/config
```

依赖方向自下而上。`calendar` 与 `rule` 是纯包（只依赖标准库），由上层把 banexg 类型转换进来，便于独立测试。

查找链：`sid → Instrument → Calendar / RuleSet / MarketCtx(场所、账户)`。

## 3. 证券主表（替代 ExSymbol）

### 3.1 标识

上市品种的代码自带交易所后缀、全局唯一；场外和加密品种由场所限定。

| 类型 | 符号 | 归属域 scope |
|---|---|---|
| 股票/ETF | `AAPL.US` `0700.HK` `600519.SH` | 上市地 |
| 期货 | 跟随 banexg 符号 | 上市交易所 |
| 加密 | `BTC/USDT:USDT` | 场所 ID（如 `binance`） |
| 外汇/CFD | `EUR/USD` | 场所 ID |

通用判定：`banexg.Market.ExgReal` 非空则 `scope = ExgReal`，否则 `scope = 场所 ID`。唯一键为 `(scope, symbol)`。连续合约、期权的符号写法跟随 banexg，banbot 不自造、不解析符号字符串来推断市场类型。

### 3.2 `instrument` 表

追加式版本，`LATEST BY sid` 读取；回测按时点取版本。

```
sid, ts(版本生效时间), symbol, scope, asset, kind, inverse, product(产品根),
base, quote, settle, multiplier, tick, tick_ladder(json), lot, min_qty, fractional,
margin_rate, max_leverage, maker, taker,
list_ms, delist_ms, expiry, strike, opt_type, underlying_sid,
calendar_id, tz, status, rule_overrides(json), combined, agg_rules, is_deleted
```

- 另有 `rules(json)`、`fees(json)`、`margin(json)` 三列，持久化 banexg 给出的全部规则事实（`rule.Spec` 的规则、费用、保证金部分，含"已知/未知"标志）。这些事实必须随版本落库：否则离线回测或重载时会静默退回 profile 默认值。
- `scope` 对上市品种一律为 MIC。
- `asset`：crypto/stock/etf/index/future/forex/cfd/bond（同 banexg `Asset*`）。
- `kind`：spot/perp/future/option（合约形态，与 asset 正交）。
- 运行时类型 `orm.Instrument`，热路径通过 `sid` 索引的切片访问。

### 3.3 `symbol_alias` 表

`sid, source, raw_id, start_ms, end_ms, is_deleted`。解决改名、代码复用、各数据源原生 ID。

## 4. 日历与时间

### 4.1 数据

- `calendar` 表：`calendar_id, trading_day, sessions(json), half_day, is_deleted`。来自 banexg `CalendarProvider`，缺失时用 `Market.Sessions` 模板 + 周末规则展开。
- `calendar_id` 默认为 MIC；品种可覆盖（各期货品种夜盘不同）。24x7 市场用内置的全天日历。

### 4.2 `calendar` 包

- `Calendar`：一个日历的全部交易日及其时段（UTC 毫秒），预计算"时间 ↔ 交易日 + 交易分钟序号"索引。
- `Bucket(tfSecs, ts) → (start, end, ok)`：取代所有 epoch 取整。
  - 日内周期锚定时段开盘，按交易时间计数（A 股 1h：09:30–10:30、10:30–11:30、13:00–14:00、14:00–15:00）；桶可跨越午休等休市间隔，只有交易日的最后一个桶在收盘处截断。
  - 日线及以上：`start` = 交易日在交易所时区的零点（UTC 毫秒），`end` = 该交易日最后一个时段的真实结束时刻；夜盘归入下一交易日，因此 `start` 可能晚于桶内第一笔成交，聚合不得假设 `TimeMS <= 子 bar 时间`。
  - 周线按周一起始的自然周、月线按自然月聚合交易日；N 日线为按年锚定的交易日计数。
  - 24x7 日历退化为 epoch 取整快速路径，所有周期保持定长（`1M` = 30 天），与现有加密货币结果一致。
- 计数函数均返回 `(n, ok)`，超出已加载范围时 `ok=false`，不给出静默错误值：`BarsBetween`（完整桶数，用于 warm-up）、`ExpectedBars`（按桶起点计数，用于 `sranges` 与缺口检测）、`StartOfBars`（warm-up 回推）。
- 其它：`TradingDay`、`SessionAt`、`IsOpen`、`NextOpen/PrevClose`、`NextBucket/PrevBucket`、`Range/Covers`；`Registry` 为实例级的 id → 日历表。
- 日历必须带明确的覆盖日期范围（`Options.From/To`）；被覆盖范围截断的周/月/多日桶返回 `ok=false`。
- 时段必须列在其结算所属的交易日下（对 banexg `CalendarProvider` 输出的要求）。

### 4.3 语义约定

- 所有时间戳为 UTC 毫秒；`DataSeries.TimeMS` 为桶起点，`EndMS` 为桶终点。
- **事件顺序按 `EndMS`**：跨市场回放以 bar 收盘时刻排序，同刻沿用 `BarPriority`。
- warm-up 按交易 bar 数回推；`sranges` 应有 bar 数按日历计算；缺口守卫只看时段内缺口；spider 只在时段内轮询；调度支持"开盘后/收盘前 N 分钟"。

## 5. 存储（QuestDB 与 TimescaleDB）

两个后端同等重要：本文所有表、读写路径、复权与聚合逻辑必须在 QuestDB 和 TimescaleDB 上同时实现并测试，不允许只做其一。表名以 QuestDB 为例（实际带 `_q` 后缀的追加式版本表在 TimescaleDB 上是带主键的普通表）；WAL 可见性规则只适用于 QuestDB，TimescaleDB 走事务。上层代码只通过 `SeriesStore`/`Queries` 等后端无关接口访问。

### 5.1 行情表族（按资产模式分表，全部存原始价）

| 表族 | 列（除 `sid, ts` 外） |
|---|---|
| `bar_crypto_{tf}` | open, high, low, close, volume, quote, buy_volume, trade_num |
| `bar_stock_{tf}` | open, high, low, close, volume, amount, pre_close, limit_up, limit_down |
| `bar_future_{tf}` | open, high, low, close, volume, amount, oi, settle, pre_settle |
| `bar_fx_{tf}` | open, high, low, close, volume |

- `asset → 表族` 的映射是数据（etf/index 归 stock 族，cfd 归 fx 族，bond 归 stock 族）。
- 每个表族是一个 `SeriesInfo.Binding` 实例，读写仍走 `DataSeries.Values`；扩展列照常可加。
- 存储周期仍为 1m/5m/15m/1h/1d，其余周期读时重采样；聚合一律走 `calendar.Bucket`。
- 涨跌停价、停牌状态直接存数据，不按百分比推算。

### 5.2 复权与换月

- `corp_action`：`sid, ts(=ex_ts), type(dividend/split/rights), ratio, cash, currency, pay_ms, is_deleted`。事件是真源。
- `adj_factor`（沿用 `adj_factors`）：`sid, sub_id, start_ms, factor`。
  - 股票 `sub_id=0`，`factor` 为自上市起累积的后复权因子（只追加，不重写历史）。
  - 连续合约 `sub_id` 为当期实际合约，同表即换月表。
- **复权模式**：`none`、`pre`（前复权，默认）、`post`（后复权）。
- **默认动态前复权**：以"当前时刻"为锚点，价格 = 原始价 × f(t)/f(now)。因此最新 bar 的复权价等于原始价，可直接用于下单。
- **除权/换月时的重处理**：当某 `sid` 的因子在时刻 T 变化时：
  1. feeder 产生 `CorpAction`/`Roll` 事件；
  2. 用新锚点重新读取该 `sid` 的 warm-up 窗口并重新复权；
  3. 重置该 `sid` 相关 job 的指标环境，以 `IsWarmUp=true` 回放预热；
  4. job 上挂着的价格水平（止损、止盈、挂单触发价）按因子比例缩放；
  5. 继续正常推送。回测与实盘同一段代码。
- 下单、撮合、持仓始终使用原始价；`Values` 同时带 `factor`。
- 除权日由 `execution` 调整持仓：拆股改数量与成本，现金分红记应收、到 `pay_ms` 入账。

### 5.3 基本面

- `fin_income` / `fin_balance` / `fin_cashflow` / `fin_valuation`：`sid, ts(=PubTime), period_end, period, 字段列…`。修订即追加新行。
- 作为普通 series 注册；策略订阅得到"截至当前 bar 已公布的最新一期"，无前视。
- 截面研究由 `factor` 引擎物化为日频面板（dates × sids 矩阵，按日期分块）。

### 5.4 其它参考数据

`membership(group, sid, start_ms, end_ms)`（指数成分、行业、风险警示）；`fx_rate`、`settlement`、`yield_curve`、`swap_rate` 均作为普通 series。

## 6. 市场规则（`rule` 包）

每个品种解析出一个不可变的 `RuleSet`，启动时批量解析并缓存，热路径只做指针查找。`rule` 用 float64 计算并对齐到声明的步长/tick/费用精度，账本在自身精度上转换。

优先级从低到高：profile 默认 → 类别规则（asset/scope/kind/inverse 的组合，越具体越优先）→ 产品根 → banexg 给出的品种事实（非零值）→ 按符号匹配的规则 → 品种级覆盖（`instrument.rule_overrides`）。即 banexg 的事实压过 profile 的类别/产品层，只有品种级显式覆盖能压过 banexg。例外：profile 的分段 tick 表只被品种自带的分段表替换，不被单一 tick 值替换。

只有费用带生效日期；历史上的手数、tick、T+N 变化通过 `instrument` 的版本表达，不放进 profile。

| 组件 | 内容 |
|---|---|
| Tradability | T+N 可卖锁定、是否可做空、涨跌停封板不成交、停牌、竞价时段 |
| Sizing | 手数/碎股、分段 tick、最小数量、最小金额 |
| Fee | 组件列表：佣金（比例/每单位，含每单最低）、税（可仅卖出、带生效日期）、过户费、平今费率 |
| Margin | 全额现金 / 固定保证金率 / 分档杠杆 |
| Settlement | 资金 T+N、期货逐日盯市、资金费、隔夜掉期、分红、应计利息 |
| PositionMode | 净持仓 / 双向持仓（今昨仓、平今模式） |

- 规则值优先取自 banexg `Market`；profile 只作兜底，以 YAML 数据文件随版本发布（`rule/profile/profiles/*.yml`，embed）。
- 开平标志对策略不可见：策略只表达"减仓"，`execution` 按今/昨仓与平今模式自动拆分。

## 7. 执行与账户

- `execution.Instrument.Valuation` 覆盖：现货/现券、线性、反向、带乘数的定期期货、期权。盈亏统一为 `数量 × 乘数 × 价差`（反向另算）。
- 现金簿：按币种分桶 + 未结算桶；账户有基准币，经 `fx_rate` 折算；汇率缺失返回"不可用"而非 0。
- 持仓：总量、今仓、昨仓、冻结、可卖。"可卖"是账本的一等数量，由账本传给 `rule`；今/昨仓切换与 T+N 解锁都发生在日历的交易日切换时刻。
- 账本为每个在途订单保存一份 `rule.FeeState`，保证每单最低收费只收一次。
- 估值类型与 `rule` 的乘数/反向标志描述同一件事，账本的 `Valuation` 从 `RuleSet` 派生，不各自维护。
- `InOutOrder` 保留为策略视角的一笔进出记录；仓位真相在账本。
- 一个账户绑定一个交易场所；runtime 内可有多个账户，权益与风控在基准币上汇总。

## 8. 配置与策略 API

```yaml
markets:
  crypto:   {venue: binance, type: linear}
  cn_stock: {data: tushare, broker: <券商>}   # broker 省略 = 仅回测/研究
  us_stock: {data: eodhd, broker: longbridge}
base_currency: USD

run_policy:
  - name: ma_cross
    markets: [crypto, us_stock, cn_stock]
    timeframes: [1d]
    universe: {index: 000300.SH, top_by: amount, max: 50}
```

- 市场名即 profile：给出日历、手数、T+N、费用模板、默认复权、计价币。
- 一个 runtime 持有多个 `MarketCtx`（数据场所、交易场所、账户、profile）；删除 `core.Market`/`core.ExgName`/`exg.Default` 等全局量及遗留双路径。
- 策略不感知市场：
  - `Notional/Cost/Risk` 选项（请求字段 `LegalCost/CostRate/RiskRate`）的金额以账户基准币表示，框架按汇率、乘数、手数换算数量；规整为 0 或规则不允许时返回明确原因。
  - `job.Ins` 暴露品种规格，`job.Cal` 暴露时段；统一事件回调（开收盘、除权、换月、停复牌）。
  - 连续合约出信号、映射合约下单，换月默认由框架自动移仓。
- 选品：producer 泛化为指数成分、合约链、主力合约、成交额排序；过滤器可引用基本面字段。

## 9. 性能

- 热路径只用 `sid`；`Instrument`、`RuleSet`、`Calendar` 启动时解析为切片索引。
- 分桶查表；24x7 走取整路径。
- 复权仅在因子比 ≠ 1 时对 `Values` 副本做乘法；除权重处理只影响单个 `sid`。
- 跨市场回放用最小堆归并。
- 截面计算走 `factor` 矩阵路径。
- 保留 `rawDecoder` 与批量读写。

## 10. 需要 banexg 提供的能力

banbot 不写市场特例，以下由 banexg 提供（banexg 工作区：`/Volumes/Ti600/orca/workspaces/banexg/bridge`）：

- `Market` 规则字段：T+N、平今模式、是否可做空、是否有涨跌停。
- 结构化费用表：佣金、税、过户费、平今费率、每单最低。
- 财报字段名标准化；每日涨跌停价与停牌状态。
- 品种级日历标识。

缺失项先由 profile 兜底，同时记录到计划文档的"banexg 待办"。

## 11. 决策记录

| 日期 | 决策 |
|---|---|
| 2026-12-09 | 默认前复权（动态锚点），除权/换月时重读并重放预热；行情按资产分表族；日线 `ts` 为交易日零点、事件按 `EndMS` 排序。 |
| 2026-12-09 | 不设独立 `refdata` 包：证券主表与参考表放 `orm`，日历算法放纯包 `calendar`，规则放纯包 `rule`。 |
| 2026-12-11 | 账本数值用无分配的精确十进制 `execution/dnum`（int64 系数，溢出回退任意精度）；不设绕过 `rule`/`Book` 的类型化快路径。 |
| 2026-12-11 | 策略状态一律按 `sid` 建索引；下单金额以账户基准币计；市场层拒绝只通过 `OnEvent` 的类型化拒单事件送达，不静默改量。 |
| 2026-12-11 | 连续合约：换月表存 `adj_factors(sub_id)`，D 日决定、D+1 首个交易时段生效；信号在连续合约、订单在实际合约；换月只支持比例复权与不复权。 |
| 2026-12-11 | 债券用独立表族 `bar_bond_*`；期权/债券支持回测与模拟盘，实盘持久化账本暂不支持（类型化错误）。 |
| 2026-12-11 | 规则可由 `markets.<label>.rules.class/symbols` 覆盖，优先级：profile 与场所事实 → class → 存储的 `rule_overrides` → symbols。 |
| 2026-12-11 | 实盘委托失败按一张策略表处理（业务拒绝不重试、限流有界退避、结果未知不重发只对账），外加按账户的委托速率熔断 `order_guard`。 |
| 2026-12-11 | 未实现并保留类型化告警：远程（独立进程）Hub 接收结算/公司行为事件的协议消息（设计见 `doc/project/06_execution.md`）。 |
