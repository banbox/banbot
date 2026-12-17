---
title: "品种管理器"
---

您可以直接在yaml配置文件中通过`pairs`指定交易的品种列表，也可以通过品种管理器自动筛选交易列表。

当您使用`pairs`指定品种列表时，默认不启用品种过滤器。但您可以将`pairmgr.force_filters`设为true启用，对给定的品种列表进行过滤。

## 运行时机
品种过滤器在启动时运行一次，也可以用 `pairmgr.cron` 定期刷新；回测同样按回测时钟刷新。刷新键（`pairmgr.cron`、`pos_on_rotation`、`use_latest`、`force_filters`、`offset`/`limit`）与各运行方式下的行为，包括默认实盘/模拟盘路径上 `pairmgr.cron` 与 `pairlists` 不生效，见[品种池 · 刷新时机](./universe.md#刷新时机)。

## 所有支持的过滤器
* VolumePairList
* PriceFilter
* RateOfChangeFilter
* SpreadFilter（占位，不执行过滤）
* CorrelationFilter
* VolatilityFilter
* AgeFilter
* BlockFilter
* OffsetFilter
* ShuffleFilter
* MembershipFilter
* FundamentalFilter
* TradedFilter
* ScriptFilter（脚本过滤器：`script`、`params`、`top_n`、`on_error`；脚本由 filter 槽脚本提供，失败时默认透传候选，`on_error: empty` 且允许空结果时才返回空）

yaml的品种过滤器列表的第一个必须是能产出品种的过滤器，内置的有`VolumePairList`（从市场所有品种按成交额返回列表）和`MembershipFilter`（返回指数等分组的成分）（自定义产出器需实现`IProducer`）。每个过滤器都可设置`disable: true`临时停用而不必删除配置。

## 品种池 universe（按市场选品）

选品来源的优先级、各 producer（`symbols`、`index`、`future`、`producer`+`args`、`option_chain`）、排名参数、刷新时机与回测中的时点语义见[品种池](./universe.md)；期货的 `main` 与 `chain` 见[连续合约](./continuous_futures.md)。过滤器写在 `universe.filters` 或根 `pairlists` 中，写法相同，参数见下文各节。

## VolumePairList
根据交易量对货币对进行排序/过滤。当其处于第一个时，会计算由`back_period`指定的周期内，所有品种的交易量，并降序返回。
```yaml
  - name: VolumePairList  # 按成交量价值倒序排序所有交易对
    limit: 100  # 取前100个
    min_value: 100000  # 每根 bar 的平均成交额下限（按 base_currency 计）
    back_period: 3d  # 计算成交量时间周期，按本市场交易日计
    top_by: ""  # 空 = mean(close*volume)；amount/quote 用柱自带成交额；volume 用成交量
```
股票、期货等有交易日历的市场中，`back_period` 为交易日数（`20d` = 最近 20 个交易日）；`min_value` 在 `top_by` 非空时会按汇率换算为基准币，缺少汇率则报错。
## PriceFilter
允许按价格筛选品种列表。
```yaml
  - name: PriceFilter  # 价格过滤器
    max_unit_value: 100  # 最小买入单位乘价格的最大值（计价币）。
    precision: 0.0015  # 按价格精度过滤交易对，允许一个 tick 占价格的最大比例；0 禁用
    min: 0.001  # 最低价格
    max: 100000  # 最高价格
```
## RateOfChangeFilter
波动性过滤器。
```yaml
  - name: RateOfChangeFilter  # 波动性过滤器
    back_days: 5  # 回顾的K线天数
    min: 0.03  # 最小价格变动比率
    max: 10  # 最大价格变动比率
```
## SpreadFilter
当前仅保留配置结构；Filter 原样返回输入，`max_ratio` 不产生过滤效果。不要用它作为流动性保护。
```yaml
  - name: SpreadFilter  # 流动性过滤器
    max_ratio: 0.005  # 公式：1-bid/ask，买卖价差占价格的最大比率
```
## CorrelationFilter
相关系数过滤器。
```yaml
  - name: CorrelationFilter  # 相关性过滤器
    min: -1  # 用于过滤当前币种与全市场平均相关性；默认0，表示不启用
    max: 1  # 用于过滤当前币种与全市场平均相关性；默认0，表示不启用
    timeframe: 5m  # 用于计算相关性的数据周期
    back_num: 70  # 计算相关性回顾数据长度
    sort: asc  # 贪心优先选择与已选品种低相关的品种
    top_n: 50  # 最大返回数量，0 不限制
    top_rate: 0.1  # 最大返回数量占全部品种的比例，0 不限制
```
需要设置`timeframe`、非零`back_num`，且`max`、`top_n`、`top_rate`至少一个非零，过滤器才会生效。
## VolatilityFilter
波动性过滤器。公式：StdDev(ln(c_t/c_{t-1})) * sqrt(收益率个数)，收益率个数为 back_days-1（历史不足时更少）
```yaml
  - name: VolatilityFilter  # 波动性过滤器，公式：StdDev(ln(c_t/c_{t-1})) * sqrt(收益率个数)
    back_days: 10  # 回顾的K线天数
    max: 1  # 波动分数最大值，此值越大，允许一些在1d级别上变化非常剧烈的标的
    min: 0.05  # 波动分数最小值，此值越小，允许一些在1d级别上变化非常小的标的
```
## AgeFilter
按品种上市时间过滤。
```yaml
  - name: AgeFilter  # 按标的的上市天数过滤
    min: 5  # 最小上市天数
    max: 0  # 最大上市天数，0 不限制
```
## BlockFilter
品种黑名单过滤器，用于过滤指定品种。
```yaml
 - name: BlockFilter
   pairs: [BTC]
```
## OffsetFilter
按给定偏移，取指定数量的品种。一般用在最后
```yaml
  - name: OffsetFilter  # 偏移限定数量选择。一般用在最后
    reverse: false  # true 时先把列表倒序，再取偏移
    offset: 10  # 跳过前 10 个取
    rate: 0  # 0 < rate < 1 时按比例保留（四舍五入），再受 limit 限制
    limit: 30  # 最多取30个
```
## ShuffleFilter
随机打乱
```yaml
  - name: ShuffleFilter  # 随机打乱
    seed: 42  # 随机数种子，可选
```

## MembershipFilter
按分组成员过滤：指数成分、行业分类、标记（风险警示、停牌）。成员关系按刷新时刻取值：某品种在 T 日被调入指数，则 T 日之前的刷新不会包含它；回测使用回测当前时间，不会用到未来的成分。

分组写作 id（`index:000300.SH`、`sector:SW2021:801010.SI`、`flag:risk_warning`、`flag:suspended`），或以冒号结尾的前缀（`sector:SW2021:` 表示该分类体系下的任一行业）。分组数据需先同步入库。
```yaml
  - name: MembershipFilter
    include: [index:000300.SH]  # 保留属于任一分组的品种
    exclude: [flag:risk_warning, flag:suspended]  # 再剔除属于任一分组的品种
    unknown_group: error  # 分组在库中没有任何数据时：error(默认，报错) / ignore(视为无成员)
```
排在`pairlists`首位时它产出品种池：`include`各分组在刷新时刻的成分（去掉`exclude`成员），只包含当前市场行情场所仍然列出的品种，按品种代码排序。

## FundamentalFilter
按基本面字段做区间过滤，并可按该字段排名。取值为刷新时刻**已发布**的最新报告：回测中某份财报在其发布时间之前不可见，重述的数据也从其发布时刻起才生效。
```yaml
  - name: FundamentalFilter
    statement: valuation  # income / balance / cashflow / valuation
    period: ''  # 读取视图，空为默认：财报取最新已发布报告，估值取每日快照；也可写 annual / quarter / ttm
    field: market_cap  # 字段名，可带视图：net_income@yoy_growth
    min: 5000000000  # 下限。写出的边界即生效（包括 0）
    # max: 40  # 上限。写出的边界即生效（包括 0），不限制时不要写这一行
    max_age: 10d  # 报告发布超过此时长视为无值；默认财报不限、每日估值 45d
    missing: drop  # 无可用值的品种：drop(默认，剔除) / keep(保留)
    sort: desc  # asc / desc，按字段值排序，并列按品种代码
    limit: 100  # 与 sort 同用，取前 N 个
```
`field` 的视图（`@prev`、`@yoy`、`@growth`、`@yoy_growth`）、无可用值的处理、时点语义与币种见[时点基本面数据](./fundamentals.md#在选品中使用)。

## TradedFilter
保留上一个已完成交易时段有成交的品种，用于剔除已停牌一段时间或没有成交的品种。它比较同一交易日历下各候选品种在刷新时刻之前的最后一根K线：最后一根K线落后于其他品种、或成交量为 0 的品种被剔除。
```yaml
  - name: TradedFilter
    timeframe: 1d  # 用于判断的K线周期，默认 1d
```
K线数据中没有停牌标记，刷新当日才开始的停牌需要用`MembershipFilter`的`flag:suspended`分组剔除。实盘时还会剔除证券主表中当前状态为停牌的品种。

### 示例：指数成分 + 剔除风险警示 + 市值与市盈率区间
```yaml
pairmgr:
  cron: "0 0 1 * * *"  # 每日刷新
pairlists:
  - name: MembershipFilter
    include: [index:000300.SH]
    exclude: [flag:risk_warning, flag:suspended]
  - name: FundamentalFilter
    statement: valuation
    field: market_cap
    min: 5000000000
  - name: FundamentalFilter
    statement: valuation
    field: pe_ttm
    min: 0
    max: 40
```

## 配置与数据限制

把过滤器放在根配置的 `pairlists` 列表中；按顺序执行，最后再应用 `pairmgr.offset`/`limit`。例如：

```yaml
markets:
  crypto: {venue: binance, type: linear, kind: perp, quote: USDT}
pairmgr:
  cron: "0 0 */6 * * *"
  pos_on_rotation: hold
pairlists:
  - name: VolumePairList
    back_period: 3d
    limit: 100
    min_value: 100000
  - name: AgeFilter
    min: 30
  - name: PriceFilter
    precision: 0.0015
  - name: OffsetFilter
    limit: 20
```

`VolumePairList` 按历史 bar 的平均 `close*volume` 排名，并检查最小下单额；它不是交易所 24 小时成交额，`min_value` 随计算周期变化。`limit_rate` 可先按比例截取，再受 limit 限制。`cache_secs` 在 VolumePairList/RateOfChangeFilter 中虽可解析，但当前未实现缓存控制，不要用它替代 cron。

固定 `pairs` 默认绕过配置过滤器，但不保证绕过最小下单额与可用市场校验。启用 force_filters 后仍需把 producer 放在过滤器列表第一项；固定池经过后续过滤器。短名 BTC 根据所在市场的 `type` 与 `quote` 展开；完整现货符号如 BTC/USDT，线性永续如 BTC/USDT:USDT。

PriceFilter 使用最近 1h bar 收盘价；`max_unit_value` 检查最小买入单位乘价格（买入数量步长；股票无此规则时为每手股数；否则为数量精度步长），不是价格 tick 的价值。RateOfChangeFilter 使用 1d bar 的 `(最高价-最低价)/最低价`；VolatilityFilter 使用日收益率波动分数。历史数据不足会影响结果。未设 cron 时允许空数据的模式可能保留品种；AgeFilter 对过新标的可能设置禁止开仓时间而非立即移除。

CorrelationFilter 要求 back_num≥10；少于四个可用序列时返回原列表。未设置 sort: asc/desc 时保留原始顺序，top_n 不会自动选择最低相关性。sort 使用贪心相关性排序，不是聚类优化。仅设 min 不能启用过滤，还须设置 max、top_n 或 top_rate。

ShuffleFilter 使用 seed；固定 seed 可复现。OffsetFilter 在 `reverse: true` 时先倒序，再 offset，再 rate/limit；offset 从 0 起，超出列表返回空。自定义过滤器注册方式见 [goods API](../api/goods.md)。
