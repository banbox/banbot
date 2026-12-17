---
title: "品种池"
---

品种池（universe）决定一个策略在一个市场上交易哪些品种：一个“产出器”（producer）给出候选，可选的成交额排名截取前 N 个，再依次经过过滤器。本页说明品种来源的优先级、各产出器、排名参数、刷新时机，以及回测中的时点语义。各过滤器的参数见[品种过滤器](./pair_filters.md)，市场的写法见[多市场配置](./multi_market.md)。

## 品种从哪里来

选品按（策略, 市场）进行：`run_policy` 的每个策略在它运行的每个市场（`run_policy[].markets`，省略为全部市场）上独立决定品种来源，优先级从高到低：

1. 策略自己的 `pairs`（只在该策略的市场内解析）；
2. 策略自己的 `universe`；
3. 策略既没有 `pairs` 也没有 `universe` 时，根 `pairs` 中属于该市场的品种；
4. 市场的 `markets.<label>.universe`；
5. 根 `pairlists`（默认品种池）；
6. 都没有则报错 `market X has no pairs or universe: write ...`（策略不在该市场运行时不报）。

要点：

- 某个市场使用了固定品种，不会让其他市场也变成固定品种。
- 任何市场都不列出的品种名，以及 `universe.symbols` 中写错的名字，都是错误，不会被忽略。
- 同一个市场、同一个来源只计算一次，多个策略共享结果。
- 策略出错时，错误信息带有 `run_policy <名称>:` 前缀；配置了多个市场时还带有 `market <标签>:` 前缀。

### 品种名与 `label@symbol`

品种名可以写完整代码（`600519.SH`、`BTC/USDT:USDT`）、按市场 `quote` 展开的简称（`BTC`），或 `市场标签@名称`（`us_stock@AAPL`、`crypto@BTC/USDT`）。同一代码可以同时属于两个市场，它们是两个独立的品种（两个 sid、两个任务）；不带标签的名字在策略所属的各市场中分别解析，带标签的名字只在该市场内解析。

## 配置结构

`universe` 写在市场下（该市场上所有策略的默认品种池），或写在 `run_policy` 下（覆盖市场的）。

```yaml
markets:
  crypto:
    venue: binance
    type: spot
    quote: USDT
    universe:                  # 没有 producer：行情场所上市的全部品种
      top_by: quote            # 按成交额排名
      max: 50                  # 取前 50
      min_value: 1000000       # 平均成交额下限，按 base_currency 计
      back_period: 20d         # 回看窗口
  cn_stock:
    data: tushare
    asset: stock
    universe:
      index: 000300.SH         # 指数成分，取刷新时刻的成员
      top_by: amount
      max: 50
      min_value: 50000000
      back_period: 20d         # 最近 20 个交易日
      filters:                 # 排名之后依次应用，写法同 pairlists
        - {name: AgeFilter, min: 60}
        - name: FundamentalFilter
          statement: valuation
          field: pe_ttm
          min: 0
          max: 40
  cn_future:
    data: tushare
    asset: future
    universe:
      future: {products: [rb, ag], mode: main}
venues:
  tushare: {api_key: your-tushare-token}
base_currency: USD
pairmgr:
  cron: "0 0 1 * * *"          # 每日刷新
  pos_on_rotation: close
run_policy:
  - name: Demo
    markets: [crypto, cn_stock]             # 使用两个市场各自的 universe
  - name: Demo2
    markets: [cn_stock]
    universe: {symbols: [600519.SH, 000001.SZ]}   # 策略的 universe 覆盖市场的
  - name: Demo3
    markets: [cn_future]
    universe:
      future: {product: rb, mode: chain, depth: 3, min_days: 5}
  - name: Demo4
    markets: [crypto, cn_stock]
    pairs: [crypto@BTC/USDT, 600519.SH]     # 策略的 pairs 优先于任何 universe
```

| 键 | 含义 |
| --- | --- |
| `symbols` | producer：显式品种列表 |
| `index` | producer：指数成分 |
| `future` | producer：期货主力合约或合约链 |
| `producer` + `args` | producer：按名称选择已注册的产出器，`args` 为其参数 |
| `top_by` | 排名口径：`amount`、`quote`、`volume` |
| `max` | 保留前 N 个 |
| `min_value` | 排名值下限，须与 `top_by` 同用 |
| `back_period` | 排名的回看窗口，须与 `top_by` 同用 |
| `filters` | producer 与排名之后依次应用的过滤器 |

`symbols`、`index`、`future`、`producer` 至多写一个；都不写表示行情场所上市的全部品种。配置在加载时校验：

| 配置 | 报错 |
| --- | --- |
| 未知的键 | `unknown key "x", expected: symbols, index, future, producer, args, top_by, max, min_value, back_period, filters` |
| 写了多个 producer | `set at most one producer, got symbols and index` |
| 写了 `args` 没写 `producer` | ``args needs `producer` `` |
| `top_by` 取值不对 | `unknown ranking "x", expected one of: amount, quote, volume` |
| 没有 `top_by` 却写了 `min_value` 或 `back_period` | `min_value and back_period need top_by` |
| `max` 或 `min_value` 为负 | `max and min_value must not be negative` |
| `back_period` 格式错误 | `bad period "x", want a number and a unit like 20d or 4h` |

报错以键的位置开头，如 `markets.cn_stock.universe.top_by: ...` 或 `run_policy[0].universe: ...`。

## 产出器

### 全部上市品种

不写 producer 时，候选是行情场所当前上市、且被该市场接受的全部品种（符合市场的 `asset`、`kind`、`settle` 过滤；计价币限于市场的 `quote`）。通常与 `top_by` + `max` 一起使用。

### `symbols`：显式列表

名字在该市场内解析，写错的名字报错。列表中的品种同样要通过最小下单额检查，再进入排名与过滤器。

### `index`：指数成分

写指数代码（`000300.SH`）或完整分组 id（`index:000300.SH`）。候选是刷新时刻属于该指数的品种，只保留属于本市场且行情场所仍然列出的品种，按品种代码排序。成分数据需先同步入库：

```shell
bot series ref-sync --groups index:000300.SH
```

分组在库中没有任何数据时报 `membership group index:000300.SH has no stored rows: sync it, fix the name, or set unknown_group: ignore`。

### `future`：期货合约

| 键 | 含义 |
| --- | --- |
| `product` / `products` | 品种代码（`rb`、`ES`），可写一个或多个，必填 |
| `mode` | `main`（默认）：每个品种的主力合约；`chain`：按到期日升序的合约链 |
| `depth` | 仅 `chain`：只取最近的 N 个合约，0 为全部 |
| `min_days` | 仅 `chain`：去掉 N 天内到期的合约 |

- `main`：市场里有该品种的连续合约时，产出连续合约本身，策略在连续合约上运行，换月由换月表完成，见[连续合约](./continuous_futures.md)。市场没有连续合约时产出当时的主力合约。某个品种在刷新时刻没有主力合约时报 `product X has no dominant contract at ...`。
- `chain`：只产出具体到期的合约，不产出连续合约。
- `depth`、`min_days` 写在 `main` 模式下会报 `depth and min_days apply to mode chain only`。

回测之外的运行向行情场所查询当前的合约链和主力合约，场所没有合约链能力时报错。回测不询问场所（场所只列出当前上市的合约），而是用证券主表的上市日与到期日重建刷新时刻的合约链，主力取前一交易日成交额最大的合约，没有 K 线时取最近到期的合约。

### `producer`：按名称选择

`producer` 可以是用 `goods.RegisterProducer` 注册的自定义产出器，也可以是能产出品种的过滤器（`VolumePairList`、`MembershipFilter`，此时 `args` 是该过滤器的配置项）。

```yaml
markets:
  cn_stock:
    data: tushare
    asset: stock
    universe:
      producer: MembershipFilter
      args:
        include: ["index:000300.SH", "index:000905.SH"]
        exclude: ["flag:risk_warning", "flag:suspended"]
```

内置的 `option_chain` 产出某个标的在刷新时刻的期权链，见[期权与债券](./options_bonds.md)。

:::tip[不在稳定 import 集合内]
注册产出器要导入引擎包 `goods`，它不在[稳定的 import 集合](./strat_custom.md#sdk_imports)内：没有兼容承诺，按白名单检查导入的宿主会拒绝它。
:::

自定义产出器实现 `goods.Producer` 接口并在程序启动时注册：

```go
type topGainers struct{ n int }

func (p *topGainers) GetName() string { return "top_gainers" }

// deps 限定在一个市场内；timeMS 是刷新时刻，回测中是回测时钟，必须按它作答
func (p *topGainers) Produce(deps *goods.FilterContext, timeMS int64) (*goods.Production, *errs.Error) {
	symbols := []string{ /* 该市场行情场所的规范品种代码 */ }
	return &goods.Production{Symbols: symbols}, nil
}

func init() {
	goods.MustRegisterProducer("top_gainers", func(args map[string]any) (goods.Producer, *errs.Error) {
		n, _ := args["n"].(int)
		return &topGainers{n: n}, nil
	})
}
```

```yaml
universe:
  producer: top_gainers
  args: {n: 20}
```

名称没有注册时报 `unknown producer: top_gainers`。

## 排名与截取

`top_by` 读取已存储的 K 线，对每个候选计算回看窗口内每根 K 线排名值的平均数，降序排列：

| `top_by` | 排名值 |
| --- | --- |
| `amount` / `quote` | K 线自带的成交额（加密货币为 `quote` 列，股票与期货为 `amount` 列）；K 线没有成交额时用 `close * volume` |
| `volume` | 成交量 |

- **`back_period`**：按本市场自己的交易时间计。`20d` 是最近 20 个交易日（20 根日线），小于一天的周期是相应数量的小时或分钟 K 线；省略时为 `1d`。在有交易日历的市场上，一周及以上的周期必须用天数书写，`1w`、`1M` 会报 `back_period "1w" is ambiguous on market cn_stock, which has a trading calendar: count trading days (e.g. 7d)`。交易日历见[交易日历与时段](./calendar_sessions.md)。
- **`min_value`**：`amount` / `quote` 排名时是 `base_currency` 金额，每个品种的成交额先由计价币换算为基准币再比较；`volume` 排名时是数量，不换算。汇率取库中的 `fx_rate` 序列在刷新时刻的值（用 `bot series ref-sync --fx USD/CNY` 同步）；计价币就是基准币时无需汇率。缺少汇率时报 `fx_unavailable: no CNY/USD rate at ... to value turnover in the base currency`，不会按 1 处理。
- **`max`**：有 `top_by` 时取排名前 N 个；没有 `top_by` 时只按 producer 给出的顺序截取前 N 个。
- 回看窗口内 K 线不足的品种排名值为 0。配置了 `pairmgr.cron` 时，排名值为 0 的品种被剔除；未配置时保留。
- 排名之后还会按最小下单额过滤：账户单笔金额不足以买入最小下单量的品种被剔除。

`pairmgr.offset` 与 `pairmgr.limit` 只作用于显式 `pairs` 与 `pairlists`，不作用于 `universe`（用 `max`）。

## 过滤器

`filters` 的写法与 `pairlists` 相同，在 producer 与排名之后按顺序执行，可用的过滤器及参数见[品种过滤器](./pair_filters.md)。按基本面过滤（`FundamentalFilter`）的时点语义见[时点基本面数据](./fundamentals.md)。

显式 `pairs` 默认不经过过滤器。`pairmgr.force_filters: true` 时，`pairlists` 中第一项之后的过滤器也应用到显式 `pairs` 上。

## `pairlists`：默认品种池

没有任何其它来源的市场使用根 `pairlists`：第一个启用的项必须能产出品种（`VolumePairList`、`MembershipFilter`），其余为过滤器，最后应用 `pairmgr.offset` / `limit`。

```yaml
markets:
  crypto: {venue: binance, type: linear, kind: perp, quote: USDT}
pairmgr:
  cron: "0 0 */6 * * *"
  offset: 0
  limit: 30
pairlists:
  - name: VolumePairList
    back_period: 3d
    limit: 100
  - name: AgeFilter
    min: 30
```

## 刷新时机

| 键 | 含义 |
| --- | --- |
| `pairmgr.cron` | 刷新的 cron 表达式（6 段，含秒） |
| `pairmgr.pos_on_rotation` | 品种被移出时：`hold`（默认）保留仓位但不再开仓，`close` 先平仓再移除 |
| `pairmgr.use_latest` | 回测未配置 `cron` 时，是否按最新日期确定品种列表 |
| `pairmgr.force_filters` | 是否把 `pairlists` 的过滤器应用到显式 `pairs` |
| `pairmgr.offset` / `limit` | 对显式 `pairs` 与 `pairlists` 的结果跳过前 N 个、最多保留 N 个 |

- **回测**：启动时选一次；配置了 `pairmgr.cron` 时按回测时钟定期刷新，每次以刷新时刻作答。
- **时序策略的实盘与模拟盘**：品种在启动时固定，来自账户声明的 `execution.instruments` 与配置的 `pairs`；`pairmgr.cron` 与 `pairlists` 不生效，启动时告警 `config key is ignored by the execution-backed live path`。见[实盘交易](./live_trading.md)。
- 数据工具（如 `series fin-down`）不带 `--pairs` 时，以当前时间按同样的规则选一次。

## 回测中的时点语义

配置了 `pairmgr.cron` 的回测，每次刷新只使用刷新时刻已经存在的信息：

- `index`、`MembershipFilter`：成员关系是区间 `[调入, 调出)`，T 时刻调入的品种在 T 之前不是成员，T 时刻调出的品种自 T 起不是成员，因此不同的刷新时刻得到不同的成分。
- `FundamentalFilter`：只看发布时间不晚于刷新时刻的报告。
- `future`：合约链由证券主表按当时的上市与到期状态重建。
- `top_by`：只读刷新时刻之前的 K 线。
- `option_chain`：只包含当时已上市且未到期的合约。

不写 producer 的“全部上市品种”来自行情场所当前的品种表（或 `venues.<场所 id>.market_snapshot` 指定的快照），其中没有的已下架品种不会入选。

## 与因子引擎的关系

因子引擎（`engine: factor`）策略的 `universe` 是它自己的滚动品种池配置，字段与本页不同，见[多因子与截面策略](./factor.md#时点滚动流动性宇宙)。因子策略的存储回放同样按本页的优先级确定根品种集合（根 `pairs`、市场 `universe`、`pairlists`），策略自己的 `pairs` 取代它，详见[完整的普通存储回测配置](./factor.md#完整的普通存储回测配置)。
