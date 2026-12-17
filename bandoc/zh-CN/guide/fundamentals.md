---
title: "时点基本面数据"
---

banbot 把财务报表与估值快照按**发布时间**存储，策略、选品过滤器和因子表达式都通过“时点（point-in-time，PIT）视图”读取：任一时刻只能看到当时已经公开的报告，回测与实盘走同一套逻辑，不会用到未来数据。本页说明数据如何存储、如何下载与同步，以及在策略、选品和因子中如何使用。

## 数据表与字段

四张表各存一类报表，QuestDB 与 TimescaleDB 的列一致，建库时自动创建：

| 表 | 报表（`statement`） | 存储的周期（`period`） |
| --- | --- | --- |
| `fin_income` | 利润表 `income` | `quarter`、`annual`、`ttm` |
| `fin_balance` | 资产负债表 `balance` | `quarter`、`annual` |
| `fin_cashflow` | 现金流量表 `cashflow` | `quarter`、`annual`、`ttm` |
| `fin_valuation` | 估值快照 `valuation` | `daily` |

一行是某品种某个报告期的**一个已发布版本**：

| 列 | 含义 |
| --- | --- |
| `sid` | 品种 ID |
| `ts` | 发布时间。此前该行不可见 |
| `end_ms` | `ts + 1` |
| `period_end` | 报告期末（毫秒） |
| `period` | `annual` / `quarter` / `ttm` / `daily` |
| `currency` | 报告币种 |
| 标准字段列 | 见下表，数值列 |
| `extra` | 数据源提供的其它科目，按来源字段名存为一个 JSON 对象；读取时与标准字段一样按名取值 |

逻辑主键是 `(sid, ts, period_end, period)`。`quarter` / `annual` 是数据源原样发布的报告；`ttm` 是滚动十二个月行，其发布时间取四个季度中最晚的一个；`daily` 是每日估值快照。

标准字段（单位与符号口径在各数据源之间一致）：

| 报表 | 标准字段 |
| --- | --- |
| `income` | `revenue`、`cost_of_revenue`、`gross_profit`、`operating_expense`、`rd_expense`、`sga_expense`、`operating_income`、`interest_expense`、`pretax_income`、`income_tax`、`net_income_total`、`net_income`、`ebit`、`ebitda`、`eps_basic`、`eps_diluted` |
| `balance` | `total_assets`、`current_assets`、`cash`、`receivables`、`inventory`、`fixed_assets`、`goodwill`、`intangibles`、`total_liabilities`、`current_liabilities`、`payables`、`short_debt`、`long_debt`、`total_equity_total`、`total_equity`、`minority_interest`、`retained_earnings` |
| `cashflow` | `cash_from_operations`、`cash_from_investing`、`cash_from_financing`、`capex`、`dividends_paid`、`depreciation_amortization`、`free_cash_flow`、`net_change_in_cash` |
| `valuation` | `market_cap`、`float_market_cap`、`shares_total`、`shares_float`、`pe`、`pe_ttm`、`pe_forward`、`pb`、`ps`、`ps_ttm`、`dividend_yield`、`turnover_rate`、`enterprise_value`、`ev_ebitda`、`roe`、`roa` |

`net_income` 是归属母公司股东的净利润，`net_income_total` 含少数股东损益；`total_equity` 与 `total_equity_total` 同理。`capex`、`dividends_paid` 为流出（负数）。`dividend_yield`、`turnover_rate`、`roe`、`roa` 为小数（0.12 = 12%）。数据源没有披露的字段为空值，不会被填成 0。

## 时点语义

- **可见性**：时刻 T 只存在 `ts <= T` 的行。晚 1 毫秒发布的报告在 T 不可见。
- **当前报告**：已发布的报告期中期末最新的一期，取其最新已发布版本。
- **修订与重述**：表只追加，重述是一行更晚 `ts` 的新版本，已存行不改写。当前报告期被重述时，新值自重述发布时刻起生效；更早报告期的重述不会成为当前报告，只从其发布时刻起改变“上一期”“去年同期”的取值。因此在任意历史时刻重读，得到的都是当时的数据。
- **没有发布时间的报告不入库**：没有发布时间就无法在不前视的前提下读取。
- **读取视图**：

| 视图 | 适用报表 | 含义 |
| --- | --- | --- |
| 默认（空） | 全部 | 财报为 `report`：`quarter` 与 `annual` 按报告期末合并的最新已发布报告（同一期末两者并存时取 `quarter`）；估值为 `daily` |
| `quarter` / `annual` | `income`、`balance`、`cashflow` | 只看季报 / 只看年报 |
| `ttm` | `income`、`cashflow` | 滚动十二个月 |
| `daily` | `valuation` | 每日快照 |

- **同比**：`YoY` 取上一年同一财季（报告期末相差一年，容差 20 天）。
- **不做币种折算**：金额类字段是报告币种的原值，`Currency()` / `currency` 给出币种。

## 下载与同步

基本面来自品种所在市场的**行情场所**（`markets.<label>.data` 或 `venue`），前提是该场所支持基本面。各场所提供的报表与周期不同，场所不支持的组合会被跳过并在下载汇总的 `unsupported` 列计数。市场配置见[多市场配置](./multi_market.md)。

### 自动同步

| 场景 | 行为 |
| --- | --- |
| 回测 | 首根 K 线之前，同步策略声明了基本面的品种，再装载数据 |
| 实盘与模拟盘启动 | 策略装载基本面之前先同步这些品种 |
| 实盘运行中 | 每个市场每天一次：当日最后一个交易时段收盘后 30 分钟（午间休市不算收盘；全天候市场为 00:00 UTC 后 30 分钟）同步，再刷新已装载的数据，其它进程写入的新报告也会被读到 |

同步是增量的：品种首次同步请求全部历史，之后只重新请求仍可能变化的报告期（财报为上次同步前 400 天，估值为 7 天），同一品种同一报表 20 小时内不重复请求。同步尽力而为，失败只记录日志并在下次重试，不会让运行失败。

以下情况不下载，只使用数据库中已有的数据：

- 命令带 `--net-off`；
- 回测配置了 `bt_no_kline_download: true`；
- 品种的行情场所不支持基本面。

### 手动下载

```shell
bot series fin-down --pairs 600519.SH,000001.SZ --statements income,valuation --since 20180101
```

| 参数 | 含义 |
| --- | --- |
| `--pairs` | 逗号分隔的品种；省略时使用配置的品种列表（`pairs` / `universe` / `pairlists`） |
| `--statements` | 逗号分隔的报表：`income`、`balance`、`cashflow`、`valuation`；省略为全部 |
| `--since` | 从未同步过的品种最早请求的报告期末；省略为数据源的全部历史 |
| `--force` | 忽略最小同步间隔，重新请求 |

命令别名为 `series sync-fin`。结束时先打印同步的品种数与没有基本面来源的品种数，再按报表打印 `requests`、`fetched`、`written`、`unchanged`、`restated`、`invalid`、`skipped`、`unsupported`、`failed`。带 `--net-off` 时命令报错 `fundamentals download: the network is disabled`；没有任何品种的行情场所支持基本面时报 `no data venue of the N symbols serves fundamentals`。

### 检查已入库的行

```shell
bot tool fin-rows --sid 123 --statement income --as-of-ms 1704067200000 --json
```

只读，连库但不启动运行时。一行是一个财期的一个发布版本，`published_ms` 即发布时间；`--as-of-ms T` 只返回 `published_ms <= T` 的行，即当时已知的数据，用它核对回测不会前视。重述表现为同一 `period_end_ms` 的更晚一行。`--pub-from-ms/--pub-to-ms` 按发布时间取 `[from, to)`，不能与 `--as-of-ms` 同用（报 `as_of cannot be combined with a publication window`）。其余参数与字段见[CLI JSON 契约](./cli_json.md#行情与参考数据读取)。

## 在策略中读取

在 `OnDataSubs` 中用 `strat.FinSub` 声明视图，回调里用 `s.Feeds().Fin(sub)` 读取。处理每根 K 线（或其它数据事件）之前，视图被推进到该事件的结束时间。它不需要注册数据源，不占预热，也不会每根 K 线查询数据库。

```go
var (
	income    = strat.FinSub(fin.FinIncome, "", "net_income", "revenue") // 最新已发布的报告
	ttm       = strat.FinSub(fin.FinIncome, fin.FinPeriodTTM, "revenue") // 滚动十二个月
	valuation = strat.FinSub(fin.FinValuation, "", "pe")                 // 日度估值
)

func GrowthValue(pol *config.RunPolicyConfig) *strat.TradeStrat {
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 30,
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
				return []*strat.DataSub{income, ttm, valuation}
			},
			OnBar: func(s *strat.StratJob) {
				fin, val := s.Feeds().Fin(income), s.Feeds().Fin(valuation)
				growth, pe := fin.YoYGrowth("net_income"), val.Float("pe")
				// 净利润同比增长超过 20%，市盈率低于 15，估值快照不超过 10 天
				if growth > 0.2 && pe > 0 && pe < 15 && val.Fresh(10*86400000) && s.Orders().Count(strat.Long) == 0 {
					s.Enter(strat.Long, strat.Tag("growth_value"))
				}
			},
		},
	}
}
```

### 声明

- `strat.FinSub(statement, period, fields...)`：`statement` 为 `fin.FinIncome`、`fin.FinBalance`、`fin.FinCashflow`、`fin.FinValuation`；`period` 为空表示默认视图，也可用 `fin.FinPeriodTTM`、`fin.FinPeriodAnnual`、`fin.FinPeriodQuarter`。`fields` 可以是标准字段，也可以是数据源提供的其它字段；不写时为该报表的全部标准字段。未知报表或该报表没有的视图会在声明时 panic。
- `s.Feeds().RefFin(symbol, statement, period, fields...)`：读同一场所其它品种的基本面，无需订阅它的 K 线，例如 `s.Feeds().RefFin("600519.SH", fin.FinIncome, "", "revenue")`。
- 同一报表的两个视图是两个订阅；视图只暴露自己声明的字段。

### FinView 方法

`s.Feeds().Fin(sub)` 返回 `*strat.FinView`，指针在任务生命周期内不变，可在 `OnStartUp` 中取一次保存。

| 方法 | 含义 |
| --- | --- |
| `OK()` | 当前是否已有发布的报告 |
| `Float(name)` | 当前报告的字段值 |
| `Prev(name)` / `YoY(name)` | 上一报告期 / 去年同期的值 |
| `Growth(name)` / `YoYGrowth(name)` | 环比 / 同比变化率，`(当前 - 基期) / abs(基期)` |
| `Lag(k, name)` | 往前第 k 个报告期的值（0 为当前，1 为上一期） |
| `Field(name)` | 字段下标，未声明的字段为 -1 |
| `At(idx)`、`PrevAt(idx)`、`YoYAt(idx)`、`GrowthAt(idx)`、`YoYGrowthAt(idx)`、`LagAt(k, idx)` | 按下标读取，适合高频调用 |
| `PeriodEnd()` / `PubMS()` | 当前报告的期末与发布时间（毫秒），没有报告时为 0 |
| `Period()` / `Currency()` | 当前报告的周期种类与报告币种 |
| `NowMS()` | 视图所处的时刻：正在处理的事件的结束时间 |
| `AgeMS(nowMS)` | 报告已发布多久，没有报告时为 -1 |
| `Fresh(maxAgeMS)` | 有报告且发布时间距当前事件不超过给定时长 |
| `Fields()` / `Data()` / `Instrument()` / `Timeline()` | 视图的字段列表、对应的 `DataFields`、读取的品种、读取的基本面时间线（未装载时为 nil） |

`Lag` 在 k 大于 1 时需要遍历已发布的行，不适合在很长的历史上逐根 K 线调用。

`s.Data(sub)` 返回同一份报告的 `DataFields`：除字段外还有 `period_end`、`period`、`currency`、`pub_ms`；`Series(name)` 是历次当前报告组成的序列。

### 没有数据时

- 没有任何报告的品种得到空视图，不是错误：`OK()` 为 `false`，数值方法返回 `NaN`，`PeriodEnd()` / `PubMS()` 为 0，`AgeMS` 为 -1，`Fresh` 为 `false`。
- `NaN` 与任何数比较都为 `false`，因此 `growth > 0.2 && pe < 15` 这类条件在缺数据时自然不成立，无需单独判空。
- 当前报告未披露某字段、缺少上一期或去年同期、增长率的基期为 0 时，对应方法同样返回 `NaN`。
- 停牌、退市或数据源停止更新的品种，最后一份报告会一直保持为当前报告，用 `Fresh(maxAgeMS)` 限制时效。
- 回测中基本面装载失败会终止回测；实盘记录错误并在下一个事件重试。

完整的股票示例见内置策略 `examples:quality_stock`，说明在[自定义策略](./strat_custom.md#multi_market)。

## 在选品中使用

`FundamentalFilter` 按基本面字段做区间过滤和排名，`MembershipFilter` 按指数成分、行业和标记过滤，二者都按刷新时刻取值：回测中某份报告在其发布时间之前不可见，某品种调入指数之前不属于该指数。

```yaml
markets:
  cn_stock:
    data: tushare
    asset: stock
    universe:
      index: 000300.SH
      filters:
        - name: MembershipFilter
          exclude: ["flag:risk_warning", "flag:suspended"]
        - name: FundamentalFilter
          statement: valuation
          field: market_cap
          min: 5000000000
          max_age: 10d
        - name: FundamentalFilter
          statement: income
          period: ttm
          field: net_income@yoy_growth
          min: 0.1
          sort: desc
          limit: 30
pairmgr:
  cron: "0 0 1 * * *"
```

`field` 可带派生视图 `@prev`、`@yoy`、`@growth`、`@yoy_growth`。没有可见报告、报告过旧、未披露该字段或无法计算增长率的品种属于“无可用值”，默认被剔除（`missing: keep` 保留）。全部参数见[品种过滤器](./pair_filters.md#fundamentalfilter)，品种池的写法见[品种池](./universe.md)。

选品使用的基本面需要已在库中：选品过滤器不触发下载，先用 `series fin-down` 下载。成分与标记分组用 `bot series ref-sync --groups index:000300.SH,flag:risk_warning` 同步。

## 在因子表达式中使用

因子引擎（`engine: factor`）的表达式直接引用报表字段，无需在 `bindings` 中声明，按决策时刻做同样的时点对齐：

| 写法 | 含义 |
| --- | --- |
| `fin_income.net_income` | 最新已发布报告的字段 |
| `fin_income.ttm.revenue` | 指定视图 |
| `fin_income.period_end` / `.pub_ms` / `.age_ms` | 当前报告的期末、发布时间、距决策时刻的毫秒数 |
| `fin.prev(x)`、`fin.yoy(x)`、`fin.growth(x)`、`fin.yoy_growth(x)` | 上一期、去年同期、环比、同比增长率 |
| `fin.asof(x, "120d")` | 陈旧上限，超过后无效 |

首份报告发布前、缺少基期、未披露或超过陈旧上限的值无效，不会被填零。完整语法与示例见[多因子与截面策略](./factor.md)。

## 限制

- 视图只暴露订阅声明的字段，不做报告币种折算。
- 数据源在同一发布时间下改动了已入库的内容（未标注日期的改动）时，改动按入库时刻追加为新版本，更早时刻的读取不变。
- `FundamentalFilter` 不做币种折算：同一市场混有不同报告币种的品种时，金额类字段按原值比较。
- 策略的估值视图从运行起点前 45 天读起：更早的快照不会作为当前报告出现。财报视图读入全部历史。
- 大品种池建议先用 `series fin-down` 下载，避免首次运行时逐品种同步。
