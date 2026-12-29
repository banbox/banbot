---
title: "交易规则"
---

不同市场的下单规则差别很大：A 股 T+1、100 股一手、有涨跌停和印花税；美股可以买 1 股；期货按张交易并区分平今平昨。banbot 把这些差异做成数据：每个品种解析出一个规则集，下单数量规整、可否做空、可卖数量、费用和保证金都由它回答，策略代码不需要写市场分支。本页说明内置规则 profile 的内容、规则如何分层、被拒订单如何反馈，以及能调整什么。

## 规则从哪里来

一个品种的规则集由两部分合成：

- **规则 profile**：按市场给出的默认规则（YAML，随程序内嵌）。市场通过 `markets.<标签>.profile` 选用，标签本身是 profile 名时可省略，见[多市场配置](./multi_market.md)。
- **品种事实**：行情场所在品种元数据中报告的数值，如每手股数、最小变动价位、合约乘数、所属板块的涨跌幅、保证金率、费率表。它们随证券主表保存。

profile 只是兜底：场所报告了的事实优先于 profile 的默认值。内置 profile 中有一部分数值是常见券商的默认值而非交易所规则（主要是佣金），应按自己的券商核对。

## 内置 profile

| profile | 适用 | 时区 | 可卖锁定 | 做空 | 涨跌停 | 保证金 | 持仓模式 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `crypto` | 加密货币现货、永续、交割合约、期权 | UTC | T+0 | 现货不可；合约与期权可以 | 无 | 现货全额；合约 `leverage`（杠杆可选） | 净持仓 |
| `us_stock` | 美股与 ETF（现金账户） | America/New_York | T+0 | 不可 | 无 | 全额 | 净持仓 |
| `hk_stock` | 港股与 ETF | Asia/Hong_Kong | T+0 | 不可 | 无 | 全额 | 净持仓 |
| `cn_stock` | A 股、ETF、交易所债券 | Asia/Shanghai | T+1（交易所债券 T+0） | 不可 | 封板不成交 | 全额 | 净持仓 |
| `cn_future` | 国内商品与金融期货 | Asia/Shanghai | T+0 | 可以 | 封板不成交（行情带涨跌停价，或场所报告涨跌幅百分比且行带 `pre_settle` 时按 `pre_settle×(1±百分比)` 推算） | 固定保证金率 12%，维持保证金＝初始（权益低于占用保证金即强平） | 双向持仓 |
| `us_future` | 美国期货 | America/Chicago | T+0 | 可以 | 行情带涨跌停价时封板不成交（美国期货没有涨跌幅百分比数据，无价格列即不触发） | 固定保证金率 10%，维持保证金只取场所事实（无数据则不强平） | 净持仓 |
| `forex` | 保证金外汇与 CFD | America/New_York | T+0 | 可以 | 无 | 固定保证金率 3.33%（CFD 5%） | 净持仓 |
| `bond` | 经券商交易的现券 | America/New_York | T+0 | 不可 | 无 | 全额 | 净持仓 |

### 数量与价格

| profile | 买入数量 | 卖出零股 | 最小变动价位 |
| --- | --- | --- | --- |
| `crypto` | 场所的数量步长、最小数量与最小名义金额 | 按数量步长 | 场所给出 |
| `us_stock` | 任意整数股（步长 1） | 按数量步长 | 1 美元以下 0.0001，1 美元及以上 0.01 |
| `hk_stock` | 每手股数由场所给出；未给出时只取整到 1 股 | 只有一次卖出全部可卖量时可带零股 | 股票分段价位表（2026-08-03 第二阶段后）：0.25 以下 0.001，10 以下 0.005，20 以下 0.01，50 以下 0.02，100 以下 0.05，200 以下 0.1，500 以下 0.2，1000 以下 0.5，2000 以下 1，5000 以下 2，其上 5；ETF 用 Part D 表：1 以下 0.001，5 以下 0.002，10 以下 0.005，20 以下 0.01，100 以下 0.02，200 以下 0.05，500 以下 0.1，1000 以下 0.2，2000 以下 0.5，其上 1 |
| `cn_stock` | 100 股的整数倍（科创板、北交所等板块的起买量与递增量由场所给出） | 只有一次卖出全部可卖量时可带零股 | 0.01；ETF 0.001；交易所债券每手 10 张、0.001 |
| `cn_future` | 1 手起，整数手 | 不允许 | 场所给出 |
| `us_future` | 1 张起，整数张 | 不允许 | 场所给出 |
| `forex` | 场所的数量步长 | 按数量步长 | 场所给出 |
| `bond` | 步长 1（面值单位，价格为面值百分比，乘数 0.01） | 按数量步长 | 场所给出 |

### 费用

费用按组件逐笔计算，每个组件有自己的计费基础、方向、每单最低/封顶和生效日期。下表是 profile 的默认值。

| profile | 组件 |
| --- | --- |
| `crypto` | 现货佣金：吃单 0.1%、挂单 0.1%，以计价币记账。永续/交割合约：吃单 0.05%、挂单 0.02%；默认杠杆 1，最大杠杆 20，维持保证金率 0.5%；永续有资金费。期权：0.03% |
| `us_stock` | 佣金：每股 0.005 美元，每单最低 1 美元，封顶为成交额的 1%。SEC 费（仅卖出，按成交额）：2024-05-22 起 0.00278%，2025-05-14 起 0，2026-04-04 起 0.00206%。FINRA TAF（仅卖出，按股）：每股 0.000166 美元、每笔封顶 8.30 美元；2026-01-01 起 0.000195 美元、封顶 9.79 美元；2026-10-01 至 2026-12-31 暂停（0），2027-01-01 恢复。期权：佣金每张 0.65 美元、每单最低 1 美元；TAF 每张 0.00279 美元（2026-01-01 起 0.00329，同样暂停至 2026 年底），无单笔封顶 |
| `hk_stock` | 佣金 0.03%，每单最低 3 港元。印花税（双边，向上取整到元）：0.1%（2021-08-01 至 2023-11-16 为 0.13%），ETF 免。交易费 0.00565%（2023-01-01 起）。证监会征费 0.0027%。会财局征费 0.00015%（2022-01-01 起）。结算费 0.0042%（2025-06-30 起；此前 0.002%，最低 2、最高 100 港元） |
| `cn_stock` | 佣金 0.025%，每单最低 5 元。印花税（仅卖出）0.05%（2023-08-28 之前 0.1%）。过户费（双边）0.001%（2022-04-29 之前 0.002%）。ETF 免印花税与过户费；交易所债券佣金 0.005%、无最低，免印花税与过户费 |
| `cn_future` | 佣金：成交额的 0.01%（开平相同）。示例品种：`IF`/`IH` 乘数 300、`IC`/`IM` 乘数 200，0.0023%，平今 0.023%；`rb` 乘数 10，0.01% |
| `us_future` | 每张：佣金 0.85 美元、交易所费 1.38 美元、NFA 费 0.02 美元（2026-07-01 至 2027-06-30 为 0.01 美元）。微型股指（`MES`/`MNQ`/`M2K`/`MYM`）：佣金 0.25、交易所费 0.35 美元 |
| `forex` | 无佣金组件（点差定价）；有隔夜掉期。CFD 另有除息现金调整 |
| `bond` | 佣金：成交额的 0.002%，每单最低 5 美元；买方另付应计利息 |

例：按 `cn_stock` 的现行费率，以 1500 元买入 100 股（成交额 150000 元）的费用是佣金 37.50 + 过户费 1.50 = 39.00 元；同价卖出再加印花税 75.00，共 114.00 元。

每单最低与封顶按订单只收一次：部分成交时逐笔补齐到整单应收金额。带生效日期的费率按成交时间取值，所以回测跨越费率调整日时前后使用不同费率。费用带生效日期；手数、步长、最小数量与最小成交额等场所事实按品种的历史版本取值（见下文“历史规则版本”）；价位表、T+N 与结算周期不分历史时期。

### 结算与持仓

| profile | 资金交收 | 其他 |
| --- | --- | --- |
| `crypto` | T+0 | 永续有资金费 |
| `us_stock` | T+1，卖出所得当日可再买入 | 分红；盘前、盘后、夜盘时段默认不接受订单 |
| `hk_stock` | T+2，卖出所得当日可再买入 | 分红；盘前、盘后、夜盘时段默认不接受订单 |
| `cn_stock` | T+1 可取，卖出所得当日可再买入 | 分红；开盘与收盘集合竞价为竞价模式 |
| `cn_future` | T+0，逐日盯市 | 平仓方式兜底为单一平仓标志（今/昨仓消耗顺序未知）；需要平今指令的交易所由场所报告 |
| `us_future` | T+0，逐日盯市 | |
| `forex` | T+0 | 隔夜掉期 |
| `bond` | T+1 | 应计利息 |

公司行为（分红、拆股）与复权见[公司行为](./corp_actions.md)、[复权](./adjustment.md)；期货换月见[连续合约](./continuous_futures.md)；期权保证金、行权与债券票息见[期权与债券](./options_bonds.md)。

## 规则如何分层

一个品种的规则集按以下顺序合并，后者覆盖前者：

1. profile 的 `default`；
2. 类别规则：按 `asset`、`scope`（上市交易所）、`kind`、`inverse` 匹配，匹配字段越多越靠后；
3. 产品规则：按 `product`（交易所写法的品种根，如 `IF`、`rb`）匹配；
4. 场所报告的品种事实（手数、价位、T+N、可否做空、涨跌停、平仓方式、结算周期、费用、保证金、乘数）；
5. 品种规则：按 `symbol` 匹配；
6. 市场的类别补丁（`markets.<标签>.rules.class`）；
7. 品种自带的规则补丁（证券主表的 `rule_overrides`）；
8. 市场的品种补丁（`markets.<标签>.rules.symbols.<品种>`）。

第 6 至 8 层是补丁层，回测、`s.Facts().Rules()` 与 Hub 执行（实盘与 `dry_run` 的共享账户）使用同一顺序。

合并细节：

- 映射逐键合并，只需写要改的键。
- `fees` 按组件 `name` 合并：可以只改某个组件的某个字段；`disabled: true` 移除继承来的组件。
- `ticks`、`tiers`、`schedule`、`offsets` 这类列表整体替换。
- 场所给出的费用组件取代 profile 中同类型的组件，其他类型的组件保留。例如场所报告了交易所手续费时，profile 的券商佣金与税费照收。
- 场所报告的 maker/taker 费率取代佣金组件的全部计价。加密货币场所的费率可在 `venues.<场所 id>.fees` 配置（见[配置](./configuration.md)）。
- 未知的键、未知的枚举值在加载时报错，不会被忽略。

## 策略里看到的规则

`s.Facts().Rules()` 返回当前品种规则集的只读要点，策略据此适配，数量规整、取整与准入由框架完成：

| 字段 | 含义 |
| --- | --- |
| `Known` | 品种是否有规则集；为 `false` 时其余字段是中性值 |
| `ShortAllowed` | 能否开空 |
| `SellLockDays` | T+N 的 N：买入的数量 N 个交易日后可卖，0 为当日 |
| `Lot`、`QtyStep`、`MinQty`、`MinNotional`、`Tick` | 数量与价格网格 |
| `Multiplier`、`Inverse`、`Fractional` | 合约乘数、是否反向合约、是否可交易碎股 |
| `AdjustableLeverage`、`MaxLeverage` | 杠杆是否由下单方选择；最大杠杆（0 为未知） |
| `PriceLimit`、`LimitUpPct`、`LimitDownPct` | 是否有涨跌停封板；常规涨跌幅（0 为未知） |

加密货币现货与线性合约（OKX、Gate、MEXC 等按“张”交易的场所也一样）的下单数量、成交与持仓数量都是基础币数量，`Multiplier`（显式声明品种时的 `contract_size`）为 1，不需要自己按张面值换算；反向合约的数量是张数，期货等按手计价的品种数量是手数。

若升级前已在 OKX、Gate、MEXC、HTX、KuCoin 等张面值不为 1 的场所用本框架实盘过线性合约：旧版本把张面值重复计算了一次，发出的下单数量是应有值的 1/张面值 倍（BTC、ETH 偏大数十到上万倍，张面值大于 1 的品种偏小），账面金额也按同一口径记录，看起来与策略设定一致。新版本启动时会拒绝这样的账户执行库（含尚未成交的目标与挂起的开仓），按以下步骤处理：

1. 停止机器人与 Hub；
2. 登录场所，撤销全部挂单（含条件单），按场所显示的实际数量平仓，并以场所账单核对盈亏与手续费；
3. 删除账户的执行库：Hub 账户删除整个账户目录 `<数据目录>/execution/<启动报错给出的目录>/`，内嵌账户删除报错给出的库文件；旧库中的策略资金归属随之清空，按当前实际余额重新声明资本；
4. 若配置里显式声明了 `execution.instruments`，把线性合约的 `contract_size` 改为 `1`；
5. Hub 与所有机器人一起升级后启动，先用小资金核对场所上的实际下单数量。

**期权旧数据需要自行检查，启动时不会拦截**：在 banexg v1.0.3 之前的版本上，OKX 等按“张”记数量的场所，期权账本里的数量、步长和金额都是按张记录的，账本里的合约面值同样是 1，程序无法可靠地区分新旧数据。如果你在这类场所用旧版本实盘或对接过真实账户交易过期权（账户执行库里有该场所的期权订单或持仓，包括已平仓的历史记录且该合约尚未到期），请在升级后第一次启动前按上面第 1～3 步处理（撤单、在场所平仓、删除账户执行库），再启动。特征：账本里同一期权的持仓数量是场所显示数量的整数倍（例如 100 倍），或账户因现金差异被冻结。只用过回测、模拟账户或没有交易过期权的，不需要处理。

单笔金额是基准货币金额，框架按汇率、乘数、保证金和手数换算数量；最小下单量由规则集决定，没有全局最小金额。可卖数量从 `s.Facts().Exposure()` 读取：`Long.Sellable` 已扣除 T+N 锁定与挂单占用。写法见[跨市场通用策略](./strat_custom.md#multi_market)。

## 被拒的订单

规则不允许的入场或出场不会让 `Enter`/`Exit` 返回错误（只有请求本身格式错误才返回错误），而是以 `strat.EvtOrderRejected` 事件投递给 `TradeStrat.OnEvent`，并按原因计数，回测报告的 `rejectCounts` 给出各原因的次数（见[报表](./reports.md)）。预热期间不下单，也没有拒单。

```go
OnEvent: func(s *strat.StratJob, evt *strat.Event) {
	if evt.Kind != strat.EvtOrderRejected {
		return
	}
	rej := evt.Reject
	// rej.Reason 原因码；rej.Enter 为 true 是入场被拒，false 是出场被拒
	log.Warn("order rejected", zap.String("reason", rej.Reason), zap.Bool("enter", rej.Enter),
		zap.String("tag", rej.Tag), zap.Float64("qty", rej.Qty), zap.Float64("price", rej.Price))
},
```

`evt.Reject` 的字段：`Reason`、`Enter`、`Short`、`Tag`、`OrderID`（请求在生成订单前被拒时为 0）、`Cost`（基准货币金额）、`Qty`、`Price`、`Msg`。

原因码是封闭列表（规则集的 11 个原因，加上换算、资金、账本准入与换月的原因码），含义见[报告 · 拒单统计](./reports.md#rejects)，它也是 `rejectCounts` 的键的唯一说明。典型场景：`no_short`（现货、现金账户的股票卖出开仓）、`not_sellable`（A 股当日买入当日卖出）、`below_lot`（金额买不起 100 股）、`below_min_notional`（加密货币的最小名义金额）、`suspended`（行情中的当日停牌状态）。

规则检查在回测中由账户账本执行，在 `dry_run` 中由 Hub 准入执行（做空、手数、可卖量等；`dry_run` 的纸面成交与回测使用同一套时段、竞价、涨跌停与停牌守卫，见[模拟盘能力矩阵](./paper_matrix.md)）；真实账户没有本地账本，`Enter` 仍按规则集检查能否做空，其余以场所的实际回报为准。被拒的平仓不会自动重试：按状态写退出条件（如"快线在慢线下方且仍有多单就平仓"），下一根 bar 会再次尝试，A 股 T+1 锁定的部分因此顺延到次日卖出。

## 调整规则

内置 profile 的数值不一定符合你的券商与账户。按影响范围从大到小，现有的调整手段如下。

### 换用另一个内置 profile

`markets.<标签>.profile` 只接受内置 profile 名（`bond`、`cn_future`、`cn_stock`、`crypto`、`forex`、`hk_stock`、`us_future`、`us_stock`），其他名字在加载配置时报 `unknown rule profile`。配置文件里没有加载自定义 profile YAML 的键；只改个别数值时用下一节的 `markets.<标签>.rules`。

### 在配置中覆盖规则：`markets.<标签>.rules`

`rules` 为一个市场写规则补丁，补丁的写法与 profile 中 `set` 相同（`tradability`、`sizing`、`fees`、`margin`、`settlement`、`position`、`multiplier`），只需写要改的键：

```yaml
markets:
  cn_stock:
    data: tushare
    rules:
      class: {sizing: {lot: 200}}                              # 该市场的每个品种
      symbols:
        "600519": {tradability: {short_allowed: true}}         # 只对这个品种，优先于 class
```

- `class`：对市场内所有品种生效的补丁。
- `symbols`：品种代码（场所列出的品种名，即 profile 规则 `match.symbol` 的写法，区分大小写）到补丁的映射，每个补丁必须非空。
- 优先级：profile 与场所事实 < `class` < 证券主表 `rule_overrides` < `symbols`。
- 回测、`s.Facts().Rules()` 与 Hub 执行使用同一套规则：Hub 的机器人把合并后的补丁随品种市场信息发给宿主，宿主按同一补丁重新推导。
- 补丁里的未知规则键、非法取值、`rules` 下除 `class`/`symbols` 以外的键、空的品种补丁，都在加载配置时报错。

### 让场所事实生效

场所报告的品种事实优先于 profile，所以最直接的做法是使用能报告这些事实的场所，并同步证券主表。加密货币场所的 maker/taker 费率在 `venues.<场所 id>.fees` 配置：

```yaml
venues:
  binance:
    fees:
      linear: {taker: 0.0004, maker: 0.0002}
```

可调杠杆的品种（`s.Facts().Rules().AdjustableLeverage`）使用根配置的 `leverage` 或 `strat.Leverage`；其余品种忽略杠杆设置。

### 单个品种的规则补丁

证券主表的 `rule_overrides` 列保存品种自带的规则补丁，位于所有规则层之上，场所同步时会保留它。内容是一段 YAML 或 JSON 的规则片段，与 profile 中 `set` 的写法相同，例如把每手改为 200 股并取消印花税：

```yaml
{sizing: {lot: 200}, fees: [{name: stamp_duty, disabled: true}]}
```

限制：

- banbot 没有提供写入 `rule_overrides` 的命令或界面，它是证券主表中的一个存储字段；用配置覆盖请用上一节的 `markets.<标签>.rules`。
- 它在通过品种目录解析规则的路径上生效：`s.Facts().Rules()` 与回测的账户账本。Hub 执行路径按场所元数据与内置 profile 推导品种规则，只应用配置里的 `markets.<标签>.rules`，不读取这一存储列。
- 补丁里的未知键会使该品种的规则集解析失败。

### 在嵌入式程序中叠加 profile

把 banbot 作为库使用、自己组装运行时的 Go 程序，可以给品种目录换一个加载了用户 YAML 的解析器。YAML 有两种形式。

与内置 profile **同名**即叠加：`default` 合并到原有默认值之上，`rules` 追加在原有规则之后（同等匹配程度时后写的生效）。

```yaml
# 叠加内置 cn_stock：券商佣金万一、无最低；单独设定一个品种
name: cn_stock
default:
  fees:
    - {name: commission, rate: 0.0001, min: 0}
rules:
  - match: {symbol: 600519.SH}
    set:
      sizing:
        lot: 100
        tick: 0.01
      tradability:
        limit_up_pct: 0.1
        limit_down_pct: 0.1
```

带 `extends` 则以基础 profile 的副本为起点定义一个**新** profile：

```yaml
# 由 us_stock 派生：Regulation T 保证金账户，可做空，零佣金
name: us_margin
extends: us_stock
default:
  tradability:
    short_allowed: true
  margin:
    mode: rate
    rate: 0.5
  fees:
    - {name: commission, rate: 0, min: 0}
```

加载方式（`profile` 即 `github.com/banbox/banbot/market/rule/profile`，YAML 解码只在该包；它和 `catalog.Catalog` 不在[稳定的 import 集合](./strat_custom.md#sdk_imports)内，没有兼容承诺）：

```go
resolver, err := profile.NewResolver() // 含全部内置 profile 的独立解析器
if err != nil {
	return err
}
if err = profile.Load(resolver, overlayYAML); err != nil { // 同名叠加或 extends 派生
	return err
}
catalog.SetRuleProfiles(resolver, nil) // catalog 是运行时的 *catalog.Catalog
```

注意：

- 必须用 `profile.NewResolver()` 新建解析器；`catalog.EmbeddedRuleResolver()` 是进程内共享的，不要向它 `Load`。
- `SetRuleProfiles` 的第二个参数决定品种使用哪个 profile，传 `nil` 保持"取品种所属市场的 `profile`"。由于配置只接受内置 profile 名，`extends` 派生的新 profile 只能通过自己传入的选择函数使用；同名叠加不受此限制。
- 这只影响通过品种目录解析规则的路径。

### profile YAML 的键

| 键 | 内容 |
| --- | --- |
| `name`、`extends`、`desc`、`timezone` | profile 名、基础 profile、说明、费率生效日期所用时区 |
| `default` | 默认规则体 |
| `rules[].match` | `symbol`、`product`、`asset`、`scope`、`kind`（单值或列表）与 `inverse`；写出的字段都必须命中，至少写一个 |
| `rules[].set` | 命中时叠加的规则体 |

规则体的键：

| 键 | 内容 |
| --- | --- |
| `multiplier` | 合约乘数兜底，默认 1 |
| `tradability` | `sell_lock_days`、`short_allowed`、`price_limit`（`none`/`lock`）、`limit_up_pct`、`limit_down_pct`、`sessions`（时段类型到 `continuous`/`auction`/`closed`，`default` 兜底） |
| `sizing` | `lot`、`qty_step`、`fractional`、`odd_lot`（`none`/`close_all`/`sell`/`any`）、`min_buy_qty`、`buy_qty_step`、`min_qty`、`max_qty`、`min_notional`、`tick`、`ticks`（`{upto, tick}` 列表，最后一档 `upto: 0`） |
| `fees` | 组件列表：`name`、`type`（`commission`/`tax`/`transfer`/`exchange`/`regulatory`/`clearing`/`other`）、`basis`（`notional` 按金额/`unit` 按数量/`contract` 按张/`flat` 每单固定）、`rate`、`maker`、`close`、`close_today`、`rate_from`、`side`（`buy`/`sell`）、`offsets`、`min`、`max`、`max_rate`、`round`、`round_mode`、`currency`、`schedule`（`{from, rate, ...}`）、`disabled`。一个规则集最多 8 个组件 |
| `margin` | `mode`（`cash` 全额/`rate` 固定保证金率/`leverage` 下单方选杠杆）、`rate`、`maint`、`maint_is_init`（未声明维持保证金时维持＝初始）、`rate_short`、`maint_short`、`amount`、`amount_short`、`maint_amount`、`maint_amount_short`、`leverage`、`max_leverage`、`tiers`、`option`（`{rate, floor}`） |
| `settlement` | `cash_days`、`cash_reuse`、`daily_mark`、`funding`、`swap`、`dividend`、`accrued`、`delivery`（`cash`/`physical`）、`exercise_policy`（`auto_close`/`exercise`）、`coupon_record_days` |
| `position` | `mode`（`net`/`hedge`）、`cover`（`none`/`close_today`/`yesterday_first`/`today_first`/`close`） |

## 历史规则版本

品种主表为每个品种保存带生效时间的版本。回测加载后，每根 bar 的准入（最小数量、最小成交额、数量步长、价位）、定量与手续费使用该 bar 时间生效的版本，`s.Facts().Rules()` 同样返回当前 bar 时间的规则；实盘用当前规则。若配置了 `venues.<v>.market_snapshot`（静态历史市场表），则不启用历史版本。

版本来源：

- 实盘与爬虫同步：场所事实（含最小成交额、数量步长、杠杆、费率）一有变化就写一个带日期的新版本。
- 导入：banexg 与交易所接口只提供当前市场表，没有历史规则，更早的版本需要自行提供。`banbot instrument import-rules --in rules.yml` 导入文件（`--dry-run` 只检查）。生效时间必须早于该品种当前已存版本；未写的事实继承前一版本。

```yaml
venue: binance
rules:
  - {symbol: "BTC/USDT:USDT", from: 2022-01-01, min_notional: 5, min_qty: 0.001, qty_step: 0.001, tick: 0.1}
  - {symbol: "BTC/USDT:USDT", from: 2023-06-01, min_notional: 100}
```

CSV 等价：表头含 `symbol`、`from`（日期、RFC3339 或 epoch 秒/毫秒）、可选 `venue`，以及 `tick`、`lot`、`qty_step`、`min_qty`、`max_qty`、`min_notional`、`min_buy_qty`、`buy_qty_step`、`multiplier`、`margin_rate`、`max_leverage`、`maker`、`taker` 中的任意列。

最早版本之前的时点由 `bt_rules_before_first` 决定：`relaxed`（默认）保留步长与价位取整，去掉最小数量与最小成交额（或用 `bt_rules_floor_qty`、`bt_rules_floor_notional` 作下限），避免把今天才有的更严最小下单额用于历史；`earliest` 沿用最早版本，更接近今天的真实约束。

## 规则值的来源与核实状态

profile 中的数值分三类，核对日期 2026-12-12：

- **强制值**（交易所或监管机构规定，带生效日期，已对照官方文件核实）：美国 SEC 第 31 条费与 FINRA TAF（股票按股、期权按张，含 2026 年第四季度暂停）、NFA 评估费、Regulation NMS 价位、美股 T+1；港股价位表（股票 Part A，含 2025-08-04 与 2026-08-03 两阶段降幅；ETF Part D）、印花税、交易费、证监会与会财局征费、结算费；A 股印花税（2023-08-28 减半）、过户费（2022-04-29 减半）、经手费、买入 100 股整数倍与科创板 200 股起买、主板与科创板涨跌幅、ETF 价位 0.001；中金所股指期货与上期所螺纹钢的交易所手续费；ESMA 零售杠杆上限；美股上市股票期权空头保证金公式（20%/10%）。
- **默认值**（券商或场所协商值，仅为起点）：各市场佣金（A 股 0.025% 最低 5 元，港股 0.03% 最低 3 港元，美股每股 0.005 美元，美股期权每张 0.65 美元，美国期货每张 0.85 美元，债券 0.002%）、加密货币费率。其中美股、美股期权、美国期货的数值核对自 IBKR 公开价目，加密现货核对自 Binance；它们都不是交易所规则。覆盖方法：`markets.<标签>.rules`（见“调整规则”），或场所费用表。
- **未核实**（未取得官方原文，只是占位）：港股佣金、国内期货兜底佣金与保证金率、CME 交易所费与微型合约费用、美国期货保证金率、美国零售外汇保证金（NFA 2%/5%）、加密合约费率与杠杆/维持保证金、债券佣金与国债报价约定、交易所债券与可转债的手数/价位、创业板与北交所的涨跌幅与新股规则、证监会监管费与佣金上限、2023 年之前的美股监管费与 2024 年之前的 TAF。

A 股按板块区分的事实（涨跌幅 10%/20%/30%、科创板起买 200 股后 1 股递增、北交所 100 股后 1 股递增、新股前 5 个交易日不设涨跌幅、ST 股涨跌幅——主板自 2026-07-06 由 5% 改为 10%）、ETF 的 T+0（债券、黄金、跨境、货币 ETF）与港股每手股数、美股碎股，都属于场所事实，由场所元数据提供，profile 只保留主板兜底值。完整的值-来源-生效日期表见开发文档 `doc/project/10_rule.md` “来源表”。

## 限制

- 费用带生效日期；手数、步长、最小数量与最小成交额等落库事实可有历史版本，T+N 与结算周期不分历史时期；没有历史版本的较早区间使用 `bt_rules_before_first` 的规则（见“历史规则版本”）。
- 当日的涨跌停价优先来自行情数据的 `limit_up`/`limit_down` 列；行情行没有某一侧时，若规则集带涨跌幅百分比且该行带参考价（期货 `pre_settle`，股票 `pre_close`），按 `参考价×(1±百分比)` 推算并取整到最近的最小变动价位。没有百分比或参考价则该侧未知，不会虚构价格（美国期货目前属于这种数据缺口）。
- 国内期货兜底的平仓方式是单一平仓标志，今/昨仓的拆分与平今费用只能估计；实盘以场所回报的持仓与费用为准。
- 分档保证金按整笔名义价值所在档位取单一费率，不做分段累进。
- 保证金金额与场所费用的币种不做折算，按结算币理解。
- profile 中标注为券商默认值或未核实的数值（佣金、期货保证金率、外汇保证金率等）只是起点，实际成本以券商为准；分类见“规则值的来源与核实状态”。
