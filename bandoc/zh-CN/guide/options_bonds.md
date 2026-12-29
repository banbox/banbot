---
title: "期权与债券"
---

banbot 可以在**回测**中模拟场内期权与现券的交易：权利金与空头保证金、到期结算、应计利息与付息都由账户账本按品种规则处理。**实盘与实时模拟盘（`env: prod`、`env: test`、`env: dry_run`）支持单腿期权与债券**，同一套记账；多腿、组合保证金与反向期权不支持。本页说明哪些能用、哪些被拒绝以及如何配置。品种规则的通用说明见[交易规则](./trading_rules.md)，市场的写法见[多市场配置](./multi_market.md)。

## 支持范围

| 能力 | 回测 | 实盘 / 实时模拟盘 |
| --- | --- | --- |
| 期权买入（单腿） | 支持：全额支付权利金，无保证金 | 支持 |
| 期权卖出（单腿空头） | 支持：需要保证金模型和标的价格 | 支持：下单前按保证金准入，没有保证金模型以 `no_margin_model` 拒单 |
| 期权到期现金结算 | 支持 | 支持（本地排期，或以场所报告为准） |
| 实物交割期权 | 到期自动平仓或行权入标的（见下文） | 本地到期事件支持自动平仓与行权；场所到期入标的交割由场所快照（标的持仓变化 + 行权价现金）证明后入账，实盘应设 `exercise_policy: exercise`；提前行权/被指派不由快照解释，对账冻结并报类型化错误 |
| 多腿组合、组合保证金 | 不支持 | 不支持 |
| 反向（币本位）期权 | 不支持 | 不支持 |
| 债券买卖（净价 + 应计利息） | 支持，需要已入库的债券条款 | 支持：成交现金含应计利息（按 T+N 结算日计息，需要交易日历），`quote_mode: dirty` 时成本扣除应计 |
| 债券付息、到期兑付 | 支持 | 支持：登记日声明应收、付息日入账，到期按面值兑付 |
| 债券卖空 | 取决于规则 profile（`bond` 为不允许） | 同左 |

### 实盘上的期权与债券

- **归属**：多个策略持有同一合约时，每个事件按持有 lot 的数量比例分配，每一侧只舍入一次，余额单位按最大余数确定性分给 lot，无法解释的金额进入未分配余额；平仓类事件（到期平仓、兑付、行权）对每个 lot 精确。票息在登记日按持有人声明，付息日付给登记日持有人。
- **场所事实优先**：场所自行结算时，账户在对账前以场所快照所证明的金额，按与本地排期相同的确定事件 id 入账；之后到达的本地排期事件被识别为已完成，不会重复入账，先到的本地事件则使场所报告无需解释。可解释的：停机或运行期间场所已付的票息（账本最后切换日之后、尚未入账的付息日，金额须与持仓×每单位票息逐项相符）、债券到期兑付（含最后一期票息）、现金交割期权的到期（作废或能由现金还原为整 tick 内在价值）、实物交割期权的到期（作废，或标的持仓变化与行权价现金相符；场所不报告 fixing，取标的最近行情，不在价内则取价内一个 tick）。解释不了的情形（提前行权/被指派、数量只减少、多个期权合并差额、现金与上述不符）不入账，账户对账冻结并报类型化的现金/仓位不一致。
- **重启**：事件 id 确定、入账幂等；重启后未付的票息应收按付息日补排，停机期间的到期/付息按上述规则对账。
- **标的**：期权的标的由场所市场的 `underlying` 在同一场所解析为账户内的品种；场所没有列出该标的时，期权被类型化拒绝。
- **未经真实券商验证**：保证金公式、费用与应计口径只在夹具场所上验证。

实盘仍然按品种拒绝：多腿组合、组合保证金、反向期权，以及下列情形（均为类型化 `*ledger.UnsupportedError` 或明确错误；`UnsupportedError` 的完整文本是 `execution: <特性> is not supported (<品种>)`，下表给出特性部分）：

| 情形 | 错误文本 |
| --- | --- |
| 无法解析标的的期权 | `option without a resolved underlying instrument` |
| 没有交易日历的 T+N 债券 | `the trading calendar of a bond settling on T+N is unknown`（`ErrCalendarUnknown`） |
| 物理交割的期货合约（账本只做现金结算） | `physical delivery of a contract (the ledger settles contracts in cash)` |
| 结算币与账户结算币不同的品种 | `instrument settled in X on an account whose settlement currency is Y` |
| 品种所在市场没有下单场所（`broker`） | `market <标签> has no broker: <品种> can only be researched and backtested` |

实盘能力的完整列表见[实盘交易](./live_trading.md)。

## 期权

### 规则

期权规则在 profile 的 `kind: option` 条目中，内置的 `crypto` 与 `us_stock` 两个 profile 带有期权规则：

| 项 | `us_stock` | `crypto` |
| --- | --- | --- |
| 做空 | 允许 | 允许 |
| 数量步长 | 1 张，不限整手 | 来自场所 |
| 多头保证金 | 无，权利金全额支付（`margin.mode: rate`、`rate: 1`） | 同左 |
| 空头保证金模型 `margin.option` | `{rate: 0.2, floor: 0.1}` | `{rate: 0.2, floor: 0.1}` |
| 佣金 | 每张 0.65，单笔最低 1.00；另有按张的 FINRA TAF（见[交易规则](./trading_rules.md)） | 费率 0.0003（吃单与挂单） |
| 实物交割到期处理 `settlement.exercise_policy` | `auto_close` | 未设置（等同 `auto_close`） |

合约乘数、最小变动价位、行权方式（欧式 / 美式）、交割方式、行权价、到期日和标的来自场所的品种数据，不来自 profile。

加密期权的下单数量、持仓和价格都按一个标的单位计（BTC 期权的数量是 BTC 个数），合约乘数为 1。Binance 期权账户暂不支持查询余额，因此无法以它实盘或做账户体检。旧版本下载的 Binance DOGE、XRP 期权 K 线单位不同，需删除后重新下载。

:::caution[这些数值是近似]
`margin.option` 的 20% / 10% 取自美国股票期权的未备兑保证金公式，是券商实际要求的近似；用在加密货币期权上只是保守的占位，交易所按组合或自己的档位计算保证金。`us_stock` 的期权佣金是某券商的默认费率，`crypto` 的期权佣金在 profile 中标记为 UNVERIFIED，二者都不是交易所规则。场所自己报告的保证金金额与费率优先于这些默认值。用这些数值得到的回测结果不能当作实际保证金占用和成本。
:::

### 权利金与保证金

- **买入**：全额支付权利金（价格 × 数量 × 合约乘数）和手续费，不占用保证金。
- **卖出开仓**：每单位标的的保证金为

  `权利金 + max(rate × 标的价 − 虚值额, floor × 基数)`

  其中看涨期权的基数是标的价，看跌期权的基数是行权价。场所报告了每张合约的保证金金额时使用场所的金额。
- 既没有场所金额、profile 也没有声明 `margin.option` 时，空头订单以 `no_margin_model` 被拒绝，不会按零保证金放行。
- 声明了模型但取不到标的价格时，空头订单以 `underlying_unavailable` 被拒绝。标的需要在同一次回测中有行情。

拒单以 `EvtOrderRejected` 事件通知策略，`evt.Reject.Reason` 为上述代码。

### 到期与行权

| 交割方式 | 到期时账本的处理 |
| --- | --- |
| 现金交割（或交割方式未知） | 按标的在到期时的价格结算内在价值，持仓清零 |
| 实物交割，`exercise_policy: auto_close`（默认） | 不做实物交割：到期时以期权最近的价格平仓 |
| 实物交割，`exercise_policy: exercise` | 行权入标的：期权腿按内在价值了结，标的腿按行权价建仓。标的须已登记在同一账户、为全额支付的现货类品种且结算币相同；义务方需要卖空标的时，标的规则须允许做空。行权无法完成时回退为平仓 |

- 账本了结持仓时，策略的未平仓订单随之关闭：现金结算到期按内在价值（每份）、离场标签 `expiry`；物理交割期权自动平仓按期权最近价、标签 `expiry`；行权时期权腿按内在价值、标签 `exercise`（标的腿只在账户账本）；债券到期按兑付价（每 100 面值）、标签 `redeem`。
- 策略接口没有提前行权的入口：美式期权按到期收益估值，持有期间只能通过平仓了结。
- `exercise_policy` 是 profile 数据，内置 profile 中只有 `us_stock` 显式设置（`auto_close`）。

### 配置示例

期权市场用 `type: option`（或 `kind: option`）声明，并指定带有期权规则的 profile：

```yaml
markets:
  crypto:                # 标的所在的市场
    data: deribit
    type: spot
  crypto_option:
    data: deribit        # 只有行情场所：研究与回测
    profile: crypto      # 标签不是内置 profile 名时必须写
    type: option
base_currency: USD
wallet_amounts: {USD: 100000}
stake_amount: 1000
run_timeframes: [1h]
run_policy:
  - name: Demo
    markets: [crypto_option]
```

期权合约用 `pairs` 或品种池指定。

### 标的

期权的标的必须在证券主表中：场所给出的标的代码会解析为主表中的品种（`underlying_sid`）。解析不到时，回测账本注册该期权会失败，错误为 `option underlying "X" is not in the instrument catalog`。因此标的品种也要属于某个已配置的市场（如上例的 `crypto`）。

### 选择合约：`option_chain`

品种池的内置产出器 `option_chain` 给出某个标的在刷新时刻的期权链：只包含当时已上市且未到期的合约。

```yaml
universe:
  producer: option_chain
  args:
    underlying: AAPL
    min_days: 7          # 到期日在刷新时刻 7 天之后
    max_days: 45         # 到期日在刷新时刻 45 天之内
    moneyness_low: 0.9   # 行权价 / 标的价 的范围
    moneyness_high: 1.1
    right: call          # 可选：call 或 put
```

| 参数 | 含义 |
| --- | --- |
| `underlying` | 标的品种名，必填 |
| `min_days` / `max_days` | 到期日距刷新时刻的天数范围 |
| `strike_low` / `strike_high` | 行权价范围 |
| `moneyness_low` / `moneyness_high` | 行权价 / 标的价的范围。标的价取刷新时刻之前最后一根已收盘 K 线的收盘价 |
| `right` | `call` 或 `put` |
| `tf` | 读取标的价格的 K 线周期，默认 `1d` |

`underlying` 在该品种池所属的市场内解析，所以 `option_chain` 只适用于同时列出标的与其期权的市场（市场不能用 `kind: option` 把标的过滤掉）；其它情况下用 `pairs` 指定合约，或在策略中用 `s.Facts().OptionChain` 查询。`min_days`、`max_days`、`strike_*`、`moneyness_*` 须为非负数，上界不能低于下界，`right` 只能是 `call` 或 `put`，否则配置报错。用了行权价比例窗口却没有标的 K 线时报 `option_chain: no 1d bar of X before ... to place the moneyness window`。品种池的其它写法见[品种池](./universe.md)。

### 策略接口

下单与其它品种相同，使用 `Enter` / `Exit`。期权的条款与定价通过 `s.Facts().Option()` 读取：

```go
OnBar: func(s *strat.StratJob) {
	opt, ok := s.Facts().Option()
	if !ok {
		return // 当前品种不是期权
	}
	now := s.Env.TimeStop
	spot := 100.0 // 标的价格，由策略从标的行情取得
	price := s.Env.Close.Get(0)
	// 由期权价格反推隐含波动率，再算希腊字母；r 为连续复利无风险利率，q 为股息率
	iv, err := opt.ImpliedVol(price, spot, 0.03, 0, now)
	if err != nil {
		return
	}
	greeks := opt.Greeks(spot, iv, 0.03, 0, now)
	if opt.Years(now) > 7.0/365 && greeks.Delta < 0.3 && s.Orders().Count(strat.Long) == 0 {
		_ = s.Enter(strat.Long, strat.Tag("low_delta"))
	}
},
```

| 接口 | 含义 |
| --- | --- |
| `s.Facts().Option()` | 返回 `OptionFacts`：`Instrument`、`Underlying`、`Right`、`Strike`、`ExpiryMS`、`Multiplier`、`Exercise`、`Delivery` |
| `Years(atMS)` | 距到期的年数（ACT/365） |
| `Intrinsic(spot)` | 每单位标的的内在价值 |
| `Price(spot, vol, r, q, atMS)` | Black-Scholes-Merton 理论价，每单位标的；乘以 `Multiplier` 得到一张合约的权利金 |
| `Greeks(spot, vol, r, q, atMS)` | `Delta`、`Gamma`、`Vega`、`Theta`、`Rho` |
| `ImpliedVol(price, spot, r, q, atMS)` | 隐含波动率；价格超出无套利范围或已到期时返回错误 |
| `s.Facts().OptionChain(catalog.OptionChainQuery{...})` | 当前时刻的期权链，默认以本品种（或本期权的标的）为标的 |

`Vega` 与 `Rho` 的单位是每 1.00（即 100 个波动率点 / 100 个百分点），`Theta` 是每年。

## 债券

### 规则

| 项 | `bond` profile | `cn_stock` profile 中的 `asset: bond` |
| --- | --- | --- |
| 适用 | 经券商交易的现券（国债、公司债） | 沪深交易所上市的债券（含可转债） |
| 报价 | 面值的百分比 | 同左 |
| 合约乘数 | 0.01（数量为面值单位时） | 沿用 profile 默认 |
| 应计利息 `settlement.accrued` | `true`：净价报价，买方另付应计利息 | `true` |
| 卖出锁定 | T+0 | T+0 |
| 做空 | 不允许 | 沿用 profile 默认 |
| 数量 | 步长 1，不限整手 | 每手 10 张，最小变动价位 0.001 |
| 资金交收 | T+1，卖出所得可立即用于买入 | 沿用 profile 默认 |
| 保证金 | 全额（`margin.mode: cash`） | 沿用 profile 默认 |
| 佣金 | 成交额的 0.00002，单笔最低 5 | 成交额的 0.00005，无最低；无印花税与过户费 |

:::caution[这些数值是近似]
`bond` profile 的佣金是某一券商美国国债的默认费率（且按成交额计），公司债的实际费率更高；“数量为面值单位、乘数 0.01”是未核实的约定，按张计数的场所须由品种数据给出自己的乘数。`cn_stock` 的债券佣金、每手张数与最小变动价位同样在 profile 中标记为 UNVERIFIED。使用前请对照自己的券商与市场核对。
:::

### 报价、数量与应计利息

- **价格**是每 100 面值的价格（面值的百分比）。
- **数量单位**来自债券条款的 `qty_unit`：

| `qty_unit` | 数量的含义 | 合约乘数 |
| --- | --- | --- |
| `face` | 面值单位 | 0.01 |
| `bonds` | 张数 | 面值 / 100 |

  数据源没有声明时为空，按 profile 的面值约定处理。
- **净价交易**（`settlement.accrued: true`）：买入的现金流出 = 净价 × 数量 × 乘数 + 应计利息 + 手续费。应计利息按交收日计算，随持仓携带，卖出时按比例收回。
- **账户估值**：持仓市值与浮动盈亏按净价计算，应计利息单独列示，账户权益包含应计利息。
- **计息基准**来自债券条款：ACT/ACT、ACT/365、ACT/360 与 30/360 系列。零息与贴现债券没有应计利息。

### 付息与到期

回测账本按债券条款排定现金流：

- **付息**：付息日现金到账。收入 = 票息 − 买入时支付的应计利息。票息按数量归入持有该债券的未平仓订单的收益。
- **到期兑付**：到期日按面值 100 兑付，尚未收回的应计利息从已实现盈亏中扣除。兑付只在账户账本上结算，策略应在到期前自行平仓。

### 债券条款

债券的面值、票息率、付息频率、起息日、到期日、计息基准和数量单位存放在时序数据 `bond_info` 中，每只债券一行。回测账本注册债券时读取它，没有条款时该债券的订单失败，错误为 `bond terms of X are not stored: sync the bond_info series first`。条款由支持债券资料的行情场所提供，用 `bot series ref-sync --bonds` 同步：它对每个行情场所支持债券资料的市场，把目录里全部债券品种的条款写入 `bond_info`（场所符号取品种 `Symbol`，未知债券只让该项失败，20 小时内已同步的跳过，`--force` 强制重取）。库用户也可直接调用 `refdata.SyncBondInfo`。

债券 K 线存放在 `bar_bond_{周期}` 表中，除 OHLCV 外还有 `amount`、`pre_close`、`limit_up`、`limit_down`，以及可选的 `yield`（收盘时市场报出的到期收益率，小数）和 `accrued`（每 100 面值的应计利息）；数据源不提供时为空，复权不会缩放这两列。

### 配置示例

```yaml
markets:
  us_bond:
    data: ustreasury
    profile: bond
    asset: bond
    universe: {symbols: [91282CJZ5]}   # 行情场所列出的品种代码
base_currency: USD
wallet_amounts: {USD: 1000000}
stake_amount: 100000
run_timeframes: [1d]
run_policy:
  - name: Demo
    markets: [us_bond]
```

市场没有写 `broker`，只能研究与回测。`bond` profile 的交易时段是连续交易，时区为 `America/New_York`；日历与时段见[交易日历与时段](./calendar_sessions.md)。

### 策略接口

```go
OnBar: func(s *strat.StratJob) {
	bond, ok, err := s.Facts().Bond()
	if err != nil || !ok {
		return // 不是债券，或条款尚未入库
	}
	now := s.Env.TimeStop
	clean := s.Env.Close.Get(0) // 每 100 面值的净价
	ytm, err := bond.Yield(clean, now)
	if err != nil {
		return
	}
	if ytm > 0.045 && bond.ModifiedDuration(ytm, now) < 8 && s.Orders().Count(strat.Long) == 0 {
		_ = s.Enter(strat.Long, strat.Tag("high_yield"))
	}
},
```

| 接口 | 含义 |
| --- | --- |
| `s.Facts().Bond()` | 返回 `*strat.BondView`；品种不是债券或条款未入库时 `ok` 为 `false` |
| `AccruedPct(atMS)` | 每 100 面值的应计利息 |
| `Yield(clean, atMS)` | 净价对应的到期收益率（小数，按付息频率复利） |
| `CleanPrice(yield, atMS)` | 收益率对应的净价 |
| `ModifiedDuration(yield, atMS)` / `Convexity(yield, atMS)` | 修正久期与凸性 |
| `YearsToMaturity(atMS)` | 距到期的年数（ACT/365） |
| `CarryPct(atMS, days)` | 持有若干自然日的利息收入（每 100 面值）：期间应计加期间付息 |
| `s.Facts().YieldCurve(ins, atMS)` | 读取收益率曲线，`curve.AtTenor("7Y")`、`curve.At(years)` 按期限线性插值 |

收益率曲线是自定义品种 `refdata.YieldCurveInstrument(source, curve, currency)` 的时序数据，用 `bot series ref-sync --curves ustreasury:par:USD` 同步。

## 定价函数

`pricing` 包提供上述接口背后的纯函数，也可以在策略中直接调用：

| 内容 | 函数 |
| --- | --- |
| 欧式期权 | `BSM`、`Black76`、`BSMGreeks`、`Black76Greeks`、`ImpliedVolBSM`、`ImpliedVolBlack76`、`Intrinsic` |
| 债券 | `Bond` 的应计利息、净价与收益率互算、久期与凸性；贴现债券 `BillPriceFromDiscount`、`BillYieldFromPrice`、`BillEquivalentYield` |
| 收益率曲线 | `NewCurve`、`Curve.At`、`Curve.AtTenor`、`BondSpread`、`ParseTenor` |
| 计息基准 | `ParseDayCount`、`DaysBetween`、`YearFraction` |

范围限制：票息日程从到期日向前规则生成，不支持首期或末期不规则票息；不含浮动利率债、通胀挂钩债、含权债与可转债定价；期权只有欧式解析解，没有美式期权定价与波动率曲面。

## 限制

- 期权与债券的条款来自行情场所的品种数据，场所没有提供的条款（行权方式、交割方式、`qty_unit`）按“未知”处理，不做假设。
- 期权回测需要期权合约自己的 K 线和标的的 K 线；框架不用定价模型合成期权价格。
- 因子引擎只在历史事件回放（`trade --dry-run`）中支持显式声明的现金欧式期权（`valuation: cash_european_option`）；权重回放拒绝它，报 `runner: cash options require Events paper accounting; Weights and live Trade unsupported`；因子实盘同样拒绝，报 `runner: live cash options require a venue-specific exercise and settlement adapter`。运行方式见[共享账户与 Hub](./execution.md)。
