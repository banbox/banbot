# rule 模块：数据驱动的市场规则

> 基准：当前工作区源码（`rule/`）。纯包：只依赖标准库与 `gopkg.in/yaml.v3`，不依赖任何 banbot 包与 banexg，可独立编译与测试（`go test ./rule/...`）。

## 定位与职责

- 为每个品种解析出一个不可变的 `RuleSet`，回答下单规整、可交易性、费用、保证金、平仓拆分这些"每单/每笔成交"都要问的问题。
- **规则是数据不是代码**：包内没有任何交易所名或市场名分支。差异来自两处：profile（YAML，随版本内嵌；配置层只能选择内嵌 profile 名并用 `markets.<label>.rules` 写补丁，叠加 YAML 仅在 Go 侧经 `Resolver.Load` 可用）与 `Spec`（调用方从交易所元数据填入的中立品种事实）。
- **不负责**：仓位与资金状态（今/昨仓、T+N 锁定量、未结算资金由 `execution` 账本维护，本包只消费"可卖量"等输入）；交易日历与时段判定（`calendar`）；涨跌停价、停牌状态的来源（来自行情数据）；汇率折算。

## 文件地图

| 文件 | 作用 |
|---|---|
| `doc.go` | 包说明与分层顺序 |
| `types.go` | `Side`、`Offset`、`Reason`、`Spec` 及其事实类型（`Tri`、`Count`、`Rate`、`SpecFee`、`SpecMargin`、`TickBand`），六个组件的声明类型（`Tradability`/`Sizing`/`Margin`/`Settlement`/`PositionMode`/`FeeDef`），`SessionMode` |
| `profile.go` | profile 的 YAML 结构、`go:embed`、匹配与分层、`Spec` 事实层（`specFacts`、`feeFacts`）、YAML 节点合并（`mergeNode`）、`Patch`/`ParsePatch` |
| `resolver.go` | `Resolver`：profile 加载/叠加、按品种编译并缓存 |
| `ruleset.go` | `RuleSet` 编译与校验；数量/价格规整、名义价值、保证金、盈亏、可交易性、平仓拆分 |
| `fee.go` | 费用组件编译与逐笔计算（`Fill`、`FeeState`、`FeeResult`） |
| `profiles/*.yml` | 内嵌 profile：`crypto`、`us_stock`、`hk_stock`、`cn_stock`、`cn_future`、`us_future`、`forex`、`bond` |

## 输入：`Spec`

`Spec` 是规则需要的品种事实，由调用方从交易所元数据填入（banbot 中为 `exg.RuleSpec`，映射见 `03_exchange_goods.md` §6b；这些事实随证券主表的版本落库，`orm.Instrument.Spec()` 原样还原，`orm.Catalog.RuleSet(sid)` 据此与 profile 解析并缓存 `RuleSet`，见 `02_data_storage.md` "SID 与证券主表"）。品种使用哪个 profile 由其市场决定：目录绑定市场（`Catalog.BindMarkets`）后取品种所属市场的 `Profile`，即配置 `markets.<label>.profile`（省略时为标签本身）；品种不属于任何市场时回退 `orm.DefaultRuleProfile`（按资产类别与计价币）。配置校验（`Config.NormalizeMarkets`）只接受 `rule.NewResolver().Profiles()` 列出的内嵌 profile 名。**零值一律表示"未知"**，此时用 profile 的值；0 本身有意义的事实用能区分的类型表达：

| 类别 | 字段 |
|---|---|
| 标识 | `Symbol`、`Scope`（上市交易所 MIC，场外与加密为场所 ID）、`Asset`、`Kind`（`spot/perp/future/option`）、`Product`（交易所写法的品种根）、`Base/Quote/Settle`、`Inverse`、`Status` |
| 数量与价格 | `Multiplier`、`Lot`、`QtyStep`、`Fractional`、`MinQty/MaxQty/MinNotional`、`MinBuyQty/BuyQtyStep`（买入最小量与其上的递增量）、`OddLot`、`Tick`、`Ticks` |
| 可交易性 | `SellLock`（`Count`，T+N）、`ShortSell`（`Tri`）、`PriceLimit`（`Tri`）、`LimitUpPct/LimitDownPct`（规则涨跌幅） |
| 持仓与结算 | `Cover`（今/昨仓平仓方式，取值同 `position.cover`）、`CashDays`（`Count`，资金 T+N）、`Delivery`（`cash`/`physical`） |
| 期权与债券 | `Exercise`（`european/american/bermudan`，空 = 未知）、`Underlying`（场所的标的原始 id，目录解析为 `underlying_sid`）、`Accrued`（`Tri`，`Yes` = 净价报价、买方另付应计利息）、`QtyUnit`（债券数量单位 `face`/`bonds`，空 = 数据源未声明） |
| 费用 | `Maker/Taker` + `RatesKnown`、`Fees []SpecFee` + `FeeSource` + `FeeCurrency`、`StampDuty/TransferFee`（`Tri`，`No`=豁免） |
| 保证金 | `MarginRate`、`MaxLeverage`、`Margin`（`SpecMargin`：多空初始/维持保证金率、每张金额、`Currency`、`Source`） |
| 覆盖 | `Override`（品种自带的规则补丁） |

- `Tri`：`Unknown`（零值）/`Yes`/`No`。`Count{N, Known}`：`CountOf(0)` 是已知的 0（T+0、当日交收）。`Rate{V, Set}`：`RateOf(0)` 是已知的零费率（如平今免费）。
- `Maker/Taker`：非零值恒为已知；零值只有 `RatesKnown=true`（场所声明的真零费率）才生效，否则视为未知、沿用 profile 费率。
- `SpecFee`：`Type`、`Basis`（`notional/unit/contract/flat`）、`Side`、`Rate`（开仓及默认）、`Close`/`CloseToday`/`Maker`（`Rate`，未设置时 `Close` 回落到 `Rate`、`CloseToday` 回落到 `Close`）、`Min/Max`、`Currency`。只有费率已知才列组件，组件里的 0 是真的 0。
- `FeeSource`/`Margin.Source`：`SourceExchange`（交易所标准，券商另有加收）、`SourceAccount`（该账户的实际收取，已含全部）、`SourceVenue`（场所公开的默认表）。

### 期权与债券的规则数据

- `margin.option`（`OptionMargin{Rate, Floor}`）：空头期权保证金的保守近似，每单位 = 权利金 + max(Rate×标的价 − 虚值额, Floor×(看涨取标的价、看跌取行权价))，Rate/Floor 在 [0,1]。数值属 profile 数据，**未核实**：`crypto.yml` 与 `us_stock.yml` 的 `kind: option` 规则给出 `{rate: 0.2, floor: 0.1}`（FINRA 4210(f)(2)(A)/Cboe 的 20%/10% 形式，仅为近似）；未声明时 `Known()` 为 false，账本拒绝空头而不是按 0 计。
- `settlement.exercise_policy`：`auto_close`（默认：实物交割期权到期前按最近价平仓）或 `exercise`（行权入标的）；`settlement.coupon_record_days`：债券票息登记日早于付息日的天数（0 = 付息日当天，任何 profile 均未设置）；`settlement.accrued`：净价报价标志。`us_stock.yml` 的期权类规则含每张 0.65 美元佣金、最低 1 美元（**未核实**的券商默认），关闭 FINRA TAF。
- `specFacts` 把 `Spec.Accrued` 映射为 `settlement.accrued`；`exg.RuleSpec` 从 banexg 的 `Market.Exercise/Underlying/Rules.Delivery` 与 `BondInfo.QtyUnit/QuoteMode` 填写这些事实；债券数量单位给出乘数（`face` → 0.01，`bonds` → Face/100）。

## 分层解析

`Resolver.Resolve(profile, spec)` 按以下顺序合并，后者覆盖前者：

1. profile 的 `default`；
2. 类别规则：`match` 只含 `asset`/`scope`/`kind`/`inverse`，匹配字段越多越靠后；字段数相同时文件中靠后的规则生效；
3. 产品根规则：`match.product`；
4. `Spec` 中的已知事实（上表全部：数量与价格网格、T+N、可否做空、涨跌停、平仓方式、结算周期与交割方式、费用、保证金、乘数）；
5. 品种规则：`match.symbol`；
6. `Spec.Override`：由调用方按 `配置类别补丁 < 品种存储的 rule_overrides < 配置品种补丁` 用 `rule.MergePatches` 合成（见下“配置覆盖”）。

- 合并在 YAML 节点层完成：映射逐键合并；元素都带 `name` 的序列（`fees`）按 `name` 合并，可只改某个组件的某个字段，`disabled: true` 移除继承来的组件；其余序列（`ticks`、`tiers`、`schedule`、`offsets`）整体替换。
- `match` 的每个字段可写单值或列表；所有已写字段都必须命中。
- 分段价位优先于单一 tick：profile 有 `ticks` 时，`Spec.Tick` 不会替换它，只有 `Spec.Ticks` 会。
- 保证金：`Margin.InitLong` 优先于 `MarginRate` 成为 `margin.rate`；空头、维持保证金率与每张金额分别写入 `rate_short`、`maint`、`maint_short`、`amount`、`amount_short`、`maint_amount`、`maint_amount_short`。
- `PriceLimit`：`Yes` → `price_limit: lock`，`No` → `none`。
- 未知键、未知枚举值、非法阶梯等在 `Load` 或 `Resolve` 时报错。

### 场所费用与 profile 费用的组合

按**组件类型**组合，由 `feeFacts` 在 `Spec` 事实层完成，因此品种规则与 `Spec.Override` 仍能再覆盖：

- 场所给出的费用组件（`Spec.Fees`）**取代 profile 中同类型的组件**：沿用被取代组件的 `name`（针对 profile 组件名写的品种覆盖继续有效）与取整方式（`round`/`round_mode`），其余全部替换，带生效日期的 `schedule` 一并清除（场所给的是当前值）。同类型第 n 个场所组件取代第 n 个 profile 组件；多出的 profile 同类组件被禁用，多出的场所组件以类型名（已占用则 `venue_<type>[_n]`）新增。
- **其它类型的 profile 组件保留**。交易所公布的手续费（`type: exchange`）取代 profile 对该手续费的估计，券商佣金（`commission`）仍按 profile 另收；场所的佣金表取代 profile 佣金，市场的税费保留。这对 `SourceExchange`、`SourceVenue` 和来源未知都成立，因为它们只说明了费用的一部分。
- 只有 `FeeSource == SourceAccount`（账户实际收取、已含全部）时，其余 profile 组件全部禁用。
- 场所已知的 `Maker/Taker`（见上）取代声明了 `rate_from: spec` 的组件的全部计价：按成交额比例收取，不再套用该组件的 `basis`、`min`/`max`/`max_rate`、`close`/`close_today` 与 `schedule`。内嵌 profile 的佣金组件都声明了 `rate_from: spec`，所以零佣金券商的真零费率不会回落到 profile 的默认佣金，而监管费、税费等其它组件照收。
- 没有对应类型的场所组件时，`StampDuty`（`TransferFee`）为 `No` 禁用、为 `Yes` 启用 profile 中 `tax`（`transfer`）类型的组件；未知则保持 profile（如 ETF 的类别规则）。
- 场所组件的币种取 `SpecFee.Currency`，否则 `Spec.FeeCurrency`，否则结算币；与同方向其余组件币种不一致时编译报错。

`Resolver` 是实例级对象，无包级可变状态，读写并发安全。编译结果按 `Key{Profile, Scope, Symbol}` 缓存；同一键的 `Spec` 变化（品种新版本）会重新编译并替换缓存。`Load` 会清空缓存，已发出的 `*RuleSet` 不受影响。调用方应把 `*RuleSet` 存进自己的 `sid` 索引表，热路径只做指针读取。

### 配置覆盖：`markets.<label>.rules`

- `config.MarketRules{Class map, Symbols map[symbol]map}`（`config/market_rules.go`）：补丁写法同 `set`，`Patches(path)` 经 `rule.ParsePatch` 校验（未知键/非法值/空的品种补丁/`class`、`symbols` 之外的键均在配置加载时报错，`config/shallow.go`、`NormalizeMarkets`）。`symbols` 的键是 `Instrument.Symbol`（区分大小写）。
- `exg.NewMarkets` 把补丁解析进 `MarketCtx`（`SetRulePatches`/`RulePatches(symbol)`，`Rebind` 保留）。
- 生效路径一致：`orm.Catalog.RuleSet`（回测、`s.Rules()`）在 `item.Spec()` 之后令 `Spec.Override = MergePatches(class, 存储 rule_overrides, symbol)`；Hub/执行路径 `entry.marketRuleOverride`（`marketRules`/`profileRules`）按同一顺序合成并传给 `BanexgRules.Override`，机器人经 `HubInstrumentMarket.Override`（`Patch.String()` 的单行 YAML）把补丁发给宿主，宿主按它重新推导并比对规则版本。Hub 路径没有目录，读不到存储的 `rule_overrides`，只应用配置补丁。
- 不提供自定义 profile 文件的配置键；叠加 profile 仍只能在 Go 侧用 `Resolver.Load`。

用户 YAML 通过 `Resolver.Load` 加载：与已有 profile 同名即叠加（`default` 合并、`rules` 追加）；带 `extends: <基础 profile>` 则以基础 profile 的副本为起点定义新的 profile。

## `RuleSet` 的六个组件

| 组件 | YAML 键 | 内容 |
|---|---|---|
| Tradability | `tradability` | `sell_lock_days`（T+N 可卖锁定）、`short_allowed`、`price_limit`（`none`/`lock`）、`limit_up_pct`/`limit_down_pct`（规则涨跌幅，仅作信息：当日涨跌停价是行情数据，传给 `FillBlocked`）、`sessions`（时段类别 → `continuous`/`auction`/`closed`，`default` 兜底） |
| Sizing | `sizing` | `lot`、`qty_step`、`fractional`、`odd_lot`（`none`/`close_all`/`sell`/`any`）、`min_buy_qty`、`buy_qty_step`、`min_qty`、`max_qty`、`min_notional`、`tick`、`ticks` |
| Fee | `fees` | 组件列表，见下 |
| Margin | `margin` | `mode`（`cash` 全额 / `rate` 固定保证金率 / `leverage` 调用方选杠杆）、`rate`、`maint`、`rate_short`/`maint_short`（空头不同时）、`amount`/`amount_short`/`maint_amount`/`maint_amount_short`（每张保证金金额，结算币）、`leverage`（默认杠杆）、`max_leverage`、`tiers`（按名义价值分档的杠杆上限/保证金率/维持保证金率） |
| Settlement | `settlement` | `cash_days`（资金 T+N）、`cash_reuse`、`daily_mark`（逐日盯市）、`funding`、`swap`、`dividend`、`accrued`（应计利息）、`delivery`（`cash`/`physical`/空） |
| PositionMode | `position` | `mode`（`net`/`hedge`）、`cover`（`none`/`close_today`/`yesterday_first`/`today_first`/`close`） |

另有顶层 `multiplier`（乘数兜底，默认 1）。`Settlement` 只是标志位，对应的现金流由账本执行。

**数量网格**。开仓与"非零股"减仓走整手网格：碎股品种为数量步长；否则有 `buy_qty_step` 时为 `min_buy_qty + k × buy_qty_step`（科创板 200 股起、1 股递增；北交所 100 股起、1 股递增；主板 100 的整数倍），且不低于 `max(min_qty, min_buy_qty)`；否则 `odd_lot: any` 时为数量步长；否则为 `lot` 的整数倍。`odd_lot` 决定减仓能否离开该网格：`none` 不能；`close_all` 仅当一次卖出全部可卖量时可带零股（此时不检查最小数量）；`sell` 任何减仓都按数量步长；`any` 开仓与减仓都按数量步长。

**保证金**。`cash` 模式恒为全额、无维持保证金，场所报告的保证金数字被忽略。`rate`/`leverage` 模式下，某一方向有每张金额时按 `数量 × 金额` 计（不再看费率、分档与杠杆），否则按费率；空头数值未给时与多头相同。

**今/昨仓平仓方式（`cover`）**：

| `cover` | 订单 | 账本 |
|---|---|---|
| `none` | 一条腿；净持仓不带标志，双向持仓带 `close` | 不区分今昨 |
| `close_today` | 先昨仓 `close_yesterday`、再今仓 `close_today`，各自成单 | 按腿扣减对应仓位桶 |
| `yesterday_first` / `today_first` | 同一 `close` 标志，按该顺序消耗 | 按腿扣减对应仓位桶 |
| `close` | **一条腿、一个 `close` 标志**，`Offset = OffsetClose`（不指明仓位桶） | 规则不知道交易所/柜台消耗哪个桶：`CoverKnown()` 为 false |

`close` 是"交易所只接受一个平仓标志、消耗顺序未知"的模式（消耗顺序属于柜台记账，且与品种的平今费率有关），不能当作 `yesterday_first`。后果：

- 账本不能自行认定今/昨仓的拆分，只知道总量减少；实盘应以场所回报的持仓（今仓数量）为准，回测需自定一个记账约定并标明其为假设。
- 平今费用只能估计：`SplitClose` 返回的腿按平仓费率（`close`，未声明则为 `rate`）计费，这是平今费率更高时的下限。`CloseTodayBounds(qty, todayQty, ydQty)` 给出这笔减仓可能消耗的今仓数量范围 `[lo, hi]`；把 `hi` 按 `OffsetCloseToday`、其余按 `OffsetClose` 各算一次 `Fee` 即得上限（平今更便宜的品种则相反）。实盘以成交回报的实际费用为准。

### 费用组件

每个组件：`name`（层间合并键）、`type`（`commission/tax/transfer/exchange/regulatory/clearing/other`）、`basis`（`notional` 按金额 / `unit` 按数量×乘数 / `contract` 按张 / `flat` 每单固定）、`rate`、`maker`、`close`（平仓费率，适用于 `close`/`close_yesterday`，以及未声明 `close_today` 时的 `close_today`）、`close_today`（平今费率）、`rate_from`、`side`（`buy`/`sell`/空）、`offsets`（只对这些开平标志收取）、`min`（每单最低）、`max`（每单封顶）、`max_rate`（封顶为订单金额的比例）、`round`/`round_mode`（金额小数位与进位方式）、`currency`（`settle` 默认 / `quote` / `base` / `received` / 币种代码）、`schedule`（带生效日期的费率变更，日期按 profile 的 `timezone` 解释）。

- 费率选择顺序：`close_today` 成交且声明了平今费率 → 平今费率；任何平仓成交且声明了平仓费率 → 平仓费率；否则挂单方用 `maker`、吃单方用 `rate`。
- `RuleSet.Fee(fill, state)` 逐笔成交计算，返回逐项明细（`Items[:N]`，含 `Name`/`Type`/`Amount`）、`Total` 与 `Currency`；`ByType` 按类型汇总。
- **每单最低/封顶只收一次**：调用方为每个订单保存一个 `FeeState`（零值即可），每笔部分成交都传入；每笔收取"订单累计应收（已套用最低、封顶、取整）减去此前已收"。`state` 为 nil 时该笔成交视为整单。
- 一个 `RuleSet` 内同一方向的所有组件必须解析到同一币种，否则编译报错。组件数上限 `MaxFeeItems = 8`。
- `Fill.TimeMS` 为 0 时使用最新费率；否则按成交时间取对应生效期的费率。

## 纯函数

所有方法不分配堆内存，可在每笔成交上调用。拒绝时返回 `Reason`（`OK` 为通过；`String()` 为稳定的 snake_case 代码）。

| 方法 | 说明 |
|---|---|
| `RoundQty(isOpen, qty, sellable)` | 开仓按整手网格（见"数量网格"）向下取整并检查最小数量；平仓以可卖量为上限并按 `odd_lot` 处理零股 |
| `RoundPrice(price, side)` | 按所在价格档的 tick 取整：买向下、卖向上、其它取最近 |
| `TickAt(price)` | 该价位的最小变动价位 |
| `QtyFromCost(side, cost, price, leverage)` | 占用资金 → `side` 方向（`Buy`=开多，`Sell`=开空）的开仓数量：名义价值 = 价格 × 数量 × 乘数（反向合约为 数量 × 乘数 / 价格），再除以该方向的保证金率；有每张保证金金额时为 资金 / 金额；不足一手、低于最小数量或最小金额时返回 0 与原因 |
| `CheckNotional(price, qty)` | 开仓的最小金额检查（减仓不检查） |
| `Notional` / `QuoteValue` / `PnL` | 线性、反向、带乘数品种的估值；`PnL` 的方向取 `Side` 的符号 |
| `InitMargin(side, price, qty, leverage)` / `MaintMargin(side, price, qty)` | 持仓方向（开仓的 `Side`）对应的初始/维持保证金：每张金额优先，否则按该方向的费率；`cash` 模式初始为全额、维持为 0 |
| `CanOpen(side)` | 停牌、只减仓、是否可做空 |
| `CanClose(qty, sellable)` | 停牌、T+N 无可卖量、超出可卖量 |
| `StatusReason(status, isOpen)` | 把随时间变化的状态（行情中的当日停牌）映射为原因 |
| `FillBlocked(side, price, limitUp, limitDown, tick)` | 价格在涨跌停带之外一律不成交；`price_limit: lock` 时买单在涨停价、卖单在跌停价不成交；限价为 0 表示未知 |
| `SessionMode(kind)` | 该类时段的撮合方式 |
| `SplitClose(qty, todayQty, ydQty)` | 按 `cover` 拆成至多两条 `CloseLeg{Offset, Send, Qty}`：`Offset` 是消耗的仓位桶（用于费用与记账；不分桶或桶未知时为 `OffsetClose`），`Send` 是订单携带的开平标志 |
| `CoverKnown()` / `CloseTodayBounds(qty, todayQty, ydQty)` | 规则是否知道减仓消耗哪个仓位桶（仅 `cover: close` 为否）；一笔减仓可能消耗的今仓数量范围 |

`Offset.String()` 与 banexg 的 `Offset*` 常量同名（`open`/`close`/`close_today`/`close_yesterday`）。

### 数值类型

规则计算使用 `float64`：输入（交易所元数据、行情价格）本身是 `float64`，逐笔路径要求零分配。数量、价格、费用分别对齐到各自声明的网格（数量步长、tick、费用小数位），结果是该十进制值最接近的浮点数；使用十进制账本的调用方按自己的金额精度转换即可。

对齐容差相对于步长而非绝对值：值与某个网格点相差不超过 `max(1e-9 步, 值/步长 × 4e-15)`（后者约 18 ulp，吸收 `0.1+0.2`、`1.2345/1e-9` 这类浮点噪声）时视为就在该点上，向下/向上/最近取整都返回该点；"最近"取整对半步同样带容差，并远离零进位。步长从 1e-12 到 1e6 均适用；值超过 2^51 个步长时 `float64` 已无法分辨半个步长，原值返回。

## 内嵌 profile

| profile | 要点 |
|---|---|
| `crypto` | 现货：全额、不可做空；永续/交割合约：可做空、`leverage` 保证金、永续有资金费；费率优先取场所的 `Maker/Taker` |
| `us_stock` | 现金账户、T+1 资金、任意整数股、分段 tick；佣金为券商默认值，SEC 费与 FINRA TAF 仅卖出且带生效日期 |
| `hk_stock` | 每手股数来自 `Spec.Lot`；分段 tick；印花税向上取整到元且带生效日期，交易费、证监会/会财局征费、结算费 |
| `cn_stock` | T+1、买入 100 股整数倍、卖出零股须一次性卖完、涨跌停封板不成交；佣金每单最低 5 元、卖出印花税（带生效日期）、过户费；ETF 与交易所债券由类别规则调整 |
| `cn_future` | 双向持仓、逐日盯市、涨跌停封板；`cover` 兜底为 `close`（单一平仓标志、消耗顺序未知）；费用支持平今费率 |
| `us_future` | 净持仓、逐日盯市、按张收费 |
| `forex` | 净持仓、固定保证金率、隔夜掉期；CFD 由类别规则调整 |
| `bond` | 全额、应计利息、价格按面值百分比（乘数 0.01） |

profile 只是兜底：交易所的公开规则（各板块的买入最小量与递增量、涨跌幅、T+N、今/昨仓平仓方式、交割方式、印花税/过户费豁免）与逐品种数值（乘数、tick、保证金、费用表）由场所元数据经 `Spec` 提供，profile 中不按交易所（`scope`）罗列这些事实，保留的同类数值只在场所不报告时生效（文件注释中注明）。

各文件注释标明数值来源；属于券商默认值而非交易所规则的（佣金率），以及未核实的数值（`UNVERIFIED`），均在注释中注明。

## 扩展与修改指南

- **新增市场**：在 `rule/profiles/` 加一个 YAML 文件即可，无需改 Go 代码；文件名不参与解析，以 `name` 为准。内嵌后即可作为 `markets` 的标签或 `profile` 值使用。
- **调整**（Go 侧；`markets.<label>.profile` 只接受内嵌 profile 名，配置没有加载 profile YAML 的键）：在 YAML 中写同名 profile 叠加，或用 `extends` 派生新 profile；单个品种用 `match.symbol` 规则或 `Spec.Override`（`ParsePatch` 接受 YAML/JSON）。
- **新增规则字段**：在 `types.go` 的组件类型加字段（带 `yaml` 标签），在 `ruleset.go` 的 `build` 中校验并编译为 `RuleSet` 的私有字段，同步更新本文与 profile。若场所元数据能提供它，再给 `Spec` 加对应事实（0 有意义时用 `Tri`/`Count`/`Rate`）、在 `profile.go` 的 `specFacts` 写入事实层、在 `types.go` 的 `specScalarsOf` 加入比较，并在 `exg.RuleSpec` 填值。
- **新增费用计费方式**：扩展 `fee.go` 的 `basis` 枚举与 `Fee` 中的分支。

## 已知限制与设计取舍

- 费用自带生效日期。手数、步长、最小数量/成交额、tick、杠杆与费率等落库事实随品种版本变化：回测按 bar 时间用 `Catalog.RuleSetAt` 取当时的版本编译出的规则集（见 02 §10）；T+N、结算周期、tick 阶梯以外的 profile 层不分历史时期，需由 `Spec` 或覆盖规则给出当时的值。
- 同一订单的成交若跨越费率生效日，各笔按各自时间取费率，订单累计最低/封顶按最新一笔的参数判定。
- `Spec` 中普通数值（最小数量、最小金额、乘数、tick 等）的 0 仍表示未知；需要显式为 0 时用品种规则或 `Spec.Override`。T+N、结算周期、可否做空、涨跌停、费率的"已知的 0/否"由 `Count`/`Tri`/`Rate`/`RatesKnown` 表达。
- 保证金金额与场所费用的币种不做折算：每张保证金金额按结算币理解（`SpecMargin.Currency` 只是带出），`SpecMargin.Source` 为交易所标准时不含券商加收，需要时用覆盖规则调高。
- `cover: close` 下今/昨仓拆分与平今费用只能估计（见"今/昨仓平仓方式"）。
- `min_buy_qty` 不是 `buy_qty_step` 的整数倍时，网格以最小量为起点，结果是两个浮点数之和，不再经十进制网格校正。
- 分档保证金按整笔名义价值所在档位取单一费率，不做分段累进。
- `close_all` 零股规则只允许"卖出全部可卖量"时带零股，其余减仓按整手取整。
- 费用币种为 `base`/`received`（买入）时，按金额计费的组件改按数量计费；`max_rate` 封顶仍以结算币名义价值计算。
- 首次编译一个品种需要合并并解码 YAML 节点（约 0.2 ms），适合启动时批量解析，不适合在热路径上对未缓存品种调用 `Resolve`。
