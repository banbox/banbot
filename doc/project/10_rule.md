# rule 模块：数据驱动的市场规则

> 基准：当前工作区源码（`market/rule/`、`market/rule/profile/`）。核心包 `rule` 是纯包：只依赖标准库，只处理 Go 结构体（`ProfileDoc`、`Tree`、`Patch`），不依赖任何 banbot 包、banexg 与 YAML 解析器。YAML 解码与内嵌 profile 在子包 `market/rule/profile`（只依赖 `rule` 与 `gopkg.in/yaml.v3`，它是唯一依赖 YAML 解析器的地方）。两者都由 `internal/archtest` 的 `TestPurePackagesImportStdlibOnly` 守卫（`pureAllowed` 中 `market/rule` 为空、`market/rule/profile` 只允许 `market/rule` 与 `yaml.v3`；以 `go list` 的依赖图为准），`layerOf` 把二者放在 L0（`config` 直接用它们校验 `markets`，所以不能高于 `config`；`TestLayerRules`）。可独立编译与测试（`go test ./market/rule/...`）。

## 定位与职责

- 为每个品种解析出一个不可变的 `RuleSet`，回答下单规整、可交易性、费用、保证金、平仓拆分这些"每单/每笔成交"都要问的问题。
- **规则是数据不是代码**：包内没有任何交易所名或市场名分支。差异来自两处：profile（YAML，随版本内嵌；配置层只能选择内嵌 profile 名并用 `markets.<label>.rules` 写补丁，叠加 YAML 仅在 Go 侧经 `profile.Load` 可用）与 `Spec`（调用方从交易所元数据填入的中立品种事实）。
- **不负责**：仓位与资金状态（今/昨仓、T+N 锁定量、未结算资金由 `execution` 账本维护，本包只消费"可卖量"等输入）；交易日历与时段判定（`calendar`）；涨跌停价、停牌状态的来源（来自行情数据）；汇率折算。

## 文件地图

| 文件 | 作用 |
|---|---|
| `doc.go` | 包说明与分层顺序 |
| `types.go` | `Side`、`Offset`、`Reason`、`Spec` 及其事实类型（`Tri`、`Count`、`Rate`、`SpecFee`、`SpecMargin`、`TickBand`），六个组件的声明类型（`Tradability`/`Sizing`/`Margin`/`Settlement`/`PositionMode`/`FeeDef`），`SessionMode` |
| `profile.go` | 文档结构（`ProfileDoc`/`RuleDoc`/`Match`/`Tree`）、校验（`validateDoc`）与展开（`expandDoc`）为 `profile`、匹配与分层、`Spec` 事实层（`specFacts`、`feeFacts`）、树合并（`mergeTree`）、`Patch`/`NewPatch`/`MergePatches` |
| `resolver.go` | `Resolver`：`Load(*ProfileDoc)` 加载/叠加、按品种编译并缓存；`Profile(name) (ProfileInfo, bool)` 只读视图（`Name`、`Desc`、`Timezone`、`Sessions []SessionPolicy{Kind, Mode}`，`default` 在前、其余按 kind 排序，均为副本） |
| `tree.go` | 声明结构体与 `Tree` 之间的严格反射编解码（`rule` 标签） |
| `ruleset.go` | `RuleSet` 编译：`build` = 解析（`resolveDef`：合并分层并严格解码）→ 校验（`validate`：非负、枚举、阶梯）→ 展开（`expand`：网格、tick 阶梯、保证金率与阶梯）→ 冻结（`freeze`：编译费用组件）四个纯函数；数量/价格规整、名义价值、保证金、盈亏、可交易性、平仓拆分 |
| `fee.go` | 费用组件编译与逐笔计算（`Fill`、`FeeState`、`FeeResult`） |
| `profile/profile.go` | `market/rule/profile`：YAML 文档解码（`ParseDoc`，已知键严格）为 `ProfileDoc`、`Load(resolver, yaml)`、`NewResolver`（内嵌 profile）、`ParsePatch`（YAML/JSON 补丁） |
| `profile/catalog.go` | `ParseMarketPatches`（`markets.<label>.rules` 的 class/symbol 补丁解析与校验）与 `Profiles()`（内嵌 profile 名，`sync.OnceValue` 首次使用时解析）、`ValidatePatches`（补丁校验）：`config` 的 `NormalizeMarkets` 直接调用，`rule` 与 `market/rule/profile` 因此位于 L0 |
| `profile/profiles/*.yml` | 内嵌 profile：`crypto`、`us_stock`、`hk_stock`、`cn_stock`、`cn_future`、`us_future`、`forex`、`bond` |

## 输入：`Spec`

`Spec` 是规则需要的品种事实，由调用方从交易所元数据填入（banbot 中为 `rulemap.RuleSpec`，映射见 `03_exchange_goods.md` §6b；这些事实随证券主表的版本落库，`orm.Instrument.Spec()` 原样还原，`catalog.Catalog.RuleSet(sid)` 据此与 profile 解析并缓存 `RuleSet`，见 `02_data_storage.md` "SID 与证券主表"）。品种使用哪个 profile 由其市场决定：目录绑定市场（`Catalog.BindMarkets`）后取品种所属市场的 `Profile`，即配置 `markets.<label>.profile`（省略时为标签本身）；品种不属于任何市场时回退 `catalog.DefaultRuleProfile`：只认资产类别（`crypto`/`forex`+`cfd`/`bond` 各只有一个 profile），股票、ETF、指数、期货没有默认值（返回 `""`，`Catalog.RuleSet` 报 `no rule profile`），必须由其市场的 `profile` 指定；不按计价币猜市场（同一币种跨多个市场，同一市场也有多种币种）。配置校验（`Config.NormalizeMarkets`）只接受 `profile.Profiles()` 列出的内嵌 profile 名。**零值一律表示"未知"**，此时用 profile 的值；0 本身有意义的事实用能区分的类型表达：

| 类别 | 字段 |
|---|---|
| 标识 | `Symbol`、`Scope`（上市交易所 MIC，场外与加密为场所 ID）、`Asset`、`Kind`（`spot/perp/future/option`）、`Product`（交易所写法的品种根）、`Base/Quote/Settle`、`Inverse`、`Status` |
| 数量与价格 | `Multiplier`（一个数量单位的价值；加密非反向非期权市场数量为基础币，取 1，见 [03](03_exchange_goods.md)）、`Lot`、`QtyStep`、`Fractional`、`MinQty/MaxQty/MinNotional`、`MinBuyQty/BuyQtyStep`（买入最小量与其上的递增量）、`OddLot`、`Tick`、`Ticks` |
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

- `margin.option`（`OptionMargin{Rate, Floor}`）：空头期权保证金，每单位 = 权利金 + max(Rate×标的价 − 虚值额, Floor×(看涨取标的价、看跌取行权价))，Rate/Floor 在 [0,1]。`us_stock.yml` 的 `kind: option` 规则给出 `{rate: 0.2, floor: 0.1}`，即 FINRA 4210(f)(2)(E) 与 Cboe 策略保证金表的上市股票期权公式（宽基指数期权的 20% 为 15%，此处不区分；券商另有自定要求，场所给出的 `Spec.Margin` 优先），已核实（见“来源表”）。`crypto.yml` 的期权沿用同一公式，只是占位近似（加密场所按组合或自有表计保证金），**未核实**；未声明时 `Known()` 为 false，账本拒绝空头而不是按 0 计。
- `settlement.exercise_policy`：`auto_close`（默认：实物交割期权到期前按最近价平仓）或 `exercise`（行权入标的）；`settlement.coupon_record_days`：债券票息登记日早于付息日的天数（0 = 付息日当天，任何 profile 均未设置）；`settlement.accrued`：净价报价标志。`us_stock.yml` 的期权类规则含每张 0.65 美元佣金、最低 1 美元（IBKR Pro 固定费率，券商默认值，非交易所规则）和按张收取的 FINRA 期权 TAF（仅卖出、无单笔封顶，带生效日期）。
- `specFacts` 把 `Spec.Accrued` 映射为 `settlement.accrued`；`rulemap.RuleSpec` 从 banexg 的 `Market.Exercise/Underlying/Rules.Delivery` 与 `BondInfo.QtyUnit/QuoteMode` 填写这些事实；债券数量单位给出乘数（`face` → 0.01，`bonds` → Face/100）。

## 分层解析

`Resolver.Resolve(profile, spec)` 按以下顺序合并，后者覆盖前者：

1. profile 的 `default`；
2. 类别规则：`match` 只含 `asset`/`scope`/`kind`/`inverse`，匹配字段越多越靠后；字段数相同时文件中靠后的规则生效；
3. 产品根规则：`match.product`；
4. `Spec` 中的已知事实（上表全部：数量与价格网格、T+N、可否做空、涨跌停、平仓方式、结算周期与交割方式、费用、保证金、乘数）；
5. 品种规则：`match.symbol`；
6. `Spec.Override`：由调用方按 `配置类别补丁 < 品种存储的 rule_overrides < 配置品种补丁` 用 `rule.MergePatches` 合成（见下“配置覆盖”）。

- 合并在 `Tree`（嵌套 `map[string]any`/`[]any`，YAML 与 JSON 解码后同形）层完成：映射逐键合并；元素都带 `name` 的序列（`fees`）按 `name` 合并，可只改某个组件的某个字段，`disabled: true` 移除继承来的组件；其余序列（`ticks`、`tiers`、`schedule`、`offsets`）整体替换。
- `match` 的每个字段可写单值或列表；所有已写字段都必须命中。
- 分段价位优先于单一 tick：profile 有 `ticks` 时，`Spec.Tick` 不会替换它，只有 `Spec.Ticks` 会。
- 保证金：`Margin.InitLong` 优先于 `MarginRate` 成为 `margin.rate`；空头、维持保证金率与每张金额分别写入 `rate_short`、`maint`、`maint_short`、`amount`、`amount_short`、`maint_amount`、`maint_amount_short`。
- `PriceLimit`：`Yes` → `price_limit: lock`，`No` → `none`。
- 未知键、类型不符、未知枚举值、非法阶梯等在 `Load` 或 `Resolve` 时报错。
- 规则体用带 `rule:"name[,omitempty]"` 标签的结构体声明（`types.go`），`tree.go` 的反射编解码器把树严格映射上去（结构体自身的 JSON 编码不受规则文件格式牵连：规则版本哈希与 API 输出沿用 Go 字段名）；YAML 的时间戳标量在转成树时保持原文本（费用 `schedule.from` 自行解析）。

### 场所费用与 profile 费用的组合

按**组件类型**组合，由 `feeFacts` 在 `Spec` 事实层完成，因此品种规则与 `Spec.Override` 仍能再覆盖：

- 场所给出的费用组件（`Spec.Fees`）**取代 profile 中同类型的组件**：沿用被取代组件的 `name`（针对 profile 组件名写的品种覆盖继续有效）与取整方式（`round`/`round_mode`），其余全部替换，带生效日期的 `schedule` 一并清除（场所给的是当前值）。同类型第 n 个场所组件取代第 n 个 profile 组件；多出的 profile 同类组件被禁用，多出的场所组件以类型名（已占用则 `venue_<type>[_n]`）新增。
- **其它类型的 profile 组件保留**。交易所公布的手续费（`type: exchange`）取代 profile 对该手续费的估计，券商佣金（`commission`）仍按 profile 另收；场所的佣金表取代 profile 佣金，市场的税费保留。这对 `SourceExchange`、`SourceVenue` 和来源未知都成立，因为它们只说明了费用的一部分。
- 只有 `FeeSource == SourceAccount`（账户实际收取、已含全部）时，其余 profile 组件全部禁用。
- 场所已知的 `Maker/Taker`（见上）取代声明了 `rate_from: spec` 的组件的全部计价：按成交额比例收取，不再套用该组件的 `basis`、`min`/`max`/`max_rate`、`close`/`close_today` 与 `schedule`。内嵌 profile 的佣金组件都声明了 `rate_from: spec`，所以零佣金券商的真零费率不会回落到 profile 的默认佣金，而监管费、税费等其它组件照收。
- 没有对应类型的场所组件时，`StampDuty`（`TransferFee`）为 `No` 禁用、为 `Yes` 启用 profile 中 `tax`（`transfer`）类型的组件；未知则保持 profile（如 ETF 的类别规则）。
- 场所组件的币种取 `SpecFee.Currency`，否则 `Spec.FeeCurrency`，否则结算币；与同方向其余组件币种不一致时编译报错。

`Resolver.Profile` 描述 profile 的默认层：`desc`（叠加/`extends` 时文档的非空 `desc` 覆盖基础的）、时区与 `tradability.sessions` 的各时段模式（continuous/auction/closed）；不含时钟时间（时段起止来自交易日历）。profile 的规则层可按品种细化，品种级结果仍以 `Resolve` 为准。只读输出（`readmodel.ProfileOf`/`ListProfiles`）见 [02](02_data_storage.md) §15「只读读模型」。

`Resolver` 是实例级对象，无包级可变状态，读写并发安全。编译结果按 `Key{Profile, Scope, Symbol}` 缓存；同一键的 `Spec` 变化（品种新版本）会重新编译并替换缓存。`Resolver.Load` 会清空缓存，已发出的 `*RuleSet` 不受影响。调用方应把 `*RuleSet` 存进自己的 `sid` 索引表，热路径只做指针读取。

### 配置覆盖：`markets.<label>.rules`

- `config.MarketRules{Class map, Symbols map[symbol]map}`（`config/market_rules.go`）：补丁写法同 `set`，`Raw()` 取出的补丁经 `profile.ParseMarketPatches`（`market/rule/profile/catalog.go`）校验（未知键/非法值/空的品种补丁/`class`、`symbols` 之外的键均在配置加载时报错：`NormalizeMarkets`（`config/markets.go`）经 `profile.ValidatePatches`）。`symbols` 的键是 `Instrument.Symbol`（区分大小写）。
- `market.NewMarkets` 把补丁解析进 `MarketCtx`（`SetRulePatches`/`RulePatches(symbol)`，`Rebind` 保留）。
- 生效路径一致：`catalog.Catalog.RuleSet`（回测、`s.Facts().Rules()`）在 `item.Spec()` 之后令 `Spec.Override = MergePatches(class, 存储 rule_overrides, symbol)`；执行路径 `entry.marketRuleOverride`（`entry/execution_rules.go`，`marketRules`/`profileRules` 使用）按同一顺序合成（存储的补丁取自品种的 `RuleOverrides`）并传给 `BanexgRules.Override`。Hub 机器人侧（`entry/hub_robot_config.go`）把它经 `HubInstrumentMarket.Override`（`Patch.String()` 的单行 YAML 流式文档，键有序）发给宿主，宿主（`entry/hub_account.go`）用它重新推导并比对规则版本，不一致即拒绝。
- 不提供自定义 profile 文件的配置键；叠加 profile 仍只能在 Go 侧用 `profile.Load`。

用户 YAML 通过 `profile.Load(resolver, yaml)`（解码为 `ProfileDoc` 后 `Resolver.Load`）加载：与已有 profile 同名即叠加（`default` 合并、`rules` 追加）；带 `extends: <基础 profile>` 则以基础 profile 的副本为起点定义新的 profile。

## `RuleSet` 的六个组件

| 组件 | YAML 键 | 内容 |
|---|---|---|
| Tradability | `tradability` | `sell_lock_days`（T+N 可卖锁定）、`short_allowed`、`price_limit`（`none`/`lock`）、`limit_up_pct`/`limit_down_pct`（规则涨跌幅；当日涨跌停价优先取行情数据，行情行没有该侧价格时 `PriceBand(ref)` 按参考价 `ref×(1±pct)` 推导、四舍五入到最近 tick，由 `ledger.BarBand` 传给 `FillBlocked`；无百分比或无参考价即未知）、`sessions`（时段类别 → `continuous`/`auction`/`closed`，`default` 兜底） |
| Sizing | `sizing` | `lot`、`qty_step`、`fractional`、`odd_lot`（`none`/`close_all`/`sell`/`any`）、`min_buy_qty`、`buy_qty_step`、`min_qty`、`max_qty`、`min_notional`、`tick`、`ticks` |
| Fee | `fees` | 组件列表，见下 |
| Margin | `margin` | `mode`（`cash` 全额 / `rate` 固定保证金率 / `leverage` 调用方选杠杆）、`rate`、`maint`、`maint_is_init`（布尔：未声明维持保证金率/金额的一侧，维持保证金取初始保证金；仅 `cn_future` profile 使用——交易所只有一档保证金，权益低于占用即强平）、`rate_short`/`maint_short`（空头不同时）、`amount`/`amount_short`/`maint_amount`/`maint_amount_short`（每张保证金金额，结算币）、`leverage`（默认杠杆）、`max_leverage`、`tiers`（按名义价值分档的杠杆上限/保证金率/维持保证金率） |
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
| `PriceBand(ref)` | 按参考价与声明的涨跌幅百分比推导当日涨停/跌停价（四舍五入到最近 tick）；无百分比或无参考价的一侧为 0（未知） |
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
| `us_stock` | 现金账户、T+1 资金、任意整数股、分段 tick；佣金为券商默认值，SEC 费与 FINRA TAF（股票按股、期权按张）仅卖出且带生效日期，含 2026 年第四季度的 TAF 暂停 |
| `hk_stock` | 每手股数来自 `Spec.Lot`；分段 tick（股票 Part A，ETF 用 Part D）；印花税向上取整到元且带生效日期，交易费、证监会/会财局征费、结算费 |
| `cn_stock` | T+1、买入 100 股整数倍、卖出零股须一次性卖完、涨跌停封板不成交；佣金每单最低 5 元、卖出印花税（带生效日期）、过户费；ETF 与交易所债券由类别规则调整 |
| `cn_future` | 双向持仓、逐日盯市、涨跌停封板；`cover` 兜底为 `close`（单一平仓标志、消耗顺序未知）；费用支持平今费率 |
| `us_future` | 净持仓、逐日盯市、按张收费 |
| `forex` | 净持仓、固定保证金率、隔夜掉期；CFD 由类别规则调整 |
| `bond` | 全额、应计利息、价格按面值百分比（乘数 0.01） |

profile 只是兜底：交易所的公开规则（各板块的买入最小量与递增量、涨跌幅、T+N、今/昨仓平仓方式、交割方式、印花税/过户费豁免）与逐品种数值（乘数、tick、保证金、费用表）由场所元数据经 `Spec` 提供，profile 中不按交易所（`scope`）罗列这些事实，保留的同类数值只在场所不报告时生效（文件注释中注明）。

各文件注释标明数值来源；属于券商默认值而非交易所规则的（佣金率），以及未核实的数值（`UNVERIFIED`），均在注释中注明。逐值的来源、生效日期与核实状态见下“来源表”。

## 能力声明（`capabilities`）

每个内置 profile（`market/rule/profile/profiles/*.yml`）必须带 `capabilities` 块：`adj_factors`、`continuous`、`options`、`fundamentals` 四个布尔值（引擎对该市场是否有对应路径，不代表某个库里有数据）与 `evidence`（`e2e`：真库端到端/等价测试；`rules`：规则取值测试；`paper`：走纸面账户路径（准入、成交守卫、费用、账本，模拟场所）的测试，不参与 `maturity`，不代表真实券商下单；均写成 `<包目录>:<TestName>`）。`rule.Capabilities.Maturity()` 由证据推出验证状态：有 `e2e` 为 `verified`，只有 `rules` 为 `rules_verified`，都没有为 `declared`；没有另一张手写表。`Resolver.Profile` 的 `ProfileInfo.Capabilities` 返回副本，扩展（`extends`）的 profile 未声明时继承基础 profile 的。守卫：`TestEveryProfileDeclaresCapabilities`（每个内置 profile 都声明，证据必须是仓库内真实存在的测试函数）、`TestMaturityIsDerivedFromEvidence`、`TestDocsCapabilityTableMatchesDeclarations`（bandoc `guide/multi_market.md` 两种语言的能力表与声明逐行相等）。读侧（`readmodel.ListProfiles`、`tool capabilities --json`）见 [02](02_data_storage.md) §15「只读读模型」。

## 来源表（已核实的规则值）

来源均为交易所、监管机构或券商的公开页面/文件。**强制**：交易所/监管规定，必须精确且带生效日期；**默认**：券商或场所协商值，profile 只给出带标注的起点，用 `markets.<label>.rules`（见 `config/market_rules.go`）或场所费用表（`venues.<id>.fees`）覆盖。`market/rule/verified_values_test.go` 以表驱动断言下表中进入 profile 的数值。

| 值（profile） | 来源 | 生效日期 | 类型 / 状态 |
|---|---|---|---|
| SEC 第 31 条费：每百万卖出额 22.90 美元（至 2023-02-26，未建模）/ 8.00 / 27.80 / 0.00 / 20.60（`us_stock.sec_fee`；2023-02-27 之前按 8.00 近似） | SEC Fee Rate Advisories：https://www.sec.gov/rules-regulations/fee-rate-advisories ，FY2025 https://www.sec.gov/rules-regulations/fee-rate-advisories/2025-2 ，FY2026 令 https://www.sec.gov/files/rules/other/2026/34-104909.pdf ，FY2024 #2 https://www.sec.gov/news/press-release/2024-47 | 2023-02-27、2024-05-22、2025-05-14、2026-04-04 | 强制，已核实（2023-02-27 之前 UNVERIFIED） |
| FINRA TAF 股票：每股 0.000166、每笔最高 8.30（2024–2025）；0.000195 / 9.79（2026–2028）；2026-10-01 至 2026-12-31 为 0；2029 起 0.000232 / 11.61，2030 0.000240 / 12.05，2031 0.000249 / 12.50（2029 起未录入 profile，因为无时间的成交取最后一档） | https://www.finra.org/rules-guidance/rulebooks/corporate-organization/section-1-member-regulatory-fees ，时间表 https://www.finra.org/rules-guidance/rule-filings/sr-finra-2024-019/fee-adjustment-schedule ，暂停 https://www.finra.org/rules-guidance/rule-filings/sr-finra-2026-021 （SR-FINRA-2026-020/021，备案即生效） | 2024-01-01、2026-01-01、2026-10-01、2027-01-01 | 强制，已核实（2024 年之前 UNVERIFIED：2023 年之前按 2024 值） |
| FINRA TAF 期权：每张 0.00279（2024–2025）；0.00329（2026–2028）；2026-10-01 至 2026-12-31 为 0；仅卖出、无单笔封顶（`us_stock` 期权类规则的 `finra_taf`） | 同上 Section 1 与时间表（2029 起 0.00390 / 0.00404 / 0.00420，未录入） | 同上 | 强制，已核实（2024 年之前 UNVERIFIED）。OCC 清算费、期权监管费、CAT 费未建模 |
| Regulation NMS 规则 612：1 美元以下 tick 0.0001，1 美元及以上 0.01；半美分 tick 修订的合规日已顺延到 2027 年 11 月第一个营业日，目前不生效（`us_stock.ticks`） | SEC 豁免令 https://public-inspection.federalregister.gov/2026-11997.pdf （此前 2025-10-31 令 https://www.govinfo.gov/content/pkg/FR-2025-11-17/html/2025-19926.htm ） | 2027-11 | 强制，已核实（只核对了合规日调整，规则 612(b) 本身为公知条文） |
| 美股 T+1 结算（`us_stock.cash_days: 1`；美国公司债同） | SEC T+1 FAQ https://www.sec.gov/exams/educationhelpguidesfaqs/t1-faq （规则 15c6-1） | 2024-05-28 | 强制，已核实（公司债由规则文本推断，未见逐条表述） |
| 上市股票期权空头保证金：权利金 + max(20%×标的 − 虚值额, 10%×标的（看涨）/行权价（看跌））；宽基指数期权 15%（`margin.option`） | Cboe 策略保证金表 https://www.cboe.com/us/options/strategy_based_margin ，FINRA 规则 4210(f)(2)(E) https://www.finra.org/rules-guidance/rulebooks/finra-rules/4210 | 1988-06-06 起（Cboe 手册） | 强制下限，已核实；券商自定要求更高，宽基指数 15% 未区分。加密期权沿用为占位，UNVERIFIED |
| 美股佣金 0.005 美元/股、每单最低 1 美元、最高 1%（`us_stock.commission`） | IBKR Pro Fixed https://www.interactivebrokers.com/en/pricing/commissions-stocks.php | 现行 | 默认（券商），已核实为该券商的公开价 |
| 美股期权佣金 0.65 美元/张（月量 ≤10,000 张）、每单最低 1 美元 | IBKR Pro https://www.interactivebrokers.com/en/pricing/commissions-options.php | 同上 | 默认（券商），已核实为该券商的公开价 |
| 美国期货佣金 0.85 美元/张（`us_future.commission`） | IBKR Fixed https://www.interactivebrokers.com/en/pricing/commissions-futures.php | 同上 | 默认（券商），已核实 |
| NFA 评估费：每张每边 0.02 美元（2026-07-01 前），0.01（2026-07-01 至 2027-06-30），0.02（2027-07-01 起）（`us_future.nfa_fee`） | https://www.nfa.futures.org/faqs/members/nfa-assessment-fees.html | 2026-07-01、2027-07-01 | 强制，已核实（0.02 的起始日 UNVERIFIED） |
| 港股价位表 Part A：0.25 以下 0.001；0.25–10 为 0.005（0.5–10 自第二阶段起，此前 0.01）；10–20 为 0.01、20–50 为 0.02（第一阶段起，此前 0.02/0.05）；50–100 0.05；100–200 0.1；200–500 0.2；500–1000 0.5；1000–2000 1；2000–5000 2；其上 5 | HKEX 现行表 https://www.hkex.com.hk/News/Market-Consultations/2016-to-Present/June-2024-Review-of-Minimum-Spreads/Consultation-Paper ，降幅页 https://www.hkex.com.hk/Services/Trading/Securities/Overview/Trading-Mechanism/Reduction-of-Minimum-Spreads ，第二阶段通函 CT/104/26 https://www.hkex.com.hk/-/media/HKEX-Market/Services/Circulars-and-Notices/Participant-and-Members-Circulars/SEHK/2026/CT10426E.pdf | 第一阶段 2025-08-04，第二阶段 2026-08-03 | 强制，已核实；第二阶段为通函宣布的上线日，未找到上线后的通告。价位表不分历史时期；边界价在交易所属下档、模型属上档，边界价同在两档网格上，无影响 |
| 港股 ETF 价位表 Part D：1 以下 0.001；1–5 0.002；5–10 0.005；10–20 0.01；20–100 0.02；100–200 0.05；200–500 0.1；500–1000 0.2；1000–2000 0.5；其上 1（`hk_stock` 的 ETF 规则）。固定收益 ETF 可选 Part B（0.05），须由 `Spec.Ticks` 提供 | HKEX 通函 https://www.hkex.com.hk/-/media/HKEX-Market/Services/Circulars-and-Notices/Participant-and-Members-Circulars/SEHK/2019/ETP_0042019_e.pdf | 2020-06-01 | 强制，已核实 |
| 港股印花税 0.1%（双边，向上取整到元）：0.1% → 2021-08-01 起 0.13% → 2023-11-17 起 0.1%；ETF 免 | 税务局 https://www.ird.gov.hk/eng/pdf/sd_stock_rates.pdf ，HKEX CT/158/2023 https://www.hkex.com.hk/-/media/HKEX-Market/Services/Circulars-and-Notices/Participant-and-Members-Circulars/SEHK/2023/ce_SEHK_CT_158_2023.pdf | 2021-08-01、2023-11-17 | 强制，已核实（2021-08-01 的上调为公知史实，只核对了 2023-11-17 的下调） |
| 港交所交易费 0.00565%/边；证监会征费 0.0027%/边；会财局征费 0.00015%/边（适用于所有上市证券） | HKEX 费用页 https://www.hkex.com.hk/Services/Rules-and-Forms-and-Fees/Fees/Securities-(Hong-Kong)/Trading/Transaction | 2023-01-01（此前 0.005% 加每笔 0.50 港元交易征费，未建模）、2014-11-01、2022-01-01 | 强制，已核实 |
| CCASS 股票结算费 0.002%（最低 2、最高 100 港元）→ 0.0042%（无最低最高） | HKSCC 2025-02-21 通函；HKEX 信息页 https://www.hkex.com.hk/-/media/HKEX-Market/News/News-Release/2025/250221news/New-SSF-Structure-Infosheet-30-Jun-2025-EN.pdf ；费率数字取自 Computershare 与 Public Bank 通知 | 2025-06-30 | 强制，部分核实（HKEX 原文未能读取，数字来自二手通知） |
| 港股佣金 0.03%、每单最低 3 港元 | 无公布价目（经纪自定） | - | 默认，UNVERIFIED（仅为典型值） |
| A 股印花税：卖出 0.05%（2023-08-28 起），此前 0.1%（2008-09-19 起仅卖方） | 财政部/税务总局公告（财联社转述 https://www.cls.cn/detail/2434164 ）；公告原文未取得 | 2023-08-28 | 强制，部分核实（二手来源） |
| A 股过户费 0.001%/边（2022-04-29 起），此前 0.002% | 中国结算通知（人民网转述 https://finance.people.com.cn/n1/2022/0429/c1004-32411923.html ） | 2022-04-29 | 强制，部分核实（二手来源） |
| A 股交易经手费 0.00341%/边（此前 0.00487%）；已含于默认佣金 | 证监会 https://www.csrc.gov.cn/csrc/c100028/c7426794/content.shtml | 2023-08-28 | 强制，已核实 |
| 证监会证券交易监管费 0.002%、佣金上限 0.3% | 未取得原文 | - | UNVERIFIED |
| A 股佣金 0.025%、每单最低 5 元；交易所债券佣金 0.005% | 无公布价目（券商自定） | - | 默认，UNVERIFIED（典型零售值） |
| A 股买入 100 股整数倍、不足 100 股的余额一次性卖出（规则 3.3.8）；A 股 tick 0.01、基金 0.001（3.3.11）；主板涨跌幅 10%（3.3.13），首发上市后前 5 个交易日不设涨跌幅（3.3.13）；科创板涨跌幅 20%、前 5 个交易日不设、单笔不低于 200 股、不足 200 股的余额一次性卖出（6.6–6.7） | 上交所《交易规则》（2026 年修订征求意见稿，相关条款未变）https://www.sse.com.cn/lawandrules/publicadvice/c/10814803/files/71bfbfbb71724cb4827af903e4fcad61.docx | 2026-07-06 起施行修订版 | 强制，已核实 |
| 主板风险警示股涨跌幅 5% → 10%；创业板/科创板风险警示股 20%、北交所 30% 不变；基金收盘集合竞价；盘后固定价格交易扩展到全部 A 股与 ETF | 证监会上海监管局转载 https://www.csrc.gov.cn/shanghai/c105566/c7643909/content.shtml | 2026-07-06 | 强制，已核实（二手转载）。涨跌幅由场所事实 `Spec.LimitUpPct` 提供，profile 不含 |
| ETF：T+0 为债券、黄金、跨境、货币 ETF，股票 ETF T+1；最小买卖 100 份；价位 0.001 | 上交所 ETF 常见问题 https://www.sse.com.cn/assortment/fund/etf/question | 现行 | 强制，已核实。T+N 为逐基金事实（`Spec.SellLock`），profile 保持 T+1 默认 |
| ETF 涨跌幅 10%，跟踪科创/创业板的基金 20% | 上交所规则 3.3.13、6.6（同上） | 现行 | 强制，已核实；由 `Spec` 给出 |
| 创业板涨跌幅 20%、上市前 5 个交易日不设；北交所 30%、起买 100 股并以 1 股递增、上市首日不设；其余板块细节 | 仅二手报道（深交所/北交所规则原文未取得） | - | UNVERIFIED（板块事实由 banexg 的交易所公开规则表提供） |
| 交易所债券/可转债：10 张一手、tick 0.001、T+0、免印花税与过户费 | 债券交易规则原文未取得 | - | UNVERIFIED |
| 股指期货：IF/IH 乘数 300、IC/IM 乘数 200；交易手续费成交额 0.0023%，平今 0.023% | 中金所收费一览表 http://www.cffex.com.cn/cn/zjssf/20240701/39212.html ，通知 http://www.cffex.com.cn/jystz/20230317/31868.html | 平今 2023-03-20 | 强制（交易所部分，不含期货公司加收），已核实。2026-06-01 起的梯度申报费未建模 |
| 螺纹钢 rb：乘数 10、交易手续费 0.01%，收费表无单独平今费率 | 上期所收费一览表 https://www.shfe.com.cn/reports/businessdata/feeandcharges/202501/t20250102_824218.html | 现行（套保减半、合约月份例外以通知为准） | 强制（交易所部分），已核实；逐合约临时调整未建模 |
| 国内期货兜底佣金 0.01%、兜底保证金率 12% | 交易所按品种公布并经常调整（如 rb 一般持仓 7%，自 2026-05-19） | - | 默认，UNVERIFIED（通用占位） |
| CME 交易所费（1.38 美元/张，微型 0.35）、微型佣金 0.25、美国期货兜底保证金率 10% | CME 费用表 PDF 未能读取；SPAN 保证金按品种 | - | UNVERIFIED |
| 外汇保证金 3.33%（主要货币对 30:1）；CFD 5%（主要指数 20:1）；个股 20%（5:1）；其余指数 10%，加密 50% | ESMA https://www.esma.europa.eu/press-news/esma-news/esma-adopts-final-product-intervention-measures-cfds-and-binary-options | 2018 起（续期） | 监管上限（欧盟零售），已核实；美国零售 2%/5%（NFA）UNVERIFIED |
| 加密现货 0.1%/0.1%（Binance 常规用户） | https://www.binance.com/en/fee/schedule | 现行 | 默认（场所），已核实 |
| 加密合约 0.02% 挂单/0.05% 吃单、最大杠杆 20、维持保证金率 0.5%、期权 0.03% | Binance 帮助页仅作示例，实时费率表未能读取 | - | 默认，UNVERIFIED |
| 债券：价格按面值百分比（国债以 32 分之一报价，99-16 = 99.5），乘数 0.01；TreasuryDirect 以 100 美元为递增 | CME 与 FINRA 教育页（二手）；https://paymentintegrity.treasury.gov/marketable-securities/buying-a-marketable-security | - | UNVERIFIED（数量单位/报价约定依赖场所元数据，`QtyUnit`） |
| 债券佣金 0.002%、每单最低 5 美元 | IBKR 债券收费页未读取 | - | 默认，UNVERIFIED |

按板块区分的 A 股事实（涨跌幅、起买量与递增量、新股无涨跌幅天数、ST 带宽）属于场所事实，由 `Spec`（来自 banexg 加载市场时合并的交易所公开规则 `banexg.ApplyExchangeRules`，按 MIC、板块与风险警示状态填值）提供，profile 的 `match` 无法区分板块或 ST 状态，因此 profile 只保留主板兜底值（见 `cn_stock.yml` 注释）。该规则表按板块给出涨跌幅（主板 10%），未区分风险警示股（`Market.Status = risk`）；2026-07-06 起主板风险警示股与主板同为 10%，创业板/科创板/北交所风险警示股带宽不变。

## 扩展与修改指南

- **新增市场**：在 `market/rule/profile/profiles/` 加一个 YAML 文件即可，无需改 Go 代码；文件名不参与解析，以 `name` 为准。内嵌后即可作为 `markets` 的标签或 `profile` 值使用。
- **调整**（Go 侧；`markets.<label>.profile` 只接受内嵌 profile 名，配置没有加载 profile YAML 的键）：在 YAML 中写同名 profile 叠加，或用 `extends` 派生新 profile；单个品种用 `match.symbol` 规则或 `Spec.Override`（`profile.ParsePatch` 接受 YAML/JSON）。
- **新增规则字段**：在 `types.go` 的组件类型加字段（带 `rule` 标签），在 `ruleset.go` 的 `validate` 校验、`expand` 编译为 `RuleSet` 的私有字段，同步更新本文与 profile。若场所元数据能提供它，再给 `Spec` 加对应事实（0 有意义时用 `Tri`/`Count`/`Rate`）、在 `profile.go` 的 `specFacts` 写入事实层、在 `types.go` 的 `specScalarsOf` 加入比较，并在 `rulemap.RuleSpec` 填值。
- **新增费用计费方式**：扩展 `fee.go` 的 `basis` 枚举与 `Fee` 中的分支。

## 已知限制与设计取舍

- 费用自带生效日期。手数、步长、最小数量/成交额、tick、杠杆与费率等落库事实随品种版本变化：回测按 bar 时间用 `Catalog.RuleSetAt` 取当时的版本编译出的规则集（见 02 §10）；没有配置 `market_snapshot` 的离线回测由存储的品种主表合成市场表（`orm/catalog/master_markets.go`），规则仍按此时点取，主表缺事实的品种以 `ErrFactsMissing` 拒绝；T+N、结算周期、tick 阶梯以外的 profile 层不分历史时期，需由 `Spec` 或覆盖规则给出当时的值。
- 同一订单的成交若跨越费率生效日，各笔按各自时间取费率，订单累计最低/封顶按最新一笔的参数判定。
- `Spec` 中普通数值（最小数量、最小金额、乘数、tick 等）的 0 仍表示未知；需要显式为 0 时用品种规则或 `Spec.Override`。T+N、结算周期、可否做空、涨跌停、费率的"已知的 0/否"由 `Count`/`Tri`/`Rate`/`RatesKnown` 表达。
- 保证金金额与场所费用的币种不做折算：每张保证金金额按结算币理解（`SpecMargin.Currency` 只是带出），`SpecMargin.Source` 为交易所标准时不含券商加收，需要时用覆盖规则调高。
- `cover: close` 下今/昨仓拆分与平今费用只能估计（见"今/昨仓平仓方式"）。
- `min_buy_qty` 不是 `buy_qty_step` 的整数倍时，网格以最小量为起点，结果是两个浮点数之和，不再经十进制网格校正。
- 分档保证金按整笔名义价值所在档位取单一费率，不做分段累进。
- `close_all` 零股规则只允许"卖出全部可卖量"时带零股，其余减仓按整手取整。
- 费用币种为 `base`/`received`（买入）时，按金额计费的组件改按数量计费；`max_rate` 封顶仍以结算币名义价值计算。
- 首次编译一个品种需要合并并解码 YAML 节点（约 0.2 ms），适合启动时批量解析，不适合在热路径上对未缓存品种调用 `Resolve`。
