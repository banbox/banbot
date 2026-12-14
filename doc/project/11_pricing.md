# pricing 模块：债券与期权定价的纯函数

> 基准：当前工作区源码（`market/pricing/`）。纯包：只依赖标准库，不依赖任何 banbot 包与第三方库（`internal/archtest` 的 `TestPurePackagesImportStdlibOnly`，`pureAllowed["market/pricing"]` 为空），位于 L1（`layerOf`，`TestLayerRules`）；可独立编译与测试（`go test ./market/pricing/`）。所有函数无状态、无全局可变数据，并发安全。

## 定位与职责

- 提供债券（应计利息、净价/全价与到期收益率互算、久期与凸性、贴现债券）、收益率曲线（按期限插值、利差）、欧式期权（BSM、Black-76、希腊字母、隐含波动率）的解析计算。
- **不负责**：行情与数据获取、交易日历与节假日调整、浮动利率债与通胀挂钩债、含权债券与可转债、美式期权与奇异期权、波动率曲面、仓位与风控。
- 时间一律用 `Date`（日历日，无时区）或"年"（期权）；利率一律是小数（`0.045` = 4.5%）。

## 调用方

- `strat/job_option_bond.go`：策略的期权/债券接口（`job.Facts().Option()`/`Bond()`/`YieldCurve`，见 [04](04_strategy_runtime.md) §6c）用 `BSM`/`BSMGreeks`/`ImpliedVolBSM`/`Intrinsic`、`Bond`、`ParseDayCount`、`DateOf`、`Curve`。
- `execution/ledger/bond.go`：债券账本用 `Bond`、`ParseDayCount` 与 `DateOf` 计算应计利息。
- `orm/refdata/yield_curve_at.go`：按时点从收益率曲线序列构造 `Curve`（`NewCurve`）。

## 文件地图

| 文件 | 作用 |
|---|---|
| `date.go` | `Date`（自 1970-01-01 起的天数，前推格里高利历）及日历运算 |
| `daycount.go` | `DayCount`、`ParseDayCount`、`DaysBetween`、`YearFraction` |
| `bond.go` | `Bond`、票息日程、应计利息、收益率/价格互算、久期凸性、贴现债券（`Bill*`） |
| `curve.go` | `ParseTenor`、`Curve`、`BondSpread` |
| `option.go` | `BSM`、`Black76`、`Greeks`、隐含波动率 |
| `*_test.go` | 表驱动测试：公开参考值与自洽性测试分组（见"参考来源"）；`curve_test.go`、`daycount_test.go`、`date_test.go`、`bond_test.go`、`option_test.go` |

## 日期与计息基础

- `NewDate(y, m, d)`（越界的月日按 `time.Date` 规则归一）、`DateOf(t)`（取 `t` 自身时区的日历日）、`YMD()`、`Time()`（UTC 零点）、`AddDays`、`AddMonths`（日截断到月末：1 月 31 日 + 1 月 = 2 月末）、`Sub`（天数差）、`Before`/`After`/`Weekday`/`String`（ISO）。
- `DayCount` 取值与 `ParseDayCount` 映射（不区分大小写，容忍空格、下划线、连字符，`ACTUAL` 等同 `ACT`）：

| 常量 | 含义 | 可解析的名字 |
|---|---|---|
| `ActActICMA` | 债券 ACT/ACT：天数 /（`freq` × 所在票息期实际天数），整期恰为 `1/freq` | `ACT/ACT`、`ACT/ACT ICMA`、`ACT/ACT ISMA`、`ACT/ACT BOND` |
| `ActActISDA` | 按日历年拆分，各段除以 365/366 | `ACT/ACT ISDA`、`ACT/ACT HISTORICAL` |
| `Act365F` | 实际天数 / 365 | `ACT/365`、`ACT/365F`、`ACT/365 FIXED` |
| `Act360` | 实际天数 / 360 | `ACT/360` |
| `Thirty360US` | 30/360 美国债券（NASD），含二月末规则 | `30/360`、`30/360 US`、`30U/360`、`30/360 BOND` |
| `Thirty360E` | 30E/360 欧洲债券：两端 31 日取 30 | `30E/360`、`30/360 EURO` |
| `Thirty360EISDA` | 30E/360 ISDA：任一月末（含二月末）取 30；不处理 ISDA 对到期日的例外 | `30E/360 ISDA`、`30/360 ISDA` |

- `30/360 US` 规则顺序：两端都是二月末则 `D2=30`；起点是二月末则 `D1=30`；`D2=31` 且 `D1>=30` 则 `D2=30`；`D1=31` 则 `D1=30`。
- `DaysBetween(dc, d1, d2)` 返回天数分子（ACT 系为实际天数，30/360 系为 30/360 天数）。
- `YearFraction(dc, d1, d2, periodStart, periodEnd, freq)`：仅 `ActActICMA` 使用后三个参数，要求 `[d1,d2]` 落在 `[periodStart, periodEnd]` 这一个票息期内；票息期无效或 `freq<=0` 时回退 `ActActISDA`。`d2<d1` 时 ISDA 返回负值。

## 债券

`Bond{Face, Coupon, Freq, Issue, Maturity, DayCount}`：`Coupon` 为年化票息率，`Freq` 为每年付息次数（1/2/3/4/6/12，`0` = 零息）。`Face` 只缩放 `AccruedInterest`、`CouponAmount`、`Cashflows`；所有价格（净价、全价、`AccruedPct`）一律按面值 100。`Valid()` 校验面值、票息、`Freq`（须整除 12）、`Issue < Maturity`、计息基础。

### 票息日程

- `CouponDates()`：**从 `Maturity` 向前**按 `12/Freq` 个月逐期生成，取严格晚于 `Issue` 的日期（含 `Maturity`），升序返回。每个日期直接由 `Maturity` 推算，不累积截断漂移。
- 月末规则：`Maturity` 是月末（如 2030-02-28、2030-08-31）时所有日期取各自月份的最后一天；否则保持到期日的"日"，月份不够长时截断（到期 8 月 30 日 → 2 月 28/29 日，8 月仍是 30 日）。
- 日程**始终规则**：不支持首期长/短票息（stub）、末期长/短票息等不规则日程。`Issue` 只用于剔除不付息的日期与应计利息的起点判断。
- `Period(settle)`：包含 `settle` 的票息期 `[prev, next)`；首期的 `prev` 是名义起点，可早于 `Issue`；`settle` 恰为票息日则进入新的一期；`settle >= Maturity` 返回 `ok=false`。零息债返回 `[Issue, Maturity)`。
- `CouponAmount() = Face*Coupon/Freq`；`Cashflows(settle)`：`settle` 之后的各期票息（按 `Face`），最后一笔含本金。零息债只有 `[Maturity, Face]`。

### 应计利息

`AccruedInterest(settle)`（货币单位，按 `Face`）自当前票息期的**名义起点**起算（首期票息按整期票息处理）：

- `ActActICMA`：`CouponAmount × 已过天数 / 票息期天数`；
- 其它：`Face × Coupon × YearFraction(prev, settle)`（Act365F/Act360 为天数/365 或 360，30/360 系为 30/360 天数/360，`ActActISDA` 按年拆分）。

`settle` 早于 `Issue`、`>= Maturity`、零息债一律为 0。`AccruedPct = AccruedInterest / Face × 100`。

### 价格与收益率（街头惯例，与 Excel `PRICE`/`YIELD` 一致）

收益率为年化、每年复利 `Freq` 次。`DirtyFromYield(settle, y)`：

- `w = days(settle, next) / E`，`days` 按债券的计息基础，`E` 为一期长度：`ActActICMA`/`ActActISDA` 取票息期实际天数，`Act365F` 取 `365/Freq`，`Act360` 与 30/360 系取 `360/Freq`；
- 全价 `= Σ cf_j / (1 + y/Freq)^(w+j)`，每期现金流为 `100*Coupon/Freq`，最后一笔加 100；
- `settle` 位于**最后一个票息期**时用 Excel 的单利式：`(100 + 票息) / (1 + w*y/Freq)`；
- 零息债（`Freq=0`）：`t = YearFraction(settle, Maturity)`（`ActActICMA` 无票息期，回退 ISDA）；`t <= 1` 年用货币市场式单利 `100/(1+y*t)`，否则按年复利 `100/(1+y)^t`；
- 净价 `CleanFromYield = 全价 − AccruedPct`。非法债券或 `settle >= Maturity` 返回 NaN。

`YieldFromPrice(settle, clean)`：求使 `全价 = 净价 + AccruedPct` 的收益率；带括号区间的安全牛顿法（牛顿步越界即二分），价格误差 ≤ 1e-13（价格大于 1 时为相对值），未收敛返回 `ErrNoConvergence`。拒绝非正/非有限价格、`settle >= Maturity`、非法债券；价格超出可行区间返回包装了 `ErrPriceOutOfBounds` 的错误。

风险指标（基于全价，同一套惯例）：

- `MacaulayDuration`：现金流现值加权的平均时间（年）；
- `ModifiedDuration = −(dP/dy)/P`，复利模式下等于 `Macaulay/(1+y/Freq)`（即 Excel `MDURATION`）；单利模式（最后一期、一年内零息）为该公式的精确导数；
- `Convexity = (d²P/dy²)/P`（年²，二阶导数除以全价）。

### 贴现债券（国库券）

- `BillPriceFromDiscount(settle, maturity, d) = 100 × (1 − d × 天数/360)`（Excel `TBILLPRICE`）；
- `BillYieldFromPrice = (100−P)/P × 360/天数`（Excel `TBILLYIELD`，货币市场 360 基础）；
- `BillEquivalentYield`（Excel `TBILLEQ`）：天数 ≤ 182 为 `365d/(360 − d×天数)`；更长按半年复利的二次方程求根：`a = 天数/730 − 0.25`，`b = 天数/365`，`c = (P−1)/P`（`P = 1 − d×天数/360`），`y = (−b + √(b²−4ac)) / 2a`。
- 以上三个函数在 `settle >= maturity`、价格非正、期限超过一年（仅 `TBILLEQ`）时返回 NaN。

## 收益率曲线

- `ParseTenor(s) (years, ok)`：数字（正，可带小数）加后缀 `D`/`W`/`M`/`Y`，不区分大小写；换算 `天/365`、`周/52`、`月/12`、`年`。
- `NewCurve(map[tenor]yield)`：忽略无法解析的期限与非有限收益率；可用点少于 1 个报错；多个标签折算为同一年限（如 `12M` 与 `1Y`）时取字符串序靠后的一个，结果确定。`Tenors()` 返回升序期限副本。
- `At(years)`：相邻期限间对收益率**线性插值**；超出 `[最小期限, 最大期限]` 返回 `ok=false`。`AtClamped` 对外延做水平外推。`AtTenor(label)` 先解析再 `At`。
- `BondSpread(yield, curve, years) = yield − curve.At(years)`（小数，`0.002` = 20bp）；曲线为 `nil` 或期限在曲线之外返回 `ok=false`。

## 期权

时间为年，利率与股息率为连续复利，`sigma` 为年化小数；`Call = 1`、`Put = -1`。

- `Intrinsic(kind, u, K) = max(kind×(u−K), 0)`。
- `BSM(kind, S, K, T, r, q, sigma)`：带连续股息率/外币利率 `q` 的 Black-Scholes-Merton。`T <= 0` 返回内在价值；`sigma <= 0` 或 `S`/`K` 非正返回确定性极限 `max(w×(S·e^{−qT} − K·e^{−rT}), 0)`；不返回 NaN。
- `Black76(kind, F, K, T, r, sigma)`：期货/远期期权，贴现 `e^{−rT}`；退化规则同上（折现的内在价值）。
- `Greeks` 的口径（`BSMGreeks`、`Black76Greeks`）：

| 字段 | 含义 |
|---|---|
| `Delta` | 对标的价格（Black-76 为对 `F`）的一阶导数 |
| `Gamma` | 对标的价格的二阶导数 |
| `Vega` | 对 `sigma` 的导数，**每 1.00（100 个波动率点）**；每 1 个点除以 100 |
| `Theta` | `−dV/dT`，**每年**；每日历日用 `ThetaPerDay() = Theta/365` |
| `Rho` | 对利率的导数，**每 1.00**；每 1 个百分点除以 100 |

  Black-76 的 `Rho` 固定 `F`，等于 `−T × 价格`；`Theta` 在 `F` 固定下对 `T` 求导。`T <= 0` 返回阶跃 Delta 与零其它项；`sigma <= 0` 返回确定性极限的导数。
- `ImpliedVolBSM(kind, price, S, K, T, r, q)`、`ImpliedVolBlack76(kind, price, F, K, T, r)`：以 `[1e-9, 上界]` 为括号的安全牛顿法（牛顿越界或收敛慢即二分），因此深度实值/虚值（vega 极小）也收敛；对 sigma ∈ [0.01, 5] 的宽广价值度网格，往返精度 1e-8。`T <= 0` 返回 `ErrExpired`；价格不严格位于（折现内在价值，上界）之间返回包装了 `ErrPriceOutOfBounds` 的错误（上界：看涨为 `S·e^{−qT}`，看跌为 `K·e^{−rT}`；Black-76 为折现的 `F` 或 `K`），此时波动率为 0 或无穷。
- 标准正态分布函数用 `math.Erfc`，无查表。

## 参考来源

测试分两组：**公开参考值**（每个数值在用例处注明出处）与**自洽性测试**（无外部来源：看涨看跌平价、有限差分希腊字母与久期凸性、价格与收益率往返、30/360 与票息日程规则、折价债券分支等）。

已对照来源核实的参考值：

| 用例 | 数值 | 来源 |
|---|---|---|
| Excel `PRICE` | 2008-02-15 / 2017-11-15、票息 5.75%、收益率 6.5%、半年付、basis 0 → 94.63 | Microsoft Support，PRICE function（support.microsoft.com/en-us/office/price-function-3ea9deac-8dfa-436f-a7c8-17ea02c21b0a），页面仅给两位小数 |
| Excel `YIELD` | 2008-02-15 / 2016-11-15、票息 5.75%、价格 95.04287、basis 0 → 6.5% | Microsoft Support，YIELD function（…/yield-function-f5f5ca43-c4bd-434f-8bd2-ed3c9727a4fe） |
| Excel `DURATION` | 2018-07-01 / 2048-01-01、票息 8%、收益率 9%、半年付、basis 1 → 10.9191453 | Microsoft Support，DURATION function（…/duration-function-b254ea57-eadc-4602-a86a-c8e369334038） |
| Excel `MDURATION` | 2008-01-01 / 2016-01-01、票息 8%、收益率 9%、basis 1 → 5.736 | Microsoft Support，MDURATION function（…/mduration-function-b3786a69-4f20-469a-94ad-33e5b90a763c） |
| Excel `COUPDAYBS` | 2011-01-25 / 2011-11-15、半年付、basis 1 → 71 天 | Microsoft Support，COUPDAYBS function（页面编号 eb9a8dfb-2fb2-4c61-8e5d-690b320cf872） |
| Excel `TBILLYIELD` | 2008-03-31 / 2008-06-01、价格 98.45 → 9.14% | Microsoft Support，TBILLYIELD function（…/tbillyield-function-6d381232-f4b0-4cd5-8e97-45b9c03468ba） |
| Excel `TBILLEQ` | 同上、贴现率 9.14% → 0.09415 | Microsoft Support，TBILLEQ function（…/tbilleq-function-2ab72d90-9b4d-4efe-9fc2-0f81f2c19c8c） |
| Hull BSM 例 | S=42、K=40、r=10%、sigma=20%、T=0.5 → 看涨 4.76、看跌 0.81 | Hull《Options, Futures, and Other Derivatives》Black-Scholes-Merton 一章（版本与例号未能从原书核实）；同值见 HP-12C 手册（manualslib.com/manual/257000/Hp-12c.html，第 201 页） |
| Hull 希腊字母例 | S=49、K=50、r=5%、sigma=20%、T=20 周的看涨：Gamma 0.066、Theta −4.31/年、Vega 12.1 | 引自 Hull 的课件（chung-jiwoong.github.io/BUSS386/notes/11_greeks/B386_Lec11_Greeks.pdf；rdrr.io/github/grfiv/ustreasuries 的 black-scholes-merton 说明），原书页码未核实 |

日计数规则出处：ISDA 2006 Definitions §4.16 与 Wikipedia "Day count convention" 的 30/360 规则表；测试里的天数由规则手算，属规则校验而非外部数值。

**未能核实、未作为公开参考值**：Excel `TBILLPRICE` 的 98.45（只作为自洽性检查，与已核实的 `TBILLYIELD` 输入一致）；Excel `PRICE` 的完整精度 94.63436162 与 Hull 例中的 Delta 0.522、Rho 8.91、Haug《The Complete Guide to Option Pricing Formulas》的 S=60/K=65 例（2.1334）、Hull 的 Black-76 期货看跌例（1.12）——这些数字没有可核对的来源，测试中未使用。

## 未实现与限制

- 日程规则且从到期日向前生成；无首期/末期不规则票息、无按发行日起算的短首期票息（首期按整期票息计）。
- 无浮动利率债、通胀挂钩债、含权债、可转债；无节假日调整与结算日规则（T+N）；无美式期权。
- 收益率惯例只有"每年复利 `Freq` 次"一种（零息债除外）；不提供连续复利或单利收益率换算。
- `ActActICMA` 的 `YearFraction` 只对落在单个票息期内的区间准确。
- `Thirty360EISDA` 不处理 ISDA 文本中对到期日二月末的例外。
- 隐含波动率：价格等于内在价值或上界时波动率是 0 或无穷，按越界处理，不返回 0。
