# 09 交易日历与分桶（calendar/）模块介绍

> 读者：要修改 `calendar/` 或在上层接入日历分桶的开发者或 AI。
> 依据：当前工作区源码。目标架构见 `doc/multi_market_arch.md` §4。

## 定位与职责

`calendar/` 是纯包（只依赖标准库，不依赖 banbot 其它包与 banexg），回答两类问题：

- 某个时刻属于哪个交易日、哪个时段，是否在交易中，下一次开盘/上一次收盘是何时；
- 某个时刻属于某周期的哪根 bar（桶），两个时刻之间有多少根 bar，从某时刻回推 N 根 bar 的起点。

`Calendar` 构建后不可变，可并发读；查询走预计算索引，不分配内存。24x7 市场使用内置的 `FullDay`，所有操作是纯 epoch 取整。包内不出现任何交易所名或市场名，差异全部由传入的交易日数据表达。

不负责：日历的持久化、从 banexg 拉取与类型转换（由上层把 `banexg.TradingDay` 转成 `calendar.Day`）、时区数据库的嵌入（`New` 用 `time.LoadLocation`，可执行文件需带 tzdata；banexg 已 `import _ "time/tzdata"`）。

## 文件地图

| 文件 | 作用 |
|---|---|
| `calendar.go` | `Session`/`Day`/`Options`/`Calendar`，`New` 校验与索引构建，`TradingDay`/`Day`/`Days`/`SessionAt`/`IsOpen`/`NextOpen`/`PrevClose`/`Range`/`Covers`/`Zone`/`Is24x7` |
| `bucket.go` | 周期分类 `tfUnit`、按周期的桶编号 `tfIndex`、`Bucket`/`NextBucket`/`PrevBucket`/`BarsBetween`/`ExpectedBars`/`StartOfBars` |
| `fullday.go` | `FullDay`、`FullDayID` 与 epoch 取整实现 |
| `template.go` | `Template`/`TemplateSpec`、`ExpandTemplates`、`NewFromTemplates` |
| `registry.go` | `Registry`（id → `*Calendar`；`Get`/`Set`/`Delete`/`IDs`） |
| `session.go` `utc_date.go` | UTC 虚拟交易日切与会话窗口原语（`UTCSessionWindow`、数据表 `NamedSession`/`SessionNames`、`InUTCWindow`、`BarInUTCWindow`、`SessionDayIndex`…）与 UTC 日历/月度交割/季节性/跨周期触发纯函数，原在 `btime` |
| `tf.go` `fill.go` | `BuildOHLCV`（按 `Calendar` 分桶合成粗周期，支持额外列求和）、`RoundSecsTF`、`SecsToTfNum`、`FillOHLCVLacks`；`RegisterTimeframes()` 向 banexg 注册 `ws` 周期（显式调用，无 `init()`） |
| `date.go` | YYYYMMDD ↔ epoch 日、星期、周序号等整数日期运算 |
| `annual.go` | 报表年化：`DaysPerYear(endMS, cals...)`（窗口常量 `AnnualWindowDays=365`；组合交易日并集的年化因子）、`PeriodsPerYear(endMS, intervalMS, cals...)`（任意 bar 周期的每年周期数）、`UnionTradingDay(date, cals...)`（日期是否为任一日历的交易日） |

## 核心类型

- `Session{Kind string; Start, End int64}`：一段连续交易时间，`[Start, End)`，UTC 毫秒。`Kind` 取 `KindPre`/`KindOpenAuc`/`KindRegular`/`KindCloseAuc`/`KindPost`/`KindNight`，字符串值与 banexg 一致。
- `Day{Date int32; Sessions []Session; HalfDay bool}`：一个交易日，`Date` 为日历时区下的 `YYYYMMDD`。起始于更早自然日的夜盘，列在它所属的交易日下（周五夜盘列在周一）。
- `Options{BarKinds []string; From, To int32}`：
  - `BarKinds`：成 bar 的时段类型，默认 `regular` + `night`。只有这些时段内的时间算交易时间，`Bucket`/`IsOpen`/`NextOpen`/`PrevClose`/计数都只看它们；`SessionAt`/`TradingDay` 看全部时段。
  - `From`/`To`：声明"交易日列表在该日期区间内是完整的"（区间内未列出的日期即非交易日），默认取首尾交易日。
- `New(days []Day, tz string, opt *Options) (*Calendar, error)`：`days` 按日期升序。以下输入直接报错而不是猜：未知类型、空时段、任意两个时段重叠或跨日乱序、某日没有成 bar 时段、某日零点早于上一交易日最后一个成 bar 时段的结束（即按起始日标注且跨过下一交易日零点的时段，必须改列到它结算的交易日下）。同一交易日内首尾相接的成 bar 时段合并为一段。
- `Registry`：`NewRegistry()` 自带 `FullDayID`（`"24x7"`）→ `FullDay`，且不可覆盖/删除；`Get` 无锁，`Set`/`Delete` 写时复制。实例级，包内除不可变的 `FullDay` 外没有全局状态。

## 分桶语义（`Bucket(tfSecs, ts) (start, end, ok)`）

`tfSecs` 沿用仓库的定长秒数约定（`1d=86400`、`1w=7d`、`1M=30d`、`1Q=90d`、`1y=365d`）。

**日内（`tfSecs < 86400`）**

- 桶锚定在交易日第一个成 bar 时段的开盘，按交易时间累计，每 `tfSecs` 一个桶；午休、夜盘与日盘之间的间隔不计时，桶可以跨间隔。
- 交易日最后一个桶在收盘处截断，不跨交易日。
- `start` 是桶内第一毫秒交易时间的真实时刻，`end` 是最后一毫秒交易时间结束的真实时刻（落在间隔边界时，`start` 取间隔之后、`end` 取间隔之前）。
- `ts` 不在成 bar 时段内时 `ok=false`（时段终点本身不在时段内）。
- 索引以毫秒计，因此秒级周期同样适用。

示例：09:30–11:30、13:00–15:00 的 1h 桶为 09:30–10:30、10:30–11:30、13:00–14:00、14:00–15:00；夜盘 21:00–23:00 加日盘 09:00–10:15、10:30–11:30、13:30–15:00 的 1h 桶为 21–22、22–23、09:00–10:00、10:00–11:15、11:15–14:15、14:15–15:00（截断）。

**日线及以上（`tfSecs` 为 86400 的整数倍，否则 `ok=false`）**

- `start` = 桶内第一个交易日在日历时区的零点，`end` = 桶内最后一个交易日最后一个成 bar 时段的结束。
- 桶覆盖的 `ts` 范围是 `[min(start, 第一个成 bar 时段开盘), end)`，中间的午休、隔夜、周末都算在内；收盘之后到下一个桶之前 `ok=false`。因此带夜盘的交易日，`start` 可能晚于 `ts`（周五 21:30 属于标注为周一零点的日线）。
- 分组规则（`tfUnit`，按顺序判定）：365 天的倍数 = N 年（按 12N 个月）；30 天的倍数 = N 个自然月（3 即季度）；7 天的倍数 = N 个自然周（周一起，周序号从 1970-01-05 起算，与 24x7 的周线对齐）；其余 = N 个交易日，从每年第一个交易日起数，年末最后一组可以不足 N 天。没有交易日的周/月不产生桶。
- 桶依赖的自然周期（整周、整月、从 1 月 1 日起的当年）必须完全落在 `From..To` 覆盖内，否则 `ok=false`——不会用被截断的数据猜桶边界。

**`FullDay`**

所有周期都是定长 epoch 取整桶，与 banexg `AlignTfMSecs` 一致：原点 1970-01-01；3 天的倍数原点为 1970-01-02；其余 7 天的倍数原点为 1970-01-05（周一）。日线及以上在 `FullDay` 上是定长的（`1M` = 30 天），与时段日历的自然周/月不同。交易日为 UTC 日期。

## 其它查询

| 方法 | 语义 |
|---|---|
| `TradingDay(ts) (date, ok)` | `ts` 所属交易日。交易日范围是 `[min(零点, 第一个时段开始), 最后一个时段结束)`（任意类型的时段） |
| `Day(date)` / `Days(from, to)` | 取交易日及其时段；返回的切片与日历共享，只读 |
| `SessionAt(ts)` | 包含 `ts` 的时段（任意类型） |
| `IsOpen(ts)` | 是否在成 bar 时段内 |
| `NextOpen(ts)` | `ts` 之后（严格大于）第一次成 bar 交易开始的时刻，含午休后复盘 |
| `PrevClose(ts)` | `ts` 及之前（小于等于）最后一次成 bar 交易停止的时刻，含午休开始 |
| `NextBucket(tf, ts)` | `ts` 之后开始的第一个桶；把桶的 `start` 传回即可顺序遍历 |
| `PrevBucket(tf, ts)` | 在 `ts` 及之前已结束的最后一个桶 |
| `BarsBetween(tf, a, b) (n, ok)` | 完整落在 `[a, b]` 内的桶数：`start >= a` 且 `end <= b` |
| `ExpectedBars(tf, a, b) (n, ok)` | `start` 落在 `[a, b)` 内的桶数，即按桶起点存储的无缺口序列在该区间应有的行数；非交易时间不产生期望行，所以与实际行数比较只会发现时段内的缺口 |
| `StartOfBars(tf, end, n) (start, ok)` | 从 `end` 回推 n 根完整 bar 的桶起点，满足 `BarsBetween(tf, start, end) == n`（warm-up 回推） |
| `Range()` / `Covers(ts)` | 日历已知的时间范围 `[start, end)`；`FullDay` 为 int64 全范围 |

## 时间网格（`grid.go`，数据路径用）

以毫秒为单位、对 `nil` 安全（`nil` 等同 `FullDay`）的一组方法，替代数据路径上所有 epoch 对齐与 `tf` 长度算术。全天候日历走 epoch 快路径（结果与原 `AlignTfMSecs` 公式逐值相同，含 3d/1w 原点）；时段日历在覆盖范围内按时段计算，范围外回落 epoch。

| 方法 | 语义 |
|---|---|
| `Full()` | 是否全天候（`FullDay` 或 `nil`）；唯一的快慢路径开关 |
| `Align(tfMS, ts)` | `ts` 所在 bar 的标签；非交易时间取下一根 bar 的标签 |
| `BarEnd(tfMS, label)` / `BarOpen(tfMS, label)` | bar 的真实结束时刻 / 第一笔交易可能发生的时刻（日线标签是当地零点，`BarOpen` 是开盘，夜盘时早于标签） |
| `NextBar` / `PrevBar(tfMS, label)` | 相邻 bar 的标签 |
| `FirstBar(tfMS, ts)` | 标签 `>= ts` 的第一根 bar |
| `BarCount(tfMS, a, b)` | 标签落在 `[a, b)` 的期望根数 |
| `BarsBack(tfMS, end, n)` / `BarsAhead(tfMS, start, n)` | 回推 / 前推 n 根 bar 的标签 |
| `Slot(tfMS, shiftMS, ts)` / `SlotDone` | 源行归入的 bar 及其是否已完成（重采样用） |
| `ClosesAt(tfMS, ts)` | 是否有该周期的 bar 恰在 `ts` 结束 |
| `ClosedRanges(a, b)` | `[a, b)` 内没有期望 bar 的区间 |
| `DayOf(tfMS, label)` | 日内 bar 所属交易日的开盘与收盘 |
| `DayLabel(ts)` | 把数据商日线时间戳映射到交易日标签 |
| `IsOpenAt(ts)` / `NextClose(ts)` | 是否在成 bar 时段内 / 当前或下一时段的结束 |
| `HolidaysKnown()` | 节假日是否已知（模板展开的日历为 false，整日缺失不算缺口） |
| `TradingDayAt(ts)` | `ts` 所在交易日的首次开盘与最后收盘（含午休与夜盘到日盘之间；收盘时刻属于当日） |
| `SinceOpen(ts)` / `ToClose(ts)` | 距当日开盘 / 距当日收盘（半日市为提前收盘）的墙上时间毫秒；全天候与非交易日 `ok=false` |

## 范围外行为

- `Range()` 起点 = `min(From 的零点, 第一个时段开始)`，终点 = `max(To 的零点, 最后一个时段结束)`。
- 范围外的任何点查询返回 `ok=false`；`BarsBetween`/`ExpectedBars`/`StartOfBars` 只要端点越界、或结果依赖未完整覆盖的周/月/年，就返回 `ok=false`，不返回部分计数。`StartOfBars` 回推越过日历起点同样 `ok=false`。
- `ok=false` 同时表示"休市"与"未知"，需要区分时用 `Covers(ts)`。

## 模板展开（无数据商日历时的兜底）

`ExpandTemplates(TemplateSpec)` 把循环时段模板展开为 `[]Day`，`NewFromTemplates` 再构建日历并把覆盖范围设为 `From..To`。

- `Template{Kind; Days; Start, End}` 与 banexg `SessionSpec` 同构：`Days` 是起始星期掩码（bit i = `time.Weekday(i)`），`Start`/`End` 是距起始日当地零点的分钟数，`End` 可超过 1440。
- 交易日判定：不在 `Holidays` 中，且有非夜盘模板在该星期开始。`Days == 0` 对日盘表示周一至周五；周末交易需显式给掩码。
- 夜盘模板（`KindNight`）在交易日当晚开始（`Days == 0`），或在掩码指定的星期开始（可以是非交易日，如周日晚），归入其后的第一个交易日。起始日是假日或与所属交易日之间隔着假日时默认不交易（`NightAcrossHoliday` 可保留）。
- `EarlyClose[date] = 分钟`：该日日盘在此分钟截断，之后开始的时段丢弃，并置 `HalfDay`。
- 时刻按当地墙上时间换算，夏令时切换前后 UTC 偏移自动变化。

## 实现要点与不变量

- 成 bar 时段展开为 `segs`（每段带"当日此前累计交易毫秒"和"当日总交易毫秒"），按 1 天网格的 `hint` 表定位"第一个在 `ts` 之后结束的段"，再在同日的少数几段内线性扫描，日内 `Bucket` 不依赖任何按周期的状态。
- 计数与遍历使用按周期的桶编号 `tfIndex`（日内：各交易日之前的桶数前缀和；日线及以上：交易日 → 桶、桶 → 首个交易日、完整桶区间）。`1d`/`1w`/`1M` 在 `New` 时建好，其它周期首次使用时构建一次并以写时复制方式缓存，之后无分配。
- 同一周期的桶按 `start` 与 `end` 同序且互不重叠；`NextBucket` 从任一桶起点出发可无遗漏遍历；`BarsBetween`、`ExpectedBars`、`StartOfBars` 与逐桶枚举结果一致（`TestBucketInvariants` 对多种日历与周期做了穷举对照）。
- 基准（Apple M 系列，`go test -bench . -benchmem ./calendar/`）：`FullDay.Bucket` 约 1.6 ns（裸取整约 0.6 ns），时段日历日内 `Bucket` 约 3.5–8.5 ns，日线约 2.5–4 ns，周/月线约 5–7 ns，`BarsBetween`/`StartOfBars` 约 7–13 ns，均为 0 分配。

## 报表年化与交易日并集

`DaysPerYear(endMS, cals...)` 是组合日频序列的年化因子（Sharpe/Sortino 的每年周期数）：观察 `endMS` 所在 UTC 日起往前 365 个日期，统计其中至少一个日历的交易日数，按 365 天一年折算（`交易日数 × 365 / 已覆盖日数`）；超出所有日历 `Range` 的日期既不计入分子也不计入分母。规则：

- 没有日历、含 `nil` 或 `FullDay`（24x7）时恒为 365，混合组合含任何 24x7 品种同样是 365，与原行为逐位一致；
- 单一市场化为该市场自己的每年交易日数（美股约 252，A 股约 243，取决于日历里的假日）；
- 混合市场（如美股 + A 股）取交易日并集，因子 = 并集的每年日期数，介于各成员与 365 之间；
- 窗口内无任何已覆盖日期时返回 `(365, false)`。

`PeriodsPerYear(endMS, intervalMS, cals...)` 是任意周期 bar 收益序列的年化周期数：无日历/含 `nil` 或 24x7 恒为 365.25 天按周期折算的墙钟值；否则整日且不足 7 天的周期取 `DaysPerYear × 1 天/周期`，≥7 天的周期按日历时间（周、月是自然周期），日内周期取 `DaysPerYear × 每个交易日的 bar 数`（最活跃日历在窗口已覆盖部分上的 `ExpectedBars` 交易日均值）；窗口未被日历覆盖时返回墙钟值与 `ok=false`。因子研究标签的 `PeriodsPerYear`（`entry` 的 `calendarLabelPeriods`）用它按所交易品种的日历重算。

`UnionTradingDay(date, cals...)` 是日频观测序列的成员判定（用于 Ulcer 的逐日观测与 `ormo.NewDayGrid`）。报表侧用法见 `08_entry_opt_web_rpc.md` 的“报表的交易日与基础货币”。

## 修改注意事项

- 不得引入 banbot 其它包或 banexg 依赖；不得出现交易所名、市场名分支（测试夹具名除外）。
- `FullDay` 的取整原点必须与 banexg `utils.GetTfAlignOrigin` 保持一致，`TestFullDayMatchesEpochAlignment` 是回归基准。
- 新增查询必须对范围外与未覆盖周期返回显式的 `ok=false`，并保持零分配（`TestNoAllocs`）。
