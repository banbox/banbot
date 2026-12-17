---
title: "btime 包"
---

btime 包提供了时间处理相关的功能。

`btime` 本身是宿主/引擎 API，不在[策略稳定 import 集合](../guide/strat_custom.md#sdk_imports)内；其中的日历与会话工具位于 `github.com/banbox/banbot/market/calendar`，属于该稳定集合（`calendar.Calendar` 也是 `s.Facts().Cal()` 的返回类型）。

## 运行时钟

每个 `runtime.Runtime` 持有独立的 `btime.ClockState`：回测推进自己的模拟时间，实盘读取实时 UTC 时间。任务内的业务代码应通过 Runtime 传入的 ClockState 读取或推进时间，避免不同任务互相影响。

包级没有模拟时钟：`UTCStamp`/`UTCTime` 总是读取真实时间，任务时间只存在于各自的 `ClockState`，因此多个 Runtime（含并行回测）互不影响。

## ClockState 方法与回测示例

`NewClockState(backtest bool, location *time.Location) *ClockState` 创建时钟；`location` 仅用于显示，nil 时取宿主时区，由 `DisplayLocation() *time.Location` 返回，引擎时间始终为 UTC。`TimeMS()` 返回毫秒，`Time()` 返回浮点秒，`Now()` 返回 *time.Time。SetTimeMS 设置模拟时间，AdvanceMS 返回推进后的毫秒时间，仅回测生效；实盘返回实时 UTC 毫秒，delta 被忽略。未设置回测时间时首次读取会用真实时间初始化，因此手动回放前应先设置起点。下面为宿主/测试示例，正常策略不要自行推进框架时钟。

```go
clock := btime.NewClockState(true, time.UTC)
startMS, err := btime.ParseTimeMS("2025-01-01 00:00:00")
if err != nil { panic(err) }
clock.SetTimeMS(startMS)
nextMS := clock.AdvanceMS(60_000)
fmt.Println(nextMS - startMS) // 60000
```

## 公开方法

### UTCTime
获取当前UTC时间的10位秒级浮点数时间戳。

返回：
- `float64` - 10位秒级浮点数时间戳

### UTCStamp
获取当前UTC时间的13位毫秒时间戳。

返回：
- `int64` - 13位毫秒时间戳

### MSToTime
将13位毫秒时间戳转换为time.Time对象。

参数：
- `timeMSecs int64` - 13位毫秒时间戳

返回：
- `*time.Time` - 时间对象指针

### ParseTimeMS
将时间字符串转换为13位毫秒时间戳。

支持以下时间格式：
- 年份(2006)
- 年月(200601、2006-01)
- 年月日(20060102、2006-01-02、2006/01/02)
- 10位秒级时间戳
- 13位毫秒时间戳
- 年月日时分(200601021504、2006-01-02 15:04)
- 年月日时分秒(20060102150405、2006-01-02 15:04:05)
- 带偏移的 RFC3339(2006-01-02T15:04:05+08:00)

不带偏移的时间按 UTC 解释。

参数：
- `timeStr string` - 时间字符串

返回：
- `int64` - 13位毫秒时间戳
- `error` - 解析失败；使用时间戳前必须检查

### ParseTimeMSInLocation
与 ParseTimeMS 支持相同格式，但把不带偏移的时间按指定时区解释；时间戳和带偏移的 RFC3339 仍表示确定时刻。夏令时切换导致的不存在或有歧义的本地时间返回 error。

参数：
- `timeStr string` - 时间字符串
- `location *time.Location` - 解释本地时间的时区，nil 为 UTC

返回：
- `int64` - 13位毫秒时间戳
- `error` - 解析失败；使用时间戳前必须检查

### ParseTimeMSBy
根据指定的时间格式解析时间字符串为13位毫秒时间戳。

参数：
- `layout string` - 时间格式模板
- `timeStr string` - 时间字符串

返回：
- `int64` - 13位毫秒时间戳
- `error` - 解析失败；使用时间戳前必须检查

### ToDateStr
将时间戳转换为UTC时区的时间字符串。

参数：
- `timestamp int64` - 时间戳(支持10位秒级或13位毫秒)
- `format string` - 时间格式模板(默认：2006-01-02 15:04:05)

返回：
- `string` - 格式化后的时间字符串

### ToDateStrLoc
将时间戳转换为显示时区（包级 `DisplayLocation()`：已设置 `LocShow` 时取它，否则取日志显示时区，默认为宿主时区）的字符串。`HostLocation()` 返回引擎把 `time.Local` 设为 UTC 之前的宿主时区。此函数不接受 location 参数，需显式时区时使用 ToTime(ts).In(loc).Format(layout)。

参数：
- `timestamp int64` - 时间戳(支持10位秒级或13位毫秒)
- `format string` - 时间格式模板(默认：2006-01-02 15:04:05)

返回：
- `string` - 格式化后的时间字符串

### ToTime
将时间戳转换为time.Time对象。

参数：
- `timestamp int64` - 时间戳(支持10位秒级或13位毫秒)

返回：
- `time.Time` - 时间对象

### Setup
`Setup()` 把进程本地时区（`time.Local`）设为 UTC，由程序入口在启动时调用一次；`HostLocation()` 仍返回启动前的宿主时区。

## UTC 日历与会话工具

这些工具位于 `calendar` 包（`calendar.IsFirstBarOfPeriodUTC`、`calendar.InUTCWindow` 等），不在 `btime`。 时间常量：`calendar.MinuteMS`、`calendar.HourMS`、`calendar.DayMS`（毫秒）与 `calendar.MinutesPerDay`（1440）。

下列函数为纯函数，参数均为 UTC 毫秒时间戳，不依赖运行时钟；需要任务时间时先用 `clock.TimeMS()` 取得。

### 日历

| 函数 | 说明 |
| --- | --- |
| `UTCCalendarParts(ms int64) (year int, month time.Month, day int, weekday time.Weekday, hour, minute int)` | 分解为 UTC 日历分量 |
| `IsLeapYearUTC(year int) bool` | 是否闰年 |
| `DaysInMonthUTC(year int, month time.Month) int` | 当月天数（28..31） |
| `DaysFromMonthStartUTC(ms int64) int` | 当月第几天，1 日为 0 |
| `DaysBeforeMonthEndUTC(ms int64) int` | 距月末天数，当月最后一天为 0 |
| `IsTurnOfMonthUTC(ms int64, lastNDays, firstMDays int) bool` | 是否在月末最后 N 天或月初前 M 天内；两者都 <=0 返回 false |
| `DayOfWeekUTC(ms int64) int` | 星期，0=周日..6=周六 |
| `ISODayOfWeekUTC(ms int64) int` | ISO 星期，1=周一..7=周日 |
| `WeekOfMonthUTC(ms int64) int` | 月内第几周（1..5），按每 7 天一周 |
| `NthWeekdayOfMonthUTC(year int, month time.Month, weekday time.Weekday, n int) int` | 当月第 n 个指定星期的日号；不存在或参数非法返回 0 |
| `LastWeekdayOfMonthUTC(year int, month time.Month, weekday time.Weekday) int` | 当月最后一个指定星期的日号；非法返回 0 |
| `IsNthWeekdayOfMonthUTC(ms int64, weekday time.Weekday, n int) bool` | 是否为当月第 n 个指定星期 |
| `IsMonthlyExpiryDayUTC(ms int64, weekday time.Weekday) bool` | 是否为当月最后一个指定星期（月度交割日） |
| `InMonthRangeUTC(ms int64, startMonth, endMonth int) bool` | 月份是否在闭区间内，支持跨年（如 11..4）；月份超出 1..12 返回 false |
| `IsFirstBarOfPeriodUTC(prevBarMS, curBarMS int64, period string) bool` | 当前 bar 是否跨入新的 UTC 周期。`period`：`day`/`1d`/`d`、`week`/`1w`/`w`（周一起）、`month`/`1M`/`M`、`quarter`/`1q`/`q`、`year`/`1y`/`y`；`prevBarMS<=0`、`curBarMS<=prevBarMS` 或未知周期返回 false |

```go
// 每月第一根 K 线定投
if calendar.IsFirstBarOfPeriodUTC(prevBarMS, curBarMS, "month") {
    // 触发定投/再平衡
}
```

### 会话

`UTCSessionWindow{Name string; StartMin, EndMin int}` 以自 00:00 UTC 起的分钟表示窗口（`StartMin>EndMin` 跨午夜），方法 `Contains(ms int64) bool` 判断是否在窗口内，`DurationMinutes() int` 返回窗口时长（0..1440）。

预定义窗口是 `calendar` 包中的数据表：`calendar.NamedSession(name) (UTCSessionWindow, bool)`。名称：`UTC0`（全天）、`Asia`（00:00-08:00）、`London`（07:00-16:00）、`NewYork`（13:30-21:00）、`USCash`（13:30-20:00）、`CME`（23:00-22:00，跨午夜）、`KillzoneAsia`（00-04）、`KillzoneLondon`（07-10）、`KillzoneNewYork`（12-15）、`KillzoneLondonExit`（15-17）。

| 函数 | 说明 |
| --- | --- |
| `NormalizeDayMinutes(minutes int) int` | 取模到 [0,1439] |
| `InUTCWindow(ms int64, startMin, endMin int) bool` | 是否在 UTC 日内窗口 [startMin,endMin)，`startMin>endMin` 表示跨午夜 |
| `SessionDayIndex(ms int64, anchorMinutesUTC int) int64` | 以锚点分钟为日界的交易日序号 |
| `SessionStartMS(ms int64, anchorMinutesUTC int) int64` | 所在交易日的起始毫秒 |
| `MinutesIntoSession(ms int64, anchorMinutesUTC int) int` | 自交易日起点已过分钟数 |
| `IsNearSessionEnd(barStartMS, barStopMS int64, closeMinutesUTC int) bool` | bar 区间 (start, stop] 是否包含当日收盘分钟；日线及以上周期返回 false |
| `BarInUTCWindow(barStartMS, barStopMS int64, startMin, endMin int) bool` | bar 区间 [start, stop) 是否与 UTC 日内窗口 [startMin,endMin) 重叠；与周期无关的时段过滤，零宽窗口返回 false，`barStopMS<=barStartMS` 时等同 `InUTCWindow(barStartMS, ...)` |
| `BarTouchesUTCWeekdays(barStartMS, barStopMS int64, days ...time.Weekday) bool` | bar 区间 [start, stop) 是否覆盖任一给定 UTC 星期；`barStopMS<=barStartMS` 时只判断 `barStartMS` 所在星期 |

```go
nySession, _ := calendar.NamedSession("NewYork")
if nySession.Contains(barMS) && !calendar.IsNearSessionEnd(barMS, barMS+tfMS, 21*60) {
    // 纽约时段内且本 bar 未触及收盘
}
```

## 失败重试等待

`NewRetryWaits(rate float64, waits []int64) *RetryWaits` 按 key 记录连续失败次数并给出退避时间。`waits` 为依次使用的等待毫秒数，空时取 `3000, 6000, 12000, 30000`；`rate>0` 时每项乘以该系数。

| 方法 | 说明 |
| --- | --- |
| `SetFail(key string) int64` | 记一次失败，返回下次允许重试的真实 UTC 毫秒时间戳；失败次数超出 `waits` 后沿用最后一项 |
| `NextRetry(key string) int64` | 最近一次 `SetFail` 给出的重试时间戳，没有时为 0 |
| `Reset(key string)` | 清零该 key 的失败次数 |

## 时钟选择

`ClockState.TimeMS` 是任务自己的时钟，`UTCStamp` 是真实 UTC 时间。回测回调应使用任务时钟，不要用包级时间函数代替。`CountDigit` 属于 core 包。
