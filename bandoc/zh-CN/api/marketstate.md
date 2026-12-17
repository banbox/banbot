---
title: "marketstate 包"
---

marketstate 提供归属 Runtime 的市场状态；调度器在 `pkg/sched` 包。价格与采集进度只通过 `*PriceState`、`*PairCopiedState`、`*MarketState` 的方法读写，包内没有包级价格函数。

本页属于宿主/引擎 API，不在[策略稳定 import 集合](../guide/strat_custom.md#sdk_imports)内，签名可能随版本调整；策略代码只依赖稳定集合。

## 市场状态

`MarketState{Prices *PriceState, PairCopied *PairCopiedState}` 组合价格表与采集进度。每个 Runtime 有自己的一份（`rt.Market`），任务之间不共享。构造入口为 `NewMarketState()`、`NewPriceState()` 和 `NewPairCopiedState()`；`MarketState.Reset()` 清空两者。

品种价格以 sid（`orm.Instrument.ID`）为键：同一代码在两个市场上市是两个品种，价格互不影响。货币价格（一单位某货币的价值，例如钱包中的基础资产）保存在另一张以货币代码为键的表中，可用 `SetCcyPricesAt` 直接写入；给一个以平价货币计价并结算的品种定价时，其基础货币同时被定价。平价货币指值恰为一单位账户基准货币的币种：基准货币本身和配置为与其挂钩的代币（稳定币默认不算），由 `SetParityCurrencies(codes...)` 声明、`CopyParityFrom(from *MarketState)` 复制、`IsParityCurrency(code)` 查询；其他法币需要自己的报价。基础货币与计价货币取自品种自身的字段，不解析代码字符串。

`PairCopiedState` 以 sid 记录采集进度：`SetPairMsAt(nowMS, sid, barMS, waitMS)`、`GetPairCopied(sid) [2]int64`、`GetPairCopieds() map[int32][2]int64`、`SetPairCopieds(items)`、`DelPairCopieds(sids...)`、`Touch(nowMS)`、`LastBarMs()` 和 `LastCopiedMs()`。

## 价格读取接口

在嵌入宿主中，令 prices := rt.Market.Prices，nowMS := rt.Clock.TimeMS()，ins 为 `*orm.Instrument`，sid := ins.ID：

| 调用 | 结果 |
| --- | --- |
| `prices.GetPriceSafeExpAt(nowMS, sid, side, expMS)` | `float64`：未过期的盘口价，否则未过期的最新 bar 价，否则 -1 |
| `prices.GetLastBarPriceAt(sid)` | `float64`，没有时为 -1 |
| `prices.GetLastBarTimeAt(sid)` | `int64`，最新 bar 价的登记时间（毫秒），没有时为 0 |
| `prices.GetCcyPriceAt(nowMS, code, side, expMS)` | `float64`，货币代码的价格；平价货币为 1 |
| `prices.GetCcyLastBarPrice(code)` | `float64`，平价货币为 1，未知为 -1 |
| `prices.SetPriceAt(nowMS, ins, ask, bid)` | 记录盘口价；非正的一侧保持不变 |
| `prices.SetBarPriceAt(nowMS, ins, price)` | 记录最新 bar 价 |
| `prices.SetPricesAt(nowMS, []PricePoint{ {Ins: ins, Price: p} }, side)` | 批量记录一侧的价格，side 为空表示两侧 |
| `prices.SetCcyPricesAt(nowMS, map[code]price, side)` | 记录货币价格 |
| `prices.IsPriceEmpty()` | `bool` |
| `prices.Reset()` | — |
| `prices.RefreshLatestPriceAt(nowMS, exchange, rt.Symbols, ins)` | `*errs.Error`；加载该场所的 ticker（最多每 3 秒一次）并检查 ins 有有效价格 |

side 为 buy 时取 bid，为 sell 时取 ask，其他取两者均值。`expMS` 是可接受的价格时效，`PriceExpireMS`（默认 60000）是默认值，`PriceStrictExpireMS`（10000）用于据此做决定的调用方。使用返回值前应检查是否为正。`RefreshLatestPriceAt` 访问网络，不能代替回测价格；`exchange` 取品种所在市场的行情场所（`rt.MarketOf(ins).DataExchange()`）。策略 K 线回调可直接读当前 s.Env 或 DataEvent。

## Scheduler

`sched.Scheduler` 接口为 `AddFunc(spec string, callback func()) (cron.EntryID, error)`、`Start()` 和 `Stop() context.Context`。`NewSchedulerWithConfig(location, lang)` 在构造时固定时区/NTP 配置，不读写进程级设置；`NewScheduler(locations ...*time.Location)` 同样创建独立调度器（不带参数时用 UTC）。

显式任务通过 Runtime.Cron（或 `Runtime.Scheduler()`）使用实例 scheduler。owned scheduler 由唯一 owner 停止并等待；borrowed scheduler 由外部 owner 关闭，某 Runtime 的关闭不能停掉其他任务。

`AddFunc` 返回注册结果，必须检查 error。调度器使用含秒的六字段 cron（如 `0 */5 * * * *`）；Start 后才执行。外部 owner 停止时调用 ctx := scheduler.Stop()，再等待 <-ctx.Done()，不要在同一调度回调内等待自身。

见[runtime](runtime.md)与[实时交易](../guide/live_trading.md)。