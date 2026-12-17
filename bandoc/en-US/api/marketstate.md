---
title: "marketstate Package"
---

marketstate provides Runtime-owned market state; the scheduler lives in the `pkg/sched` package. Prices and copy progress are read and written only through `*PriceState`, `*PairCopiedState` and `*MarketState` methods; the package has no package-level price functions.

This page documents host/engine API. It is outside the [stable import set](../guide/strat_custom.md#sdk_imports) for strategies and its signatures may change between versions; strategy code depends only on the stable set.

## Market state

`MarketState{Prices *PriceState, PairCopied *PairCopiedState}` combines the price table and the crawler progress. Each Runtime has its own (`rt.Market`); tasks do not share it. Constructors are `NewMarketState()`, `NewPriceState()` and `NewPairCopiedState()`; `MarketState.Reset()` clears both.

Instrument prices are keyed by sid (`orm.Instrument.ID`): one symbol listed in two markets is two instruments with separate prices. Currency prices (the value of one unit of a currency, for example a wallet's base asset) live in a separate table keyed by currency code and can be written directly with `SetCcyPricesAt`; pricing an instrument that is quoted and settled in a parity currency also prices its base currency. A parity currency is worth exactly one unit of the account base currency: the base currency itself and any token configured as pegged to it (a stablecoin does not count by default). It is declared by `SetParityCurrencies(codes...)`, copied by `CopyParityFrom(from *MarketState)` and queried by `IsParityCurrency(code)`; any other fiat currency needs a quote of its own. Base and quote come from the instrument's own fields; no symbol string is parsed.

`PairCopiedState` records crawler progress by sid: `SetPairMsAt(nowMS, sid, barMS, waitMS)`, `GetPairCopied(sid) [2]int64`, `GetPairCopieds() map[int32][2]int64`, `SetPairCopieds(items)`, `DelPairCopieds(sids...)`, `Touch(nowMS)`, `LastBarMs()` and `LastCopiedMs()`.

## Price access

In an embedding host, let prices := rt.Market.Prices, nowMS := rt.Clock.TimeMS(), ins be an `*orm.Instrument` and sid := ins.ID:

| Call | Result |
| --- | --- |
| `prices.GetPriceSafeExpAt(nowMS, sid, side, expMS)` | `float64`: the order-book price when fresh, else the last bar price when fresh, else -1 |
| `prices.GetLastBarPriceAt(sid)` | `float64`, -1 when there is none |
| `prices.GetLastBarTimeAt(sid)` | `int64`, time (ms) the last bar price was registered, 0 when there is none |
| `prices.GetCcyPriceAt(nowMS, code, side, expMS)` | `float64`, price of a currency code; a parity currency is 1 |
| `prices.GetCcyLastBarPrice(code)` | `float64`, 1 for a parity currency, -1 when unknown |
| `prices.SetPriceAt(nowMS, ins, ask, bid)` | Record order-book prices; a non-positive side is left untouched |
| `prices.SetBarPriceAt(nowMS, ins, price)` | Record the last bar price |
| `prices.SetPricesAt(nowMS, []PricePoint{ {Ins: ins, Price: p} }, side)` | Record one side for a batch; an empty side means both |
| `prices.SetCcyPricesAt(nowMS, map[code]price, side)` | Record currency prices |
| `prices.IsPriceEmpty()` | `bool` |
| `prices.Reset()` | — |
| `prices.RefreshLatestPriceAt(nowMS, exchange, rt.Symbols, ins)` | `*errs.Error`; loads the venue's tickers (at most every 3 seconds) and checks that ins has a valid price |

side buy reads the bid, sell reads the ask, anything else their mean. `expMS` is the accepted price age: `PriceExpireMS` (60000 by default) is the default and `PriceStrictExpireMS` (10000) is for callers that decide on the price. Check that the result is positive before use. `RefreshLatestPriceAt` accesses the network and must not replace replay prices; `exchange` is the data venue of the instrument's market (`rt.MarketOf(ins).DataExchange()`). Strategies can read the current s.Env or DataEvent in their K-line callback.

## Scheduler

`sched.Scheduler` exposes `AddFunc(spec string, callback func()) (cron.EntryID, error)`, `Start()` and `Stop() context.Context`. `NewSchedulerWithConfig(location, lang)` fixes timezone/NTP choices at construction without reading or changing process settings; `NewScheduler(locations ...*time.Location)` also creates an isolated scheduler (UTC without arguments).

Explicit tasks use Runtime.Cron (or `Runtime.Scheduler()`). An owned scheduler has one owner that stops/waits; a borrowed scheduler is closed by its external owner, preserving other tasks.

`AddFunc` returns registration status; check the error. Cron expressions include seconds (six fields, e.g. `0 */5 * * * *`); callbacks run after Start. An external owner stops with ctx := scheduler.Stop() and waits for <-ctx.Done(); do not wait for the same callback from inside itself.

See [runtime](runtime.md) and [live trading](../guide/live_trading.md).