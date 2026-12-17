---
title: "Continuous Futures and Auto-Roll"
---

Dated futures contracts expire, and the history of a single contract is too short for indicators. banbot lets a strategy run on a **continuous contract**: bars, indicators and signals come from a price series stitched through the roll table and adjusted, orders and positions live on the actual contract in effect, and at a roll the framework handles the positions by the roll policy of the strategy.

## Concepts

- **Continuous contract**: an instrument of the catalog with `Combined` set, kind future and a product code `Product` (it comes from the market list of the data venue). It has no bars of its own: a read stitches the bars of the actual contracts segment by segment through the roll table.
- **Roll table**: which actual contract the continuous contract trades in each period, and the price factor needed to stitch them.
- **Signals and fills are separate**: the strategy job (`job`) is bound to the continuous contract and sees prices [adjusted](./adjustment.md) by `markets.<label>.adjust`; orders, positions, fills, fees and the ledger are on actual contracts at raw prices. Matching uses the unadjusted bars of the contract in effect.

## Selecting instruments

Select futures with the `future` producer of the market's universe; the full syntax is in [Universe](./universe.md):

```yaml
markets:
  cn_future:
    data: tushare
    asset: future
    universe:
      future: {product: ag, mode: main}
```

| Key | Meaning |
| --- | --- |
| `product` / `products` | Product code, one or a list |
| `mode` | `main` (default): yields the continuous contract of the product when the market catalog has one, otherwise the dominant contract of the time. `chain`: yields dated contracts only (ascending by expiry; a back-test rebuilds the chain from the contracts listed at the time), never a continuous contract |
| `depth` | `chain` mode keeps the N nearest contracts, 0 = all |
| `min_days` | `chain` mode drops contracts that expire within N days |

Trading dated contracts directly (`chain` mode, or contract symbols in `pairs`) involves no roll; only the [expiry guard](#expiry_guard) applies.

## The roll table {#roll_table}

The roll table is stored in the [factor table](./adjustment.md#factors) `adj_factors`: `sid` is the continuous contract, `sub_id` the actual contract traded from `start_ms`, `factor` the cumulative price factor, `share` always 1. At every roll `factor` is multiplied by "close of the old contract ÷ close of the new contract" (the closes of the decision day), which removes the stitching gap by ratio.

The roll rule is configured in `markets.<label>.roll`:

| Key | Default | Meaning |
| --- | --- | --- |
| `rule` | `lead` | `lead`: switch after another contract strictly leads in **both** volume and open interest for `lead_days` consecutive trading days; never switch back to a contract that expires earlier; a held contract that expires or is suspended is replaced at once. `calendar`: trade the `rank`-th nearest unexpired contract. `venue`: follow the dominant contract the venue names |
| `rank` | 1 | 1 = dominant / front month, 2 = second dominant / second nearest, and so on; with `rank >= 2` the roll is decided day by day |
| `lead_days` | 1 | Confirmation trading days of the `lead` rule |
| `expiry_days` | 0 | When above 0, also roll when the held contract is within N trading days of its expiry (to the best contract that expires later) |
| `guard_days` | 1 | Trading days of the expiry guard, negative = off, see [Expiry guard](#expiry_guard) |
| `close_retry_bars` | 5 | Bars to retry the close of the old contract when it cannot fill (back-test and live), negative = no retry, see [Positions at a roll](#roll_policy) |
| `on_close_fail` | `hold` | Live only: after the retries are used up `hold` keeps the position and stops auto-rolling it, `retry_next_session` grants another round on the next trading day |

**No look-ahead**: a decision made after the close of day D takes effect in the first session of trading day D+1. A calendar with a night session switches at the start of the night session of the evening before; a day-session-only calendar switches at the local midnight of the next trading day; an around-the-clock market switches at the next UTC midnight. Trading days and sessions are described in [Calendars and Sessions](./calendar_sessions.md).

**How the roll table is built**:

- `lead` and `calendar` are derived from the locally stored daily bars of the contracts (volume, open interest), so the daily bars of the product's dated contracts must be downloaded. Back-tests and `bot kline down` derive it incrementally after the contract bars were downloaded.
- In live / dry-run the market data process is responsible: 10 minutes after the close of each trading day it fills the daily bar of every active contract and then appends to the roll table; when a contract still lacks data 1 minute before the next open, it syncs anyway with a warning. After a restart the table is caught up before the warm-up.
- The roll table is append-only: stored points are never rewritten, and a result that conflicts with a stored point is only reported in the log.
- Every actual contract named by the roll table of a continuous contract must be in the instrument catalog, otherwise reading its bars fails.

Export the roll table for checking with `bot kline adj-export --out <dir> --pairs <continuous symbol>` (contract symbol, date, factor).

## Positions at a roll {#roll_policy}

At a roll the framework first moves the mapping to the new contract and rescales the stop-loss, take-profit and pending levels of the strategy by the price ratio, then handles the positions by `run_policy[].roll`, then delivers `EvtContractRoll` to the strategy, and finally (under `pre` adjustment) replays the warm-up window, see [Price Adjustment: re-anchoring](./adjustment.md#reanchor). Back-test, dry-run and live use the same handler.

| `roll` | Behaviour |
| --- | --- |
| `auto` (default) | Closes the orders on the old contract with the exit tag `roll`, then opens the same direction, quantity and entry tag on the new contract, with stop-loss and take-profit converted by the price ratio. Both legs pay fees; close-today / close-yesterday follow the rule set. Entries not filled yet on the old contract are cancelled and not placed again on the new contract |
| `close_only` | Only closes the old contract with the tag `roll`; the strategy decides whether to enter again |
| `manual` | The framework only moves the mapping and delivers `EvtContractRoll`; orders stay on the old contract and the strategy moves them itself |

Details of `auto`:

- The old leg is always closed first and the new leg is placed only after the old leg is flat: two contracts are never held at the same time.
- The new leg goes through the normal admission (lot size, minimum quantity, price limits, funds, see [Trading Rules](./trading_rules.md)). On a refusal the strategy receives `EvtOrderRejected` carrying the original entry tag, the old leg stays closed and the instrument is flat.

## Expiry guard {#expiry_guard}

Any dated futures contract with an open position (not the continuous contract itself) is closed at the market with the exit tag `expiry_guard` when at most `guard_days` trading days remain before its expiry (calendar days on an around-the-clock market), so it never runs into physical delivery. It covers three cases: a strategy that trades dated contracts directly, the `manual` roll policy, and a missing roll table. Under `auto` the roll table (`expiry_days`) normally moves the position earlier. A cash-settled contract still held at expiry is settled by the ledger at the settlement price (exit tag `expiry`), the last resort.

## Strategy API

| API | Description |
| --- | --- |
| `job.Ins` | The continuous contract (`job.Ins.Combined` is true); `job.Facts().Continuous()` tells whether the job runs on a continuous contract |
| `job.Facts().Mapped()` | The actual contract in effect; `job.Ins` for an instrument that is not continuous; `nil` before the first bar |
| `job.Facts().RollPolicy()` | Roll policy of the strategy: `auto` / `manual` / `close_only` |
| `job.Facts().ContractSymbols()` | Symbols of the contracts the job holds orders on, the one in effect first |
| `job.Orders().On(symbol)` | Open orders of the job on one contract |
| `od.SignalSid()` / `od.SignalSymbol()` | Signal source of an order, i.e. the continuous contract; `od.Symbol` is the actual contract. A job owns its orders by signal source, `Exit` filters by it |
| `EvtContractRoll` | Received by `TradeStrat.OnEvent` before the bar that crosses the roll; in `evt.Corp` (`*orm.AdjEvent`, `Kind` is `orm.AdjEventRoll`) `PrevSubIns` / `SubIns` are the old and new contracts and `PriceRatio` is new contract price ÷ old contract price |

## Complete example

This configuration is the same as example 6 (`continuous_future`) of `doc/config.yml`:

```yaml
name: continuous_future
env: dry_run
markets:
  cn_future:
    data: tushare
    asset: future
    roll: {rule: lead, lead_days: 1, expiry_days: 3, guard_days: 1}
    universe:
      future: {product: ag, mode: main}
venues:
  tushare: {api_key: your-tushare-token}
base_currency: CNY
wallet_amounts: {CNY: 1000000}
stake_amount: 100000
time_start: "20230101"
time_end: "20240101"
run_timeframes: [1d]
run_policy:
  - name: examples:ma_cross
    markets: [cn_future]
    roll: auto   # auto / manual / close_only
    params: {fast: 5, slow: 20}
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

Markets, venues and accounts are described in [Multi-Market Configuration](./multi_market.md). Strategy code needs nothing special for a continuous contract:

```go
func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
    return &strat.TradeStrat{
        Spec: strat.Spec{
            WarmupNum: 30,
        },
        Handlers: strat.Handlers{
            OnBar: func(job *strat.StratJob) {
                // indicators and signals use the bars of the continuous contract (stitched, adjusted)
                if job.Env.Close.Get(0) > ta.SMA(job.Env.Close, 20).Get(0) && job.Orders().Count(strat.Long) == 0 {
                    job.Enter(strat.Long, strat.Tag("ma_up"), strat.Notional(20000))
                }
            },
            OnEvent: func(job *strat.StratJob, evt *strat.Event) {
                switch evt.Kind {
                case strat.EvtContractRoll:
                    // evt.Corp.PrevSubIns / SubIns are the old and new contracts; job.Facts().Mapped() is already the new one
                    // auto: the framework closed the old leg and opened the new one; manual: move the position yourself
                case strat.EvtOrderRejected:
                    // the new leg was refused (lot / price limit / funds): the old contract is closed, the job is flat; evt.Reject.Tag is the entry tag
                }
            },
        },
    }
}
```

Under `manual` the strategy moves the position itself, for example by closing in `OnBar` when a position is not on the contract in effect; later entries land on the new contract:

```go
OnBar: func(job *strat.StratJob) {
    m := job.Facts().Mapped()
    if m == nil {
        return
    }
    for _, od := range job.Orders().List(strat.Long) {
        if od.Symbol != m.Symbol { // the position is still on the old contract
            job.Exit(strat.Tag("my_roll"))
            return
        }
    }
    // normal entry logic: new orders live on job.Facts().Mapped()
},
```

## Back-test and live

| | Back-test | Live / dry-run |
| --- | --- | --- |
| Market data | Stored bars of the contracts are read segment by segment through the roll table | The market data process subscribes the actual contracts and relabels their bars as the continuous series by the roll table; a contract about to take effect is subscribed ahead, the old contract is unsubscribed 10 minutes after the roll |
| Closing the old leg | Matched normally on the old contract's raw bar of the roll bar (price limits, suspension and sessions apply), filled at the open plus slippage | Pre-checked before sending: `limit_up`/`limit_down` of the old contract's raw bar, the venue's price-limit snapshot (banexg `PriceLimitFetcher`, cached per trading day), the latest price, suspension and session. A known lock, suspension or closed session sends nothing and counts as one bar attempt. The limit price is marketable, tick-aligned and clamped into the band; unknown limits are sent as usual |
| Old leg cannot fill (locked at a price limit, suspended, outside a session, retryable venue refusal) | The close stays pending and is retried on each following bar, at most `close_retry_bars` bars, and each deferral gives the strategy an `EvtRollClose` (`stage=deferred`); after that the position is closed at the old contract's last price with a WARN log and the strategy receives `EvtRollClose` (`stage=forced`) and `EvtOrderRejected` (`evt.Reject.Reason` is `roll_close_deferred`). When the old contract has no data at the roll bar, it is closed at once at the last price with a WARN log | Retried once per bar of a tradable session, at most `close_retry_bars` bars (closed sessions do not count); each deferral gives the strategy an `EvtRollClose` (`stage=deferred`). After that the position stays on the old contract, the strategy receives `EvtRollClose` (`stage=failed`) and `EvtOrderRejected` (`roll_close_failed`), an ERROR alert is logged, the lot is no longer auto-rolled and the expiry guard remains. A non-retryable refusal (reduce-only rejected, no permission) fails at once without using the retries |
| Opening the new leg | Filled on the same bar as the old leg at the open of the new contract: no flat bar and no overlap between the legs | Placed only after the old leg is fully confirmed closed, and only once (idempotent command id, also across restarts); there is an exposure gap of less than one bar between the legs. If only part of the old leg closed, only that quantity is opened on the new contract |
| Exiting the old contract under `manual` | The old contract gets no more bars: an exit requested by the strategy fills at once at that contract's last price | Executed as a normal order |
| Restart | Not applicable | The roll state (`pending_close` -> `closed_pending_open` -> `done`/`failed`), the attempt count and the command ids are persisted: a restart in any state resumes where it stopped and neither closes nor opens twice |

Hub-managed accounts run the same roll handling. The execution instruments declared for the account (`execution.instruments`, see [Shared Accounts and Hub](./execution.md)) must include every actual contract the continuous contract will trade: a contract the roll table already names but the account does not declare makes the start fail, other undeclared contracts only produce a warning.

In back-test reports the orders produced by rolls and the expiry guard can be told apart by the exit tags `roll`, `expiry_guard` and `expiry`, see [Reports](./reports.md).

## Limits

- Only multiplicative (ratio) stitching is supported, no panama/additive adjustment.
- The `venue` rule has no local historical derivation: a live run reads the dominant contract the data venue names after the close of each trading day and appends a roll point (the venue must support a contract chain, otherwise a warning is logged and the sync is retried); a download only seeds an empty table with the `lead` rule. A venue only names its current dominant contract, there is no history, so it cannot be used for historical back-tests.
- With `rank >= 2` the roll is decided day by day.
- In live there is an exposure gap between the legs: until the old leg is confirmed closed the position stays on the old contract (`job.Facts().Mapped()` already points at the new one, and the strategy receives `EvtContractRoll` once); the new leg opens only after the confirmation, and during a lock or suspension the exposure stays on the old contract. The price-limit pre-check relies on `limit_up`/`limit_down` in the market data or the venue snapshot; when neither has them the limits are unknown and the close is sent. Not yet verified against a real broker.
- The roll table is append-only: stored roll points are not recomputed after the rule parameters change.
- A Hub account selects the orders to exit by contract and strategy, not by `SignalSid`.
