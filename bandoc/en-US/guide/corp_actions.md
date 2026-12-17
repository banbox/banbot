---
title: "Corporate Actions"
---

Corporate actions are cash dividends, splits / reverse splits / bonus issues, and rights issues. On one side they produce the [adjustment factors](./adjustment.md) that give the strategy comparable prices; on the other side they restate the positions and cash of the account at the ex-date. This page covers where the data comes from, how the ledger applies it, what the strategy receives, and the current limits.

## Supported types

| `type` | Meaning | `ratio` | `cash` |
| --- | --- | --- | --- |
| `dividend` | Cash dividend | not used | cash per share |
| `split` | Split, reverse split, bonus issue | new shares per old share (2 for a 2-for-1 split, 1.5 for 5 bonus shares per 10, 0.1 for a 1-for-10 reverse split) | not used |
| `rights` | Rights issue | new shares offered per share held | subscription price |

The ledger also handles two terminal events: when the delisting time of an instrument is reached the position is cashed out at the last close (exit tag `delist`), and a cash-settled dated contract is settled at its settlement price at expiry (exit tag `expiry`). Bond coupons and redemption are covered in [Options and Bonds](./options_bonds.md).

## Data source and storage

Corporate actions are stored in the table `corp_action` (on QuestDB the append-only versioned table `corp_action_q`):

| Column | Meaning |
| --- | --- |
| `sid` | Instrument ID |
| `ex_ms` | Ex time (UTC milliseconds) |
| `type` | `dividend` / `split` / `rights` |
| `ratio`, `cash` | See the table above |
| `currency` | Dividend currency, empty = the settlement currency of the instrument |
| `pay_ms` | Pay time; 0 or not later than `ex_ms` means paid at the ex time |

The key is `(sid, ex_ms, type)`: several records of one type on one ex-date are merged into one at sync time (dividends are summed, split ratios multiplied, rights issues merged at the average price).

There is no separate download command. After the bars of an instrument were downloaded (`bot kline down`, the automatic fill of a back-test or a live run), the framework syncs the corporate actions of the instrument and extends its factors when the data venue serves corporate actions or adjustment factors, at most once every 6 hours per instrument; a failure is only logged and retried by a later download. When the data venue serves neither, the table stays empty, the instrument runs at raw prices and the ledger receives no ex-date events.

Records the source no longer lists are not deleted automatically, and stored factor points are not rewritten. `bot data export` / `bot data import` carry factors and corporate actions along.

## How the ledger applies them

The back-test ledger and the embedded live / dry-run ledger use the same events: the data layer emits an ex-date event before the bar that crosses the ex time, and the ledger applies it at the ex time. Events only act on instruments the account holds; a dividend also requires the rule set of the instrument to enable dividend settlement (the built-in `cn_stock`, `hk_stock`, `us_stock` and the CFD rule of `forex` set `settlement.dividend: true`), see [Trading Rules](./trading_rules.md).

| Event | Ledger |
| --- | --- |
| Cash dividend | At the ex-date "cash per share × quantity held at the ex-date" becomes a **receivable**; a short position owes it. At `pay_ms` the receivable turns into cash. The entitlement belongs to the holder at the ex-date: selling afterwards does not change the payment. When the dividend currency differs from the settlement currency, the cash is booked in the dividend currency. The gross amount is booked, dividend tax is not modelled |
| Split / reverse split / bonus issue | The quantity is multiplied by `ratio` and the total cost kept (the average price is divided by `ratio`); today / yesterday quantities, frozen quantity and T+N locked tranches scale the same way. A remainder below one quantity step is cashed at the last close before the ex time (restated to the new share count) |
| Rights issue | Spot instruments only. The back-test subscribes the full entitlement, `long quantity × ratio` rounded down, pays the subscription price in cash and books the new shares as bought today, subject to the T+N lock |
| Delisting | In a back-test the position is cashed out at the last close and the orders are closed with the tag `delist` |

In a back-test the order records follow: a dividend is attributed to the open orders of the instrument by quantity and booked as `Income` of the order ledger (part of the order's profit, see [Reports](./reports.md)); at a split the order quantity is multiplied by `ratio`, the average entry price divided by `ratio`, and `OnOrderChange` fires.

When the source only publishes adjustment factors without corporate action details, the ledger derives the actions from the factor: a change of the share ratio is a split, the rest of the price gap is a cash dividend (cash per share = close before the ex-date × (1 − price ratio × share ratio)).

## Strategy side: EvtCorpAction

With `TradeStrat.OnEvent` set, the strategy receives `EvtCorpAction` before the bar that crosses the ex time. By then the framework has rescaled the stop-loss, take-profit and pending order levels of the instrument by `LevelRatio`; under `pre` the warm-up window is replayed afterwards so the indicators match the new price space (see [Price Adjustment: re-anchoring](./adjustment.md#reanchor)). Ex-dates inside the warm-up deliver no event.

`evt.Corp` is a `*orm.AdjEvent`:

| Field | Meaning |
| --- | --- |
| `Sid`, `Ins` | The instrument |
| `TimeMS` | Ex time |
| `Kind` | `orm.AdjEventCorpAction` (`corp_action`); `orm.AdjEventRoll` for a roll of a continuous contract |
| `PrevFactor`, `Factor` | Cumulative backward factor before and from the ex time |
| `PriceRatio` | `PrevFactor / Factor`: a price before the ex time multiplied by it is comparable with prices after (0.5 for a 2-for-1 split) |
| `ShareRatio` | Shares held after the ex time per share held before (2 for a 2-for-1 split; 1 for a cash dividend) |
| `Actions` | The `[]*orm.CorpAction` of that ex time (`Type`, `Ratio`, `Cash`, `Currency`, `PayMS`); empty when only a factor is known |
| `Mode`, `LevelRatio` | The adjustment mode, and what price levels are multiplied by (1 under `post`, `PriceRatio` otherwise) |
| `Replayed` | Whether the warm-up is replayed afterwards |

```go
OnEvent: func(job *strat.StratJob, evt *strat.Event) {
    if evt.Kind != strat.EvtCorpAction {
        return
    }
    for _, act := range evt.Corp.Actions {
        if act.Type == orm.CorpDividend {
            log.Info("dividend", zap.String("pair", job.Ins.Symbol), zap.Float64("cash", act.Cash))
        }
    }
    // the ledger is the source of the quantity held after the ex-date
    if exp, ok := job.Facts().Exposure(); ok {
        _ = exp.Long.Qty
    }
},
```

The built-in example `examples:quality_stock` shows the handling of `EvtCorpAction`, see [Custom Strategies](./strat_custom.md#multi_market).

## Back-test and live

- **Back-test**: corporate actions are driven entirely by the local table. The cash, quantity and cost changes of an ex-date are entries of the ledger journal; a dividend is neither doubled nor lost because of forward-adjusted prices: the gap of the price series is removed by the adjustment, the cash is booked by the ledger.
- **Embedded live / dry-run** (the ledger lives in the bot process): dividends and splits are registered through the same translation as in a back-test; factors are read again every 60 seconds, and an event is emitted once its factor is stored and read. A rights issue is not subscribed automatically (the ledger records it as lapsed), and the delisting cash-out is applied by the ledger in back-tests only.
- **Old receivables without a pay date**: a receivable in the ledger that has no pay date (declared before the field existed) is looked up by the settlement host at start in the corporate-action store by its ex-date; when the store has the pay date the dividend is paid on it as usual. A bond coupon uses its pay date only when the bond's own coupon schedule lists it. A receivable that cannot be resolved is neither dropped nor paid at a guessed date: it stays in the ledger and is shown as the typed warning `receivable_no_pay_time` in `settlement.warnings` of the status endpoint (and `Health().Warnings` of the host), with the receivable id, instrument, currency, amount and reason, plus a WARN log; complete the pay date in the corporate-action store and restart. A failing corporate-action store holds the host's settlement instead of being read as a missing date.
- **Remote Hub accounts**: the ledger lives in the Hub process, but settlement events (ex-dates, day rolls, marks) are still produced by the same settlement host inside the bot process (calendars, bars and the corporate-action store are there) and delivered one by one to the Hub account through `/v1/settle-event`, so the account gets exactly the events, in the same order, as an embedded account. Event identities derive from instrument, kind and trading day/time, never from the sender: several bots attached to one account book each event once; a bot that was down across an ex-date resumes from the last rolled day and unpaid receivables recorded in the Hub ledger plus the corporate-action store; applied identities survive a Hub restart. An event that cannot be delivered (Hub unreachable, ledger refusal) stays due and is retried, with a degraded state in the log and the status endpoints, never silently dropped; an older Hub or a protocol version mismatch is a typed start error (`execution.ErrSettleUnsupported` / `ErrSettleProtocol`). See [Shared Accounts and Hub](./execution.md) for the deployment modes.

## Limits

- Only the three types above are supported; stock mergers, spin-offs and ticker changes are not handled as corporate actions.
- Dividend tax and the subscription period of a rights issue are not modelled: a rights issue completes at the ex time.
- The data depends entirely on the capabilities of the data venue; stored factors are not rewritten when the source revises its history.
- While the Hub is unreachable, settlement events of a remote Hub account stay pending (the ledger lacks them) and are delivered in time order once it answers.
