---
title: "Paper trading and backtest capability matrix"
---

This page answers which of A-shares, HK stocks, futures and crypto can use managed paper trading, and where paper fills differ from backtest fills. "Paper" means `env: dry_run` (a Hub account with a simulated venue, see [Live trading](./live_trading.md) and [Shared accounts and Hub](./execution.md)); the "managed paper robot" is the bot the development web's "paper deployment preview" starts. Every cell was checked against the code; the file and line of each cell are in `doc/project/06_execution.md` ("Paper trading and backtest capability matrix") in the repository. Cells that could not be proven say "not verified".

## Who can use it

| Market | Managed paper robot | `dry_run` account | Notes |
| --- | --- | --- | --- |
| A-shares | Needs a trading venue; the preflight decides; not verified | Needs a venue that can trade; only tiger lists A-share trading today and that broker's order placement is not verified end to end; the paper-account side (lots, T+1, auction / lunch / suspension / price-limit guards, fees, ledger) is covered by the simulated-venue end-to-end test `TestPaperAShareEndToEndGuards` | A market with tushare data only is research and backtest only: the paper quote stream is opened on the trading venue and tushare only has polled bars without a book, so the "must be able to trade" check cannot be relaxed for paper alone |
| HK stocks | As A-shares | Yes (longbridge, tiger) | The lot size must come from the venue |
| CN / US futures | The market must set `type` and have a trading venue (tqsdk, tradovate) | Yes | Daily mark-to-market needs a robot with bars; tqsdk is not live-verified |
| Crypto spot | Selectable (not verified end to end) | Yes | |
| Crypto perpetual (linear) | Yes (the verified managed shape) | Yes, with `funding_policy: venue-rate` (default, real funding) or `explicit-zero` | Leverage and margin rate declarations are required |

The managed robot needs every market of the configuration to set `type` and have a trading venue (any market type, at most 16), one credential-free paper account per trading venue (`accounts.<name>.venue`), time-series strategies only and `env: dry_run`; otherwise the preflight reports `research and deployment market must match`. Markets may differ in venue, calendar and currency. One account binds one trading-venue session (one market type of one venue), so the markets of one venue and market type share one paper account; spot plus futures of one venue is not supported by the managed robot (`deploy_market_accounts`): use `bot trade` with one account per market type as described in [Multi-market](./multi_market.md#accounts-and-trading-venues). Request fields: the request's `account` is the default account of every market and `accounts` (market label to account) overrides it per market; breaking the one-account-one-venue rule returns `deploy_market_accounts`. With several accounts every strategy runs once per paper account, pairs belong to the account whose declared `execution.instruments` contain them, and the root `pairs` is not written to the deployment configuration. The preview, the run record and the live review are sectioned by market: the preview lists the account each market uses; a run record has one section per market (account, venue, type and the lifecycle events of that account), and each market's daily equity comes from the robot's own `GET /api/bot/strategy_equity` (per account); the live review picks one live account per market and checks each market's execution declaration and that venue's credentials, and if one market fails its prerequisites the whole deployment is not promotable and the review names the market. A single-market deployment is unchanged and older run records still load. A managed `env: test` paper robot is not offered (the managed form is `dry_run` only; use `bot trade` for testnet trading, see Live Trading), and the cross-venue paper (`CrossVenuePaper`) is a spot-only research API that is not wired into configs or bots.

## Order types

Identical for every market, nothing is refused per market: market, limit, post-only, entry stop / stop-limit, stop-loss / take-profit, trailing stop and OCO work in both modes. There is no time-in-force field (only `StopBars` / expiry time), and venue-native conditional orders are not available on the simulated venue (stops are monitored by the engine). Differences: a market order that the session / limit guard defers is rejected in paper but stays working in backtest; a post-only limit that crosses the book is rejected in paper and treated as a plain limit in backtest. An exit request has no Stop field; a stop exit goes through the entry's `StopLoss`.

## Shorting, T+N, lots, price limits

| Item | A-shares | HK | CN futures | US futures | Crypto spot | Crypto perp |
| --- | --- | --- | --- | --- | --- | --- |
| Short selling (`no_short`) | No | No | Yes | Yes | No | Yes |
| Sell lock | T+1 | T+0 | T+0 | T+0 | T+0 | T+0 |
| Cash settlement | T+1 withdrawable, reusable the same day | T+2, reusable the same day | Daily mark-to-market | Daily mark-to-market | T+0 | T+0 |
| Close-today | n/a | n/a | Hedge mode; close-today vs close-yesterday as the venue reports | None | n/a | n/a |
| Lot | 100 shares; STAR 200 then steps of 1, BSE 100; an odd remainder must be sold in one order | From the venue, 1 share when missing; odd remainder in one order | Whole lots of 1 | Whole contracts of 1 | Venue step and minimums | Same |
| Tick | 0.01 (ETF 0.001) | Tiered table | From the venue | From the venue | From the venue | From the venue |
| Price limit (no fills when locked) | Locked in the profile; backtest and paper both enforce it | None | Locked in the profile; without limit columns the band derives from the venue's limit percentage and the row's `pre_settle` as `pre_settle x (1 +/- pct)`, identical in backtest and paper | Locked in the profile, but there is no limit-percentage data, so it does not trigger (data gap) | None | None |

Further differences: A-share paper sizes to 1 share and admission then rejects a quantity that is not a multiple of 100 as `below_lot`, while backtest floors to the lot; the paper venue does not check T+1 or per-fill cash, Hub admission does (cash is constrained by the declared capital, `margin_rate` and `max_virtual_gross`); backtest checks buying power at matching time, including same-day reuse. HK paper rounds prices to the finest tick, backtest uses the tiered tick.

## Sessions and calendars

| Market | Calendar and sessions | Paper | Backtest |
| --- | --- | --- | --- |
| A-shares | 09:30-11:30, 13:00-15:00; opening and closing auctions are auction mode; holidays from the venue | The same guard as backtest: outside sessions and in auctions a limit order rests and a market order is rejected (the session is read at the closed bar's end) | Fills outside sessions and in auctions are deferred (the session is read at the bar's start) |
| HK | 09:30-12:00, 13:00-16:00 (the venue may give half days) | As A-shares | As A-shares |
| CN futures | The night session belongs to the trading day it settles in | As A-shares | As A-shares |
| US futures | Only a "continuous" session; the CME session source is not verified | No session guard | An error when the calendar range is not covered |
| Crypto | 24x7 | No sessions | No sessions |

Rows outside the sessions are not dropped: they fold into the closing or next bar, and holidays are not data gaps. The paper guard state is sent to the simulated venue by the process that runs the strategy, per closed bar (directly for an in-process account, through the `settle-market` message for a separate Hub; only changes are sent), so only instruments that receive bars are guarded; the Hub's wall-clock fallback host sends none.

## Fees and margin

| Market | Fees (one rule set, same in paper and backtest) | Margin and liquidation |
| --- | --- | --- |
| A-shares | Commission 0.025% (min CNY 5), sell-side stamp duty 0.05% (0.1% before 2023-08-28), transfer fee 0.001% (0.002% before 2022-04-29); ETFs pay no stamp duty or transfer fee | Cash account |
| HK | Commission 0.03% (min HKD 3), two-sided stamp duty (rounded up), trading fee, SFC and AFRC levies, settlement fee | Cash account |
| CN futures | Commission 0.01%; `IF/IH/IC/IM` 0.0023%, close-today 0.023% | Fixed 12%, daily mark; maintenance margin = initial margin (liquidated when equity falls below the margin in use): backtest ends at liquidation, paper pauses new entries |
| US futures | USD 0.85 + 1.38 per contract plus the NFA fee (USD 0.02; USD 0.01 from 2026-07-01 to 2027-06-30); micro equity index 0.25 + 0.35 | Fixed 10%, daily mark; maintenance margin only from venue facts (tiger and alpaca report it); no data, no liquidation (data gap) |
| Crypto | Spot 0.1%; perpetual taker 0.05%, maker 0.02% | Spot cash; perpetual leverage default 1x, max 20x, maintenance 0.5%; backtest liquidates when equity falls below maintenance margin |

The per-order minimum fee is charged once per order; backtest takes dated rates at the bar time, paper at the fill's wall-clock time. `venues.<id>.fees` takes effect for crypto venues only; the A-share, HK and futures adapters do not read it, so use `markets.<label>.rules`. Paper does not close positions: when equity (valued at mid prices) falls below the sum of the positions' maintenance margins the account pauses new entries for 10 minutes (extended while it lasts) and logs an ERROR, status reason `maintenance_margin`, leaving positions to the user; admission uses the declared `margin_rate`, `max_account_margin` and `max_virtual_gross` and does not reflect the profile's 12% / 10%; `charge_on_bomb` is ignored in paper; non-prod environments refuse isolated margin; the paper account books cross margin.

## Funding, rolls and expiry

| Market | Paper | Backtest |
| --- | --- | --- |
| A-shares, HK | No funding or rolls; a delisting is cash-settled at the last close | Same, plus a data-gap sweep |
| Futures | Daily mark-to-market at the bar's `settle` column (close when missing); expiry is cash-settled, physical delivery is unsupported; the old roll leg is pre-checked for session and price limit, retried for at most `close_retry_bars` bars (default 5), and on failure the position stays on the old contract with an `EvtRollClose` event; the expiry guard defaults to 1 trading day before expiry | Same; when the roll retries run out the old contract is force-closed at its last price |
| Crypto perpetual | `funding_policy: venue-rate` (default): the Hub polls the venue's real funding rates every minute and books them with the backtest's rule, without back-filling settlements missed while the Hub was down; a venue without a funding-rate API falls back to zero with a warning; `explicit-zero`: explicitly none | Real funding rates, `bt_funding_apr` only as a fallback |
| FX overnight swap | Not wired | Not wired |

## Corporate actions

Applies to A-shares and HK (futures only have rolls, crypto none). Paper and backtest share one conversion: a receivable dividend is declared on the ex-date and paid on the payment date, splits restate positions and fractional remainders are cash-settled; paper catches up on the ex-dates missed during a restart from the last rolled trading day of the ledger, backtest has no restart. Price adjustment is the same implementation in both modes (default pre-adjust, `markets.<label>.adjust`). Dividends carry no withholding tax; tushare supplies pre-tax dividends and bonus issues but no rights issues; the corporate-action source coverage for HK is not verified. See [Corporate actions](./corp_actions.md) and [Adjustment](./adjustment.md).

## Known differences at a glance

Paper and backtest use the same session, auction, price-limit and suspension guards, but a paper market order that is deferred is rejected (backtest keeps it working); A-share lot rounding differs; paper does not close positions, it only pauses new entries when maintenance margin is breached; US futures have no limit-percentage or maintenance-margin data (a data gap); paper does not back-fill funding missed while the Hub was down; FX swap is not wired. Backtest fills that depend on these constraints can behave differently in paper, so verify with a small paper account before going live.
