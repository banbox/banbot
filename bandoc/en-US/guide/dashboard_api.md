---
title: "Dashboard and statistics API payloads"
---

The account and statistics endpoints of the live Dashboard (`api_server`) are a versioned contract: the site (bansite) and other external programs read the login token, balances, positions and daily/historical statistics from them. This page lists the path, fields and version of each endpoint. The fields are generated from Go structs and pinned by golden tests. The command-line output contracts are in [CLI JSON contracts](./cli_json.md).

## Versioning rules

- Every payload is one JSON object with an integer `schema_version` at the top level and no envelope (the same style as `schema_version` in the backtest `detail.json`).
- Within one version only fields are added; the name, type and meaning of existing fields do not change. Renaming, removing or redefining a field raises the integer version. Readers must ignore unknown fields.
- Field names keep their existing spelling (mostly camelCase; balance and account snapshot are snake_case); nothing was renamed for consistency.
- Amounts are `float64`. A value that is not available is `null` (account snapshot) or omitted (balance `rate`), never replaced by 0.
- Errors carry no `schema_version`: an HTTP status and `{"code":"…","message":"…"}` (optionally `field`, `details`).
- These endpoints are also MCP tools (`get_balance`, `get_account_snapshot`, `get_today_stats`, `get_statistics`, ...) and return the same payload.

| Endpoint | Method and path | Current version |
| --- | --- | --- |
| [Login](#login) | `POST /api/login` | 1 |
| [Bot status](#bot-status) | `GET /api/bot/bot_info` | 1 |
| [Balance](#balance) | `GET /api/bot/balance`, `POST /api/bot/refresh_wallet` | 1 |
| [Account snapshot](#account-snapshot) | `GET /api/bot/account_snapshot` | 1 |
| [Strategy jobs](#strategy-jobs) | `GET /api/bot/stg_jobs` | 1 |
| [Today statistics](#today-statistics) | `GET /api/bot/today_num` | 1 |
| [Historical statistics](#historical-statistics) | `GET /api/bot/statistics` | 1 |
| [Traded symbols](#traded-symbols) | `GET /api/bot/task_pairs` | 1 |
| [Group statistics](#group-statistics) | `GET /api/bot/group_sta` | 1 |
| [Performance groups](#performance-groups) | `GET /api/bot/performance` | 1 |
| [Daily equity by strategy and market](#daily-equity-by-strategy-and-market) | `GET /api/bot/strategy_equity` | 1 |

The site itself calls `POST /api/login` (to get `token`) and `GET /api/bot/today_num` (every 10 minutes, to refresh a bot's daily closed/open profit); the other endpoints serve the Dashboard front end and AI tools. `/api/bot/*` requests need `X-Authorization: Bearer <token>` and `X-Account: <account name>`. The control endpoints (`/api/bot/open_gate`, `/api/bot/order_halt`, `/api/bot/exec_status`) carry no `schema_version`; see [Live trading](./live_trading.md#entry-gate-close-only-mode) and [Shared accounts and Hub](./execution.md#operation-and-troubleshooting). The endpoints of the development web (`web/dev`) belong to the research UI and are not covered by this contract.

## Multiple accounts

When one robot runs several accounts (live; in paper mode a policy must name `run_policy[].account`, see [Configuration](./configuration.md#multi-account-configuration)), all accounts share one `api_server` port, one login, one WebSocket hub and one gateway link. Account endpoints are dispatched by the `X-Account` header to that account's own runtime (`/api/inspect_result` reads the `account` query parameter), so every `/api/bot/*` path, parameter and payload is the same on each account:

- The login `accounts` map holds the accounts the user is granted in `api_server.users[].acc_roles` that are configured; switch account by changing `X-Account`, with no new login.
- A missing `X-Account` is 400; a user without a grant on the account and an unknown account are both 403 (the answer does not reveal whether the account exists); an account whose runtime has not started yet is 403 as well, retry shortly.
- `/api/bot/ws` takes the account from the WebSocket sub-protocol `account.<base64url account name>`; `/api/ws/ohlcv` and `/api/kline/*` are process-wide market-data endpoints that resolve symbols through the runtimes of all accounts in turn.
- With more than one tradable account the approval journal lives per account (`<data dir>/approvals/<account>`); every account has its own approval service, rules load per `rules[].account`, and approving one account's request never releases another account's; MCP approvals on a real account need `allow_real_account` and hard-limit rules for each account separately.
- The reverse node link (`gateway_link`) announces every account over one connection, so the node token and `grants` must cover them; `gateway_read` picks the account's reader by `X-Account`.

Every account has its own order history, statistics and equity curve, in `dry_run` as in `prod` and `test`. A `dry_run` bot upgraded from a version in which its accounts shared one history keeps that history on one of them: the first account by name that has orders in it. Nothing is deleted or moved, the other accounts start a new history, and a log line names both. For the account that keeps it, history reads return only the closed orders its `archive_key` names; what cannot be attributed is marked `history_shared_across_accounts: true` (rows without an account in the key, and the equity curve and per-strategy equity from before the upgrade), and the Dashboard shows a "shared history" note there. A renamed `dry_run` account is a new account with a new history.

## Login

`POST /api/login`, body `{"username","password"}` (plus `turnstile_token` or `pow_token` when configured).

| Field | Meaning |
| --- | --- |
| `schema_version` | 1 |
| `name` | Bot name (config `name`) |
| `token` | JWT; send it as `X-Authorization: Bearer …` |
| `env` | Run environment: `prod` or `dry_run` |
| `markets` | Markets of the run, items `{label, profile, data_venue, trade_venue?, type?}` |
| `accounts` | Account name to role |

## Bot status

| Field | Meaning |
| --- | --- |
| `schema_version` | 1 |
| `cpuPct`, `ramPct` | Machine CPU and memory usage in percent (sampled for about 1 second) |
| `lastProcess` | Timestamp (ms) of the last processed market data; 0 until any arrives |
| `env` | Run environment |
| `allowTradeAt` | Millisecond timestamp until which the account may not open positions; 0 when not paused |

`GET /api/bot/exec_status` also reports `feed`, the age of the account's market data, so a bot whose feed stalled while its API still answers can be told apart: `now_ms`, `start_ms`, `heartbeat_ms` / `heartbeat_age_ms` (last data received), and for the instrument furthest behind its trading calendar (measured in its own finest period, among those the jobs trade) `pair`, `last_bar_ms` / `last_bar_age_ms`, `expected_bar_ms` (open of the next bar the calendar expects, in the future while its market is closed) and `min_timeframe_ms` (its finest period; before any bar, the smallest job timeframe). Unknown values are omitted. The Dashboard warns that data is stale when `now_ms - expected_bar_ms` (without any bar yet, `now_ms - start_ms`) exceeds 3 times `min_timeframe_ms`.

## Balance

`GET /api/bot/balance` and `POST /api/bot/refresh_wallet` (refreshes from the exchange first) return the same payload.

| Field | Meaning |
| --- | --- |
| `schema_version` | 1 |
| `total` | Account total in the base currency |
| `items[].symbol` | Currency |
| `items[].total` | Total (including unrealized profit `upol`) |
| `items[].upol` | Unrealized profit |
| `items[].free` | Available |
| `items[].used` | In use (frozen, margin) |
| `items[].total_fiat` | Value in the base currency; 0 without a rate |
| `items[].frozen`, `unsettled`, `receivable`, `rate` | Ledger-backed accounts only (simulated and execution accounts): frozen, unsettled, receivable and the rate to the base currency (`rate` is omitted without one). The exchange balance of a real account has only the six fields above |

## Account snapshot

Per-currency cash and per-instrument positions of the account's ledger; the fields are `execution/ledger.AccountView` flattened.

| Field | Meaning |
| --- | --- |
| `schema_version` | 1 |
| `account`, `source` | Account name; ledger source: `ledger` (simulated ledger), `execution` (embedded execution account), `hub` (Hub snapshot), `wallet` (exchange balance of a real account) |
| `positions_available` | Whether the source holds positions (false for `wallet`) |
| `buckets_known` | Whether today/yesterday/sellable of the positions are known (false for a Hub snapshot, where they are 0) |
| `base`, `equity` | Base currency; account equity (`null` while a rate or mark is missing, listed in `missing_rates`, `missing_marks`) |
| `cash[]` | `currency`, `total`, `free`, `frozen`, `unsettled`, `receivable`, `margin`, `unrealized`, `rate`, `total_base`, `free_base`; the `_base` fields and `rate` are `null` without a rate |
| `positions[]` | `instrument`, `symbol`, `currency`, `long`/`short` (`qty`, `sellable`, `today`, `yesterday`, `frozen`, `locked`, `cost`, `avg_price`), `mark`, `value`, `value_base`, `unrealized`, `unrealized_base`, `buckets_assumed` |
| `instruments` | Catalog facts of the held instruments, keyed by instrument id: `sid`, `symbol`, `scope`, `asset`, `kind`, `market`, `venue`, `combined`, `list_ms`, `delist_ms`, `agg_rules` |

## Strategy jobs

| Field | Meaning |
| --- | --- |
| `schema_version` | 1 |
| `jobs[]` | `pair`, `strategy`, `tf`, `price` (latest), `odNum` (open orders), `lastBarMS` |
| `strats` | Strategy name to loaded version |

## Today statistics

The endpoint the site reads. Profits are in the base currency; "today" is the trading day of each instrument, not the UTC day.

| Field | Meaning |
| --- | --- |
| `schema_version` | 1 |
| `running` | The bot has a running task |
| `dayDoneNum`, `dayDonePft` | Orders closed today and their profit |
| `dayOpenNum`, `dayOpenPft` | Currently open orders and their floating profit |
| `fxUnavailable` | Currencies without a rate whose profit is not in the sums; `[]` when none |

## Historical statistics

| Field | Meaning |
| --- | --- |
| `schema_version` | 1 |
| `orderNum`, `doneOrderNum` | All orders (including open ones) and closed orders |
| `doneProfitSum`, `doneProfitMean`, `doneProfitPctSum`, `doneProfitPctMean` | Profit total and mean of closed orders, and as percent of cost (the total over the total cost, the mean over per-order returns, unit %) |
| `allProfitSum`, `allProfitMean`, `allProfitPctSum`, `allProfitPctMean` | The same including open orders |
| `firstOdTs`, `lastOdTs` | Entry time (seconds) of the first and last order |
| `avgDuration` | Mean holding time in seconds |
| `bestPair`, `bestProfitPct` | Symbol and return (a fraction, 0.1 is 10%) of the best closed order |
| `winNum`, `lossNum`, `winRate`, `profitFactor` | Winning/losing orders, win rate (0-1), profit factor (gross profit / gross loss; `null` without a loss) |
| `expectancy`, `expectancyRatio` | Expectancy and expectancy ratio over daily profits |
| `maxDrawdownPct`, `maxDrawdownVal` | Maximum drawdown of daily profits (%, amount) |
| `totalCost` | Sum of the entry cost of all orders |
| `botStartMs`, `runTfs`, `markets`, `pairs` | Start time, run timeframes, markets (as `markets` of the login) and symbols |
| `fxUnavailable` | As in today statistics |

## Traded symbols

`GET /api/bot/task_pairs?start_ms=&end_ms=`: `{schema_version, pairs: [symbol…]}`, the symbols traded in the range.

## Group statistics

`GET /api/bot/group_sta`: `{schema_version, items[], next_cursor?}`; the list is not paged (`next_cursor` is always omitted). `items[]` has `key`, `holdHours`, `totalCost`, `profitSum`, `profitPct`, `closeNum`, `winNum`, `winRate` (`winNum/closeNum`, 0 to 1), plus `nums` (a sample of the order series, at most 300), `minTime`, `maxTime`.

## Performance groups

`GET /api/bot/performance?group_by=symbol|month|week|day`: `{schema_version, items[], enters[], exits[], total, durations}`; the elements are as above (without `nums`, `minTime`, `maxTime`); `enters`/`exits` group by entry/exit tag. `total` sums every closed order of the request (the same fields, empty `key`, zero values when there are no orders); the page shows its totals and win rate from the backend. `durations` is `{wins, draws, losses}`: the mean holding time in seconds of the winning, draw and losing closed orders of the request (0 for a class without orders). All three arrays are empty when no task is running.

## Bot orders

Each order returned by `GET /api/bot/orders` (`list_orders`), `GET /api/bot/order_detail` and the agent order read is one position record: `enter` is the entry leg and `exit` the exit leg (present once the order has exited). Besides the order fields and `curPrice`, the engine states the role of each leg, so the site need not infer closes from entry links:

| Field | Meaning |
| --- | --- |
| `enter_intent` | Entry leg: `{is_exit:false, position_side}` |
| `exit_intent` | Exit leg (including legs split off by a partial exit); omitted while the order has no exit leg: `{is_exit:true, position_side}` |

`order_ref` identifies the position itself and is the same while it is open and after it is closed. The `id` is not: an open order of an execution account carries the ledger-derived ID, and the closed record stored in the order history gets its own database ID. It is omitted for orders without a ledger lot.

`position_side` is `long` or `short`, the side of the position the order belongs to (the venue position side in hedge mode, the order direction in one-way and spot markets). The role comes from the `enter` flag stored when the leg was created, so it also holds for orders stored earlier; no migration is needed.

## Close preview

`GET /api/bot/close_preview?source=bot&order_id=<ID|all>` (or `source=position`) returns `items[]` with `symbol`, `side`, `quantity`, `notional`, `pnl` and their units: `currency` (of `notional` and `pnl`: the settlement coin of an inverse contract, else the quote currency), `price_currency` and `quantity_unit` (the base coin, or `contract` for contracts or lots). The unit fields are omitted when the instrument is unknown. Nothing is closed by this call.

## Refused entries

`GET /api/bot/refused_entries` answers "why did it not trade": the strategy entries that were definitely refused for the account (no order was placed; an order whose outcome is still unknown is not listed, so check positions before entering again), newest first (`time_ms`, `pair`, `strategy`, `timeframe`, `side`, `tag`, `code`, a short `detail` that is untrusted text, and `advice_record_id` for an advice refusal). Filters: `from_ms`, `to_ms` (exclusive), `code`, `pair`, `strategy`; paging by `cursor` and `limit` (default 50, at most 200). The list is kept in memory only: `since_ms` is when recording started (the bot start), at most `capacity` (500) refusals per account are kept and `dropped` counts those not recorded. A restart empties it. Manual openings are not listed. The Orders page shows it below the bot orders.

## Daily equity by strategy and market

`GET /api/bot/strategy_equity?start_ms=&end_ms=` (MCP `get_strategy_equity`, `read` level) splits the account equity curve by strategy and by market. `start_ms` and `end_ms` bound the days (milliseconds, unbounded by default; a start after the end is 400). The backtest `detail.json` key `strategyEquity` has the same structure. The Dashboard Performance page and the backtest report Returns tab draw the cumulative contribution of each strategy (or market) from it, with the account equity change and `unattributed` shown as their own lines; an older backtest report without the key shows a short note instead.

| Field | Meaning |
| --- | --- |
| `schema_version` | 1 |
| `currency`, `initial` | Currency and the base of the curve |
| `dates` | End of each UTC day (ms); the last entry is the current moment; the same grid as the first column of the backtest `dailyEquity` |
| `equity` | Account equity of each date (the bot curve, as in `equity_curve?kind=bot`) |
| `strategies`, `markets` | `{series: {name: [cumulative contribution...]}, unattributed: [...]}`; orders without a strategy name or market go to the name `unknown` |
| `sum_rule` | The identity in words |

`series` values are cumulative contributions, not equity levels: the net profit (fees and funding included) of the strategy's (market's) orders closed by the day end plus the floating profit of its orders still open. For every day and dimension `equity[i] = initial + sum(series[*][i]) + unattributed[i]` holds exactly; The floating profit of the orders still open is attributed to the strategy and market of each order and never lands in `unattributed`. `unattributed` is the remainder and holds only what no order owns: in live/paper (the curve is the bot base plus the net profit of the orders; deposits are not in it) float rounding, orders that no longer exist in the order database or were rewritten afterwards, and the floating profit of days on which several strategies (markets) held open orders in snapshots written before the split existed (every equity snapshot now carries its open profit split per strategy and per market; old rows have none); in a backtest (account equity) also deposits, withdrawals, transfers, interest on idle cash, fees or funding that no order carries, FX revaluation, currencies without a rate and liquidation zeroing. The JSON shape is unchanged. An account without history (no task) returns empty arrays, not an error.

## AI client calls

`GET /api/bot/mcp_calls` returns the tool calls AI clients made on the account's live MCP endpoint, newest first; it needs the `admin` role on the account. Query: `from_ms`, `to_ms`, `tool`, `outcome` (`ok`, `error` for any failure, or an error code), `key` (API key id), `cursor`, `limit` (default 50, max 200). Reply: `enabled`, `retention_days`, `dropped`, `next_cursor` and `calls[]` with `at_ms`, `tool`, `level`, `class`, `key_id`, `client`, `outcome`, `error`, `duration_ms`. What is recorded: [call log](../advanced/mcp.md).

## AI advice

Reads of what [AI advice](ai_advice.md) decided, always limited to this bot and the account of the request, at `read` level.

| Route (under `/api/bot`) | MCP tool | Content |
| --- | --- | --- |
| `GET /advice/status` | `get_advice_status` | `enabled`, `mode`, `posture_source`, `share_account_data`, `postures` (`policy`, `instrument`, `state`, `allow_long`, `allow_short`, `scale`, `confidence`, `reason`, `model`, `record_id`, `visible_at_ms`, `expires_at_ms`, `hypothetical` for shadow), today's `usage` (this bot and account), `shared_usage` (every bot and account of the data directory) and the `limits` for the latter, `breaker_reason`, `skipped_ticks`, `failures`, `last_error`, `failed` (why shadow advice could not start), `clock_lead_ms` (stored decisions are this far ahead of the clock); with [review](ai_advice.md#review), `review` with its own `usage`, `limits`, breaker, counts and `skipped`, always `hypothetical`, plus `acts_today` (answered reviews of the current UTC day by what they would have done), or `unavailable` when reviews could not start; `posture` (`source`, `every_ms`, `ttl_ms`, covered `policies`); `entries` (answers of the gate since the start of the run: `passed`, `scaled`, `blocked`, `by_reason`); `refused_today` (entries applied postures refused in the current UTC day: `by_reason` and the newest 20 `items` with the deciding `record_id`; `earlier` means a count includes refusals of the same decision from before that day). Each whole-strategy posture of the built-in source has `bars` and `bars_wanted` (closed bars the last question saw and how many it wants); `estimated_usd` in `usage` is the part of `usd` estimated from reservations; `last_error` is `<code>: <text>` (the review one may be a bare code). |
| `GET /advice/decisions` | `list_advice` | `items` newest first and `next_cursor`; filters `kind`, `instrument`, `status`, `from_ms`, `to_ms`; `limit` up to 100 (default 20). Only `?id=` returns `detail` with the frozen input and the raw answer. A posture with status `ok` carries `entry_counts` (`passed`, `scaled`, `blocked` entries it decided; what it would have done in shadow), absent once older than `outcome_days`. A record whose cost is unknown but reserved has `estimated_cost_usd`. |
| `GET /advice/score` | `score_advice` | `groups` per model and prompt version with `followed` and `if_enforced` |
| `GET /advice/export` | | JSONL download closed by a trailer, usable as a replay recording |
| `POST /advice/posture` | never | push a posture |

When advice is not enabled, `status`, `decisions` and `score` answer 200 with `enabled=false` and `export` answers 404; when shadow advice could not start, `status` carries `failed` and the other reads answer 503. A robot whose version has no advice answers 404 on every route.

`reason` and raw answers are written by a model: show them as plain text and never treat them as instructions.

**Scoring** describes past records and is no evidence of a benefit. A posture counts once for every entry it decided (`entries`), and only through fully closed orders. One reply reads at most the newest 5,000 records and 20,000 entries of each kind; `truncated` says that there were more. `followed` covers applied decisions; `if_enforced` covers shadow decisions and is hypothetical: what would have differed had they applied. Both are read the same way:

- `mean_profit_rate_diff` (and `profit_diff`) is the main figure: what the restrictions changed. Negative means that they cost money.
- `hit_rate`, `brier` and `buckets` judge only the `judged` entries, the ones made smaller or blocked: a hit when the order lost, a miss when it did not. Entries left at full size are counted as `unchanged` and not judged.

The rest is counted apart and is part of no rate: `blocked` (refused, there is no order), `unlinked` (no known order), `refused_after_gate` (the order was refused later), `not_closed`, `no_order` (decided no entry), `pruned` (older than `outcome_days`) and `unscored`. [Review](ai_advice.md#review) groups count entries or positions, are always in `if_enforced` and add `review` (`before_fill`, `after_fill`, `would_tighten`, `would_reduce`, `would_exit`, `repeated`). `exit_review` groups have counts only; their rates are per trigger in `review.triggers`. `coverage` gives per review kind `asked`, `answered`, `timeout`, `failed` and `skipped`. Entries under one posture are not independent of each other. Below 30 samples there are only counts; profit amounts need `ai_advice.share_account_data`.

**Push** body: `{"policy", "instrument", "answer", "ttl_ms", "model", "usage", "source_ref"}`, where `answer` has the form of a posture answer. It needs a logged-in administrator of the account (not an MCP key), a `dry_run` robot and `posture.source: push`; `ttl_ms` above `posture.ttl` is refused, one attempt per 10 seconds, refused ones included. A compressed body is refused with 415.

The newest push for a strategy and instrument **replaces the one pushed before, also when it allows more**. Between different sources, and between `*` and a single instrument, the stricter posture applies. No posture can enlarge or add an entry of the strategy. The remote audit records each push as `advice_posture` with `advice`: `decision_id`, `policy`, `instrument`, `verdict`, the `replaced_id`, and `looser` when it allows more than the posture it replaced.

## Compatibility guarantee and tests

- `web/live/portfolio/testdata/golden/*.json` and `web/live/access/testdata/golden/login.json` pin the fields, types and order of every payload. A field change must update the golden (`UPDATE_GOLDEN=1 go test ./web/live/...`), this page and the version constants in `web/live/common/schema.go`.
- `web/ui/src/lib/api.gen.ts` is generated from the same structs (`go generate ./web/opgen`); `TestGeneratedTypesAreCurrent` keeps it in step with the code.
