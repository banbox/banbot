# Dashboard and statistics API payloads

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

The site itself calls `POST /api/login` (to get `token`) and `GET /api/bot/today_num` (every 10 minutes, to refresh a bot's daily closed/open profit); the other endpoints serve the Dashboard front end and AI tools. `/api/bot/*` requests need `X-Authorization: Bearer <token>` and `X-Account: <account name>`. The control endpoints (`/api/bot/open_gate`, `/api/bot/order_halt`, `/api/bot/exec_status`) carry no `schema_version`; see [Live trading](./live_trading.md#entry-gate-close-only-mode) and [Shared accounts and Hub](./execution.md#operation-and-troubleshooting). The endpoints of the development web (`web/dev`) belong to the research UI and are not covered by this contract.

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
| `lastProcess` | Timestamp (ms) of the last processed market data |
| `env` | Run environment |
| `allowTradeAt` | Millisecond timestamp until which the account may not open positions; 0 when not paused |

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
| `winNum`, `lossNum`, `winRate`, `profitFactor` | Winning/losing orders, win rate (0-1), profit factor |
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

`GET /api/bot/performance?group_by=symbol|month|week|day`: `{schema_version, items[], enters[], exits[], total}`; the elements are as above (without `nums`, `minTime`, `maxTime`); `enters`/`exits` group by entry/exit tag. `total` sums every closed order of the request (the same fields, empty `key`, zero values when there are no orders); the page shows its totals and win rate from the backend. All three arrays are empty when no task is running.

## Bot orders

Each order returned by `GET /api/bot/orders` (`list_orders`), `GET /api/bot/order_detail` and the agent order read is one position record: `enter` is the entry leg and `exit` the exit leg (present once the order has exited). Besides the order fields and `curPrice`, the engine states the role of each leg, so the site need not infer closes from entry links:

| Field | Meaning |
| --- | --- |
| `enter_intent` | Entry leg: `{is_exit:false, position_side}` |
| `exit_intent` | Exit leg (including legs split off by a partial exit); omitted while the order has no exit leg: `{is_exit:true, position_side}` |

`position_side` is `long` or `short`, the side of the position the order belongs to (the venue position side in hedge mode, the order direction in one-way and spot markets). The role comes from the `enter` flag stored when the leg was created, so it also holds for orders stored earlier; no migration is needed.

## Compatibility guarantee and tests

- `web/live/portfolio/testdata/golden/*.json` and `web/live/access/testdata/golden/login.json` pin the fields, types and order of every payload. A field change must update the golden (`UPDATE_GOLDEN=1 go test ./web/live/...`), this page and the version constants in `web/live/common/schema.go`.
- `web/ui/src/lib/api.gen.ts` is generated from the same structs (`go generate ./web/opgen`); `TestGeneratedTypesAreCurrent` keeps it in step with the code.
