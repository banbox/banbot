---
title: "Upgrading from v0.9.x to v1.0"
---

v1.0 turns banbot from "one exchange, one market type" into a runtime that trades several markets at once (crypto, stocks, futures, forex and more). Configuration, the strategy API, database tables and API payloads all change incompatibly. This page lists the changes in the order you meet them during an upgrade and ends with a checklist.

The new model is described in full in [multi-market configuration](./multi_market.md), the [configuration guide](./configuration.md), [database](./database.md) and [price adjustment](./adjustment.md).

## Configuration {#config}

Loading a configuration is read-only and never rewrites an old file. A configuration that still carries a removed key fails to load with an error that names the replacement. `bot tool config-upgrade old.yml --out new.yml` writes the new file by the rules of this section and lists the decisions left to you, see the [upgrade guide](./upgrade_guide.md); the subsections below describe the rewrites it makes, and are enough to edit the YAML by hand.

### Rejected legacy keys

Each of these root keys fails the load with `` `<key>` is no longer a configuration key: <hint> ``. When a configuration carries several of them, only the alphabetically first one is reported per load.

| Legacy key | Hint in the error | Current form |
| --- | --- | --- |
| `exchange` | declare venues under `markets` (e.g. `markets: {crypto: {venue: binance, type: linear}}`) and their options under `venues.<id>` | `exchange.name` becomes `markets.<label>.venue` (or `data` with an optional `broker`); venue options under `exchange.<name>.*` move to `venues.<venue id>.*` |
| `market_type` | set `type` on the market entry under `markets` | `markets.<label>.type` |
| `contract_type` | set `kind` (perp / future / option) on the market entry under `markets` | `markets.<label>.kind`, one of `spot`, `perp`, `future`, `option`; the former `swap` is written `perp` |
| `extra_markets` | declare one entry per market under `markets` | One entry per market under `markets` |
| `stake_currency` | set `base_currency`, and `quote` on the market entry under `markets` | Root `base_currency` (one currency) and `markets.<label>.quote` (quote currency filter) |

### Account credentials

Credentials are no longer nested under the venue name. The former `accounts.<account>.<venue>.{prod,test}` fails with:

```text
accounts.user1.binance: credentials are no longer nested under the venue name; write `venue: binance` with `prod`/`test` beside it
```

The current form is `accounts.<account>.venue` with `prod` and `test` beside it. `venue` may be omitted when all markets trade on one venue; with several trading venues an account with credentials must name its `venue`.

### New required keys

- `markets` is required; without it the load fails with `` `markets` is required: declare at least one market, e.g. `markets: {crypto: {venue: binance, type: linear}}` ``. A label must match `^[a-z][a-z0-9_]*$`; when the label is not the name of an embedded rule profile, `profile` is required.
- `base_currency`: the currency of stake amounts, wallets and account equity. When omitted it is derived only if the first `quote` of every market is the same currency, otherwise the load fails with `` `base_currency` is required: ... ``.
- `fx_rates` (optional): fixed rates for currency pairs no price series covers.

### Rewrite example

These keys of an old configuration:

| Old configuration | Value |
| --- | --- |
| `exchange.name` | `binance` |
| `exchange.binance.fees.linear` | `{taker: 0.0005, maker: 0.0002}` |
| `market_type` | `linear` |
| `contract_type` | `swap` |
| `stake_currency` | `[USDT]` |
| `accounts.user1.binance.prod` | `{api_key: vvv, api_secret: vvv}` |

become:

```yaml
markets:
  crypto:
    venue: binance
    type: linear
    kind: perp
    quote: USDT
venues:
  binance:
    fees:
      linear: {taker: 0.0005, maker: 0.0002}
base_currency: USDT
stake_amount: 100
wallet_amounts: {USDT: 10000}
run_timeframes: [1h]
run_policy:
  - name: Demo
pairs: ['BTC/USDT:USDT']
accounts:
  user1:
    venue: binance
    prod: {api_key: vvv, api_secret: vvv}
    test: {api_key: vvv, api_secret: vvv}
```

Markets that used to be loaded together through `extra_markets` each become a market entry, and a strategy selects its markets with `run_policy[].markets`:

```yaml
markets:
  spot:
    profile: crypto
    venue: binance
    type: spot
    quote: USDT
  perp:
    profile: crypto
    venue: binance
    type: linear
    kind: perp
    quote: USDT
base_currency: USDT
run_timeframes: [1h]
run_policy:
  - name: Demo
    markets: [perp]
pairs: ['perp@BTC/USDT:USDT']
```

The other keys (`stake_amount`, `wallet_amounts`, `run_policy`, `pairs`, `pairlists`, `database`, `api_server`, `rpc_channels` and so on) stay where they were. Amounts such as `stake_amount` are now `base_currency` amounts.

## Strategy API {#strategy}

This section covers the instrument object, sid keys, removed globals and order semantics. The `Spec`/`Handlers` split of `TradeStrat`, the `OnData` entry and option-style `Enter/Exit` are listed row by row in [Strategy API migration](./strat_api_migration.md).

### The instrument object

| Before | Now |
| --- | --- |
| `StratJob.Symbol` (`*orm.ExSymbol`) | `StratJob.Ins` (`*orm.Instrument`) |
| `ExSymbol.ID` | `Instrument.ID` (the sid) |
| `ExSymbol.Symbol` | `Instrument.Symbol` |
| `ExSymbol.Exchange`, `ExSymbol.ExgReal` | `Instrument.Scope` (the listing scope of the instrument) |
| `ExSymbol.Market` (spot/linear/inverse/option) | `Instrument.Asset`, `Instrument.Kind`, `Instrument.Inverse`, plus `Quote`, `Settle` and more |

The type `orm.ExSymbol` and package functions such as `orm.GetExSymbol`, `orm.GetExSymbolCur` and `orm.GetSymbolByID` no longer exist. Instruments are looked up through the runtime's `catalog.Catalog`: `BySID(sid)`, `Lookup(symbol, market...)`, `Resolve(symbol)`.

### Keys are sids

Interfaces that were keyed by the symbol string are keyed by sid (`int32`):

| Interface | Before | Now |
| --- | --- | --- |
| `strat.Warms` | `map[string]map[string]int` | `map[int32]map[string]int` |
| `jobs` of `TradeStrat.OnBatchInfos` | `map[string]*JobEnv` | `map[int32]*JobEnv`; `JobEnv` gains `Sid` |

The same symbol in two markets is two instruments, two sids and two jobs. A reference subscription `s.Feeds().Ref(symbol, tf)` takes the symbol as `label@symbol` to name a market.

### Package globals and facade functions

The following package state and functions are removed; strategy code can no longer rely on a process-wide "current exchange / market":

- `core.ExgName`, `core.Market`, `core.IsContract`, `core.ContractType`, `core.MinStakeAmount`.
- The configuration globals of package `config` (such as `config.Accounts`, `config.Pairs`, `config.StakeCurrency`) and `config.GetStakeAmount`, `config.GetAccLeverage`.
- Package accessors such as `strat.GetJobs`, `strat.GetInfoJobs`, `strat.GetEnv`; the state is owned by the runtime's `strat.State`.
- `biz.GetWallets`, `biz.GetOdMgr`, `biz.GetAllOdMgr`.

Inside strategy callbacks use the job's own methods: `s.Ins` for the instrument, `s.Facts().Rules()` for its rules (`ShortAllowed`, `AdjustableLeverage` and more), `s.Facts().Cal()`, `s.Facts().TradingDay()`, `s.Facts().IsOpen()` for the calendar, `s.Facts().Exposure()` for the ledger position. See [custom strategies](./strat_custom.md#multi_market).

### Placing orders

- `strat.Notional` is a `base_currency` amount; the framework converts it to a quantity with the FX rate, the multiplier and the lot size.
- The global minimum stake is gone, and the former `legal cost must >= ...` error no longer occurs. The minimum order size comes from the instrument's rule set, and an order below it is rejected (`below_lot`, `below_min_qty`, `below_min_notional`, `rounds_to_zero`).
- Whether a short is possible is decided by `s.Facts().Rules().ShortAllowed`, no longer by "spot market or not".
- `strat.Leverage` only takes effect on instruments whose rule set has an adjustable leverage.
- A request refused by the rule set or the ledger no longer makes `Enter` return an error: `Enter` returns `nil`, the reason is delivered as an `EvtOrderRejected` event to the new `TradeStrat.OnEvent` callback (`evt.Reject.Reason`) and counted in `rejectCounts` of the report. Code that detects a failed order only from the return value needs an `OnEvent`.

```go
OnEvent: func(s *strat.StratJob, evt *strat.Event) {
    if evt.Kind == strat.EvtOrderRejected {
        log.Warn("order rejected", zap.String("reason", evt.Reject.Reason))
    }
},
```

## Database {#database}

With `database.auto_create: true` the new version runs its migrations the first time it connects to the database; a version step is recorded in `schema_migrations` only after it succeeded, and a failed step is retried at the next start. With `auto_create: false` no migration runs, so upgrade the schema first with an instance that enables it. Steps that delete, drop or rename existing data (listed in [Rolling back](#rollback)) stop the start-up until you opt in with `database.migrate: true` or `banbot tool db-migrate --apply`; `banbot tool db-migrate --plan --json` shows them with their row counts first. Migrations only go forward: back up the database before upgrading.

### Bar tables

| Item | What the migration does |
| --- | --- |
| `kline_<timeframe>` tables | Renamed in place to `bar_crypto_<timeframe>`; rows are neither rewritten nor backfilled |
| Coverage records | The table names recorded in `sranges` (TimescaleDB) / `sranges_q` (QuestDB) are rewritten to match |
| Other bar tables | `bar_stock_<timeframe>`, `bar_future_<timeframe>` and the tables of the other families are created at startup and start empty |

When the target table already exists:

- Empty target: the empty table is dropped, then the rename runs.
- Target with rows: the migration stops and drops nothing. TimescaleDB reports `cannot migrate kline_<timeframe>: bar_crypto_<timeframe> already exists and holds rows`; QuestDB reports `bar_crypto_<timeframe> already exists and holds rows of N instruments: merge or remove it manually`. Merge or remove one of the two tables by hand and start again.

On QuestDB the rename needs exclusive use of the tables: while another banbot process uses them it fails with `table ... is in use by another process`. After the rename the step succeeds only once the new table shows the same per-instrument row counts as the old one; on a timeout the step is not recorded and is retried at the next start. On TimescaleDB the rename runs inside one transaction.

### Instrument tables

| Item | What the migration does |
| --- | --- |
| `exsymbol` (TimescaleDB) / `exsymbol_q` (QuestDB) | Rows are copied to `instrument` (and `instrument_ver`) / `instrument_q` with the same sids, so stored series keep their owner. The old table stays in the database, is not dropped, and is no longer read or written |
| Field mapping of the copy | `scope` is `exg_real`, or `exchange` when that is empty (intended: the identity of an instrument does not depend on the venue it is reached through; the old `exchange` is kept as a `symbol_alias` row and the read model lists it in `venues[]`); `asset` is `crypto`; `kind` comes from the old `market`: `option` → `option`, `linear`/`inverse` → `perp`, anything else → `spot`; `inverse` is `market = inverse` |
| Aliases | One `(exchange, symbol) → sid` row per old symbol is written to `symbol_alias` / `symbol_alias_q` |
| Currency and rule fields | The copied rows carry no quote currency, settlement currency, lot size and similar facts. `banbot tool db-migrate --apply` fills in the base, quote and settlement currencies from the symbols at once (so `tool symbols` no longer returns empty currencies); the rule facts such as tick and lot need the venue market table: the first run after the upgrade (a back-test, `kline down` or a live run) fills them in from the table it loads and writes a new version, and until then `facts_pending` of `tool symbols` is `true`; later back-tests can run offline. Instruments the exchange has delisted, which its table no longer lists, only get their base, quote and settlement currencies from the symbol; their delist time is kept and their stored history can still be replayed |

### Adjustment factors and calendars

| Table | What the migration does |
| --- | --- |
| `adj_factors` / `adj_factors_q` | A `share` column is added and all rows are removed. Old rows hold ratios between adjacent segments while the new readers use cumulative factors, so the two cannot be mixed; factors are rebuilt by the next sync, see [price adjustment](./adjustment.md) and [corporate actions](./corp_actions.md) |
| `corp_action` / `corp_action_q` | Created |
| `calendars` / `calendars_q` | Dropped. Trading calendars are stored in `calendar_day` and `calendar_cov` (`calendar_day_q` and `calendar_cov_q` on QuestDB), see [calendars and sessions](./calendar_sessions.md). The `tool load-cal` command is removed |

Reference tables such as fundamentals, memberships and FX rates are not created by numbered migrations: each has its own idempotent create step that runs at schema setup, see [fundamentals](./fundamentals.md).

Bars are always stored as raw unadjusted prices and adjusted when read; `markets.<label>.adjust` defaults to `pre`.

### Rolling back an upgrade {#rollback}

Migrations only go forward, so the safest way back is the backup taken before the upgrade. When no backup is at hand, `scripts/db_rollback_0_4.sh` reverses the schema changes below for the old binary (v0.9.x). Run it with the new version stopped and with the database URL in `BANBOT_DB_URL`; without `--apply` it only prints the SQL:

```bash
export BANBOT_DB_URL='postgresql://...'
scripts/db_rollback_0_4.sh --backend timescale            # print the SQL
scripts/db_rollback_0_4.sh --backend timescale --apply --reset-adj-factors
banbot kline adj-calc --pairs BTC/USDT,ETH/USDT           # with the OLD binary: rebuild the adjustment factors
```

| Step (TimescaleDB version / QuestDB version) | Effect of the upgrade | Rollback |
| --- | --- | --- |
| Bar tables (13 / 8) | `kline_<tf>` renamed to `bar_crypto_<tf>`, `sranges` / `sranges_q` rewritten | The script renames them back and rewrites `sranges` / `sranges_q`; QuestDB waits until the rewrite is visible before it continues |
| `DROP TABLE calendars` / `calendars_q` (12 / 7) | The old calendar range table is gone | The script recreates it empty; the old binary refills it. Restore a backup to get the old rows |
| `DELETE FROM adj_factors` / `TRUNCATE adj_factors_q` (14 / 9) | All adjustment factors removed (they are derived data); a `share` column is added | The old rows cannot be restored from the database; `--reset-adj-factors` removes the cumulative rows the new version wrote, since the old binary reads them as ratios. Rebuild them with the old binary: `banbot kline adj-calc --pairs <symbols>`. The `share` column stays and is harmless |
| `exsymbol_sid_seq` dropped (15, TimescaleDB) | `exsymbol.id` has no default | The script recreates the sequence and the default, advanced past the largest sid of `exsymbol` and `instrument` |
| Instrument tables (11 / 6), calendar tables (10), `corp_action` (14 / 9) | New tables | Left in place; the old binary ignores them |
| `schema_migrations` | Markers above 9 (TimescaleDB) / 5 (QuestDB) | Removed (QuestDB: the table is rebuilt and the old one dropped only after the copy shows the same row count), so a later upgrade runs the steps again |

The script refuses (exit 3) when the new version registered instruments the old catalog does not know, because the old binary cannot find their series; restore the backup instead or pass `--force`. Data written after the upgrade through the new tables (new instruments, corporate actions, calendars) is not carried back.

## APIs and command line {#payloads}

### Instrument identity

In Web API payloads an instrument is described by `sid`, `symbol`, `scope`, `asset`, `kind`, `market` and `venue`:

| Former field | Current field |
| --- | --- |
| `id` | `sid` |
| `exchange` | `venue` (data venue id of the instrument's market) |
| `exg_real` | `scope` (listing scope of the instrument, always present) |
| `market` (market type spot/linear/…) | `market` now means the market label; empty when the instrument belongs to no market |
| none | `asset`, `kind` |

### K-line endpoints

| Endpoint | Change |
| --- | --- |
| `GET .../symbols` | New optional query `market` (label); in each item `exchange` becomes `venue`, `market` is the label, and `sid`, `scope`, `asset`, `kind` are added |
| `GET .../hist`, `GET .../order_excursion` | Query `exchange` is removed; `sid` and `market` (label) are added; `symbol` is optional when `sid` is given |
| `subscribe` / `unsubscribe` of the K-line WebSocket | `exchange` is removed from the message; `sid` and `market` (label) are added. Pushed frames are `{topic:"series",data:{series,secs,upd}}` instead of `{a,series,secs,upd}` |

A request that needs one market answers 400 on a runtime with several markets when it names none (`... works on one market, this runtime has N (...): name the market`).

### Dev and live servers

| Endpoint | Change |
| --- | --- |
| `GET /api/dev/symbols` | Queries `exchange` and market type become `market` (label, optional) |
| `GET /api/dev/symbol_info`, `/symbol_gaps`, `/symbol_data`, `/series_ranges` | Queries `exchange` and `market` are removed; the sid selects the instrument |
| `POST /api/dev/data_tools` | `exchange` and `exgReal` are removed from the body; `market` changes from a market type to a market label |
| Export config YAML (`klines`, `adj_factors`, `calendars`) | `exchange` and `exg_real` are removed in favour of `venue`; a file that still writes the old keys is rejected |
| `market_universe` of the runtime data plan request | `exchange` and `exg_real` of each item are removed in favour of `venue`; `market` is a market label (the old keys fail strict decoding and `market_universe_sha256` changes with the field names) |
| Live `GET balance`, `POST refresh_wallet` | `items` has one row per currency (simulated and execution accounts read their ledger) with new `frozen`, `unsettled`, `receivable`, `rate`; `total_fiat` is 0 while a currency has no rate |
| Live `GET account_snapshot` (MCP `get_account_snapshot`, new) | Cash per currency (`total`/`free`/`frozen`/`unsettled`/`receivable`/`margin`/`unrealized`/`rate`/`total_base`) and positions per instrument (long/short `qty`/`sellable`/`today`/`yesterday`/`avg_price`, `mark`, `value_base`); a value without a mark or rate is null |
| `POST /api/dev/bt_data_draft` | `exchange` and `market` are removed from the body; the generated configuration writes `run_policy[0].markets` |
| Live login response, `statistics` | The former `exchange` and `market` become a `markets` array of `{label, profile, data_venue, trade_venue, type}` |
| Field keys of the setup wizard | `exchange.name` → `market.venue`, `market_type` → `market.type`, `stake_currency` → `base_currency`, plus the new `market.label` and `account.venue` |

### Command line

- `tool load-cal` (`load_cal`) is removed.
- `series` gains `fin-down` (download fundamentals) and `ref-sync` (sync memberships, FX rates, yield curves, overnight rates, bond terms).
- Flag names of the data tools such as `--exchange`, `--exg-real` and `--adj` are unchanged.

## Behaviour changes {#behaviour}

- **Accounting**: backtests and simulated accounts without a venue are booked by a ledger that is the source of truth for cash, positions, fees and margin, with rules from the rule set of each instrument's market. `account.VenueBalances` is only a read view of the account's money; its former accounting methods (`EnterOd`, `ExitOd`, `ConfirmOdEnter`, `ConfirmOdExit` and others) are removed. See the [backtest guide](./backtest.md#accounting-model).
- **Currency**: amounts are expressed in `base_currency` and converted with FX rates; an order without a rate is rejected with `fx_unavailable`, and valuations and reports mark the currency as unavailable instead of treating it as 0 or 1.
- **Fees**: itemized as commission, stamp duty, transfer fee, exchange fee and so on in `Info.Ledger` of the order.
- **Trading days**: report groups, "today" in live statistics and the annualization factor follow the trading calendar of each instrument; for crypto the results equal the UTC-day ones. See [reports](./reports.md).
- **Report fields**: `detail.json` gains `annualDays`, `annualDaysSource`, `fxUnavailable`, `rejectCounts`, `dailyReturns` and `feeBreakdown`, plus `tfScoreMisses` when an instrument scores below the K-line quality threshold; see [Reports](./reports.md) for their meaning.
- **`low_cost_action`**: the key is removed and a configuration that still sets it is rejected; the minimum order size comes from the instrument rule set.
- **Sparse buckets without a trade**: a larger bucket holding any source bar is output, even when none of them traded and there are few (v0.9.7 dropped a bucket with less than 20% of its source bars and no volume). Timeframes that are not stored (4h, 3d and so on), live resampling and `BuildOHLCV` may therefore return more zero-volume bars than v0.9.7.

## Upgrade checklist {#checklist}

1. Back up the database and the data directory. Migrations only go forward; going back means the backup or the [rollback script](#rollback).
2. Stop every old process that uses the same database (spider, bots, dev Web, MCP instances) before starting the new version; run the spider and the bots on the same version.
3. Rewrite the configuration (`bot tool migrate-strategy` converts strategies and configurations together, see the [upgrade guide](./upgrade_guide.md); a single configuration also has `bot tool config-upgrade`): remove `exchange`, `market_type`, `contract_type`, `extra_markets`, `stake_currency`; add `markets`, `venues`, `base_currency`; change account credentials to `venue` with `prod`/`test`.
4. Change strategy code (the command of step 3 already converted it; handle the `manual` sites it lists): `s.Symbol` becomes `s.Ins`; `Warms` and `OnBatchInfos` use sid keys; remove references to the deleted package globals and functions; implement `OnEvent` where rejections matter. Rebuild.
5. Run `banbot tool db-migrate --plan --json` and read the destructive steps. Make sure `database.auto_create: true` and `database.migrate: true` (or run `banbot tool db-migrate --apply`), then run one command of the new version that connects to the database (a backtest, for example). QuestDB logs one `bar table migrated` line per renamed bar table. When a migration fails, act on the error message and start again; unfinished steps are retried.
6. Start market data sync so that migrated instruments receive their currency and rule facts and adjustment factors are rebuilt; run `series fin-down` and `series ref-sync` when fundamentals or FX rates are needed.
7. Adjust external programs that call the APIs as described in [APIs and command line](#payloads): `exchange`/`exg_real` become `venue`/`scope`, `market` carries a market label, and `sid` is the preferred way to name an instrument.
8. Rerun a backtest over a known range and check the report: `rejectCounts` and `fxUnavailable` should match expectations. After a live account starts, check its order list and positions.
