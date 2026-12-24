---
title: "Database"
---

banbot stores market data, time-series data, and related metadata in QuestDB or TimescaleDB. Both use the PostgreSQL protocol; strategies, backtests, K-line tools, and custom time-series data work the same way with either backend. Select the backend in the configuration. Table changes when upgrading from v0.9.x are in [Upgrading from v0.9.x · database](./upgrade_0_4.md#database).

## Choosing a Backend

| Backend | Suitable for | Deployment |
| --- | --- | --- |
| QuestDB | Quick local setup focused on market-data writes and reads | Install it explicitly with `bot tool install-questdb` (or yourself); when it is not running locally, banbot starts the installed one |
| TimescaleDB | Existing PostgreSQL infrastructure managed by operations teams | Deploy PostgreSQL and the TimescaleDB extension yourself first |

Do not alternate between backends for different bots using the same `BanDataDir`. The table structures and data files are not directly interchangeable; plan export, conversion, and import separately before migrating.

## QuestDB Configuration

QuestDB's default PGWire port is `8812`. Explicitly setting `db_type` avoids incorrect detection when the port changes.

```yaml
database:
  db_type: questdb
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
  max_pool_size: 50
  auto_create: true
  qdb_mem_pct: 0.3       # Allocation ratio of total system memory, valid range (0,1]
  qdb_max_mem_mb: 16384  # Maximum memory usage in MB
  # ilp_addr: 127.0.0.1:9000  # HTTP endpoint for ILP bulk writes (default: url host, port 9000; "off" disables)
```

No banbot command installs a database implicitly (`trade`, `hub`, `backtest`, `spider`, `web`, MCP and every `tool` subcommand alike, with or without `--net-off`). (Separately, `bot web` downloads its Web UI files when they are missing or stale, unless `--net-off` is set.) QuestDB has exactly one installation entry point: `bot tool install-questdb` (Homebrew first on macOS, otherwise the release tarball under `/opt/questdb` or `~/.local/share/questdb`; an existing installation is left alone; with `--net-off` it refuses before any request, exit code 5 / `net_error`). When a connection fails, the backend is QuestDB and the database host is this machine (`127.0.0.1`, `localhost`, `::1`, a unix socket), a read-write open starts the **installed** QuestDB (data directory `<BanDataDir>/qdbdata`, which needs `--datadir` or `BanDataDir`); when none is installed it fails with `storage_backend_missing` (exit code 10, separate from a retryable database failure) whose message names what is missing and the command to run. A read-only open (`tool db-migrate --plan`, the read model) and a remote host never start anything: the failure is `db_conn_failed`. For offline machines install the database beforehand or use TimescaleDB (banbot never installs or starts TimescaleDB).

`qdb_mem_pct` defaults to 0.3 and `qdb_max_mem_mb` to 16384. They tune locally started QuestDB, rather than imposing a hard limit on an existing remote service or the whole process. The ratio uses total system memory; zero or invalid ratios fall back to the default.

K-line bulk writes go through the QuestDB line protocol (ILP) over HTTP, the `ilp_addr` endpoint (default: the host of `url`, port 9000, with the credentials of `url` as basic auth). NULL values are omitted from the line, numbers are coerced to the column type, and a value ILP cannot carry (for example a JSON value) or a failed ILP request falls back to a parameterized INSERT, which is safe because the bar tables deduplicate on `(sid, ts)`. After a failed request ILP is skipped for 30 seconds. Set `ilp_addr: off` to always use INSERT. ILP writes are asynchronous like INSERT: dependent reads wait for visibility first.

QuestDB WAL writes become visible asynchronously; a successful write does not guarantee the next query sees it. When maintaining data through SQL, wait for expected data, verify replacement tables before swapping, and retain recovery markers on timeout. A single empty query must not trigger deletion of the old table or recovery state.

## TimescaleDB Configuration

TimescaleDB must be deployed first, and the target database must have the TimescaleDB extension installed. banbot does not download or start PostgreSQL/TimescaleDB. The default PostgreSQL port is `5432`.

```yaml
database:
  db_type: timescale
  url: postgresql://banbot:your-password@127.0.0.1:5432/banbot?sslmode=disable
  max_pool_size: 50
  auto_create: true
```

With `auto_create: true`, commands that connect to the market-data database (such as `kline down`, `backtest`, `trade`, and `web`) initialize or upgrade the banbot schema (tables, hypertables, and migration versions) after a successful connection. This is idempotent and safe to repeat; steps that delete, drop or rename existing data additionally need `database.migrate: true` (see [schema protection](#schema-protection)). It does not create a PostgreSQL service, user, or database. With `false`, make sure the schema was already initialized by another instance with `auto_create` enabled; otherwise you will see errors such as `relation "instrument" does not exist`. In production, use a dedicated database account for banbot and configure TLS, passwords, and network access controls according to your deployment requirements.

Several processes may start against the same database at once (parallel backtests, for example): schema initialization and upgrades run one process at a time, a later process waits for the earlier one, and an up-to-date database sees no DDL at start. TimescaleDB/PostgreSQL uses a database-level advisory lock that covers processes on any host. QuestDB has no server-side lock, so only processes on the same host exclude each other; when several hosts share one QuestDB, let one process finish the first setup or an upgrade before starting the others.

### Deploying TimescaleDB

Whichever installation method you use, make sure that:

1. `shared_preload_libraries` in `postgresql.conf` includes `timescaledb`, and PostgreSQL has been restarted afterwards;
2. a user and a database have been created for banbot;
3. a superuser has run `CREATE EXTENSION IF NOT EXISTS timescaledb;` in the target database. banbot also runs this statement when initializing the schema, but regular accounts usually lack the privilege to create this extension, so creating it in advance avoids initialization failures.

The Docker example below persists data under `/opt/tsdb`; select an image compatible with your chosen PostgreSQL/TimescaleDB version. For a native macOS installation, use the service name and configuration path printed by your installer instead of copying another machine's PostgreSQL version or Homebrew path.

```shell
docker run -d --name timescaledb -p 5432:5432 \
  -e POSTGRES_PASSWORD=your-password \
  -v /opt/tsdb:/var/lib/postgresql/data \
  timescale/timescaledb:latest-pg17
```

Then create the user, database, and extension (for Docker, run these via `docker exec -it timescaledb psql -U postgres`):

```sql
CREATE ROLE banbot LOGIN PASSWORD 'your-password';
CREATE DATABASE banbot OWNER banbot;
\c banbot
CREATE EXTENSION IF NOT EXISTS timescaledb;
```

The `config.yml` generated by `bot init` uses QuestDB by default. To use TimescaleDB, override `database` in `config.local.yml` as shown above.

## Schema protection {#schema-protection}

Starting a command with `auto_create: true` never deletes or renames existing data by itself:

- Create-if-missing work (tables, indexes, hypertables, reference tables) and additive steps (new columns, new tables, carrying rows over) run automatically.
- A pending upgrade step that deletes rows, drops a table or renames data is a **destructive step**. When it would touch rows (or its row count cannot be read in time), the start-up stops with `schema upgrade needs destructive steps and was not run ...` before anything is executed. Steps on tables that are missing or empty, such as every step on a fresh database, do not count.
- Opt in with `database.migrate: true` (default `false`), or run `banbot tool db-migrate --apply` once, after taking a backup.

`banbot tool db-migrate` lists what a start-up would run without executing anything (`--plan` is the default; `--apply` runs the migrations including the destructive ones):

```bash
banbot tool db-migrate --plan --json --datadir /path/to/data
```

The JSON result has `schema_version` (1), `mode`, `applied`, `resulting_version` and `plan`: `backend`, `current_version`, `target_version`, `pending_versions`, `requires_migrate` and `steps`. Each step has `version` (0 for the create-if-missing passes that run at every start), `seq`, `kind` (`create`, `alter`, `rename`, `drop`, `delete`, `truncate`, `insert`, `update`, `other`), `tables`, `destructive`, `description`, `statement`, `affected_rows` (the row count of the touched tables, an upper bound for a conditional delete; `null` when it could not be read) and `requires_migrate`. The plan is built from the very statements the migration runner executes. On QuestDB the counts wait until the table's WAL is applied, so a table that is still catching up is reported as unknown rather than empty. The plan opens the database read-only, never starts a local QuestDB and contains no connection string. After the migration `--apply` also gives the instruments carried over from the old `exsymbol` catalog (identity and listing times only) the base, quote and settlement currencies their symbols name; `instruments_completed` of the result is the count. On QuestDB it returns only once the writes are visible; a timeout reports `instrument_completion_failed` and `--apply` can simply be run again. Stdout carries only the result document; log lines go to stderr.

To go back to an older version see [rolling back an upgrade](./upgrade_0_4.md#rollback).

### Read-only access

Tools and embedding programs that must not change the database open the storage with `storage.OpenStorage(ctx, dbCfg, dataDir, storage.ReadOnly())`. A read-only storage refuses `EnsureSchema`, the migrations, bulk inserts, the compaction worker and every statement that is not a read, with an error that matches `orm.ErrReadOnly`. On TimescaleDB every connection also starts with `default_transaction_read_only=on`, so the server rejects a write that bypasses banbot. QuestDB has no such switch: the guard is the one in banbot, so give the account of an untrusted tool read-only rights on the QuestDB side as well.

## Connection Pools and Multiple Writers

If `max_pool_size` is omitted, the default is `max(40, CPU count × 4)`. Values below 30 produce a warning because bulk downloads can exhaust connections. The command-line `--max-pool-size` temporarily overrides the configured value.

When multiple processes register new symbols in the same QuestDB, configure `database.sid_registry_url` to use a separate PostgreSQL SID registry, for example `postgresql://banbot:your-password@127.0.0.1:5432/sid_registry?sslmode=disable`. All participating processes should share the registry. Create its service, user, and database first; `auto_create` only initializes the registry schema. This registry does not store market data or switch QuestDB to TimescaleDB. Symbol identity is scope and symbol: the scope of a listed instrument is the MIC of its listing exchange, otherwise the venue id, and `custom` for custom symbols.

## Read-only catalog and coverage

Tools that only look at the database (a web site, notebooks) do not need a runtime: `bot tool symbols|markets|calendar|ranges|sid --json` connects directly (the TimescaleDB session is a read-only transaction), and Go programs can use the runtime-free `orm/readmodel` package (`readmodel.Connect` returns a read-only `Reader`). Both backends give the same results.

Compatibility promise (`schema_version` 1):

- Every command's `data` carries `schema_version` and `backend` (`questdb` or `timescale`). Documented fields keep their name, type, and meaning; fields are only ever added, so readers must ignore fields they do not know. Removing a field or changing its meaning raises `schema_version`. Lists are always arrays, never `null`.
- Ordering is part of the contract: instruments by sid, coverage by `(sid, table, timeframe, has_data)`, calendar days by date, SID mappings by `(scope, symbol)`. Paging cursors are opaque strings: pass the previous page's `next`; an empty string marks the last page.
- The stable identity of an instrument is `(scope, symbol)`; `sid` is the number one database allocated for it. Search fields: `--scope`, `--market` (a configured `markets.<label>`, using the same venue, alias, and asset/kind/quote/settle filter as the runtime), `--asset`, `--kind`, and `--q` (symbol, base, product, source alias, or display name).
- Output never contains database URLs, credentials, or local paths.

`bot tool markets --tables --json` returns the stable table and column list (logical name, the TimescaleDB and QuestDB physical table names, columns, types, key columns, and reading notes) for `instrument`, `symbol_alias`, `instrument_name`, `sranges`, `calendar_day`, `calendar_coverage`, `membership`, `membership_sync`, `fx_rate`, `fin_income`, `fin_balance`, `fin_cashflow`, and `fin_valuation`. The list is a minimum guarantee: physical tables may have more columns, and listed columns are not renamed or retyped within one `schema_version`. QuestDB versioned tables keep every version of a key, so read the newest version per key and skip rows with `is_deleted = true`; TimescaleDB holds one row per key. Tools that write their own SQL should read through this list, or use the commands above.

### Bar reads and table structure

`bot tool bars --sid N --timeframe 1h --json` reads closed bars (paged, ascending or descending, `--adjust none|pre|post`); `--unfinished` reads the cached bar still forming, `--coverage` the spans of a window that are covered, checked empty or never fetched, and `--factors` the adjustment factor points. Go programs use `ReadBars`, `UnfinishedBar`, `BarCoverage` and `AdjustFactors` of `readmodel.Reader`. The `values` of a row is a map by column name; custom columns keep their type and NULL is `null`. Adjustment (instruments with factors, such as stocks) runs the same code as the engine; the default `none` returns the stored raw prices, and continuous-contract series cannot be adjusted. A gap that is read is only information: backfilling is a write, so use `bot kline down` (download) and `bot kline repair-ranges` (rebuild coverage metadata); the read interface never writes.

The physical structure of the market tables (`bar_<family>_<timeframe>`, `kline_un`/`kline_un_q`, `adj_factors`, ...) is internal and may change; it is not part of the compatibility promise. Read through `tool bars` and `readmodel`; only the tables of the `tool markets --tables` list are stable. The migration version of the database and the one this build expects are `plan.current_version`/`target_version`/`pending_versions` of `bot tool db-migrate --plan --json`; `migrations.*.latest` of `bot version --json` is the latest version embedded in this build, and Go readers use `Reader.SchemaStatus`.

### Instrument scope and the original venue name

The `scope` of an instrument is its listing scope: the MIC of the listing exchange for listed instruments (`exg_real` in an old database), the venue ID otherwise. Migrating from 0.3.x sets `scope = exg_real` when it is not empty and the old `exchange` otherwise. This is intended: an instrument is one identity whichever venue it is reached through. The old `exchange` (the original venue name) is kept as an alias row (`symbol_alias`, `source` is the venue ID and `raw_id` the original symbol), so the instrument is still found through its venue alias. When reading, `venues[]` of `tool symbols` (`readmodel.Instrument.Venues`) lists the alias sources of the instrument in alphabetical order; readers that need the original exchange name use it instead of reading `symbol_alias`.

### Instrument display names

The `instrument_name` table stores display names keyed by `(sid, lang, source)`: `lang` is a language tag (`zh`, `en`, `zh-HK`, `ko`) and `source` is the venue id that reported the name, or `user` for a name a user supplied. Names come from each venue's own API (for example tushare's Chinese short name and English name, Longbridge's Chinese, English and Traditional Chinese names, an English description from brokers such as Saxo or Alpaca). A language the venue does not report is simply absent: nothing is translated and no language falls back to another; crypto markets usually have no display name (use `base`). The instrument sync at start-up writes the names that changed and repeating it writes nothing. The table is created by the schema step under `auto_create`; a database that does not have it yet reads as having no names.

Every instrument read carries `names`: one `{lang, name, source}` per language, ordered by `lang`, `[]` when there is none. When several sources report the same language the reader takes `user`, then the venue the instrument belongs to, then the source id in alphabetical order. `tool symbols --q` matches names of any language and source. `names` is an added field, so `schema_version` stays 1.

**Importing user names.** `banbot tool instrument-names import --file FILE [--format auto|csv|json] [--dry-run] [--json]` writes your own display names as `source=user` (preferred over venue names when read). Input: a CSV with header `scope,symbol,lang,name` (or `sid,lang,name`), or JSON `[{scope,symbol|sid,lang,name}]` (`{items:[...]}` and the `--json` envelope are accepted too); a `symbol` without `scope` must be unique in the database. The command is all-or-nothing: any problem record (`unknown_instrument`, `ambiguous_symbol`, `invalid_record`, `conflicting_records`) writes nothing and exits 1, with `problems[]` giving the record number and reason (never the name). It is idempotent: rows that already hold the name are not rewritten, so a repeated import has `written` 0; `--dry-run` only reads and reports how many rows would be written. The write uses the same versioned write path as the start-up sync, and on both backends returns only after the rows are readable; the result is `{schema_version, backend, source, dry_run, applied, records, written, unchanged, problems[]}`. Before writing it ensures the `instrument_name` table exists according to `database.auto_create` and the migration switch (`migration_required` means run `tool db-migrate --apply` first; `migration_failed` means creating the table failed). On TimescaleDB the write is one transaction: a failure leaves no row behind. QuestDB has no multi-statement transaction and writes large batches in statements of 1000 rows, so a failure part-way (`write_failed`) can leave some rows written; rerunning is the recovery: rows already written are skipped by the idempotency rule and only the missing ones are added. The same holds when the rows cannot be read back in time after the write (also `write_failed`, the message says they were written but not read back); the command never rolls back or deletes written data.

## Stable instrument identity across databases

The same `(scope, symbol)` can have different `sid` values in different databases (each allocates its own, unless they share a SID registry). An external system that stores sids should store `(scope, symbol)` too and verify before switching, restoring, or merging databases:

```bash
bot tool sid export --out sids.json                     # export the live instruments of this database
bot tool sid verify --mapping sids.json --json          # verify in another database; exit status 1 on differences
bot tool sid export --from registry --out registry.json # export the SID registry (database.sid_registry_url)
```

`verify` returns `ok`, `matched`, `conflicts` (the identity has a different sid in the two databases, so their data must not be mixed), `missing` (the target lacks the identity), `taken` (the sid of a missing identity already belongs to another identity in the target), and `extra` (identities the target holds in the mapping's scopes that the mapping does not list).

Using `database.sid_registry_url`: QuestDB has neither a sequence nor a unique constraint, so processes or hosts that register new instruments in the same QuestDB must share one separate PostgreSQL registry, which keeps `(scope, symbol)` to `sid` unique everywhere (table `instrument_sid_registry`). Give every writer the same `sid_registry_url`; the registry schema is only created or repaired when `database.auto_create` is on. Several QuestDB instances that need consistent sids can share one registry. TimescaleDB takes sids from its own sequence and needs no registry.

## Automatic Detection

When `db_type` is not set, banbot detects the backend from the connection port: `8812` is treated as QuestDB, and `5432` as PostgreSQL/TimescaleDB; on other ports QuestDB is assumed and probed after connecting. Set `db_type` when the port is neither of these two: the `tool validate-config --for live` result (and `--for backtest`) **always** carries `storage` (`backend`, `source` = `db_type`/`port`/`assumed_probe`/`local_default`, `local`, `questdb_installed`, `questdb_listening`, `needs_install`) and warns `db_type_ambiguous` when `db_type` is unset and the port is not a default one; a local QuestDB that is neither running nor installed gets a `storage_backend_missing` warning (no database login, no download: only files and a local port are checked), so the deployer sees it before the start. A config without `database.url` (site-generated configs keep the connection string in the worker's local layer) has `source` `local_default` and reports the local default backend of the machine that runs the validation (QuestDB on 127.0.0.1:8812; TimescaleDB with `db_type: timescale`); a missing QuestDB is the warning `storage_local_default_missing`; both are warnings only, because the machine that starts the bot may not be the one that validates.

## Time-Series Semantics

Regardless of the backend, banbot uses a unified time-series interface to manage K-lines and custom data, including table creation, writes, reads, coverage, and gap backfilling. K-line coverage is maintained by the internal `sranges` mechanism; do not treat legacy `KInfo` or `KHole` tables as an external integration contract.

Time-series schemas store fixed float/int/string/bool/json columns (json is stored as a string in QuestDB and as `JSONB` in TimescaleDB); default K-lines and extensions use the same DataSeries.Values runtime map. Database integers are 64-bit. Database JSON encoding is not the same contract as arbitrary Go values; fixed-column round trips cannot restore absent-key versus explicit-NULL distinctions.

Use data commands or `SeriesStore` for deletion, backfill, and coverage updates instead of editing coverage metadata directly. Order state and UI tasks use separate SQLite files and are independent of the market-data backend selected here.

Custom extension columns of a source timeframe are aggregated into larger timeframes on both backends, by the rule registered for the instrument or field (last value by default).

Aggregated bars of larger timeframes (such as 5m built from 1m) are built from source data confirmed as fetched: a minute without trades does not stop a bar from being built, on both backends, and open/high/low/close are taken from the source bars that traded (as exchanges do; a period with no trade at all takes the first open, highest high, lowest low and last close of its source bars); parts that were never fetched (for example when a download starts midway) are not used to build or overwrite larger bars. A silence of more than 1 hour of trading time (breaks, nights and closed days do not count) is treated as unknown and requested again by the next download, even when the venue really has no data. A failed API request for an archive gap only warns and keeps the archived bars. A download records as covered only the bars it received; if the coverage records disagree with the stored data (for example after deleting rows by hand), `bot kline repair-ranges` rebuilds them from the rows so the next download fills the holes.

See [Custom Time-Series Data](./custom_data.md) for integration, storage, and consumption.
