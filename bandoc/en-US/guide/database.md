# Database

banbot stores market data, time-series data, and related metadata in QuestDB or TimescaleDB. Both use the PostgreSQL protocol; strategies, backtests, K-line tools, and custom time-series data work the same way with either backend. Select the backend in the configuration. Table changes when upgrading from 0.3.x are in [Upgrading to 0.4.x · database](./upgrade_0_4.md#database).

## Choosing a Backend

| Backend | Suitable for | Deployment |
| --- | --- | --- |
| QuestDB | Quick local setup focused on market-data writes and reads | When the default local port is unavailable, banbot can automatically download and start QuestDB |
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

When a connection fails and the backend is identified as QuestDB, banbot attempts to install and start QuestDB on the machine running the bot; it does not deploy a remote server. Automatic installation supports macOS, Linux, and Windows and requires network access on first use. Preinstall the database for offline use. The automatically started database uses `<BanDataDir>/qdbdata`. For remote failures, check the target service, address, port, and credentials first; local startup cannot recover a remote service.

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

The JSON result has `schema_version` (1), `mode`, `applied`, `resulting_version` and `plan`: `backend`, `current_version`, `target_version`, `pending_versions`, `requires_migrate` and `steps`. Each step has `version` (0 for the create-if-missing passes that run at every start), `seq`, `kind` (`create`, `alter`, `rename`, `drop`, `delete`, `truncate`, `insert`, `update`, `other`), `tables`, `destructive`, `description`, `statement`, `affected_rows` (the row count of the touched tables, an upper bound for a conditional delete; `null` when it could not be read) and `requires_migrate`. The plan is built from the very statements the migration runner executes. On QuestDB the counts wait until the table's WAL is applied, so a table that is still catching up is reported as unknown rather than empty. The plan opens the database read-only, never starts a local QuestDB and contains no connection string.

To go back to an older version see [rolling back an upgrade](./upgrade_0_4.md#rollback).

### Read-only access

Tools and embedding programs that must not change the database open the storage with `storage.OpenStorage(ctx, dbCfg, dataDir, storage.ReadOnly())`. A read-only storage refuses `EnsureSchema`, the migrations, bulk inserts, the compaction worker and every statement that is not a read, with an error that matches `orm.ErrReadOnly`. On TimescaleDB every connection also starts with `default_transaction_read_only=on`, so the server rejects a write that bypasses banbot. QuestDB has no such switch: the guard is the one in banbot, so give the account of an untrusted tool read-only rights on the QuestDB side as well.

## Connection Pools and Multiple Writers

If `max_pool_size` is omitted, the default is `max(40, CPU count × 4)`. Values below 30 produce a warning because bulk downloads can exhaust connections. The command-line `--max-pool-size` temporarily overrides the configured value.

When multiple processes register new symbols in the same QuestDB, configure `database.sid_registry_url` to use a separate PostgreSQL SID registry, for example `postgresql://banbot:your-password@127.0.0.1:5432/sid_registry?sslmode=disable`. All participating processes should share the registry. Create its service, user, and database first; `auto_create` only initializes the registry schema. This registry does not store market data or switch QuestDB to TimescaleDB. Symbol identity is scope and symbol: the scope of a listed instrument is the MIC of its listing exchange, otherwise the venue id, and `custom` for custom symbols.

## Automatic Detection

When `db_type` is not set, banbot detects the backend from the connection port: `8812` is treated as QuestDB, and `5432` as PostgreSQL/TimescaleDB; other ports are probed further. New configurations should always set `db_type` for readable and stable behavior.

## Time-Series Semantics

Regardless of the backend, banbot uses a unified time-series interface to manage K-lines and custom data, including table creation, writes, reads, coverage, and gap backfilling. K-line coverage is maintained by the internal `sranges` mechanism; do not treat legacy `KInfo` or `KHole` tables as an external integration contract.

Time-series schemas store fixed float/int/string/bool/json columns (json is stored as a string in QuestDB and as `JSONB` in TimescaleDB); default K-lines and extensions use the same DataSeries.Values runtime map. Database integers are 64-bit. Database JSON encoding is not the same contract as arbitrary Go values; fixed-column round trips cannot restore absent-key versus explicit-NULL distinctions.

Use data commands or `SeriesStore` for deletion, backfill, and coverage updates instead of editing coverage metadata directly. Order state and UI tasks use separate SQLite files and are independent of the market-data backend selected here.

See [Custom Time-Series Data](./custom_data.md) for integration, storage, and consumption.
