---
title: "Using the bot CLI"
---

Run `go build -o bot` in your strategy project root (`go build -o bot.exe` on Windows) to compile registered strategies and BanBot into one executable. Here `bot` denotes that binary; use `./bot` when running from the current directory.

```bash
bot --help
bot backtest --help
bot tool --help
bot --version
```

Commands use hyphens, such as `bt-opt` and `collect-opt`. Some underscore names remain compatibility aliases; use canonical names and double-dash `--flag` options in new scripts. Each subcommand declares its own flags; flags from one command are not automatically supported by another.

## Script queries

The following commands accept `--json`. Stdout contains one JSON object and stderr carries diagnostics. Success returns `{"version":1,"data":...}`. Errors return `{"version":1,"error":{"code":"…","message":"…"}}`. Exit status `0` means success, `1` means backtest results differ and still returns `data`, and `2` means an argument, query, or output error.

| Command | Reads |
| --- | --- |
| `bot version --json`, `bot tool doctor --json` | Versions and schema levels compiled into the binary, platform, and local directory status |
| `bot tool validate-config --no-default --config config.yml --json [--for backtest\|live\|config] [--skip-strategy-names]` | Static configuration checks (backtest submission, `trade` start or configuration rules only) as a list of problems with stable codes and field paths |
| `bot tool check-account --no-default --config config.yml --json [--account NAME] [--env prod\|test] [--type TYPE\|all] [--ledger-exists true\|false]` | Read-only account check (credentials, permissions, position/margin mode, balances), reported per market type (default: the types the configuration declares); places no order and takes no account lease; exit 0 all passed, 2 a failure |
| `bot tool position-mode --no-default --config config.yml --json --account NAME --set oneway\|hedge [--env prod\|test]` | Explicitly switch the position mode of the exchange account (use it with the bot stopped, it fails with `account_in_use` while the bot runs; the venue refuses while the account has positions or open orders); the account is judged against its `position_mode` setting afterwards |
| `bot validate --spec formula.yml --json`, `bot explain --spec formula.yml --json` | Standalone expression compilation |
| `bot tool db-migrate --plan --json` (`--apply` executes) | The schema steps a start would run and their row counts; writes nothing, see [Database](./database.md#schema-protection) |
| `bot tool fin-rows` / `constituents` / `yield-curve --json` | Read-only reads of fundamentals rows (`--as-of-ms` prevents look-ahead), index constituents (by group and time) and yield curves; see the [CLI JSON contract](./cli_json.md#market-and-reference-data-reads) |
| `bot tool bars --sid 42 --timeframe 1d --json` | Read-only read of stored K-lines (`--start-ms/--end-ms`, `--adjust`, `--fields`, `--cursor`); `--unfinished` reads the unfinished bar, `--coverage` the coverage and gaps, `--factors` the adjustment factors |
| `bot tool fx-rates --base USD --quote CNY --json` | Stored daily FX rates; `--engine` shows the rate the engine converts with at given times and where it came from, see [Multi-market configuration](./multi_market.md) for the convention |
| `bot tool market-block --item item.json --json`, `bot tool suggest-values --sid 42 --market cn_future --json` | Generates the minimal valid `markets.<label>` block of a market catalogue item (offline); suggested one-lot notional, minimum order value, stake, margin and wallet of a stored instrument, labelled as suggestions with a typed reason instead of a number when inputs are missing; see [Multi-market configuration](./multi_market.md) |
| `bot factor-values --spec f.yml --sid 12 --from T --to T --json`, `bot screen --policy P --asof T --json` | Bounded read-only preview of factor values through the run's own session; preview of the stock-selection funnel as of a time, see [CLI JSON contract](./cli_json.md#factor-session-queries) |
| `bot tool capabilities --json`, `bot tool venues --json` | Capabilities declared by each rule profile (`--coverage` also reads the stored coverage of fundamentals, constituents and FX rates) and the venues of the exchange registry; offline without `--coverage` |
| `bot tool expr-catalog --json`, `bot tool sdk-imports --json` | Catalog of expression functions, K-line fields and fundamentals fields; the stable import set of strategy projects. Both offline |
| `bot tool instrument-names import --file names.csv --json` | Imports user-supplied instrument display names (`--dry-run` checks without writing); idempotent, nothing is written when any row has a problem (one transaction on TimescaleDB; on QuestDB a failure part-way is completed by rerunning, see [Database](./database.md)) |
| `bot tool factor-analysis RUN_DIR --json` | Single-factor analysis (IC with HAC significance, layered net-value backtest, decay, groups, factor returns) of a factor backtest run directory; no database, see [CLI JSON contract](./cli_json.md#bot-tool-factor-analysis-json) |
| `bot tool factor-snapshot RUN_DIR --at TIME --json` | Per-instrument detail of one factor decision (factor value, quantile, target weight and change) with its evaluation summary, see the [CLI JSON contract](./cli_json.md#bot-tool-factor-snapshot-json) |
| `bot tool list-strats --json`, `bot series list --json` | Registered strategies and series sources |
| `bot tool symbols --market cn_stock --kind spot --q 600 --limit 50 --json` | Instrument search: `--scope` (`--exchange`; matches the instrument scope: the listing-exchange MIC such as `XSHG` for listed stocks and futures, the venue ID for crypto and OTC, not the data venue), `--venue` (the venue that carries the instrument: its scope or one of its alias sources, e.g. `--venue tushare` for A-shares), `--market`, `--asset`, `--kind`, `--q` keyword (also matches display names), `--cursor` paging (use `next` of the previous page); `--sid 42` shows one instrument |
| `bot tool market-snapshot --venue tushare --type spot --json` | Writes the `venues.<venue>.market_snapshot` file from the instrument master and prints its `sha256` (default `@market_snapshot/<venue>_<type>.json`, `--out` changes the path); instruments with missing facts are listed in `pending` |
| `bot tool markets --tables --json` | Configured markets with their instrument counts, instrument counts per scope in the database, and with `--tables` the stable table and column list |
| `bot tool calendar --sid 42 --from 20260101 --to 20260131 --json` | Coverage and sessions of a stored trading calendar (every calendar when neither `--id` nor `--sid` is given) |
| `bot tool ranges --sid 42 --timeframe 1d --json` | Stored data coverage summary; `--segments` lists the individual spans |
| `bot tool sid export --out sids.json`, `bot tool sid verify --mapping sids.json --json` | Export `(scope, symbol) → sid` and verify it against another database; exit status `1` on differences |
| `bot kline ranges --sid 42 --json` | Stored coverage and gaps, paginated with `--offset` and `--limit` |
| `bot tool task-status 123 --json` | Persisted development task status |
| `bot tool backtest-summary path/to/report --json` | Existing backtest report summary |
| `bot tool compare-backtests path/to/left path/to/right --json` | Determinism comparison and first difference |

Field-by-field schemas, the progress lines and the fatal-error line with its exit-code table are in [CLI JSON contracts](./cli_json.md). The root flag `--error-format json` applies to every command: a failure prints one JSON line with a stable `code` on stderr and exits with a status classified by error kind, see [Fatal error line](./cli_json.md#fatal-error-line).

Use `--datadir` for instrument, calendar, coverage, and task queries. Instrument, calendar, and coverage queries also accept `--no-default --config FILE`. The catalog queries are read-only: they connect directly, never start QuestDB, migrate, or initialize an exchange, and their `data` carries `schema_version` and `backend`. The compatibility promise (fields, meaning, ordering) is in [Database](./database.md#read-only-catalog-and-coverage). Without `--json`, `series list`, `compare-backtests`, `validate`, and `explain` retain their legacy JSON formats.

## Configuration and common flags

Configuration commands normally load data-directory `config.yml`, then `config.local.yml`, repeated `--config` files, inline `--config-data`, and explicit CLI overrides. `--datadir` takes precedence over `BanDataDir`. Missing default files are skipped; `--no-default` disables them. Explicit-file loading can work without a data directory, but storage and output may still require one. See [configuration](./configuration.md).

```bash
bot backtest --datadir /path/to/data --config experiment.yml
bot backtest --datadir /path/to/data --no-default --config experiment.yml
```

Common flags include `--logfile`, `--level`, and `--max-pool-size`; diagnostic flags include `--cpu-profile`, `--mem-profile`, and `--net-off`. Supporting commands also expose `--dlock`. `--net-off` neither validates data coverage nor supplies missing history. It guarantees that nothing is downloaded or installed (QuestDB, Web UI assets): a missing storage backend fails with `storage_backend_missing` and no request is made. No command installs software implicitly, with or without `--net-off`; installation happens only through the explicit commands `bot tool install-questdb` and `bot tool install-ui` (both accept `--net-off` and then refuse before any request). `trade` serves the API only when the Web UI assets are missing and never downloads them; `bot web` fetches them itself when the network is on. If it cannot get them (`--net-off` or a failed download), `bot web` still serves the API and MCP, and its pages tell you to run `bot tool install-ui`; restart afterwards.

## Development WebUI and Hub

```bash
bot web --datadir /path/to/data
bot hub --datadir /path/to/data
```

Running `bot` without a subcommand also opens the development WebUI, at `http://127.0.0.1:8000` by default. Development Web has its own `--host`, `--port`, `--password`, and `--tz` flags (plus `--datadir`, `--config`, `--config-data`, `--level` and `--logfile`; inside a container the default `--host` is `0.0.0.0`, which requires `--password`); it is separate from the trading Dashboard configured through `api_server`.

Developer MCP flags:

| Flag | Default | Effect |
| --- | --- | --- |
| `--mcp` | on | Serve the developer MCP (Streamable HTTP) at `127.0.0.1:<mcp-port>/api/mcp`; `--mcp=false` disables it |
| `--mcp-port` | `8001` | MCP port. If only the default port is busy Web warns and still starts; a conflict with an explicit `--mcp` or `--mcp-port` fails startup |
| `--mcp-write` | on | Let loopback MCP clients edit strategy source and trigger builds; `--mcp-write=false` keeps read/run only. Forwarded or non-loopback HTTP requests are always read-only and need Basic Auth |
| `--factor-research` | off | Enable archive research jobs in the developer Web UI; requires `--password` |
| `--env-expand` | off | Let `${VAR}` in configuration submitted through Web requests (inline editor files, drafts, optimization requests) read the server process environment; when off such a reference is `env_expand_disabled`. The server's own `--config` and data-directory files always expand |

The stdio command `bot mcp` still defaults `--mcp-write` to off. See the [MCP guide](../advanced/mcp.md) for client setup.

The development menu groups Start, Strategy and research, Data, Run and deploy, Task center, and Settings and help. From a completed backtest in Task center, select **Paper deployment preview** to load that backtest in the deployment wizard.

After the development server restarts, downloads, imports, backtests, and optimizations whose executor exited appear as **Interrupted** in Task center. Rerun a backtest from its saved configuration, or open the data tools or optimization form to submit again. With MCP, use a new idempotency key to submit a replacement task.

Press `Cmd/Ctrl+K` or select the search icon to open the command palette. Search for pages, strategy files, tasks by type or ID, instruments, and help. **New backtest** and **Paper deployment** open their forms. **Build** and **Open logs** invoke the corresponding development controls. Dashboard search uses the selected account and includes its strategy jobs, instruments, and available pages such as Approvals, Inspection, and Agent settings.

`hub` (compatibility alias `spider`) provides public market data and local account execution. `spider_addr` controls public market-data listening, default `127.0.0.1:6789`. The private execution socket defaults to `<datadir>/execution/hub.sock`, overridable with `--execution-socket`. Hub accepts `prod` / `test` / `dry_run`; backtests run in process. A public listening address does not grant private account authorization.

## Trading, backtesting, and research

```bash
bot trade --datadir /path/to/data
bot backtest --datadir /path/to/data --out /path/to/report
bot backtest --datadir /path/to/data --separate
bot research --datadir /path/to/data --config factor.yml
bot research --datadir /path/to/data --config factor.yml --out /path/to/run
```

`backtest` / `trade` dispatch time-series, factor, or mixed policies using `run_policy[].engine`. Omitting `engine` retains legacy time-series semantics; declare it explicitly in new configurations.

Default live entries all trade through a Hub. A standalone time-series `trade` without `execution.hub_socket` hosts the Hub in its own process, so nothing else has to be started; factor and mixed runs, and any run with `hub_socket`, need `bot hub` running first. Use `env: dry_run` for paper live simulation, `env: test` for a venue testnet or `env: prod` for production. Each account has one settlement currency; spot, stock, linear and inverse contracts are registered per instrument, while options and physically delivered contracts are not supported. A time-series run need not write an execution declaration (it is derived from the ordinary configuration). `--spider` cannot replace the private execution Hub; a missing Hub fails without falling back to a local sender. See [shared accounts and Hub](./execution.md) for configuration, limitations, and recovery. The trading Dashboard separately needs `api_server` users and account roles; see [live trading](./live_trading.md).

For factor backtests, `--mode weights|events` overrides root `execution.mode`, defaulting to `events` when both are absent. Mixed backtests require `events`. Factor/mixed `trade --dry-run` replays historical events; it is not the time-series live-simulation switch. Real factor/mixed trading can select `--live-provider`; missing verified session capabilities fail preflight without falling back to paper execution.

`--separate` supports pure time-series backtests only; split factor tasks into separate configurations. See [backtesting](./backtest.md), [optimization](./hyperopt.md), and [rolling backtests](./roll_btopt.md). `optimize` / `bt-opt` are time-series tools, not factor/mixed hyperparameter search.

## Data and maintenance tools

Check `bot <group> <command> --help` for input formats. Unless a positional argument is explicitly declared, files use `--in` and output uses `--out`.

| Command | Purpose |
| --- | --- |
| `init` | Create `config.yml` and `config.local.yml` in the data directory (needs `--datadir` or `BanDataDir`; if either file already exists, neither is written) |
| `data export` / `data import` | Export/import database data as protobuf files |
| `data archive` | Versioned archives; see the [factor guide](./factor.md) |
| `kline down` / `load` / `agg` | Download, import, or aggregate bars |
| `kline export` / `purge` | Export CSV / delete matching bars |
| `kline repair-ranges` / `verify` / `correct` | Rebuild range metadata, verify coverage, synchronize timeframes |
| `kline adj-calc` / `adj-export` | Calculate/export adjustment factors |
| `series down` / `list` | Download registered custom series / inspect ranges |
| `tick convert` / `to-kline` | Convert ticks / aggregate bars |
| `tool list-strats [--prefix P]` | List strategies compiled into the binary, optionally filtered by name prefix |
| `tool collect-opt` / `test-pickers` | Collect optimization results / compare pickers over rolling windows |
| `tool sim-bt` / `bt-result` | Simulate from a report / rebuild a report from orders |
| `tool cmp-orders` | Fetch an account's venue orders and compare them with backtest orders; requires `--bot-name`, `--account` and `--bt-path`; also `--amt-rate` (default 0.1) and `--skip-unhit` (default on) |
| `tool data-audit refresh-review` / `funding` | Read-only data audits: compare typed archives and stage a proposed refresh (`--baseline --candidate --stage`) / compare account funding snapshots with committed events (`--venue --ledger`); neither writes to the database |
| `tool calc-perfs` / `corr` / `merge-assets` | Performance metrics, correlation matrices, combined asset curves |
| `tool data-server` | Serve gRPC data |
| `tool bt-factor` | Rolling symbol selection over existing `orders.gob`, separate from native factor runner |
| `live down-order` / `close-order` | Download account orders / close by account, symbol, or strategy |

```bash
bot live down-order --datadir /path/to/data --account user1 --timestart 20250401 --timeend 20250405 --pairs BTC/USDT:USDT
bot tool bt-result --datadir /path/to/data --config report-config.yml --in /path/to/orders.gob --out /path/to/rebuilt
```

`kline load/agg/export/purge/adj-calc/adj-export` and `tool corr` need `--market <label>` to pick one market when the configuration has several (not needed with one market). `live down-order` also accepts `--exchange`, `--market` (`spot`, `linear`, `inverse`, `option`) and `--force`. Empty `--account`, `--pair`, or `--strat` on `live close-order` leaves that dimension unrestricted; `--exg` closes venue positions directly. Select the scope explicitly before execution. Custom factors for `tool bt-factor` register in `opt.RegisterFactor`, not the nonexistent `strat.FactorMap`.

Standalone expressions use root `bot validate --spec formula.yml` / `bot explain --spec formula.yml`. See the [factor guide](./factor.md) for configuration and data requirements.

On failure `--json` returns `error.code` `invalid_expression` with `error.details = {schema_version:1, diagnostics:[{severity, code, path, line, column, message}]}`: `path` is the definition (`outputs.alpha`, `lets.z`, `bindings.kline`), `line`/`column` are 1-based inside that definition's text (0 for declaration-level problems), and `code` is one of `syntax`, `arity`, `unknown_function`, `unknown_binding`, `unknown_factor`, `unknown_param`, `invalid`. The compiler stops at the first error, so there is at most one. On success `data.diagnostics` is an array of warnings: `unknown_field` means the field is not in the source's built-in column list (ignore it for a custom column). The in-process equivalent is `factor/expr.Diagnose(spec)`. No PIT analysis is done.

### Data diagnostics in the developer Web UI

Open **Data → Series data** to inspect a source's schema. Add a symbol ID and time range to see raw values, coverage and gaps. For supported sources in the active market, the download button queues a task and opens its status link. Use `series down` or the [K-line tools](../advanced/kline_tools.md) for expert maintenance.

Open **Data → Derived series** to preview the legs, alignment and warm-up of an expression or JSON declaration. For declarations made by Go strategy callbacks, use the compiled strategy's `internal inspect-data-plan --help`.

Save the JSON printed by `tool data-audit refresh-review` or `tool data-audit funding` as `<data directory>/audit-reports/<ID>.json` to view it under **Data → Audit reports**. Use letters, digits, underscores or hyphens in the report ID, beginning with a letter or digit. The report list supports a time range or the staged archive's filename. Reports are shared with authorized users of that developer Web instance.

## Additional commands and flags

The table lists commands and flags not covered above; `bot <command> --help` is authoritative.

| Command | Flags and notes |
| --- | --- |
| `backtest` | `--order-lifecycle`: write `order-lifecycle.jsonl` next to a time-series backtest report |
| `trade` / `hub` | `--no-lifecycle`: do not record robot lifecycle journals |
| `kline down` | `--medium db\|file`: data medium |
| `instrument import-rules` | `--format yaml\|csv` (default: by file extension); `--from-venue <venue>`: ask that venue's adapter for its market history |
| `series ref-sync` | `--group-kinds`: sync every group of these kinds a venue lists (e.g. `sector`); `--group-param key=value`: passed to the venue's group listing; `--swap`: store today's overnight financing rates of venues that publish them |
| `tool ranges` | `--source`: series source (`kline` selects every bar table); `--has-data true\|false`: spans with data / checked-empty spans |
| `tool bt-factor` | `--down`: download missing klines; `--interval` (default `4M`): refresh interval; `--min-back` (`1y`) / `--max-back` (`2y`): lookback period |
| `tool calc-perfs` / `tool corr` | `--in-type` input data type; `corr` also has `--out-type` output type and `--run-every` run interval |
| `tool merge-assets FILE FILE...` | `--lines`: line names to extract (default `Real,Available`); `--out` (default `merged_assets.html`) |
| `tool data-audit refresh-review` | `--min-fraction`: minimum flat fraction of observed symbols (0,1]; `--min-symbols`: minimum simultaneous flat symbols (at least 2) |
| `internal inspect-data-plan` | `--request` request JSON, `--output` output JSON (run it in the compiled strategy program) |
| `mcp token create` / `list` / `revoke <id>` | Manage local research API tokens, for a person at the keyboard only; `create` prints the token once, `--ttl` (default 7 days for read, 24 hours for operate) |
| `mcp doctor` | Check the strategy binary, research paths, MCP handshake and permissions; `--timeout` (default `20s`), `--token-file` |
| `mcp install` | Preview, install or remove the managed MCP entry; a remote HTTP entry takes its token from `--token-file` |
| `mcp connect <code\|URL>` | Pair this machine's Agent client with a one-time code; `--no-doctor` skips the connection check, `--skills` also installs the Banbot skills |
| `mcp gateway pair` | Create a one-time pairing code for a fleet client; `--lang zh\|en`, `--ttl-hours` (0 selects the default) |
| `mcp gateway node-token issue` / `revoke` | Issue a node token bound to a node ID and accounts (secret shown once; `--dashboard-url` sets the dashboard origin used in approval links) / revoke every token of a node, a connected node is disconnected within seconds |
| `research status` / `protocol` / `advance` / `revalidate` | Read stage state and history / read protocol, deviations and revision history / run one matrix trial to completion with the workspace binary / save a frozen plan or run one frozen trial (`RUN_DIR [PLAN.json]`) |
| `research set-protocol RUN_DIR PRESET_OR_FILE` | Replace the protocol; `--reason` records the revision reason |
| `research stage RUN_DIR STAGE ACTION` | Record a stage transition or save its narrative; `--note` gives the reason for failed, blocked or reopen |
| `research audit RUN_DIR PRIMARY` | Write audit, report evidence, rating and metrics; `--fidelity faithful\|adapted` (default `faithful`), `--offline` (verify local evidence without querying K-lines) |
| `research register-metrics` / `prune` | Verify and register trial metrics and rating / preview or apply verified cleanup (`RUN_DIR`) |
