---
title: "Configuration"
---

banbot has a wide range of configuration options. By default, these are configured through the `yaml` configuration file.

The maintained field reference, including optional factor, account and historical replay examples, is [doc/config.yml](https://github.com/banbox/banbot/blob/main/doc/config.yml). See the [upgrade guide](./upgrade_0_4.md) for exact key changes. Optional example blocks must be selected for the intended mode and filled with actual resources.

## Data Directory

Ordinary entry points require a data directory by default: pass `--datadir /path/to/data` or set `BanDataDir`; the explicit argument takes precedence. Existing `config.yml` and `config.local.yml` files in that directory are loaded by default.

Use `--no-default --config /absolute/config.yml` to skip default files. Loading explicit configuration alone then does not require a data directory. Configuration paths prefixed with `@` or `$` still require one, and output, storage and execution commands may impose their own directory requirements. Successful loading does not establish resource readiness.

The directory can hold several YAML files; backtests normally write reports under its `backtest` subdirectory.

## Yaml Configuration File
banbot can receive several configuration file paths from command line parameters. If the following configuration files have the same configuration as the previous ones, the previous ones will be overwritten.

You can divide the configuration files into multiple parts and pass them in one by one for easy maintenance.

#### Default Configuration File
banbot will try to read two configuration files from the data directory by default: `config.yml` and `config.local.yml`.

You can create these two configuration files directly. You don't need to pass them in when starting banbot, and they will be read automatically.

`config.yml` is recommended to store relatively complete default configurations that do not need to be modified frequently.
It is recommended to store local related configurations in `config.local.yml`, such as exchange api/secret, api_server and other configurations.


## Layers and overrides

Loading order is: data-directory `config.yml` → `config.local.yml` → repeated `--config` files in argument order → inline `--config-data` YAML → supported, explicitly supplied CLI overrides. `--no-default` skips only the first two files. Unspecified flag defaults must not be relied on to override YAML.

```bash
bot backtest --datadir /path/to/data --config base.yml --config experiment.yml --pairs BTC/USDT
bot backtest --datadir /path/to/data --no-default --config experiment.yml
```

Mappings normally merge by field; later lists replace earlier lists. `run_policy`, `wallet_amounts`, `fatal_stop`, and `historical_coverage` are replaced as whole blocks. Supply the complete policy list when overriding `run_policy`. A later `timerange` replaces earlier `time_start/time_end`, and vice versa.

Configuration accepts single-document YAML with a mapping root and no duplicate keys; JSON configuration is unsupported. `${VAR}` in string values expands after YAML decoding and an unset variable is an error (see [Credentials and environment variables](#credentials-and-environment-variables)). Normal loading does not migrate, back up, or rewrite files.

Keys are validated against the configuration declaration: an unknown key at any structured level is a load error that names the closest known key (`database.urll is not a configuration key (did you mean "url"?)`), enum and range violations are errors, and root keys starting with `x-` are ignored so they can hold YAML anchors (`x-common: &common {...}`). Strategy parameters, `venues`, `options` and similar open maps accept any key. Defaults apply when the run is prepared for a Runtime; each value keeps its origin (file, inline, `cli`, `default`, or `${VAR}` expansion) for the Web preflight. See the generated key reference at the end of this page and `doc/config.schema.json`.

An `@` / `$` prefix on configuration-file paths denotes the data directory; quote `$` in the shell. Relative paths for factor archives and execution storage follow the file supplying the final field, rather than the last configuration file as a whole.

## Credentials and environment variables

**Environment references.** On the command line, every string value of every configuration layer (file, `--config-data`, stdin) may reference the process environment. This is the committed syntax (a library caller that parses configuration chooses the expansion policy, see "Expansion policy" below):

| Form | Meaning |
| --- | --- |
| `${VAR}` | The value of `VAR`; unset or empty is the error `env_var_missing`, which names the field path and the variable, never a value |
| `${VAR:-default}` | The value of `VAR`, or the default when it is unset or empty |
| `$${` | A literal `${` (escape); a bare `$` and `$VAR` are not expanded |

Expansion runs after YAML decoding and only on values: map keys, comments and the YAML structure are never expanded, and expanded text cannot change the document structure. A plain (unquoted) scalar is typed after expansion (`port: ${PORT}` yields an integer); a quoted scalar stays a string. Write a bcrypt hash containing `$` as `"${HASH_VAR}"`. A placeholder in a field that a later layer overrides needs no variable (`${VAR}` in `config.yml` with a literal in `config.local.yml` is valid). An invalid reference (such as `${A-B}` or a missing `}`) is `env_var_invalid`. Both codes are typed problems that `tool validate-config` lists in `problems`. Credentials of `venues.<id>`, `accounts.<name>.prod/test`, `database.url`, notification channels and `llm_models` use the same syntax; `tool config-upgrade` keeps `${VAR}` as written and never writes expanded values.

**Expansion policy.** Who may make `${VAR}` read the process environment is decided by the parser, not by the configuration text:

| Policy | Used by | Behaviour of `${VAR}` |
| --- | --- | --- |
| Expand all (`config.EnvExpandAll()`) | The command line (default); the Web server's own `--config` files | Reads the whole process environment |
| Disabled (`config.EnvDisabled()`, the zero value) | A host that parses configuration it did not write; configuration submitted through Web requests (default); stored snapshots | Every reference is the error `env_expand_disabled` (fatal only when the field is still supplied by the effective layer; the `$${` escape still works; a stored snapshot parses it as a warning) |
| Keep literal (`config.EnvKeepLiteral()`) | A host that only stores and redisplays configurations and never runs them | `${VAR}` stays as plain text exactly as written, no issue; the resulting `Spec` is marked not runnable (`env_literal_not_runnable`) and is written back unescaped |
| Allowlist / lookup (`config.EnvAllow(names...)`, `config.EnvLookup(fn)`) | A host that lets users reference a few variables | Reads only the listed variables (or what `fn` returns); any other name counts as unset (`env_var_missing`, or the default) |

Command line: `--no-env-expand` selects "disabled". Every command that reads configuration (`--config`/`--config-data`) has it, provided by `cmdkit.EnvFlag`: the run commands (`backtest`, `trade`, `hub`, `optimize`, `bt-opt`, `research`, the `kline`/`data`/`series`/`tick`/`live` subcommands and so on), the `tool` query and validation commands (`validate-config`, `check-account`, `symbols`, `markets`, `bars`, `fx-rates`, `inspect`, `config-upgrade`, `db-migrate` and so on), and the `web` and `mcp` servers (on `web` it applies to the server's own `--config`). Web: `web --env-expand` lets configuration submitted by requests (inline editor files, drafts, optimization requests) read the server environment too; it is off by default, and the server's own `--config` and data-directory files always expand. Effective configuration that is written out (`EffectiveYAML`, `MarshalYAML`, managed-deployment configuration) escapes a literal `${` as `$${`, so reloading it in another process does not expand it again.

**Expanded values never reach a message.** Validation errors quote the rejected value (`env must be one of prod, test, dry_run, got "…"`); when the value came from `${VAR}`, problems, errors, warnings and the output of `tool validate-config` and `tool config-upgrade` replace it with `***` (everywhere in the field and its parents and children; elsewhere only values of four characters or more).

**Two configuration levels.** A site or platform splits the configuration in two so credentials stay out of the file users edit:

| Level | Content | Where |
| --- | --- | --- |
| User level | `markets`, `run_policy`, `data`, `execution` and other strategy and data choices | The user's YAML, passed with `--config` or `--config-data` |
| Worker local | `venues`, `accounts` (`prod`/`test` credentials and account binding), `database`, notification channels | `config.local.yml` in the worker's data directory (or `${VAR}` references in any layer) |

A user YAML holding only `markets` and `run_policy` is supported: accounts are declared under `accounts.<name>` in `config.local.yml`, strategies reference them through `run_policy[].account`; `markets.<label>.venue` names only the venue id, and credentials are chosen by venue and environment when the account is loaded. The merge order is fixed and later layers override earlier ones: `config.yml` → `config.local.yml` → each `--config` in the order given → `--config-data` → explicit CLI overrides. A `venues`/`accounts` key in a user file therefore overrides the worker-local one of the same name; the platform should reject or strip them before submitting.

**User-level guard.** `tool validate-config --user-level` treats every `--config` file and `--config-data` as user level (the data directory's `config.yml`/`config.local.yml` are not) and reports each literal credential in them as the warning `secret_in_user_config`: keys whose name contains secret, password, token, api_key, access_key or private_key, every value under `accounts.*.prod/test` except `uid`, and URLs with an embedded password. Values that came from `${VAR}` and `*_env`/`*_file` keys are not reported. The warning does not make `ok` false, its field is a config path, its message holds no value; see [CLI JSON contracts](./cli_json.md).

**Snapshot redaction.** The `config.yml` in backtest, optimization and portfolio result directories is a redacted copy: it drops the accounts' `prod`/`test` and per-account `api_server`, `venues`, market `options`, `database.url`, `mail`, the keys of notification channels (account-level ones included) whose name contains secret, token, password or key plus `url`, `proxy`, `corp_id`, `chat_id`, `agent_id`, `touser` and `webhook`, `signal_push.secret`, the `api_server` `jwt_secret_key`, Turnstile secret, MCP gateway entries and user passwords/hashes, and `llm_models.*.api_key`. Any other entry whose key names a credential (including cookie, authorization, credential and free-form arguments such as `api_key` under `universe.args`), and any value with an embedded password (`user:password@`, `password=` in a connection string, `token=` in a URL), is removed together with its key; replaying the file takes such values from your local configuration or environment.

For backtests and optimizations submitted from the developer web UI, the configuration written to the result directory and the task database holds no credential from the moment of submission (failed and cancelled tasks included). A run gets its credentials from the in-memory submission or from `config.yml`/`config.local.yml` of the data directory, through an owner-only temporary file that is removed when the task ends. A credential typed only in the editor is therefore unavailable after a server restart or a later re-run: keep it in the local configuration. On start the developer server also removes credentials that earlier versions left in result directories and the task database.

## Display timezone

The server uses the host's local timezone for logs, reports, and notifications by default. Set the top-level YAML option `display_timezone: Asia/Shanghai` or pass `--tz America/New_York` for one command. Use `UTC` to select UTC explicitly. This timezone also applies to Banexg and Banta diagnostics.

The Web UI uses the browser's local timezone by default. Change it in Settings or on the K-line chart. The browser converts entered dates to instants before querying data. Command-line date range flags interpret times without an offset in the server's display timezone. YAML dates without an offset use UTC. Use RFC3339 with an offset to specify an exact instant.

The K-line pages (`/kline` in the research UI and the dashboard chart) load the last symbol and timeframe as soon as they open, and reload when you change the symbol, timeframe or dates; the Load button refreshes. An empty start date means the latest 500 bars, and an empty end date (or today) means up to now with live updates. Nothing is requested while a date is incomplete or the start is not before the end. The research page can be opened with address parameters, for example `/kline?pair=ETH/USDT:USDT&tf=1h`.

## Complete Yaml configuration
> You can use environment variables to replace sensitive content in the configuration, such as `${bnb_user1_key}`

This is a field reference template. Register `Demo` in your application and replace placeholder credentials and market/account/symbol settings before execution. See the fields below and the [factor guide](./factor.md) for factor configuration.

```yaml
name: local  # Bot name, used to distinguish different bots in message notifications
env: dry_run  # Field reference; see live environment/market restrictions below this template
leverage: 2  # Leverage ratio, only valid in the futures market
margin_mode: cross  # Contract margin mode: cross (default) / isolated; overridden by accounts.<name>.margin_mode and markets.<label>.margin_mode; spot ignores it
limit_vol_secs: 5  # The expiration time for the order book price based on trading volume, in seconds, default is 10
markets:  # Markets, required; each key is a market label of your choice, see "Markets, Venues and Accounts" below
  crypto:
    venue: binance  # One venue for market data and orders; data and broker can also be set separately
    type: spot  # Market type: spot, margin, linear for USDT-margined contracts, inverse for coin-margined contracts, option for options contracts
    quote: [USDT, TUSD]  # Only trade instruments quoted in these currencies; also the quote preference when short names are expanded
venues:  # Venue parameters, keyed by venue id
  binance:  # Parameters for initializing the venue via banexg, keys will be automatically converted from snake_case to CamelCase.
    # proxy: http://127.0.0.1:10808  # Proxy URL; no disables the proxy; auto-detected when unset, see Network Proxy below
    fees:
      linear:  # linear/inverse/main(spot or margin)
        taker: 0.0005
        maker: 0.0002
base_currency: USDT  # Base currency: stake amounts, wallets and account equity are expressed in it
concur_num: 2  # Concurrent number of symbol candle downloads, default is 2 symbols
order_type: market  # Order type: market for market orders, limit for limit orders
stop_enter_bars: 20  # Cancel the limit entry order if it is not filled within this many candles, default is 0 (disabled)
prefire: 0  # Whether to trigger 10% ahead of the bar’s completion time
stake_amount: 15  # Default amount per order, lower priority than stake_pct
stake_pct: 50  # Percentage of account to use for each order, based on the nominal value
max_stake_amt: 5000  # Max order amount of 5k, valid only if stake_pct is specified
draw_balance_over: 0  # When the balance exceeds this value, the excess amount will be automatically withdrawn and will not be used for subsequent transactions. It is only used for backtesting.
charge_on_bomb: false # Automatically recharge to continue backtesting when backtesting liquidation occurs
take_over_strat: ma:demo # The strategy for taking over user orders during real trading, empty by default
close_on_stuck: 20 # If no K-line is received within 20 minutes, all positions will be closed. The default value is 20. (Only valid for live trading)
open_vol_rate: 1  # Maximum allowed open order quantity / average candle volume ratio when not specifying order quantity, default is 1
min_open_rate: 0.5  # Minimum open order ratio, allows order if balance / per order amount exceeds this ratio when balance is insufficient, default is 0.5 (50%)
pending_entry_reserve: false  # Whether created-but-unfilled entries hold their initial margin and entry fee out of the available balance a strategy sees; default false
max_simul_open: 0 # Maximum number of simultaneously open orders on one candlestick
order_guard: # Live order-submission safety policy (optional, defaults shown); see "Order submission failure policy" in live_trading
  max_orders: 300 # Orders per account within the window before the account halts and stops sending; negative disables
  window_secs: 60 # Sliding window of the rate guard
  throttle_attempts: 4 # Sends of a rate-limited order, the first included
  throttle_base_ms: 250 # First backoff, doubled each attempt, with jitter
  throttle_cap_ms: 4000 # Largest single backoff
  throttle_total_ms: 10000 # Largest total backoff per order
  protection_retry_secs: 60 # Wait before a refused stop-loss/take-profit exit fires again
  protection_attempts: 3 # Sends of a stop-loss/take-profit exit before it is given up
  unknown_deadline_secs: 900 # An order whose outcome stays unknown this long is reported as a typed failure (it keeps being reconciled, never resent)
bt_net_cost: 15  # Order delay in backtest, can be used to simulate slippage, in seconds, default is 15
bt_strict: false  # Strict historical checks; ordinary backtests also use stable ordering
bt_slippage_bps: 0  # One-sided adverse slippage (bp) on market/stop fills, default 0 (off)
bt_funding_apr: 0  # Approximate funding for linear contracts, percent per year, symmetric for longs and shorts, default 0 (off)
bt_gap_bars: 0  # Data-gap guard: if more than N bars are missing between two bars of a symbol, its open orders are force-closed at the last known price; default 0 (off)
bt_gap_min_hours: 48  # The gap must also exceed this many hours, default 48
bt_rules_before_first: relaxed  # Times before the earliest rule version of an instrument: relaxed (default, drops minimum quantity/notional) or earliest (use the earliest version)
bt_rules_floor_notional: 0  # Minimum-notional floor under relaxed, 0 = dropped
bt_rules_floor_qty: 0  # Minimum-quantity floor under relaxed, 0 = dropped
bt_delist_penalty_bps: 0  # Extra adverse bp on a delist exit, on top of slippage, default 0 (off)
relay_sim_unfinish: false  # When trading a new symbol (backtesting/live trading), whether to trading from the open order relay at the beginning time
order_bar_max: 500  # Find the maximum number of bars for forward simulation from the open orders at the start time.
ntp_lang_code: none  # NTP (Network Time Protocol) real-time synchronization. The default is `none`(disabled). Supported codes: zh-CN, zh-HK, zh-TW, ja-JP, ko-KR, zh-SG, and global (indicating global NTP servers such as Google, Apple, Facebook, etc.).
wallet_amounts:  # Wallet balance, used for backtesting
  USDT: 10000
# Fixed conversion rates (optional): "FROM/TO": how many TO one FROM is worth. Only for pairs without a price series (e.g. a peg); other pairs use the stored price of an instrument quoting the pair.
# With no rate the affected orders are rejected and the account value is reported as unavailable, never counted as 0.
# fx_rates:
#   USD/CNY: 7.2
fatal_stop:  # Global stop loss, forbids order placement when total loss reaches these limits
  '1440': 0.1  # 10% loss in a day
  '180': 0.2  # 20% loss in 3 hours
  '30': 0.3  # 30% loss in half an hour
fatal_stop_hours: 8  # Prohibits order placement for this many hours when global stop loss is triggered; default is 8
time_start: "20230701"  # K-line start time, supports timestamp, date, date-time, etc., used for backtesting, data export, etc.
time_end: "20230808"
run_timeframes: [5m]  # All allowed timeframes for the bot. The strategy will choose the most suitable minimum timeframe; this setting is lower priority than run_policy
run_policy:  # The strategy to run, multiple strategies can run simultaneously or a strategy can be run with different parameters
  - engine: time_series
    name: Demo  # Strategy name
    # markets: [crypto]  # Market labels this policy runs on; omitted = every market
    run_timeframes: [5m]  # Timeframes supported by this strategy, overrides the root run_timeframes when provided
    refine_tf: 1m  # Matching period, a string or a number, where a number represents a reduction factor relative to timeframes: '1m', '5m', '3-6', 5
    filters:  # All filters from pairlists can be used
    - name: OffsetFilter  # Offset limit filter, typically used last
      offset: 10  # Start from the 10th item
      limit: 30  # Take up to 30 items
    max_pair: 999  # Maximum number of symbols allowed for this strategy
    max_open: 10  # Maximum number of open orders for this strategy
    max_simul_open: 0  # Maximum number of orders opened simultaneously on a candlestick
    order_bar_max: 0  # Overrides the global default order_bar_max when non-zero
    # min_tf_score: 0  # Overrides the strategy's minimum K-line quality score (default 0.75); 0 keeps every pair of a fixed universe
    stake_rate: 1 # The stake amount rate for this strategy
    stop_loss: 0 # Stop loss rate for this strategy, e.g., 5% or 0.05
    dirt: any  # any/long/short
    pairs: [BTC]
    params: {atr: 15}
    pair_params:
      BTC: {atr: 14}
    strat_perf:  # Same as root-level strat_perf configuration
      enable: false
strat_perf:
  # Scores are kept per bot name, environment and account in <data dir>/strat_perfs/, so a paper run never
  # writes the scores of a real one. A strat_perfs.yml of an earlier version in the data directory is still read
  # for jobs without a score of their own; live runs no longer change it.
  enable: false  # Whether to enable strategy symbol performance tracking, automatically reduces order size for symbols with significant losses
  min_od_num: 5  # Minimum of 5 orders, default is 5; performance will not be calculated if fewer than 5
  max_od_num: 30  # Maximum number of orders in a job, minimum is 8, default is 30
  min_job_num: 10  # Minimum number of symbols, default is 10, minimum is 7
  mid_weight: 0.2  # Weight for orders in the middle performance range, default 0.3
  bad_weight: 0.1  # Weight for orders in the poor performance range, default 0.15
pairs: [SOL, UNFI, SFP] # Given trading pairs, if not empty, pairlists will be ignored
pairmgr:
  cron: '25 1 0 */2 * *' # Second Minute Hour Day Month Weekday
  offset: 0  # Ignore the first n symbols in the list
  limit: 999  # Keep a maximum of n symbols in the list
  force_filters: false  # apply pairlists to static pairs force; default: false
  pos_on_rotation: hold  # hold/close the position when rotating the symbol list, default: hold
  use_latest: false  # When the cron is not enabled, whether to use the latest time to refresh the varieties only takes effect for the backtest. 
pairlists:  # Filters for trading pairs, applied sequentially in top-down order
  - name: VolumePairList  # Sort all pairs by trading volume in descending order
    limit: 100  # Take the top 100 pairs
    limit_rate: 1 # Cut limit by the rate
    min_value: 100000  # Minimum trading volume value
    cache_secs: 7200  # Reserved; currently inactive
    back_period: 3d  # TimePeriod for calculating trading volume
  - name: PriceFilter  # Price filter
    max_unit_value: 100  # Max allowed unit price change value (based on quote currency, usually USDT)
    precision: 0.0015  # Filter pairs based on price precision, default requires price changes to be at least 0.1%
    min: 0.001  # Minimum price
    max: 100000  # Maximum price
  - name: RateOfChangeFilter  # Volatility filter
    back_days: 5  # Number of days to review for candle data
    min: 0.03  # Minimum price change ratio
    max: 10  # Maximum price change ratio
    cache_secs: 1440  # Reserved; currently inactive
  - name: SpreadFilter  # Currently passes through without filtering
    max_ratio: 0.005  # Formula: 1 - bid/ask, max price spread ratio allowed
  - name: CorrelationFilter  # Correlation filter
    min: -1  # Filter symbols based on correlation to the market average; default is 0 (disabled)
    max: 1  # Filter symbols based on correlation to the market average; default is 0 (disabled)
    timeframe: 5m  # Timeframe for calculating correlation
    back_num: 70  # Lookback length for correlation data
    sort: asc  # asc/desc/""
    top_n: 50  # Return only the top n symbols with the lowest correlation; default is 0 (no limit)
  - name: VolatilityFilter  # Volatility filter, formula: std(log(c/c1)) * sqrt(back_days)
    back_days: 10  # Number of days to review for candle data
    max: 1  # Maximum volatility score, higher values allow more volatile symbols on the daily level
    min: 0.05  # Minimum volatility score, lower values allow symbols with less volatility on the daily level
  - name: AgeFilter  # Filter symbols based on listing days
    min: 5
  - name: OffsetFilter  # Offset limit filter, typically used last
    reverse: false  # reverse array
    offset: 10  # Start from the 10th item
    rate: 0.5  # 50% of array
    limit: 30  # Take up to 30 items
  - name: ShuffleFilter  # Random shuffle
    seed: 42  # Random seed, optional
accounts:
  user1:  # Account name, can be any name, used in notification messages
    no_trade: false  # whether to forbid trading in this account
    stake_rate: 1  # stake amount multiplier, based on default
    leverage: 0  # contract leverage, overwrite the default
    max_stake_amt: 0  #  Max allowed stake amount per order
    max_pair: 0  # max pairs number for this account
    max_open_orders: 0  # max open orders for this account
    venue: binance  # Venue this account trades on; it must be the trading venue of a market; optional when the markets have exactly one trading venue
    prod:  # API key and secret for production network, required when env is set to prod
      api_key: ${bnb_user1_key}
      api_secret: ${bnb_user1_secret}
      # password: ${bnb_user1_password}  # For venues that need a trading password / passphrase
      # uid: '123456'  # account / user id, when the venue needs one
      # token: ${user1_token}  # access token, when the venue needs one
      # extra: {refresh_token: ${user1_refresh}}  # venue-specific account options, passed to the venue as they are (keys converted from snake_case to CamelCase)
    test:  # API key and secret for test network, required when env is set to test
      api_key: vvv
      api_secret: vvv
    rpc_channels:  # send msg to social app(or control with commands)
      - name: wx_bot
        to_user: ChannelUserID
    api_server:  # password & role for dashboard ui
      pwd_hash: "<bcrypt hash>"
      role: admin  # admin/guest
database:  # Database configuration, supports QuestDB and TimescaleDB
  max_pool_size: 50
  auto_create: true  # Whether to initialize/upgrade the banbot schema after connecting
  migrate: false  # true allows upgrade steps that delete or rename data; see `banbot tool db-migrate --plan`
  db_type: questdb  # questdb or timescale
  # sid_registry_url: postgresql://...  # QuestDB multi-writer only: PostgreSQL registry used to allocate SIDs
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
  qdb_mem_pct: 0.3 # QuestDB only: memory usage ratio, range 0~1
  qdb_max_mem_mb: 16384 # QuestDB only: maximum database memory usage, in MB
  # ilp_addr: 127.0.0.1:9000 # QuestDB only: HTTP endpoint of ILP bulk writes (host:port or http(s)://host:port); default is the url host on port 9000; "off" uses parameterized INSERT instead
spider_addr: 127.0.0.1:6789  # Port and address monitored by the spider process
rpc_channels:  # RPC channels for sending message notifications
  # Email notification channel
  mail_notify:  # Channel name (customizable)
    type: mail  # Channel type: mail
    disable: false  # Whether to disable this channel
    msg_types: [exception]  # Message types: exception
    accounts: []  # Specified accounts (empty means all accounts)
    keywords: []  # Keyword filtering (empty means no filtering)
    retry_delay: 5  # Retry interval in seconds (current sender behavior)
    min_intv_secs: 300  # Minimum sending interval (seconds)
    touser: 'recipient@abc.com'  # Recipient email address
  # WeWork notification channel
  wx_notify:  # Name of the RPC channel
    corp_id: ww0f12345678b7e
    agent_id: '1000005'
    corp_secret: b123456789_1Cx1234YB9K-MuVW1234
    touser: '@all'
    type: wework  # RPC type, supports: wework
    msg_types: [exception]  # Allowed message types to send
    accounts: []  # Allowed accounts, allows all if empty
    keywords: []  # Message filter keywords
    retry_delay: 5  # Retry interval in seconds (current sender behavior)
    disable: true  # Whether to disable
signal_push:  # Push filled live order legs to a bansite signal (copy trading); live only, see Notifications
  enable: false
  addr: www.banbot.site:6788  # optional
  api_url: https://www.banbot.site  # optional; set together with addr for a self-hosted site
  secret: ""  # bansite signal secret; never logged, hidden in config views
  accounts: []  # empty = all accounts
  strategies: []  # empty = all strategies
  max_delay_secs: 0  # default max follow delay; 0 = bansite signal default
webhook:  # Message types that can be sent via RPC
  entry:
    content: "{name} {action}\\nSymbol: {pair} {timeframe}\\nTag: {strategy}  {enter_tag}\\nPrice: {price:.5f}\\nCost: {value:.2f}"
  exit:
    content: "{name} {action}\\nSymbol: {pair} {timeframe}\\nTag: {strategy}  {exit_tag}\\nPrice: {price:.5f}\\nCost: {value:.2f}\\nProfit: {profit:.2f}"
  status:  # Bot status messages: start, stop, etc.
    content: '{name}: {status}'
  exception:
    content: '{name}: {status}'
mail:  # Email notification configuration
  enable: false  # Whether to enable email functionality
  host: smtp.example.com  # SMTP server address
  port: 465  # SMTP port (usually 465 or 587)
  username: user1@example.com  # Email username
  password: your_password  # Email password or app password
show_lang_code: "en-US"  # Display language code, supports zh-CN, en-US, etc.
api_server:  # For external control of the bot or access to dashboard via API
  enable: true
  bind_ip: 0.0.0.0
  port: 8001
  jwt_secret_key: fn234njkcu89234nbf  # Use a random string of at least 32 chars, e.g. `openssl rand -base64 48`
  trusted_proxy_header: ""  # Behind Cloudflare/a reverse proxy set CF-Connecting-IP or X-Forwarded-For. Empty trusts no header. Only set it when a trusted proxy really sits in front; otherwise clients can spoof their IP and bypass rate limits
  login_guard:  # Brute-force protection (per IP and per username, exponential lockout), all optional
    max_failures: 5  # Failures within the window before lockout
    window_seconds: 900  # Counting window
    lock_seconds: 30  # First lock duration, doubles each time
    max_lock_seconds: 3600  # Lock duration cap
    global_per_minute: 120  # Site-wide login attempts per minute
  pow_captcha:  # Built-in proof-of-work captcha: no registration, no third-party service; mutually exclusive with turnstile, disabled by default
    enable: false
    max_number: 300000  # Base difficulty; the browser tries max_number/2 hashes on average. Range 1000-5000000; IPs that keep failing are made up to 8x harder automatically
    ttl_seconds: 120  # Challenge validity, range 30-600
    challenge_per_minute: 30  # Challenges per IP per minute
  turnstile:  # Cloudflare Turnstile CAPTCHA, disabled by default
    enable: false
    site_key: ""  # Public site key; test keys: 1x00000000000000000000AA (always passes), 2x00000000000000000000AB (always fails)
    secret_env: BANBOT_TURNSTILE_SECRET  # Server secret is read from this environment variable first
    secret_key: ""  # Or set it here; test secret 1x0000000000000000000000000000000AA
  CORS_origins: []  # When accessed through banweb, add banweb's origin here
  users:
    - user: ban
      pwd_hash: "<bcrypt hash>"  # from htpasswd -nBC 12 ban (the text after the colon)
      allow_ips: []
      exp_hours: 168  # Token expiry in hours, default 168
      acc_roles:
        user1: admin  # The key here corresponds to "accounts", and the value can be admin/guest.
llm_models:  # LLM model configs keyed by model name; called explicitly by strategy projects or tools, see advanced/ai
  base:
    api_type: openai  # API type
    api_key: ${LLM_API_KEY}
    base_url: https://api.example.com/v1
    timeout: 60  # Per-call timeout, in seconds
    concurrency: 2  # Web assistant concurrent request limit (never above 4)
  fast:
    extend: base  # Inherit other model configs; a string or a list
    name: model-name  # Upstream model name
    temperature: 0.2

```

The block above is a field reference, not a runnable live configuration. Ordinary `trade`, including pure time-series, uses the shared Hub, which accepts `prod`, `test` and `dry_run` and needs complete account execution declarations (derived from the ordinary configuration where it can be); spot, shares, linear and inverse contracts are registered per instrument; single-leg options and bonds are supported (see [Options and bonds](./options_bonds.md)); multi-leg and inverse options and physically delivered futures are refused. Changing only `env: prod` does not make this template runnable. Follow [shared accounts and Hub](./execution.md) for instruments, funding, risk, store, sender leases, and accounts, then start Hub first.


## Markets, Venues and Accounts

`markets` declares every market a runtime trades and researches: at least one, and several can be configured together. There is no "current exchange" or "primary market". Each key is a market label you choose (it must match `^[a-z][a-z0-9_]*$`); markets are processed in the sorted order of their labels. A venue id is the name the venue is registered under in banexg (for example `binance`, `okx`, `bybit`, `tushare`, `eodhd`, `longbridge`). The legacy keys rejected when upgrading from v0.9.x and rewrite examples are in [Upgrading from v0.9.x · configuration](./upgrade_0_4.md#config).

| Key | Meaning |
| --- | --- |
| `adjust` | Price adjustment of bars at read time: `none`, `pre` (default, dynamic forward adjustment: the newest bar is the raw tradable price; on an ex-date or contract roll the warm-up is replayed and stop-loss/take-profit levels are rescaled) or `post`. Bars are always stored raw; see [Adjustment](./adjustment.md) |
| `roll` | Continuous-futures roll rule (futures only): `rule` (`lead` default / `calendar` / `venue`), `rank`, `lead_days`, `expiry_days`, `guard_days`, `close_retry_bars` (see [the roll table](./continuous_futures.md#roll_table)); `run_policy[].roll` (`auto` default / `manual` / `close_only`) decides what happens to positions at a roll, see [continuous futures](./continuous_futures.md#roll_policy) |
| `profile` | Rule profile (trading calendar, lot size, T+N, fee template). Built in: `bond`, `cn_future`, `cn_stock`, `crypto`, `forex`, `hk_stock`, `us_future`, `us_stock` |
| `venue` | Shorthand for a venue that serves both market data and orders; cannot be combined with `data`/`broker` |
| `data` | Venue for market data and reference data; it must be able to serve K-lines |
| `broker` | Venue orders are sent to; it must support trading. Without it the market can only be researched and backtested |
| `type` | The venue's market type: `spot`, `margin`, `linear` (USDT-margined contracts), `inverse` (coin-margined contracts), `option`; the venue's default when omitted |
| `asset` | Asset class filter: `crypto`, `stock`, `etf`, `index`, `future`, `forex`, `cfd`, `bond` |
| `kind` | Contract form filter: `spot`, `perp` (perpetual), `future` (dated contract), `option`. A single `perp` or `future` also restricts the venue connection to that contract type |
| `quote` | Quote currency filter; also the quote preference order used when a short instrument name is expanded |
| `settle` | Settlement currency filter |
| `options` | Venue parameters that apply to this market only, on top of `venues.<venue id>` |

Task-oriented guidance for several markets is in [Multi-market configuration](./multi_market.md). `asset`, `kind`, `quote` and `settle` do not restrict anything when empty, and accept one value (`quote: USDT`) or a list (`quote: [USDT, USDC]`).

Related root keys:

- `venues.<venue id>`: parameters passed to banexg when the venue is created; keys are converted from snake_case to CamelCase (for example `proxy`, `fees`, the `api_key` of a data venue; `market_snapshot` is the historical market table snapshot used by backtests).
- `base_currency`: the currency stake amounts, wallets and account equity are expressed in.
- `run_policy[].markets`: the market labels the policy runs on.
- `accounts.<account name>`: `venue` (the trading venue) with the `prod`/`test` credentials beside it. The credential fields are `api_key`, `api_secret`, `password`, `uid` (account / user id), `token` (access token) and `extra` (venue-specific account options, passed to the venue as they are with keys converted from snake_case to CamelCase, for example `refresh_token`). The venue declares which fields are required: a non-empty `prod`/`test` block is checked against its venue when the configuration is loaded; an empty or absent block is legal (paper / dry-run accounts). Exports and desensitized dumps mask every credential field except `uid`, and every value under `extra`.

#### Defaults

- `profile`: may be omitted when the label itself is a built-in profile (the label is used); any other label needs `profile`.
- `base_currency`: when omitted it is derived only if every market that declares `quote` lists exactly one, they are the same currency and no market is `type: inverse`; otherwise loading fails with `base_currency_ambiguous` (a market lists several `quote` currencies, or a market is coin-margined) or `base_currency_required` (nothing to derive it from) and it must be written; the engine never silently takes the first `quote`.
- Account `venue`: may be omitted when the markets have exactly one trading venue; with several trading venues an account that carries credentials must set it. An account with neither credentials nor `venue` is a paper account that can trade every market in `dry_run` and backtests.
- `run_policy[].markets`: when omitted the policy runs on every market.

#### How instrument names are resolved

`pairs`, `run_policy[].pairs` and the keys of `pair_params` accept:

1. the venue's full symbol: `BTC/USDT` (spot), `BTC/USDT:USDT` (USDT-margined perpetual), `600519.SH`, `AAPL.US`;
2. a short name (base currency or code): it is expanded to exactly one instrument through the venue's market table and the local instrument master, preferring the market's `quote` and then `base_currency`. For example `BTC` becomes `BTC/USDT:USDT` in a `linear` market with `quote: USDT`.

Names are resolved at startup: root `pairs` are looked up in every market in label order, a policy's `pairs` only in that policy's markets; a policy creates jobs only for instruments of its own markets. One symbol may belong to several markets (for example two markets both list `AAA`); they are separate instruments (different sids). A bare name selects the instrument in every market that lists it, while `label@symbol` (for example `us@AAA`) selects only that market's instrument. Interfaces that need a single instrument (scripts, command-line arguments) fail on a cross-market symbol without a label with `symbol X is ambiguous: markets a, b; pass the market label`.

#### Common validation errors

These errors are reported when the configuration is loaded, without any network access:

| Situation | Key part of the error |
| --- | --- |
| `exchange`, `market_type`, `contract_type`, `extra_markets` or `stake_currency` is still present | `` `<key>` is no longer a configuration key ``, with the replacement |
| Credentials still nested under the venue name (`accounts.<name>.<venue>.prod`) | `credentials are no longer nested under the venue name` |
| `markets` is missing | `` `markets` is required `` |
| Invalid label; unknown key under `markets.<label>` | `a market label must match ...`; `... is not a configuration key` |
| `venue` together with `data`/`broker`; no data venue | `use either venue ... or data with an optional broker`; `a data venue is required` |
| Venue id is not registered | `unknown venue ...`, with the registered venues |
| Data venue cannot serve K-lines; broker cannot trade | `cannot serve klines`; `cannot trade` |
| Label is not a built-in profile and `profile` is missing; unknown `profile` | `profile is required`; `unknown rule profile` |
| `type`, `asset` or `kind` outside the allowed values | `unknown market type`; `unknown value` |
| `base_currency` omitted and not derivable | `` `base_currency` is required `` (`base_currency_required`; `base_currency_ambiguous` for several `quote` currencies or a coin-margined market) |
| Account `venue` is not the broker of any market; account with credentials lacks `venue` while there are several trading venues | `is not the broker of any market`; `venue is required` |
| A non-empty `prod`/`test` block lacks a credential field its venue requires | `accounts.main.prod: venue longbridge requires credential token` |
| Unknown key under `prod`/`test` (a typo such as `api_keyy`) | `... is not a credential key` |
| `run_policy[].markets` names an unconfigured label | `unknown market` |

Instrument names are resolved after the venue market tables are loaded and may fail with: the name is not an instrument of the listed markets (`is not an instrument of market`), a short name matches several equally preferred instruments (`is ambiguous in market`; write the full symbol or set the market's `quote`), or a single-instrument lookup of a symbol listed by several markets carries no market label (`is ambiguous: markets a, b`).

#### Examples

Each example below is a complete minimal configuration; replace `Demo` with a registered strategy, and the credentials are placeholders. The credential fields and extra parameters a venue needs are described in that venue's banexg documentation. The market type restrictions of the default live entry are described above.

Example 1: Crypto only (binance USDT-margined perpetuals)

```yaml
name: crypto_perp
env: dry_run
markets:
  crypto:  # the label is the built-in profile crypto
    venue: binance  # market data and orders on the same venue
    type: linear
    kind: perp
    quote: USDT
venues:
  binance:
    fees:
      linear: {taker: 0.0005, maker: 0.0002}
base_currency: USDT  # optional: derived from quote
leverage: 2
stake_amount: 100
wallet_amounts: {USDT: 10000}
time_start: "20240101"
time_end: "20250101"
run_timeframes: [1h]
run_policy:
  - name: Demo
pairs: [BTC, 'ETH/USDT:USDT']  # BTC expands to BTC/USDT:USDT through quote
accounts:
  main:  # one trading venue only, so venue may be omitted
    prod: {api_key: vvv, api_secret: vvv}
    test: {api_key: vvv, api_secret: vvv}
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

Example 2: A-share research (a data venue only, no broker)

```yaml
name: ashare_research
env: dry_run
markets:
  cn_stock:  # the label is the built-in profile cn_stock
    data: tushare
    asset: stock
venues:
  tushare:
    api_key: your-tushare-token  # token of the data venue
base_currency: CNY
stake_amount: 20000
wallet_amounts: {CNY: 1000000}
time_start: "20220101"
time_end: "20250101"
run_timeframes: [1d]
run_policy:
  - name: Demo
pairs: [600519.SH, 000001.SZ]
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

Example 3: US stock live trading (data venue + broker + account)

```yaml
name: us_live
env: prod
markets:
  us_stock:  # the label is the built-in profile us_stock
    data: eodhd
    broker: longbridge
    asset: [stock, etf]
venues:
  eodhd:
    api_key: your-eodhd-token
base_currency: USD
stake_amount: 2000
run_timeframes: [1d]
run_policy:
  - name: Demo
pairs: [AAPL.US, MSFT.US]
accounts:
  main:
    venue: longbridge  # must be the broker of a market
    prod: {api_key: vvv, api_secret: vvv, token: vvv}
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

Example 4: Mixed (crypto + A shares + US stocks in one runtime)

```yaml
name: mixed
env: dry_run
markets:
  crypto: {venue: binance, type: linear, kind: perp, quote: USDT}
  cn_stock: {data: tushare, asset: stock}  # no broker: research / backtest only
  us_stock: {data: eodhd, broker: longbridge, asset: [stock, etf]}
venues:
  tushare: {api_key: your-tushare-token}
  eodhd: {api_key: your-eodhd-token}
base_currency: USD
stake_amount: 1000
wallet_amounts: {USD: 100000}
time_start: "20240101"
time_end: "20250101"
run_policy:
  - name: Demo
    markets: [crypto]  # runs on the crypto market only
    run_timeframes: [1h]
  - name: Demo
    markets: [cn_stock, us_stock]
    run_timeframes: [1d]
pairs: [BTC, 600519.SH, AAPL.US]  # root pairs resolve across all markets; each policy takes the instruments of its own markets
accounts:
  crypto_acc:
    venue: binance
    prod: {api_key: vvv, api_secret: vvv}
  stock_acc:
    venue: longbridge
    prod: {api_key: vvv, api_secret: vvv, token: vvv}
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

## Important details configuration
#### Margin mode
The contract margin mode is `margin_mode` (`cross`, the default, or `isolated`), settable at the root, in `accounts.<name>` and in `markets.<label>` (each level overrides the previous); spot ignores it. Under isolated each position reserves its own margin, free funds do not count unrealised profit, a position loses at most its margin and only that position is liquidated. Semantics, live-trading limits and the effect on `Wallet().Available()` are in the [backtest guide](./backtest.md), "Margin mode".

#### Configure single order amount
The minimum order amount depends on the exchange and currency pair, and is usually listed on the exchange support page.

banbot has no global minimum order amount: the minimum order is decided by the rule set of the instrument (lot, quantity step, minimum quantity and minimum notional); a smaller order is rejected and reported to the strategy as `EvtOrderRejected` (`below_lot`, ...). Every stake (`stake_amount`, `LegalCost`) is an amount in `base_currency`; instruments quoted in another currency are converted at the FX rates.

When the robot starts, it will automatically load the exchange market information, which includes the order amount and other restrictions for all varieties. BanBot uses an internal minimum stake constant of 5.5; exchange-specific quantity, precision, and notional limits still apply.

You can configure the single transaction amount through `stake_pct` or `stake_amount`. Note that for futures contracts, these two parameters refer to the nominal value, not the occupied margin.

If you need to use different transaction amounts for different accounts, you can configure the amount multiplier in `accounts.user1.stake_rate`. The default is 1; changing it to `<1` will reduce the order amount of this account. `>1` will increase the order amount of this account

Set per-policy sizing multipliers with `run_policy[].stake_rate`.

#### Global stop loss
`fatal_stop` pauses entries for `fatal_stop_hours` when the account loss rate over the last x minutes reaches the threshold. On the default Hub live path the account owner enforces it: the loss rate is the drop of account equity within the window, and equity includes realized results, fees, funding and the floating result of open positions, so an unrealized loss also trips it. The pause is stored in the account ledger and holds across robot restarts and for every robot sharing the account. Only new entries are paused; exits and protection are unaffected. Robots sharing an account should use the same `fatal_stop`. Backtests do not apply it.

On the default Hub live path `leverage` (account level overrides the root value; a whole number from 1 to 125) is the fixed leverage of every instrument of that account. It is declared with the account registration and set at the venue per instrument by the Hub account owner when the account comes online; if the venue refuses, the account does not come online. It only sets the venue margin multiple and does not scale order notional; `execution.margin_rate >= 1/leverage` is required. A per-order `Leverage` in a strategy request is still rejected. Leverage is part of the account registration, so changing it follows the account configuration change procedure. Embedded execution providers do not support declared leverage.

Changed `max_open_orders`, `max_simul_open` and policy `max_open` / `max_simul_open` take effect after a restart: the Hub path adopts the configured limits over those saved in the robot journal and logs one warning (old -> new). dry_run rejects a per-order `Leverage` just like prod.

#### Keys with no effect on the default Hub live path
The default prod / dry-run path (shared account and Hub) does not run the legacy wallet and pair-rotation machinery. These keys are accepted but ignored; startup logs one warning per key whose value you changed (zero values and defaults are not reported):

- `pairlists`: reported only when no static `pairs` is set (root or any `run_policy`) or `pairmgr.force_filters` is on; pairs are fixed at startup and must be listed in the configuration.
- `pairmgr.cron` (periodic pair refresh and rotation does not run), `min_open_rate` (other than 0.5) and `charge_on_bomb`.

Related: `--out` is rejected on this path with an error, and a strategy's dynamic `UpdatePairs` returns `pair updates are not available in this runtime`.

#### Environment
The optional values for `env` are:
- `prod`: Production network
- `test`: the venue's testnet, sandbox or paper environment; live trading uses the same order path as `prod`, credentials come from `accounts.<name>.test`, and a venue without a test environment fails at start with `venue_no_testnet`; market data is read from production public endpoints (see the [live capability matrix](./live_trading.md#live-capability-support-matrix)). Runs that are not live treat it as `dry_run`
- `dry_run`: Hub paper live simulation without venue orders when running `trade`; start Hub and provide its required execution declarations.

Changing `env` is not historical-data isolation. Check database and market identities before switching networks; retain existing data and verify using separate configuration/databases.

#### Product Filtering and Periodic Refresh
In addition to configuring fixed products through `pairs`, you can also use a `universe` (`markets.<label>.universe` or `run_policy[].universe`) or `pairlists` to determine trading products dynamically. The source priority, producers, ranking, `pairmgr` refresh and back-test point-in-time semantics are described in [Universe](./universe.md); filter parameters are in [pair filters](./pair_filters.md). `pairmgr.cron` and `pairlists` only take effect in backtests; the default dry-run / live path fixes its pairs at startup, see "Settings not applied on the default Hub live path" above.

A strategy only starts a job for a pair whose K-line quality score reaches its threshold (default 0.75); pairs below it are dropped with a warning that shows the threshold and the score of each timeframe. For a fixed universe (`pairs` without `pairlists`, `force_filters` or policy `filters`) with a single candidate timeframe the score has nothing to choose: a pair below the threshold still gets its job on that timeframe, and its score is recorded in `tfScoreMisses` of `detail.json` (`action: kept_fixed_pool`); a pair without stored K-lines to score is still dropped. With several candidate timeframes, a dynamic universe, `bt_compat: v0.9` or `bt_legacy_tf_score: true`, pairs below the threshold are dropped; when a backtest loses every pair this way it fails with `ErrBadConfig` listing the scores per pair. To keep pairs unconditionally, set `min_tf_score: 0` on that `run_policy`.

When `pairmgr` and `pairlists` are enabled in a backtest, historical data is used for filtering. Results still depend on historical coverage, market metadata, and configuration; equality with later live selections is not guaranteed.

#### Real-Time Synchronization Settings
When requesting authenticated exchange interfaces, a timestamp is generally required. If the local computer's time has a large deviation from the network time, it may cause the request to fail.

Banbot provides the `ntp_lang_code` configuration item, which can be used to automatically detect the local time deviation (by requesting a specified NTP server to calculate the time deviation), and then use the real network time to initiate exchange requests.

The optional values for `ntp_lang_code` are:
- `none`: Not enabled
- `zh-CN`: China
- `zh-HK`: Hong Kong
- `zh-TW`: Taiwan
- `ja-JP`: Japan
- `ko-KR`: South Korea
- `zh-SG`: Singapore
- `global`: Global NTP servers: google, apple, facebook, etc.

#### Multi-Account Configuration
You can configure multiple accounts in `accounts`, and each account can have different parameters.

The parameters that can be configured for each account are:
- `venue`: the venue this account trades on; `prod`/`test`: credentials for that environment (see "Markets, Venues and Accounts")
- `no_trade`: Whether to prohibit trading for this account
- `stake_rate`: Account sizing multiplier relative to the baseline; policy sizing uses `run_policy[].stake_rate`
- `leverage`: Contract leverage
- `max_stake_amt`: Maximum allowed single order amount
- `max_pair`: Maximum number of products allowed for this account
- `max_open_orders`: Maximum number of open orders allowed for this account

Legacy time-series simulation defaults must not be generalized to all engines. Explicit-engine policies bind accounts through `run_policy[].account`. Factor/mixed execution groups by account; multiple policies sharing an account need explicit `capital_weight` values totaling at most 1.

A policy without `account` runs on every tradable account, the same in `prod`, `test` and `dry_run`; a multi-venue paper bot needs one account per venue. To run a policy on one account only, set `run_policy[].account` (it needs an explicit `engine: time_series`). All accounts share one `api_server` (one port, dispatched by `X-Account`, see [Dashboard API](./dashboard_api.md#multiple-accounts)); grant users per account in `api_server.users[].acc_roles`.

#### Relay Unfinished Order
For strategies with long holding periods in large cycles, where an order may hold for one or two months, you may already have some positions according to the trading signals when you start the robot. To fully follow the signals, you should enter the positions immediately and hold the corresponding positions instead of waiting for the next signal to be issued.

When `relay_sim_unfinish` is set to `true`, it will automatically backtest up to the previous `order_bar_max` K-lines (default 500, overridable by `run_policy[].order_bar_max`) when starting to trade a product, obtain the unliquidated orders, and then enter the positions immediately according to these orders.

This configuration item is effective in both backtesting and live trading.

## LLM Model Configuration

Root `llm_models` is a map keyed by model name. Each entry supports `name`, `extend` (a string or list inheriting other model configs), `api_type`, `api_key`, `base_url`, `timeout` (seconds), `temperature`, `concurrency` (Web assistant concurrent request limit, never above 4) and `payload` (extra request fields). Adding the configuration does not make ordinary backtests or live trading call an LLM; see [AI and external models](../advanced/ai.md).

## Email Notification Configuration

banbot supports email notification functionality, which can send email alerts when exceptions or other important events occur.

### Basic Email Configuration

Add email server configuration to the configuration file:

```yaml
mail:
  enable: true                    # Whether to enable email functionality
  host: smtp.example.com         # SMTP server address
  port: 465                      # SMTP port (usually 465 or 587)
  username: user1@example.com    # Email username
  password: your_password        # Email password or app password
```

> **Authorization Password**: Generally need to use authorization password instead of login password
> **Firewall**: Ensure the server allows SMTP port access

### Email Notification Channel Configuration

Configure email notification channels in `rpc_channels`:

```yaml
rpc_channels:
  mail_notify:                   # Channel name (customizable)
    type: mail                   # Channel type: mail
    disable: false               # Whether to disable this channel
    msg_types: [exception]       # Message types: exception
    accounts: []                 # Specified accounts (empty means all accounts)
    keywords: []                 # Keyword filtering (empty means no filtering)
    retry_delay: 5  # Retry interval in seconds (current sender behavior)
    min_intv_secs: 300          # Minimum sending interval (seconds)
    touser: 'recipient@abc.com'  # Recipient email address
```
> **Sending TimeFrame**: It's recommended to set `min_intv_secs` to avoid frequent email sending

## Factor and mixed configuration fields

Configuration uses the root keys and the run_policy list without requiring config_version. Ordinary YAML loading is read-only: it creates no backups and rewrites no files. Omitted engine retains legacy time-series and open parameter semantics; explicit engine: time_series or factor enables the new id/account/capital_weight semantics. capital_weight differs from stake_rate. Factors accept one run_timeframes. Enabled advanced fields reject unknown keys and invalid NULL.

| Path | Fields |
| --- | --- |
| data | namespace, page_rows, prefetch_rows, prefetch_concurrency, page_bytes, archive, max_records, pit_policy |
| execution / accounts.&lt;name&gt; | mode, store, history, sender_lease_dir, hub_socket, live_provider, funding_policy, protection_mode, order_mode, near_limit_bps, paper_fill_model, instruments, margin_rate, max_account_margin, max_virtual_gross, strategy_gross_limit |
| run_policy[] | archive/chunks, snapshot, definition or expressions, combo, portfolio, decision, research, manifest, prices, funding_source, initial_nav, max_records, option_expiry_source, terminal_settlement_source, pit_min_universe_ratio, pit_delist_penalty_bps, universe, rolling_universe |
| run_policy[].decision | interval_ms, delay_ms, latency_ms, expiry_ms, max_pending, source_event_decisions, source, timeframe |
| run_policy[].snapshot | universe, sid_map, schemas, source_versions, adjustment_version, visibility_policy, grid_time, decision_time, replay_time |
| run_policy[].expressions | schema_version, timeframe, bindings, params, lets, outputs, combine |
| run_policy[].expressions.bindings.&lt;name&gt; | source, timeframe, sampling, max_age_ms |
| run_policy[].combo / run_policy[].expressions.combine | method: equal/fixed/history-ic/history-rank-ic/history-icir/history-rank-icir/history-ewma, columns, weights, min_samples, min_pairs, min_confidence, decay, direction, fallback, label |
| run_policy[].portfolio | builder, k, long_notional, short_notional, long_min_score, short_max_score, unfilled_slot_policy (cash/rescale), asset_cap, drift_threshold, mode (full/patch), policy, policy_params, rebalance, selection, holding, transition, allocation, universe, rolling_universe |
| run_policy[].portfolio.rebalance | every_bars, anchor, phase, duration, calendar, calendar_version, timezone, drift_threshold |
| run_policy[].portfolio.selection | long_k, short_k, long_quantile, short_quantile, long_min_score, short_max_score, unfilled_slot_policy, retain_rank, dropout, group_quota, missing_scores |
| run_policy[].portfolio.holding | min_bars, max_bars, min_duration, max_duration, stop_loss_pct, trailing_stop_pct, by_asset, adopt, cooldown_bars |
| run_policy[].portfolio.transition | mode: direct/linear-exit/cohort/geometric/target-step, exit_steps, basis, period_bars, startup, sizing, on_reselect, ratio, final_threshold, alpha, entry_window_bars, by_asset |
| run_policy[].portfolio.allocation | method: equal/score/fixed-notional/inverse-volatility/vol-target/erc/risk-parity/hrp/min-variance/mean-variance, volatility_column, beta_column, risk_window, shrinkage, risk_aversion, reserve_ratio, fixed_notional, vol_target, asset_cap, group_caps, turnover_limit, drift_threshold, net_cap, beta_cap |
| run_policy[].universe / rolling_universe (also under portfolio) | mode: rolling_liquid_top/liquid_top/static, top_n, lookback_days, lookback_bars, min_listing_days, min_age_bars, reconstitute_days, reconstitute_bars, schedule: daily/weekly/monthly, always_include |
| run_policy[].research | labels, label_wait_ms, panel (all/none) |
| run_policy[].prices | source, timeframe, field |

An embedded production time-series account (`env: prod` with a custom `live_provider`) always uses the in-process Hub order manager; the former `ts_facade` key was removed and is rejected at load time (delete it). See [Execution](./execution.md).

accounts.&lt;account&gt; overrides account settings; margin and gross risk limits are ratio constraints; choose values for the execution mode and account NAV. archive/store/history/sender_lease_dir follow the field's originating file, including multi-file overrides. Latest-value storage needs static-approximation. page_bytes bounds logical payload, not RSS. See [factor examples](./factor.md).


Keep credentials and existing stake/leverage fields in root accounts.&lt;name&gt;. Put account-specific mode/store/history/funding_policy/instruments and risk overrides there too; execution retains shared defaults. Factor fields live directly under run_policy[], with cohesive expressions, snapshot, portfolio, decision and research groups. Legacy config_version: 1/2, factor wrappers and execution.accounts remain readable; current examples and canonical exports use the shallow structure.


```yaml
execution:
  mode: events
  funding_policy: explicit-zero
accounts:
  default:
    stake_rate: 0.1
    leverage: 2
    history: cold/default-history.sqlite
    max_virtual_gross: "2"
```

This is an account overlay fragment; retain credentials. `history` is cold history for memory paper only: it cannot be combined with durable `store` or real trade and is not a recovery snapshot. Omitted execution fields inherit `execution`; account `mode` is reserved, and ordinary factor backtests read root `execution.mode`.

Use one spelling per field in each configuration file: declaring both `run_policy[].factor.archive` and `run_policy[].archive`, or the same account execution field in both root `accounts` and legacy `execution.accounts`, is a conflict. Across files, later layers still override earlier ones after aliases are normalized. Relative paths follow the file that supplied the final field. Canonical exports omit `config_version` and legacy wrappers.

The period field is `run_timeframes` (the old `timeframes` key is removed; `tool migrate-strategy`/`config-upgrade` rewrite it to `run_timeframes`); factor configuration uses `timeframe` throughout and has no `frequency` alias. Policies without explicit engine retain `More`, including names such as `id`, `account`, `archive` and `factor`. `engine` itself is a reserved key: when written it must be `time_series`, `factor` or an engine name the binary registered; a typo is rejected with `policy_engine_unsupported` and the nearest name, and a strategy parameter cannot be called `engine`. If a custom parameter collides with a field of `engine: factor` or `engine: time_series`, review that collision.

## Network Proxy

The venue proxy is read from `venues.<venue id>.proxy` (or the market's `options.proxy`):
- A non-empty URL: that address is used.
- `no`: no proxy is used.
- Unset: the environment proxy is tried first, then the system proxy (on macOS via `scutil --proxy`); if none is found, no proxy is used. Auto-detection is resolved once per process.

## Backtest Cost and Matching Fields

| Key | Description |
| --- | --- |
| `bt_net_cost` | Order delay in backtests, in seconds, default 15; not a substitute for slippage |
| `bt_slippage_bps` | One-sided adverse slippage on market/stop fills, in bp, default 0 (off) |
| `bt_funding_apr` | Approximate funding for linear contracts, percent per year; when positive, longs pay and shorts receive; inverse contracts are skipped; default 0 (off). Not a substitute for real exchange settlement |
| `bt_legacy_approx_funding` | When `true`, `bt_funding_apr` charges longs only (shorts neither pay nor receive) |
| `bt_gap_bars` / `bt_gap_min_hours` | Data-gap guard: when more than `bt_gap_bars` bars and more than `bt_gap_min_hours` hours (default 48) are missing between two bars of a symbol, its open orders are force-closed at the last known price; `bt_gap_bars` 0 disables it |
| `bt_rules_before_first` / `bt_rules_floor_notional` / `bt_rules_floor_qty` | A backtest uses the historical rule versions of an instrument (see [Trading Rules](trading_rules.md)). Before the earliest version: `relaxed` (default) keeps step and price rounding and drops minimum quantity and notional, or uses the smaller of today's value and `bt_rules_floor_*` when that is above 0; `earliest` uses the earliest version |
| `bt_delist_penalty_bps` | Extra adverse bp on a delist exit, on top of `bt_slippage_bps`, default 0 (off) |
| `bt_fresh_equity` | On by default: the equity curve, daily equity, drawdown and the bankruptcy check use the current profit of open orders; only an explicit `false` uses the wallet's cached unrealized PnL (for comparison with old results) |
| `bt_legacy_intrabar` / `bt_legacy_order_metrics` / `bt_legacy_exit_price` / `bt_legacy_open_equity` / `bt_legacy_stability` / `bt_legacy_tf_score` / `bt_legacy_date_groups` | When `true`, restore the corresponding old backtest behaviour; for comparison with old results only. `bt_legacy_exit_price` (exits not rounded to the price tick), `bt_legacy_open_equity` (equity curve = balance + open orders' profit), `bt_legacy_stability` (the old stability scale) `bt_legacy_tf_score` (a fixed pool with a single timeframe also drops pairs by the K-line quality score) and `bt_legacy_date_groups` (`dateGrps` by entry time) are part of the `bt_compat: v0.9` preset; `bt_legacy_intrabar` (the pre-v0.4.2 price path) and `bt_legacy_order_metrics` are not. The old `bt_legacy_wallet_price` is gone (the conversion tool removes it) |
| `bt_bar_order` | Order of symbols due on the same bar: `hash` (default, with `bt_bar_order_seed`) or `symbol` (ascending) |
| `bt_bar_order_seed` | Salt of the deterministic ordering of symbols due on the same bar, default 0 |

## Historical replay fields

Ordinary backtests already use stable ordering; `bt_bar_order_seed` changes the deterministic per-bar symbol ordering. `bt_strict` enables strict historical checks. `bt_no_kline_download` independently disables implicit K-line downloads, but alone does not prove data completeness. Valid `historical_coverage` and both flags form the strict historical replay contract. See the [backtest guide](./backtest.md#strict-replay-and-historical-coverage) for coverage fields and preparation/replay boundaries. Snapshot configuration is read-only; Runtime manages execution accounts separately. Do not switch active tasks by mutating global configuration.

Notification channel `type` currently supports only `wework`, `mail`/`email`, and `telegram`. Root `webhook` configures message templates; it does not enable a generic HTTP channel with `type: webhook`.

Both `retry_delay` and `min_intv_secs` are seconds in the current sender. Retries use the greater interval, minus elapsed time since the last send. `retry_delay: 1000` means about 1000 seconds, not one second. See [notifications](./notifications.md) for complete examples.

## Key reference

The tables below are generated from the configuration struct tags (`config/types.go` and the files beside it); `doc/config.schema.json` is the same declaration as a JSON Schema, served to the Web editor and the MCP tools. Unknown keys are rejected at load time with the closest known key; root keys starting with `x-` are ignored and may hold YAML anchors. Defaults apply when the run is prepared for a Runtime.

<!-- config-reference:begin (generated by `go test ./config -run TestGeneratedConfigReferenceIsCurrent` with UPDATE_CONFIG_DOCS=1; edit the struct tags, not this block) -->

#### `Root keys`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `name` | string |  |  | Robot name, used to tell robots apart in notifications and in the ai_advice records; required by ai_advice mode paper. |
| `env` | string | dry_run | `prod` / `test` / `dry_run` | Run environment: prod (production network), test (the trading venues' testnet, sandbox or demo trading: real orders on the test environment with the accounts.&lt;name>.test credentials; klines still come from production), dry_run (simulated live trading). |
| `leverage` | number |  | >= 0 | Leverage multiple; only margined (contract) markets use it. |
| `margin_mode` | string |  |  | Contract margin mode: cross (default) or isolated; accounts.&lt;name>.margin_mode and markets.&lt;label>.margin_mode override it; spot ignores it. |
| `limit_vol_secs` | integer | 10 | >= 0 | Expiry in seconds of the order-book price taken by volume. |
| `markets` | map |  |  | Markets of the run, keyed by label (^[a-z][a-z0-9_]*$): where data comes from, where orders go, which rule profile applies. |
| `venues` | map |  |  | Per-venue banexg options keyed by venue id (proxy, fees, timeouts ...); markets.&lt;label>.options overlays them. |
| `base_currency` | string |  |  | Currency the account is denominated in; derived from the markets quote when all agree. |
| `pegged_currencies` | list |  |  | Tokens priced 1:1 with base_currency (for example a stablecoin); only base_currency is par otherwise. |
| `stop_enter_bars` | integer |  | >= 0 | Cancel a limit entry that is still unfilled after this many bars; 0 disables. |
| `concur_num` | integer | 2 | >= 0 | Concurrent kline downloads (symbols at once). |
| `order_type` | string |  |  | Entry order type: market or limit. |
| `prefire` | number |  | >= 0 | Fire the bar early, when this fraction of the bar time is left (0 = at bar close). |
| `charge_on_bomb` | bool |  |  | Backtest: top the wallet up automatically after a liquidation and keep running. |
| `take_over_strat` | string |  |  | Live: the strategy that takes over orders the user opened by hand; empty = none. |
| `close_on_stuck` | integer | 20 | >= 0 | Live: close every position when no kline arrived for this many minutes. |
| `stake_amount` | number |  | >= 0 | Default amount per order in base currency; lower priority than stake_pct. |
| `stake_pct` | number |  | >= 0 | Amount per order as a percentage of equity (notional); overrides stake_amount. |
| `max_stake_amt` | number |  | >= 0 | Upper bound of one order amount; effective only when stake_pct is set. |
| `open_vol_rate` | number | 1 | >= 0 | Maximum order quantity as a multiple of the average candle volume when no quantity is given. |
| `min_open_rate` | number | 0.5 | >= 0 | An order is allowed when balance / stake amount is at least this ratio. |
| `bt_reserve_pending_margin` | bool |  |  | Backtest, optional strict mode: submit pending (limit/stop) entries against the balance. A pending entry holds its initial margin and entry fee from the moment it is placed until it fills, is cancelled or expires, and is refused (insufficient_funds_pending) when the free funds minus the other pending entries cannot cover it. Default false: by design pending orders may exceed the available balance (they are only recorded locally and submitted when close to filling; the first to fill wins, the rest are cancelled by StopBars or for lack of funds). Not applied under bt_compat. |
| `bt_volume_cap_pct` | number |  |  | Backtest: cap an entry fill at this percent of the turnover (quote volume) of the bar that fills it; the rest is not filled (a remainder below the lot size is refused as below_lot). 0 (default) = no cap; fills above 5% of a bar's turnover are reported as CAPACITY_VOLUME_PARTICIPATION. Not applied under bt_compat. |
| `bt_liquidation_intrabar` | bool |  |  | Backtest: test the account for liquidation (equity below the maintenance margin, isolated positions below their own) on every bar, matching bar included, with each position valued at the bar's worst price (low for longs, high for shorts, all positions of the same bar time at once), not only at the close. Default on (false tests closes only, so a wick that wipes out the account inside a coarse bar is missed). Not applied under bt_compat. |
| `pending_entry_reserve` | bool |  |  | Entries that are created but not yet filled hold their initial margin and entry fee out of the available balance a strategy sees (default off: only filled positions reduce it). |
| `bt_net_cost` | number | 15 | >= 0 | Backtest order latency in seconds, usable to simulate slippage. |
| `bt_compat` | string |  | `v0.9` | Old-engine equivalence preset: v0.9 reproduces v0.9.7 backtests; it switches on bt_legacy_exit_price, bt_legacy_open_equity, bt_legacy_stability, bt_legacy_tf_score and bt_legacy_date_groups (v0.9.x never rounded exit prices to the tick, counted open entry fees twice in the equity curve, scored stability with a typo, removed the pairs of a fixed pool with a single timeframe by the K-line score and grouped the report Date table by entry time) unless set explicitly. |
| `bt_intrabar_policy` | string |  | `legacy` / `adverse` | How the order of events inside one coarse bar is decided when the bar alone does not tell it: legacy (the synthetic path follows the candle colour, which is only known at the close) or adverse (default; an order that enters inside the bar is stopped out whenever the pessimistic window, by default the 5m bar that holds the entry (bt_intrabar_adverse_tf), reaches its stop-loss, before any take-profit of that window; never applied under bt_compat). |
| `bt_intrabar_adverse_tf` | string |  |  | Resolution of the bt_intrabar_policy: adverse ruling (default 5m): in an order's entry bar (period T) the pessimistic window is the bar of this period that holds the entry (its whole range counts as after the entry), later bars of this period follow their real order. Any valid period, e.g. 1m or 15m; bar or 0 = the whole bar of T. T equal to it: the whole bar; T finer: no adverse ruling (legacy order). Needs stored bars of this period; without them the whole bar is used and the result carries ADVERSE_FALLBACK_WHOLE_BAR. Ignored under legacy policy and bt_compat. |
| `bt_bar_order` | string |  | `hash` / `symbol` | Order of symbols due on the same bar: hash (default, neutral priority hash with bt_bar_order_seed) or symbol (ascending, the pre-level-6 order). |
| `bt_legacy_intrabar` | bool |  |  | Use the pre-v0.4.2 intra-bar price path (older than the v0.9.x default; not part of bt_compat). |
| `bt_legacy_order_metrics` | bool |  |  | Keep the legacy order drawdown statistics when comparing with historical results. |
| `bt_no_kline_download` | bool |  |  | Backtest: forbid implicit kline downloads; strict historical replay additionally needs historical_coverage. |
| `bt_strict` | bool |  |  | Strict backtest mode (replay coverage / compatible wallet semantics). |
| `bt_record_signals` | bool |  |  | Backtest: record every strategy signal in the report. |
| `bt_slippage_bps` | number |  | >= 0 | Backtest: one-sided adverse slippage in basis points on market and stop fills; 0 = off. |
| `bt_funding_apr` | number |  |  | Backtest: approximate funding rate of linear contract positions in percent per year (positive: longs pay, shorts receive); 0 = off. |
| `bt_legacy_exit_price` | bool |  |  | Backtest: book exit fills at the unrounded simulated price like v0.9.x (entries are always rounded to the price tick). |
| `bt_legacy_equity_sampling` | bool |  |  | Backtest equity curve is sampled like v0.9.x: once per bar time, right after the first bar of that time was processed, so the other symbols of the same bar time still carry the previous bar's close and the curve, the daily equity and the drawdown lag by one bar for multi-symbol runs. Default off: the curve is sampled when every bar of the bar time has been processed (marked at that bar time's close). |
| `bt_legacy_open_equity` | bool |  |  | Backtest equity curve values open orders like v0.9.x: wallet balance (entry fees already paid) plus each open order's profit (net of the same entry fee again), so the curve is low by the open orders' entry fees; the bankruptcy check is unchanged. |
| `bt_legacy_stability` | bool |  |  | Report: compute the stability score with the v0.9.x normalisation scale (a typo, 1e5 for 1e-5, that makes the drawdown part meaningless) so it matches v0.9.x results. |
| `bt_legacy_tf_score` | bool |  |  | Remove pairs of a fixed pool by the K-line score even when the policy has a single run timeframe, like v0.9.x (included in bt_compat). |
| `bt_legacy_date_groups` | bool |  |  | Report: group the Date table (dateGrps) by order entry time like v0.9.x instead of by exit time (included in bt_compat). |
| `bt_legacy_approx_funding` | bool |  |  | Restore the unilateral long-only bt_funding_apr charging of earlier versions. |
| `bt_bar_order_seed` | integer |  |  | Salt of the neutral per-bar symbol priority hash used when several symbols are due on the same bar. |
| `bt_gap_bars` | integer |  | >= 0 | Backtest data-gap guard: more than N missing bars between two bars of a symbol force-closes its open orders at the last known price; 0 = off. |
| `bt_delist_penalty_bps` | number |  | >= 0 | Extra adverse basis points on a delist exit, on top of bt_slippage_bps; 0 = off. |
| `bt_fresh_equity` | bool |  |  | Backtest equity curve and bankruptcy check use the open orders profit now (default on); false reproduces the pre-level-12 curve. |
| `bt_gap_min_hours` | number |  | >= 0 | The data hole must also exceed this many hours (default 48). |
| `bt_rules_before_first` | string |  | `relaxed` / `earliest` | Rules applied before the earliest stored rule version of an instrument: relaxed (default; keep tick/lot rounding, drop minimums) or earliest. |
| `bt_rules_floor_notional` | number |  | >= 0 | relaxed only: lower bound of the minimum order value applied before the first version; 0 = none. |
| `bt_rules_floor_qty` | number |  | >= 0 | relaxed only: lower bound of the minimum order quantity applied before the first version; 0 = none. |
| `historical_coverage` | map |  |  | Strict historical replay coverage declaration (see historical_coverage in the reference). |
| `relay_sim_unfinish` | bool |  |  | When trading a new symbol, relay the orders still open at the start time. |
| `ntp_lang_code` | string | none |  | NTP real-time sync: none (default) or zh-CN, zh-HK, zh-TW, ja-JP, ko-KR, zh-SG, global. |
| `show_lang_code` | string | zh-CN | `zh-CN` / `en-US` | Display language: zh-CN or en-US. |
| `report_tag_names` | map |  |  | Names the backtest entry-tag chart shows: entry tag, or strategy:tag, to display name; unlisted tags show as they are. |
| `display_timezone` | string |  |  | Timezone name used to display and parse calendar times; empty = the host timezone. |
| `order_bar_max` | integer | 500 | >= 0 | Maximum number of bars simulated backward when looking for orders open at the start time. |
| `max_open_orders` | integer |  | >= 0 | Global maximum number of open orders; 0 = unlimited. |
| `max_simul_open` | integer |  | >= 0 | Maximum number of orders opened on one bar at the same time. |
| `order_guard` | map |  |  | Live order-submission safety policy of every execution account; zero fields take the defaults. |
| `wallet_amounts` | map |  |  | Wallet balances keyed by currency code: the initial funds of a backtest or dry_run; in prod and test the capital allocated to the bot in each settlement currency (not the account balance; an account takes the amount of its own settlement currency, accounts.&lt;name>.wallet_amounts overrides it per account). |
| `fx_rates` | map |  |  | Fixed conversion rates "FROM/TO": rate (1 FROM = rate TO) for pairs no stored price series covers. |
| `draw_balance_over` | number |  | >= 0 | Backtest: the part of the balance above this value is withdrawn and no longer traded; 0 = off. |
| `fatal_stop` | map |  |  | Global stop-loss: when the loss over a period reaches the limit, entering is forbidden (key: minutes, value: loss rate). |
| `fatal_stop_hours` | integer | 8 | >= 0 | Hours entering stays forbidden after the global stop fired. |
| `timerange` | string |  |  | Alternative to time_start/time_end: START-END; never together with them. |
| `time_start` | string |  |  | Start of the data range; timestamp, date or datetime. |
| `time_end` | string |  |  | End of the data range; defaults to now. |
| `run_timeframes` | list |  |  | Timeframes the robot may run; a strategy picks the smallest fitting one. Lower priority than run_policy. |
| `run_policy` | list |  |  | The strategies to run; several strategies, or several parameter versions of one, can run together. engine selects time_series (default) or factor. |
| `data` | map |  |  | Factor engine data-source overrides. |
| `execution` | map |  |  | Factor engine execution overrides. |
| `strat_perf` | map |  |  | Strategy performance based position-size adjustment. |
| `pairs` | list |  |  | Pairs to trade; their market no longer uses universe/pairlists (unless pairmgr.force_filters). |
| `pairmgr` | map |  |  | Pair manager: refresh schedule and rotation behavior of the selected pairs. |
| `pairlists` | list |  |  | Pair filters applied from top to bottom. |
| `accounts` | map |  |  | Trading accounts keyed by name; one account belongs to one trading venue. |
| `database` | map |  |  | Database connection settings (url, pool size, backend type and QuestDB tuning) used by the data and order storage. |
| `spider_addr` | string | 127.0.0.1:6789 |  | Address of the spider (data crawler) listener. |
| `ingress_workers` | integer |  |  | Workers of the live data ingress; every instrument is processed by one of them, in arrival order (default: number of CPUs, at most 64). |
| `api_server` | map |  |  | API server through which the robot is controlled externally. |
| `rpc_channels` | map |  |  | Notification channels keyed by name (type: telegram, wework, ...). |
| `mail` | map |  |  | SMTP account used to send notification mail to mail-type rpc_channels; ignored unless mail.enable is true. |
| `webhook` | map |  |  | Webhook message settings keyed by message type. |
| `entry_gate` | map |  |  | Startup state of the account entry gate of every execution account (see POST /api/bot/open_gate). |
| `signal_push` | map |  |  | Push filled live order legs to a bansite signal (copy trading); only for live env prod/test. |
| `llm_models` | map |  |  | LLM model definitions (name, extend, api_type, api_key, base_url ...). |
| `ai_advice` | map |  |  | Experimental: a model may pass, shrink or block new entries of a paper account, and a recording of its decisions can be replayed in a backtest. Missing = off. |

#### `markets.<label>`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `profile` | string |  |  | Rule profile (trading calendar, lot, T+N, fee template); defaults to the label when the label is an embedded profile. |
| `venue` | string |  |  | Venue id (banexg registered name); shorthand for data == broker, never together with data/broker. |
| `data` | string |  |  | Venue klines and reference data are read from; must provide klines. |
| `broker` | string |  |  | Venue orders are sent to; empty = research and backtest only. |
| `type` | string |  | `spot` / `margin` / `linear` / `inverse` / `option` | Venue market type; empty = the venue default. It selects the venue instruments and is sent with every request. |
| `asset` | list |  |  | Asset class filter: crypto stock etf index future forex cfd bond; empty = no filter. |
| `kind` | list |  |  | Contract form filter: spot perp future option; empty = no filter. |
| `quote` | list |  |  | Quote currency filter and the preference order when short symbol names expand; empty = no filter. |
| `settle` | list |  |  | Settlement currency filter; empty = no filter. |
| `margin_mode` | string |  |  | Overrides margin_mode (cross \| isolated) for the contracts of this market. |
| `adjust` | string |  | `none` / `pre` / `post` | Price adjustment of the market bars at read time; empty = pre. Bars are always stored raw. |
| `rules` | map |  |  | Rule patches of this market: class for every instrument, symbols per instrument. |
| `options` | map |  |  | Options passed to the venue adapters on top of venues.&lt;id> (proxy, fees, timeouts ...). |
| `roll` | map |  |  | Continuous futures roll settings of this market. |
| `universe` | map |  |  | Instruments of this market for every policy that names no pairs or universe of its own. |

#### `markets.<label>.roll`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `rule` | string |  | `lead` / `calendar` / `venue` | How the roll table is derived: lead (default) trades the contract that leads in volume and open interest, calendar the rank-th nearest unexpired contract, venue the main contract the venue names; empty = lead. |
| `rank` | integer |  | >= 0 | Which contract to follow: 1 = dominant / front contract, 2 = second dominant / second nearest expiry, and so on (0 = 1). |
| `lead_days` | integer |  | >= 0 | Lead rule: trading days another contract must lead in both volume and open interest before the roll switches to it (0 = 1). |
| `expiry_days` | integer |  | >= 0 | 0 = off. N > 0 also rolls to a later contract once the held contract is within N trading days of its expiry. |
| `guard_days` | integer |  |  | Expiry safety net in trading days: a position still open in a contract this many trading days before its expiry or later is closed instead of going to delivery (0 = the default, negative = off). |
| `close_retry_bars` | integer |  |  | How many bars after the roll bar the close of the old contract is retried (0 = 5, negative = no retry). |
| `on_close_fail` | string |  |  | Behavior when closing fails. |

#### `accounts.<name>`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `venue` | string |  |  | Trading venue of the account (a broker of some market); may be omitted when the markets use one trading venue (or market_type picks one). One account drives one venue session: with several trading venues a live or dry_run bot needs one account per venue. |
| `market_type` | string |  | `spot` / `margin` / `linear` / `inverse` / `option` | Market type of the venue session the account trades (spot, margin, linear, inverse, option; the type of markets.&lt;label>.type). Required when the venue trades several market types: one account drives one venue session, so spot and futures of one venue need one account each. Omit it when the venue trades one type. |
| `prod` | map |  |  | Credentials used in the prod environment (env: prod); the account has none in prod when this block is absent. |
| `test` | map |  |  | Credentials used in the test environment (env: test, the exchange testnet); not used in prod and never falls back to prod. |
| `no_trade` | bool |  |  | The account never takes part in bars or sends orders; it only carries credentials for reading data, and is skipped by trading, notifications and API login. |
| `stake_rate` | number |  | >= 0 | Multiple of the billing amount relative to the benchmark amount. |
| `max_stake_amt` | number |  | >= 0 | Maximum amount of a single order. |
| `leverage` | number |  | >= 0 | Leverage of this account, overriding the top-level leverage; 0 = use the top-level value. Only margined (contract) markets use it, and venues with fixed leverage impose their own. |
| `margin_mode` | string |  |  | Overrides the root margin_mode for this account. |
| `position_mode` | string |  |  | Position mode of the exchange account the bot trades in: oneway (default; a hedge account fails the start), hedge (the account must be in hedge mode; long and short lots map to the two sides) or auto (whatever mode the account is in). Switching the account is an explicit action (Dashboard, or tool position-mode with the bot stopped), never automatic; the venue needs no positions and no open orders. |
| `wallet_amounts` | map |  |  | Capital of this account per currency (the amount of the bot's budget allocated to it), overriding the top-level wallet_amounts for the currencies it lists. Required in prod and test when several accounts settle in one currency: the top-level amount is then not split between them. |
| `max_pair` | integer |  | >= 0 | Maximum number of pairs traded at the same time. |
| `max_open_orders` | integer |  | >= 0 | Maximum number of open orders of the account. |
| `rpc_channels` | list |  |  | Notification channels bound to the account. |
| `api_server` | map |  |  | Per-account API server credentials: pwd / pwd_hash and role. |

#### `accounts.<name>.prod / test`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `api_key` | string |  |  | API key of the exchange account; sent to the venue as ApiKey. Most venues require it together with api_secret. |
| `api_secret` | string |  |  | API secret. |
| `password` | string |  |  | Password / passphrase some venues need. |
| `uid` | string |  |  | Account or user id some venues need besides the key (an identifier, not a secret). |
| `token` | string |  |  | Access token for venues that authenticate with a token instead of key and secret; sent to the venue as Token only when set. |
| `extra` | map |  |  | Venue specific account options, passed in CamelCase; every value is treated as a secret. |

#### `database`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `url` | string |  |  | Connection URL (postgres://... for QuestDB PGWire or TimescaleDB). |
| `max_pool_size` | integer |  | >= 0 | Maximum pooled database connections; 0 = max(40, 4 x CPU cores). Values below 30 log a warning because batch downloads can exhaust the pool. |
| `auto_create` | bool |  |  | Create the schema and tables when missing; the database itself must already exist. |
| `migrate` | bool |  |  | Allow schema upgrade steps that delete, drop or rename existing data; without it such a step stops the start-up (see tool db-migrate --plan). |
| `db_type` | string |  | `questdb` / `timescale` | questdb or timescale; when empty it is taken from the port (8812 questdb, 5432 timescale, otherwise QuestDB is assumed). Set it when the port is not one of these two: tool validate-config warns then. Neither value makes banbot install anything. |
| `sid_registry_url` | string |  |  | PostgreSQL registry for QuestDB multi-writer SID allocation. |
| `qdb_mem_pct` | number |  | >= 0, <= 1 | QuestDB memory usage ratio (0..1), default 0.3. |
| `qdb_max_mem_mb` | integer |  | >= 0 | QuestDB maximum memory in MB, default 16384. |
| `ilp_addr` | string |  |  | QuestDB HTTP endpoint for ILP bulk writes (host:port or http(s)://host:port); default &lt;url host>:9000; "off" disables ILP. |

#### `run_policy[]`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `name` | string |  | required | Strategy name, required: a registered strategy, or the factor definition name; several policies may share a name and are then told apart as name, name_2, name_3 in order. |
| `markets` | list |  |  | Market labels the policy runs on; empty = every market. |
| `filters` | list |  |  | Pair filters applied to the instruments the policy selects. |
| `universe` | map |  |  | Universe overriding the one of the policy markets. |
| `run_timeframes` | list |  |  | Timeframes this policy may run. |
| `refine_tf` | any |  |  | Refinement timeframe used to trade a bar on a finer timeframe: a unit-suffixed timeframe such as 5m is used as is; a number or range of ratios such as 3 or 2-4 splits the run timeframe into that many sub-bars; empty = no refinement (1m runs are never refined). |
| `max_pair` | integer |  | >= 0 | Maximum pairs traded by the policy. |
| `max_open` | integer |  | >= 0 | Maximum open orders of the policy. |
| `max_simul_open` | integer |  | >= 0 | Maximum orders opened on one bar. |
| `order_bar_max` | integer |  | >= 0 | Maximum bars simulated backward for open orders at start. |
| `min_tf_score` | number |  |  | Overrides TradeStrat.MinTfScore; 0 keeps every scored pair. |
| `stake_rate` | number |  | >= 0 | Multiple of the order amount for this policy. |
| `dirt` | string |  | `long` / `short` / `any` | Direction restriction: long, short or any (default). |
| `stop_loss` | any |  |  | Default stop loss as a fraction of the entry price, without leverage: a number such as 0.05 or a string such as 5%; must be > 0, and a stop given on an individual order wins. A map is not accepted. |
| `strat_perf` | map |  |  | Performance based sizing for this policy only; takes precedence over the top-level strat_perf. See strat_perf. |
| `pairs` | list |  |  | Pairs this policy trades, such as BTC/USDT; when set the policy ignores the market universe and pairlists and the top-level pairs; empty = fall back to the top-level pairs or the universe. |
| `roll` | string |  | `auto` / `manual` / `close_only` | Position policy at a contract roll: auto (default), manual or close_only. |
| `no_review_apply` | bool |  |  | Opt this policy out of ai_advice.review.apply: its orders are still reviewed and recorded, but no review changes them. |
| `params` | map |  |  | Strategy parameters, name -> number, read by the strategy through its params accessors; names the strategy does not declare are still passed through. |
| `pair_params` | map |  |  | Parameters for one instrument, keyed market@symbol (market is the market label, e.g. spot@BTC/USDT) or the bare symbol; market@symbol wins. A matching entry replaces params entirely for that instrument, it is not merged. |
| `engine` | string |  | `time_series` / `factor` | Engine running the policy: time_series (default), factor, or the name of an engine the running binary registered; any other value is rejected (the key is reserved, strategy parameters go under params). An explicit engine enables id/account/factor keys. |
| `id` | string |  |  | Unique strategy identity (explicit engine only). |
| `account` | string |  |  | Account the policy trades on (explicit engine only). |
| `capital_weight` | number |  | >= 0, <= 1 | Share of the account capital in [0,1], not an alias of stake_rate. Time-series strategies of one account need no engine for it (the unweighted share the rest; a lone strategy without engine ignores it); with a factor policy or an explicit engine every strategy of the account needs one. The sum may not exceed 1 and a time-series weight may not be 0. |
| `<factor keys>` | map | | | factor engine keys of an `engine: factor` policy, written flat beside the strategy fields: `archive`, `chunks`, `snapshot`, `combo`, `portfolio`, `decision`, `research`, `manifest`, `prices`, `funding_source`, `initial_nav`, `max_records`, `definition`, `expressions`, `option_expiry_source`, `terminal_settlement_source`, `pit_min_universe_ratio`, `pit_delist_penalty_bps`, `universe`, `rolling_universe`, `screen` |

#### `pairmgr`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `cron` | string |  |  | Cron expression of the pair refresh. |
| `offset` | integer |  | >= 0 | Offset of the limited selection. |
| `limit` | integer |  | >= 0 | Keep at most this many pairs after offset has been applied to the selected pairs; 0 = no limit. |
| `force_filters` | bool |  |  | Apply the filters to static pairs too. |
| `pos_on_rotation` | string |  |  | hold or close the positions of pairs rotated out. |
| `use_latest` | bool |  |  | Use the latest data when refreshing. |

#### `strat_perf`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `enable` | bool |  |  | Scale the order size of each strategy job by its recent performance score; the policy-level strat_perf wins over the top-level one, and nothing is scaled while either is absent or disabled. |
| `min_od_num` | integer |  |  | Minimum orders before the performance counts (min 5). |
| `max_od_num` | integer |  |  | Maximum orders considered (default 30, min 8). |
| `min_job_num` | integer |  |  | Minimum jobs (default 10, min 7). |
| `mid_weight` | number |  |  | Weight of a middling performer (default 0.3). |
| `bad_weight` | number |  |  | Weight of a poor performer (default 0.15). |

#### `order_guard`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `max_orders` | integer |  |  | Orders sent per account within window_secs before the account halts (default 300; negative disables). |
| `window_secs` | integer |  |  | Sliding window of the rate guard (default 60). |
| `throttle_attempts` | integer |  |  | Sends of an order the venue answers with a rate limit, the first included (default 4). |
| `throttle_base_ms` | integer |  |  | First backoff, doubled per attempt, with jitter (default 250). |
| `throttle_cap_ms` | integer |  |  | Largest single backoff (default 4000). |
| `throttle_total_ms` | integer |  |  | Largest total backoff time per order (default 10000). |
| `protection_retry_secs` | integer |  |  | Hold before a refused stop-loss/take-profit exit fires again (default 60). |
| `protection_attempts` | integer |  |  | Sends of a stop-loss/take-profit exit before it is given up (default 3). |
| `unknown_deadline_secs` | integer |  |  | An order whose outcome stays unknown this long is reported as a typed failure (default 900). |
| `late_fee_cap` | number |  |  | Gate and KuCoin futures state order fees after the fill: the most venue cash may be below the ledger while they are unread, as a fraction of account cash (default 0.002; negative allows nothing). |

#### `entry_gate`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `allow_open` | bool |  |  | false closes new entries at startup (exits, stop-loss, take-profit and reduce-only orders still run); true reopens a closure stored earlier; omitted keeps the stored state. |

#### `signal_push`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `enable` | bool |  |  | Push filled order legs of a real-money live run to bansite signals for copy trading; needs secret, and is never active in backtests or dry_run. |
| `addr` | string |  |  | BanConn address, default www.banbot.site:6788. |
| `api_url` | string |  |  | Base URL of the signal site that issues BanConn keys, default https://www.banbot.site; set it together with addr. |
| `secret` | string |  |  | Signal secret issued by bansite. |
| `accounts` | list |  |  | Only push these accounts; empty = all. |
| `strategies` | list |  |  | Only push these strategies; empty = all. |
| `max_delay_secs` | integer |  | >= 0 | Default max follow delay; 0 = the signal default on bansite. |

#### `mail`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `enable` | bool |  |  | Turn the SMTP mail sender on; when false mail-type notification channels cannot send. |
| `host` | string |  |  | SMTP server host; connects over implicit TLS (not STARTTLS) and verifies the certificate against this name. |
| `port` | integer |  | >= 0 | SMTP server port of the implicit TLS endpoint, typically 465. |
| `username` | string |  |  | SMTP user name. |
| `password` | string |  |  | SMTP password or authorization code for username (PLAIN auth); the username is also the From address. |

#### `api_server`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `enable` | bool |  |  | Enable the API server. |
| `bind_ip` | string |  |  | Bind address; 0.0.0.0 exposes it to the public network. |
| `port` | integer |  | >= 0, <= 65535 | TCP port the API server listens on, joined with bind_ip (bind_ip:port). |
| `jwt_secret_key` | string |  |  | Key used to sign tokens. |
| `CORS_origins` | list |  |  | Origins allowed to access the API (banweb address). |
| `users` | list |  |  | Dashboard / API login users; accounts with api_server credentials are added as users automatically. Each needs pwd_hash (bcrypt, preferred) or pwd (plaintext, logged as a warning); a user without either cannot log in. |
| `mcp` | map |  |  | MCP endpoint and approval settings of the API server; MCP is off unless mcp.enable is true. |
| `allow_unauthenticated_chart_api` | bool |  |  | Allow the chart API without login. |
| `turnstile` | map |  |  | Cloudflare Turnstile on the login endpoint. |
| `pow_captcha` | map |  |  | Built-in proof-of-work login captcha; exclusive with turnstile. |
| `trusted_proxy_header` | string |  |  | Request header carrying the real client IP behind a trusted reverse proxy; empty trusts none. |
| `login_guard` | map |  |  | Login brute-force protection parameters. |

#### `api_server.users[]`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `user` | string |  |  | Login name; also the key that api_server.users entries are matched by. |
| `pwd` | string |  |  | Plaintext login password, compared in constant time; ignored when pwd_hash is set. Prefer pwd_hash. |
| `pwd_hash` | string |  |  | bcrypt password hash. |
| `allow_ips` | list |  |  | Allowed client IPs. |
| `acc_roles` | map |  |  | Role per account. |
| `exp_hours` | number |  | >= 0 | Token expiration in hours (default 168). |
| `mcp_level` | string |  |  | MCP permission level. |

#### Factor engine advanced sections

`data`, `execution`, the execution keys of `accounts.<name>` and the factor keys of a policy are validated against built-in tables (unknown keys, null values, wrong types and out-of-range values are rejected at load time).

| Section | Key | Description |
| --- | --- | --- |
| `data` | `namespace` | Free-form label appended to the storage identity of the historical input (&lt;identity>/namespace/&lt;label>), so runs that share a database can keep separate input and cache identities. |
| `data` | `page_rows` | Rows per logical input page read from storage; defaults to 20000. Not applicable when data.archive drives the run. |
| `data` | `prefetch_rows` | Total rows the background prefetcher may hold ahead of the replay. Omitted: half of max_records (the smallest across storage-driven factors), or page_rows times the stream count when that is 0. |
| `data` | `prefetch_concurrency` | Maximum number of background page reads running at once across all streams; defaults to 4, must stay within 1..32. |
| `data` | `page_bytes` | Byte limit for one decoded input page (0 = no limit). It bounds logical page payload only, not process heap or RSS. |
| `data` | `archive` | Path of a historical archive replayed instead of database storage; relative paths resolve against the file that declares it. Takes effect only when the strategy has no own chunks, and then only max_records, archive and pit_policy may remain in data. |
| `data` | `max_records` | Maximum number of input records a factor replay may retain at once (positive integer); overrides the strategy default of 500000 and also bounds the default prefetch. |
| `data` | `pit_policy` | Point-in-time visibility policy of historical input. Database storage requires static-approximation (latest values, not revision-exact) and rejects strict; an archive accepts available-at or strict. |
| `execution` | `ts_facade` | Removed key: the shared order facade no longer exists and the embedded time-series robot always uses the Hub order manager. Setting it is a config error; delete it. |
| `execution` | `mode` | Replay mode of a factor backtest: events (default) replays order events through the ledger, weights evaluates target weights only; a mixed backtest with a time-series engine requires events. Other listed values are accepted by the schema but not read by the backtest. |
| `execution` | `store` | Path of the SQLite file holding the account ledger of an embedded account (relative to the declaring config file). Unset: &lt;datadir>/execution/ledgers/&lt;env>/&lt;venue>-&lt;type>/&lt;account>/ledger.db; a Hub chooses its own store. |
| `execution` | `history` | Output path for the cold history of a backtest ledger (relative to the declaring config file); only for backtest output, and two accounts may not share one path. |
| `execution` | `sender_lease_dir` | Directory of the sender lease that fences order submission across processes; must be the exact absolute directory any previous sender used. Unset: &lt;datadir>/execution/sender-leases (leases are keyed by account inside it). |
| `execution` | `hub_socket` | Unix socket path of the execution Hub; defaults to &lt;datadir>/execution/hub.sock. The parent directory must not be group or world writable, and the path is limited to about 104 bytes on macOS. |
| `execution` | `live_provider` | Where live orders are executed: empty, banexg or hub go through the Hub (fail-closed when the Hub is missing); a name registered via RegisterFactorLiveBinding selects the embedded execution path. |
| `execution` | `funding_policy` | How perpetual funding is charged in simulation: explicit-zero charges none by choice, venue-rate settles the venue's published rate (dry_run time-series accounts), required-stream and storage take funding from a data stream for factor backtests. A dry_run Hub with the factor engine requires explicit-zero. |
| `execution` | `protection_mode` | Where stop and protection orders live: software keeps them in local monitoring, native_preferred places venue-native conditional orders when the adapter declares support. Omitted: follows order_mode (local gives software, exchange_first gives native_preferred). |
| `execution` | `order_mode` | Order placement policy: local keeps far-from-market limits and dormant special orders internal and only sends marketable remainders to the venue; exchange_first sends exclusive limit orders to the venue without the distance condition. Stops, trailing activation and expiry are never relaxed. |
| `execution` | `near_limit_bps` | Distance in basis points (0..10000) between a limit price and the market within which a limit order is placed on the venue under order_mode local; 0 or omitted means 10 bps. A relative distance, never permission to fill internally outside the limit. |
| `execution` | `paper_fill_model` | Fill assumption of simulated orders: midpoint (default when empty) fills at the mid price, bid-ask crosses the spread, mid-entry-market-exit assumes midpoint limit entries fill and exits cross as market orders. The embedded production time-series robot rejects it. |
| `execution` | `instruments` | Ledger instrument declarations of the account, keyed by positive SID (a number or numeric string); each value is a mapping with the instrument keys. Required for embedded and replay accounts that cannot derive units from market rules. |
| `execution` | `margin_rate` | Collateral rate applied to position notional by risk admission, a decimal fraction in (0, 1] (0.1 = 10%). Required for production and paper accounts; with leverage set, margin_rate must be at least 1/leverage. |
| `execution` | `max_account_margin` | Absolute cap on total account margin, in the settlement currency (decimal). An order that raises margin is rejected once it would exceed this cap or the account equity; reducing orders are not blocked. |
| `execution` | `max_virtual_gross` | Absolute cap on the summed gross notional of all strategies' virtual positions, in the settlement currency (decimal). Orders that raise total gross above it are rejected; reducing orders are not blocked. |
| `execution` | `strategy_gross_limit` | Per-strategy gross notional limit in the settlement currency (decimal), also used as the strategy's maximum notional. Omitted or zero in a storage backtest: initial NAV times leverage. |
| `execution` | `accounts` | Legacy per-account overrides, keyed by account name: each value may set the same execution keys and wins over the global execution value; the root accounts section is the preferred place, and writing the same field in both is a conflict. |
| `account` | `ts_facade` | Removed key: the shared order facade no longer exists and the embedded time-series robot always uses the Hub order manager. Setting it is a config error; delete it. |
| `account` | `mode` | Replay mode of a factor backtest: events (default) replays order events through the ledger, weights evaluates target weights only; a mixed backtest with a time-series engine requires events. Other listed values are accepted by the schema but not read by the backtest. |
| `account` | `store` | Path of the SQLite file holding the account ledger of an embedded account (relative to the declaring config file). Unset: &lt;datadir>/execution/ledgers/&lt;env>/&lt;venue>-&lt;type>/&lt;account>/ledger.db; a Hub chooses its own store. |
| `account` | `history` | Output path for the cold history of a backtest ledger (relative to the declaring config file); only for backtest output, and two accounts may not share one path. |
| `account` | `sender_lease_dir` | Directory of the sender lease that fences order submission across processes; must be the exact absolute directory any previous sender used. Unset: &lt;datadir>/execution/sender-leases (leases are keyed by account inside it). |
| `account` | `hub_socket` | Unix socket path of the execution Hub; defaults to &lt;datadir>/execution/hub.sock. The parent directory must not be group or world writable, and the path is limited to about 104 bytes on macOS. |
| `account` | `live_provider` | Where live orders are executed: empty, banexg or hub go through the Hub (fail-closed when the Hub is missing); a name registered via RegisterFactorLiveBinding selects the embedded execution path. |
| `account` | `funding_policy` | How perpetual funding is charged in simulation: explicit-zero charges none by choice, venue-rate settles the venue's published rate (dry_run time-series accounts), required-stream and storage take funding from a data stream for factor backtests. A dry_run Hub with the factor engine requires explicit-zero. |
| `account` | `protection_mode` | Where stop and protection orders live: software keeps them in local monitoring, native_preferred places venue-native conditional orders when the adapter declares support. Omitted: follows order_mode (local gives software, exchange_first gives native_preferred). |
| `account` | `order_mode` | Order placement policy: local keeps far-from-market limits and dormant special orders internal and only sends marketable remainders to the venue; exchange_first sends exclusive limit orders to the venue without the distance condition. Stops, trailing activation and expiry are never relaxed. |
| `account` | `near_limit_bps` | Distance in basis points (0..10000) between a limit price and the market within which a limit order is placed on the venue under order_mode local; 0 or omitted means 10 bps. A relative distance, never permission to fill internally outside the limit. |
| `account` | `paper_fill_model` | Fill assumption of simulated orders: midpoint (default when empty) fills at the mid price, bid-ask crosses the spread, mid-entry-market-exit assumes midpoint limit entries fill and exits cross as market orders. The embedded production time-series robot rejects it. |
| `account` | `instruments` | Ledger instrument declarations of the account, keyed by positive SID (a number or numeric string); each value is a mapping with the instrument keys. Required for embedded and replay accounts that cannot derive units from market rules. |
| `account` | `margin_rate` | Collateral rate applied to position notional by risk admission, a decimal fraction in (0, 1] (0.1 = 10%). Required for production and paper accounts; with leverage set, margin_rate must be at least 1/leverage. |
| `account` | `max_account_margin` | Absolute cap on total account margin, in the settlement currency (decimal). An order that raises margin is rejected once it would exceed this cap or the account equity; reducing orders are not blocked. |
| `account` | `max_virtual_gross` | Absolute cap on the summed gross notional of all strategies' virtual positions, in the settlement currency (decimal). Orders that raise total gross above it are rejected; reducing orders are not blocked. |
| `account` | `strategy_gross_limit` | Per-strategy gross notional limit in the settlement currency (decimal), also used as the strategy's maximum notional. Omitted or zero in a storage backtest: initial NAV times leverage. |
| `instrument` | `id` | Canonical instrument identity (nonempty, no surrounding spaces) used by lots, orders and plans; must be unique among the account's instruments and must not equal an option's underlying. |
| `instrument` | `version` | Canonical version label of the descriptor (nonempty, no surrounding spaces); a change of rules is a new version, and stored lots keep the version they were opened with. |
| `instrument` | `valuation` | Valuation model: linear_perpetual and linear_future settle price difference times contract size, inverse_perpetual and inverse_future settle in the base currency (1/entry - 1/exit), spot exchanges full value for cash, cash_european_option pays an option payoff at expiry (needs option). |
| `instrument` | `option` | Option terms (underlying id, call or put, strike, expiry, stress bound, exercise style, delivery); required for valuation cash_european_option and rejected for any other valuation. |
| `instrument` | `bond` | Bond terms (face value, annual coupon rate, coupon frequency, issue and maturity time, day count, quantity unit, quote mode); only valid with valuation spot. |
| `instrument` | `settlement_currency` | Currency in which this instrument's profit, fees and margin are settled (nonempty, no surrounding spaces). |
| `instrument` | `quantity_step` | Smallest tradable quantity increment (positive decimal); the ledger counts quantity in whole steps, so notional = steps x quantity_step x contract_size x price. |
| `instrument` | `contract_size` | Value of one ledger quantity unit (positive decimal), the multiplier in notional and profit calculation. Crypto spot and linear contracts count base units, so it is 1 (not the venue's contract size, also on OKX, Gate and the like); inverse contracts take the quote-currency face value per contract; lot-quoted futures and CFDs the underlying units per lot. |
| `instrument` | `price_tick` | Minimum price increment (positive decimal) the instrument's prices are quoted in. |
| `instrument` | `money_scale` | Decimal places (0..18) that money amounts are rounded to; it matters where results are not finite decimals, such as inverse contract notional (rounded half-up). |
| `instrument` | `min_steps` | Minimum order size in quantity steps (nonnegative integer); smaller orders are rejected. Ignored when dated rule versions are attached, then the rule set of that time applies. |
| `instrument` | `min_notional` | Minimum order notional in the settlement currency (nonnegative decimal); smaller orders are rejected as below minimum notional. Ignored when a rule set is attached. |
| `instrument` | `expiry_ms` | Last trading time of a dated contract as a Unix timestamp in milliseconds; 0 or omitted means no expiry or unknown. |
| `instrument` | `calendar` | Name of the trading calendar whose day rolls age this instrument's positions (today to yesterday) and release sell locks and unsettled cash; empty uses the account's default calendar. |
| `factor` | `archive` | Path of one immutable archive file replayed as the only input chunk (relative to the declaring config file, confined to the data directory). Shorthand for a single entry of chunks; when set, data.archive is ignored for this policy. |
| `factor` | `chunks` | List of archive replay ranges, each {path, from, to}. Ranges must be strictly ordered and must not overlap; omit the key to read from the database instead. |
| `factor` | `snapshot` | Declares the lineage of the input data (universe, SID map, schemas, source versions, visibility). For an archive run missing parts are derived by scanning the file; for database storage the engine fills them. |
| `factor` | `combo` | How the expression output columns are merged into one score per asset. A non-empty method here replaces expressions.combine entirely; omitted, the expressions.combine setting (default equal weights) applies. |
| `factor` | `portfolio` | Turns scores into target positions: builder, long/short size, notional, rebalance, selection, holding, transition and allocation rules. Its keys are listed under the portfolio section. |
| `factor` | `decision` | Decision cadence and fill window: grid interval and delay, order latency and expiry, pending bound, and source-event decisions. Defaults come from run_timeframes. |
| `factor` | `research` | Research output settings: forward-return labels, how long to wait for a label to mature, and whether per-decision panel rows are written. |
| `factor` | `manifest` | Reproducibility manifest that identifies the run: currency, code revision, parameters and costs. Plan hash, universe version, visibility policy and latency assumption are overwritten by the engine at run time. |
| `factor` | `prices` | Price stream {source, timeframe, field} that supplies mark and fill quotes. Omitted, a database run uses 1m close for events mode and the decision-timeframe close otherwise; an archive run uses the tick stream when present. |
| `factor` | `funding_source` | Name of the data source that carries funding-rate records. Required when the funding policy is required-stream or storage; defaults to the built-in funding_rate source for database runs and to a source named funding in an archive. |
| `factor` | `initial_nav` | Starting net asset value of the strategy, in the manifest currency. Defaults to wallet_amounts of that currency, else 10000; scaled by capital_weight when one is set. |
| `factor` | `max_records` | Upper bound on input records a replay keeps in memory (positive integer, default 500000). data.max_records, when set, overrides it. |
| `factor` | `definition` | Name of a registered Go factor definition to run. Mutually exclusive with expressions; defaults to the policy name when neither is given, and is ignored for expression strategies. |
| `factor` | `expressions` | Inline factor formulas: timeframe, data bindings, parameters, intermediate lets, named outputs and the combine rule. Mutually exclusive with a Go definition; its timeframe must equal run_timeframes. |
| `factor` | `option_expiry_source` | Name of the data source whose records settle option expiries. Only valid for events-mode replay with paper accounting; the source must differ from the price and funding sources, and live trading rejects it. |
| `factor` | `terminal_settlement_source` | Name of the data source whose records settle instruments at final delivery. Only valid for events or weights replay; must differ from the price, funding and option-expiry sources, and live trading rejects it. |
| `factor` | `pit_min_universe_ratio` | Weights-mode point-in-time guard: instruments without input at a decision are dropped and the decision goes on while at least this share of the last accepted universe survives. 0 means 0.5 (and at least 2 names), a negative value disables the reduction, values above 1 are rejected. |
| `factor` | `pit_delist_penalty_bps` | Extra adverse cost in basis points of notional charged when a held instrument drops out of the point-in-time universe and is closed at its last mark; refunded if its data later resumes. 0 means 100, a negative value turns it off. |
| `factor` | `universe` | Rolling liquidity universe: re-ranks the pairs candidate list by visible trading value at each reconstitution and trades only the top names. Cannot be combined with rolling_universe; can also be set under portfolio. |
| `factor` | `rolling_universe` | Alias of universe, with identical keys and behavior. Setting both universe and rolling_universe is an error. |
| `factor` | `screen` | Stock-selection funnel applied at every decision: steps filter the candidates one after another, then rank and top keep the best N. Written in the same expression language as expressions; narrows the investable and tradable set to the selected instruments. |
| `expressions` | `schema_version` | Version of the expression spec format. Must be 1; any other value fails compilation. |
| `expressions` | `timeframe` | Decision timeframe of the formulas (for example 1h). Must equal the strategy's run_timeframes; filled from it when omitted. |
| `expressions` | `bindings` | Map of alias to data binding. Formulas read a raw field as field(alias, name), so each alias names a source, timeframe and sampling rule. |
| `expressions` | `params` | Named finite numbers that formulas reference as param.name, so a tunable constant lives in one place. |
| `expressions` | `lets` | Named intermediate formulas that outputs and other lets can reference. Every let is validated even if unused, but only those reachable from outputs are computed. |
| `expressions` | `outputs` | Map of output column name to formula text; at least one is required. Each output is a score column that combine merges into the final per-asset score. |
| `expressions` | `combine` | Merges the output columns into one score. Same keys as combo; when columns is omitted every non-reserved output is used, and when method is omitted equal weights apply. |
| `binding` | `source` | Data source the alias reads, for example kline or funding_rate. Required and non-blank. |
| `binding` | `timeframe` | Native timeframe of the source rows (for example 1h, 1d, or event for non-periodic sources). Required; if it differs from the decision timeframe, sampling must be asof. |
| `binding` | `sampling` | How source rows meet the decision grid. Omitted or source-events reads the row of the current event and needs the same timeframe as the decision; asof and asof-latest are equivalent and take the latest visible row no older than max_age_ms. |
| `binding` | `max_age_ms` | Maximum age in milliseconds of an as-of observation before the stream becomes invalid. Must be positive for asof sampling and 0 for source-events. |
| `decision` | `interval_ms` | Length of one decision grid step in milliseconds. Defaults to the run_timeframes bar length and must stay positive; with expressions it must equal the expressions timeframe. |
| `decision` | `delay_ms` | Milliseconds between the grid time and the moment the decision is made; data stays visible only up to that cutoff. 0 (default) decides at the grid; must be 0 with source_event_decisions. |
| `decision` | `latency_ms` | Delay in milliseconds between a decision and the first quote it can fill at. Must be positive, default 1. |
| `decision` | `expiry_ms` | Milliseconds after the decision during which a target can still fill; fills use quotes between latency_ms and expiry_ms. Must exceed latency_ms, default 60000. |
| `decision` | `max_pending` | Maximum number of label evaluations awaiting their ending quote at once (positive, default 64). Exceeding it aborts the replay. |
| `decision` | `source_event_decisions` | true makes decisions fire when a closed bar of decision.source/timeframe is published instead of on a fixed clock grid. Needs both decision.source and timeframe, zero delay_ms, and is rejected for live trading. |
| `decision` | `source` | Data source whose closed bars clock the decisions. Allowed and required only when source_event_decisions is true. |
| `decision` | `timeframe` | Timeframe of the clock source whose closed bars trigger decisions. Allowed and required only when source_event_decisions is true. |
| `prices` | `source` | Data source that provides prices, for example kline or tick. Required in the final price stream; filled from the run when omitted. |
| `prices` | `timeframe` | Timeframe of the price stream (for example 1m, or event for tick). Events mode and live trading accept only event or 1m. A coarse stream makes fills land on the next bar, usually past the expiry window. |
| `prices` | `field` | Field read from each price row as the quote value, for example close for klines or price for ticks. Required in the final price stream. |
| `combo` | `method` | Weighting scheme across columns. equal averages them, fixed uses weights as given, history-* weight by matured historical IC / rank IC / ICIR / EWMA from the label. Live trading accepts only equal and fixed. |
| `combo` | `columns` | Output columns to combine. For expressions, defaults to every output that is not a reserved portfolio column; each name must be an existing output with no repeats. |
| `combo` | `weights` | Column name to weight map. Required for every column with method fixed and for the fixed fallback; fixed weights are used as written and are not normalized. |
| `combo` | `min_samples` | History methods: minimum number of matured IC cross sections a column needs before it gets a weight (0 or 1 both mean 1). Columns below it are skipped. |
| `combo` | `min_pairs` | History methods: minimum number of valid assets a cross section needs to count as an IC sample (effective minimum is 2). Smaller cross sections are ignored. |
| `combo` | `min_confidence` | History methods: minimum \|mean IC\| / standard error (a t-like statistic, non-negative) a column must reach to keep its weight. 0 disables the check. |
| `combo` | `decay` | Smoothing factor alpha in [0, 1] of history-ewma, applied to each new IC sample. 0 means 0.2; ignored by other methods. |
| `combo` | `direction` | History methods: signed (default) lets negatively predictive columns carry negative weight; positive clamps negative weights to 0. |
| `combo` | `fallback` | What a history method does when no column has enough qualified history: equal (default) uses equal weights, fixed uses weights, error aborts. A diagnostic is emitted when a fallback applies. |
| `combo` | `label` | Name of the declared research label whose matured returns feed the IC history. Omitted with several labels, the shortest horizon is used (ties by name); it must be a declared label. |
| `portfolio` | `builder` | Name of a registered portfolio builder that produces the ideal weights; omitted means the built-in top-bottom-k-v1 (top/bottom K by score) or, when sub-blocks/policy are set, the lifecycle policy. |
| `portfolio` | `k` | Positions per side (an integer count, default 10 in the entry config). Used by top-bottom-k-v1, and as long_k/short_k of the lifecycle policy when no selection block is given; must be positive for those paths. |
| `portfolio` | `long_notional` | Long side budget as a fraction of the strategy NAV (default 0.5). The sum of long and short budgets must be positive; 0 disables the long side. |
| `portfolio` | `short_notional` | Short side budget as a fraction of the strategy NAV (default 0.5). 0 disables the short side. |
| `portfolio` | `long_min_score` | Absolute score gate for longs: only assets with score >= this value qualify. Omitted means no gate; an explicit 0 is a real gate. Overridden by selection.long_min_score. |
| `portfolio` | `short_max_score` | Absolute score gate for shorts: only assets with score &lt;= this value qualify. Omitted means no gate; an explicit 0 is a real gate. Overridden by selection.short_max_score. |
| `portfolio` | `unfilled_slot_policy` | What happens when gates leave slots unfilled: cash gives each chosen asset budget/K and keeps the rest in cash; rescale spreads the side budget over the chosen assets (still limited by asset_cap). Overridden by selection.unfilled_slot_policy. |
| `portfolio` | `asset_cap` | Maximum absolute weight of a single asset as a NAV fraction; 0 disables. Copied to allocation.asset_cap when that is unset. |
| `portfolio` | `drift_threshold` | Drift buffer in [0,1) as a NAV fraction: a held position whose weight is within this distance of the new target keeps its exact quantity instead of trading. 0 disables; rebalance/allocation drift_threshold take precedence. |
| `portfolio` | `mode` | How a target replaces the previous one: full (default) treats assets absent from the new target as zero weight; patch only changes the assets it lists and leaves the others as they are. |
| `portfolio` | `policy` | Portfolio policy name. lifecycle-v1 is the built-in policy (selection, allocation, holding, transition, constraints); it is implied when rebalance/selection/holding/transition/allocation blocks are set and no policy_params. Any other name is a custom registered policy. |
| `portfolio` | `policy_params` | Free-form parameters passed verbatim to a custom policy; requires an explicit policy name and must be valid JSON-compatible values with finite numbers. Not used by lifecycle-v1. |
| `portfolio` | `rebalance` | Rebalance schedule block of the lifecycle policy (see rebalance keys); omitted means every bar. |
| `portfolio` | `selection` | Selection block of the lifecycle policy: how many assets per side, score gates, retention and grouping (see selection keys). |
| `portfolio` | `holding` | Holding rules block: minimum/maximum holding period, stops, adoption of existing positions and cooldown (see holding keys). |
| `portfolio` | `transition` | Transition block: how deselected assets exit and how weights move toward a new target (see transition keys); omitted means direct. |
| `portfolio` | `allocation` | Allocation block: how each side's budget is split among chosen assets, plus portfolio constraints (see allocation keys); omitted means equal weight. |
| `portfolio` | `universe` | Rolling liquidity universe reconstitution (mode, top_n, lookback, schedule, always_include); cannot be combined with rolling_universe. |
| `portfolio` | `rolling_universe` | Alias of universe in this block; setting both is an error. |
| `rebalance` | `every_bars` | Rebalance every N base decision bars (N >= 1). Mutually exclusive with duration and calendar; when none of the three is set it defaults to 1. |
| `rebalance` | `anchor` | Epoch anchor of the bar/duration schedule in Unix milliseconds (default 0). Rounds are counted from it, so the same anchor reproduces the same rebalance grid regardless of data start; not allowed with calendar. |
| `rebalance` | `phase` | Offset of the schedule in bars (0 &lt;= phase &lt; every_bars, default 0), shifting which bar of each interval is the rebalance bar; not allowed with calendar. |
| `rebalance` | `duration` | Rebalance interval as a positive Go duration string such as 4h or 90m, measured on the anchor grid. Mutually exclusive with every_bars and calendar. |
| `rebalance` | `calendar` | Civil-calendar schedule: daily, weekly (ISO week) or monthly; rebalances on the first bar of each new day/week/month in timezone. Requires calendar_version; mutually exclusive with every_bars and duration. |
| `rebalance` | `calendar_version` | Required version label of the calendar definition when calendar is set. It is only recorded in the policy identity (no effect on timing): change it to mark a new calendar rule set. |
| `rebalance` | `timezone` | IANA timezone used to cut days/weeks/months for calendar schedules (default UTC); only meaningful with calendar. |
| `rebalance` | `drift_threshold` | Drift buffer in [0,1) as a NAV fraction: a same-direction held position within this distance of its target keeps its exact quantity. 0 disables; must equal allocation.drift_threshold when both are set. |
| `selection` | `long_k` | Number of long positions (integer >= 0). Mutually exclusive with long_quantile; falls back to portfolio.k when the whole selection block is absent. |
| `selection` | `short_k` | Number of short positions (integer >= 0). Mutually exclusive with short_quantile. |
| `selection` | `long_quantile` | Long side as a fraction in (0,1] of the valid scored assets (rounded up); replaces long_k and cannot be combined with it. |
| `selection` | `short_quantile` | Short side as a fraction in (0,1] of the valid scored assets (rounded up); replaces short_k and cannot be combined with it. |
| `selection` | `long_min_score` | Absolute score gate for longs: candidates with score below it are not chosen. Omitted means no gate; an explicit 0 is a real gate. Retained incumbents must also pass it. |
| `selection` | `short_max_score` | Absolute score gate for shorts: candidates with score above it are not chosen. Omitted means no gate; an explicit 0 is a real gate. Retained incumbents must also pass it. |
| `selection` | `unfilled_slot_policy` | Sizing when fewer assets than slots are chosen: cash divides the side budget by the requested count and keeps the unused part in cash; rescale divides by the chosen count so the side is fully invested. Omitted means cash if a score gate is set, otherwise rescale. |
| `selection` | `retain_rank` | Hysteresis in ranks (integer, 0 = off): a held asset still ranked within the top retain_rank of its side stays selected even if it fell out of the top K; retained incumbents take slots from the weakest new picks. |
| `selection` | `dropout` | Limits turnover (integer, 0 = off): of the held assets that fell out of the selection, only the dropout weakest are actually dropped per round; the rest keep their last weight. |
| `selection` | `group_quota` | Map from group name to the maximum number of chosen assets of that group per side; needs visible group labels for the assets. |
| `selection` | `missing_scores` | Behavior when fewer valid scores exist than slots: skip (default) skips this selection and keeps existing positions; shrink selects fewer assets; cash targets all cash. |
| `holding` | `min_bars` | Minimum holding in decision bars: a deselected asset is kept until it has been held this long (stops and forced exits still apply). Not combinable with min_duration; with cohort transition it must not exceed period_bars. |
| `holding` | `max_bars` | Maximum holding in decision bars: an asset held this long is force-exited (and enters cooldown). Not combinable with max_duration; must be >= min_bars. |
| `holding` | `min_duration` | Minimum holding as a positive Go duration string (such as 24h); same role as min_bars in wall-clock time. Not combinable with min_bars or cohort transition. |
| `holding` | `max_duration` | Maximum holding as a positive Go duration string (such as 72h); same role as max_bars in wall-clock time. Not combinable with max_bars; must be >= min_duration. |
| `holding` | `stop_loss_pct` | Stop loss as a price fraction in [0,1) from the entry price (0.05 = 5%, default 0 = off); triggers a forced exit and cooldown. |
| `holding` | `trailing_stop_pct` | Trailing stop as a price fraction in [0,1) from the most favorable price since entry (0.05 = 5%, default 0 = off); triggers a forced exit and cooldown. |
| `holding` | `by_asset` | Per-asset overrides of the holding rules, keyed by asset name; each entry accepts min_bars, max_bars, min_duration, max_duration, stop_loss_pct, trailing_stop_pct, and an explicit 0 overrides the base value. |
| `holding` | `adopt` | How to treat positions found at start whose fill time is unknown: adopt counts them as opened now; reject (default) fails when min/max holding rules need an age for them. |
| `holding` | `cooldown_bars` | Bars an asset is barred from re-entry after a forced exit (stop, risk, maximum holding), as an integer >= 0 (default 0 = may re-enter on the next round). |
| `holding_asset` | `min_bars` | Per-asset minimum holding in bars; overrides the base value (and clears the base min_duration for this asset); explicit 0 turns it off. Not combinable with min_duration in the same entry. |
| `holding_asset` | `max_bars` | Per-asset maximum holding in bars; overrides the base value (and clears the base max_duration for this asset); explicit 0 turns it off. Not combinable with max_duration in the same entry. |
| `holding_asset` | `min_duration` | Per-asset minimum holding as a Go duration string; overrides the base value (and clears the base min_bars for this asset). |
| `holding_asset` | `max_duration` | Per-asset maximum holding as a Go duration string; overrides the base value (and clears the base max_bars for this asset). |
| `holding_asset` | `stop_loss_pct` | Per-asset stop loss as a price fraction in [0,1) from entry; overrides the base value, explicit 0 turns it off for this asset. |
| `holding_asset` | `trailing_stop_pct` | Per-asset trailing stop as a price fraction in [0,1) from the best price since entry; overrides the base value, explicit 0 turns it off for this asset. |
| `transition` | `mode` | How selections change: direct (default) flattens a deselected asset at once; linear-exit and geometric scale it out over several rounds; target-step moves every weight a fraction alpha toward the target each round; cohort splits the book into staggered batches that each live period_bars. |
| `transition` | `exit_steps` | Number of rounds a deselected asset takes to reach zero (integer > 0, required) in linear-exit mode, shrinking by 1/steps of the anchor each round; other modes reject it. |
| `transition` | `basis` | What the exit schedule scales (required for linear-exit and geometric): quantity scales the held units from the exit anchor; weight scales the NAV-fraction weight. Not allowed in other modes. |
| `transition` | `period_bars` | Cohort lifetime in decision bars, required in cohort mode and an integer multiple of rebalance.every_bars; the book is split into period_bars/every_bars batches (at most 1024). |
| `transition` | `startup` | Cohort start: gradual (default) opens one batch per rebalance until the book is full; seed-all opens all batches at once from the current ranking, staggering their expiry. Cohort mode only. |
| `transition` | `sizing` | Cohort sizing: entry-nav (default) fixes each batch's quantity from the NAV at entry; current-nav resizes live batches to their weight times the current NAV on each valid rebalance. Cohort mode only. |
| `transition` | `on_reselect` | What happens when an asset that is exiting is selected again (exit modes only, default restore): restore cancels the exit; resume pauses the exit at the current size; finish and new-cohort keep exiting it and ignore the reselection this round. |
| `transition` | `ratio` | Geometric mode only (required, in (0,1)): the asset keeps ratio^step of its anchor each round, e.g. 0.5 halves it every round. |
| `transition` | `final_threshold` | Geometric mode only (required, in (0,1)): once the remaining fraction of the anchor falls to this value or below, the position is closed completely. |
| `transition` | `alpha` | Target-step mode only (required, in (0,1]): each rebalance moves a weight this fraction of the way from its previous value to the target; 1 equals direct. |
| `transition` | `entry_window_bars` | Cohort mode only: bars after a batch is created during which its entry may keep filling toward the planned quantity (default every_bars); afterwards the batch holds what filled. |
| `transition` | `by_asset` | Per-asset overrides of exit_steps (linear-exit) or ratio (geometric), keyed by asset name; not allowed in other modes. |
| `transition_asset` | `exit_steps` | Per-asset exit_steps for linear-exit mode (integer > 0 overrides the base; 0 keeps it); invalid in other modes. |
| `transition_asset` | `ratio` | Per-asset ratio for geometric mode, in (0,1) (0 keeps the base value); invalid in other modes. |
| `allocation` | `method` | How a side budget is split among chosen assets (default equal): equal; score weights by \|score\|; fixed-notional gives each asset fixed_notional capped by an equal split; inverse-volatility weights by 1/volatility; vol-target caps each asset's risk contribution at vol_target; erc (alias risk-parity), hrp, min-variance, mean-variance use the covariance of recent returns. |
| `allocation` | `volatility_column` | Name of the factor output column holding per-asset volatility for inverse-volatility/vol-target (default volatility); must be positive and finite to be used. |
| `allocation` | `beta_column` | Name of the factor output column holding per-asset beta used by beta_cap (default beta); required to be finite for held assets when beta_cap is set. |
| `allocation` | `risk_window` | Number of decision-bar return observations used to estimate the covariance for erc/hrp/min-variance/mean-variance (default 20, integer 2..10000); with fewer observations the method falls back to inverse-volatility or equal weights. |
| `allocation` | `shrinkage` | Covariance shrinkage intensity in [0,1] (default 0): 0 uses the sample covariance, larger values shrink off-diagonal terms toward zero. |
| `allocation` | `risk_aversion` | Risk-aversion coefficient of mean-variance (> 0, default 1); only allowed with method mean-variance. |
| `allocation` | `reserve_ratio` | Share of every side budget kept in cash, in [0,1) (default 0): the effective budget is long/short_notional * (1 - reserve_ratio). |
| `allocation` | `fixed_notional` | Per-asset notional in the strategy budget currency, required (> 0) and only allowed with method fixed-notional; the weight is fixed_notional / NAV, capped by the equal split of the side budget. |
| `allocation` | `vol_target` | Risk target required (> 0) and only allowed with method vol-target, in the same unit as the volatility column: each asset's weight is capped at vol_target / (volatility * number of assets). |
| `allocation` | `asset_cap` | Maximum absolute weight of one asset as a NAV fraction (0 = off); enforced when sizing and again as a portfolio constraint by scaling the asset down. |
| `allocation` | `group_caps` | Map from group name to the maximum total absolute weight (NAV fraction) of that group; every held asset must have a visible group, and over-limit groups are scaled down. |
| `allocation` | `turnover_limit` | Maximum one-way turnover per rebalance as a NAV fraction (half of the L1 weight change, 0 = off); ordinary moves are interpolated toward the previous weights, forced exits are exempt and risk caps still win. |
| `allocation` | `drift_threshold` | Drift buffer in [0,1) as a NAV fraction: held positions within this distance of the target keep their exact quantity. 0 = off; takes precedence over rebalance.drift_threshold and must equal it when both are set. |
| `allocation` | `net_cap` | Maximum absolute net exposure (long minus short weights) as a NAV fraction, 0 = off; all weights are scaled down proportionally when exceeded. |
| `allocation` | `beta_cap` | Maximum absolute portfolio beta (sum of weight * beta, 0 = off); needs a finite beta for every held asset and scales all weights down proportionally when exceeded. |
| `research` | `labels` | List of forward-return label specs {name, kind, horizon, overlapping, periods_per_year}. Omitted, one executable-return label per decision interval is used; an empty list is allowed only without research mode or history combos. |
| `research` | `label_wait_ms` | Extra milliseconds to wait past a label's horizon for its ending quote before the label is given up as unresolved. Non-negative, default 0. |
| `research` | `panel` | all (default) writes one panel row per instrument and column at every decision; none writes no panel rows. Events, summary and ledger numbers are unaffected. |
| `research` | `quantiles` | Number of factor-value buckets of the evaluation, 2 to 50, default 5. Changes only the evaluation report, not the strategy. |
| `research` | `lags` | Execution delays to scan, as a list of positive integers counted in decisions (sorted and deduplicated on load, at most 32 values, each at most 1000). Each lag measures the factor value that many decisions old against the current label. Empty (default) keeps no frames. |
| `research` | `group` | Mapping {source, field} naming the DataSeries field that holds each instrument's group (sector, board...), bound like group.demean(x, "source", "field") and read as of every decision. NULL or missing means no group. Default none. |
| `research_group` | `source` | Data source of the group field, for example the source that carries industry labels. Required; it is subscribed for every instrument at the decision timeframe and read as of each decision. |
| `research_group` | `field` | Field of that source that names the group; strings, integers and other scalars are kept readable, NULL is no group. Required. |
| `snapshot` | `grid_time` | Logical decision grid time in epoch milliseconds. Overwritten by the engine at every decision, so a configured value has no effect on a run. |
| `snapshot` | `decision_time` | Visibility cutoff of a snapshot in epoch milliseconds. Overwritten by the engine at every decision, so a configured value has no effect on a run. |
| `snapshot` | `replay_time` | Any non-zero value makes visibility also require the local ingest time of each row to be within the cutoff (replay what the system actually knew); the value itself is replaced by the decision time. 0 (default) ignores ingest time. |
| `snapshot` | `universe` | Asset pools of the run (investable, reference, tradable, evaluation, tracked) with a version label. For an archive run omitted pools default to every SID found in the file. |
| `snapshot` | `sid_map` | Map of SID to stable symbol name; every SID in the pools needs an entry. Missing entries of an archive are derived from its records. |
| `snapshot` | `schemas` | Map of source name to schema hash; rows of a source without a declared schema are rejected. Derived from archive field types when omitted. |
| `snapshot` | `source_versions` | Map of source name to expected data version; a row carrying a different version is rejected. Derived from the archive when omitted. |
| `snapshot` | `adjustment_version` | Label of the price adjustment applied to the data, recorded in the manifest lineage. Defaults to raw (unadjusted). |
| `snapshot` | `visibility_policy` | Point-in-time rule deciding which row revisions are visible. Defaults to available-at for an archive; database storage takes it from data.pit_policy. |
| `snapshot_universe` | `version` | Identifier of this universe, required for a snapshot and recorded in the manifest. An archive run without one gets archive-static. |
| `snapshot_universe` | `investable` | SIDs the strategy may hold; the pool targets are built from and the one reduced when data goes missing. Each must exist in sid_map. |
| `snapshot_universe` | `reference` | SIDs used as the population for cross-sectional statistics (ranks, z-scores). May include assets that are not investable, such as a benchmark. |
| `snapshot_universe` | `tradable` | SIDs that can be traded on the execution side. The production assembly sets it equal to investable. |
| `snapshot_universe` | `evaluation` | SIDs scored by research labels and IC evaluation, and written to the panel. The production assembly sets it equal to investable. |
| `snapshot_universe` | `tracked` | SIDs whose quotes are followed for position monitoring even when not investable. Each needs a sid_map entry. |
| `snapshot_universe` | `static` | true marks the membership as fixed, which the manifest flags as a survivorship-bias risk; it is ignored once a rolling universe is enabled. |
| `screen` | `steps` | Ordered filter steps (at most 32). Each step keeps the instruments whose expression value is valid and greater than 0; instruments without a valid value are dropped and counted as invalid. |
| `screen` | `rank` | Ranking applied after the steps; must be set together with top. |
| `screen` | `top` | Number of instruments kept after ranking; must be set together with rank. |
| `screen` | `detail` | true also writes the instrument list remaining after each step into the screen-funnel diagnostic of every decision; false (default) writes only the counts. |
| `screen_step` | `name` | Step name, [a-z][a-z0-9_]* with at most 32 characters; rank is reserved and the name must not collide with an expressions output. The step is compiled as the column screen_&lt;name>. |
| `screen_step` | `expr` | Condition expression of the step; an instrument passes when the value is valid and greater than 0. |
| `screen_rank` | `expr` | Expression whose value ranks the instruments that passed all steps; compiled as the column screen_rank. |
| `screen_rank` | `order` | Ranking direction: desc (default when empty) keeps the largest values, asc the smallest. |
| `universe` | `mode` | rolling_liquid_top (alias liquid_top) ranks candidates by trailing quote volume and keeps the top_n; members (alias index_members) takes every eligible member of group without ranking; static turns the rolling universe off. Left empty, a config with top_n counts as rolling_liquid_top and one with only group or exclude_groups as members. |
| `universe` | `top_n` | Number of names kept at each reconstitution, 1 to 10000. Required for rolling_liquid_top; must not be set with static. |
| `universe` | `lookback_days` | Trailing window in days over which trading value is summed (the quote field, falling back to close times volume). Default 30; mutually exclusive with lookback_bars. |
| `universe` | `lookback_bars` | Same trailing window counted in decision-timeframe bars instead of days. Mutually exclusive with lookback_days. |
| `universe` | `min_listing_days` | Minimum visible listing span in days before a candidate may enter. Default 14, -1 disables; mutually exclusive with min_age_bars. |
| `universe` | `min_age_bars` | Same minimum listing span counted in decision-timeframe bars. -1 disables; mutually exclusive with min_listing_days. |
| `universe` | `reconstitute_days` | Days between universe re-rankings. Default 30 when no reconstitution key is set; exactly one of reconstitute_days, reconstitute_bars and schedule may be given. |
| `universe` | `reconstitute_bars` | Re-ranking interval counted in decision-timeframe bars. Exclusive with reconstitute_days and schedule. |
| `universe` | `schedule` | Re-rank on calendar boundaries instead of a fixed interval: daily, weekly (ISO week) or monthly, all in UTC. Exclusive with reconstitute_days and reconstitute_bars. |
| `universe` | `always_include` | Symbols that stay in the universe regardless of rank, written as full symbols or bare bases such as BTC. Blank entries are rejected, duplicates are dropped. |
| `universe` | `group` | Membership group id (for example index:000300.SH) the universe is restricted to, read point-in-time at every decision grid. Required (or exclude_groups) for members; with rolling_liquid_top it ranks only inside the group; not allowed with static. |
| `universe` | `exclude_groups` | Membership groups whose members are removed from the universe (for example flag:risk_warning), read point-in-time at every decision grid. Blank entries are ignored, duplicates dropped; not allowed with static. |
| `manifest` | `currency` | Settlement currency of the run; every execution instrument must settle in it. Defaults to the root base_currency, else USD. |
| `manifest` | `code_revision` | Code revision recorded in the manifest identity. Defaults to the running program version; must not be empty. |
| `manifest` | `factor_plan_hash` | Hash of the compiled factor plan. Overwritten by the engine from the plan at run time, so a configured value has no effect. |
| `manifest` | `universe_version` | Universe version label in the manifest. Overwritten from snapshot.universe.version at run time, so a configured value has no effect. |
| `manifest` | `visibility_policy` | Visibility policy in the manifest. Overwritten from snapshot.visibility_policy at run time, so a configured value has no effect. |
| `manifest` | `execution_mode` | Execution mode in the manifest. Overwritten with the actual run mode (research, weights, events or trade), so a configured value has no effect. |
| `manifest` | `latency_assumption` | Text describing the latency assumptions in the manifest. Regenerated from delay_ms, latency_ms and the replay settings at run time, so a configured value has no effect. |
| `manifest` | `static_universe` | Whether the universe is fixed. Recomputed at run time from the snapshot universe and the rolling universe, so a configured value has no effect. |
| `manifest` | `combo` | Combination settings recorded in the manifest. Replaced at run time by the effective combo, so set combo or expressions.combine instead. |
| `manifest` | `portfolio` | Portfolio definition recorded in the manifest (same keys as the portfolio section). The strategy-level portfolio key is applied after it and takes precedence; prefer setting portfolio directly. |
| `manifest` | `labels` | Label specs of the run; the same list as research.labels, and either spelling sets it. Defaults to one executable-return label per decision interval. |
| `manifest` | `parameters` | Named numeric parameters recorded in the manifest identity. The policy params are merged into it and win on a name clash. |
| `manifest` | `costs` | Trading costs and funding policy of the run: fee_rate, slippage_rate, funding_policy and funding_apr. The account execution funding_policy overrides the funding policy here. |
| `manifest` | `snapshots` | Snapshot lineage references recorded in the manifest. For archive runs the engine appends one per chunk (content digest, schemas, source versions); each reference needs an id, digest, schemas and source versions. |
| `costs` | `fee_rate` | Trading fee as a fraction of traded notional (0.001 is 0.1%), charged on every fill in replay. Non-negative, default 0; also used to price turnover in label evaluation. |
| `costs` | `slippage_rate` | Adverse price slippage as a fraction of the quote on every fill. Must be at least 0 and below 1, default 0; also counted in label evaluation costs. |
| `costs` | `funding_policy` | How funding is handled: explicit-zero declares none, required-stream needs a funding stream (funding_source), storage reads the built-in funding_rate source from the database. Must be stated for database replay. |
| `costs` | `funding_apr` | Approximate annual funding for weights-mode books, in percent per year (10 means 10%), accrued on the net long notional between marks; 0 is off. Ignored when funding_policy uses a real stream. |
| `chunk` | `path` | Archive file of this chunk, relative to the declaring config file and confined to the data directory. Required; the file must exist and be non-empty. |
| `chunk` | `from` | Replay start of the chunk in epoch milliseconds. Defaults to the earliest event time in the file; chunks must be strictly increasing. |
| `chunk` | `to` | Replay end of the chunk in epoch milliseconds, not before from. Defaults to the latest event time in the file. |
| `label` | `name` | Unique name of the label, referenced by combo.label. Required and must not repeat; the default label is named after the decision timeframe. |
| `label` | `kind` | executable-return measures the return from the first fillable quote after the decision, close-to-close from the decision time itself. The archival pipeline currently accepts only executable-return. |
| `label` | `horizon` | Forward-return span in milliseconds; the label matures that long after its start quote. Required and positive. |
| `label` | `overlapping` | true declares that horizons overlap consecutive decisions; the manifest then warns that ICIR is descriptive and not an independent-sample significance claim. |
| `label` | `periods_per_year` | Number of horizon-length periods in a year, used to annualize the label's statistics. Required and positive; the default label derives it from the instruments' trading calendar. |

<!-- config-reference:end -->
