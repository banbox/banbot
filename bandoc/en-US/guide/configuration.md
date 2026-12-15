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

Mappings normally merge by field; later lists replace earlier lists. `run_policy`, `wallet_amounts`, `fatal_stop`, `watch_jobs`, and `historical_coverage` are replaced as whole blocks. Supply the complete policy list when overriding `run_policy`. A later `timerange` replaces earlier `time_start/time_end`, and vice versa.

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

**Snapshot redaction.** The `config.yml` in backtest, optimization and portfolio result directories is a redacted copy: it drops the accounts' `prod`/`test` and per-account `api_server`, `venues`, market `options`, `database.url`, `mail`, the keys of notification channels (account-level ones included) whose name contains secret, token, password or key plus `url`, `proxy`, `corp_id`, `chat_id`, `agent_id`, `touser` and `webhook`, `signal_push.secret`, the `api_server` `jwt_secret_key`, Turnstile secret, MCP gateway entries and user passwords/hashes, and `llm_models.*.api_key`.

## Display timezone

The server uses the host's local timezone for logs, reports, and notifications by default. Set the top-level YAML option `display_timezone: Asia/Shanghai` or pass `--tz America/New_York` for one command. Use `UTC` to select UTC explicitly. This timezone also applies to Banexg and Banta diagnostics.

The Web UI uses the browser's local timezone by default. Change it in Settings or on the K-line chart. The browser converts entered dates to instants before querying data. Command-line date range flags interpret times without an offset in the server's display timezone. YAML dates without an offset use UTC. Use RFC3339 with an offset to specify an exact instant.

## Complete Yaml configuration
> You can use environment variables to replace sensitive content in the configuration, such as `${bnb_user1_key}`

This is a field reference template. Register `Demo` in your application and replace placeholder credentials and market/account/symbol settings before execution. See the fields below and the [factor guide](./factor.md) for factor configuration.

```yaml
name: local  # Bot name, used to distinguish different bots in message notifications
env: dry_run  # Field reference; see live environment/market restrictions below this template
leverage: 2  # Leverage ratio, only valid in the futures market
margin_mode: cross  # Contract margin mode: cross (default) / isolated; overridden by accounts.<name>.margin_mode and markets.<label>.margin_mode; spot ignores it
limit_vol_secs: 5  # The expiration time for the order book price based on trading volume, in seconds, default is 10
put_limit_secs: 180  # Expected fill horizon for submitting limit orders, seconds; runtime default is 180 (ignored on the execution live path)
account_pull_secs: 60  # The interval in seconds for regularly updating account balance and positions, default is 60 seconds.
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
odbook_ttl: 1000  # Order book expiration time, in milliseconds, default is 500 (ignored on the execution live path)
concur_num: 2  # Concurrent number of symbol candle downloads, default is 2 symbols
order_type: market  # Order type: market for market orders, limit for limit orders
stop_enter_bars: 20  # Cancel the limit entry order if it is not filled within this many candles, default is 0 (disabled)
prefire: 0  # Whether to trigger 10% ahead of the bar’s completion time
margin_add_rate: 0.66  # Deprecated: v1 ignores it in backtest and live (no margin top-up; a non-default value logs a warning). Cross liquidates on account equity, isolated on the reserved margin
stake_amount: 15  # Default amount per order, lower priority than stake_pct
stake_pct: 50  # Percentage of account to use for each order, based on the nominal value
max_stake_amt: 5000  # Max order amount of 5k, valid only if stake_pct is specified
draw_balance_over: 0  # When the balance exceeds this value, the excess amount will be automatically withdrawn and will not be used for subsequent transactions. It is only used for backtesting.
charge_on_bomb: false # Automatically recharge to continue backtesting when backtesting liquidation occurs
take_over_strat: ma:demo # The strategy for taking over user orders during real trading, empty by default
close_on_stuck: 20 # If no K-line is received within 20 minutes, all positions will be closed. The default value is 20. (Only valid for live trading)
open_vol_rate: 1  # Maximum allowed open order quantity / average candle volume ratio when not specifying order quantity, default is 1
min_open_rate: 0.5  # Minimum open order ratio, allows order if balance / per order amount exceeds this ratio when balance is insufficient, default is 0.5 (50%)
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
      pwd: abc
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
bt_in_live:  # Live trading scheduled backtest comparison feature (removed; only a warning is logged when set)
  cron: "0 0 0 * * *"  # Cron expression, execute at 0:00 daily
  account: "account1"  # Specify the account to execute backtest
  mail_to:  # Email notification recipient list
    - "trader1@example.com"
    - "manager@example.com"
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
  verbosity: ""  # Detail level
  CORS_origins: []  # When accessed through banweb, add banweb's origin here
  users:
    - user: ban
      pwd: "123"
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

The block above is a field reference, not a runnable live configuration. Default Hub live entry does not support `env: test`. Ordinary `trade`, including pure time-series, uses the shared Hub and requires `prod` / `dry_run` plus complete account execution declarations; spot, shares, linear and inverse contracts are registered per instrument, while options and physically delivered contracts are refused per instrument. Changing only `env: prod` does not make this template runnable. Follow [shared accounts and Hub](./execution.md) for instruments, funding, risk, store, sender leases, and accounts, then start Hub first.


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
- `pairmgr.cron` (periodic pair refresh and rotation does not run), `min_open_rate` (other than 0.5), `charge_on_bomb`, `margin_add_rate` (other than 0.66), `put_limit_secs` (other than 180), `odbook_ttl` (other than 500), `account_pull_secs` (other than 60), and `bt_in_live` (with a `cron`).

Related: live `env: test` (testnet) is refused at startup; `--out` is rejected on this path with an error, and a strategy's dynamic `UpdatePairs` returns `pair updates are not available in this runtime`.

#### Environment
The optional values for `env` are:
- `prod`: Production network
- `test`: Legacy adapter test-network semantics; unsupported by default Hub live entry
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

In `prod` a policy without `account` runs on every tradable account; in `dry_run` it runs only on the default account (`default`, else the first by name) and a warning is logged at start. To paper-trade several accounts at once, give every policy an explicit `run_policy[].account`. All accounts share one `api_server` (one port, dispatched by `X-Account`, see [Dashboard API](./dashboard_api.md#multiple-accounts)); grant users per account in `api_server.users[].acc_roles`.

#### Relay Unfinished Order
For strategies with long holding periods in large cycles, where an order may hold for one or two months, you may already have some positions according to the trading signals when you start the robot. To fully follow the signals, you should enter the positions immediately and hold the corresponding positions instead of waiting for the next signal to be issued.

When `relay_sim_unfinish` is set to `true`, it will automatically backtest up to the previous `order_bar_max` K-lines (default 500, overridable by `run_policy[].order_bar_max`) when starting to trade a product, obtain the unliquidated orders, and then enter the positions immediately according to these orders.

This configuration item is effective in both backtesting and live trading.

## LLM Model Configuration

Root `llm_models` is a map keyed by model name. Each entry supports `name`, `extend` (a string or list inheriting other model configs), `api_type`, `api_key`, `base_url`, `timeout` (seconds), `timeout_rate`, `temperature`, `concurrency` (Web assistant concurrent request limit, never above 4), `prompt_price`, `completion_price`, `cache_price` and `payload` (extra request fields). Adding the configuration does not make ordinary backtests or live trading call an LLM; see [AI and external models](../advanced/ai.md).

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

The period fields are `timeframes` and `run_timeframes`; factor configuration uses `timeframe` throughout and has no `frequency` alias. Policies without explicit engine retain `More`, including names such as `id`, `account`, `archive` and `factor`. `engine` itself is a reserved key: when written it must be `time_series`, `factor` or an engine name the binary registered; a typo is rejected with `policy_engine_unsupported` and the nearest name, and a strategy parameter cannot be called `engine`. If a custom parameter collides with a field of `engine: factor` or `engine: time_series`, review that collision.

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
| `bt_legacy_intrabar` / `bt_legacy_order_metrics` / `bt_legacy_exit_price` / `bt_legacy_open_equity` / `bt_legacy_stability` / `bt_legacy_tf_score` / `bt_legacy_date_groups` | When `true`, restore the corresponding old backtest behaviour; for comparison with old results only. `bt_legacy_exit_price` (exits not rounded to the price tick), `bt_legacy_open_equity` (equity curve = balance + open orders' profit), `bt_legacy_stability` (the old stability scale) `bt_legacy_tf_score` (a fixed pool with a single timeframe also drops pairs by the K-line quality score) and `bt_legacy_date_groups` (`dateGrps` by entry time) are part of the `bt_compat: v0.9` preset; `bt_legacy_intrabar` (the pre-v0.4.2 price path) and `bt_legacy_order_metrics` are not. `bt_legacy_wallet_price` is accepted for stored configs and has no effect |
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
| `name` | string |  |  | Robot name, used to tell robots apart in notifications. |
| `env` | string | dry_run | `prod` / `test` / `dry_run` | Run environment: prod (production network), test (testnet), dry_run (simulated live trading). |
| `leverage` | number |  | >= 0 | Leverage multiple; only margined (contract) markets use it. |
| `margin_mode` | string |  |  | Contract margin mode: cross (default) or isolated; accounts.&lt;name>.margin_mode and markets.&lt;label>.margin_mode override it; spot ignores it. |
| `limit_vol_secs` | integer | 10 | >= 0 | Expiry in seconds of the order-book price taken by volume. |
| `put_limit_secs` | integer | 180 | >= 0 | Only limit orders expected to fill within this many seconds are sent to the venue (ignored by the execution live path). |
| `account_pull_secs` | integer | 60 | >= 0 | Interval in seconds of the periodic account balance and position refresh. |
| `markets` | map |  |  | Markets of the run, keyed by label (^[a-z][a-z0-9_]*$): where data comes from, where orders go, which rule profile applies. |
| `venues` | map |  |  | Per-venue banexg options keyed by venue id (proxy, fees, timeouts ...); markets.&lt;label>.options overlays them. |
| `base_currency` | string |  |  | Currency the account is denominated in; derived from the markets quote when all agree. |
| `pegged_currencies` | list |  |  | Tokens priced 1:1 with base_currency (for example a stablecoin); only base_currency is par otherwise. |
| `odbook_ttl` | integer | 500 | >= 0 | Order-book expiry in milliseconds (ignored by the execution live path). |
| `stop_enter_bars` | integer |  | >= 0 | Cancel a limit entry that is still unfilled after this many bars; 0 disables. |
| `concur_num` | integer | 2 | >= 0 | Concurrent kline downloads (symbols at once). |
| `order_type` | string |  |  | Entry order type: market or limit. |
| `prefire` | number |  | >= 0 | Fire the bar early, when this fraction of the bar time is left (0 = at bar close). |
| `margin_add_rate` | number | 0.66 |  | Deprecated and ignored (no margin is added); a non-default value logs a warning. |
| `charge_on_bomb` | bool |  |  | Backtest: top the wallet up automatically after a liquidation and keep running. |
| `take_over_strat` | string |  |  | Live: the strategy that takes over orders the user opened by hand; empty = none. |
| `close_on_stuck` | integer | 20 | >= 0 | Live: close every position when no kline arrived for this many minutes. |
| `stake_amount` | number |  | >= 0 | Default amount per order in base currency; lower priority than stake_pct. |
| `stake_pct` | number |  | >= 0 | Amount per order as a percentage of equity (notional); overrides stake_amount. |
| `max_stake_amt` | number |  | >= 0 | Upper bound of one order amount; effective only when stake_pct is set. |
| `open_vol_rate` | number | 1 | >= 0 | Maximum order quantity as a multiple of the average candle volume when no quantity is given. |
| `min_open_rate` | number | 0.5 | >= 0 | An order is allowed when balance / stake amount is at least this ratio. |
| `bt_net_cost` | number | 15 | >= 0 | Backtest order latency in seconds, usable to simulate slippage. |
| `bt_compat` | string |  | `v0.9` | Old-engine equivalence preset: v0.9 reproduces v0.9.7 backtests; it switches on bt_legacy_exit_price, bt_legacy_open_equity, bt_legacy_stability, bt_legacy_tf_score and bt_legacy_date_groups (v0.9.x never rounded exit prices to the tick, counted open entry fees twice in the equity curve, scored stability with a typo, removed the pairs of a fixed pool with a single timeframe by the K-line score and grouped the report Date table by entry time) unless set explicitly. |
| `bt_bar_order` | string |  | `hash` / `symbol` | Order of symbols due on the same bar: hash (default, neutral priority hash with bt_bar_order_seed) or symbol (ascending, the pre-level-6 order). |
| `bt_legacy_intrabar` | bool |  |  | Use the pre-v0.4.2 intra-bar price path (older than the v0.9.x default; not part of bt_compat). |
| `bt_legacy_order_metrics` | bool |  |  | Keep the legacy order drawdown statistics when comparing with historical results. |
| `bt_legacy_wallet_price` | bool |  |  | Accepted for stored configs; it has no effect (wallet valuation no longer depends on it). |
| `bt_no_kline_download` | bool |  |  | Backtest: forbid implicit kline downloads; strict historical replay additionally needs historical_coverage. |
| `bt_strict` | bool |  |  | Strict backtest mode (replay coverage / compatible wallet semantics). |
| `bt_record_signals` | bool |  |  | Backtest: record every strategy signal in the report. |
| `bt_slippage_bps` | number |  | >= 0 | Backtest: one-sided adverse slippage in basis points on market and stop fills; 0 = off. |
| `bt_funding_apr` | number |  |  | Backtest: approximate funding rate of linear contract positions in percent per year (positive: longs pay, shorts receive); 0 = off. |
| `bt_legacy_exit_price` | bool |  |  | Backtest: book exit fills at the unrounded simulated price like v0.9.x (entries are always rounded to the price tick). |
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
| `display_timezone` | string |  |  | Timezone name used to display and parse calendar times; empty = the host timezone. |
| `bt_in_live` | map |  |  | Removed: setting it only logs a warning. |
| `order_bar_max` | integer | 500 | >= 0 | Maximum number of bars simulated backward when looking for orders open at the start time. |
| `max_open_orders` | integer |  | >= 0 | Global maximum number of open orders; 0 = unlimited. |
| `max_simul_open` | integer |  | >= 0 | Maximum number of orders opened on one bar at the same time. |
| `order_guard` | map |  |  | Live order-submission safety policy of every execution account; zero fields take the defaults. |
| `wallet_amounts` | map |  |  | Backtest wallet balances keyed by currency code. |
| `fx_rates` | map |  |  | Fixed conversion rates "FROM/TO": rate (1 FROM = rate TO) for pairs no stored price series covers. |
| `draw_balance_over` | number |  | >= 0 | Backtest: the part of the balance above this value is withdrawn and no longer traded; 0 = off. |
| `fatal_stop` | map |  |  | Global stop-loss: when the loss over a period reaches the limit, entering is forbidden (key: minutes, value: loss rate). |
| `fatal_stop_hours` | integer | 8 | >= 0 | Hours entering stays forbidden after the global stop fired. |
| `timerange` | string |  |  | Alternative to time_start/time_end: START-END; never together with them. |
| `time_start` | string |  |  | Start of the data range; timestamp, date or datetime. |
| `time_end` | string |  |  | End of the data range; defaults to now. |
| `timeframes` | string |  |  | Legacy comma separated timeframes; prefer run_timeframes. |
| `run_timeframes` | list |  |  | Timeframes the robot may run; a strategy picks the smallest fitting one. Lower priority than run_policy. |
| `kline_source` | string |  |  | Legacy reserved field; the current entries do not select a data source with it. |
| `watch_jobs` | map |  |  | Reserved map of extra watched jobs. |
| `run_policy` | list |  |  | The strategies to run; several strategies, or several parameter versions of one, can run together. engine selects time_series (default) or factor. |
| `data` | map |  |  | Factor engine data-source overrides. |
| `execution` | map |  |  | Factor engine execution overrides. |
| `strat_perf` | map |  |  | Strategy performance based position-size adjustment. |
| `pairs` | list |  |  | Pairs to trade; their market no longer uses universe/pairlists (unless pairmgr.force_filters). |
| `pairmgr` | map |  |  | Pair manager: refresh schedule and rotation behavior of the selected pairs. |
| `pairlists` | list |  |  | Pair filters applied from top to bottom. |
| `accounts` | map |  |  | Trading accounts keyed by name; one account belongs to one trading venue. |
| `database` | map |  |  | Database connection and tuning. |
| `spider_addr` | string | 127.0.0.1:6789 |  | Address of the spider (data crawler) listener. |
| `ingress_workers` | integer |  |  | Workers of the live data ingress; every instrument is processed by one of them, in arrival order (default: number of CPUs, at most 64). |
| `api_server` | map |  |  | API server through which the robot is controlled externally. |
| `rpc_channels` | map |  |  | Notification channels keyed by name (type: telegram, wework, ...). |
| `mail` | map |  |  | Mail sender settings. |
| `webhook` | map |  |  | Webhook message settings keyed by message type. |
| `entry_gate` | map |  |  | Startup state of the account entry gate of every execution account (see POST /api/bot/open_gate). |
| `signal_push` | map |  |  | Push filled live order legs to a bansite signal (copy trading); only for live env prod/test. |
| `llm_models` | map |  |  | LLM model definitions (name, extend, api_type, api_key, base_url ...). |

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
| `rule` | string |  | `lead` / `calendar` / `venue` | How the roll table is derived: lead, calendar or venue. |
| `rank` | integer |  | >= 0 | Contract rank to follow. |
| `lead_days` | integer |  | >= 0 | Lead rule: trading days another contract must lead in both volume and open interest before the roll switches to it (0 = 1). |
| `expiry_days` | integer |  | >= 0 | 0 = off. N > 0 also rolls to a later contract once the held contract is within N trading days of its expiry. |
| `guard_days` | integer |  |  | Guard window in days. |
| `close_retry_bars` | integer |  |  | How many bars after the roll bar the close of the old contract is retried (0 = 5, negative = no retry). |
| `on_close_fail` | string |  |  | Behavior when closing fails. |

#### `accounts.<name>`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `venue` | string |  |  | Trading venue of the account (a broker of some market); may be omitted when the markets use one trading venue. |
| `prod` | map |  |  | Production credentials. |
| `test` | map |  |  | Testnet credentials. |
| `no_trade` | bool |  |  | The account never trades; it only carries credentials or reads. |
| `stake_rate` | number |  | >= 0 | Multiple of the billing amount relative to the benchmark amount. |
| `max_stake_amt` | number |  | >= 0 | Maximum amount of a single order. |
| `leverage` | number |  | >= 0 | Leverage override of this account. |
| `margin_mode` | string |  |  | Overrides the root margin_mode for this account. |
| `max_pair` | integer |  | >= 0 | Maximum number of pairs traded at the same time. |
| `max_open_orders` | integer |  | >= 0 | Maximum number of open orders of the account. |
| `rpc_channels` | list |  |  | Notification channels bound to the account. |
| `api_server` | map |  |  | Per-account API server credentials: pwd / pwd_hash and role. |

#### `accounts.<name>.prod / test`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `api_key` | string |  |  | API key. |
| `api_secret` | string |  |  | API secret. |
| `password` | string |  |  | Password / passphrase some venues need. |
| `uid` | string |  |  | Account or user id some venues need besides the key (an identifier, not a secret). |
| `token` | string |  |  | Access token. |
| `extra` | map |  |  | Venue specific account options, passed in CamelCase; every value is treated as a secret. |

#### `database`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `url` | string |  |  | Connection URL (postgres://... for QuestDB PGWire or TimescaleDB). |
| `max_pool_size` | integer |  | >= 0 | Maximum pooled connections. |
| `auto_create` | bool |  |  | Create the database/schema when missing. |
| `migrate` | bool |  |  | Allow schema upgrade steps that delete, drop or rename existing data; without it such a step stops the start-up (see tool db-migrate --plan). |
| `db_type` | string |  | `questdb` / `timescale` | questdb or timescale; auto-detected when empty. |
| `sid_registry_url` | string |  |  | PostgreSQL registry for QuestDB multi-writer SID allocation. |
| `qdb_mem_pct` | number |  | >= 0, <= 1 | QuestDB memory usage ratio (0..1), default 0.3. |
| `qdb_max_mem_mb` | integer |  | >= 0 | QuestDB maximum memory in MB, default 16384. |
| `ilp_addr` | string |  |  | QuestDB HTTP endpoint for ILP bulk writes (host:port or http(s)://host:port); default &lt;url host>:9000; "off" disables ILP. |

#### `run_policy[]`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `name` | string |  | required | Strategy name (a registered strategy, or the factor definition name). |
| `markets` | list |  |  | Market labels the policy runs on; empty = every market. |
| `filters` | list |  |  | Pair filters applied to the instruments the policy selects. |
| `universe` | map |  |  | Universe overriding the one of the policy markets. |
| `timeframes` | string |  |  | Legacy comma separated timeframes; prefer run_timeframes. |
| `run_timeframes` | list |  |  | Timeframes this policy may run. |
| `refine_tf` | any |  |  | Refinement timeframe (string or list) used to refine entries and exits. |
| `max_pair` | integer |  | >= 0 | Maximum pairs traded by the policy. |
| `max_open` | integer |  | >= 0 | Maximum open orders of the policy. |
| `max_simul_open` | integer |  | >= 0 | Maximum orders opened on one bar. |
| `order_bar_max` | integer |  | >= 0 | Maximum bars simulated backward for open orders at start. |
| `min_tf_score` | number |  |  | Overrides TradeStrat.MinTfScore; 0 keeps every scored pair. |
| `stake_rate` | number |  | >= 0 | Multiple of the order amount for this policy. |
| `dirt` | string |  | `long` / `short` / `any` | Direction restriction: long, short or any (default). |
| `stop_loss` | any |  |  | Stop loss (number as a fraction, or a map). |
| `strat_perf` | map |  |  | Performance based sizing for this policy. |
| `pairs` | list |  |  | Pairs the policy trades. |
| `roll` | string |  | `auto` / `manual` / `close_only` | Position policy at a contract roll: auto (default), manual or close_only. |
| `params` | map |  |  | Strategy parameters (name -> number). |
| `pair_params` | map |  |  | Per-pair parameter overrides keyed market@symbol or symbol. |
| `engine` | string |  | `time_series` / `factor` | Engine running the policy: time_series (default), factor, or the name of an engine the running binary registered; any other value is rejected (the key is reserved, strategy parameters go under params). An explicit engine enables id/account/capital_weight/factor keys. |
| `id` | string |  |  | Unique strategy identity (explicit engine only). |
| `account` | string |  |  | Account the policy trades on (explicit engine only). |
| `capital_weight` | number |  | >= 0, <= 1 | Share of the account capital in [0,1] (explicit engine only), not an alias of stake_rate. |
| `<factor keys>` | map | | | factor engine keys of an `engine: factor` policy, written flat beside the strategy fields: `archive`, `chunks`, `snapshot`, `combo`, `portfolio`, `decision`, `research`, `manifest`, `prices`, `funding_source`, `initial_nav`, `max_records`, `definition`, `expressions`, `option_expiry_source`, `terminal_settlement_source`, `pit_min_universe_ratio`, `pit_delist_penalty_bps`, `universe`, `rolling_universe` |

#### `pairmgr`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `cron` | string |  |  | Cron expression of the pair refresh. |
| `offset` | integer |  | >= 0 | Offset of the limited selection. |
| `limit` | integer |  | >= 0 | Maximum number of pairs. |
| `force_filters` | bool |  |  | Apply the filters to static pairs too. |
| `pos_on_rotation` | string |  |  | hold or close the positions of pairs rotated out. |
| `use_latest` | bool |  |  | Use the latest data when refreshing. |

#### `strat_perf`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `enable` | bool |  |  | Enable performance based sizing. |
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

#### `entry_gate`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `allow_open` | bool |  |  | false closes new entries at startup (exits, stop-loss, take-profit and reduce-only orders still run); true reopens a closure stored earlier; omitted keeps the stored state. |

#### `signal_push`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `enable` | bool |  |  | Enable signal push. |
| `addr` | string |  |  | BanConn address, default www.banbot.site:6788. |
| `secret` | string |  |  | Signal secret issued by bansite. |
| `accounts` | list |  |  | Only push these accounts; empty = all. |
| `strategies` | list |  |  | Only push these strategies; empty = all. |
| `max_delay_secs` | integer |  | >= 0 | Default max follow delay; 0 = the signal default on bansite. |

#### `mail`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `enable` | bool |  |  | Enable mail. |
| `host` | string |  |  | SMTP host. |
| `port` | integer |  | >= 0 | SMTP port. |
| `username` | string |  |  | SMTP user name. |
| `password` | string |  |  | SMTP password. |

#### `api_server`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `enable` | bool |  |  | Enable the API server. |
| `bind_ip` | string |  |  | Bind address; 0.0.0.0 exposes it to the public network. |
| `port` | integer |  | >= 0, <= 65535 | Local listening port. |
| `verbosity` | string |  |  | Detail level of API responses. |
| `jwt_secret_key` | string |  |  | Key used to sign tokens. |
| `CORS_origins` | list |  |  | Origins allowed to access the API (banweb address). |
| `users` | list |  |  | Login users. |
| `mcp` | map |  |  | MCP settings of the API server. |
| `allow_unauthenticated_chart_api` | bool |  |  | Allow the chart API without login. |
| `turnstile` | map |  |  | Cloudflare Turnstile on the login endpoint. |
| `pow_captcha` | map |  |  | Built-in proof-of-work login captcha; exclusive with turnstile. |
| `trusted_proxy_header` | string |  |  | Request header carrying the real client IP behind a trusted reverse proxy; empty trusts none. |
| `login_guard` | map |  |  | Login brute-force protection parameters. |

#### `api_server.users[]`

| Key | Type | Default | Constraint | Description |
| --- | --- | --- | --- | --- |
| `user` | string |  |  | User name. |
| `pwd` | string |  |  | Password. |
| `pwd_hash` | string |  |  | bcrypt password hash. |
| `allow_ips` | list |  |  | Allowed client IPs. |
| `acc_roles` | map |  |  | Role per account. |
| `exp_hours` | number |  | >= 0 | Token expiration in hours (default 168). |
| `mcp_level` | string |  |  | MCP permission level. |

#### Factor engine advanced sections

`data`, `execution`, the execution keys of `accounts.<name>` and the factor keys of a policy are validated against built-in tables (unknown keys, null values, wrong types and out-of-range values are rejected at load time).

| Section | Keys |
| --- | --- |
| `data` | `namespace`, `page_rows`, `prefetch_rows`, `prefetch_concurrency`, `page_bytes`, `archive`, `max_records`, `pit_policy` |
| `execution` | `ts_facade`, `mode`, `store`, `history`, `sender_lease_dir`, `hub_socket`, `live_provider`, `funding_policy`, `protection_mode`, `order_mode`, `near_limit_bps`, `paper_fill_model`, `instruments`, `margin_rate`, `max_account_margin`, `max_virtual_gross`, `strategy_gross_limit`, `accounts` |
| `account` | `ts_facade`, `mode`, `store`, `history`, `sender_lease_dir`, `hub_socket`, `live_provider`, `funding_policy`, `protection_mode`, `order_mode`, `near_limit_bps`, `paper_fill_model`, `instruments`, `margin_rate`, `max_account_margin`, `max_virtual_gross`, `strategy_gross_limit` |
| `instrument` | `id`, `version`, `valuation`, `option`, `bond`, `settlement_currency`, `quantity_step`, `contract_size`, `price_tick`, `money_scale`, `min_steps`, `min_notional`, `expiry_ms`, `calendar` |
| `factor` | `archive`, `chunks`, `snapshot`, `combo`, `portfolio`, `decision`, `research`, `manifest`, `prices`, `funding_source`, `initial_nav`, `max_records`, `definition`, `expressions`, `option_expiry_source`, `terminal_settlement_source`, `pit_min_universe_ratio`, `pit_delist_penalty_bps`, `universe`, `rolling_universe` |
| `expressions` | `schema_version`, `timeframe`, `bindings`, `params`, `lets`, `outputs`, `combine` |
| `binding` | `source`, `timeframe`, `sampling`, `max_age_ms` |
| `decision` | `interval_ms`, `delay_ms`, `latency_ms`, `expiry_ms`, `max_pending`, `source_event_decisions`, `source`, `timeframe` |
| `prices` | `source`, `timeframe`, `field` |
| `combo` | `method`, `columns`, `weights`, `min_samples`, `min_pairs`, `min_confidence`, `decay`, `direction`, `fallback`, `label` |
| `portfolio` | `builder`, `k`, `long_notional`, `short_notional`, `long_min_score`, `short_max_score`, `unfilled_slot_policy`, `asset_cap`, `drift_threshold`, `mode`, `policy`, `policy_params`, `rebalance`, `selection`, `holding`, `transition`, `allocation`, `universe`, `rolling_universe` |
| `rebalance` | `every_bars`, `anchor`, `phase`, `duration`, `calendar`, `calendar_version`, `timezone`, `drift_threshold` |
| `selection` | `long_k`, `short_k`, `long_quantile`, `short_quantile`, `long_min_score`, `short_max_score`, `unfilled_slot_policy`, `retain_rank`, `dropout`, `group_quota`, `missing_scores` |
| `holding` | `min_bars`, `max_bars`, `min_duration`, `max_duration`, `stop_loss_pct`, `trailing_stop_pct`, `by_asset`, `adopt`, `cooldown_bars` |
| `holding_asset` | `min_bars`, `max_bars`, `min_duration`, `max_duration`, `stop_loss_pct`, `trailing_stop_pct` |
| `transition` | `mode`, `exit_steps`, `basis`, `period_bars`, `startup`, `sizing`, `on_reselect`, `ratio`, `final_threshold`, `alpha`, `entry_window_bars`, `by_asset` |
| `transition_asset` | `exit_steps`, `ratio` |
| `allocation` | `method`, `volatility_column`, `beta_column`, `risk_window`, `shrinkage`, `risk_aversion`, `reserve_ratio`, `fixed_notional`, `vol_target`, `asset_cap`, `group_caps`, `turnover_limit`, `drift_threshold`, `net_cap`, `beta_cap` |
| `research` | `labels`, `label_wait_ms`, `panel` |
| `snapshot` | `grid_time`, `decision_time`, `replay_time`, `universe`, `sid_map`, `schemas`, `source_versions`, `adjustment_version`, `visibility_policy` |
| `snapshot_universe` | `version`, `investable`, `reference`, `tradable`, `evaluation`, `tracked`, `static` |
| `universe` | `mode`, `top_n`, `lookback_days`, `lookback_bars`, `min_listing_days`, `min_age_bars`, `reconstitute_days`, `reconstitute_bars`, `schedule`, `always_include` |
| `manifest` | `currency`, `code_revision`, `factor_plan_hash`, `universe_version`, `visibility_policy`, `execution_mode`, `latency_assumption`, `static_universe`, `combo`, `portfolio`, `labels`, `parameters`, `costs`, `snapshots` |
| `costs` | `fee_rate`, `slippage_rate`, `funding_policy`, `funding_apr` |
| `chunk` | `path`, `from`, `to` |
| `label` | `name`, `kind`, `horizon`, `overlapping`, `periods_per_year` |

<!-- config-reference:end -->
