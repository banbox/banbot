banbot has a wide range of configuration options. By default, these are configured through the `yaml` configuration file.

The maintained field reference, including optional factor, account and historical replay examples, is [doc/config.yml](https://github.com/banbox/banbot/blob/main/doc/config.yml). See the [v0.5 compatibility comparison](https://github.com/banbox/banbot/blob/main/doc/config_compatibility.md) for exact key changes. Optional example blocks must be selected for the intended mode and filled with actual resources.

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

Configuration accepts single-document YAML with a mapping root and no duplicate keys; JSON configuration is unsupported. `${VAR}` / `$VAR` expands before YAML decoding. Unset variables may become empty values, so set credential variables first. Normal loading does not migrate, back up, or rewrite files.

An `@` / `$` prefix on configuration-file paths denotes the data directory; quote `$` in the shell. Relative paths for factor archives and execution storage follow the file supplying the final field, rather than the last configuration file as a whole.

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
limit_vol_secs: 5  # The expiration time for the order book price based on trading volume, in seconds, default is 10
put_limit_secs: 120  # Expected fill horizon for submitting limit orders, seconds; runtime default is 180 (ignored on the execution live path)
account_pull_secs: 60  # The interval in seconds for regularly updating account balance and positions, default is 60 seconds.
market_type: spot  # Market type: spot for spot trading, linear for USDT-margined contracts, inverse for coin-margined contracts, option for options contracts
extra_markets: [spot]  # Additional market types admitted on the same exchange: spot/linear/inverse/margin/option; entries equal to market_type are ignored; off by default
contract_type: swap  # swap for perpetual contracts, future for expiring contracts
odbook_ttl: 1000  # Order book expiration time, in milliseconds, default is 500 (ignored on the execution live path)
concur_num: 2  # Concurrent number of symbol candle downloads, default is 2 symbols
order_type: market  # Order type: market for market orders, limit for limit orders
stop_enter_bars: 20  # Cancel the limit entry order if it is not filled within this many candles, default is 0 (disabled)
prefire: 0  # Whether to trigger 10% ahead of the bar’s completion time
margin_add_rate: 0.66  # For futures contracts, add margin when the loss reaches this ratio of the initial margin to avoid liquidation, default is 0.66
stake_amount: 15  # Default amount per order, lower priority than stake_pct
stake_pct: 50  # Percentage of account to use for each order, based on the nominal value
max_stake_amt: 5000  # Max order amount of 5k, valid only if stake_pct is specified
draw_balance_over: 0  # When the balance exceeds this value, the excess amount will be automatically withdrawn and will not be used for subsequent transactions. It is only used for backtesting.
charge_on_bomb: false # Automatically recharge to continue backtesting when backtesting liquidation occurs
take_over_strat: ma:demo # The strategy for taking over user orders during real trading, empty by default
close_on_stuck: 20 # If no K-line is received within 20 minutes, all positions will be closed. The default value is 20. (Only valid for live trading)
open_vol_rate: 1  # Maximum allowed open order quantity / average candle volume ratio when not specifying order quantity, default is 1
min_open_rate: 0.5  # Minimum open order ratio, allows order if balance / per order amount exceeds this ratio when balance is insufficient, default is 0.5 (50%)
low_cost_action: ignore # Action when stake amount < the minimum amount: ignore/keepBig/keepAll
max_simul_open: 0 # Maximum number of simultaneously open orders on one candlestick
bt_net_cost: 15  # Order delay in backtest, can be used to simulate slippage, in seconds, default is 15
bt_strict: false  # Strict historical checks; ordinary backtests also use stable ordering
bt_slippage_bps: 0  # One-sided adverse slippage (bp) on market/stop fills, default 0 (off)
bt_funding_apr: 0  # Approximate funding for linear contracts, percent per year, symmetric for longs and shorts, default 0 (off)
bt_gap_bars: 0  # Data-gap guard: if more than N bars are missing between two bars of a symbol, its open orders are force-closed at the last known price; default 0 (off)
bt_gap_min_hours: 48  # The gap must also exceed this many hours, default 48
bt_delist_penalty_bps: 0  # Extra adverse bp on a delist exit, on top of slippage, default 0 (off)
relay_sim_unfinish: false  # When trading a new symbol (backtesting/live trading), whether to trading from the open order relay at the beginning time
order_bar_max: 500  # Find the maximum number of bars for forward simulation from the open orders at the start time.
ntp_lang_code: none  # NTP (Network Time Protocol) real-time synchronization. The default is `none`(disabled). Supported codes: zh-CN, zh-HK, zh-TW, ja-JP, ko-KR, zh-SG, and global (indicating global NTP servers such as Google, Apple, Facebook, etc.).
wallet_amounts:  # Wallet balance, used for backtesting
  USDT: 10000
stake_currency: [USDT, TUSD]  # Limit trading pairs to those priced in these currencies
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
  user1:  # Account name, can be any name, used in rpc messages
    no_trade: false  # whether to forbid trading in this account
    stake_rate: 1  # stake amount multiplier, based on default
    leverage: 0  # contract leverage, overwrite the default
    max_stake_amt: 0  #  Max allowed stake amount per order
    max_pair: 0  # max pairs number for this account
    max_open_orders: 0  # max open orders for this account
    binance:
      prod:  # API key and secret for production network, required when env is set to prod
        api_key: ${bnb_user1_key}
        api_secret: ${bnb_user1_secret}
      test:  # API key and secret for test network, required when env is set to test
        api_key: vvv
        api_secret: vvv
    okx:
      prod:
        api_key: ${okx_user1_key}
        api_secret: ${okx_user1_secret}
        password: ${okx_user1_password}
    bybit:
      prod:
        api_key: ${bybit_user1_key}
        api_secret: ${bybit_user1_secret}
    rpc_channels:  # send msg to social app(or control with commands)
      - name: wx_bot
        to_user: ChannelUserID
    api_server:  # password & role for dashboard ui
      pwd: abc
      role: admin  # admin/guest
exchange:  # Exchange configuration
  name: binance  # The exchange being used
  binance:  # Parameters for initializing the exchange via banexg, keys will be automatically converted from snake_case to CamelCase.
    # proxy: http://127.0.0.1:10808  # Proxy URL; no disables the proxy; auto-detected when unset, see Network Proxy below
    fees:
      linear:  # linear/inverse/main(spot or margin)
        taker: 0.0005
        maker: 0.0002
database:  # Database configuration, supports QuestDB and TimescaleDB
  retention: all
  max_pool_size: 50
  auto_create: true  # Whether to initialize/upgrade the banbot schema after connecting
  db_type: questdb  # questdb or timescale
  # sid_registry_url: postgresql://...  # QuestDB multi-writer only: PostgreSQL registry used to allocate SIDs
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
  qdb_mem_pct: 0.3 # QuestDB only: memory usage ratio, range 0~1
  qdb_max_mem_mb: 16384 # QuestDB only: maximum database memory usage, in MB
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
    concurrency: 10  # Concurrency limit, default 10
  fast:
    extend: base  # Inherit other model configs; a string or a list
    name: model-name  # Upstream model name
    temperature: 0.2

```

The block above is a field reference, not a runnable live configuration. Default Hub live entry does not support `market_type: spot`, `env: test`, or inverse contracts. Ordinary `trade`, including pure time-series, uses the shared Hub and requires `prod` / `dry_run` linear perpetuals plus complete account execution declarations. Changing only `env: prod` does not make this template runnable. Follow [shared accounts and Hub](./execution.md) for instruments, funding, risk, store, sender leases, and accounts, then start Hub first.


## Important details configuration
#### Configure single order amount
The minimum order amount depends on the exchange and currency pair, and is usually listed on the exchange support page.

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

Related: live `env: test` (testnet) and spot/margin/inverse markets are refused at startup; `--out` (kline/API dump) is rejected on this path with an error, and a strategy's dynamic `UpdatePairs` returns `pair updates are not available in this runtime`.

#### Environment
The optional values for `env` are:
- `prod`: Production network
- `test`: Legacy adapter test-network semantics; unsupported by default Hub live entry
- `dry_run`: Hub paper live simulation without venue orders when running `trade`; start Hub and provide its required execution declarations.

Changing `env` is not historical-data isolation. Check database and market identities before switching networks; retain existing data and verify using separate configuration/databases.

#### Product Filtering and Periodic Refresh
In addition to configuring fixed products through `pairs`, you can also use `pairlists` to dynamically filter and determine trading products. If you want to enable this, make sure `pairs` is empty.

`pairlists` provides several filters that can be used to filter products based on dimensions such as trading volume, price, volatility, liquidity, and correlation.

If you need to periodically recalculate the product list, you can configure `pairmgr.cron`. When `force_filters` is set to `true`, the `pairlists` filters will be forcibly applied to `pairs` (the first filter is the pair producer and does not apply to a fixed list).

To rank pairs as of each historical date (for example a monthly re-selection by volume), configure no `pairs` at the root or in any `run_policy`, put `VolumePairList` first in `pairlists` and set `pairmgr.cron` (6 fields including seconds; `0 0 0 1 * *` is the 1st of each month). Candidates come only from the current market list or `market_snapshot`; delisted pairs missing from it cannot be selected.

A strategy only starts a job for a pair whose K-line quality score reaches its threshold (default 0.75); pairs below it are dropped with a warning. To keep a fixed universe whole, set `min_tf_score: 0` on that `run_policy`.

Both `pairmgr` and `pairlists` support live trading and backtesting. If you enable them during backtesting, historical data will be used for filtering. Results still depend on historical coverage, market metadata, and configuration; equality with later live selections is not guaranteed.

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
- `no_trade`: Whether to prohibit trading for this account
- `stake_rate`: Account sizing multiplier relative to the baseline; policy sizing uses `run_policy[].stake_rate`
- `leverage`: Contract leverage
- `max_stake_amt`: Maximum allowed single order amount
- `max_pair`: Maximum number of products allowed for this account
- `max_open_orders`: Maximum number of open orders allowed for this account

Legacy time-series simulation defaults must not be generalized to all engines. Explicit-engine policies bind accounts through `run_policy[].account`. Factor/mixed execution groups by account; multiple policies sharing an account need explicit `capital_weight` values totaling at most 1.

#### Relay Unfinished Order
For strategies with long holding periods in large cycles, where an order may hold for one or two months, you may already have some positions according to the trading signals when you start the robot. To fully follow the signals, you should enter the positions immediately and hold the corresponding positions instead of waiting for the next signal to be issued.

When `relay_sim_unfinish` is set to `true`, it will automatically backtest up to the previous `order_bar_max` K-lines (default 500, overridable by `run_policy[].order_bar_max`) when starting to trade a product, obtain the unliquidated orders, and then enter the positions immediately according to these orders.

This configuration item is effective in both backtesting and live trading.

## LLM Model Configuration

Root `llm_models` is a map keyed by model name. Each entry supports `name`, `extend` (a string or list inheriting other model configs), `api_type`, `api_key`, `base_url`, `timeout` (seconds), `timeout_rate`, `temperature`, `concurrency` (default 10), `prompt_price`, `completion_price`, `cache_price` and `payload` (extra request fields). Adding the configuration does not make ordinary backtests or live trading call an LLM; see [AI and external models](../advanced/ai.md).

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

## Live Trading Scheduled Backtest Comparison Feature

This feature allows scheduled execution of backtests during live trading and compares backtest order results with live trading orders to help confirm whether the strategy's performance in live trading meets expectations.

### Configure Live Trading Backtest

```yaml
bt_in_live:
  cron: "30 3 0 * * *"           # Cron expression (second minute hour day month weekday), execute at 00:03:30 daily
  account: "user1"               # Specify the account to execute backtest
  mail_to:                       # Email notification recipient list
    - "trader1@example.com"
    - "manager@example.com"
```


## Factor and mixed configuration fields

Configuration keeps the v0.5 root keys and run_policy list without requiring config_version. Ordinary YAML loading is read-only: it creates no backups and rewrites no files. Omitted engine retains legacy time-series and open parameter semantics; explicit engine: time_series or factor enables the new id/account/capital_weight semantics. capital_weight differs from stake_rate. Factors accept one run_timeframes. Enabled advanced fields reject unknown keys and invalid NULL.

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

Existing v0.5 `timeframes` and `run_timeframes` keep their names. The v0.6-only `frequency` field uses `timeframe`; it has no alias. Legacy policies without explicit engine retain `More`, including names such as `id`, `account`, `archive` and `factor`. If a custom legacy parameter already uses `engine: factor` or `engine: time_series`, review that collision before upgrading.

## Network Proxy

The exchange proxy is read from `exchange.<name>.proxy`:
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
| `bt_delist_penalty_bps` | Extra adverse bp on a delist exit, on top of `bt_slippage_bps`, default 0 (off) |
| `bt_fresh_equity` | On by default: the equity curve, daily equity, drawdown and the bankruptcy check use the current profit of open orders; only an explicit `false` uses the wallet's cached unrealized PnL (for comparison with old results) |
| `bt_legacy_intrabar` / `bt_legacy_order_metrics` / `bt_legacy_wallet_price` | When `true`, restore the corresponding old backtest behaviour; for comparison with old results only |
| `bt_bar_order_seed` | Salt of the deterministic ordering of symbols due on the same bar, default 0 |

## Historical replay fields

Ordinary backtests already use stable ordering; `bt_bar_order_seed` changes the deterministic per-bar symbol ordering. `bt_strict` enables strict historical checks. `bt_no_kline_download` independently disables implicit K-line downloads, but alone does not prove data completeness. Valid `historical_coverage` and both flags form the strict historical replay contract. See the [backtest guide](./backtest.md#strict-replay-and-historical-coverage) for coverage fields and preparation/replay boundaries. Snapshot configuration is read-only; Runtime manages execution accounts separately. Do not switch active tasks by mutating global configuration.

Notification channel `type` currently supports only `wework`, `mail`/`email`, and `telegram`. Root `webhook` configures message templates; it does not enable a generic HTTP channel with `type: webhook`.

Both `retry_delay` and `min_intv_secs` are seconds in the current sender. Retries use the greater interval, minus elapsed time since the last send. `retry_delay: 1000` means about 1000 seconds, not one second. See [notifications](./notifications.md) for complete examples.
