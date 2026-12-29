---
title: "CLI JSON contracts"
---

Machine-readable CLI output is a versioned contract: every document carries a `schema_version`, fields are only added within a version, and a breaking change raises the integer. Nothing printed here contains credentials, DSNs or API keys; messages are redacted before they are written.

| Output | Switch | Channel | `schema_version` |
| --- | --- | --- | --- |
| [Query envelope](#query-envelope) | `--json` | stdout | envelope `version` 1 |
| [`validate`, `explain`](#bot-validate-json-bot-explain-json) | `--json` | stdout (`data`) | 1 |
| [`tool validate-config`](#bot-tool-validate-config-json) | `--json` | stdout (`data`) | 1 |
| [`tool check-account`](#bot-tool-check-account-json) | `--json` | stdout (`data`) | 3 |
| [`tool position-mode`](#bot-tool-position-mode-json) | `--json` | stdout (`data`) | 1 |
| [`tool config-upgrade`](#bot-tool-config-upgrade-json) | `--json` | stdout (`data`) | 2 |
| [`tool migrate-strategy`](#bot-tool-migrate-strategy-json) | `--json` | stdout (`data`) | 3 |
| [`tool compare-orders`](#bot-tool-compare-orders-json) | `--json` | stdout (`data`) | 1 |
| [`tool sdk-imports`](#bot-tool-sdk-imports-json) | `--json` | stdout (`data`) | 1 |
| [`tool db-migrate`](#bot-tool-db-migrate-json) | `--json` | stdout (`data`) | 1 |
| [`version`](#bot-version-json) | `--json` | stdout (`data`) | 1 |
| [`tool factor-analysis`](#bot-tool-factor-analysis-json) | `--json` | stdout (`data`) | 1 |
| [`tool factor-snapshot`](#bot-tool-factor-snapshot-json) | `--json` | stdout (`data`) | 1 |
| [Catalog and coverage queries](#catalog-and-coverage-queries) | `--json` | stdout (`data`) | 1 |
| [Market and reference data reads](#market-and-reference-data-reads) | `--json` | stdout (`data`) | 1 |
| [Factor session queries](#factor-session-queries) | `--json` | stdout (`data`) | 1 |
| [Offline catalogs](#offline-catalogs) | `--json` | stdout (`data`) | 1 |
| [Export and import tools](#export-and-import-tools) | `--json` | stdout (`data`) | 1 |
| [Progress lines](#progress-lines) | `--progress-format json` | stdout or `--progress-fd` | 1 |
| [Fatal error line](#fatal-error-line) | `--error-format json` | stderr | 1 |

## Query envelope

Commands with `--json` print one object: `{"version":1,"data":...}` on success and `{"version":1,"error":{"code":"…","message":"…"}}` when the query itself failed. Exit status `0` is success, `2` an argument, query or output failure. Stdout carries only this JSON document: log lines and other notices go to stderr, so the whole of stdout parses as JSON (every command with `--json` behaves this way). A field documented as a list or map is always written as `[]`/`{}`, never `null` (a few fields are explicitly nullable in the contract, such as `params` of a front-end form in the expression catalog). See [Using the bot CLI](./bot_usage.md).

The `error.code` of a failed query: the query codes of a command (`invalid_artifact`, `no_decision`, `bounds_exceeded` ...) are given as they are; any other failure gets the class code `--error-format json` gives it (see [Fatal error line](#fatal-error-line)), and only a failure without a class is `query_failed`. The `message` of a class code is a fixed, safe text that never quotes the underlying error (no host, user, database name, path or connection string); a failure with a rule code or a field adds `error.details{reason, field}`, the `detail` and `field` of the fatal line. The usual ones: a configuration without a `database` section is `bad_config` (`reason` `database_required`, `field` `database`); no data directory and no configuration is `bad_config` (`reason` `datadir_required`); an unreachable database is `db_conn_failed`; a local QuestDB that is neither running nor installed is `storage_backend_missing`; a configuration file that cannot be read is `io_read_failed`. The exit status is always `2` whatever the class: branch on `error.code`. The catalog and market-data readers (`orm/readmodel`) keep their own `invalid_config`, `database_unavailable` and `database_read_failed`.

## `bot validate --json` / `bot explain --json`

`bot validate --spec formula.yml --json` compiles a standalone factor expression and prints the compile result; `bot explain --spec formula.yml --json` prints the same result for inspecting nodes, warm-up and inputs. Both also accept `--error-format json`.

```json
{"version":1,"data":{
  "schema_version":1, "diagnostics":[], "hash":"…", "timeframe":"1h",
  "outputs":["…"], "nodes":[…], "warmup":{…}, "retention":{…}, "inputs":[],
  "combine":{"Columns":[], "Method":"", "Weights":{}}}}
```

`diagnostics[]` holds the warnings that do not stop compilation (`severity`, `code`, `path`, `line`, `column`, `message`); it is `[]` when there are none. When the expression cannot be compiled (unreadable file, invalid YAML, a non-conforming expression), the error code is `invalid_expression` with exit status `2`, whether the command ran with `--json` or `--error-format json`; `error.details` is `{schema_version, diagnostics[]}` and every diagnostic names the failing path with line and column. A missing `--spec` is `invalid_arguments`, also exit status `2`. Without `--json`, `validate`/`explain` print the compile result as text.

## `bot tool validate-config --json`

Statically validates a backtest configuration the way a submission does, without a database, archive or network. It never fails as a command: a bad configuration is a result with `ok: false`, printed in `data`, and exit status `2`.

```json
{"version":1,"data":{
  "schema_version":1, "ok":false, "engines":[], "strategy_count":0,
  "problems":[
    {"code":"venue_unknown","field":"markets.crypto.venue","message":"markets.crypto.venue: unknown venue \"x\", registered venues: …","severity":"error"}
  ]}}
```

| Field | Meaning |
| --- | --- |
| `ok` | `true` when there is no `error` problem |
| `engines`, `strategy_count` | The engines of `run_policy` and the number of policies; empty/0 when `ok` is false |
| `problems[].code` | Stable rule code, never reworded |
| `problems[].field` | Configuration path the rule rejected (`markets.crypto.venue`, `run_policy[0].name`, `leverage`); empty when the problem is not about one field |
| `problems[].message` | Human text, redacted: connection strings and credential values are masked or left out |
| `execution[]` | Only with `--for live` for a time-series-only live run (omitted otherwise). One entry per traded account that passed: the effective execution declaration `bot trade` really uses: `account`, `topology` (`hub`/`embedded`), `hub` (`in_process`: `bot trade` hosts the Hub itself; `external`: `hub_socket` is set and a running `bot hub` is used; only for topology `hub`), `hub_socket` (external only), `settlement_currency`, `capital`, `leverage`, `margin_rate`, `max_account_margin`, `max_virtual_gross`, `strategy_gross_limit`, `funding_policy`, `store` (embedded topology only: a Hub keeps its ledger under `<datadir>/execution/<hash>/`), `sender_lease_dir` (paths relative to the data directory), `instruments[]{id,sid,source}` `sources` (whether each value came from `config` or was `derived`; `leverage` can also be `not_applicable`, a value clamped for a fully paid account `clamped`) and `fully_paid` (only when true). An account that trades a fully paid market (its venue session is `spot`) has no leverage: `leverage` is 1, `margin_rate` is 1 and `max_virtual_gross`/`strategy_gross_limit` equal the capital, whatever the root `leverage` says (`sources.leverage` is then `not_applicable`, or `derived` when no leverage is written); `margin` sessions, contracts, options and sessions without a market type keep the leverage. An `accounts.<name>.leverage` above 1, a `margin_rate` below 1 or a gross limit above the capital written under `accounts.<name>` for such an account (the shared top-level `execution` is no error but is clamped for that account to `margin_rate` 1 and limits at most the capital, `sources` saying `clamped`) is the error `execution_leverage_unsupported`. No credentials. Additive within the version; `schema_version` stays 1 |
| `execution[].registration` | Registration comparison of a Hub account (`schema_version` 1): `status` (`compared`/`no_data_dir`/`no_registration`/`unreadable`/`embedded`), `reason`, `revision`, `fields[]` (`{field, subject, registered, config, verdict, code, reason}`; `verdict` is `unchanged`/`will_apply`/`will_refuse`/`decided_at_start`; `code` is the `registration_*` rule code of the start) and `not_compared[]` (`{field, reason}`: only what needs the venue's market metadata, now `instrument_descriptors`). The compared fields are the start's own: `account_capital`, `capital` and `strategy_gross_limit` (per strategy), `margin_rate`, `max_account_margin`, `max_virtual_gross`, `leverage`/`margin_mode` (per instrument), `position_mode`, `paper_cash`/`paper_fee`/`paper_slippage`/`paper_funding` (not prod), `exchange`/`takeover` (identity), `instruments` (by symbol). A change refused at start is reported as the fatal code `registration_change_refused` (exit status 3) with the rule code in `detail` and the first field in `field` (additive field) |
| `storage` | With `--for live` and `--for backtest`, **always** present: the backend the database config resolves to `{backend, source, local, questdb_installed, questdb_listening, needs_install}`. `source` is `db_type`, `port`, `assumed_probe`, or `local_default`: a config without `database.url` reports the local default backend of **the machine that runs the command** (QuestDB on 127.0.0.1:8812; TimescaleDB on 127.0.0.1:5432 with `db_type: timescale`), the one a worker's own default layer would supply. A local QuestDB that is neither running nor installed is the warning `storage_backend_missing` for a config with a url and `storage_local_default_missing` for one without; neither is an error, because the machine that starts the bot may not be the one that validates (site-generated configs carry no connection string, it lives in the worker's local layer). No database login, no download |
| `problems[].severity` | `error` or `warning`; warnings (`data_not_checked`, `factor_definition_not_checked`, `secret_in_user_config`) do not make `ok` false |

Problems come from layers that run in order: loading (YAML, unknown keys, types, time range), schema (enums, ranges, required), policies and markets (`NormalizeRuntime` on a copy), then the backtest preflight (strategy names, factor definitions). A later layer runs only when the earlier ones pass; each layer reports all of its problems it can find together.

`--user-level` treats the `--config` files and `--config-data` as user-level configuration: each literal credential in them yields the warning `secret_in_user_config` (`field` is a config path, the message holds no value; values from `${VAR}` are not reported; see [Configuration](./configuration.md#credentials-and-environment-variables)). An unset `${VAR}` is the error `env_var_missing`, an invalid reference `env_var_invalid`; messages name only the field and the variable.

`--for` selects what the configuration is validated for: `backtest` (default, as a backtest submission: time-series policies require a time range and the backtest preflight runs) or `config` (the configuration rules only: keys, types, markets, policies, budgets; no `time_start`/`timerange` is required and no backtest preflight runs; a stated range is still validated, and `engines` and `strategy_count` are reported as usual). Use `--for config` for a configuration that is deployed or archived rather than back-tested. `live`: the configuration rules plus the static pre-flight of a `trade` start that needs no network and no database (`entry.InspectLiveRunSpec`): no time range is required, no backtest preflight runs, and `engines` and `strategy_count` are reported as usual. The pre-flight runs the run plan (`NewRunPlan`: live env only `prod`/`test`/`dry_run`, the explicit `execution` declarations of time-series policies, engine routes, the accounts the policies trade on, the topology; rule codes `live_env`, `embedded_forbidden`, `hub_funding_policy`, any other refusal `live_plan_invalid`), the strategies (registered strategy names `strategy_not_found`, factor definitions and the factor live plan; affected by `--skip-strategy-names`), in `prod` and `test` the broker credential fields of every traded account (`account_credentials_missing`; the fields come from the banexg descriptor), the `api_server` security options and the per-account/user roles (`api_server_invalid`; an unknown role is the warning `role_unknown`) and the notification channels (`rpc_channel_type_unknown`, `rpc_channel_unknown`, `rpc_channel_name_required`). **Checks that need the network are not part of it**: whether the credentials are valid, trade permission, position and margin mode, and the balance against `wallet_amounts` belong to [`tool check-account`](#bot-tool-check-account-json).

`--no-env-expand` rejects `${VAR}` (`env_expand_disabled`) instead of reading the process environment; by default references expand as on any command line. An expanded value never appears in a `message`.

`--skip-strategy-names` leaves out the checks that need compiled strategies: registered time-series strategy names (`strategy_not_found`) and the Go builder of a factor definition (`definition_not_found`; the factor rules behind it are skipped with the warning `factor_definition_not_checked`). Every pure configuration rule still runs, so a site can pre-check a configuration without the strategy binary.

Codes (the list grows; unknown codes must be treated as an opaque `error`):

| Layer | Codes |
| --- | --- |
| Load | `config_not_yaml`, `yaml_syntax`, `datadir_required`, `database_required` (the command needs a database and the configuration has no `database` section), `unknown_key`, `invalid_value`, `time_invalid`, `time_range_required`, `env_var_missing`, `env_var_invalid`, `env_expand_disabled`, `env_literal_not_runnable`, `secret_in_user_config` (warning), `config_invalid` (a rule without its own code) |
| Schema | `required`, `enum_invalid`, `below_min`, `above_max`, `not_a_number`, `advanced_unknown_field`, `advanced_invalid` |
| Policies | `policy_name_required`, `policy_engine_unsupported`, `policy_factor_override`, `policy_key_conflict`, `strategy_id_duplicate`, `capital_weight_invalid`, `capital_weight_missing`, `capital_weight_sum`, `policy_roll_unknown`, `account_unknown`, `account_not_tradable` |
| Markets | `markets_required`, `market_label_invalid`, `market_venue_required`, `market_venue_conflict`, `venue_unknown`, `venue_no_klines`, `venue_no_trading`, `venue_no_testnet`, `profile_required`, `profile_unknown`, `market_type_unknown`, `market_adjust_unknown`, `market_filter_unknown`, `market_unknown`, `base_currency_required`, `base_currency_ambiguous`, `account_venue_invalid` |
| Preflight | `run_policy_required`, `strategy_not_found`, `definition_not_found`, `preflight_failed` (a rule without its own code), `invalid_config` (a load failure whose text is withheld because it can quote input values) |
| Live (`--for live`) | `live_env`, `embedded_forbidden`, `hub_funding_policy`, `live_plan_invalid`, `execution_invalid`, `execution_instruments_empty`, `execution_instrument_invalid`, `execution_settlement_ambiguous`, `execution_capital_missing`, `execution_capital_shared`, `execution_margin_rate_invalid`, `execution_leverage_invalid`, `execution_limit_invalid`, `execution_funding_policy_invalid`, `execution_key_unsupported`, `execution_store_invalid`, `execution_store_duplicate`, `account_credentials_missing`, `account_venue_invalid`, `account_market_type_invalid`, `account_session_ambiguous`, `market_without_account` (warning), `api_server_invalid`, `role_unknown` (warning), `rpc_channel_type_unknown`, `rpc_channel_unknown`, `rpc_channel_name_required` |

## `bot tool check-account --json`

Runs the account check of a `trade` start (credentials, trade permission, position and margin mode, balances; `preflight.CheckAccount` itself) read-only for the tradable accounts of a configuration, **with the credentials of the configuration `env`** (`env: test` uses the `test` credentials against the testnet, `env: prod` the `prod` ones; `--env prod|test` overrides it). A `dry_run` environment holds no credentials, so every account is skipped with `dry_run_env` (add `--env prod|test` to check). It places and cancels nothing, opens no database and takes no account lease, so it can run beside the live bot of the same account (it only creates the venue sessions and reads the market table, balances and account permissions). `--account NAME` checks one account (`invalid_arguments` when it is not a tradable account). No time range is needed; the configuration sources are those of `validate-config` (`--config`, `--config-data`, `--no-default`, `--datadir`, `--no-env-expand`).

Every account is checked and reported per market type of its venue, each on a venue session of that type (the session a `trade` start opens). `--type` selects the market types, with the values of the configuration key `markets.<label>.type`:

| `--type` | Market types checked |
| --- | --- |
| omitted | The types declared by the markets the configuration binds to the account (not the default type of the venue adapter); a market without `type` is checked on, and reported as, the venue default |
| `spot`, `margin`, `linear`, `inverse`, `option` (repeatable or comma separated) | The named types, declared by the configuration or not |
| `all` | Every market type whose account state the venue adapter reads separately (banexg `Describe(venue).AccountMarkets`, e.g. `spot`, `margin`, `linear`, `inverse` for binance) |

A named type that the configuration does not declare and whose account the venue adapter does not read separately is skipped with `market_type_not_offered`; it is never answered by the account of another type. The balance floor of `wallet_amounts` applies to the declared types only, and each account is compared with the capital of its own settlement currency alone (`accounts.<name>.wallet_amounts` first, else the root `wallet_amounts`): when the configuration trades the account on exactly one market type, the balance of that type's wallet must be at least a third of the amount; with several declared types the wallet with the largest balance among them is compared (the amount is not split between wallets, and a unified account reports the same balance on every type), and a floor that is missed makes every declared type `failed`. The check is the same implementation a `trade` start runs. An invalid value (or `all` together with other values) is `invalid_arguments`.

`--ledger-exists true|false` states whether the accounts' ledgers already exist instead of looking under the data directory: for a check that runs on another machine than the bot (the site) while the bot runs on a worker. Omitted, the data directory decides. `capital_issue.ledger_source` reports which was used: `flag` or `datadir`.

Exit status as `validate-config`: `0` all passed (skipped accounts or types do not count as failed), `2` any market type of any account failed (the result is still printed in `data`) or an argument/configuration error (an `error` envelope then).

```json
{"version":1,"data":{
  "schema_version":3, "env":"prod", "selection":"all", "ok":false, "checked":1, "failed":1, "skipped":1,
  "accounts":[
    {"account":"main","venue":"binance","status":"failed","market_types":[
      {"market_type":"spot","markets":[],"status":"passed","trade_allowed":true,
       "summary":"main Trade:Yes …","errors":[],"warnings":[]},
      {"market_type":"linear","markets":["crypto"],"status":"failed","position_mode":"oneway","position_policy":"oneway","margin_mode":"cross","trade_allowed":true,
       "summary":"main Trade:Yes …","errors":["Balance fetch failed: [Unauthorized] invalid key ***"],"warnings":[]}
    ]},
    {"account":"paper","venue":"binance","status":"skipped","reason":"no_credentials","market_types":[]}
  ]}}
```

| Field | Meaning |
| --- | --- |
| `env` | The environment that was checked: `prod`, `test` or `dry_run` (nothing to check) |
| `selection` | How the market types were selected: `declared` (`--type` omitted), `all` or `explicit` (types were named) |
| `ok` | `true` when no market type of any account failed |
| `checked`, `failed`, `skipped` | Accounts checked, failed and skipped (`checked` excludes skipped ones) |
| `accounts[].status` | The account as a whole: `failed` when a market type failed, else `passed` when one passed, else `skipped` |
| `accounts[].reason` | Why the whole account was skipped: `no_credentials` (no credentials in that environment, e.g. a paper account), `dry_run_env` (the environment is `dry_run`) or `no_trading_venue` (no market with a broker is bound to the account); `market_types` is `[]` then |
| `accounts[].venue` | The trading venue of the account |
| `accounts[].market_types[]` | One entry per checked market type (always present); the fields below are inside it |
| `market_type` | The market type of the venue session (`spot`/`margin`/`linear`/`inverse`/`option`) |
| `markets[]` | Labels of the configured markets that declare the type; `[]` for a type selected by `--type` only |
| `status`, `reason` | `passed`, `failed` or `skipped` for the type; the skip reason is `market_type_not_offered` |
| `position_mode`, `account_mode`, `margin_mode` | Modes the venue reports (`oneway`/`hedge`; `margin_mode` is `cross`/`isolated`/`mixed`); omitted when the venue does not report them |
| `trade_allowed`, `withdraw_allowed`, `ip_any` | Permissions the venue reports; omitted when not reported (unknown is not false) |
| `clock_offset_ms` | Venue clock minus host clock in milliseconds, measured around one request to the venue's time endpoint; omitted when the venue offers none. Beyond 1000 ms a warning is added (additive field, `schema_version` stays 3) |
| `capital_issue` | Present when the capital declared for the account in its settlement currency (`wallet_amounts`, `accounts.<name>.wallet_amounts` first) is larger than the balance the venue reports (the largest of the declared types): `{code, message, currency, capital, balance, floor, below_floor, ledger_exists, ledger_source}`, `code` is `capital_exceeds_balance`, `floor` is a third of the capital. The command decides like a start does: it only checks that the derived ledger store file of the account exists (nothing is opened or locked; the `store` of an embedded account, `<data dir>/execution/<hash of the account key>/ledger.db` for a Hub account) and `ledger_exists` says which case was assumed. A balance between `floor` and the capital (`below_floor` `false`) fails the type when there is no ledger (`ledger_exists` `false`), with `[capital_exceeds_balance] message` in `errors`: the first start, which creates the ledger, would be refused (Go error value `account.ErrCapitalExceedsBalance`, CLI error code `low_funds` with `detail` `capital_exceeds_balance`). With a ledger (`ledger_exists` `true`) the same text is only in `warnings`, the type passes and the exit code is unaffected: the engine starts, down to `floor`. A balance below `floor` (`below_floor` `true`) refuses every start, ledger or not, and the text is the single "Balance below 1/3 of wallet_amounts" error. The answer is exact only when the check runs with the data directory of the bot (`--datadir` or the same configuration): or state it with `--ledger-exists` (`ledger_source` is `flag`; `datadir` when omitted): on another host or data directory without that flag no ledger is found and the case is taken as "no ledger". A live start only warns: the creation of the ledger decides (`ledger_exists` is always `false` there) (additive field, `schema_version` stays 3) |
| `summary` | The one-line summary of the start-up log |
| `errors[]`, `warnings[]` | Redacted single-line texts: every credential value of the configuration and connection strings are masked, no call stacks |

Per market type of a contract session, `position_policy` is the `position_mode` setting of the account (`oneway`, `hedge` or `auto`) and `position_issue` is present when the reported `position_mode` does not satisfy it: `{code, message, policy, reported, switch_to, switchable}`, with `code` one of `position_mode_mismatch`, `position_mode_unsupported` or `position_mode_unknown`; the same text is also in `errors` as `[code] message`. `switchable` says the venue adapter can switch the account.

Real samples of the position-mode fields (the content of `data`, without the `{"version":1,"data":…}` envelope) are produced by the engine's own check path (`preflight.CheckAccounts`, the implementation a live start uses) against offline venue doubles, kept in the source repository under `entry/preflight/testdata/check_account_position_mode/`: `oneway_account.golden.json` (a one-way account), `hedge_account.golden.json` (a hedge account) and one file per issue: `position_mode_mismatch.golden.json`, `position_mode_unsupported.golden.json` and `position_mode_unknown.golden.json`. The test `TestCheckAccountPositionModeSamples` compares them byte for byte, so a changed field fails it; `UPDATE_GOLDEN=1 go test ./entry/preflight -run TestCheckAccountPositionModeSamples` regenerates them. The command itself has no offline mode: `bot tool check-account` always reads the accounts from the venue, so without a venue connection these files are the samples of the contract.

## `bot tool position-mode --json`

Switches the position mode of the exchange account, explicitly and only on request: `bot tool position-mode --account <name> --set oneway|hedge [--env prod|test]`. The command takes the account send lease (the same one a production bot's fenced sender holds; the lease directory is `execution.sender_lease_dir`, default `<data dir>/execution/leases`): while the bot of the account runs it fails with `account_in_use`, and the account is switched from the bot's Dashboard (board > Position mode) instead, where the account owner runs the switch; use the command with the bot stopped. A testnet (`env: test`) robot holds the lease of the testnet identity, so exclude it with `--env test` (or `env: test` in the configuration); Hub robots have no venue session and no such lease, so the command cannot exclude them. The venue refuses while the account has open positions or open orders (error `open_positions_or_orders`), a key that may not change the mode gives `no_permission`, and a venue without the capability `unsupported`. After the switch the account is judged against its `position_mode` setting again.

```json
{"version":1,"data":{"schema_version":1,"switched":[
  {"account":"main","venue":"binance","market_type":"linear","policy":"oneway","before":"hedge","after":"oneway","changed":true}
]}}
```

Exit status: `0` the account now satisfies its setting, `2` it still does not (`issue` is set, as in `check-account`) or an argument error.

## `bot tool config-upgrade --json`

Rewrites an old configuration YAML (v0.9.x and earlier shapes) to the current shape. The input is a file path or `-` for stdin and is never modified; `--out FILE` writes the YAML to a file (not the input).

```json
{"version":1,"data":{
  "schema_version":2, "changed":true, "valid":true,
  "applied":[{"rule":"exchange-name-to-venue","from":"exchange.name","to":"markets.<label>.venue: binance"}],
  "removed":[{"key":"low_cost_action","reason":"the minimum order size comes from the instrument rule set"}],
  "review":[{"key":"stake_currency","reason":"stake_currency has 2 currencies: only the first (USDT) became base_currency ..."}],
  "notes":[{"key":"bt_compat","message":"bt_compat: v0.9 switches on ... remove the key to get the current defaults ..."}],
  "yaml":"markets:\n  crypto: ..."}}
```

| Field | Meaning |
| --- | --- |
| `changed` | `false` (and `yaml` equals the input) when the configuration already has the current shape; the command is idempotent |
| `valid` | `true` when the upgraded YAML passes the same strict load and market/policy rules as `tool validate-config` (backtest-only rules such as the time range are not part of it) |
| `applied[]` | `rule` (stable id), `from` (old key path), `to` (new path, with the new scalar where it is not a secret) |
| `removed[]` | A key dropped because the current schema has no equivalent: `key`, `reason`. Keys the schema no longer declares are removed with a generic reason |
| `review[]` | A decision the upgrader could not make mechanically (`key`, `reason`); when `valid` is false it also lists the validation problems left (`key` is the field) |
| `notes[]` | Statements that ask for no decision (`key`, `message`): what the upgrader added and how to undo it (`bt_compat: v0.9`: remove the key for the current defaults) |
| `yaml` | The upgraded document. It carries the values of the input (credentials included) exactly as the input did; the report fields never carry values |

The report is deterministic: the same input always yields byte-identical YAML and report (keys are visited in sorted order; when one account nests the credentials of several venues, "still invalid after the upgrade" always names the first venue by account name and venue name). How the validity check reads variables is described under the expansion policy in [Configuration](./configuration.md#credentials-and-environment-variables); the command line expands everything, an embedding host calls `config.UpgradeConfig(raw, config.EnvDisabled())`.

Exit status is `2` when `valid` is false (the result is still printed). Rule ids: `env-backtest-to-dry-run`, `exchange-name-to-venue`, `exchange-items-to-venues`, `market-type-to-type`, `contract-type-to-kind`, `extra-markets-to-markets`, `stake-currency-to-base-quote`, `account-credentials-to-venue`, `pair-params-colon-shorthand`, `timeframes-to-run-timeframes`, `bt-compat-preset`; the list grows.

## `bot tool migrate-strategy --json`

The batch conversion command (see the [upgrade guide](./upgrade_guide.md)): the arguments are one or more directories or files; `.go` strategies are rewritten by the [strategy API migration](./strat_api_migration.md), old configuration `.yml` files by the rules of `config-upgrade` (an old backtest configuration gets `bt_compat: v0.9`, `--bt-compat never` turns that off). `--out DIR` writes into a new directory and leaves the inputs untouched, `--dry-run` only reports; `--diff` (unified diff, text output only) cannot be combined with `--json`.

```json
{"version":1,"data":{
  "schema_version":4, "dry_run":true,
  "files":[
    {"path":"strats/demo.go","kind":"strategy","status":"converted_manual","applied":8,
     "sites":[{"line":29,"new_line":41,"severity":"manual","rule":"manual","reason":"OnWsTrades: merge into OnData (ev.Role) by hand","suggest":"..."}],"notes":[]},
    {"path":"bt.yml","kind":"config","status":"converted","applied":7,
     "sites":[{"key":"kline_source","severity":"review","rule":"key-removed","reason":"reserved key that no entry read"}],
     "notes":[{"key":"bt_compat","message":"bt_compat: v0.9 switches on ... remove the key to get the current defaults ..."}]}],
  "summary":{"files":2,"converted":1,"converted_manual":1,"unchanged":0,"failed":0,"manual_sites":1,"review_sites":1},
  "needs_manual":true}}
```

| Field | Meaning |
| --- | --- |
| `files[]` | One entry per processed file, sorted by `path` (prefixed with the argument directory's name when there are several arguments); a `.yml` in a directory that is not a banbot configuration does not appear |
| `kind`, `status` | `strategy`/`config`; `converted` (rewritten, nothing left to do), `converted_manual` (has `manual` sites), `unchanged`, `failed` (`error` says why; the other files are still converted) |
| `applied` | Number of rewrites applied to the file |
| `sites[]` | Places that need attention: a `line` (of the **original** file, before the conversion) and a `new_line` (of the same site in the **converted** file: the conversion adds, removes and moves lines, so they usually differ, and they are equal when nothing above the site changed the line count; always present while the site survives the conversion, omitted only when the conversion removed the code of the site) for a strategy, a `key` path for a configuration; `severity` is `manual` (blocks the exit status) or `review` (only asks for a look); `rule`, `reason`, and a `suggest` replacement that can be used as it is (optional). A `pkg.Name` outside the stable import set is reported with rule `outside-stable-set`; a key removed from a configuration with rule `key-removed`, so an unknown key always appears here and is never dropped silently |
| `notes[]` | Statements that ask for no decision (`key`, `message`) |
| `lint[]` | Findings of the static strategy check (`strat/lint`) on the converted source of a strategy, omitted when empty: `rule`, `severity` (`high`/`medium`/`low`), `line` (in the **converted** file), `message`, `suggest`. Advisory: they never change the file or the exit status. Rules: `no-exit-path` (positions are opened, nothing ever closes them: a buy-and-hold stub), `info-callback-order` (an order placed in an auxiliary callback that never calls `ProcessJobOrders`, so the queued order is dropped), `od-chg-new` (`OdChgNew` is never dispatched), `stop-price-vs-distance` (a price level given to a distance option or a distance given to a price field), `highest-includes-current` (a `Highest`/`Lowest` window that contains the current bar compared with the current price), `constant-zero-variable` (an indicator placeholder initialised with 0 and never updated), `pure-stop-no-bars` (a pure `Stop` entry without `StopBars`) |
| `summary`, `needs_manual` | Counts per status and severity; `needs_manual` is `true` when any file failed or has a `manual` site, and the exit status is then `1` with the result still in `data` |

`schema_version` 4: until version 3 `sites[].line` was the line in the converted file for a `manual` site and the line in the intermediate source of the rewrite pass that found it for a `review` site; it is now always the line in the original file, and `new_line` is new.

The output carries paths, rule ids, line numbers, key paths and fixed texts only, never source text or configuration values. A missing path, `--diff` together with `--json` or an invalid `--bt-compat` value is `invalid_arguments` (exit status `2`).

## `bot tool compare-orders --json`

Compares two backtest outputs (directories or `orders.csv` files) order by order, to verify that a converted strategy and configuration reproduce the old engine's result. Orders are keyed `symbol|entry time|direction|entry tag#n`; exit time and tag, timeframe and strategy must be equal, prices and amounts within a relative 1e-9, money within an absolute 2e-6; when both sides have a `detail.json`, the total profit, the maximum drawdown (1e-3 percentage points) and the order count are compared too.

```json
{"version":1,"data":{
  "schema_version":1, "equal":true, "old_orders":21, "new_orders":21,
  "only_old":[], "only_new":[], "mismatches":[], "explained":[], "unused_explanations":[],
  "old_total_profit":268.0758764, "new_total_profit":268.0758764,
  "max_diff":{"entPrice":0,"profit":1.0e-8},
  "detail":{"old_total_profit":268.07587639, "new_total_profit":268.07587639, "old_max_drawdown_pct":0.0713, "new_max_drawdown_pct":0.0713, "old_order_num":21, "new_order_num":21, "equal":true}}}
```

`mismatches[]` entries are `{key, field, old, new}`; differences recorded in the `--explained` file (`[{"key","field","reason"}]`) are listed under `explained[]` instead, and an entry that matched no difference under `unused_explanations`. The exit status is `1` when the orders differ (the result is still in `data`) and `0` when they are equal.

## `bot tool sdk-imports --json`

The stable import set of strategy projects ([Stable import set](./strat_custom.md#sdk_imports)), generated from the definitions the architecture guard enforces, so an allowlist can be synced instead of copied.

```json
{"version":1,"data":{"schema_version":1,"module":"github.com/banbox/banbot","packages":[
  {"import_path":"github.com/banbox/banbot/factor/research","mode":"symbols","names":["ComboSpec","Equal"],
   "symbols":[{"kind":"const","name":"Equal"},{"kind":"type","name":"ComboSpec"}]},
  {"import_path":"github.com/banbox/banta","mode":"module"}]}}
```

`mode` is `package` (whole exported surface, listed in `symbols`), `symbols` (only `names` and the methods of listed types; the data-model packages `orm`, `orm/ormo`, `orm/fin`, `orm/catalog`, and the symbol-limited `strat` (the whole package minus its engine-side exports), `banexg`, `banexg/errs`, `banexg/log`, `go.uber.org/zap` and `gonum.org/v1/gonum/optimize` (without `Printer`/`NewPrinter`, which hold a write handle to the standard output) are of this kind too; packages of other modules carry their full `import_path`) or `module` (another module pinned by `go.mod`). `kind` is `func`, `type`, `const`, `var` or `method` (`Type.Method`). Packages are sorted by `import_path`, symbols by kind and name. Without `--json` the command prints one line per package.

## `bot tool db-migrate --json`

Lists the schema steps a start-up would run, without executing or writing anything (`--plan`, the default). `--apply` runs them, destructive steps included, and returns the same shape with `mode: "apply"`; once the schema is migrated, the instruments carried over from the old `exsymbol` catalog (identity and listing times only) get the base, quote and settlement currencies their symbols name, counted in `instruments_completed`. See [schema protection](./database.md#schema-protection).

```json
{"version":1,"data":{
  "schema_version":1, "mode":"plan", "applied":false, "resulting_version":13,
  "plan":{"schema_version":1, "backend":"timescaledb", "current_version":13, "target_version":15,
    "pending_versions":[14,15], "requires_migrate":true,
    "steps":[{"version":14,"seq":2,"kind":"delete","tables":["adj_factors"],"destructive":true,
      "description":"delete rows of adj_factors","statement":"DELETE FROM public.adj_factors",
      "affected_rows":42,"requires_migrate":true}]}}}
```

| Field | Meaning |
| --- | --- |
| `mode`, `applied`, `resulting_version` | `plan` or `apply`; whether migrations ran; the schema version after the command (the current one for a plan) |
| `instruments_completed` | Instruments `--apply` gave currencies to (0 for a plan); the rule facts (tick, lot, calendar ...) wait for the first market sync, see `facts_pending` of [`tool symbols`](#catalog-and-coverage-queries) |
| `plan.backend` | `timescaledb` or `questdb` |
| `plan.requires_migrate` | `true` when a step needs `database.migrate: true` (or `--apply`) |
| `steps[].version` | Migration version; `0` marks the create-if-missing passes that run at every start |
| `steps[].kind` | `create`, `alter`, `rename`, `drop`, `delete`, `truncate`, `insert`, `update`, `other` |
| `steps[].destructive` | The step removes rows or tables, or renames data |
| `steps[].affected_rows` | Row count of the touched tables (an upper bound for conditional deletes); `null` when not counted or not readable in time |

Failures are query errors (exit `2`): `database_unavailable`, `plan_failed`, `migration_failed`, `read_only`, `invalid_config`, `invalid_arguments`. Through `--error-format json` the database kinds `db_read_only` (a write on a read-only storage) and `db_migration_required` exit with status 4.

## `bot version --json`

Compiled-in constants only; no database, file or network is touched.

```json
{"version":1,"data":{
  "schema_version":1, "version":"v1.0.0-beta.2", "ui_version":"v1.0.0-beta.2",
  "bt_feature_level":18, "wire_version":1, "exec_schema":6,
  "migrations":{"postgres":{"latest":15,"versions":[1,2,"…"]},"questdb":{"latest":9,"versions":[1,3,"…"]}},
  "go_version":"go1.26.8", "os":"darwin", "arch":"arm64",
  "build":{"module":"github.com/banbox/banbot","vcs_revision":"…","vcs_time":"…","vcs_modified":false}}}
```

`bt_feature_level` is `core.BtFeatureLevel` (backtest capability level, see [the backtest guide](./backtest.md)); `wire_version` is the BanIO wire version (peers of another version refuse each other); `exec_schema` is the execution store schema this build reads and writes; `migrations.*.versions` are the `-- version N` sections of the embedded PostgreSQL/TimescaleDB and QuestDB migration scripts. `build` is the VCS stamp the Go toolchain embeds; its fields are empty/false for `go run` or builds without VCS information.

## `bot tool factor-analysis --json`

`bot tool factor-analysis RUN_DIR --json` prints the single-factor analysis: per strategy, factor column and label horizon the IC, rank IC and quantile returns (quintiles by default), plus the turnover of the top quantile, and the IC significance, layered backtest, decay, groups, redundancy and factor returns (see [Extended fields](#extended-fields)). It reads the `evaluation` events of the `events.jsonl` in a factor run directory (the output of `research --out` or a factor `backtest --out`, located through `run-manifest.json`; a directory without a manifest is read as `RUN_DIR` or `RUN_DIR/run` `events.jsonl`), the per-decision cross sections `research.Evaluate` computed during the run, and aggregates them with the same accumulator as `Summary` in `run.json`, so the means and IR equal `run.json`. It does not connect to a database or recompute factors. Every factor strategy has a default label named after its decision timeframe (such as `1h`, horizon equal to the decision interval); with `research: {labels: []}` there are no evaluation events and `strategies` is an empty array. An older `events.jsonl` without `StrategyID` is grouped under one empty `strategy_id`.

```json
{"version":1,"data":{
  "schema_version":1, "quantiles":5,
  "strategies":[{"strategy_id":"momentum","evaluations":3,"decisions":3,"columns":[{
    "column":"momentum","mean_coverage":1,
    "top_quantile_turnover":{"mean":0,"series":[{"decision_time":200,"value":0}]},
    "mean_rank_autocorrelation":1,
    "labels":[{"label":"r10","horizon_ms":10,"sections":3,"matured_sections":3,"unmatured_sections":0,
      "mean_long_short":0.08,"long_short_ir":null,
      "mean_ic":1,"mean_rank_ic":1,"ic_ir":null,"rank_ic_ir":null,
      "quantile_means":[0.015,0.035,0.055,0.075,0.095],
      "series":[{"decision_time":100,"as_of":110,"pairs":10,"ic":1,"rank_ic":1,
        "quantile_returns":[0.015,0.035,0.055,0.075,0.095],"long_short":0.08,"monotonicity":1}]}]}],
    "portfolio":[{"label":"r10","horizon_ms":10,"kind":"executable-return","mean_gross":0.0425,"mean_net":0.04175,
      "mean_one_way_turnover":0.375,
      "series":[{"decision_time":100,"as_of":115,"gross":0.045,"net":0.044,"one_way_turnover":0.5,"costs":0.001}]}],
    "correlations":{"columns":["momentum","value"],"matrix":[[1,-0.09],[-0.09,1]],"sections":[[3,3],[3,3]]}}]}}
```

| Field | Meaning |
| --- | --- |
| `quantiles` | Number of quantiles, taken from the run's `research.quantiles` (2-50, default 5); every `quantile_means`, `quantile_returns` and the layer count of `layers` below equal it |
| `strategies[].strategy_id`, `evaluations`, `decisions` | Strategy id; number of evaluation events (one per decision and matured horizon); number of distinct decision times among them |
| `columns[].column` | Factor column (a plan output, or the combined `score`) |
| `mean_coverage` | Mean share of the evaluation universe with a valid factor value, 0-1 |
| `top_quantile_turnover` | Turnover of the top quantile (the highest 1/`quantiles` of factor values) between consecutive decisions: `0` same members, `1` all replaced; `series` starts at the second decision, `mean` is `null` without a previous decision |
| `mean_rank_autocorrelation` | Mean correlation of the factor ranks of consecutive decisions; `null` when none |
| `labels[].label`, `horizon_ms` | Label (return horizon) name; the horizon in milliseconds (0 for older events that did not record it). The `labels` of one factor column are ordered by horizon then name, so their `mean_ic` values are the IC decay curve |
| `sections`, `matured_sections`, `unmatured_sections` | Number of valid IC sections; decisions whose label of this horizon matured and was evaluated; decisions the strategy evaluated for another horizon but whose label of this horizon has not matured. An unmatured cross section is excluded for that horizon only and never fails the artifact |
| `mean_long_short`, `long_short_ir` | Mean of the long-short series (mean label return of the highest quantile minus the lowest), and mean over standard deviation (same rule as `ic_ir`) |
| `mean_ic`, `mean_rank_ic`, `ic_ir`, `rank_ic_ir` | Mean IC and rank IC, and mean over standard deviation, not annualized (needs at least 2 sections and a nonzero variance, else `null`) |
| `quantile_means` | Length `quantiles`: mean over sections of each quantile's label return; item 1 is the quantile of the lowest factor values |
| `portfolio[]` | Portfolio level (realized return of the target weights per label horizon): `label`, `horizon_ms`, `kind` (`executable-return` or `close-to-close`; the latter is a statistical return, not an executable one), `mean_gross`, `mean_net` (after costs), `mean_one_way_turnover`, `series[]` (`decision_time as_of gross net one_way_turnover costs`; `gross`/`net` are `null` when a nonzero position had no matured visible label). A label that never had a position (no target weights) is omitted, so a run without a portfolio gives an empty array |
| `correlations` | Mean over decisions of the cross-sectional (Pearson) correlation between factor columns: `columns[]` and the same-ordered `matrix[i][j]` (diagonal 1, `null` without any valid section) and `sections[i][j]` (decisions in the mean) |
| `series[]` | Per decision time: `decision_time`, `as_of` (when the label matured and became visible), `pairs` (instruments with both a valid factor value and label), `ic`, `rank_ic`, `quantile_returns` (length `quantiles`), `long_short` (highest minus lowest quantile, `null` when either is missing), `monotonicity` (correlation of the quantile returns with the quantile index) |

Unavailable numbers (too few samples, a constant column) are `null`, never 0. A decision whose label has not matured has no section for that horizon (counted in `unmatured_sections`); horizons mature independently. Sections of overlapping labels (horizon longer than the decision interval) are not independent samples, so `ic_ir` is not a significance claim; read significance from `ic_stats` below. Added fields do not bump `schema_version`; older events without these fields still analyze, and the matching objects are `null` or empty arrays.

### Extended fields

These objects hang off the levels above and are aggregated from the evaluation events of the run (the settings `research.quantiles`, `lags` and `group` are in [the factor guide](./factor.md#single-factor-analysis)).

```json
"labels":[{"label":"16h", "...":"...",
  "ic_stats":{"samples":240,"mean":0.021,"overlap_known":true,"lag":15,"std_err":0.009,"t_stat":2.3,"p_value":0.03,
    "effective_samples":31.2,"std":0.11,"skewness":-0.2,"excess_kurtosis":0.4,"positive_share":0.58,"adjusted_p":0.09},
  "rank_ic_stats":{"...":"..."},
  "layers":{"quantiles":5,"periods":1,"decision_times":[0],"end_times":[0],
    "layers":[{"layer":"q1","gross_nav":[1.0],"net_nav":[1.0],"total_return":0.1,"sharpe":0.8,"max_drawdown":0.2}]},
  "groups":[{"group":"defi","unlabeled":false,"decisions":240,"sections":240,"mean_pairs":8.4,"share_of_pairs":0.3,
    "mean_ic":0.03,"mean_contribution":0.008}]}],
"decay":{"lag_curves":[{"label":"1h","horizon_ms":3600000,"points":[{"lag":0,"sections":200,"mean_ic":0.03,"mean_rank_ic":0.04,"retention":1}],
  "half_life":{"decisions":3.1,"ms":11160000,"rate":0.22,"r2":0.97,"points":4}}],
  "autocorrelation":[{"lag":1,"sections":239,"mean":0.9}],"autocorrelation_half_life":{"points":0,"reason":"too-few-points"},"median_decision_ms":3600000}
```

**`ic_stats`, `rank_ic_stats`** (under `labels[]`, one for the IC and one for the rank IC) test "the mean IC is zero". With fewer than 10 valid IC sections the whole object is `null`.

| Field | Meaning |
| --- | --- |
| `samples`, `mean`, `std`, `positive_share` | Valid sections; mean IC; sample (n-1) standard deviation; share of sections with an IC above 0 |
| `overlap_known` | `true` when the event recorded the label horizon so the overlap can be computed. When `false` (older events) `lag` is 0 and `std_err`, `t_stat`, `p_value`, `effective_samples` and `adjusted_p` are all `null`: no naive test is given |
| `lag` | Overlap lag `ceil(horizon / median decision spacing) - 1`: how many following decisions have a label window overlapping the current one. 0 when the horizon is not longer than the spacing |
| `std_err` | Standard error of the mean: the plain one without overlap (`lag` 0); with overlap Newey-West (Bartlett weights) with bandwidth `2 × (lag + 1)` and the variance scaled by `samples / (samples - bandwidth)`, which keeps the false-positive rate on pure noise near the nominal level. It is `null` (with `t_stat`, `p_value`, `effective_samples`) when the overlap is unknown, the IC series has zero variance, or `samples / (lag + 1) < 10`, i.e. the series spans fewer than 10 non-overlapping label windows (the estimate would be biased low and report significance that is not there) |
| `t_stat`, `p_value` | `mean / std_err`; two-sided Student-t p-value with `samples - 1` degrees of freedom, or `samples / (2 × (lag + 1))` with overlap |
| `effective_samples` | `samples` times the naive over the HAC variance, capped at `samples`: how many independent decisions the series is worth |
| `skewness`, `excess_kurtosis` | Skewness and excess kurtosis (moment estimators); `null` for a constant series |
| `adjusted_p` | Benjamini-Hochberg adjusted `p_value` (false discovery rate). The family is only the factor columns (the composite `score` included) and labels of this strategy in **this run**, IC and rank IC adjusted separately; parameter, strategy or other-run trials are not in it, so the selection bias is still understated. `null` when `p_value` is `null` |

**`layers`** (under `labels[]`) is the net-value backtest of the quantile portfolios; `null` for events written without it and for a column with one value for the whole section (such as `exposure_scale`, which has no order). The portfolios rebalance only at non-overlapping decisions (at least one label horizon after the previous rebalance) and are held to the end of that label, so the per-period returns can be compounded. `periods` is the number of rebalances; `decision_times` and `end_times` are the shared time axis (the rebalance decision and the end of its period); `gross_nav` and `net_nav` of every `layers[]` entry have the same length, each point being the nav after that period (the starting 1 is not included).

| Field | Meaning |
| --- | --- |
| `layers[].layer` | `q1`..`qN` (`q1` holds the lowest factor values, each layer equal weighted and fully invested) and `long_short`: the highest layer long and the lowest short with 0.5 notional on each side (gross exposure 1, so its return is **half** of the `long_short` of the sections), paying the costs of both legs |
| `gross_nav`, `net_nav` | Nav before and after costs; the cost of a period = (fee rate + slippage rate, `manifest.costs`) x two-way turnover `sum|dw|` (twice the one-way turnover) |
| `total_return` | Final net nav minus 1 |
| `annual_return` | Compounded over the elapsed calendar time; `null` for a span under 30 days, fewer than 2 periods or a wiped-out nav |
| `annual_volatility`, `sharpe`, `sortino` | Scaled by periods per year = periods / elapsed years (365-day year, risk-free 0); same conditions as `annual_return`; `sharpe` is `null` at zero volatility and `sortino` without a losing period |
| `max_drawdown`, `calmar` | Largest peak-to-trough fall of the net nav (positive); `annual_return / max_drawdown`, `null` when either is unavailable or there is no drawdown |
| `win_rate`, `profit_loss_ratio` | Share of periods with a positive net return; mean win / absolute mean loss, `null` without a winning or a losing period |
| `mean_turnover`, `total_cost` | Mean one-way turnover per rebalance (against the drifted previous holdings; the first build is 1; `long_short` averages the two legs); sum of the per-period costs (fractions of NAV) |
| `missing_returns`, `empty_periods` | Member-periods held flat (return 0) because they had no realized label return; periods in which a layer had no members and sat in cash |

**`groups[]`** (under `labels[]`) is non-empty only when `research.group` is configured; one entry per group, ordered by name with the unlabeled group last.

| Field | Meaning |
| --- | --- |
| `group`, `unlabeled` | Group name; `unlabeled: true` is the group formed by the instruments without a group, its `group` is empty so it can never be confused with a named group |
| `decisions`, `sections` | Decisions in which the group had at least one valid pair; of those, the decisions with a valid IC |
| `mean_pairs`, `share_of_pairs` | Mean pair count over the decisions the group is present in; the group's pairs over all pairs of all decisions (absent decisions count as 0) |
| `mean_ic`, `mean_rank_ic`, `rank_ic_ir` | Mean IC and rank IC inside the group, and the mean over standard deviation of the rank IC |
| `mean_return` | Mean of the within-group mean label return |
| `mean_factor_rank` | Mean position of the group's members in the factor ranking of the **whole** cross section, 0 lowest, 1 highest, 0.5 neutral: it shows a group the factor systematically favors or avoids |
| `mean_contribution` | The group's part of the **whole cross section's mean IC**; the contributions of all groups sum to `mean_ic` (exactly additive). A decision in which the group is absent contributes 0 |
| `mean_long_short` | Inside the group, the top third by factor value minus the bottom third, mean label return; a decision with fewer than 6 pairs in the group has no value |

**`decay`** (under a factor column) describes how the factor fades under **delayed execution**; `null` without delay data (no `research.lags` configured, or not enough decisions yet). The delay is counted in decisions and measures the factor value frozen `lag` decisions earlier against the current label, independent of the label horizon.

| Field | Meaning |
| --- | --- |
| `lag_curves[]` | One per label with delay data: `label`, `horizon_ms`, `points[]`, `half_life` |
| `points[].lag`, `sections` | Delay in decisions (0 is no delay, taken only over the decisions that have delay data); decisions with a valid rank IC at this delay |
| `points[].mean_ic`, `mean_rank_ic` | Mean IC and rank IC at this delay |
| `points[].retention` | Mean rank IC at this delay over the mean rank IC at delay 0 over the same decisions, so the early decisions without a delayed value do not mix into the ratio; `null` when that baseline is 0 or empty; always 1 at delay 0 |
| `half_life` | Exponential fit of `retention` by delay (least squares of `ln|retention|` on the delay over the points of the same sign as delay 0, at least 3 points, a positive rate): `decisions` (how many decisions of delay halve the rank IC, `ln2 / rate`), `ms` (times the median decision spacing, `null` when unknown), `rate`, `r2`, `points` (points used). When no fit is possible all numbers are `null` and `reason` is `too-few-points`, `no-baseline` (delay 0 missing or 0) or `no-decay` (the fitted rate is not positive); a successful fit has no `reason` |
| `autocorrelation[]` | Mean cross-sectional rank correlation between the factor and its value `lag` decisions earlier (`lag`, `sections`, `mean`); lag 0 is 1 by definition |
| `autocorrelation_half_life` | Same shape, fitted on the autocorrelation curve |
| `median_decision_ms` | Median spacing of the decision times; `null` with fewer than two decisions |

**`redundancy`** (strategy level) lists factor columns that carry the same information and is **a report only**: nothing is removed from the run or the results. `null` with fewer than two non-`score` factor columns; `score` is a combination of the others and is left out. Columns are clustered hierarchically with complete linkage on `|mean cross-sectional correlation|` (`correlations`): two clusters merge only while every cross pair has a similarity of at least `threshold` (0.7), so every pair inside a cluster meets it; a `null` correlation is not similar.

| Field | Meaning |
| --- | --- |
| `clusters[]` | Groups of two or more columns: `columns` (sorted by name), `max_abs_corr`, `mean_abs_corr` (over the pairs of the cluster), `representative`, `representative_label`, `dropped[]` |
| `representative` | The column with the highest `|rank_ic_ir|` on `representative_label` (the shortest-horizon label on which at least one member has a rank IC IR), ties by name; both are empty when no member has one. It is chosen on the sample the factors were evaluated on, so it is a suggestion that needs out-of-sample confirmation |
| `dropped[]` | The other columns of the cluster: `column`, `correlation` (to the representative, sign kept), `inverted` (negative correlation: the same information with inverted direction) |
| `independent[]` | Columns that joined no cluster |

**`factor_returns[]`** (strategy level, one entry per label, ordered by horizon) are Fama-MacBeth style factor returns: at each decision the label returns are regressed on **all factor columns at once** (each column z-scored across the sample, plus an intercept), and the slope of a column is the return per one cross-sectional standard deviation of exposure while the others are held fixed. `score` is not part of it. This is an in-sample description, not a causal effect and not a forecast; the single-factor IC ignores the other factors and this regression controls for them, so a factor that only proxies a correlated one shows a large IC and a small factor return.

| Field | Meaning |
| --- | --- |
| `label`, `horizon_ms`, `sections` | Label; horizon; decisions with a valid regression |
| `hac_lag` | HAC lag, computed like `ic_stats.lag` (median spacing of the regression decisions) |
| `mean_instruments`, `mean_r2`, `mean_adj_r2`, `mean_intercept` | Mean complete-case instruments, mean R2, adjusted R2 and intercept; R2 is `null` when the labels are constant |
| `decision_times`, `r2` | Time axis aligned with every factor's `returns`, and the R2 per decision |
| `factors[].factor`, `sections` | Factor column; decisions in which the column was regressed. A decision in which the column covers less than half of the labelled instruments, has no variance or is collinear with the others has `null` for it and is not counted; a regression with fewer than 3 complete cases per parameter (intercept included) is invalid as a whole |
| `mean`, `ir`, `positive_share` | Mean factor return per standard deviation of exposure; mean over standard deviation; share of decisions above 0 |
| `t_stat`, `p_value` | The same HAC test as `ic_stats` (also `null` with fewer than 10 non-overlapping windows, an unknown horizon or zero variance). **Not adjusted for multiple testing**: do not compare them with `adjusted_p` |
| `returns[]` | Factor return per decision, `null` where the column was not regressed |


## `bot tool factor-snapshot --json`

`bot tool factor-snapshot RUN_DIR --at TIME [--column C] [--label L] [--strategy ID] [--quantiles N] --json` is the white-box view of one decision: every instrument's factor value, rank, quantile, target weight and weight change, plus the evaluation summary of that decision. It reads the same run directory as `factor-analysis`, without a database. `--at` takes a 10/13-digit epoch, `2006-01-02[ 15:04[:05]]` (UTC) or RFC3339; without a decision at exactly that time the last one before it is used (`exact` is `false`). `--column` defaults to `score`, else the only column; `--label` to the primary label; `--quantiles` applies only when the decision has no evaluation event (default 5).

| Field | Meaning |
| --- | --- |
| `requested_time`, `strategies[]` | The requested time (ms); one entry per strategy with a decision at or before it, sorted by `strategy_id` |
| `decision_time`, `decision_time_utc`, `exact`, `previous_decision_time` | The decision used, whether it matched exactly, and the decision before it (`null` for the first) |
| `column`, `columns[]`, `quantiles`, `quantiles_source` | The factor column shown, the available ones, the quantile count and where it came from (`evaluation`, `flag`, `default`) |
| `instruments[]` | `sid`, `factor_value`, `validity`, `rank` (ascending over valid values from 1, ties by sid), `quantile` (1 is the lowest), `weight`, `previous_weight`, `weight_change`; ordered by quantile and rank descending, instruments without a valid value last |
| `quantile_summary[]` | Per quantile `members`, `mean_return` (from the evaluation event), `weight_sum`, `abs_weight_sum` |
| `evaluation` | The decision's evaluation for the chosen label: IC, rank IC, quantile returns, coverage, `lag_ic[]`, `groups[]`, `layers`, `performance`; `null` when the label has not matured or there is no evaluation event |

The weight fields are `null` when `weights_available` is `false` (the decision has no weight-type target portfolio). Run artifacts do not store per-instrument label returns, so the contribution of a single instrument cannot be given. A run with `research.panel: none` has no per-instrument data and fails with the code `no_panel`; the other codes are `invalid_arguments`, `no_decision`, `unknown_strategy`, `unknown_column`, `ambiguous_column` and `invalid_artifact`.

## Catalog and coverage queries

The `--json` output of `bot tool symbols`, `markets`, `calendar`, `ranges`, `sid export` and `sid verify` (implemented by `orm/readmodel`; the compatibility promise is in [Database](./database.md#read-only-catalog-and-coverage)). Every `data` carries `schema_version` (1) and `backend` (`questdb`/`timescale`), and lists are always arrays; ordering and cursors (pass the previous page's `next`, an empty string is the last page) are part of the contract. Query error codes: `invalid_arguments` (including a bad `--cursor`, an unconfigured `--market` and an out-of-range `--limit`), `invalid_config`, `database_unavailable`, `database_read_failed`, `not_found`, `output_failed`; none contains a connection string.

| Command | `data` fields |
| --- | --- |
| `tool symbols` | `items[]`: `sid scope symbol asset kind inverse product base quote settle multiplier tick lot min_qty list_ms delist_ms expiry strike opt_type underlying_sid calendar_id tz status combined facts_pending ver names venues`, ordered by sid; `venues[]` are the alias sources (original venue names, alphabetical, `[]` when none), see [Database](./database.md) for the rule of `scope`; `names[]` is `{lang name source}` (one per language, ordered by lang, `[]` when none) and `--q` also matches names; `total` (all matches) and `next`; `facts_pending` is `true` while the row holds identity, listing times and at most the currencies its symbol names, because no venue market table has described it yet: `tick`, `lot`, `min_qty`, `multiplier`, `calendar_id` and `tz` are unknown (0 or empty) until the first market sync |
| `tool symbols --sid N` | `instrument`: the fields above plus `margin_rate max_leverage maker taker fractional` and `aliases[]` (`source raw_id start_ms end_ms`); `not_found` when unknown |
| `tool markets` | `markets[]` (`label profile data_venue trade_venue type assets kinds quotes settles instruments rules`; `rules` is the profile default layer `{name description timezone sessions[]{kind mode}}`, `null` for an unknown profile; `mode` is `continuous`/`auction`/`closed` and the kind `default` covers unlisted sessions; the profile carries session modes only, the clock times are in `tool calendar`), `scopes[]` (`scope instruments assets{asset class: count}`); with `--tables`, `tables[]` (`name description timescale questdb columns[]{name type key} versioned notes`) |
| `tool calendar` | without `--id/--sid`: `calendars[]` (`id tz from_day to_day source updated_ms schedule`); otherwise `calendar`, `days[]` (`date half_day sessions[]{kind start_ms end_ms} breaks[]{kind start_ms end_ms}`, where `breaks` are the gaps between consecutive sessions of the day, kind `break`, always an array) and `truncated`; `schedule` is the weekly template of a template calendar `{tz sessions[]{kind weekdays[] start end start_min end_min next_day} breaks[]{kind weekdays[] start end start_min end_min next_day}}` (`weekdays` 0 = Sunday; `start`/`end` are `HH:MM`; a break is the gap between consecutive sessions of one kind and weekday set), `null` for provider calendars |
| `tool ranges` | `items[]` (`sid table source timeframe has_data start_ms stop_ms segments`), `total`, `next`; with `--segments`, `segments[]` (`sid table timeframe start_ms stop_ms has_data`) |
| `tool sid export` | `source` (`instrument`/`registry`), `backend`, `count`, `items[]` (`scope symbol sid`, ordered by scope, symbol); with `--out` only `count` and `out` |
| `tool sid verify` | `ok matched checked extra`, `conflicts[]` (`scope symbol expected actual`), `missing[]`, `taken[]` (`scope symbol sid taken_by_scope taken_by_symbol`); a false `ok` is still printed in `data` and the exit status is `1` |

## Market and reference data reads

The `--json` output of `bot tool bars`, `fx-rates`, `fin-rows`, `constituents` and `yield-curve`: row-level read-only reads that connect to the database without starting a runtime. `data` carries `schema_version` (1) and `backend`, lists are always arrays, an empty `next` is the last page, and the error codes are those of [Catalog and coverage queries](#catalog-and-coverage-queries). `fin-rows`, `constituents` and `yield-curve` give the same results on TimescaleDB and QuestDB.

| Command | `data` fields |
| --- | --- |
| `tool bars` | `--sid` is required, and `--timeframe` too (except with `--factors`). Default: `sid symbol timeframe adjust anchor_ms columns[] items[]{time_ms end_ms values{}} next` (closed bars; `--start-ms/--end-ms` half-open window, `--limit` 1-5000, `--cursor`, `--order asc\|desc`, `--fields` column names or `*`, `--adjust none\|pre\|post`, `--anchor-ms`); `--unfinished`: `unfinished{bar, stop_ms, expire_ms, fresh}` or `null` (the cached row only, never recomputed); `--coverage`: `start_ms end_ms covered[] empty[] gaps[]` (the window, and the covered, checked-empty and never-fetched spans, each `{start_ms, stop_ms}`); `--factors`: `points[]{start_ms factor share}`. `values` keeps custom columns and NULL (`null`); other timeframes are aggregated by the engine's rules |
| `tool fx-rates` | `--base` and `--quote` are required. Default: `pair base quote sid stored inverse_stored items[]{time_ms known_ms rate usable} next` (the stored daily rates; `--start-ms/--end-ms` half-open window, `--limit` 1-5000, `--cursor`; a pair that is not stored is an empty page, not an error, and `inverse_stored` says the opposite pair has data); `--engine`: `from to base items[]{at_ms ok rate source legs[]{pair inverse stored_rate known_ms rate from to}} next`, the times from `--at-ms` (repeatable) or a `--start-ms/--end-ms/--step-ms` grid, `source` is `stored`/`fixed`/`identity`/`unavailable`, `rate` is `null` when unavailable, and a pair that is not stored is converted through the `--via` currency (default the configuration's `base_currency`); the convention is in `guide/multi_market.md` |
| `tool fin-rows --statement income\|balance\|cashflow\|valuation --sid N` | `statement table sid symbol as_of_ms items[]{period_end_ms period currency published_ms values{}} next`. A row is one published version of one fiscal period; `published_ms` is the knowledge time: `--as-of-ms T` returns only rows with `published_ms <= T`, a restatement is a later row with the same `period_end_ms`, and a back-test reading fundamentals must use it to avoid look-ahead. `--pub-from-ms/--pub-to-ms` (`[from,to)`, not with `--as-of-ms`), `--end-from-ms/--end-to-ms`, `--period annual\|quarter\|ttm\|daily`, `--fields a,b`. `values` are in the units and signs of the source dictionary; an unpublished figure is absent |
| `tool constituents --group index:000300.SH` | `group at_ms total items[]{sid symbol start_ms end_ms weight} next`. `--group` must be the canonical group id (`index:`, `sector:scheme:code`, `flag:`); a bare code is `invalid_arguments` and a group the database does not hold is `not_found`. `--at-ms T` returns the members at T (intervals are `[start,end)`: added at T is a member, removed at T is not), by default every stored interval; `end_ms` 0 means still a member, `weight` is `null` when the source has none (decimal, 0.05 = 5%) |
| `tool yield-curve --sid N` | `sid symbol standard_tenors[] items[]{time_ms available_ms tenors{}} next`. `sid` is the curve instrument (symbol `YC:<source>:<curve>`, find it with `tool symbols --q YC:`), `--start-ms/--end-ms` a half-open window; `tenors` maps tenor to yield (decimal) with every published tenor; do not use a curve before `available_ms`. A non-curve instrument is `invalid_arguments`, an unknown sid `not_found` |
| `tool suggest-values --sid N --profile P` (or `--market LABEL`) | Suggested figures of one stored instrument, derived from its stored metadata, the rules of the profile and its latest stored closed bar (`--timeframe` default `1d`, `--asof-ms` prices with the newest bar that ended by then, `--lots` default 10 for the wallet). `note`, `sid symbol profile kind quote settle lots`, `inputs{multiplier inverse lot_qty min_qty min_notional margin_rate price price_bar_ms price_timeframe as_of_ms facts_pending}` and `items[]{name value currency formula reason}` for `lot_notional` (lot quantity x multiplier x price; an inverse contract: face value / price), `min_order_notional` (the larger of the minimum order value and one lot), `stake_amount` (the same value: the smallest order that is one lot and above the minimum), `lot_margin` (the rule set's initial margin of one lot) and `wallet` (`lots` x `lot_margin`). They are suggestions, not venue limits and not advice. An item that cannot be derived has `value` `null` and a `reason`: `no_price` (no stored bar at or before the as-of time), `missing_multiplier` (a future or option row stores none), `missing_lot`, `missing_margin`, `missing_input` (derived from an item that has none); a number is never guessed. An unknown instrument is `not_found`, an unknown profile or market `invalid_arguments`. Amounts are in the quote currency (the settle currency for inverse contracts), not converted to `base_currency` |
| `tool market-block` | Offline, no database. The minimal valid `markets.<label>` block of a market catalogue item: `--item FILE` (an item of `tool markets --json`, `-` reads stdin) or `--label --profile --data --broker --type --asset --kind --quote --settle`. `data{schema_version item block yaml}`: `item` the normalized item, `block` the block as a tree, `yaml` a `markets:` document to merge into a configuration. The block uses `venue` when data and broker are the same venue and `data`/`broker` otherwise, names `profile` only when it differs from the label, and leaves empty filters out. It goes through the same checks as the configuration loader; a rejected item is `invalid_market` with `details.issues[]{code field message severity}`. Without `--json` the YAML is printed |

## Factor session queries

`bot factor-values` and `bot screen` replay a factor policy read-only through the same factor session as `bot research` (weights mode, the storage universe of the configuration), without writing a run directory. They take the common run flags (`--config`, `--no-default`, `--datadir` ...) and `--policy NAME` (optional when the configuration has one factor policy). `--json` gives the envelope below; error codes: `invalid_arguments` (a missing flag, an ambiguous or unknown policy), `invalid_expression` (a bad `--spec`), `bounds_exceeded` with `details{bound limit got}` (`bound` is `sids`, `time_span` or `rows`), `no_factor_policy` (the configuration has no factor policy; decided before any replay, the same for `factor-values` and `screen`), `no_screen`, `no_decision` (`error.details`: `reason` is `from_after_asof` (`--from` is later than `--asof`; answered without a replay), `from_not_aligned`, `incomplete_inputs` (every step of the window lacked complete input bars, so a later start does not help) or `window_no_decision`, plus `from_ms`, `decision_interval_ms`, `earliest_from_ms` and the RFC 3339 `earliest_from`: the earliest start, aligned to a decision period boundary, to retry with), plus the class codes of config and database failures (`bad_config` with `details.reason`, `database_required` when there is no `database` section; `db_conn_failed`; `storage_backend_missing`; `io_read_failed`; see [Query envelope](#query-envelope)). An `--asof` later than the stored data (or than now) is `no_decision`, not an invalid time range.

| Command | `data` fields |
| --- | --- |
| `factor-values --spec FILE --sid N... --from T --to T` | `schema_version` (1), `policy`, `from_ms`, `to_ms`, `sids[]`, `symbols{sid: symbol}`, `missing_sids[]` (not in the policy's pool), `columns[]`, `rows[]{time_ms sid column value validity}` (decision time, the factor column and its validity; `value` is `null` when not valid). At most 100 sids, a window of at most 3660 days (default cap 400, `--max-days`) and at most 200000 rows (default 20000, `--max-rows`); beyond that `bounds_exceeded`. The replay starts one warm-up lead before `--from`, so a value equals the one a full run writes (the replay panel) at that decision; cross-sectional columns still see the whole pool |
| `screen --asof T [--from T]` | `schema_version` (1), `policy`, `as_of_ms`, `decision_time_ms` (the last decision at or before `--asof`, no look-ahead), `steps[]{name kind expr remaining dropped invalid names[]{sid symbol}}` (`kind` is `candidates`, `filter` or `rank`; `invalid` counts names whose value is not valid, such as not yet listed or delisted names, which a filter drops), `selected[]{sid symbol}`. Without `--json` a text table is printed. A run of the same policy selects the same names at the same decision (`screen-funnel` diagnostic in `events.jsonl`). Recursive indicators (`ema`) depend on where the replay starts: use `--from` equal to the run start to reproduce a selection exactly; the default start is aligned down to a decision period boundary (UTC midnight for a daily policy) |

## Offline catalogs

`bot tool capabilities`, `venues` and `expr-catalog` describe facts compiled into the binary: they read no configuration, database or network (except `capabilities --coverage`). The stable import set of strategy projects is under [`tool sdk-imports`](#bot-tool-sdk-imports-json). `data` carries `schema_version` (1).

| Command | `data` fields |
| --- | --- |
| `tool capabilities` | no database: `profiles[]` (for each embedded rule profile `name description timezone sessions[] capabilities{adj_factors continuous options fundamentals maturity evidence{e2e rules paper}}`), `backend` is the empty string and `coverage` is `null`. `maturity` is derived from the evidence: `verified` (an end-to-end/equivalence test on a real database), `rules_verified` (only rule-value tests), `declared`; `evidence.paper` lists tests that run the market through the paper account path (admission, guards, fees, ledger): it does not change `maturity` and does not cover a real broker's order placement. With `--coverage` the database is read and `coverage` holds `fundamentals[]` (per statement `statement table instruments rows first_period_end_ms last_period_end_ms last_published_ms`), `membership{total items[]{group intervals current min_start_ms max_end_ms through_ms snapshot_ms} next}` and `fx_pairs`; `--statement income\|balance\|cashflow\|valuation` adds `instruments{table total items[]{sid symbol rows first_ms last_ms last_published_ms} next}` and `--fx-pairs` adds `pairs` of the same shape (`--cursor`, `--limit` page them). All aggregation runs in the database; a missing table reads as empty |
| `tool venues` | `venues[]` (sorted by name, lists are always arrays): `name display_name asset_classes default_markets role modes{dry_run testnet prod} credentials host_variants capabilities verification verification_scope`. Every fact comes from the banexg registry (`bex.Describe`, `bex.Find`): `role` is `tradable` (has `OrderTrader`) or `data_only`; `modes.dry_run` means it has `OHLCVFetcher`, `modes.prod` equals `tradable`, `modes.testnet` is `tradable` and the constructor accepts `env: test`; `credentials` are the YAML keys of the account secret block (`a\|b` means either one); `default_markets` are the market types the adapter loads by default, not a support guarantee; `host_variants` are the named host sets `site`/`env` accept; `verification` is `testnet_verified`, `partly_verified`, `not_verified` or `not_applicable`, and `verification_scope` says what was covered. `--venue NAME` (repeatable) lists only the named venues; an unregistered name is `invalid_arguments`. It reads no configuration, database or network. The venue directory table of the bandoc multi-market page equals it row by row |
| `tool expr-catalog` | offline (no database) expression metadata, `data`: `schema_version` (1), `functions[]{name aliases family signature doc inputs params[]{name kind} returns}` (`inputs`/`params` are the declared call shape of an operator: the number of series arguments and the numeric parameters after them, `kind` one of `period`, `non_negative`, `positive`, `unit_interval`, `number`; the forms the front end lowers itself, `mtf/ref/fin/member/group`, have only `signature` and `null` `inputs`/`params`; `returns` is always `series`, a condition is 1/0), `bar_families[]{family fields[]{name type aggregation}}` (the K-line fields of each table family, type `float`/`int`, resampling aggregation `first/max/min/last/sum`; custom extension columns are not listed) and `fundamentals[]{statement name unit sign description}` (unit of the standard fundamentals fields `currency/currency_per_share/shares/ratio/multiple` and sign `positive/signed/outflow_negative`; the table in the [factor guide](./factor.md#fundamentals-fields) is the same list) |

## Export and import tools

These two commands connect to the database and write: `market-snapshot` writes a snapshot file, `instrument-names import` writes instrument display names. `data` carries `schema_version` (1) and `backend`; the error codes are those of [Catalog and coverage queries](#catalog-and-coverage-queries).

| Command | `data` fields |
| --- | --- |
| `tool market-snapshot` | `venue market_type path sha256 markets pending[]`: `path` is the `@` path inside BanDataDir, `sha256` and `markets` describe the written snapshot file, `pending[]` (`sid key missing[]`) lists the instruments the master lacks facts for and that are left out, never `null` |
| `tool instrument-names import` | `schema_version backend source dry_run applied records written unchanged`, `problems[]` (`index code scope symbol sid lang`, never a name); with problems it exits 1 and writes nothing (`--file` required, `--dry-run` is read-only) |

## Progress lines

`bot backtest --progress-format json` writes one JSON object per line while the back-test runs. The text mode (`--prg PREFIX`, lines `PREFIX: <fraction>`) is unchanged.

```json
{"schema_version":1,"ts":1700000000000,"phase":"listMs","done":500,"total":1000,"pct":0.5,"message":"listMs 50.0%"}
```

| Field | Meaning |
| --- | --- |
| `ts` | Wall clock, Unix milliseconds |
| `phase` | The stage being worked on (`init`, `listMs`, `run`, …) |
| `done`, `total` | Overall progress in units of `total` (always 1000, per-mille of the whole run) |
| `pct` | `done / total`, in `[0, 1]`; the last line has `pct` 1 |
| `message` | Short human text |

Lines are throttled to at most five per second; on success the final line (`pct` 1) is always written, so even a very short back-test prints at least the `init` line and the final one, with `pct` never decreasing. With `--separate` the progress of the policies, run one after another, is mapped in order onto `[0, 1]` of the whole run. `--progress-fd N` chooses the descriptor (default `1`, stdout; `2` is stderr; any other must be an open inherited descriptor, otherwise the command fails with `invalid_arguments`). Log lines also go to stdout, so a consumer that needs a clean channel passes an extra pipe (for example `3>progress.pipe` with `--progress-fd 3`). Only the time-series back-test reports progress.

## Fatal error line

With `--error-format json` (a persistent root flag that may precede or follow the subcommand: `banbot --error-format json tool validate-config` equals `banbot tool validate-config --error-format json`; `--progress-format json` and the environment variable `BANBOT_ERROR_FORMAT=json` turn it on too) a failing command writes one line to stderr and exits with a classified status:

```json
{"schema_version":1,"code":"bad_config","message":"env must be one of prod, test, dry_run, got \"x\"","detail":"enum_invalid","field":"env"}
```

`code` is stable. `detail` and `field` appear when the failure is a configuration problem: the rule code and field path of the first problem of the list above. `message` is a single line without call stack, with connection strings masked. Logs go to stdout (and `--logfile`), so the error line is the only JSON object on stderr; if a panic stack is printed too, read the **last** JSON line. Without JSON mode the failure is printed as `Error: …` and the status is `1`.

| Exit | Meaning | Codes |
| --- | --- | --- |
| 0 | Success | |
| 1 | Internal or unclassified failure | `internal_error`, `command_failed`, `out_of_resource`, `cache_error`, `codec_error` |
| 2 | Invalid command line, or a failed `--json` query | `invalid_arguments`, `query_failed` and the query codes of the command |
| 3 | Invalid configuration or input value | `bad_config`, `invalid_path`, `invalid_timeframe`, `invalid_symbol`, `invalid_bars`, `invalid_addr`, `invalid_cost`, `invalid_param`, `invalid_data`, `not_supported`, `data_not_found`, `registration_change_refused` |
| 4 | Database failure, or stored data the run needs is missing | `db_backend`, `db_not_found`, `db_conflict`, `db_not_visible`, `db_schema`, `db_read_only`, `db_migration_required`, `db_conn_failed`, `db_read_failed`, `db_exec_failed`, `db_unique_violation`, `facts_missing` |
| 5 | Network or remote exchange failure | `net_error`, `net_timeout`, `remote_error`, `rate_limited` |
| 6 | File system failure | `io_read_failed`, `io_write_failed`, `eof` |
| 7 | Canceled or timed out | `canceled`, `timeout`, `db_canceled` |
| 8 | Credentials rejected | `auth_failed` |
| 9 | Trading or risk condition | `liquidation`, `low_funds`, `low_amount`, `exchange_not_ready`, `order_rejected` |
| 10 | The local storage backend is not installed (an operator action; a retry does not help, unlike a database failure) | `storage_backend_missing` |

A failed `--json` query exits 2 even with a class code from the other rows (see [Query envelope](#query-envelope)).

The database codes follow the `orm.DBError` kind first (`db_migration_required` is also reported for a database with no banbot schema at all while `database.auto_create` is off: run `tool db-migrate --apply` or enable `auto_create`; `db_not_visible` is a QuestDB write whose rows were not readable before the deadline: the write may still land, so do not retry destructively), then the numeric error code of the failure. `command_failed` keeps the status the command chose.

The numeric error codes are banbot's own and those of the exchange adapter layer (banexg); every one of them maps to a code of the table above:

| Code | When |
| --- | --- |
| `facts_missing` | The stored instrument master lacks facts the run needs (rows still `facts_pending`); the message lists every gap. Complete the master or supply a `market_snapshot`, then retry |
| `storage_backend_missing` | The local QuestDB is neither running nor installed; the message names it and the command to run (`bot tool install-questdb`). banbot never installs software on its own |
| `invalid_param` | A parameter is missing or has an invalid value (the cursor, range and similar arguments of the read-only queries included) |
| `invalid_data` | The content of the input data is invalid |
| `not_supported` | The requested feature, market type or sandbox environment is not supported |
| `data_not_found` | The requested data does not exist |
| `rate_limited` | The exchange rate-limited or temporarily banned the client |
| `order_rejected` | The exchange refused an order operation (order not found, risk limit, reduce-only, precision, leverage and the like) |
| `invalid_path` | A path is invalid, or leaves the data directory |

A cancellation wrapped in a runtime error code (`internal_error`) is reported as `canceled`. A refusal by a run-plan rule (such as an `env` live trading does not support) is reported as `bad_config` with the rule name in `detail` (for example `live_env`).
