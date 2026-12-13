# CLI JSON contracts

Machine-readable CLI output is a versioned contract: every document carries a `schema_version`, fields are only added within a version, and a breaking change raises the integer. Nothing printed here contains credentials, DSNs or API keys; messages are redacted before they are written.

| Output | Switch | Channel | `schema_version` |
| --- | --- | --- | --- |
| [Query envelope](#query-envelope) | `--json` | stdout | envelope `version` 1 |
| [`tool validate-config`](#bot-tool-validate-config-json) | `--json` | stdout (`data`) | 1 |
| [`version`](#bot-version-json) | `--json` | stdout (`data`) | 1 |
| [`tool factor-analysis`](#bot-tool-factor-analysis-json) | `--json` | stdout (`data`) | 1 |
| [Progress lines](#progress-lines) | `--progress-format json` | stdout or `--progress-fd` | 1 |
| [Fatal error line](#fatal-error-line) | `--error-format json` | stderr | 1 |

## Query envelope

Commands with `--json` print one object: `{"version":1,"data":...}` on success and `{"version":1,"error":{"code":"…","message":"…"}}` when the query itself failed. Exit status `0` is success, `2` an argument, query or output failure. See [Using the bot CLI](./bot_usage.md).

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
| `problems[].severity` | `error` or `warning`; warnings (`data_not_checked`, `factor_definition_not_checked`) do not make `ok` false |

Problems come from layers that run in order: loading (YAML, unknown keys, types, time range), schema (enums, ranges, required), policies and markets (`NormalizeRuntime` on a copy), then the backtest preflight (strategy names, factor definitions). A later layer runs only when the earlier ones pass; each layer reports all of its problems it can find together.

`--skip-strategy-names` leaves out the checks that need compiled strategies: registered time-series strategy names (`strategy_not_found`) and the Go builder of a factor definition (`definition_not_found`; the factor rules behind it are skipped with the warning `factor_definition_not_checked`). Every pure configuration rule still runs, so a site can pre-check a configuration without the strategy binary.

Codes (the list grows; unknown codes must be treated as an opaque `error`):

| Layer | Codes |
| --- | --- |
| Load | `config_not_yaml`, `yaml_syntax`, `datadir_required`, `unknown_key`, `invalid_value`, `time_invalid`, `time_range_required`, `config_invalid` (a rule without its own code) |
| Schema | `required`, `enum_invalid`, `below_min`, `above_max`, `not_a_number`, `advanced_unknown_field`, `advanced_invalid` |
| Policies | `policy_name_required`, `policy_engine_unsupported`, `policy_factor_override`, `policy_key_conflict`, `strategy_id_duplicate`, `capital_weight_invalid`, `capital_weight_missing`, `capital_weight_sum`, `policy_roll_unknown`, `account_unknown`, `account_not_tradable` |
| Markets | `markets_required`, `market_label_invalid`, `market_venue_required`, `market_venue_conflict`, `venue_unknown`, `venue_no_klines`, `venue_no_trading`, `profile_required`, `profile_unknown`, `market_type_unknown`, `market_adjust_unknown`, `market_filter_unknown`, `market_unknown`, `base_currency_required`, `account_venue_invalid` |
| Preflight | `run_policy_required`, `strategy_not_found`, `definition_not_found`, `preflight_failed` (a rule without its own code), `invalid_config` (a load failure whose text is withheld because it can quote input values) |

## `bot version --json`

Compiled-in constants only; no database, file or network is touched.

```json
{"version":1,"data":{
  "schema_version":1, "version":"v1.0.0-beta.2", "ui_version":"v1.0.0-beta.2",
  "bt_feature_level":18, "wire_version":1, "exec_schema":6,
  "migrations":{"postgres":{"latest":15,"versions":[1,2,"…"]},"questdb":{"latest":9,"versions":[1,3,"…"]}},
  "go_version":"go1.27.3", "os":"darwin", "arch":"arm64",
  "build":{"module":"github.com/banbox/banbot","vcs_revision":"…","vcs_time":"…","vcs_modified":false}}}
```

`bt_feature_level` is `core.BtFeatureLevel` (backtest capability level, see [the backtest guide](./backtest.md)); `wire_version` is the BanIO wire version (peers of another version refuse each other); `exec_schema` is the execution store schema this build reads and writes; `migrations.*.versions` are the `-- version N` sections of the embedded PostgreSQL/TimescaleDB and QuestDB migration scripts. `build` is the VCS stamp the Go toolchain embeds; its fields are empty/false for `go run` or builds without VCS information.

## `bot tool factor-analysis --json`

`bot tool factor-analysis RUN_DIR --json` prints the single-factor analysis: per strategy, factor column and label horizon the IC, rank IC and quintile returns, plus the turnover of the top quantile. It reads the `evaluation` events of the `events.jsonl` in a factor backtest run directory (`RUN_DIR` or `RUN_DIR/run`), the per-decision cross sections `research.Evaluate` computed during the run, and aggregates them with the same accumulator as `Summary` in `run.json`, so the means and IR equal `run.json`. It does not connect to a database or recompute factors. Every factor strategy has a default label named after its decision timeframe (such as `1h`, horizon equal to the decision interval); with `research: {labels: []}` there are no evaluation events and `strategies` is an empty array. An older `events.jsonl` without `StrategyID` is grouped under one empty `strategy_id`.

```json
{"version":1,"data":{
  "schema_version":1, "quantiles":5,
  "strategies":[{"strategy_id":"momentum","evaluations":3,"columns":[{
    "column":"momentum","mean_coverage":1,
    "top_quantile_turnover":{"mean":0,"series":[{"decision_time":200,"value":0}]},
    "mean_rank_autocorrelation":1,
    "labels":[{"label":"r10","sections":3,"mean_ic":1,"mean_rank_ic":1,"ic_ir":null,"rank_ic_ir":null,
      "quantile_means":[0.015,0.035,0.055,0.075,0.095],
      "series":[{"decision_time":100,"as_of":110,"pairs":10,"ic":1,"rank_ic":1,
        "quantile_returns":[0.015,0.035,0.055,0.075,0.095],"monotonicity":1}]}]}]}]}}
```

| Field | Meaning |
| --- | --- |
| `quantiles` | Number of quantiles, currently always 5 (quintiles) |
| `strategies[].strategy_id`, `evaluations` | Strategy id; number of evaluated cross sections |
| `columns[].column` | Factor column (a plan output, or the combined `score`) |
| `mean_coverage` | Mean share of the evaluation universe with a valid factor value, 0-1 |
| `top_quantile_turnover` | Turnover of the top quantile (highest 20% of factor values) between consecutive decisions: `0` same members, `1` all replaced; `series` starts at the second decision, `mean` is `null` without a previous decision |
| `mean_rank_autocorrelation` | Mean correlation of the factor ranks of consecutive decisions; `null` when none |
| `labels[].label`, `sections` | Label (return horizon) name; number of valid IC sections |
| `mean_ic`, `mean_rank_ic`, `ic_ir`, `rank_ic_ir` | Mean IC and rank IC, and mean over standard deviation (needs at least 2 sections and a nonzero variance, else `null`) |
| `quantile_means` | Length 5: mean over sections of each quantile's label return; item 1 is the quantile of the lowest factor values |
| `series[]` | Per decision time: `decision_time`, `as_of` (when the label matured and became visible), `pairs` (instruments with both a valid factor value and label), `ic`, `rank_ic`, `quantile_returns` (length 5), `monotonicity` (correlation of the quantile returns with the quantile index) |

Unavailable numbers (too few samples, a constant column) are `null`, never 0. A decision whose label has not matured has no section. Sections of overlapping labels (horizon longer than the decision interval) are not independent samples, so `ic_ir` is not a significance claim. Portfolio-level turnover and costs are in `Performance` of the `evaluation` event and not part of this output.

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

Lines are throttled to at most five per second; the final line is always written. `--progress-fd N` chooses the descriptor (default `1`, stdout; `2` is stderr; any other must be an open inherited descriptor, otherwise the command fails with `invalid_arguments`). Log lines also go to stdout, so a consumer that needs a clean channel passes an extra pipe (for example `3>progress.pipe` with `--progress-fd 3`). Only the time-series back-test reports progress.

## Fatal error line

With `--error-format json` (a root flag; `--progress-format json` and the environment variable `BANBOT_ERROR_FORMAT=json` turn it on too) a failing command writes one line to stderr and exits with a classified status:

```json
{"schema_version":1,"code":"bad_config","message":"env must be one of prod, test, dry_run, got \"x\"","detail":"enum_invalid","field":"env"}
```

`code` is stable. `detail` and `field` appear when the failure is a configuration problem: the rule code and field path of the first problem of the list above. `message` is a single line without call stack, with connection strings masked. Logs go to stdout (and `--logfile`), so the error line is the only JSON object on stderr; if a panic stack is printed too, read the **last** JSON line. Without JSON mode the failure is printed as `Error: …` and the status is `1`.

| Exit | Meaning | Codes |
| --- | --- | --- |
| 0 | Success | |
| 1 | Internal or unclassified failure | `internal_error`, `command_failed`, `out_of_resource`, `cache_error`, `codec_error` |
| 2 | Invalid command line, or a failed `--json` query | `invalid_arguments`, `query_failed` and the query codes of the command |
| 3 | Invalid configuration or input value | `bad_config`, `invalid_path`, `invalid_timeframe`, `invalid_symbol`, `invalid_bars`, `invalid_addr`, `invalid_cost` |
| 4 | Database failure | `db_backend`, `db_not_found`, `db_conflict`, `db_not_visible`, `db_schema`, `db_conn_failed`, `db_read_failed`, `db_exec_failed`, `db_unique_violation` |
| 5 | Network or remote exchange failure | `net_error`, `net_timeout`, `remote_error` |
| 6 | File system failure | `io_read_failed`, `io_write_failed`, `eof` |
| 7 | Canceled or timed out | `canceled`, `timeout`, `db_canceled` |
| 8 | Credentials rejected | `auth_failed` |
| 9 | Trading or risk condition | `liquidation`, `low_funds`, `low_amount`, `exchange_not_ready` |

The database codes follow the `orm.DBError` kind first (`db_not_visible` is a QuestDB write whose rows were not readable before the deadline: the write may still land, so do not retry destructively), then the numeric error code of the failure. `command_failed` keeps the status the command chose.
