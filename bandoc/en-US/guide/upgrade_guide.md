# Upgrade guide: configuration and strategies

Two commands move an installation written for v0.9.x (or an earlier bridge shape) to the current version. Both are deterministic, print what they did, and leave anything that needs a human decision to a list instead of guessing.

## 1. Upgrade the configuration

```bash
bot tool config-upgrade old.yml --out new.yml     # YAML to new.yml, report on stderr
bot tool config-upgrade old.yml --json            # YAML and report as JSON
bot tool validate-config --no-default --config new.yml --skip-strategy-names --json
```

The input file is never modified. Validate with `--no-default`; otherwise the not yet upgraded `config.yml` and `config.local.yml` of the data directory are loaded first and fail. The command rewrites the shapes that changed:

| Old | New |
| --- | --- |
| `exchange.name`, `market_type`, `contract_type`, `extra_markets`, `stake_currency` | `markets.<label>` (`venue`, `type`, `kind`, `quote`) and `base_currency` |
| `exchange.<venue>.*` options | `venues.<venue>.*` |
| `accounts.<name>.<venue>.{prod,test}` | `accounts.<name>.venue` with `prod`/`test` beside it |
| `env: backtest` | `env: dry_run` |
| `pair_params: {SYM: {atr:14}}` (a template typo) | `{atr: 14}` |
| `low_cost_action`, `api_server.enforce_legacy_write_roles`, and any other key the schema no longer declares | removed, with the reason in the report |

The `bt_legacy_*` keys stay as they are: they are valid, grouped under the old-engine equivalence preset `bt_compat: v0.9` (see the [configuration guide](./configuration.md)).

The report ([JSON contract](./cli_json.md#bot-tool-config-upgrade-json)) has three lists: `applied` (rule, old path, new path), `removed` (key, reason) and `review` (decisions that were not mechanical, such as a second stake currency or an account that nests several venues). Read `review` before you run: the output is valid, but it may differ from your intent there. Running the command on its own output changes nothing.

A configuration without `exchange.name` or `stake_currency` was an overlay fragment merged onto a base configuration in old releases; it cannot become a standalone valid file, and the report says what is missing (`valid: false`).

## 2. Migrate the strategy sources

```bash
bot tool migrate-strategy --dry-run ./mystrats    # report only
bot tool migrate-strategy ./mystrats              # rewrite the .go files in place
```

The migrator applies every mechanical row of the [strategy API migration tables](./strat_api_migration.md), chained from v0.9.6: the literal split into `Spec`/`Handlers`, `Enter`/`Exit` options, the facet methods, the `StratJob` fields, `OnPairInfos`/`WsSubs` to `OnDataSubs`, and so on. It edits the source text at syntax positions, so comments and layout survive, formats the result with gofmt, fixes the imports, and is idempotent. Every site that needs a human (the `manual:` rows, such as `OnInfoBar`, `OnWs*`, a request struct built dynamically) is printed as `file:line` and listed under `skipped` in `--json`. Commit or back up your sources first and review the diff; then build against the current banbot.

`--json` ([report shape](./cli_json.md)) has one entry per file under `files` with `applied` (rule, line), `skipped` (rule, line, reason: every `manual:` occurrence and, with rule `outside-stable-set`, every name left outside the [stable import set](./strat_custom.md#sdk_imports), so a site can show the user exactly what to fix) and `review` (rewritten, but check the semantics). A file that cannot be parsed or written is listed under `failed` (path, error) and skipped; the other files are still migrated, and the command exits with status 1 after it has written the report. Besides the `Spec`/`Handlers` and facet rows, the tables cover the packages that moved (`btime` session helpers to `calendar`, `biz.ProcessJobOrders` to `orders`, `entry.RunCmd` to `cli.RunCmd`, the dissolved `utils`) and the removed globals (`core.MinStakeAmount`, `orm.GetExSymbolCur`, `exg.Default`, `s.Entrys`, ...): the first are rewritten, the second are `manual:` with the replacement to use.

The migrator reads syntax only. It recognises a strategy job by its declaration (`*strat.StratJob` parameters, struct fields and ranges over job collections), so a job held in an untyped variable, and a member read directly off an indexed job slice (such as `jobs[0].IsWarmUp`), is neither rewritten nor listed in `skipped`; the compiler points these out.
