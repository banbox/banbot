---
title: "Upgrade guide: batch conversion of old strategies and configurations"
---

For a step-by-step upgrade of a whole strategy project (dependencies, manual rewrites, tests, backtest comparison) see [Walkthrough: upgrading a strategy project](./strat_project_upgrade.md).

Strategies and configurations written for v0.9.x (or an earlier bridge shape) are **no longer supported at runtime**: old configuration keys fail strict loading and the old strategy API is gone. One batch command replaces that support. It converts a whole old project (Go strategy packages and yml configurations) into the form the current version runs, and the backtest results match the old engine (last section). The command is deterministic and idempotent, prints what it did, and leaves anything that needs a human decision to a list instead of guessing.

```bash
bot tool migrate-strategy ./myproject                    # convert every .go and old config .yml under the directory in place
bot tool migrate-strategy ./strats ./configs/bt.yml --out ./converted   # convert into ./converted, inputs untouched
bot tool migrate-strategy --dry-run --diff ./myproject   # show a unified diff only, write nothing
bot tool migrate-strategy --json ./myproject             # machine-readable report
```

`migrate` is an alias of the same command. An argument is a directory (recursive; hidden directories, `vendor` and `testdata` are skipped; a `.yml` found in a directory counts as a configuration only when it has a banbot root key, so a docker-compose file is left alone) or a single file (a `.yml` named explicitly is always converted as a configuration).

| Flag | Meaning |
| --- | --- |
| `--out DIR` | write the converted files to `DIR` (relative paths kept) and leave the inputs as they are; without it the files that change are rewritten in place |
| `--dry-run` | write nothing, only report |
| `--diff` | print a unified diff of every file that changes (text output; implies `--dry-run` without `--out`; not with `--json`) |
| `--bt-compat auto\|never\|always` | whether an old backtest configuration gets `bt_compat: v0.9` (default `auto`, see below) |
| `--json` | emit the JSON report with `schema_version` ([shape](./cli_json.md#bot-tool-migrate-strategy-json)) |

**Exit status**: `0` when everything was converted and no site needs a human; `1` when any file failed or a `manual` site remains (the report is still printed); `2` for a bad argument or path. A second run over the converted files changes nothing.

## Report

One entry per file: `status` is `converted` (rewritten, nothing left to do), `converted_manual` (has sites that need a human), `unchanged` (already current) or `failed` (could not be read, parsed or written; `error` says why; the other files are still converted). `sites` lists every place that needs attention: a `line` (in the original file, before the conversion) and a `new_line` (the same site in the converted file; omitted only when the conversion removed the code of the site) for a strategy, a `key` path for a configuration, plus `severity` (`manual` blocks the exit status, `review` only asks for a look), `rule`, `reason` and a `suggest` replacement that can be used as it is. The report carries paths, rule ids, line numbers, key paths and fixed texts only, never source text or configuration values (secrets never appear in it).

## Configuration conversion

The rules are those of `bot tool config-upgrade` (the single-file command still exists: `--out` writes the file, `--json` prints YAML and report):

| Old | New |
| --- | --- |
| `exchange.name`, `market_type`, `contract_type`, `extra_markets`, `stake_currency` | `markets.<label>` (`venue`, `type`, `kind`, `quote`) and `base_currency` |
| `exchange.<venue>.*` options | `venues.<venue>.*` |
| `accounts.<name>.<venue>.{prod,test}` | `accounts.<name>.venue` with `prod`/`test` beside it |
| `env: backtest` | `env: dry_run` |
| `timeframes: "15m,1h"` at the root or in a `run_policy` entry | `run_timeframes: [15m, 1h]` (the old key is dropped when `run_timeframes` is already set) |
| `pair_params: {SYM: {atr:14}}` (a template typo) | `{atr: 14}` |
| `low_cost_action`, `kline_source`, `bt_legacy_wallet_price`, `api_server.enforce_legacy_write_roles`, and any other key the schema no longer declares | removed, with the reason in the report (an unknown key always appears in the report, it is never dropped silently) |

The output must pass the same strict validation as `validate-config`, otherwise the file's status is `converted_manual`. A configuration without `exchange.name` or `stake_currency` was an overlay fragment merged onto a base configuration in old releases; it cannot become a standalone valid file, and the report says what is missing.

**Equivalence preset for backtests**: an old configuration with backtest settings (`timerange`, `time_start`, `time_end`, `wallet_amounts`) gets `bt_compat: v0.9` appended, so the converted backtest reproduces the old engine (v0.9.7): exit prices not rounded to the tick, the old opening-equity basis, the old stability score, fixed pools keeping every pair, `dateGrps` by entry time. The report carries a `notes` entry: **remove the key to get the current defaults** (exit prices rounded to the tick, the ledger equity curve, the corrected score, ...); the results then differ from the old engine in explainable ways. A configuration that already has `bt_compat` or any `bt_legacy_*` key is left as it is; `--bt-compat never` adds nothing, `always` adds it to every backtest configuration. Live configurations are not affected.

## Strategy conversion

The migrator applies every mechanical row of the [strategy API migration tables](./strat_api_migration.md), chained from v0.9.6: the literal split into `Spec`/`Handlers`, `Enter`/`Exit` options, the facet methods, the `StratJob` fields, `OnPairInfos`/`WsSubs` to `OnDataSubs`, `OnWs*` merged into the `OnData` roles, `env.Data` as a `sync.Map`, batch weight keys as sids, `orm.GetExSymbolCur` inlined, `orm.ExSymbol` to `orm.Instrument`, and so on. It edits the source text at syntax positions, so comments and layout survive, formats the result with gofmt, fixes the imports, and is idempotent.

A site that needs a human (a `manual:` row: `exg.Default` or writes to `s.MaxOpenLong` that have no equivalent API, a loop over `s.Entrys`, an `OnInfoBar` or a dynamically built request struct whose meaning must be decided) is printed with `file:line`, rule, reason and the suggested replacement; a name outside the [stable import set](./strat_custom.md#sdk_imports) is reported under rule `outside-stable-set`. The migrator reads syntax only. It recognises a strategy job by its declaration (`*strat.StratJob` parameters, struct fields and ranges over job collections), so a job held in an untyped variable, and a member read directly off an indexed job slice (such as `jobs[0].IsWarmUp`), is neither rewritten nor reported; the compiler points these out. Commit or back up your sources first and review the diff; then build against the current banbot.

On the 77 real old strategies of the regression corpus, 53 compile after conversion. Of the other 24, 17 are defects of the samples themselves: each original was put into the engine source trees of v0.6.0, v0.7.0, v0.8.0, v0.9.0 and v0.9.7 and run through `go vet`, and none of the 17 compiles on any of them (truncated files, missing imports, undefined helpers, duplicate imports, unused variables, missing returns, `More` in a `TradeStrat` literal, a `RunTimeFrames` that the policy config never had; v0.5.0 and older cannot be built with today's dependencies, so those were compared by API: `OnData` does not exist in v0.3 and takes two parameters from v0.4). They are not counted in the denominator. The other 7 contain the sites listed above that need a human decision (tl10, tl13, tl19, tl21, tl30, tl34, tl36), each reported with `file:line` and a suggestion. Of the 60 originals that are not defective, 53 compile after conversion (88%).

## Check the result

```bash
bot tool validate-config --no-default --config converted/bt.yml --skip-strategy-names --json
bot tool compare-orders old_report_dir new_report_dir [--explained explained.json]   # order by order, 0 equal / 1 different
```

`compare-orders` compares two backtest outputs (`orders.csv`, plus `detail.json` total profit, maximum drawdown and order count) order by order, keyed by `symbol|entry time|direction|entry tag#n`: exit time and tag, timeframe and strategy must be equal, prices and amounts within a relative 1e-9, money within an absolute 2e-6. Known, documented differences go into the `--explained` file; an entry that matches nothing is reported as unused.

## Equivalence with the old engine after conversion

The old engine v0.9.7 (built from `git archive v0.9.7`) and the converted new version were each run on the same real Binance USDT-perpetual data (BTC, ETH, SOL, 2024-02-05 to 2024-03-15, 15m main timeframe, the same market snapshot); the new version ran the strategies and the configuration produced by `tool migrate-strategy` (with `bt_compat: v0.9`). Orders are compared one by one (symbol, entry time, direction, tag, exit time and tag, price, amount, fees, profit):

| Strategy | Style | Orders old/new | Total profit old | Total profit new | Max drawdown % old | Max drawdown % new | Order differences |
| --- | --- | --- | --- | --- | --- | --- | --- |
| demo | single-timeframe SMA cross | 745/745 | -167.3381 | -167.3378 | 0.20447 | 0.20447 | 3 field(s) (explained, see below) |
| demo_er | efficiency-ratio filter | 196/196 | 85.0016 | 85.0016 | 0.03469 | 0.03469 | 0 |
| demo2 | multi-timeframe (1h info) | 186/186 | 28.8802 | 28.8802 | 0.03136 | 0.03136 | 0 |
| trail_stop | trailing stop | 21/21 | 268.0759 | 268.0759 | 0.07130 | 0.07130 | 0 |
| stoploss | entry stop-loss + per-bar stop updates (1m info) | 5610/5610 | -3945.6263 | -3945.6263 | 0.09856 | 0.09856 | 0 |
| takeprofit | entry take-profit (1m info) | 5610/5610 | 14689.0342 | 14689.0342 | 0.07124 | 0.08634 | 1 field(s) (explained, see below) |
| draw_down | custom drawdown exit | 8/8 | 370.0380 | 370.0380 | 0.09938 | 0.09938 | 0 |
| exit_check | OnCheckExit custom exit | 133/133 | -68.3809 | -68.3809 | 0.10174 | 0.10174 | 0 |
| batch_rank | OnBatchJobs ranking | 434/434 | 105.5451 | 105.5451 | 0.05729 | 0.05729 | 0 |
| dca | scale-in (DCA) | 15/15 | 986.2606 | 986.2606 | 0.32613 | 0.32613 | 0 |
| sl_tp | ATR stop-loss/take-profit + break-even move | 600/600 | -89.1258 | -89.1255 | 0.13097 | 0.13061 | 3 field(s) (explained, see below) |
| demo_roll | rolling pair list (volume rank + block filter, cron rotation) | 496/496 | -76.6651 | -76.6648 | 0.09370 | 0.09370 | 3 field(s) (explained, see below) |

Every order of every case has a counterpart: entry and exit times, exit tags and amounts are identical; prices are within a relative 1e-9 and money within 1e-8 (the report files carry 8 decimals). The known, explained differences:

- `demo`, `sl_tp` and `demo_roll` each have one order (the BTC short entered 2024-02-21 14:15:15) whose entry price falls exactly on a half tick (51139.75): the old engine rounded it to 51139.7, the current rule set rounds half up to 51139.8, which gives a 0.1-tick difference in `entPrice`, `entCost` and `profit` (0.0003 USDT of profit) and touches no other order.
- `takeprofit` is a pathological strategy (a take-profit below the price of longs, 5610 orders, up to 481 open at once): orders and total profit are identical, the per-bar equity curve differs slightly, maximum drawdown 0.0712% against 0.0863% (at most about 0.02% of the 5,000,000 wallet); the cause is located: the equity curve is the wallet balance without unrealized profit plus the open orders' `Profit`, and each order's `Profit` is identical on both sides, so only the balance term differs. In a one-day repro (2024-02-05) the `real` curve first diverges at the 05:00 sample (-0.71, about 1.25 times the entry fees of the 6 orders opened at that moment) while the open orders carry +22.98 of unrealized profit; the old wallet funds margin from unrealized profit first (`UsedUPol`) and recomputes margin each bar, the new ledger values margin exactly at the mark price, see the "available funds" difference in [Backtest](./backtest.md). Switching the `UsedUPol` branch off in the old engine moves its curve further away (up to 9.8), so that branch is active there. `stoploss` (also 5610 orders) has the same drawdown (0.09856); `sl_tp` shows the same kind of difference (0.0513 against 0.0524 on the fixture window, 0.13097 against 0.13061 on the real window). This is a known difference without a switch and not behaviour `bt_compat` should reproduce (it would mean copying the old wallet's internal state); orders and profits are unaffected.

**When the wallet binds**: the wallets of the table are never exhausted. When the available funds run out, the two engines differ in how much can still be opened (the old wallet's `Available` and the new ledger's `FreeFunds` are defined differently, see [Backtest](./backtest.md)), so the number of orders reduced for lack of funds and their reduced sizes differ: on a 10,000 USDT wallet that `stoploss`/`takeprofit` exhaust, the order counts differ by about 1%-3% (3307 against 3288, 2586 against 2498).

**Without `bt_compat`** (after removing the preset): exit prices are rounded to the tick, so exit price, exit fee and profit differ order by order from the old engine, but the orders themselves (entry time, side, amount, tag) are unchanged. `scripts/migrate_equiv/run.sh nocompat` compares three cases order by order (same klines, same old results, the new engine only lacks `bt_compat`):

| Case | Orders (old/new) | Orders on one side only | Orders identical in every field | Total profit (old -> new) | Max drawdown % (old -> new) | Differing fields (orders) |
| --- | --- | --- | --- | --- | --- | --- |
| demo | 745/745 | 0 | 2 | -167.3381 -> -167.3992 | 0.20447 -> 0.20453 | exitPrice 743, profit 740, exitGot 625, exitFee 137 |
| trail_stop | 21/21 | 0 | 2 | 268.0759 -> 268.0837 | 0.07130 -> 0.07130 | exitPrice 19, profit 19, exitGot 15, exitFee 5 |
| sl_tp | 600/600 | 0 | 126 | -89.1258 -> -89.1022 | 0.13097 -> 0.13078 | exitPrice 473, profit 474, exitGot 403, exitFee 101 |

Total profit moves by 0.061 USDT (demo) and 0.024 USDT (sl_tp); the differences sit in the orders whose exit price is rounded.

Regression and reproduction: CI needs no old binary. `strat/migrate/testdata/equiv` pins the old strategies, their conversion, the fixture bars and the `orders.csv`/`detail.json` the old engine wrote, `TestMigrateEquivalence` in package `strat/migrate/equiv` runs the converted strategies and compares order by order (TimescaleDB runs all 9 cases, QuestDB a 2-case smoke of the storage read path, about 25 s in total), and `TestMigrateEquivalenceProjectGolden` in `cli/tool` keeps the conversion from drifting. The full comparison with the real old binary is `scripts/migrate_equiv/run.sh` (it produced the table above); `scripts/migrate_equiv/golden.sh` regenerates the old engine's golden results.
