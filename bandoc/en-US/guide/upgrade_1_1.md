---
title: "Upgrading from v1.0.15 to v1.1.0"
---

Items marked **Breaking** must be handled before upgrading. Strategy projects run `go get github.com/banbox/banbot@v1.1.0` and rebuild; this version requires banexg v1.0.6.

## Steps {#steps}

1. Stop the bots and `bot hub`, and back up the data directory and database.
2. Run the start check `bot tool check-ledger <execution dir> --json`. It is read-only and lists the ledgers that would be refused.
3. Upgrade a Hub together with the bots connected to it.
4. Go through the breaking changes below.
5. Start the bots.

There is no new database migration, and the ledger schema version is unchanged. Before downgrading to v1.0.15, note that the old version lifts a risk freeze that needs a person after any successful reconciliation.

## Breaking changes {#breaking}

- **Breaking: linear contract multiplier.** For linear contracts on OKX, Gate, KuCoin, HTX and MEXC whose contract size is not 1, old ledgers have cost and PnL off by that factor, and stake-sized orders had the wrong size. The multiplier is now 1, and a ledger with old records is refused at start (`old_contract_units`). Check and close the positions at the venue, then archive the ledger with `bot tool new-ledger <data dir> --name <bot> --force-with-open-positions`.
- **Breaking: OKX derivative ledgers.** The rule version changed, so a ledger that registered an OKX contract is refused. Close the positions before upgrading and run `new-ledger` afterwards.
- **Breaking: ledger money scale.** A ledger whose two position records of one instrument have different precision is refused (`money_scale_conflict`).
- **Breaking: `capital_weight`.** With several time-series strategies in one account, weighted ones take their share and the rest is split equally; a weight without `engine` now applies too. A sum above 1, or a time-series weight of 0, is refused at load.
- **Breaking: environment of strategy processes.** Backtest, optimize, build and script processes started by banbot no longer inherit the whole environment, and `HOME` is an empty temporary directory. List other variables your strategy reads in `BanChildEnvPass` (comma separated).
- **Breaking: destructive research MCP tools** need a person's approval on the Web `/ai` page; `confirm: true` is refused, and over stdio these tools return `forbidden`. See [MCP](../advanced/mcp.md).
- **Breaking: a wrong credential returns 401** instead of being served as an anonymous client. A reverse proxy with its own Basic Auth must drop the `Authorization` header.
- **Breaking: script writes of paired keys** need an approval rule; user and account names starting with `agent:` are refused.
- **Breaking: signal push `signal_version` 4.** `multiplier` is 1 for linear crypto contracts; update the receiver. See [Notifications](./notifications.md#signal_format).

## Behaviour changes {#behaviour}

- Coin-margined (inverse) contracts can trade live (`prod`, `test`); `base_currency` must be the settlement coin. Start with small size and compare the ledger with the venue.
- Crypto option quantities are counted in the underlying coin, with a multiplier of 1.
- An account whose ledger disagrees with the venue starts but stays risk-frozen. A freeze raised by a data source or order manager error needs a restart or a manual unfreeze; other freezes lift once reconciliation matches.
- Several edits of one order are merged; one that cannot take effect reaches the strategy as `EvtOrderRejected` (`protection_not_applied`, `order_edit_not_applied`).
- Each `dry_run` account has its own order history, and `strat_perf` scores are kept per bot, environment and account. See [Live trading](./live_trading.md#upgrade-history-scores).
- `bot init` creates a paper workspace with a random dashboard password.
- A refused start carries a stable `reason` field on the `--error-format json` fatal line.

## Configuration and commands {#config}

No configuration key was removed or renamed. New keys: `ai_advice`, `report_tag_names`, `order_guard.late_fee_cap`, `run_policy[].no_review_apply`, `api_server.mcp.call_log`, `signal_push.api_url`, and the price and cutoff fields of `llm_models`. See [Configuration](./configuration.md).

New commands: `tool check-ledger`, `tool new-ledger`, `tool release-lease`, `mcp setup`, `mcp status`.

## AI features {#ai}

Without configuration, backtests and live runs call no model.

- Connect an AI client: see [Connect an AI client to a paper robot](../advanced/ai_connect.md).
- Skills are now English by default; Chinese is installed on a Chinese system locale, or with `--lang cn`.
- AI advice `ai_advice.mode`: `off`, `replay`, `shadow`, `paper`; `prod` and `test` accounts accept only `off`. See [AI advice](./ai_advice.md).
- Live writes requested by an AI client need approval by an account administrator in the dashboard.

## Fixed: check whether you were affected {#fixed}

- **A stop-loss change could be lost** (v1.0.2 to v1.0.15): when two edits of one order were made before the first was applied, the later one was discarded with only a warning. After upgrading, check the stops and take-profits of open orders.
- **Pairing codes on the `/ai` page** (v1.0.2 to v1.0.15): `bot web` could not read the MCP address when issuing one, so pairing could not complete. Issue a new code after upgrading.
