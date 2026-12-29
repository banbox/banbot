
banbot
=======

banbot is a high-performance, event-driven trading system written in Go: multi-market, multi-symbol, multi-strategy, multi-period and multi-account. One strategy codebase runs in backtest, paper and live trading.

[![AGPLv3 licensed][agpl-badge]][agpl-url]
[![Discord chat][discord-badge]][discord-url]
[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/banbox/banbot)
[![zread](https://img.shields.io/badge/Ask_Zread-_.svg?style=flat&color=00b0aa&labelColor=000000&logo=data%3Aimage%2Fsvg%2Bxml%3Bbase64%2CPHN2ZyB3aWR0aD0iMTYiIGhlaWdodD0iMTYiIHZpZXdCb3g9IjAgMCAxNiAxNiIgZmlsbD0ibm9uZSIgeG1sbnM9Imh0dHA6Ly93d3cudzMub3JnLzIwMDAvc3ZnIj4KPHBhdGggZD0iTTQuOTYxNTYgMS42MDAxSDIuMjQxNTZDMS44ODgxIDEuNjAwMSAxLjYwMTU2IDEuODg2NjQgMS42MDE1NiAyLjI0MDFWNC45NjAxQzEuNjAxNTYgNS4zMTM1NiAxLjg4ODEgNS42MDAxIDIuMjQxNTYgNS42MDAxSDQuOTYxNTZDNS4zMTUwMiA1LjYwMDEgNS42MDE1NiA1LjMxMzU2IDUuNjAxNTYgNC45NjAxVjIuMjQwMUM1LjYwMTU2IDEuODg2NjQgNS4zMTUwMiAxLjYwMDEgNC45NjE1NiAxLjYwMDFaIiBmaWxsPSIjZmZmIi8%2BCjxwYXRoIGQ9Ik00Ljk2MTU2IDEwLjM5OTlIMi4yNDE1NkMxLjg4ODEgMTAuMzk5OSAxLjYwMTU2IDEwLjY4NjQgMS42MDE1NiAxMS4wMzk5VjEzLjc1OTlDMS42MDE1NiAxNC4xMTM0IDEuODg4MSAxNC4zOTk5IDIuMjQxNTYgMTQuMzk5OUg0Ljk2MTU2QzUuMzE1MDIgMTQuMzk5OSA1LjYwMTU2IDE0LjExMzQgNS42MDE1NiAxMy43NTk5VjExLjAzOTlDNS42MDE1NiAxMC42ODY0IDUuMzE1MDIgMTAuMzk5OSA0Ljk2MTU2IDEwLjM5OTlaIiBmaWxsPSIjZmZmIi8%2BCjxwYXRoIGQ9Ik0xMy43NTg0IDEuNjAwMUgxMS4wMzg0QzEwLjY4NSAxLjYwMDEgMTAuMzk4NCAxLjg4NjY0IDEwLjM5ODQgMi4yNDAxVjQuOTYwMUMxMC4zOTg0IDUuMzEzNTYgMTAuNjg1IDUuNjAwMSAxMS4wMzg0IDUuNjAwMUgxMy43NTg0QzE0LjExMTkgNS42MDAxIDE0LjM5ODQgNS4zMTM1NiAxNC4zOTg0IDQuOTYwMVYyLjI0MDFDMTQuMzk4NCAxLjg4NjY0IDE0LjExMTkgMS42MDAxIDEzLjc1ODQgMS42MDAxWiIgZmlsbD0iI2ZmZiIvPgo8cGF0aCBkPSJNNCAxMkwxMiA0TDQgMTJaIiBmaWxsPSIjZmZmIi8%2BCjxwYXRoIGQ9Ik00IDEyTDEyIDQiIHN0cm9rZT0iI2ZmZiIgc3Ryb2tlLXdpZHRoPSIxLjUiIHN0cm9rZS1saW5lY2FwPSJyb3VuZCIvPgo8L3N2Zz4K&logoColor=ffffff)](https://zread.ai/banbox/banbot)

[agpl-badge]: https://img.shields.io/badge/license-AGPL--v3-green.svg
[agpl-url]: https://github.com/banbox/banbot/blob/develop/LICENSE
[discord-badge]: https://img.shields.io/discord/1289838115325743155.svg?logo=discord&style=flat-square
[discord-url]: https://discord.com/invite/XXjA8ctqga

### Main Features
* **Multi-market**: crypto, US/HK/A-share stocks, futures, forex, bonds and options in one runtime. Markets, data venues, trading venues, accounts and rule profiles (lots, T+N, fees, margin) are declared in configuration, not in strategy code. See [Multi-market configuration](bandoc/en-US/guide/multi_market.md).
* **Three strategy engines on one data, backtest and execution stack**: per-symbol time-series callbacks ([Custom strategy](bandoc/en-US/guide/strat_custom.md)), cross-sectional multi-factor portfolios with an expression language ([Multi-factor strategies](bandoc/en-US/guide/factor.md)), and statistical arbitrage including spot-perpetual carry ([Statistical arbitrage](bandoc/en-US/guide/statarb.md)). Engines can be mixed in one run.
* **Shared accounts and Hub**: live (`prod`) and paper (`dry_run`) robots send orders through a local Hub that owns the account ledger, net execution, protective orders, recovery and reconciliation; several robots can share one physical account with strategy budgets. See [Shared accounts and Hub](bandoc/en-US/guide/execution.md).
* **Backtest/paper parity**: the same strategy code and order model run in backtest, paper and live; the differences per market are tabulated in the [paper and backtest matrix](bandoc/en-US/guide/paper_matrix.md). No lookahead.
* **Arbitrary time-series data**: K-line extension columns and third-party series (`funding_rate`, `open_interest`, mark/index/premium klines, your own) are read, stored and passed like candles. See [Custom data](bandoc/en-US/guide/custom_data.md).
* **Data backends**: TimescaleDB and QuestDB for time series, SQLite for orders and UI tasks. See [Database](bandoc/en-US/guide/database.md).
* **Web UI**: write and compile strategies, download data, backtest, optimize (bayes/tpe/random/cmaes/ipop-cmaes/bipop-cmaes), deploy paper/live bots and monitor them from a dashboard, without an IDE.
* **AI-ready**: the Web UI starts a local MCP endpoint, so Claude Code, Codex or Cursor can research, backtest and edit strategies; an embedded assistant and sandboxed JS scripts are built in. See [AI and MCP](bandoc/en-US/advanced/ai_operate.md).
* **Scriptable CLI**: query commands print versioned JSON (`--json`, `--progress-format json`, `--error-format json`) with stable codes and exit statuses; read-only `bot tool` queries cover instruments, bars, coverage, markets, venues, capabilities, configuration checks and the strategy SDK import set. See [CLI JSON contracts](bandoc/en-US/guide/cli_json.md).
* **Order types**: limit/stop entries, exchange-side stop-loss and take-profit, trailing stop, OCO.

![image](https://docs.banbot.site/uidev.gif)

### Supported venues
Data and trading venues are provided by [banexg](https://github.com/banbox/banexg) (crypto exchanges such as binance, okx and bybit; stock, futures and forex brokers and data sources such as longbridge, tiger, tqsdk, tradovate, tushare and eodhd). Which venue can supply data, and which can trade, is described in [Multi-market configuration](bandoc/en-US/guide/multi_market.md). Live execution through the shared Hub is accepted per venue session and per instrument kind, see [Shared accounts and Hub](bandoc/en-US/guide/execution.md) and [Live trading](bandoc/en-US/guide/live_trading.md).

### Quick start

Fastest: use Docker via [runbanbot](https://github.com/banbox/runbanbot), which is written to be driven by your AI agent (point the agent at its `AGENTS.md`). To build from source (Go 1.26+):

```shell
git clone https://github.com/banbox/banstrats && cd banstrats   # example strategy project
go mod tidy && go build -o bot
./bot init --datadir ~/bandata        # writes config.yml / config.local.yml
./bot tool install-questdb            # once: the default database (or set database.db_type: timescale)
./bot backtest --datadir ~/bandata    # downloads public candles (no API key) and runs the sample strategy
./bot web  --datadir ~/bandata        # Web UI http://127.0.0.1:8000 + MCP http://127.0.0.1:8001/api/mcp
```

A generic prebuilt `bot` (enough for `bot mcp connect/doctor`) is attached to releases; install it with `scripts/install/install.sh` or `install.ps1`. Strategy work needs the binary compiled from your own strategy project.

`bot web` serves the Web UI plus a local MCP endpoint. Both are loopback-only by default; binding `--host 0.0.0.0` requires `--password`. Disable MCP with `--mcp=false`, or restrict it to read/run with `--mcp-write=false`.

### Typical workflow
1. **Set up** – open the Web UI; the home page checks data directory, database, candles, compiled strategies and backtests, and guides you through settings.
2. **Strategy** – edit Go strategies in the UI, ask an AI client over MCP, or use JS scripts; compile from the Web UI.
3. **Data** – download candles and other time series (funding rate, open interest, custom series); inspect coverage and gaps.
4. **Backtest and optimize** – submit tasks, follow them in the task center, review signals/fills/equity, compare runs, tune parameters.
5. **Paper and live** – preview and deploy a paper bot from a finished backtest, then run live through the shared-account Hub with the dashboard, approvals and notifications.
6. **Operate with AI** – click "Connect AI" in the Web UI or dashboard and paste one sentence into your AI client; permissions are read / operate / trade; order and strategy changes on a live bot need approval in the dashboard, and real accounts are off by default.

Details: [Typical workflow](bandoc/en-US/guide/workflow.md) · [Quick start](bandoc/en-US/guide/quick_local.md) · [MCP guide](bandoc/en-US/advanced/mcp.md).

### Strategy engines

Choose `run_policy.engine`: `time_series` (default) for per-symbol callbacks, or `factor` for native multi-factor/cross-sectional rounds. `bot backtest` and `bot trade` run either or both from one YAML configuration; mixed replay uses `execution.mode: events` and explicit account budgets. Factor research uses `bot research`, version archives `bot data archive`, and standalone expressions `bot validate` / `bot explain --spec`. See the [factor guide](bandoc/en-US/guide/factor.md) ([中文](bandoc/zh-CN/guide/factor.md)).

Factor live trading needs an application-registered verified transport, instrument/revision/funding evidence and startup reconciliation; missing capabilities fail explicitly. Paper/dry-run replay is a separate historical simulation.

Configurations from v0.9.x are not rewritten on load; removed keys fail with the replacement named. See [Upgrading from v0.9.x to v1.0](bandoc/en-US/guide/upgrade_0_4.md) and the [configuration guide](bandoc/en-US/guide/configuration.md).

### Work with AI
Attach the knowledge base that matches your strategy engine (Chinese / English) to any AI conversation to tell it the strategy you want to test:

| Engine | 中文 | English |
|--------|------|---------|
| Time series | [kb_ts_cn.md](kb/kb_ts_cn.md) | [kb_ts_en.md](kb/kb_ts_en.md) |
| Cross-sectional factor | [kb_factor_cn.md](kb/kb_factor_cn.md) | [kb_factor_en.md](kb/kb_factor_en.md) |
| Statistical arbitrage | [kb_statarb_cn.md](kb/kb_statarb_cn.md) | [kb_statarb_en.md](kb/kb_statarb_en.md) |
| Embedded JS scripts | [kb_script_cn.md](kb/kb_script_cn.md) | [kb_script_en.md](kb/kb_script_en.md) |

They are also embedded in the Go package `github.com/banbox/banbot/kb` and can be loaded from code:

```go
// lang: "cn" | "en"; names: "ts" | "factor" | "statarb" | "script" (at least one, joined by kb.Separator)
text, err := kb.GetKB("en", "ts", "factor")
```

Or immediately test your idea using the [Banbot Workflow](https://www.banbot.site/zh-CN/ai).

For live or research servers, `bot mcp connect <code> --apply` pairs an AI client with one sentence; see [Work with AI](bandoc/en-US/advanced/ai_operate.md).

### Document
Please go to [BanBot Website](https://www.banbot.site/) and the [documentation site](https://docs.banbot.site/) for documents; maintainers' module docs are in [doc/project](doc/project/README.md) and the repository doc index is [doc/README.md](doc/README.md).

### Contributing
Follow [How to Contribute](doc/contribute.md). Get in touch via [Discord](https://discord.com/invite/XXjA8ctqga) to discuss development, new features, and the roadmap.
Unless you explicitly state otherwise, any contributions intentionally submitted for inclusion in a banbot workspace you create shall be licensed under AGPLv3, without any additional terms or conditions.

### Donate
If banbot made your life easier and you want to help us improve it further, or if you want to speed up development of new features, please support us with a tip. We appreciate all contributions!  

| METHOD | ADDRESS                                    |
|--------|--------------------------------------------|
| BTC    | bc1qah04suzc2amupds7uqgpukellktscuuyurgflt |
| ETH    | 0xedBF0e5ABD81e5F01c088f6B6991a623dB14D43b |

### LICENSE
This project is dual-licensed under GNU AGPLv3 License and a commercial license. For free use and modifications of the code, you can use the AGPLv3 license. If you require commercial license with different terms, please contact me.
