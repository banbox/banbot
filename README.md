
banbot
=======

banbot is a high-performance, easy-to-use, multi-symbol, multi-strategy, multi-period, multi-account event-driven trading robot.

[![AGPLv3 licensed][agpl-badge]][agpl-url]
[![Discord chat][discord-badge]][discord-url]
[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/banbox/banbot)
[![zread](https://img.shields.io/badge/Ask_Zread-_.svg?style=flat&color=00b0aa&labelColor=000000&logo=data%3Aimage%2Fsvg%2Bxml%3Bbase64%2CPHN2ZyB3aWR0aD0iMTYiIGhlaWdodD0iMTYiIHZpZXdCb3g9IjAgMCAxNiAxNiIgZmlsbD0ibm9uZSIgeG1sbnM9Imh0dHA6Ly93d3cudzMub3JnLzIwMDAvc3ZnIj4KPHBhdGggZD0iTTQuOTYxNTYgMS42MDAxSDIuMjQxNTZDMS44ODgxIDEuNjAwMSAxLjYwMTU2IDEuODg2NjQgMS42MDE1NiAyLjI0MDFWNC45NjAxQzEuNjAxNTYgNS4zMTM1NiAxLjg4ODEgNS42MDAxIDIuMjQxNTYgNS42MDAxSDQuOTYxNTZDNS4zMTUwMiA1LjYwMDEgNS42MDE1NiA1LjMxMzU2IDUuNjAxNTYgNC45NjAxVjIuMjQwMUM1LjYwMTU2IDEuODg2NjQgNS4zMTUwMiAxLjYwMDEgNC45NjE1NiAxLjYwMDFaIiBmaWxsPSIjZmZmIi8%2BCjxwYXRoIGQ9Ik00Ljk2MTU2IDEwLjM5OTlIMi4yNDE1NkMxLjg4ODEgMTAuMzk5OSAxLjYwMTU2IDEwLjY4NjQgMS42MDE1NiAxMS4wMzk5VjEzLjc1OTlDMS42MDE1NiAxNC4xMTM0IDEuODg4MSAxNC4zOTk5IDIuMjQxNTYgMTQuMzk5OUg0Ljk2MTU2QzUuMzE1MDIgMTQuMzk5OSA1LjYwMTU2IDE0LjExMzQgNS42MDE1NiAxMy43NTk5VjExLjAzOTlDNS42MDE1NiAxMC42ODY0IDUuMzE1MDIgMTAuMzk5OSA0Ljk2MTU2IDEwLjM5OTlaIiBmaWxsPSIjZmZmIi8%2BCjxwYXRoIGQ9Ik0xMy43NTg0IDEuNjAwMUgxMS4wMzg0QzEwLjY4NSAxLjYwMDEgMTAuMzk4NCAxLjg4NjY0IDEwLjM5ODQgMi4yNDAxVjQuOTYwMUMxMC4zOTg0IDUuMzEzNTYgMTAuNjg1IDUuNjAwMSAxMS4wMzg0IDUuNjAwMUgxMy43NTg0QzE0LjExMTkgNS42MDAxIDE0LjM5ODQgNS4zMTM1NiAxNC4zOTg0IDQuOTYwMVYyLjI0MDFDMTQuMzk4NCAxLjg4NjY0IDE0LjExMTkgMS42MDAxIDEzLjc1ODQgMS42MDAxWiIgZmlsbD0iI2ZmZiIvPgo8cGF0aCBkPSJNNCAxMkwxMiA0TDQgMTJaIiBmaWxsPSIjZmZmIi8%2BCjxwYXRoIGQ9Ik00IDEyTDEyIDQiIHN0cm9rZT0iI2ZmZiIgc3Ryb2tlLXdpZHRoPSIxLjUiIHN0cm9rZS1saW5lY2FwPSJyb3VuZCIvPgo8L3N2Zz4K&logoColor=ffffff)](https://zread.ai/banbox/banbot)

[agpl-badge]: https://img.shields.io/badge/license-AGPL--v3-green.svg
[agpl-url]: https://github.com/banbox/banbot/blob/develop/LICENSE
[discord-badge]: https://img.shields.io/discord/1289838115325743155.svg?logo=discord&style=flat-square
[discord-url]: https://discord.com/invite/XXjA8ctqga

### Main Features
* web ui: write strategy, download data, backtest, optimize and deploy paper/live bots without an IDE.
* AI-ready: the Web UI starts a local MCP endpoint by default, so Claude Code, Codex or Cursor can research, backtest and edit strategies; an embedded assistant and sandboxed JS scripts are built in. See [AI and MCP](bandoc/en-US/advanced/ai_operate.md).
* high-performance: backtest for 1 year klines in seconds.
* easy-to-use: write once, support both backtesting and real trading.
* flexible: free combination of symbols, strategies and time frames.
* event-driven: no lookahead, more freedom to implement your trade ideas.
* scalable: trade multiple exchange accounts simultaneously.
* hyper opt: support bayes/tpe/random/cmaes/ipop-cmaes/bipop-cmaes
* time-series strategies: per-symbol Go callbacks over main/auxiliary timeframes, see [Custom strategy](bandoc/en-US/guide/strat_custom.md).
* factor / cross-sectional engine: multi-factor ranking, portfolios and research, see [Multi-factor strategies](bandoc/en-US/guide/factor.md).
* statistical arbitrage and carry: pairs/spread strategies, including same-exchange spot-perpetual carry, see [Statistical arbitrage](bandoc/en-US/guide/statarb.md).
* arbitrary time-series data: K-line extension columns and third-party series; built-in sources include `funding_rate`, `open_interest` and mark/index/premium klines, see [Custom data](bandoc/en-US/guide/custom_data.md).
* order types: limit/stop entries, exchange-side stop-loss and take-profit, trailing stop, see [Custom strategy](bandoc/en-US/guide/strat_custom.md).

![image](https://docs.banbot.site/uidev.gif)

### Supported Exchanges
banbot supports exchanges powered by [banexg](https://github.com/banbox/banexg). The markets below are what the adapters provide for market data and backtesting; default live execution (shared Hub, `prod`/`dry_run`) currently accepts linear perpetual accounts only, see the [Shared accounts and Hub](bandoc/en-US/guide/execution.md) guide.

| logo                                                                                                            | id      | name              | ver | websocket | 
|-----------------------------------------------------------------------------------------------------------------|---------|-------------------|-----|-----------|
| ![binance](https://user-images.githubusercontent.com/1294454/29604020-d5483cdc-87ee-11e7-94c7-d1a8d9169293.jpg) | binance | spot/usd-m/coin-m | *   | Y         |
| ![okx](https://user-images.githubusercontent.com/1294454/152485636-38b19e4a-bece-4dec-979a-5982859ffc04.jpg) | okx | spot/usd-m/coin-m | *   | Y         |
| bybit | bybit | spot/usd-m/coin-m | *   | Y         |

### Quick start

Fastest: use Docker via [runbanbot](https://github.com/banbox/runbanbot). To build from source (Go 1.26+):

```shell
git clone https://github.com/banbox/banstrats && cd banstrats   # example strategy project
go mod tidy && go build -o bot
./bot init --datadir ~/bandata        # writes config.yml / config.local.yml
./bot web  --datadir ~/bandata        # Web UI http://127.0.0.1:8000 + MCP http://127.0.0.1:8001/api/mcp
```

A generic prebuilt `bot` (enough for `bot mcp connect/doctor`) is attached to every release; install it with `scripts/install/install.sh` or `install.ps1`. Strategy work needs the binary compiled from your own strategy project.

`bot web` serves the Web UI plus a local MCP endpoint. Both are loopback-only by default; binding `--host 0.0.0.0` requires `--password`. Disable MCP with `--mcp=false`, or restrict it to read/run with `--mcp-write=false`.

### Typical workflow
1. **Set up** – open the Web UI; the home page checks data directory, database, candles, compiled strategies and backtests, and guides you through settings.
2. **Strategy** – edit Go strategies in the UI, ask an AI client over MCP, or use JS scripts; compile from the Web UI.
3. **Data** – download candles and other time series (funding rate, open interest, custom series); inspect coverage and gaps.
4. **Backtest and optimize** – submit tasks, follow them in the task center, review signals/fills/equity, compare runs, tune parameters.
5. **Paper and live** – preview and deploy a paper bot from a finished backtest, then run live through the shared-account Hub with the dashboard, approvals and notifications.
6. **Operate with AI** – click "Connect AI" in the Web UI or dashboard and paste one sentence into your AI client; permissions are read / operate / trade, and real-account writes need approval.

Details: [Typical workflow](bandoc/en-US/guide/workflow.md) · [Quick start](bandoc/en-US/guide/quick_local.md) · [MCP guide](bandoc/en-US/advanced/mcp.md).

### Work with AI
Attach the knowledge base that matches your strategy engine (Chinese / English) to any AI conversation to tell it the strategy you want to test:

| Engine | 中文 | English |
|--------|------|---------|
| Time series | [kb_ts_cn.md](kb/kb_ts_cn.md) | [kb_ts_en.md](kb/kb_ts_en.md) |
| Cross-sectional factor | [kb_factor_cn.md](kb/kb_factor_cn.md) | [kb_factor_en.md](kb/kb_factor_en.md) |
| Statistical arbitrage | [kb_statarb_cn.md](kb/kb_statarb_cn.md) | [kb_statarb_en.md](kb/kb_statarb_en.md) |

They are also embedded in the Go package `github.com/banbox/banbot/kb` and can be loaded from code:

```go
// lang: "cn" | "en"; names: "ts" | "factor" | "statarb" (at least one, joined by kb.Separator)
text, err := kb.GetKB("en", "ts", "factor")
```

More docs: [doc/README.md](doc/README.md).

Or immediately test your idea using the [Banbot Workflow](https://www.banbot.site/zh-CN/ai).

For live or research servers, `bot mcp connect <code>` pairs an AI client with one sentence; see [Work with AI](bandoc/en-US/advanced/ai_operate.md).

### Document
Please go to [BanBot Website](https://www.banbot.site/) and the [documentation site](https://docs.banbot.site/) for documents; maintainers' module docs are in [doc/project](doc/project/README.md).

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

### Strategy engines

Choose run_policy.engine: time_series (default) for per-symbol callbacks or factor for native multi-factor/cross-sectional rounds. Root `banbot backtest` / `banbot trade` run either or both from one YAML configuration. Mixed replay uses execution.mode: events and explicit account budgets. Factor research uses root `research`, version archives use `data archive`, and standalone expressions use root `validate` / `explain --spec`. See the [English guide](bandoc/en-US/guide/factor.md), [中文指南](bandoc/zh-CN/guide/factor.md), [API](bandoc/en-US/api/factor.md).

Factor live needs application-registered verified transport, instrument/revision/funding evidence and startup reconciliation. Missing capabilities fail explicitly; SDK support alone does not prove real factor venue readiness. Paper/dry-run is separate historical simulation.

Configuration retains v0.5 root keys without requiring a version marker, and ordinary loading leaves YAML unchanged. Explicit `run_policy[].engine` enables new engine options; factor fields belong directly to each policy and account execution overrides to root `accounts.<name>`. See the [compatibility comparison](doc/config_compatibility.md) and [configuration guide](bandoc/en-US/guide/configuration.md).
