---
title: "Banbot user guide"
---

Banbot is a high-performance, easy-to-use, multi-variety, multi-strategy, multi-period, multi-account event-driven trading robot. It supports backtesting, hyperparameter tuning, and real-time trading.
Supports crypto, stock, futures and forex markets, and the robot can be viewed through the WebUI.

:::danger[Disclaimer]
This software is for research and educational purposes only. Do not invest more money than you can afford. Use this software at your own risk. The author and all related parties are not responsible for your trading results.

Please conduct sufficient backtesting, rolling testing, and simulated real-time trading before considering running the trading robot with a small amount. Do not invest money before understanding how it works and the expected profit/loss.

We strongly recommend that you have basic golang programming knowledge and understand the robot's operating mechanism by reading the source code.
:::

## Choose a workflow

| Goal | Start here |
| --- | --- |
| See the full path from install to live trading and AI | [Typical workflow](./workflow.md) |
| Install and run a first backtest | [Quick start](./quick_local.md), [Configuration](./configuration.md), [Backtesting](./backtest.md) |
| Write Go strategies or add data | [Initialize a project](./init_project.md), [Custom strategy](./strat_custom.md), [Custom time-series data](./custom_data.md) |
| Research several markets together (stocks, futures, forex, bonds, ...) | [Multi-market configuration](./multi_market.md), [Calendars and sessions](./calendar_sessions.md), [Trading rules](./trading_rules.md), [Adjustment](./adjustment.md), [Corporate actions](./corp_actions.md), [Fundamentals](./fundamentals.md), [Universe](./universe.md), [Continuous futures](./continuous_futures.md), [Options and bonds](./options_bonds.md), [Reports](./reports.md) |
| Upgrade from v0.9.x to v1.0 | [Upgrading from v0.9.x](./upgrade_0_4.md) |
| Research factors, pairs and portfolios | [Multi-factor strategies](./factor.md) |
| Run simulated/live trading and shared accounts | [Live trading](./live_trading.md) |
| Manage storage and historical data | [Database](./database.md), [Data tools](../advanced/kline_tools.md) |
| Look up commands and developer APIs | [Commands](./bot_usage.md), API |

## Main features
* High performance: Go and banta cache indicator state; runtime depends on strategies, data, timeframes and universe size
* Easy to use: one version of the strategy, supporting backtesting, simulated real-time trading and real trading at the same time
* Flexible: Freely combine different symbols, strategies and time periods
* Event-driven: processing follows data visibility; custom data must supply correct publication/revision information to avoid lookahead
* Scalability: A batch of strategies can be applied to multiple exchange accounts at the same time
* Hyperparameter tuning: Support bayes/tpe/random/cmaes/ipop-cmaes/bipop-cmaes
* Symbol universe: filters with scheduled refresh (backtests refresh on the backtest clock; on the default Hub live/paper path the symbols are fixed at start), see [Pair filters](./pair_filters.md)
* Websocket: Exchange transaction by transaction + order book data
* Indicator library: Built-in [banta](https://github.com/banbox/banta) high-performance indicator library, you can quickly develop custom indicators based on it
* Arbitrary time-series data: preserve K-line extension columns, external series, types and NULL values; see [Custom data](./custom_data.md)
* Two engines: time-series callbacks, cross-sectional portfolios, statistical pairs and mixed events replay; see [Factor guide](./factor.md)
* Time-series strategies: per-symbol callbacks over main/auxiliary timeframes; see [Custom strategy](./strat_custom.md)
* Factor and cross-sectional: multi-factor ranking, portfolios and research; see [Multi-factor strategies](./factor.md)
* Statistical arbitrage and carry: pairs/spread strategies, including same-exchange spot-perpetual carry; see [Statistical arbitrage](./statarb.md)
* Built-in derivatives data: `funding_rate`, `open_interest` (with long/short ratios) and mark/index/premium klines; see [Custom data](./custom_data.md)
* Advanced orders: limit/stop entries, exchange-side stop-loss and take-profit, trailing stop; see [Custom strategy](./strat_custom.md)
* LLM extension: an application-invoked model management library; see [AI](../advanced/ai.md)
* AI access (MCP): `bot web` serves the developer MCP at `127.0.0.1:8001/api/mcp` by default; Claude Code, Codex, Cursor and others pair in one sentence with read/operate/trade permission tiers; see [Operating Banbot with AI](../advanced/ai_operate.md) and the [MCP guide](../advanced/mcp.md)
* Scripts: sandboxed JS scripts for research and live signal notifications; see [Live trading](./live_trading.md)

## WebUI
For strategy editing, data management, backtesting, optimization, the task center and paper deployment, with a built-in AI assistant and **Connect AI**. For the end-to-end journey see [Typical workflow](./workflow.md). `bot web` defaults to `127.0.0.1:8000`, where a password is optional. Binding to `0.0.0.0` or `::` requires `--password` (Basic Auth username: `banbot`).

The Settings page has a "Theme" option for light, dark or follow-system; the preference is stored in the browser.

![image](https://docs.banbot.site/uidev.gif)

## Dashboard UI
For managing live trading robots, it is recommended to deploy on servers closer to the exchange, with password access required. When `api_server` is enabled, a non-empty `api_server.jwt_secret_key` is required, otherwise startup is refused. The top bar has a theme switch.

![image](https://docs.banbot.site/dashboard.gif)

## Supported exchanges
Based on the unified interface provided by [banexg](https://github.com/banbox/banexg), data and trading venues are referenced in `markets` by their registered name (venue id); see [Configuration](./configuration.md#markets-venues-and-accounts) and [Multi-market](./multi_market.md).

> We support [agent workflow script](https://github.com/banbox/banexg/blob/main/docs/dev_exg.py), which enables automated exchange integration based on codex/claude code. If you need support for other exchanges and have some development experience, you can use this script to quickly complete the development.

| Capability | Venue ids |
| --- | --- |
| Market data and trading | `alpaca` `aster` `backpack` `binance` `bingx` `bitget` `bybit` `coinbase` `cryptocom` `ctrader` `deribit` `dydx` `edgex` `extended` `gate` `grvt` `htx` `hyperliquid` `ig` `kis` `kraken` `kucoin` `lighter` `longbridge` `mexc` `oanda` `okx` `pacifica` `paradex` `saxo` `tiger` `tqsdk` `tradovate` `webull` `zerodha` |
| Market data and reference data only | `china` `databento` `eodhd` `massive` `tushare` `ustreasury` |

Market-data and historical replay capabilities depend on the banexg adapter. Default Hub live execution accepts `prod`/`test`/`dry_run` accounts, with spot, stock, linear and inverse contracts registered per instrument; single-leg options and bonds are supported (see [Options and bonds](./options_bonds.md)); multi-leg and inverse options and physically delivered futures are refused. See [Shared accounts and Hub](./execution.md). Symbol naming examples do not imply support on every exchange. The data, instruments and trading abilities each venue provides follow the documentation of its banexg adapter.

## Skill Requirements
* Basic Linux/Windows operations (environment variables, command line, editing configuration files)
* Fundamentals of the Go language ([Quick Start](https://go.dev/tour/welcome/2))
* Basic knowledge of quantitative trading

:::tip[tip]
It is recommended that you quickly learn the relevant basics through DeepSeek
:::

## Installation Requirements
### Hardware Requirements
* CPU: 2 cores
* Memory: 2GB
* Disk: 10GB

**Local Strategy Research** is recommended to have a configuration no lower than the one mentioned above.

**Live Deployment** is recommended to directly use the Linux cloud server with the configuration mentioned above.

:::tip[tip]
Use this as a starting point for small trials. Multiple symbols/accounts, factor panels and long replays have memory and storage requirements that depend on the actual workload.
:::

## Q & A
**What is the difference between the strategy project and banbot? Do I need to pull the banbot source code?**

You do not need to pull the banbot source code; you only need to reference the latest version of banbot via `go get` in your strategy project.  
The strategy project is the go project where you maintain all your strategy code, and it is also the place where you directly use `go build` to compile into a single executable file.

**What should I do if I don't understand the document?**

You can download the [GitHub repository](https://github.com/banbox/bandoc/) of this document, then open it with Cursor, and @codebase in the chat to ask any questions you have; Cursor will combine all the content of the document to provide you with a more understandable explanation.

**[More Common Questions](./faq.md)**

## Community Support
Welcome to the group chat, where we share questions, experiences, ideas, and strategies.
When scanning the green WeChat QR code, please add the note “banbot.”
<p style="display:flex;gap:20px;justify-content:center">
<img style="width:180px" src="/img/wechat_banbot.jpg"/>
<img style="width:180px" src="/img/telegram_banbot.png"/>
<img style="width:180px" src="/img/discord_banbot.png"/>
</p>

### Communities Links
[Discord Server](https://discord.com/invite/XXjA8ctqga)

[Telegram Group](https://t.me/banbot_quant)

## Factor and cross-sectional engine

Banbot supports time_series and factor engines: per-symbol event callbacks or Universe-wide factor rounds with multiple outputs, cross-sectional transforms and target portfolios. Both may appear in one run_policy; omitted engine retains time-series behavior.

See [Multi-factor strategies](./factor.md) and Factor API.
