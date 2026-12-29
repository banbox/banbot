---
title: "Typical workflow"
---

This page walks the full path from installation to live trading and AI collaboration. Each step links to the detailed page. Stages are independent; you do not have to complete all of them.

## 1. Install or build

| Option | Use it for | Notes |
| --- | --- | --- |
| Build your own strategy binary | Writing and backtesting your own strategies (required) | In a strategy project such as the example [banstrats](https://github.com/banbox/banstrats), run `go build -o bot`; strategies and Banbot compile into one file. See [Quick start](./quick_local.md) and [Initialize a project](./init_project.md) |
| Install the generic prebuilt binary | Only connecting an AI assistant to an existing service | Releases ship `banbot_<tag>_<os>_<arch>` archives and `checksums.txt`. Install with `scripts/install/install.sh` (`install.ps1` on Windows). Enough for `bot mcp connect`, `bot mcp doctor` and `bot mcp skills`; it does not contain your strategies |

## 2. Initialize and first-run setup

1. Run `./bot init --datadir /path/to/bandata` to create `config.yml` and `config.local.yml` in the data directory.
2. Run `./bot web --datadir /path/to/bandata` to start the developer WebUI (default `127.0.0.1:8000`). If runtime configuration or storage is not ready, the server enters setup-only mode, where research routes, task scheduling and MCP stay unavailable. Use the settings page to enter the database, exchange, market, stake currencies and backtest start date, test the connections before saving, and restart when prompted. The overview and settings pages show why the server is in this mode (for example a database that does not exist, with the `createdb` command, or a refused connection at host:port). MCP is not served in this mode; `bot mcp` exits with the same cause.
3. The home-page onboarding checklist checks the data directory, database, local candles, compiled strategies and backtest history, and points to the next step. If the binary includes a time-series example and no strategy is configured, you can pick the example as your first backtest strategy.
4. Binding to `0.0.0.0` or `::` requires `--password` (Basic Auth username `banbot`).

See [Quick start](./quick_local.md), [Configuration](./configuration.md) and [Database](./database.md).

## 3. Get a strategy

- **UI editor**: create and edit Go strategies on the developer **Strategy** page, then click **Build** to apply. Syntax is in [Custom strategy](./strat_custom.md); for factors and pairs see [Multi-factor strategies](./factor.md) and [Statistical arbitrage](./statarb.md).
- **AI assistance**: let an AI read, explain and edit strategies through MCP or the in-page browser assistant. By default `bot web` lets local clients edit strategy source and trigger builds (`--mcp-write=false` turns this off). See the [MCP guide](../advanced/mcp.md).
- **Scripts**: sandboxed JS scripts for research and signal notifications, managed from the developer **Script** page or the MCP script tools. Live signal scripts are covered in [Live trading](./live_trading.md).

## 4. Download data

Download the needed symbols and timeframes on the **Data** page and inspect coverage and gaps; the `bot kline down` family also works. For funding rates, open interest and external series see [Custom time-series data](./custom_data.md); maintenance tools are in [K-line tools](../advanced/kline_tools.md).

## 5. Backtest

**New backtest** runs a preflight first, then submits. Downloads, backtests and optimizations are tracked in **Task center** with status, progress and logs. A finished report shows the overview, orders, signals and fills, returns and the equity curve, and you can select two to eight backtests to compare. Tasks that lost their executor after a restart show as **Interrupted** and can be rerun from the saved configuration. See [Backtesting](./backtest.md).

## 6. Optimize

Use the **Optimize** page for hyperparameter search on time-series strategies, or rolling backtests to check robustness. See [Hyperparameter optimization](./hyperopt.md) and [Rolling optimization backtest](./roll_btopt.md).

## 7. Paper trading

A finished backtest, optimization trial or chosen strategy can open **Paper deployment preview**. After preflight passes, the developer server starts a managed `dry_run` robot and gives a separate dashboard login link. You can also export a live deployment package (zip) for a server. By default the paper robot hosts its Hub in-process; with `execution.hub_socket` set it uses that external Hub, where the account must already be registered. See [Live trading](./live_trading.md) and [Shared accounts and Hub](./execution.md).

## 8. Live trading

1. Run two checks before starting: `bot tool validate-config --for live` (static pre-flight) and `bot tool check-account` (a read-only account check over the network), see [Live Trading](./live_trading.md).
2. Start the Hub (public market data and account execution), then `bot trade`. With `api_server` configured you get the live Dashboard: board, orders, performance, risk, execution status, audit and inspection.
3. Configure WeCom, Telegram or email through `rpc_channels`; see [Notifications](./notifications.md).
4. Order, trading-switch and strategy changes requested by an AI wait on the approvals page for your confirmation. AI operation of real accounts is off by default and must be enabled explicitly as described in [Live trading](./live_trading.md); an emergency kill switch is available.

Validate fully in paper trading before considering a small live amount.

## 9. Operate with AI

- **Connect**: click **Connect AI** in the research Web UI or the live Dashboard, copy the one sentence and paste it into Claude Code, Codex, Cursor or another assistant to pair, with no manual config editing. See [Operating Banbot with AI](../advanced/ai_operate.md).
- **Three permission tiers**: read (default), operate (small changes) and trade (anything that moves money). A token never exceeds its creator's permissions, and real accounts add their own switch and approvals.
- **Three kinds of MCP endpoint**: developer (`bot web` serves `127.0.0.1:8001/api/mcp` by default; `bot mcp` also offers stdio), a single live robot (`api_server.mcp`), and a read/request gateway across robots (`banbot-fleet`). See the [MCP guide](../advanced/mcp.md).

## 10. Upgrading from an older version

When upgrading from v0.9.x, start with [Upgrading from v0.9.x](./upgrade_0_4.md) (configuration, database migration and rollback, API payloads, checklist). Old strategies and configurations are no longer supported at runtime; one batch command, `bot tool migrate-strategy`, converts both together (a single configuration also has `bot tool config-upgrade`), described in the [upgrade guide](./upgrade_guide.md); the row-by-row rewrite tables for strategy code are in [Strategy API migration](./strat_api_migration.md).
