---
title: "Initialize new project"
---

If you have already configured and started banbot through [runbanbot](https://github.com/banbox/runbanbot), you do not need to view this page for project initialization.

If you have already completed the installation and startup of banbot through the [Quick Start](quick_local.md), you also do not need to view this page.

This page is only for experts who have installed Golang locally and intend to initialize a new strategy project from scratch.

## Initialize a New Project

If you are sure you want to create an empty strategy project, open the terminal and enter the following commands:

```shell
# mystrats is the project name and can be changed freely
mkdir mystrats
cd mystrats
go mod init mystrats
go get github.com/banbox/banbot
```

You do not need to download the source code of banbot; simply create a project to manage your trading strategies, and by adding the banbot dependency via `go get`, you can enjoy all the conveniences provided by banbot.

First, we create a `ma` folder to store the moving average strategy, create a `demo.go` file in `ma`, and implement our first simple moving average crossover buying and selling strategy:
```go
package ma

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

func init() {
	// Register the strategy in Banbot, and use ma: demo in the configuration file to reference this strategy later
	// The `init`function is a special function in Go that will be executed immediately when the current package is imported
	strat.AddStratGroup("ma", map[string]strat.FuncMakeStrat{
		"demo": Demo,
	})
}

func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 100,
		},
		Handlers: strat.Handlers{
			OnData: func(s *strat.StratJob, event *strat.DataEvent) {
				if !event.IsMain() {
					return
				}
				e := s.Env
				ma5 := ta.SMA(e.Close, 5)
				ma20 := ta.SMA(e.Close, 20)
				maCrx := ta.Cross(ma5, ma20)

				if maCrx == 1 {
					s.Enter(strat.Long, strat.Tag("open"))
				} else if maCrx == -1 {
					s.Exit(strat.Tag("exit"))
				}
			},
		},
	}
}
```
Then create a `main.go` file in the project root directory and write the following code to complete the entry startup file configuration
```go
package main

import (
	"github.com/banbox/banbot/cli"
	_ "mystrats/ma"
)

func main() {
	cli.RunCmd()
}
```

:::tip[Style Tips]
To maintain the maintainability of various strategies, we recommend placing similar strategies in the same `go package` package, and do not recommend implementing strategies directly in `main.go`. For the specific directory structure, please refer to [Sample Strategy Project](https://github.com/banbox/banstrats)

When backtesting, banbot will automatically back up the strategy source code for this backtest, making it easier to trace the effects of different versions of strategies.
:::

## Build and run

The current source requires Go 1.26.0 and declares toolchain Go 1.26.8. After creating the files, run:

```shell
go mod tidy
go build -o bot
./bot init --datadir /path/to/bandata
```

The generated `config.local.yml` needs no environment variable: `init` and later commands such as `backtest` run as they are. The exchange credential block for live trading (`accounts.user1.prod`, with the values `${BNB_API_KEY}` and `${BNB_API_SECRET}`) is appended to the file as comments; for live trading, uncomment it and export both variables before starting. A live command with an unset variable refuses to start with `env_var_missing` (see [Credentials and environment variables](./configuration.md#credentials-and-environment-variables)).

A new workspace starts on paper (`env: dry_run`) with a sample strategy of the binary that runs `init`: `ma:demo` when it is registered, else the built-in `examples:ma_cross`. It also creates the dashboard login `ban` with a random password, printed once; `config.local.yml` holds only its bcrypt hash (`api_server.users`). In the generated `config.local.yml`, set `run_policy` to `name: ma:demo`, `engine: time_series` and `run_timeframes: [15m]`. Configure the wallet, symbols and backtest range, then run `./bot backtest --datadir /path/to/bandata`. On Windows, compile with `go build -o bot.exe` and replace `./bot` with `.\bot.exe` in PowerShell.

`OnData` receives main, auxiliary and custom-series events; this example handles only main events. To handle only the main timeframe you can use `OnBar` instead. `Enter`/`Exit` enqueue requests for the order manager; success does not mean a fill. See [Custom strategy](./strat_custom.md) for subscriptions and error handling.

## Optional agent scaffold

Run `./bot mcp scaffold --project-dir . --apply` after building. This adds any missing `AGENTS.md` with verification commands and `.mcp.json.example` with placeholder paths for read-only stdio. Existing regular files are preserved. The developer Web **New Strategy** form offers the same option. See the [MCP guide](../advanced/mcp.md) for installation and verification. `bot web` already serves the developer MCP at `127.0.0.1:8001/api/mcp` by default.
