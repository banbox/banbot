---
title: "Custom terminal commands"
---

Besides [built-in commands](../guide/bot_usage.md), strategy applications can register Cobra commands. Keep command flags in local closure variables; no changes to a global argument struct in `config` or a central flag registry are needed.

## Register and run

This is a minimal entry point. When integrating into a strategy project, retain its strategy registrations and add command registration before `cli.RunCmd()`:

```go
package main

import (
    "fmt"

    "github.com/banbox/banbot/cli"
    "github.com/spf13/cobra"
)

func main() {
    app := cli.NewApp()
    app.AddGroup("custom", "custom tools")
    app.AddCommandFactory("custom", func() *cobra.Command {
        var greeting string
        cmd := &cobra.Command{
            Use:   "hello",
            Short: "Print a greeting",
            Args:  cobra.NoArgs,
            RunE: func(cmd *cobra.Command, args []string) error {
                _, err := fmt.Fprintln(cmd.OutOrStdout(), greeting)
                return err
            },
        }
        cmd.Flags().StringVar(&greeting, "greeting", "hello", "greeting text")
        return cmd
    })
    app.RunCmd()
}
```

```bash
go build -o bot
./bot custom hello --greeting "hello BanBot"
./bot custom hello --help
```

Registration lives on a `cli.App`; there is no process-wide registry. `cli.NewApp()` creates an independent command line (with its own process root) to register on. An empty parent registers at the root; register new groups with `app.AddGroup` first. `app.AddCommand(parent, *cobra.Command)` suits applications building one tree. For repeated or concurrent `app.NewRootCommand()` calls, use `app.AddCommandFactory` and return a fresh command with fresh flag variables each time. One Cobra command cannot attach to two trees.

`cli.NewApp`, `AddGroup`, `AddCommand` and `AddCommandFactory` are not part of the [stable import set](../guide/strat_custom.md#sdk_imports) (only `cli.RunCmd` is) and carry no compatibility promise.

Custom commands do not automatically inherit built-in configuration flags. Declare needed `--config` / `--datadir` flags and call `config.LoadSpec`; do not treat unparsed arguments as effective configuration or mutate configuration globals for a local flag. Propagate cancellation with `cmd.Context()` and return errors to the entry point.

## Rebuild a report from orders

```bash
bot tool bt-result --datadir /path/to/data --config report-config.yml --in /path/to/orders.gob --out /path/to/rebuilt
```

`bt-result` uses `--in`, not a positional file argument. Supply configuration, market, wallet, and required historical data matching the original orders to generate reports such as `assets.html`, `enters.html`, `detail.json`, and `orders.csv`. It does not guarantee offline operation without database/market data and does not rebuild factor `events.jsonl` / account-ledger reports.

See [entry API](../api/entry.md) for extension and cancellation interfaces and [opt API](../api/opt.md) for backtest dependencies.
