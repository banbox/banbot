// Package live defines the live-trading commands: `trade`, `hub` and the `banbot live` group that manages
// live orders (plus `tool cmp-orders`, which compares exchange orders with a backtest).
package live

import (
	"context"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/entry"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// TradeOptions are the flags of `trade`.
type TradeOptions struct {
	cmdkit.Common
	cmdkit.StakeFlags
	cmdkit.PairFlags
	cmdkit.OutputFlag
	cmdkit.NoLifecycleFlag
	Spider   bool
	DryRun   bool
	Provider string
}

func (o *TradeOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.StakeFlags.Bind(fs)
	o.PairFlags.Bind(fs)
	fs.BoolVar(&o.Spider, "spider", false, "start the spider if it is not running")
	o.OutputFlag.Bind(fs)
	o.NoLifecycleFlag.Bind(fs)
	fs.BoolVar(&o.DryRun, "dry-run", false, "replay factor and mixed policies with historical input and simulated execution")
	fs.StringVar(&o.Provider, "live-provider", "", "override the registered factor live binding")
}

func (o *TradeOptions) Validate() error { return nil }

func (o *TradeOptions) Run() entry.RunOptions {
	process := cmdkit.Build(&o.Common, &o.StakeFlags, &o.PairFlags)
	o.NoLifecycleFlag.Apply(&process)
	return entry.RunOptions{Process: process, Out: o.Out}
}

// NewTrade is `trade`: the time-series and factor policies of run_policy trade live.
func NewTrade() *cobra.Command {
	var command *cobra.Command
	command = cmdkit.Command("trade", "trade time-series and factor strategies from run_policy", &TradeOptions{},
		func(ctx context.Context, o *TradeOptions) error {
			return entry.Trade(ctx, o.Run(), entry.TradeOptions{DryRun: o.DryRun, Provider: o.Provider}, command.OutOrStdout())
		})
	return command
}

// HubOptions are the flags of `hub`.
type HubOptions struct {
	cmdkit.Common
	cmdkit.NoLifecycleFlag
	Socket string
}

func (o *HubOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.NoLifecycleFlag.Bind(fs)
	fs.StringVar(&o.Socket, "execution-socket", "", "private local execution socket (default: <datadir>/execution/hub.sock)")
}

func (o *HubOptions) Validate() error { return nil }

// NewHub is `hub`: it hosts public market data and request-owned execution accounts.
func NewHub() *cobra.Command {
	command := cmdkit.Command("hub", "host public market data and request-owned execution accounts", &HubOptions{},
		func(_ context.Context, o *HubOptions) error {
			process := o.Process()
			o.NoLifecycleFlag.Apply(&process)
			return cmdkit.Err(entry.RunHub(process, o.Socket))
		})
	command.Aliases = []string{"spider"}
	return command
}

// CompareOrdersOptions are the flags of `tool cmp-orders`.
type CompareOrdersOptions struct {
	cmdkit.Common
	BotName, Account, Backtest string
	AmountRate                 float64
	SkipUnhit                  bool
}

func (o *CompareOrdersOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	fs.StringVar(&o.BotName, "bot-name", "", "bot name used for live trading")
	fs.StringVar(&o.Account, "account", "", "account whose API key will fetch orders")
	fs.StringVar(&o.Backtest, "bt-path", "", "backtest order file")
	fs.Float64Var(&o.AmountRate, "amt-rate", 0.1, "amount difference threshold from 0 to 1")
	fs.BoolVar(&o.SkipUnhit, "skip-unhit", true, "skip backtest pairs with no exchange orders")
}

func (o *CompareOrdersOptions) Validate() error { return nil }

// NewCompareOrders is `tool cmp-orders`: it compares exchange orders with a backtest.
func NewCompareOrders() *cobra.Command {
	command := cmdkit.Command("cmp-orders", "compare exchange orders with a backtest", &CompareOrdersOptions{},
		func(_ context.Context, o *CompareOrdersOptions) error {
			return cmdkit.Err(entry.RunCompareOrders(o.Process(), entry.CompareOrdersRequest{
				Backtest: o.Backtest, BotName: o.BotName, Account: o.Account, AmountRate: o.AmountRate, SkipUnhit: o.SkipUnhit,
			}))
		})
	command.Aliases = []string{"cmp_orders"}
	return command
}

// DownOrdersOptions are the flags of `live down-order`.
type DownOrdersOptions struct {
	cmdkit.Common
	Account, Exchange, Market, Start, End, Pairs string
	Force                                        bool
}

func (o *DownOrdersOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	fs.StringVar(&o.Account, "account", "", "account whose API key will fetch orders")
	fs.StringVar(&o.Exchange, "exchange", "", "venue identifier; default: the broker of the configuration's only market")
	fs.StringVar(&o.Market, "market", "", "venue market type: spot, linear, inverse, or option; default: the market's `type`")
	fs.StringVar(&o.Start, "timestart", "", "start time in a supported time format")
	fs.StringVar(&o.End, "timeend", "", "end time in a supported time format")
	fs.StringVar(&o.Pairs, "pairs", "", "comma-separated symbols")
	fs.BoolVar(&o.Force, "force", false, "force checking from the order timestamp")
}

func (o *DownOrdersOptions) Validate() error { return nil }

// NewDownOrders is `live down-order`.
func NewDownOrders() *cobra.Command {
	command := cmdkit.Command("down-order", "download exchange orders for an account", &DownOrdersOptions{},
		func(_ context.Context, o *DownOrdersOptions) error {
			return cmdkit.Err(entry.RunDownOrders(o.Process(), entry.DownOrdersRequest{
				Account: o.Account, Exchange: o.Exchange, Market: o.Market, Pairs: o.Pairs, Start: o.Start, End: o.End, Force: o.Force,
			}))
		})
	command.Aliases = []string{"down_order"}
	return command
}

// CloseOrdersOptions are the flags of `live close-order`.
type CloseOrdersOptions struct {
	cmdkit.Common
	Accounts, Pairs, Strategies string
	Exchange                    bool
}

func (o *CloseOrdersOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	fs.StringVar(&o.Accounts, "account", "", "comma-separated accounts; empty means all")
	fs.StringVar(&o.Pairs, "pair", "", "comma-separated pairs; empty means all")
	fs.StringVar(&o.Strategies, "strat", "", "comma-separated strategies; empty means all")
	fs.BoolVar(&o.Exchange, "exg", false, "close exchange positions directly")
}

func (o *CloseOrdersOptions) Validate() error { return nil }

// NewCloseOrders is `live close-order`.
func NewCloseOrders() *cobra.Command {
	command := cmdkit.Command("close-order", "close orders by account, pair, or strategy", &CloseOrdersOptions{},
		func(_ context.Context, o *CloseOrdersOptions) error {
			return cmdkit.Err(entry.RunCloseOrders(o.Process(), entry.CloseOrdersRequest{
				Accounts: o.Accounts, Pairs: o.Pairs, Strategies: o.Strategies, Exchange: o.Exchange,
			}))
		})
	command.Aliases = []string{"close_order"}
	return command
}
