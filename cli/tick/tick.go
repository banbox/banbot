// Package tick defines the `banbot tick` command group: tick data conversion.
package tick

import (
	"context"

	"github.com/banbox/banbot/cli/cmdkit"
	tools "github.com/banbox/banbot/cli/tool/offline"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// Options are the flags of the tick commands.
type Options struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.InputFlag
	cmdkit.OutputFlag
}

func (o *Options) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.InputFlag.Bind(fs)
	o.OutputFlag.Bind(fs)
}

func (o *Options) Validate() error { return nil }

func (o *Options) tickOptions() tools.TickOptions { return tools.TickOptions{In: o.In, Out: o.Out} }

// NewConvert is `tick convert`.
func NewConvert() *cobra.Command {
	return cmdkit.Command("convert", "convert tick data formats", &Options{},
		func(_ context.Context, o *Options) error { return cmdkit.Err(tools.RunFormatTick(o.tickOptions())) })
}

// NewToKline is `tick to-kline`.
func NewToKline() *cobra.Command {
	command := cmdkit.Command("to-kline", "build klines from tick data", &Options{},
		func(_ context.Context, o *Options) error { return cmdkit.Err(tools.Build1mWithTicks(o.tickOptions())) })
	command.Aliases = []string{"to_kline"}
	return command
}
