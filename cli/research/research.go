// Package research defines the strategy replay commands: `backtest`, `research`, the standalone expression
// commands `validate` and `explain`, and the research workflow subcommands.
package research

import (
	"context"
	"io"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/entry"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// BacktestOptions are the flags of `backtest`.
type BacktestOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.OutputFlag
	cmdkit.TimeRangeFlags
	cmdkit.StakeFlags
	cmdkit.PairFlags
	cmdkit.ProgressFlag
	cmdkit.BTStrictFlag
	Separate       bool
	OrderLifecycle bool
	// OfflineFallback is set by the Web workbench on its child back-tests (hidden flag).
	OfflineFallback bool
	Mode            string
}

func (o *BacktestOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.OutputFlag.Bind(fs)
	o.TimeRangeFlags.Bind(fs)
	o.StakeFlags.Bind(fs)
	o.PairFlags.Bind(fs)
	o.ProgressFlag.Bind(fs)
	fs.BoolVar(&o.Separate, "separate", false, "backtest each policy separately")
	o.BTStrictFlag.Bind(fs)
	fs.BoolVar(&o.OfflineFallback, "offline-fallback", false, "replay on the stored instrument master when the venue is unreachable")
	_ = fs.MarkHidden("offline-fallback")
	fs.BoolVar(&o.OrderLifecycle, "order-lifecycle", false, "write order-lifecycle.jsonl next to a time-series backtest report")
	fs.StringVar(&o.Mode, "mode", "", "override factor execution.mode: weights or events (default: YAML mode, then events)")
}

func (o *BacktestOptions) Validate() error { return o.ProgressFlag.Validate() }

// Run is the typed run the flags describe.
func (o *BacktestOptions) Run() entry.RunOptions {
	return entry.RunOptions{
		Process: cmdkit.Build(&o.Common, &o.TimeRangeFlags, &o.StakeFlags, &o.PairFlags, &o.BTStrictFlag),
		Out:     o.Out, Progress: o.Prefix, ProgressJSON: o.JSON(), ProgressFD: o.FD, Separate: o.Separate, OrderLifecycle: o.OrderLifecycle,
		OfflineFallback: o.OfflineFallback,
	}
}

// NewBacktest is `backtest`: it replays the time-series and factor policies of run_policy.
func NewBacktest() *cobra.Command {
	var command *cobra.Command
	command = cmdkit.Command("backtest", "backtest time-series and factor strategies from run_policy", &BacktestOptions{},
		func(ctx context.Context, o *BacktestOptions) error {
			return entry.Backtest(ctx, o.Run(), o.Mode, nil, command.OutOrStdout())
		})
	return command
}

// ParseBacktestTask parses the stored command line of a queued back-test like the `backtest` command does; the
// Web workbench's in-process executor replays its tasks through it.
func ParseBacktestTask(argv []string) (entry.BacktestTask, error) {
	var got entry.BacktestTask
	opts := &BacktestOptions{}
	command := cmdkit.Command("backtest", "", opts, func(_ context.Context, o *BacktestOptions) error {
		got = entry.BacktestTask{Options: o.Run(), Mode: o.Mode}
		return nil
	})
	command.SilenceUsage, command.SilenceErrors = true, true
	command.SetOut(io.Discard)
	command.SetErr(io.Discard)
	command.SetArgs(argv)
	if err := command.Execute(); err != nil {
		return entry.BacktestTask{}, err
	}
	return got, nil
}

// Options are the flags of `research`.
type Options struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.OutputFlag
	cmdkit.TimeRangeFlags
	cmdkit.StakeFlags
	cmdkit.PairFlags
}

func (o *Options) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.OutputFlag.Bind(fs)
	o.TimeRangeFlags.Bind(fs)
	o.StakeFlags.Bind(fs)
	o.PairFlags.Bind(fs)
}

func (o *Options) Validate() error { return nil }

// Run is the typed run the flags describe.
func (o *Options) Run() entry.RunOptions {
	return entry.RunOptions{Process: cmdkit.Build(&o.Common, &o.TimeRangeFlags, &o.StakeFlags, &o.PairFlags), Out: o.Out}
}

// NewResearch is `research`: factor policies replay with immutable historical input.
func NewResearch() *cobra.Command {
	var command *cobra.Command
	command = cmdkit.Command("research", "research factor policies with immutable historical input", &Options{},
		func(ctx context.Context, o *Options) error {
			return entry.Research(ctx, o.Run(), command.OutOrStdout())
		})
	addWorkflowCommands(command)
	return command
}
