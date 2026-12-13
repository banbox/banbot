// Package kline defines the `banbot kline` command group: download, maintenance and export of kline data.
package kline

import (
	"context"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/entry"
	"github.com/banbox/banbot/orm/archive"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/tools/dataio"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// DownOptions are the flags of `kline down`.
type DownOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.TimeRangeFlags
	cmdkit.PairFlags
	cmdkit.TimeFrameFlags
	Medium string
}

func (o *DownOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.TimeRangeFlags.Bind(fs)
	o.PairFlags.Bind(fs)
	o.TimeFrameFlags.Bind(fs)
	fs.StringVar(&o.Medium, "medium", "", "data medium: db or file")
}

func (o *DownOptions) Validate() error { return nil }

func (o *DownOptions) Process() entry.Process {
	return cmdkit.Build(&o.Common, &o.TimeRangeFlags, &o.PairFlags, &o.TimeFrameFlags)
}

// NewDown is `kline down`.
func NewDown() *cobra.Command {
	return cmdkit.Command("down", "download kline data from an exchange", &DownOptions{},
		func(_ context.Context, o *DownOptions) error { return cmdkit.Err(entry.RunDownData(o.Process())) })
}

// RepairRangesOptions are the flags of `kline repair-ranges`.
type RepairRangesOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.TimeRangeFlags
	cmdkit.PairFlags
	cmdkit.TimeFrameFlags
	cmdkit.MarketFlag
}

func (o *RepairRangesOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.TimeRangeFlags.Bind(fs)
	o.PairFlags.Bind(fs)
	o.TimeFrameFlags.Bind(fs)
	o.MarketFlag.Bind(fs)
}

func (o *RepairRangesOptions) Validate() error { return nil }

func (o *RepairRangesOptions) Process() entry.Process {
	return cmdkit.Build(&o.Common, &o.TimeRangeFlags, &o.PairFlags, &o.TimeFrameFlags)
}

// NewRepairRanges is `kline repair-ranges`.
func NewRepairRanges() *cobra.Command {
	return cmdkit.Command("repair-ranges", "rebuild kline range metadata from stored bars", &RepairRangesOptions{},
		func(_ context.Context, o *RepairRangesOptions) error {
			return cmdkit.Err(entry.RunRepairKlineRanges(o.Process(), o.Label, o.TimeFrameFlags.List()))
		})
}

// LoadOptions are the flags of `kline load`.
type LoadOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.InputFlag
	cmdkit.MarketFlag
}

func (o *LoadOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.InputFlag.Bind(fs)
	o.MarketFlag.Bind(fs)
}

func (o *LoadOptions) Validate() error { return nil }

// NewLoad is `kline load`.
func NewLoad() *cobra.Command {
	return cmdkit.Command("load", "load kline data from zip or CSV files", &LoadOptions{},
		func(_ context.Context, o *LoadOptions) error {
			return cmdkit.Err(entry.LoadKLinesToDB(o.Process(), o.Label, o.In))
		})
}

// AggOptions are the flags of `kline agg`.
type AggOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.PairFlags
	cmdkit.TimeFrameFlags
	cmdkit.MarketFlag
}

func (o *AggOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.PairFlags.Bind(fs)
	o.TimeFrameFlags.Bind(fs)
	o.MarketFlag.Bind(fs)
}

func (o *AggOptions) Validate() error { return nil }

func (o *AggOptions) Process() entry.Process {
	return cmdkit.Build(&o.Common, &o.PairFlags, &o.TimeFrameFlags)
}

// NewAgg is `kline agg`.
func NewAgg() *cobra.Command {
	return cmdkit.Command("agg", "aggregate kline data into larger timeframes", &AggOptions{},
		func(_ context.Context, o *AggOptions) error {
			return cmdkit.Err(entry.AggKlineBigs(o.Process(), o.Label, dataio.AggOptions{
				Pairs: o.PairFlags.List(), TimeFrames: o.TimeFrameFlags.List(),
			}))
		})
}

// ExportOptions are the flags of `kline export`.
type ExportOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.OutputFlag
	cmdkit.PairFlags
	cmdkit.TimeFrameFlags
	cmdkit.MarketFlag
	Adj string
}

func (o *ExportOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.OutputFlag.Bind(fs)
	o.PairFlags.Bind(fs)
	o.TimeFrameFlags.Bind(fs)
	fs.StringVar(&o.Adj, "adj", "", "kline adjustment: pre, post, or none")
	o.MarketFlag.Bind(fs)
}

func (o *ExportOptions) Validate() error { return nil }

func (o *ExportOptions) Process() entry.Process {
	return cmdkit.Build(&o.Common, &o.PairFlags, &o.TimeFrameFlags)
}

// NewExport is `kline export`.
func NewExport() *cobra.Command {
	return cmdkit.Command("export", "export kline data from the database to CSV files", &ExportOptions{},
		func(_ context.Context, o *ExportOptions) error {
			return cmdkit.Err(entry.RunExportKlines(o.Process(), o.Label, dataio.ExportOptions{
				Out: o.Out, Pairs: o.PairFlags.List(), TimeFrames: o.TimeFrameFlags.List(), Adj: o.Adj,
			}))
		})
}

// PurgeOptions are the flags of `kline purge`.
type PurgeOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.PairFlags
	cmdkit.TimeFrameFlags
	cmdkit.MarketFlag
	ExgReal string
}

func (o *PurgeOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	fs.StringVar(&o.ExgReal, "exg-real", "", "listing scope (exchange identifier) of the instruments to purge; empty matches every scope")
	o.PairFlags.Bind(fs)
	o.TimeFrameFlags.Bind(fs)
	o.MarketFlag.Bind(fs)
}

func (o *PurgeOptions) Validate() error { return nil }

func (o *PurgeOptions) Process() entry.Process {
	return cmdkit.Build(&o.Common, &o.PairFlags, &o.TimeFrameFlags)
}

// NewPurge is `kline purge`.
func NewPurge() *cobra.Command {
	return cmdkit.Command("purge", "delete matching kline data", &PurgeOptions{},
		func(_ context.Context, o *PurgeOptions) error {
			return cmdkit.Err(entry.RunPurgeKlines(o.Process(), o.Label, dataio.PurgeOptions{
				Pairs: o.PairFlags.List(), TimeFrames: o.TimeFrameFlags.List(), ExgReal: o.ExgReal,
			}))
		})
}

// CorrectOptions are the flags of `kline correct`.
type CorrectOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.PairFlags
	cmdkit.MarketFlag
}

func (o *CorrectOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.PairFlags.Bind(fs)
	o.MarketFlag.Bind(fs)
}

func (o *CorrectOptions) Validate() error { return nil }

func (o *CorrectOptions) Process() entry.Process { return cmdkit.Build(&o.Common, &o.PairFlags) }

// NewCorrect is `kline correct`.
func NewCorrect() *cobra.Command {
	return cmdkit.Command("correct", "synchronize klines between timeframes", &CorrectOptions{},
		func(_ context.Context, o *CorrectOptions) error {
			return cmdkit.Err(entry.RunKlineCorrect(o.Process(), o.Label, series.KlineSyncOptions{Pairs: o.PairFlags.List()}))
		})
}

// VerifyOptions are the flags of `kline verify`.
type VerifyOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.PairFlags
	cmdkit.MarketFlag
	Tables    string
	BatchSize int
}

func (o *VerifyOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.PairFlags.Bind(fs)
	fs.StringVar(&o.Tables, "tables", "", "comma-separated database tables")
	fs.IntVar(&o.BatchSize, "batch-size", 0, "task batch size")
	o.MarketFlag.Bind(fs)
}

func (o *VerifyOptions) Validate() error { return nil }

func (o *VerifyOptions) Process() entry.Process { return cmdkit.Build(&o.Common, &o.PairFlags) }

// NewVerify is `kline verify`.
func NewVerify() *cobra.Command {
	return cmdkit.Command("verify", "verify kline data against series-range metadata", &VerifyOptions{},
		func(_ context.Context, o *VerifyOptions) error {
			return cmdkit.Err(entry.RunVerifyData(o.Process(), o.Label, archive.VerifyOptions{
				Pairs: o.PairFlags.List(), Tables: cmdkit.Split(o.Tables), BatchSize: o.BatchSize,
			}))
		})
}

// AdjOptions are the flags of `kline adj-calc` and `kline adj-export`.
type AdjOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.OutputFlag
	cmdkit.PairFlags
	cmdkit.MarketFlag
}

func (o *AdjOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.OutputFlag.Bind(fs)
	o.PairFlags.Bind(fs)
	o.MarketFlag.Bind(fs)
}

func (o *AdjOptions) Validate() error { return nil }

func (o *AdjOptions) Process() entry.Process { return cmdkit.Build(&o.Common, &o.PairFlags) }

// NewAdjCalc is `kline adj-calc`.
func NewAdjCalc() *cobra.Command {
	command := cmdkit.Command("adj-calc", "recalculate adjustment factors", &AdjOptions{},
		func(_ context.Context, o *AdjOptions) error {
			return cmdkit.Err(entry.RunKlineAdjFactors(o.Process(), o.Label, series.AdjFactorOptions{OutPath: o.Out}))
		})
	command.Aliases = []string{"adj_calc"}
	return command
}

// NewAdjExport is `kline adj-export`.
func NewAdjExport() *cobra.Command {
	command := cmdkit.Command("adj-export", "export adjustment factors to CSV", &AdjOptions{},
		func(_ context.Context, o *AdjOptions) error {
			return cmdkit.Err(entry.RunExportAdjFactors(o.Process(), o.Label, dataio.AdjExportOptions{Out: o.Out, Pairs: o.PairFlags.List()}))
		})
	command.Aliases = []string{"adj_export"}
	return command
}
