package tool

import (
	"context"
	"os"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/entry"
	optools "github.com/banbox/banbot/opt/tools"
	"github.com/banbox/banbot/textx"
	"github.com/banbox/banbot/tools"
	"github.com/banbox/banbot/tools/dataio"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"go.uber.org/zap"
)

// InitOptions are the flags of `init`.
type InitOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
}

func (o *InitOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
}

func (o *InitOptions) Validate() error { return nil }

// NewInit is `init`: it initializes config.yml/config.local.yml in the data directory.
func NewInit() *cobra.Command {
	return cmdkit.Command("init", "initialize config.yml/config.local.yml in the data directory", &InitOptions{},
		func(_ context.Context, o *InitOptions) error { return cmdkit.Err(entry.RunInit(o.Process())) })
}

// DataServerOptions are the flags of `tool data-server`.
type DataServerOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	Listen   string
	MaxMsgMB int
}

func (o *DataServerOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	fs.StringVar(&o.Listen, "listen", "", "gRPC listen address of the data server (default :6789)")
	fs.IntVar(&o.MaxMsgMB, "max-msg-mb", 0, "gRPC message size limit of the data server in MiB (default 100)")
}

func (o *DataServerOptions) Validate() error { return nil }

// NewDataServer is `tool data-server`: it serves a gRPC data feeder.
func NewDataServer() *cobra.Command {
	command := cmdkit.Command("data-server", "serve a gRPC data feeder", &DataServerOptions{},
		func(_ context.Context, o *DataServerOptions) error {
			return cmdkit.Err(entry.RunDataServer(o.Process(), o.Listen, o.MaxMsgMB))
		})
	command.Aliases = []string{"data_server"}
	return command
}

// CalcPerfsOptions are the flags of `tool calc-perfs`.
type CalcPerfsOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.InputFlag
	cmdkit.OutputFlag
	InType string
}

func (o *CalcPerfsOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.InputFlag.Bind(fs)
	fs.StringVar(&o.InType, "in-type", "", "input data type")
	o.OutputFlag.Bind(fs)
}

func (o *CalcPerfsOptions) Validate() error { return nil }

// NewCalcPerfs is `tool calc-perfs`.
func NewCalcPerfs() *cobra.Command {
	command := cmdkit.Command("calc-perfs", "calculate Sharpe, Sortino, Ulcer Index and UPI for input data", &CalcPerfsOptions{},
		func(_ context.Context, o *CalcPerfsOptions) error {
			return cmdkit.Err(tools.CalcFilePerfs(tools.PerfOptions{In: o.In, Out: o.Out, InType: o.InType}))
		})
	command.Aliases = []string{"calc_perfs"}
	return command
}

// CorrOptions are the flags of `tool corr`.
type CorrOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.OutputFlag
	cmdkit.TimeFrameFlags
	cmdkit.MarketFlag
	OutType   string
	BatchSize int
	RunEvery  string
}

func (o *CorrOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.OutputFlag.Bind(fs)
	fs.StringVar(&o.OutType, "out-type", "", "output data type")
	o.TimeFrameFlags.Bind(fs)
	fs.IntVar(&o.BatchSize, "batch-size", 0, "task batch size")
	fs.StringVar(&o.RunEvery, "run-every", "", "interval between runs")
	o.MarketFlag.Bind(fs)
}

func (o *CorrOptions) Validate() error { return nil }

func (o *CorrOptions) Process() entry.Process { return cmdkit.Build(&o.Common, &o.TimeFrameFlags) }

// NewCorr is `tool corr`: it calculates a symbol correlation matrix.
func NewCorr() *cobra.Command {
	return cmdkit.Command("corr", "calculate a symbol correlation matrix", &CorrOptions{},
		func(_ context.Context, o *CorrOptions) error {
			return cmdkit.Err(entry.RunCorrelation(o.Process(), o.Label, dataio.CorrelationOptions{
				Out: o.Out, OutType: o.OutType, TimeFrames: o.TimeFrameFlags.List(), BatchSize: o.BatchSize, RunEvery: o.RunEvery,
			}))
		})
}

// LiveBarsOptions are the flags of `tool test-live-bars`. It deliberately exposes the normal runtime config
// flags because its symbol identity and storage cannot be inferred from the dump alone.
type LiveBarsOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.MarketFlag
}

func (o *LiveBarsOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.MarketFlag.Bind(fs)
}

func (o *LiveBarsOptions) Validate() error { return nil }

// NewLiveBars is `tool test-live-bars`: it compares a recorded live dump with the configured runtime's local series.
func NewLiveBars() *cobra.Command {
	command := cmdkit.CommandArgs("test-live-bars DUMP_FILE", "compare live-trade klines with local data", cobra.ExactArgs(1), &LiveBarsOptions{},
		func(_ context.Context, o *LiveBarsOptions, values []string) error {
			return entry.RunKlineConsistency(o.Process(), o.Label, values[0])
		})
	command.Aliases = []string{"test_live_bars"}
	return command
}

// MergeAssetsOptions are the flags of `tool merge-assets`.
type MergeAssetsOptions struct {
	Out     string
	DataDir string
	Lines   string
}

func (o *MergeAssetsOptions) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&o.Out, "out", "merged_assets.html", "output HTML file")
	fs.StringVar(&o.DataDir, "datadir", "", "path used to resolve @/$ file paths")
	fs.StringVar(&o.Lines, "lines", "Real,Available", "comma-separated line names to extract")
}

func (o *MergeAssetsOptions) Validate() error {
	if o.Out == "" {
		return errs.NewMsg(errs.CodeParamRequired, "--out is required")
	}
	return nil
}

// NewMergeAssets is `tool merge-assets`.
func NewMergeAssets() *cobra.Command {
	command := cmdkit.CommandArgs("merge-assets FILE FILE [FILE...]", "merge multiple assets.html files", cobra.MinimumNArgs(2), &MergeAssetsOptions{},
		func(_ context.Context, o *MergeAssetsOptions, files []string) error {
			filesMap := make(map[string]string, len(files))
			dataDir := o.DataDir
			if dataDir == "" {
				dataDir = os.Getenv("BanDataDir")
			}
			if dataDir == "" {
				dataDir = "."
			}
			snapshot := config.NewSpecWithDirs(nil, dataDir, "")
			for _, file := range files {
				filesMap[snapshot.ParsePath(file)] = ""
			}
			outPath := snapshot.ParsePath(o.Out)
			if err := optools.MergeAssetsHtml(outPath, filesMap, textx.SplitSolid(o.Lines, ",", true), false); err != nil {
				return err
			}
			log.Info("assets merged", zap.String("path", outPath))
			return nil
		})
	command.Aliases = []string{"merge_assets"}
	return command
}
