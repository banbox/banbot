// Package opt defines the optimization and report commands: `optimize`, `bt-opt`, `tool collect-opt`,
// `tool test-pickers`, `tool sim-bt`, `tool bt-result` and `tool bt-factor`.
package opt

import (
	"context"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/entry"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banexg/errs"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// Run is the flag group a command contributes to opt.Options. Every group binds its own flags and fills its
// own fields.
type group interface {
	Bind(*pflag.FlagSet)
	fill(*opt.Options)
}

type outFlags struct{ cmdkit.OutputFlag }

func (g *outFlags) fill(o *opt.Options) { o.Out = g.Out }

type inFlags struct{ cmdkit.InputFlag }

func (g *inFlags) fill(o *opt.Options) { o.In = g.In }

type roundsFlag struct{ Rounds int }

func (g *roundsFlag) Bind(fs *pflag.FlagSet) {
	fs.IntVar(&g.Rounds, "opt-rounds", 30, "rounds per optimization job")
}
func (g *roundsFlag) fill(o *opt.Options) { o.Rounds = g.Rounds }

type samplerFlags struct {
	Sampler string
	Seed    int64
}

func (g *samplerFlags) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&g.Sampler, "sampler", "bayes", "optimization method: tpe, bayes, random, cmaes, ipop-cmaes, or bipop-cmaes")
	fs.Int64Var(&g.Seed, "sampler-seed", 0, "random seed of the samplers (bayes, random, cmaes, tpe); a run is reproducible for a given seed and --parallel")
}
func (g *samplerFlags) fill(o *opt.Options) { o.Sampler, o.SamplerSeed = g.Sampler, g.Seed }

type pickerFlag struct{ Picker string }

func (g *pickerFlag) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&g.Picker, "picker", "good3", "method for selecting targets from optimization results")
}
func (g *pickerFlag) fill(o *opt.Options) { o.Picker = g.Picker }

type eachPairsFlag struct{ On bool }

func (g *eachPairsFlag) Bind(fs *pflag.FlagSet) {
	fs.BoolVar(&g.On, "each-pairs", false, "run once for each pair")
}
func (g *eachPairsFlag) fill(o *opt.Options) { o.EachPairs = g.On }

type concurFlag struct{ cmdkit.ConcurFlag }

func (g *concurFlag) fill(o *opt.Options) { o.Concur = g.Concur }

type parallelFlag struct{ cmdkit.ParallelFlag }

func (g *parallelFlag) fill(o *opt.Options) { o.Parallel = g.Parallel }

type periodFlags struct{ Review, Run string }

func (g *periodFlags) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&g.Review, "review-period", "3y", "optimization review period")
	fs.StringVar(&g.Run, "run-period", "6M", "effective run period after optimization")
}
func (g *periodFlags) fill(o *opt.Options) { o.ReviewPeriod, o.RunPeriod = g.Review, g.Run }

type alphaFlag struct{ Alpha float64 }

func (g *alphaFlag) Bind(fs *pflag.FlagSet) {
	fs.Float64Var(&g.Alpha, "alpha", 1, "EMA smoothing factor for hyperparameter optimization")
}
func (g *alphaFlag) fill(o *opt.Options) { o.Alpha = g.Alpha }

type pairPickerFlag struct{ PairPicker string }

func (g *pairPickerFlag) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&g.PairPicker, "pair-picker", "", "pair picker for hyperparameter optimization")
}
func (g *pairPickerFlag) fill(o *opt.Options) { o.PairPicker = g.PairPicker }

// workbenchFlag is the flag the Web workbench passes to its worker; it is not part of the user-facing surface.
type workbenchFlag struct{ Spec string }

func (g *workbenchFlag) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&g.Spec, "workbench-spec", "", "Web optimization workbench settings: JSON, or @file")
	_ = fs.MarkHidden("workbench-spec")
}
func (g *workbenchFlag) fill(o *opt.Options) { o.WorkbenchSpec = g.Spec }

// options is the flag struct of an optimization tool: the process-level flags, an optional strict-mode flag
// and the groups the command picks.
type options struct {
	cmdkit.Common
	cmdkit.Deadlock
	strict *cmdkit.BTStrictFlag
	groups []group
}

func (o *options) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	if o.strict != nil {
		o.strict.Bind(fs)
	}
	for _, g := range o.groups {
		g.Bind(fs)
	}
}

func (o *options) Validate() error { return nil }

func (o *options) process() entry.Process {
	if o.strict != nil {
		return cmdkit.Build(&o.Common, o.strict)
	}
	return o.Process()
}

func (o *options) toolOptions() opt.Options {
	var tool opt.Options
	for _, g := range o.groups {
		g.fill(&tool)
	}
	return tool
}

// tool builds a command from a flag selection. strict adds `--bt-strict`; groups are bound in order.
func tool(use, short string, strict bool, run func(entry.Process, opt.Options) *errs.Error, groups ...group) *cobra.Command {
	o := &options{groups: groups}
	if strict {
		o.strict = &cmdkit.BTStrictFlag{}
	}
	return cmdkit.Command(use, short, o, func(_ context.Context, o *options) error {
		return cmdkit.Err(run(o.process(), o.toolOptions()))
	})
}

// optimizationTool is one of the tools that run on a trial runner next to the config snapshot.
type optimizationTool = func(*opt.Options, *config.Spec, *opt.TrialRunner) *errs.Error

func optimization(tool optimizationTool) func(entry.Process, opt.Options) *errs.Error {
	return func(p entry.Process, o opt.Options) *errs.Error { return entry.RunOptimization(p, o, tool) }
}

// NewOptimize is `optimize`.
func NewOptimize() *cobra.Command {
	return tool("optimize", "run hyperparameter optimization", true, optimization(opt.RunOptimize),
		&outFlags{}, &roundsFlag{}, &samplerFlags{}, &pickerFlag{}, &eachPairsFlag{}, &concurFlag{}, &parallelFlag{}, &workbenchFlag{})
}

// NewBtOpt is `bt-opt`.
func NewBtOpt() *cobra.Command {
	command := tool("bt-opt", "run rolling backtests with hyperparameter optimization", true, optimization(opt.RunBTOverOpt),
		&periodFlags{}, &roundsFlag{}, &samplerFlags{}, &pickerFlag{}, &eachPairsFlag{}, &concurFlag{}, &parallelFlag{},
		&alphaFlag{}, &pairPickerFlag{}, &workbenchFlag{})
	command.Aliases = []string{"bt_opt"}
	return command
}

// NewCollectOpt is `tool collect-opt`.
func NewCollectOpt() *cobra.Command {
	command := tool("collect-opt", "collect and rank optimization results", false, optimization(opt.CollectOptLog), &inFlags{}, &pickerFlag{})
	command.Aliases = []string{"collect_opt"}
	return command
}

// NewSimBt is `tool sim-bt`.
func NewSimBt() *cobra.Command {
	command := tool("sim-bt", "run a backtest simulation from a report", true, entry.RunSimulation, &inFlags{})
	command.Aliases = []string{"sim_bt"}
	return command
}

// NewTestPickers is `tool test-pickers`.
func NewTestPickers() *cobra.Command {
	command := tool("test-pickers", "test pickers in rolling backtests", true, optimization(opt.RunRollBTPicker),
		&periodFlags{}, &roundsFlag{}, &samplerFlags{}, &eachPairsFlag{}, &concurFlag{}, &parallelFlag{}, &pickerFlag{}, &pairPickerFlag{}, &workbenchFlag{})
	command.Aliases = []string{"test_pickers"}
	return command
}

// NewBtResult is `tool bt-result`.
func NewBtResult() *cobra.Command {
	command := tool("bt-result", "build a backtest result from orders.gob and config", true, entry.RunReport, &inFlags{}, &outFlags{})
	command.Aliases = []string{"bt_result"}
	return command
}

// BtFactorsOptions are the flags of `tool bt-factor`.
type BtFactorsOptions struct {
	cmdkit.EnvFlag
	Configs  []string
	Factor   string
	In       string
	Out      string
	MinBack  string
	MaxBack  string
	Interval string
	Download bool
}

func (o *BtFactorsOptions) Bind(fs *pflag.FlagSet) {
	o.EnvFlag.Bind(fs)
	fs.StringArrayVar(&o.Configs, "config", nil, "config path; may be repeated")
	fs.StringVar(&o.Factor, "factor", "", "factor to test")
	fs.StringVar(&o.In, "in", "", "orders file containing all pairs")
	fs.StringVar(&o.Out, "out", "", "output directory")
	fs.StringVar(&o.MinBack, "min-back", "1y", "minimum lookback period")
	fs.StringVar(&o.MaxBack, "max-back", "2y", "maximum lookback period")
	fs.StringVar(&o.Interval, "interval", "4M", "interval between refreshes")
	fs.BoolVar(&o.Download, "down", false, "download missing klines")
}

func (o *BtFactorsOptions) Validate() error { return nil }

// NewBtFactors is `tool bt-factor`: it backtests factors with orders.
func NewBtFactors() *cobra.Command {
	command := cmdkit.Command("bt-factor", "backtest factors with orders", &BtFactorsOptions{},
		func(_ context.Context, o *BtFactorsOptions) error {
			return entry.RunBtFactors(o.Configs, o.Env(), opt.BtFactorsOptions{
				Factor: o.Factor, In: o.In, Out: o.Out, MinBack: o.MinBack, MaxBack: o.MaxBack, Interval: o.Interval, Download: o.Download,
			})
		})
	command.Aliases = []string{"bt_factor"}
	command.Annotations = map[string]string{}
	return command
}
