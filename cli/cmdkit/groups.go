package cmdkit

import (
	"github.com/banbox/banbot/config"
	"github.com/spf13/pflag"
)

// TimeRangeFlags are `--timerange`, `--timestart` and `--timeend`.
type TimeRangeFlags struct {
	Range string
	Start string
	End   string
}

func (f *TimeRangeFlags) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&f.Range, "timerange", "", "time range")
	fs.StringVar(&f.Start, "timestart", "", "start time in a supported time format")
	fs.StringVar(&f.End, "timeend", "", "end time; requires --timestart")
}

// Apply adds the time-range overrides to the configuration load.
func (f *TimeRangeFlags) Apply(load *config.LoadOptions) {
	load.TimeRange, load.TimeStart, load.TimeEnd = f.Range, f.Start, f.End
}

// PairFlags is `--pairs`.
type PairFlags struct{ Raw string }

func (f *PairFlags) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&f.Raw, "pairs", "", "comma-separated pairs")
}

// List is the parsed pair list.
func (f *PairFlags) List() []string { return Split(f.Raw) }

// Apply adds the pair override to the configuration load.
func (f *PairFlags) Apply(load *config.LoadOptions) { load.Pairs = f.List() }

// TimeFrameFlags is `--timeframes`.
type TimeFrameFlags struct{ Raw string }

func (f *TimeFrameFlags) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&f.Raw, "timeframes", "", "comma-separated timeframes")
}

// List is the parsed timeframe list.
func (f *TimeFrameFlags) List() []string { return Split(f.Raw) }

// Apply adds the timeframe override to the configuration load.
func (f *TimeFrameFlags) Apply(load *config.LoadOptions) { load.TimeFrames = f.List() }

// StakeFlags is `--stake-amount`.
type StakeFlags struct{ Amount float64 }

func (f *StakeFlags) Bind(fs *pflag.FlagSet) {
	fs.Float64Var(&f.Amount, "stake-amount", 0, "override stake_amount in config")
}

// Apply adds the stake override to the configuration load.
func (f *StakeFlags) Apply(load *config.LoadOptions) { load.StakeAmount = f.Amount }

// BTStrictFlag is `--bt-strict`.
type BTStrictFlag struct{ On bool }

func (f *BTStrictFlag) Bind(fs *pflag.FlagSet) {
	fs.BoolVar(&f.On, "bt-strict", false, "enable strict backtest mode")
}

// Apply adds the strict-mode override to the configuration load.
func (f *BTStrictFlag) Apply(load *config.LoadOptions) { load.BTStrict = f.On }

// MarketFlag is `--market`.
type MarketFlag struct{ Label string }

func (f *MarketFlag) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&f.Label, "market", "", "market label to act on; required when the configuration has several markets")
}

// InputFlag is `--in`.
type InputFlag struct{ In string }

func (f *InputFlag) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&f.In, "in", "", "input file or directory")
}

// OutputFlag is `--out`.
type OutputFlag struct{ Out string }

func (f *OutputFlag) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&f.Out, "out", "", "output file or directory")
}

// ProgressFlag is `--prg`.
type ProgressFlag struct{ Prefix string }

func (f *ProgressFlag) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&f.Prefix, "prg", "", "prefix for progress output")
}

// ConcurFlag is `--concur`: the policy groups optimized (or archive files processed) at the same time.
type ConcurFlag struct{ Concur int }

func (f *ConcurFlag) Bind(fs *pflag.FlagSet) {
	fs.IntVar(&f.Concur, "concur", 1, "number of policy groups optimized at the same time")
}

// ParallelFlag is `--parallel`: the trials one process evaluates at the same time.
type ParallelFlag struct{ Parallel int }

func (f *ParallelFlag) Bind(fs *pflag.FlagSet) {
	fs.IntVar(&f.Parallel, "parallel", 0, "number of trials evaluated at the same time in this process (0 = min(cpu cores, 8)); trials of all groups share these slots")
}
