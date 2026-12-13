package cmdkit

import (
	"fmt"
	"os"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/entry"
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

// NoLifecycleFlag is the hidden `--no-lifecycle` of the live commands: robot lifecycle journals are recorded
// unless it is set.
type NoLifecycleFlag struct{ NoLifecycle bool }

func (f *NoLifecycleFlag) Bind(fs *pflag.FlagSet) {
	fs.BoolVar(&f.NoLifecycle, "no-lifecycle", false, "do not record robot lifecycle journals")
	_ = fs.MarkHidden("no-lifecycle")
}

// Apply copies the flag into the process input.
func (f *NoLifecycleFlag) Apply(p *entry.Process) { p.NoLifecycle = f.NoLifecycle }

// ProgressFlag is `--prg`, `--progress-format` and `--progress-fd`.
type ProgressFlag struct {
	Prefix string
	Format string
	FD     int
}

// Progress output formats.
const (
	ProgressText = "text"
	ProgressJSON = "json"
)

func (f *ProgressFlag) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&f.Prefix, "prg", "", "prefix for text progress lines (`<prefix>: <fraction>`)")
	fs.StringVar(&f.Format, "progress-format", ProgressText, "progress output format: text (needs --prg) or json (JSON lines {schema_version, ts, phase, done, total, pct, message})")
	fs.IntVar(&f.FD, "progress-fd", 1, "file descriptor the progress lines are written to (1 = stdout, 2 = stderr, or an inherited pipe)")
}

// JSON reports whether JSON-lines progress was requested.
func (f *ProgressFlag) JSON() bool { return f.Format == ProgressJSON }

// Validate checks the progress flags.
func (f *ProgressFlag) Validate() error {
	switch f.Format {
	case ProgressText, ProgressJSON:
	default:
		return fmt.Errorf("--progress-format must be %s or %s, got %q", ProgressText, ProgressJSON, f.Format)
	}
	if f.FD < 1 {
		return fmt.Errorf("--progress-fd must be a descriptor number >= 1, got %d", f.FD)
	}
	if f.FD > 2 && (f.Prefix != "" || f.JSON()) {
		file := os.NewFile(uintptr(f.FD), "progress")
		if file == nil {
			return fmt.Errorf("--progress-fd %d is not an open descriptor", f.FD)
		}
		if _, err := file.Stat(); err != nil {
			return fmt.Errorf("--progress-fd %d is not an open descriptor", f.FD)
		}
	}
	return nil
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
