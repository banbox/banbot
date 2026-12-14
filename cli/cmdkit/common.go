// Package cmdkit holds the pieces every command package of the CLI shares: the process-level flags, the
// embeddable flag groups (time range, pairs, timeframes, input/output, concurrency, ...) and the generic
// command constructor. A command defines its own Options struct that embeds the groups it needs, implements
// Bind (flag registration) and Validate (cross-flag checks), and hands the typed result to the composition
// root (package entry).
package cmdkit

import (
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/entry"
	"github.com/banbox/banbot/pkg/textx"
	"github.com/spf13/pflag"
)

// Options is the contract of a command's flag struct.
type Options interface {
	// Bind registers the command's flags on fs.
	Bind(fs *pflag.FlagSet)
	// Validate checks the parsed flags; its error is the command's result.
	Validate() error
}

// Runtime is an Options whose command runs inside a process of its own configuration: it embeds Common.
type Runtime interface {
	Options
	Base() *Common
}

// Common are the process-level flags of a runtime command: configuration sources, logging, the display
// timezone, the database pool and the diagnostics switches. Embed it and call Common.Bind from Bind.
type Common struct {
	DataDir     string
	Configs     []string
	NoDefault   bool
	ConfigData  string
	Logfile     string
	LogLevel    string
	TimeZone    string
	MaxPoolSize int
	CPUProfile  bool
	MemProfile  bool
	NetOff      bool
	NoEnvExpand bool

	explicit map[string]bool
	btStrict bool
	// root is the process owner the running command belongs to (runWith binds it from the command context).
	root *entry.Root
}

// Base lets a command embedding Common satisfy Runtime.
func (c *Common) Base() *Common { return c }

// Bind registers the process-level flags.
func (c *Common) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&c.DataDir, "datadir", "", "path to the data directory")
	fs.StringArrayVar(&c.Configs, "config", nil, "config path; may be repeated")
	fs.BoolVar(&c.NoDefault, "no-default", false, "ignore config.yml and config.local.yml")
	fs.StringVar(&c.ConfigData, "config-data", "", "inline YAML config")
	fs.StringVar(&c.Logfile, "logfile", "", "log file path")
	fs.StringVar(&c.LogLevel, "level", "info", "logging level")
	fs.StringVar(&c.TimeZone, "tz", "", "IANA display and CLI input timezone; defaults to the host timezone")
	fs.IntVar(&c.MaxPoolSize, "max-pool-size", 0, "maximum database pool size")
	fs.BoolVar(&c.CPUProfile, "cpu-profile", false, "enable CPU profiling")
	fs.BoolVar(&c.MemProfile, "mem-profile", false, "enable memory profiling")
	fs.BoolVar(&c.NetOff, "net-off", false, "disable network requests")
	fs.BoolVar(&c.NoEnvExpand, "no-env-expand", false, "reject ${VAR} references in the configuration (env_expand_disabled) instead of reading the process environment")
}

// Capture records which flags the caller supplied; only those override explicit zero values of the YAML.
func (c *Common) Capture(fs *pflag.FlagSet) {
	c.explicit = make(map[string]bool)
	fs.Visit(func(flag *pflag.Flag) { c.explicit[flag.Name] = true })
	c.btStrict = fs.Changed("bt-strict")
}

// env is the ${VAR} policy of the command: every reference reads the process environment unless
// --no-env-expand is given.
func (c *Common) env() config.EnvPolicy {
	if c.NoEnvExpand {
		return config.EnvDisabled()
	}
	return config.EnvExpandAll()
}

// Process is the typed process input the flags describe. Flag groups add their overrides to Process.Load.
func (c *Common) Process() entry.Process {
	return entry.Process{
		Load: config.LoadOptions{
			ExplicitFlags: c.explicit,
			Configs:       config.ArrString(slices.Clone(c.Configs)),
			ConfigData:    c.ConfigData,
			DataDir:       c.DataDir,
			NoDefault:     c.NoDefault,
			Env:           c.env(), // by default the operator owns the command line, files and environment
			TimeZone:      c.TimeZone,
			MaxPoolSize:   c.MaxPoolSize,
			BTStrictSet:   c.btStrict,
		},
		Log:        config.LogOptions{File: c.Logfile, Level: c.LogLevel, TimeZone: c.TimeZone},
		NetOff:     c.NetOff,
		CPUProfile: c.CPUProfile,
		MemProfile: c.MemProfile,
		Root:       c.root,
	}
}

// Deadlock is the `--dlock` flag of the commands that accept it. The detector is process-wide and RunCmd
// leaves it disabled; the flag is kept for command-line compatibility.
type Deadlock struct{ On bool }

func (d *Deadlock) Bind(fs *pflag.FlagSet) {
	fs.BoolVar(&d.On, "dlock", false, "enable deadlock detection")
}

// Split splits a comma-separated flag value, dropping blanks.
func Split(raw string) []string { return textx.SplitSolid(raw, ",", true) }

// Applier is a flag group that adds overrides to the configuration load.
type Applier interface {
	Apply(load *config.LoadOptions)
}

// Build is the process input of a command: the process-level flags plus the overrides of its flag groups.
func Build(c *Common, groups ...Applier) entry.Process {
	p := c.Process()
	for _, group := range groups {
		group.Apply(&p.Load)
	}
	return p
}
