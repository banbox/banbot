package orm

import (
	"sync/atomic"

	"github.com/banbox/banbot/config"
)

// defaultCfg is the configuration of the process-default storage path: Setup, Conn and the option-less helpers
// that run without a Runtime (command-line maintenance tools and tests). Runtime-owned code never reads it: it
// passes its own config.Snapshot.
var defaultCfg atomic.Pointer[config.Config]

// SetDefaultConfig installs the configuration used by the process-default storage path. nil clears it.
func SetDefaultConfig(cfg *config.Config) {
	defaultCfg.Store(cfg)
}

// DefaultConfig returns the configuration of the process-default storage path; it is never nil.
func DefaultConfig() *config.Config {
	if cfg := defaultCfg.Load(); cfg != nil {
		return cfg
	}
	return &config.Config{}
}

// DefaultRun is the run mode of the process-default storage path. Runtime-owned code carries its run mode in
// core.State and never reads it; only the option-less helpers that run without a Runtime do.
type DefaultRun struct {
	Mode       string // core.RunMode*: backtest/live/data/other
	NetDisable bool   // forbid network access (no K-line download)
	ConcurNum  int    // concurrent download tasks, 0 = 2
}

var defaultRun atomic.Pointer[DefaultRun]

// SetDefaultRun installs the run mode used by the process-default storage path. nil clears it.
func SetDefaultRun(run *DefaultRun) {
	defaultRun.Store(run)
}

// currentDefaultRun returns a copy of the installed default run mode (zero value when unset).
func currentDefaultRun() DefaultRun {
	if run := defaultRun.Load(); run != nil {
		return *run
	}
	return DefaultRun{}
}

func defaultDatabase() *config.DatabaseConfig {
	return DefaultConfig().Database
}

// venueOptions returns the `venues.<id>` options of the venue behind an adapter.
func venueOptions(cfg *config.Config, venue string) map[string]interface{} {
	if cfg == nil || venue == "" {
		return nil
	}
	return cfg.Venues[venue]
}
