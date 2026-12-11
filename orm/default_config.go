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
