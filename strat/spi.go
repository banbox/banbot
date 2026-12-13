package strat

import (
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/rtenv"
)

// The functions of this file are the engine's way into the strategy definition (strat/engine builds strategies and
// binds them to a runtime); strategy code never calls them.

// BindRuntime binds the concrete dependencies of the runtime that built the strategy.
func (s *TradeStrat) BindRuntime(cfg *config.Config, accounts *rtenv.AccountBook, coreState *core.State, clock *btime.ClockState) {
	s.runtimeConfig, s.runtimeAccounts, s.runtimeCore, s.runtimeClock = cfg, accounts, coreState, clock
	s.runtimeExplicit = true
}

// RuntimeExplicit reports whether a runtime built the strategy (BindRuntime was called).
func (s *TradeStrat) RuntimeExplicit() bool { return s != nil && s.runtimeExplicit }

// CloneTradeStrat copies a strategy definition for one policy: the Spec is deep-copied and the output queue starts
// from a snapshot of the original's.
func CloneTradeStrat(stgy *TradeStrat, pol *config.RunPolicyConfig) *TradeStrat {
	copy := *stgy
	copy.Policy = pol
	copy.Spec = stgy.Spec.Clone()
	copy.Outputs = stgy.SnapshotOutputs(false)
	copy.outputState = &tradeStratOutputState{}
	return &copy
}
