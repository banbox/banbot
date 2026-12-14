package engine

import (
	"github.com/banbox/banbot/internal/strathooks"
	"github.com/banbox/banbot/strat"
)

// UnregisterStrategy removes a process-wide strategy definition (tests and embedding applications). The strat
// function itself needs the engine capability token, so strategy code cannot call it.
func UnregisterStrategy(name string) { strat.UnregisterStrategy(strathooks.Mint(), name) }

// RegisterStrategyResolver registers (or replaces) the resolver of a name prefix such as "js:".
func RegisterStrategyResolver(prefix string, r strat.StrategyResolver) {
	strat.RegisterStrategyResolver(strathooks.Mint(), prefix, r)
}

// ReplaceStrategy registers name or replaces its definition; strat.RegisterStrategy refuses a taken name.
func ReplaceStrategy(name string, factory strat.FuncMakeStrat) {
	strat.ReplaceStrategy(strathooks.Mint(), name, factory)
}
