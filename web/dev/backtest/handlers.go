// Package backtest serves the developer Web backtest domain: task submission and scheduling, reports and
// artifacts, comparisons, determinism checks and the MCP backtest tools.
package backtest

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/dev/common"
)

// Handlers serves the backtest domain over the shared core.
type Handlers struct {
	*common.Core
	backtestPreflight func(*config.RunSpec) error
	inspectBacktest   func(*config.RunSpec) (*common.BacktestInspection, error)
}

// New binds the backtest domain and attaches its task scheduler and task-view hook to the core.
func New(c *common.Core, preflight func(*config.RunSpec) error, inspect func(*config.RunSpec) (*common.BacktestInspection, error)) *Handlers {
	h := &Handlers{Core: c, backtestPreflight: preflight, inspectBacktest: inspect}
	c.Sched = h.NewScheduler()
	c.Notify = c.Sched.Queue()
	c.LoadTaskView = h.mcpLoadTaskView
	return h
}
