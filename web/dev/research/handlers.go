// Package research serves the developer Web research domain: optimization runs and trials, drafts, the
// research workflow, the factor research service and the matching MCP tools.
package research

import (
	"github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"
)

// Handlers serves the research domain over the shared core and the backtest domain.
type Handlers struct {
	*common.Core
	bt             *backtest.Handlers
	factorResearch factorResearchService
	researchRoot   string
}

// New binds the research domain.
func New(c *common.Core, bt *backtest.Handlers) *Handlers {
	return &Handlers{Core: c, bt: bt}
}

// EnableFactorResearch switches the factor research jobs of the Web UI on.
func (s *Handlers) EnableFactorResearch() { s.factorResearch.enabled = true }
