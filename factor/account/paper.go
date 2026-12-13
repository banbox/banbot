package faccount

import (
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/sim"
)

// Compatibility names; the simulated venue belongs to the execution domain.
type PaperAdapter = sim.PaperAdapter
type PaperMetrics = sim.PaperMetrics

func NewPaperAdapter(cash, fee, slip dnum.Dec) (*PaperAdapter, error) {
	return sim.NewPaperAdapter(cash, fee, slip)
}
