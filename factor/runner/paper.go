package runner

import (
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/execution/dnum"
)

// Compatibility names; the simulated venue belongs to the execution domain.
type PaperAdapter = execution.PaperAdapter
type PaperMetrics = execution.PaperMetrics

func NewPaperAdapter(cash, fee, slip dnum.Dec) (*PaperAdapter, error) {
	return execution.NewPaperAdapter(cash, fee, slip)
}
