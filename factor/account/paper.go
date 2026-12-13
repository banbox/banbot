package faccount

import (
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/venue"
)

// Compatibility names; the simulated venue belongs to the execution domain.
type PaperAdapter = venue.PaperAdapter
type PaperMetrics = venue.PaperMetrics

func NewPaperAdapter(cash, fee, slip dnum.Dec) (*PaperAdapter, error) {
	return venue.NewPaperAdapter(cash, fee, slip)
}
