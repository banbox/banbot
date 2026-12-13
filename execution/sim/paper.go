package sim

import (
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/venue"
)

// The simulated (paper) venue is the execution domain's, not the strategy hosts': factor and research code
// reach it through this facade and the account.PaperFillModel vocabulary instead of importing execution/venue.
type (
	PaperAdapter = venue.PaperAdapter
	PaperMetrics = venue.PaperMetrics
)

// NewPaperAdapter is an in-memory simulated venue with the midpoint fill model.
func NewPaperAdapter(cash, fee, slip dnum.Dec) (*PaperAdapter, error) {
	return venue.NewPaperAdapter(cash, fee, slip)
}

// NewPaperAdapterWithFillModel selects the fill model ("" is midpoint).
func NewPaperAdapterWithFillModel(cash, fee, slip dnum.Dec, model account.PaperFillModel) (*PaperAdapter, error) {
	return venue.NewPaperAdapterWithFillModel(cash, fee, slip, model)
}
