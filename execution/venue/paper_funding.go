package venue

import (
	"context"

	"github.com/banbox/banbot/execution/dnum"
)

// ApplyFundingWith journals a simulated cash change under the venue lock: commit posts the ledger side, fills
// delta and reports whether it applied; the venue cash then moves by delta.
func (a *PaperAdapter) ApplyFundingWith(ctx context.Context, commit func(ctx context.Context, delta *dnum.Dec) (bool, error)) (bool, error) {
	delta := dnum.Zero
	applied := false
	a.mu.Lock()
	defer a.mu.Unlock()
	err := a.mutatePaperLocked(ctx, paperOperation{Kind: "cash", Cash: &delta}, func(ctx context.Context) error {
		var err error
		applied, err = commit(ctx, &delta)
		if err == nil && applied {
			a.cash = a.cash.Add(delta)
		}
		return err
	})
	return applied, err
}
