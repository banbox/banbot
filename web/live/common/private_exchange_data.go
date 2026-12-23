package common

import (
	"context"
	"time"

	"github.com/banbox/banbot/core"
)

func (h *Core) HubCredentialsRequired() bool {
	// Match the execution account precedence without fetching Hub metrics.
	return h.Deps.RemoteLedger()
}

// PrivateDataUnavailable reports that the exchange orders, positions, incomes and statements cannot be read: the
// account is a Hub's and the Hub cannot read the exchange for it (a simulated account, or a Hub that does not
// answer). Writes that need the credentials here still ask HubCredentialsRequired.
func (h *Core) PrivateDataUnavailable(ctx context.Context) bool {
	if !h.HubCredentialsRequired() {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, bound, err := h.Deps.DashboardLedger(false).ExchangeData(ctx, core.ExchangeDataRequest{Kind: core.ExchangeDataProbe})
	return !bound || err != nil
}
