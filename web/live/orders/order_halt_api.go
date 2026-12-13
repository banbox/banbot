package orders

import (
	"context"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/web/live/common"
)

// orderHaltOf is the dashboard form of the guard state.
func orderHaltOf(halt exacct.OrderHalt) *OrderHaltStatus {
	return &OrderHaltStatus{Halted: halt.Halted, SinceMS: halt.SinceMS, Sent: halt.Sent, Limit: halt.Limit,
		WindowMS: halt.Window.Milliseconds(), Reason: halt.Reason, Restored: halt.Restored}
}

// readOrderHalt reads the order halt of the account the dashboard shows: the embedded account directly, a Hub
// account through the Hub RPC. nil = no execution account is bound or the Hub does not answer.
func (h *Orders) ReadOrderHalt(ctx context.Context, ledger common.DashboardLedger) *OrderHaltStatus {
	if halt, ok := ledger.OrderHalt(ctx); ok {
		return orderHaltOf(halt)
	}
	return nil
}

type orderHaltRequest struct {
	Action string `json:"action"`
}
