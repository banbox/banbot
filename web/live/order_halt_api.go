package live

import (
	"context"

	ledgerpkg "github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// The order-rate guard of an execution account halts sending when more than order_guard.max_orders orders leave
// within order_guard.window_secs. The halt is stored with the account, so it outlives a restart; this endpoint
// is the explicit reset (the Hub RPC `reset-order-halt` is the same operation for a Hub account).
//
//	GET  /api/bot/order_halt                    the halted state (status.order_halt carries the same)
//	POST /api/bot/order_halt {"action":"reset"} administrator role; clears the halt and records who did it

// orderHaltOf is the dashboard form of the guard state.
func orderHaltOf(halt store.OrderHalt) *orderHaltStatus {
	return &orderHaltStatus{Halted: halt.Halted, SinceMS: halt.SinceMS, Sent: halt.Sent, Limit: halt.Limit,
		WindowMS: halt.Window.Milliseconds(), Reason: halt.Reason, Restored: halt.Restored}
}

// readOrderHalt reads the order halt of the account the dashboard shows: the embedded account directly, a Hub
// account through the Hub RPC. nil = no execution account is bound or the Hub does not answer.
func (h *apiHandlers) readOrderHalt(ctx context.Context, ledger dashboardLedger) *orderHaltStatus {
	if h.deps.SharedExecution != nil {
		return orderHaltOf(h.deps.SharedExecution.Service().OrderHalt())
	}
	if hub, ok := ledger.Hub.(interface {
		OrderHaltStatus(context.Context, ledgerpkg.AccountKey) (store.OrderHalt, error)
	}); ok {
		if halt, err := hub.OrderHaltStatus(ctx, ledger.Account); err == nil {
			return orderHaltOf(halt)
		}
	}
	return nil
}

type orderHaltRequest struct {
	Action string `json:"action"`
}
