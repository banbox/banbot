package rolls

import (
	"github.com/banbox/banbot/biz"
)

// RollFailure is a contract roll whose old leg could not be closed (state "failed"): the position stays on the
// old contract and is not rolled automatically. It is the dashboard's view of the roll_close_failed alert.
type RollFailure struct {
	OrderID  int64   `json:"order_id"`
	From     string  `json:"from"`
	To       string  `json:"to,omitempty"`
	Strategy string  `json:"strategy"`
	Reason   string  `json:"reason,omitempty"`
	Tries    int     `json:"tries"`
	Qty      float64 `json:"qty"` // quantity still held on the old contract
	AtMS     int64   `json:"at_ms"`
}

// RollFailures lists the failed roll legs of an account's order manager, oldest order first. A manager without a
// roll state machine (or without records) gives nil.
func RollFailures(deps *biz.RuntimeDeps, account string) []RollFailure {
	if deps.Trading == nil {
		return nil
	}
	return FailuresOf(RollBookOf(deps.Trading.OrderManager(account)))
}

func FailuresOf(book *RollBook) []RollFailure {
	if book == nil || book.store == nil {
		return nil
	}
	var out []RollFailure
	for _, l := range book.Legs() {
		if l.Phase() != RollStateFailed {
			continue
		}
		out = append(out, RollFailure{OrderID: l.From, From: l.FromSymbol, To: l.ToSymbol, Strategy: l.Strategy,
			Reason: l.Reason, Tries: l.Tries, Qty: max(l.Qty-l.ClosedQty, 0), AtMS: l.AtMS})
	}
	return out
}
