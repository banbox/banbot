package account

import (
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/store"
)

// SettleSource reads the persisted SettleState of the account's ledger (Store.SettleState,
// PaperAdapter.SettleState).
type SettleSource func() (store.SettleState, error)

// SettleWarning is a typed condition of the settlement schedule that needs an operator but does not stop the
// events (SettleHealth.Warnings): a receivable declared before pay times were kept, whose pay date neither the
// corporate-action store nor the instrument's schedule knows, is never paid by the host.
type SettleWarning struct {
	Code       string
	Event      string // the declaring event (the receivable)
	Instrument string
	Currency   string
	Amount     dnum.Dec
	Reason     string
}

func (w SettleWarning) Error() string {
	return "execution: " + w.Code + ": receivable " + w.Event + " of " + w.Instrument + " is not scheduled for payment: " + w.Reason
}
