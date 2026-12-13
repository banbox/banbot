package store

import (
	"github.com/banbox/banbot/execution/ledger"
)

// SettleState is what a ledger persists of the settlement schedule: the last trading day rolled per calendar and
// the declared, unpaid receivables with their pay times.
type SettleState struct {
	Days        map[string]int32
	Receivables []ledger.Receivable
}
