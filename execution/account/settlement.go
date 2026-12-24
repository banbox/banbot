package account

import (
	"github.com/banbox/banbot/internal/startfail"
)

// ErrReconciliationOrderAbsent and ErrReconciliationPositionMismatch are the
// disagreements a venue-side fill or cancellation between the working-order
// refresh and the account snapshot produces. The private report worker retries
// them a bounded number of times before freezing.

var ErrReconciliationOrderAbsent = startfail.Sentinel("ledger_order_absent", "execution: local open order absent from authoritative snapshot; recover first")
