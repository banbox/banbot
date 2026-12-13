package account

import (
	"errors"
)

// ErrReconciliationOrderAbsent and ErrReconciliationPositionMismatch are the
// disagreements a venue-side fill or cancellation between the working-order
// refresh and the account snapshot produces. The private report worker retries
// them a bounded number of times before freezing.

var ErrReconciliationOrderAbsent = errors.New("execution: local open order absent from authoritative snapshot; recover first")
