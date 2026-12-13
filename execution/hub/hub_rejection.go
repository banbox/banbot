package hub

import (
	"errors"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
)

// hubRejection rebuilds, on the robot side, the typed error of a code a Hub reported. An order-entry code
// unwraps to an *OrderRejection (the instrument is the command's own; it does not cross the RPC).
func hubRejection(code string) error {
	if account.OrderRejectCodes[code] && !account.HubRejectCodes[code] {
		return &ledger.RejectedError{Code: code, Err: &ledger.OrderRejection{Code: code}}
	}
	return &ledger.RejectedError{Code: code, Err: errors.New("execution: hub rejected the command: " + code)}
}

// hubRejectionCode chooses the fixed code reported for a failed hub operation.
// Venue minimum and stale writer failures apply across operations. Plan
// rejection codes are reported only for a new entry (entry): a failed exit, edit
// or protection change can come from another lot in the combined plan.
func HubRejectionCode(err error, entry bool) string {
	if errors.Is(err, ledger.ErrVenueMinimum) {
		return HubRejectedVenueMinimum
	}
	if errors.Is(err, account.ErrStaleStrategyWriter) {
		return hubRejectedStaleWriter
	}
	if entry {
		if code, ok := account.RejectionCode(err); ok {
			return code
		}
	}
	return ""
}
