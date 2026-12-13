package store

import (
	"context"
	"strings"

	"github.com/banbox/banbot/execution/ledger"
)

// orderRefusalCode is the venue refusal code the order was rejected with (the result of its last attempt).
func (s *Store) OrderRefusalCode(ctx context.Context, order ledger.StoredOrder) string {
	attempts, err := s.OrderAttempts(ctx, order.Intent.ID)
	if err == nil {
		for i := len(attempts) - 1; i >= 0; i-- {
			if attempts[i].Phase == ledger.AttemptResult {
				if code, found := strings.CutPrefix(attempts[i].Result, string(ledger.OrderRejected)+":"); found && code != "" {
					return code
				}
			}
		}
	}
	return RejectVenueRefused
}
