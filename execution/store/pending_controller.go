package store

import (
	"github.com/banbox/banbot/execution/ledger"
)

func PendingLess(a, b *ledger.PendingOrder) bool {
	if a.Strategy != b.Strategy {
		return a.Strategy < b.Strategy
	}
	return a.Lot < b.Lot
}
