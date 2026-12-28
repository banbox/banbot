package account

import (
	"time"

	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// uncountedEntryWarnEvery bounds the warning about a connected sender that does not count freeze lifts.
const uncountedEntryWarnEvery = time.Hour

// warnUncountedEntry logs, at most once per uncountedEntryWarnEvery and account, that a create arrived without
// PendingCommand.RiskLifts.
func (s *SharedAccount) warnUncountedEntry(nowMS int64) {
	last := s.uncountedWarnedMS.Load()
	if last != 0 && nowMS-last < uncountedEntryWarnEvery.Milliseconds() || !s.uncountedWarnedMS.CompareAndSwap(last, nowMS) {
		return
	}
	key := s.Owner.Token().Key
	log.Warn("execution: a client without the freeze counter is connected; its entries submitted during a freeze can be sent after the unfreeze, upgrade it",
		zap.String("account", key.Account), zap.String("venue", key.VenueSessionIdentity))
}
