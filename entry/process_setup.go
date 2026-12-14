package entry

import (
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/market/calendar/ohlcv"
	"github.com/banbox/banbot/pkg/sysx"
)

// SetupProcess performs the explicit process-wide setup every banbot binary needs before it runs: the UTC local
// zone, the banbot timeframes, and the system language.
// It is idempotent. The foundation packages have no init side effects, so each main calls it first.
func SetupProcess() {
	btime.Setup()
	ohlcv.RegisterTimeframes()
	_ = sysx.Setup()
}
