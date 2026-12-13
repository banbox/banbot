package entry

import (
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/calendar/ohlcv"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/rule/profile"
	"github.com/banbox/banbot/sysx"
)

// SetupProcess performs the explicit process-wide setup every banbot binary needs before it runs: the UTC local
// zone, the banbot timeframes, the system language and the rule catalog used by configuration validation.
// It is idempotent. The foundation packages have no init side effects, so each main calls it first.
func SetupProcess() {
	btime.Setup()
	ohlcv.RegisterTimeframes()
	config.RegisterRuleCatalog(profile.NewCatalog())
	_ = sysx.Setup()
}
