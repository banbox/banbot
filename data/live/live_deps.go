package live

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

// checkLiveInstrument checks that a live feeder can be built for an instrument: its market's venue (or the
// runtime's only exchange) serves live data.
func checkLiveInstrument(deps *data.RuntimeDeps, exs *orm.Instrument) *errs.Error {
	if deps.Venue() != nil {
		return nil
	}
	if deps.MarketSet().Len() <= 1 {
		return errs.NewMsg(core.ErrBadConfig, "runtime exchange is required")
	}
	if deps.For(exs).Venue() == nil {
		return errs.NewMsg(core.ErrBadConfig, "%s belongs to no market of the runtime: live data needs a market for it in `markets`", exs.Symbol)
	}
	return nil
}
