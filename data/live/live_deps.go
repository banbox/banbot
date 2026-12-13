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

// pairIdentity returns the spider identity (data venue, venue market type) of a pair of this provider: the
// identity of the market that serves its instrument.
func (p *LiveProvider) pairIdentity(pair int32) (string, string) {
	if exchangeName, market := p.Deps.Identity(); exchangeName != "" || p.Symbols == nil {
		// one data identity for the whole runtime
		return exchangeName, market
	}
	if p.SeriesWatcher != nil {
		if exchangeName, market, ok := p.SeriesWatcher.watchedIdentity(pair); ok {
			return exchangeName, market
		}
	}
	ins := p.Symbols.BySID(pair)
	if ins == nil {
		return "", ""
	}
	return p.Deps.For(ins).Identity()
}
