package ormtest

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

// legacyRow is an instrument as the carry-over from the former exsymbol catalog stores it: identity, contract
// form and listing state, no currencies and no rule facts.
func LegacyRow(id int32, symbol, kind string, listMS, delistMS int64) *orm.Instrument {
	return &orm.Instrument{ID: id, Scope: "binance", Symbol: symbol, Asset: banexg.AssetCrypto, Kind: kind,
		ListMs: listMS, DelistMs: delistMS}
}

func BacktestCore() *core.State {
	return core.NewStateWith(core.WithMode(core.ModeBacktest), core.WithMode(core.ModeBacktest))
}

func OfflineCore() *core.State {
	return core.NewStateWith(core.WithMode(core.ModeBacktest), core.WithMode(core.ModeBacktest), core.WithNetDisable(true))
}
