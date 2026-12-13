package data

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func GapRecoverySymbol(symbols *catalog.Catalog, exs *orm.Instrument) (*orm.Instrument, *errs.Error) {
	if exs == nil {
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "symbol is required for gap recovery")
	}
	if symbols == nil {
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "runtime symbol state is required for gap recovery")
	}
	resolved := symbols.Get(exs.Scope, exs.Symbol)
	if resolved == nil {
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "%s not found in runtime symbol state", exs.Symbol)
	}
	return resolved, nil
}

func AutoFetchOhlcv(deps *RuntimeDeps, exs *orm.Instrument, tf string, startMS, endMS int64) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
	if deps == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "runtime data dependencies are required")
	}
	if exs == nil {
		return nil, nil, errs.NewMsg(core.ErrInvalidSymbol, "symbol is required for OHLCV recovery")
	}
	deps = deps.For(exs)
	exchange := deps.Venue()
	if exchange == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "runtime exchange is required")
	}
	// the venue market type bars are downloaded with is that of the instrument's market, not a guess from its kind
	venueMarket := ""
	if info, _ := runtimeExchangeInfo(exchange); info != nil {
		venueMarket = info.MarketType
	}
	if !exchange.HasApi(banexg.ApiFetchOHLCV, venueMarket) {
		return nil, nil, nil
	}
	sess, conn, err := deps.Conn()
	if err != nil {
		return nil, nil, err
	}
	defer conn.Release()
	return download.On(sess).AutoFetchSeriesWithOptions(exchange, exs, tf, startMS, endMS, 0, false, nil, deps.KlineOptions())
}
