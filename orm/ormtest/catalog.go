package ormtest

import (
	"slices"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

// multiVenueInstruments is one catalog's worth of instruments of several scopes: listed on an exchange (scope
// = MIC), scoped to a crypto venue, and custom.
func MultiVenueInstruments() []*orm.Instrument {
	return []*orm.Instrument{
		{ID: 1, Scope: "XNAS", Symbol: "AAPL", Asset: banexg.AssetStock, Kind: orm.KindSpot, Base: "AAPL", Quote: "USD", Settle: "USD", Tick: 0.01,
			CalendarID: "XNAS", TZ: "America/New_York"},
		{ID: 2, Scope: "binance", Symbol: "BTC/USDT", Kind: orm.KindSpot, Base: "BTC", Quote: "USDT", Tick: 0.01},
		{ID: 3, Scope: "binance", Symbol: "BTC/USDT:USDT", Kind: orm.KindPerp, Base: "BTC", Quote: "USDT", Settle: "USDT", Tick: 0.1},
		{ID: 4, Scope: "okx", Symbol: "BTC/USDT", Kind: orm.KindSpot, Base: "BTC", Quote: "USDT", Tick: 0.1},
		{ID: 5, Scope: "XSGE", Symbol: "rb2601", Asset: banexg.AssetFuture, Kind: orm.KindFuture, Base: "rb2601", Quote: "CNY", Settle: "CNY",
			Multiplier: 10, Tick: 1, Expiry: 1768460400000},
		{ID: 6, Scope: orm.ScopeCustom, Symbol: "CPI_US", Asset: banexg.AssetIndex, Kind: orm.KindSpot},
	}
}

func CatalogSIDs(m map[int32]*orm.Instrument) []int32 {
	ids := make([]int32, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}
