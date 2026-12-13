package ormtest

import (
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

func UtcMS(year int, month time.Month, day int) int64 {
	return time.Date(year, month, day, 0, 0, 0, 0, time.UTC).UnixMilli()
}

// histPerp is one version of a linear perpetual whose rules change over time.
func HistPerp(verMS int64, minNotional, minQty float64) *orm.Instrument {
	return &orm.Instrument{ID: 1, Ver: verMS * 1000, Scope: "binance", Symbol: "BTC/USDT:USDT", Asset: banexg.AssetCrypto,
		Kind: orm.KindPerp, Base: "BTC", Quote: "USDT", Settle: "USDT", Multiplier: 1, Tick: 0.1, Lot: 0.001, MinQty: minQty,
		MaxLeverage: 125, Maker: 0.0002, Taker: 0.0005, Fees: orm.InsFees{RatesKnown: true},
		Rules: orm.InsRules{QtyStep: 0.001, MinNotional: minNotional}}
}
