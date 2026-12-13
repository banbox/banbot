package orm

import (
	"time"

	"github.com/banbox/banexg"
)

func UtcMS(year int, month time.Month, day int) int64 {
	return time.Date(year, month, day, 0, 0, 0, 0, time.UTC).UnixMilli()
}

// histPerp is one version of a linear perpetual whose rules change over time.
func HistPerp(verMS int64, minNotional, minQty float64) *Instrument {
	return &Instrument{ID: 1, Ver: verMS * 1000, Scope: "binance", Symbol: "BTC/USDT:USDT", Asset: banexg.AssetCrypto,
		Kind: KindPerp, Base: "BTC", Quote: "USDT", Settle: "USDT", Multiplier: 1, Tick: 0.1, Lot: 0.001, MinQty: minQty,
		MaxLeverage: 125, Maker: 0.0002, Taker: 0.0005, Fees: InsFees{RatesKnown: true},
		Rules: InsRules{QtyStep: 0.001, MinNotional: minNotional}}
}
