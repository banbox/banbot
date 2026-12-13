package venue

import (
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// MarketVersion is the market info (tick, lot, minimum order, fees, leverage, ...) a venue published for a symbol,
// effective from FromMS on.
type MarketVersion struct {
	FromMS int64
	Market *banexg.Market
}

// MarketHistoryProvider is the optional capability of a venue adapter that can tell what its market info looked like
// in the past, the dated rule history a backtest needs (the minimum order value of 2022, the tick of 2020, ...).
// No adapter of banexg implements it today: exchange APIs publish the present table only. An adapter backed by a
// source with history (a vendor's reference data, a changelog feed) implements it with the method below, found by
// exg.Capability[MarketHistoryProvider], and `banbot instrument import-rules --from-venue <id>` turns its answer
// into dated instrument versions. The interface uses banexg types only, so an adapter satisfies it without
// importing banbot.
type MarketHistoryProvider interface {
	// FetchMarketHistory returns, per symbol (nil symbols = every symbol of the venue), the market info versions
	// effective at or after sinceMS (0 = all of them), ascending by FromMS. A symbol without history is absent.
	FetchMarketHistory(symbols []string, sinceMS int64, params map[string]interface{}) (map[string][]MarketVersion, *errs.Error)
}
