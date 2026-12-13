package entry

import (
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// The entry fixtures embed a nil banexg.Venue and implement only what a test needs; the methods below complete the
// capability interfaces (a capability is a whole interface, e.g. PositionFetcher needs both position reads) the
// runtime asserts on them.

func (e *explicitExchangeStub) SetMarkets(markets banexg.MarketMap) { e.GetExg().SetMarkets(markets) }

func (e *explicitExchangeStub) GetLeverage(string, float64, string) (float64, float64) { return 0, 0 }

func (e *explicitExchangeStub) CalcMaintMargin(string, float64) (float64, *errs.Error) { return 0, nil }

func (v *entryFakeVenue) FetchOHLCV(string, string, int64, int, map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	return nil, nil
}

func (e *liveEntryExchange) FetchAccountPositions(symbols []string, params map[string]any) ([]*banexg.Position, *errs.Error) {
	return e.FetchPositions(symbols, params)
}

func (e *liveEntryExchange) FetchOrders(string, int64, int, map[string]any) ([]*banexg.Order, *errs.Error) {
	return nil, nil
}

func (e *legacyEntryExchange) FetchAccountPositions(symbols []string, params map[string]any) ([]*banexg.Position, *errs.Error) {
	return e.FetchPositions(symbols, params)
}

func (e *legacyEntryExchange) FetchOrders(string, int64, int, map[string]any) ([]*banexg.Order, *errs.Error) {
	return nil, nil
}

func (*automaticMixedLiveExchange) AllMarkets() banexg.MarketMap {
	return (&mixedReplayExchange{}).AllMarkets()
}

func (*automaticMixedLiveExchange) CurrencyByCode(code string) *banexg.Currency {
	return (&mixedReplayExchange{}).CurrencyByCode(code)
}

func (v *entryFakeVenue) CreateOrder(symbol, _, _ string, _, _ float64, _ map[string]interface{}) (*banexg.Order, *errs.Error) {
	return &banexg.Order{ID: "ack", Symbol: symbol}, nil
}

func (v *entryFakeVenue) CancelOrder(id, symbol string, _ map[string]interface{}) (*banexg.Order, *errs.Error) {
	return &banexg.Order{ID: id, Symbol: symbol}, nil
}

func (e *legacyEntryExchange) CancelOrder(id, symbol string, _ map[string]any) (*banexg.Order, *errs.Error) {
	return &banexg.Order{ID: id, Symbol: symbol}, nil
}

func (e *legacyEntryExchange) FetchOpenOrders(string, int64, int, map[string]any) ([]*banexg.Order, *errs.Error) {
	return nil, nil
}

func (e *liveEntryExchange) FetchOrder(string, string, map[string]any) (*banexg.Order, *errs.Error) {
	return nil, errs.NewMsg(errs.CodeNotSupport, "FetchOrder is not served by the live entry fixture")
}

func (e *senderEntryExchange) CancelOrder(id, symbol string, _ map[string]any) (*banexg.Order, *errs.Error) {
	return &banexg.Order{ID: id, Symbol: symbol}, nil
}
