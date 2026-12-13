package venue

import (
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// VenueExchange presents any banexg.Venue through the full banexg.BanExchange method set that banbot passes
// around. It is a method-set adapter only: each method forwards to the capability interface the venue really
// implements, and a missing capability reports the typed "not supported by venue" error (errs.CodeNotSupport).
// GetLeverage has no error result and reports 0 (nothing known). Carrying a method is not having the capability:
// ask with exg.Capability / exg.Require / exg.Supports, which look at the wrapped venue, or with Venue.HasApi,
// which is answered by it.
type VenueExchange struct {
	banexg.Venue
}

var _ banexg.BanExchange = (*VenueExchange)(nil)

// AsBanExchange returns the venue itself when it is a full BanExchange, otherwise a VenueExchange around it.
func AsBanExchange(venue banexg.Venue) banexg.BanExchange {
	if venue == nil {
		return nil
	}
	if full, ok := venue.(banexg.BanExchange); ok {
		return full
	}
	return &VenueExchange{Venue: venue}
}

// UnderlyingVenue exposes the wrapped venue so optional capabilities can be resolved from it.
func (e *VenueExchange) UnderlyingVenue() banexg.Venue { return e.Venue }

func (e *VenueExchange) notSupported(method string) *errs.Error {
	var id string
	if e.Venue != nil {
		if info := e.Venue.Info(); info != nil {
			id = info.ID
		}
	}
	return errs.NewMsg(errs.CodeNotSupport, "%s is not supported by venue %s", method, id)
}

func (e *VenueExchange) FetchOHLCV(symbol, timeframe string, since int64, limit int, params map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	if capability, ok := e.Venue.(banexg.OHLCVFetcher); ok {
		return capability.FetchOHLCV(symbol, timeframe, since, limit, params)
	}
	return nil, e.notSupported("FetchOHLCV")
}

func (e *VenueExchange) FetchTicker(symbol string, params map[string]interface{}) (*banexg.Ticker, *errs.Error) {
	if capability, ok := e.Venue.(banexg.TickerFetcher); ok {
		return capability.FetchTicker(symbol, params)
	}
	return nil, e.notSupported("FetchTicker")
}

func (e *VenueExchange) FetchTickers(symbols []string, params map[string]interface{}) ([]*banexg.Ticker, *errs.Error) {
	if capability, ok := e.Venue.(banexg.TickerFetcher); ok {
		return capability.FetchTickers(symbols, params)
	}
	return nil, e.notSupported("FetchTickers")
}

func (e *VenueExchange) FetchOrderBook(symbol string, limit int, params map[string]interface{}) (*banexg.OrderBook, *errs.Error) {
	if capability, ok := e.Venue.(banexg.OrderBookFetcher); ok {
		return capability.FetchOrderBook(symbol, limit, params)
	}
	return nil, e.notSupported("FetchOrderBook")
}

func (e *VenueExchange) WatchOrderBooks(symbols []string, limit int, params map[string]interface{}) (chan *banexg.OrderBook, *errs.Error) {
	if capability, ok := e.Venue.(banexg.OrderBookWatcher); ok {
		return capability.WatchOrderBooks(symbols, limit, params)
	}
	return nil, e.notSupported("WatchOrderBooks")
}

func (e *VenueExchange) UnWatchOrderBooks(symbols []string, params map[string]interface{}) *errs.Error {
	if capability, ok := e.Venue.(banexg.OrderBookWatcher); ok {
		return capability.UnWatchOrderBooks(symbols, params)
	}
	return e.notSupported("UnWatchOrderBooks")
}

func (e *VenueExchange) WatchOHLCVs(jobs [][2]string, params map[string]interface{}) (chan *banexg.PairTFKline, *errs.Error) {
	if capability, ok := e.Venue.(banexg.OHLCVWatcher); ok {
		return capability.WatchOHLCVs(jobs, params)
	}
	return nil, e.notSupported("WatchOHLCVs")
}

func (e *VenueExchange) UnWatchOHLCVs(jobs [][2]string, params map[string]interface{}) *errs.Error {
	if capability, ok := e.Venue.(banexg.OHLCVWatcher); ok {
		return capability.UnWatchOHLCVs(jobs, params)
	}
	return e.notSupported("UnWatchOHLCVs")
}

func (e *VenueExchange) WatchTrades(symbols []string, params map[string]interface{}) (chan *banexg.Trade, *errs.Error) {
	if capability, ok := e.Venue.(banexg.TradeWatcher); ok {
		return capability.WatchTrades(symbols, params)
	}
	return nil, e.notSupported("WatchTrades")
}

func (e *VenueExchange) UnWatchTrades(symbols []string, params map[string]interface{}) *errs.Error {
	if capability, ok := e.Venue.(banexg.TradeWatcher); ok {
		return capability.UnWatchTrades(symbols, params)
	}
	return e.notSupported("UnWatchTrades")
}

func (e *VenueExchange) FetchBalance(params map[string]interface{}) (*banexg.Balances, *errs.Error) {
	if capability, ok := e.Venue.(banexg.BalanceFetcher); ok {
		return capability.FetchBalance(params)
	}
	return nil, e.notSupported("FetchBalance")
}

func (e *VenueExchange) FetchOrder(symbol, id string, params map[string]interface{}) (*banexg.Order, *errs.Error) {
	if capability, ok := e.Venue.(banexg.OrderFetcher); ok {
		return capability.FetchOrder(symbol, id, params)
	}
	return nil, e.notSupported("FetchOrder")
}

func (e *VenueExchange) FetchOrders(symbol string, since int64, limit int, params map[string]interface{}) ([]*banexg.Order, *errs.Error) {
	if capability, ok := e.Venue.(banexg.OrderFetcher); ok {
		return capability.FetchOrders(symbol, since, limit, params)
	}
	return nil, e.notSupported("FetchOrders")
}

func (e *VenueExchange) FetchOpenOrders(symbol string, since int64, limit int, params map[string]interface{}) ([]*banexg.Order, *errs.Error) {
	if capability, ok := e.Venue.(banexg.OrderFetcher); ok {
		return capability.FetchOpenOrders(symbol, since, limit, params)
	}
	return nil, e.notSupported("FetchOpenOrders")
}

func (e *VenueExchange) CreateOrder(symbol, odType, side string, amount, price float64, params map[string]interface{}) (*banexg.Order, *errs.Error) {
	if capability, ok := e.Venue.(banexg.OrderTrader); ok {
		return capability.CreateOrder(symbol, odType, side, amount, price, params)
	}
	return nil, e.notSupported("CreateOrder")
}

func (e *VenueExchange) CancelOrder(id string, symbol string, params map[string]interface{}) (*banexg.Order, *errs.Error) {
	if capability, ok := e.Venue.(banexg.OrderTrader); ok {
		return capability.CancelOrder(id, symbol, params)
	}
	return nil, e.notSupported("CancelOrder")
}

func (e *VenueExchange) WatchMyTrades(params map[string]interface{}) (chan *banexg.MyTrade, *errs.Error) {
	if capability, ok := e.Venue.(banexg.MyTradeWatcher); ok {
		return capability.WatchMyTrades(params)
	}
	return nil, e.notSupported("WatchMyTrades")
}

func (e *VenueExchange) WatchBalance(params map[string]interface{}) (chan *banexg.Balances, *errs.Error) {
	if capability, ok := e.Venue.(banexg.BalanceWatcher); ok {
		return capability.WatchBalance(params)
	}
	return nil, e.notSupported("WatchBalance")
}

func (e *VenueExchange) EditOrder(symbol, orderId, side string, amount, price float64, params map[string]interface{}) (*banexg.Order, *errs.Error) {
	if capability, ok := e.Venue.(banexg.OrderEditor); ok {
		return capability.EditOrder(symbol, orderId, side, amount, price, params)
	}
	return nil, e.notSupported("EditOrder")
}

func (e *VenueExchange) FetchPositions(symbols []string, params map[string]interface{}) ([]*banexg.Position, *errs.Error) {
	if capability, ok := e.Venue.(banexg.PositionFetcher); ok {
		return capability.FetchPositions(symbols, params)
	}
	return nil, e.notSupported("FetchPositions")
}

func (e *VenueExchange) FetchAccountPositions(symbols []string, params map[string]interface{}) ([]*banexg.Position, *errs.Error) {
	if capability, ok := e.Venue.(banexg.PositionFetcher); ok {
		return capability.FetchAccountPositions(symbols, params)
	}
	return nil, e.notSupported("FetchAccountPositions")
}

func (e *VenueExchange) FetchIncomeHistory(inType string, symbol string, since int64, limit int, params map[string]interface{}) ([]*banexg.Income, *errs.Error) {
	if capability, ok := e.Venue.(banexg.IncomeFetcher); ok {
		return capability.FetchIncomeHistory(inType, symbol, since, limit, params)
	}
	return nil, e.notSupported("FetchIncomeHistory")
}

func (e *VenueExchange) WatchPositions(params map[string]interface{}) (chan []*banexg.Position, *errs.Error) {
	if capability, ok := e.Venue.(banexg.PositionWatcher); ok {
		return capability.WatchPositions(params)
	}
	return nil, e.notSupported("WatchPositions")
}

func (e *VenueExchange) SetLeverage(leverage float64, symbol string, params map[string]interface{}) (map[string]interface{}, *errs.Error) {
	if capability, ok := e.Venue.(banexg.LeverageSetter); ok {
		return capability.SetLeverage(leverage, symbol, params)
	}
	return nil, e.notSupported("SetLeverage")
}

func (e *VenueExchange) LoadLeverageBrackets(reload bool, params map[string]interface{}) *errs.Error {
	if capability, ok := e.Venue.(banexg.LeverageBrackets); ok {
		return capability.LoadLeverageBrackets(reload, params)
	}
	return e.notSupported("LoadLeverageBrackets")
}

func (e *VenueExchange) GetLeverage(symbol string, notional float64, account string) (float64, float64) {
	if capability, ok := e.Venue.(banexg.LeverageBrackets); ok {
		return capability.GetLeverage(symbol, notional, account)
	}
	return 0, 0
}

func (e *VenueExchange) CalcMaintMargin(symbol string, cost float64) (float64, *errs.Error) {
	if capability, ok := e.Venue.(banexg.LeverageBrackets); ok {
		return capability.CalcMaintMargin(symbol, cost)
	}
	return 0, e.notSupported("CalcMaintMargin")
}

func (e *VenueExchange) FetchFundingRate(symbol string, params map[string]interface{}) (*banexg.FundingRateCur, *errs.Error) {
	if capability, ok := e.Venue.(banexg.FundingFetcher); ok {
		return capability.FetchFundingRate(symbol, params)
	}
	return nil, e.notSupported("FetchFundingRate")
}

func (e *VenueExchange) FetchFundingRates(symbols []string, params map[string]interface{}) ([]*banexg.FundingRateCur, *errs.Error) {
	if capability, ok := e.Venue.(banexg.FundingFetcher); ok {
		return capability.FetchFundingRates(symbols, params)
	}
	return nil, e.notSupported("FetchFundingRates")
}

func (e *VenueExchange) FetchFundingRateHistory(symbol string, since int64, limit int, params map[string]interface{}) ([]*banexg.FundingRate, *errs.Error) {
	if capability, ok := e.Venue.(banexg.FundingFetcher); ok {
		return capability.FetchFundingRateHistory(symbol, since, limit, params)
	}
	return nil, e.notSupported("FetchFundingRateHistory")
}

func (e *VenueExchange) WatchMarkPrices(symbols []string, params map[string]interface{}) (chan map[string]float64, *errs.Error) {
	if capability, ok := e.Venue.(banexg.MarkPriceWatcher); ok {
		return capability.WatchMarkPrices(symbols, params)
	}
	return nil, e.notSupported("WatchMarkPrices")
}

func (e *VenueExchange) UnWatchMarkPrices(symbols []string, params map[string]interface{}) *errs.Error {
	if capability, ok := e.Venue.(banexg.MarkPriceWatcher); ok {
		return capability.UnWatchMarkPrices(symbols, params)
	}
	return e.notSupported("UnWatchMarkPrices")
}
