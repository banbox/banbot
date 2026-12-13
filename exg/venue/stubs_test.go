package venue

import (
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// bareVenueStub implements banexg.Venue only: no market data, no trading. The embedded interface is nil, so a
// call to any Venue method the stub does not define panics, which is what the honest-capability tests rely on.
type bareVenueStub struct {
	banexg.Venue
	id         string
	marketType string
	closed     int
	netOff     bool
}

func (v *bareVenueStub) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: v.id, MarketType: v.marketType}
}
func (v *bareVenueStub) SetNetDisable(off bool) { v.netOff = off }
func (v *bareVenueStub) Close() *errs.Error     { v.closed++; return nil }

// feedVenueStub is a data venue: Venue + OHLCV.
type feedVenueStub struct {
	bareVenueStub
	ohlcvCalls int
}

func (v *feedVenueStub) FetchOHLCV(string, string, int64, int, map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	v.ohlcvCalls++
	return []*banexg.Kline{{Time: 1}}, nil
}

// brokerVenueStub is a data venue that can also trade.
type brokerVenueStub struct {
	feedVenueStub
	created []string
}

func (v *brokerVenueStub) CreateOrder(symbol, _, _ string, _, _ float64, _ map[string]interface{}) (*banexg.Order, *errs.Error) {
	v.created = append(v.created, symbol)
	return &banexg.Order{Symbol: symbol}, nil
}

func (v *brokerVenueStub) CancelOrder(id string, symbol string, _ map[string]interface{}) (*banexg.Order, *errs.Error) {
	return &banexg.Order{ID: id, Symbol: symbol}, nil
}

// orderOnlyVenueStub can trade but serves no klines.
type orderOnlyVenueStub struct{ bareVenueStub }

func (v *orderOnlyVenueStub) CreateOrder(symbol, _, _ string, _, _ float64, _ map[string]interface{}) (*banexg.Order, *errs.Error) {
	return &banexg.Order{Symbol: symbol}, nil
}

// fenceStub is a runtime wrapper installed around a shared session: it intercepts CreateOrder.
type fenceStub struct {
	banexg.Venue
	orders []string
}

func (f *fenceStub) UnderlyingVenue() banexg.Venue { return f.Venue }

func (f *fenceStub) CreateOrder(symbol, odType, side string, amount, price float64, params map[string]interface{}) (*banexg.Order, *errs.Error) {
	f.orders = append(f.orders, symbol)
	return f.Venue.(banexg.OrderTrader).CreateOrder(symbol, odType, side, amount, price, params)
}

// wrapperStub is a transparent wrapper (a recorder, a facade) around a venue: it carries the core methods only.
type wrapperStub struct{ banexg.Venue }

func (w *wrapperStub) UnderlyingVenue() banexg.Venue { return w.Venue }

func (f *fenceStub) CancelOrder(id, symbol string, params map[string]interface{}) (*banexg.Order, *errs.Error) {
	return f.Venue.(banexg.OrderTrader).CancelOrder(id, symbol, params)
}
