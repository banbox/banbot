package ormtest

import (
	"context"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type MultiMarketStubExchange struct {
	banexg.Venue
	InfoX        *banexg.ExgInfo
	Markets      banexg.MarketMap
	ArchiveCalls int
	FetchCalls   []multiMarketFetchCall
}

type multiMarketFetchCall struct {
	symbol string
	Market string
}

func (e *MultiMarketStubExchange) Info() *banexg.ExgInfo {
	return e.InfoX
}

// GetExg exposes the market catalog the way a banexg adapter does.
func (e *MultiMarketStubExchange) GetExg() *banexg.Exchange {
	return &banexg.Exchange{ExgInfo: e.InfoX, MarketStore: banexg.MarketStore{Markets: e.Markets}}
}

// GetMarket mimics banexg.Exchange.GetMarket in contract mode: when MarketType
// is linear, looking up a spot symbol without LookupExchangeMarket rewrites
// BASE/QUOTE to BASE/QUOTE:USDT.
func (e *MultiMarketStubExchange) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	if e.InfoX == nil || e.Markets == nil {
		return nil, errs.NewMsg(errs.CodeSymbolInvalid, "markets not loaded")
	}
	if mar := e.Markets[symbol]; mar != nil {
		if mar.Spot && e.InfoX.MarketType == banexg.MarketLinear {
			if fut := e.Markets[symbol+":"+mar.Quote]; fut != nil {
				return fut, nil
			}
		}
		return mar, nil
	}
	return nil, errs.NewMsg(errs.CodeSymbolInvalid, "no market for %s", symbol)
}

func (e *MultiMarketStubExchange) FetchOHLCVArchive(_ context.Context, symbol, _ string, _, _ int64) ([]*banexg.Kline, bool, *errs.Error) {
	e.ArchiveCalls++
	return []*banexg.Kline{{Time: 1704067200000, Close: 99999}}, true, nil
}

func (e *MultiMarketStubExchange) FetchOHLCV(symbol, _ string, since int64, _ int, params map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	mkt, _ := params[banexg.ParamMarket].(string)
	e.FetchCalls = append(e.FetchCalls, multiMarketFetchCall{symbol: symbol, Market: mkt})
	price := 50100.0
	if mkt == banexg.MarketSpot {
		price = 50000.0
	}
	return []*banexg.Kline{{Time: since, Open: price, High: price, Low: price, Close: price, Volume: 1}}, nil
}

func (e *MultiMarketStubExchange) AllMarkets() banexg.MarketMap { return e.GetExg().AllMarkets() }

func (e *MultiMarketStubExchange) CurrencyByCode(code string) *banexg.Currency {
	return e.GetExg().CurrencyByCode(code)
}
