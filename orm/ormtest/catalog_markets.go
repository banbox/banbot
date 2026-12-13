package ormtest

import (
	"slices"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// marketVenue is a venue session with a fixed market table, the way a banexg adapter exposes one: LoadMarkets
// fills the adapter-owned market store (exgvenue.AllMarkets) and GetCurMarkets is the part of the session's market
// type. Any other exchange call panics (nil interface).
type MarketVenue struct {
	banexg.Venue
	InfoX   *banexg.ExgInfo
	base    *banexg.Exchange
	Table   banexg.MarketMap
	LoadsX  int
	Offline bool
}

func NewMarketVenue(id, marketType string, markets ...*banexg.Market) *MarketVenue {
	v := &MarketVenue{InfoX: &banexg.ExgInfo{ID: id, MarketType: marketType}, Table: banexg.MarketMap{}}
	v.base = &banexg.Exchange{ExgInfo: v.InfoX}
	for _, m := range markets {
		v.Table[m.Symbol] = m
	}
	return v
}

func (v *MarketVenue) Info() *banexg.ExgInfo { return v.InfoX }

func (v *MarketVenue) GetExg() *banexg.Exchange { return v.base }

func (v *MarketVenue) GetNetDisable() bool { return v.Offline }

func (v *MarketVenue) IsContract(marketType string) bool {
	return marketType == banexg.MarketLinear || marketType == banexg.MarketInverse
}

func (v *MarketVenue) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	v.LoadsX++
	v.base.MarketsLock.Lock()
	v.base.Markets = v.Table
	v.base.MarketsLock.Unlock()
	return v.Table, nil
}

func (v *MarketVenue) GetCurMarkets() banexg.MarketMap {
	res := make(banexg.MarketMap, len(v.Table))
	for symbol, m := range v.Table {
		if v.InfoX.MarketType == "" || m.Type == v.InfoX.MarketType {
			res[symbol] = m
		}
	}
	return res
}

// stockAt is listedStockMarket with a time zone, so two venues can disagree on the calendar reference.
func StockAt(symbol, mic string, tick float64, tz string) *banexg.Market {
	m := ListedStockMarket(symbol, mic, tick)
	m.TimeZone = tz
	return m
}

func SymbolsOf(items map[int32]*orm.Instrument) []string {
	res := make([]string, 0, len(items))
	for _, ins := range items {
		res = append(res, ins.Symbol)
	}
	slices.Sort(res)
	return res
}

func (v *MarketVenue) AllMarkets() banexg.MarketMap { return v.GetExg().AllMarkets() }

func (v *MarketVenue) CurrencyByCode(code string) *banexg.Currency {
	return v.GetExg().CurrencyByCode(code)
}
