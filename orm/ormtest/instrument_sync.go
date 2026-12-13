package ormtest

import (
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// fakeVenue is a venue that reports a fixed market table. Any other exchange call panics (nil interface).
type FakeVenue struct {
	banexg.BanExchange
	InfoX   *banexg.ExgInfo
	Markets banexg.MarketMap
	Loads   int
}

func (v *FakeVenue) Info() *banexg.ExgInfo { return v.InfoX }

func (v *FakeVenue) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	v.Loads++
	return v.Markets, nil
}

func (v *FakeVenue) GetCurMarkets() banexg.MarketMap { return v.Markets }

func NewFakeVenue(id string, markets ...*banexg.Market) *FakeVenue {
	v := &FakeVenue{InfoX: &banexg.ExgInfo{ID: id}, Markets: banexg.MarketMap{}}
	for _, m := range markets {
		v.Markets[m.Symbol] = m
	}
	return v
}

func CryptoSpotMarket(symbol, base, quote string) *banexg.Market {
	m := &banexg.Market{Symbol: symbol, Base: base, Quote: quote, Type: banexg.MarketSpot, Spot: true, Active: true,
		Taker: 0.001, Maker: 0.001, Precision: InsTickPrec(1e-5, 0.01)}
	m.Limits.Amount.Min, m.Limits.Cost.Min = 1e-5, 5
	return m
}

func CryptoPerpMarket(symbol, base, quote string) *banexg.Market {
	m := &banexg.Market{Symbol: symbol, Base: base, Quote: quote, Settle: quote, Type: banexg.MarketLinear, Swap: true, Contract: true,
		Linear: true, Active: true, ContractSize: 1, Taker: 0.0005, Maker: 0.0002, Product: base, Created: 1567965300000,
		Precision: InsTickPrec(0.001, 0.1)}
	m.Limits.Amount.Min, m.Limits.Leverage.Max = 0.001, 125
	return m
}

// listedStockMarket is a US share as a broker reports it; mic "" = the broker does not name the listing exchange.
func ListedStockMarket(symbol, mic string, tick float64) *banexg.Market {
	return &banexg.Market{Symbol: symbol, Base: symbol, Quote: "USD", Settle: "USD", ExgReal: mic, Type: banexg.MarketSpot,
		Asset: banexg.AssetStock, Spot: true, Active: true, Precision: InsTickPrec(1, tick), Stock: &banexg.StockSpec{LotSize: 1}}
}

func WantInstrument(t *testing.T, v *FakeVenue, symbol string) *orm.Instrument {
	t.Helper()
	ins, err := orm.NewInstrument(v.InfoX.ID, v.InfoX, v.Markets[symbol])
	if err != nil {
		t.Fatal(err)
	}
	return ins
}

func EachBackend(t *testing.T, run func(t *testing.T, quest bool)) {
	for _, quest := range []bool{false, true} {
		t.Run(BackendName(quest), func(t *testing.T) { run(t, quest) })
	}
}
