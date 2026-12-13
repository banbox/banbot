package ormtest

import (
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type SnapshotLeverageExchange struct {
	banexg.BanExchange
	Id        string
	LoadCalls int
	InitCalls int
	LoadErr   *errs.Error
}

type SnapshotMarketExchange struct {
	banexg.BanExchange
	InfoX     *banexg.ExgInfo
	base      *banexg.Exchange
	LoadCalls int
}

func (e *SnapshotMarketExchange) Info() *banexg.ExgInfo {
	return e.InfoX
}

// GetExg exposes the market catalog the way a banexg adapter does.
func (e *SnapshotMarketExchange) GetExg() *banexg.Exchange {
	if e.base == nil {
		e.base = &banexg.Exchange{ExgInfo: e.InfoX}
	}
	return e.base
}

func (e *SnapshotMarketExchange) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	e.LoadCalls++
	return banexg.MarketMap{"LIVE/USDT:USDT": {
		ID: "LIVEUSDT", Symbol: "LIVE/USDT:USDT", Linear: true, Precision: &banexg.Precision{Price: 1},
	}}, nil
}

// Info names the venue: the snapshot option is looked up under `venues.<id>`.
func (e *SnapshotLeverageExchange) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: e.Id}
}

func (e *SnapshotLeverageExchange) LoadLeverageBrackets(bool, map[string]interface{}) *errs.Error {
	e.LoadCalls++
	return e.LoadErr
}

func (e *SnapshotLeverageExchange) InitLeverageBrackets() *errs.Error {
	e.InitCalls++
	return nil
}
