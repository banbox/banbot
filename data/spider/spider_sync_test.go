package spider

import (
	"context"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	exgmarket "github.com/banbox/banbot/exg/market"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// syncTestExchange is a venue whose whole market table is `all`; like banexg, its current markets are the
// active ones of its market type.
type syncTestExchange struct {
	banexg.BanExchange
	marketType string
	all        banexg.MarketMap
}

func (e *syncTestExchange) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "venue", MarketType: e.marketType}
}

func (e *syncTestExchange) GetNetDisable() bool { return false }

func (e *syncTestExchange) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	return e.all, nil
}

func (e *syncTestExchange) IsContract(marketType string) bool { return banexg.IsContract(marketType) }

func (e *syncTestExchange) GetCurMarkets() banexg.MarketMap {
	out := make(banexg.MarketMap)
	for symbol, market := range e.all {
		if market.Active && market.Type == e.marketType {
			out[symbol] = market
		}
	}
	return out
}

func newSyncTestExchange() *syncTestExchange {
	return &syncTestExchange{marketType: banexg.MarketLinear, all: banexg.MarketMap{
		"BTC/USDT:USDT": {Symbol: "BTC/USDT:USDT", Type: banexg.MarketLinear, Active: true,
			Base: "BTC", Quote: "USDT", Settle: "USDT", Contract: true, Swap: true, Linear: true},
		"OLD/USDT:USDT": {Symbol: "OLD/USDT:USDT", Type: banexg.MarketLinear, Active: false,
			Base: "OLD", Quote: "USDT", Settle: "USDT", Contract: true, Swap: true, Linear: true},
		"BTC/USDT": {Symbol: "BTC/USDT", Type: banexg.MarketSpot, Active: true, Base: "BTC", Quote: "USDT", Spot: true},
	}}
}

// The spider refreshes the instrument master through the instrument sync path shared with live bots, back-tests
// and tools (ormCatalog.Catalog.SyncMarkets) for the one market its venue session serves: the whole market type of the
// venue, unfiltered.
func TestMinerSyncInstrumentsUsesTheSharedMarketSync(t *testing.T) {
	exchange := newSyncTestExchange()
	state := &core.State{}
	type call struct {
		markets *exgmarket.Markets
		opts    ormCatalog.MarketSyncOptions
	}
	var got []call
	miner := &Miner{ExgName: "venue", Market: banexg.MarketLinear, exchange: exchange,
		Deps: &data.RuntimeDeps{
			Env: &rtenv.Env{Symbols: ormCatalog.NewCatalogForVenue("venue"), Core: state},
		},
		syncMarkets: func(ctx context.Context, markets *exgmarket.Markets, opts ormCatalog.MarketSyncOptions) ([]*ormCatalog.MarketSyncReport, *errs.Error) {
			if ctx == nil {
				t.Fatal("sync called without a context")
			}
			got = append(got, call{markets, opts})
			return []*ormCatalog.MarketSyncReport{{Persisted: true}}, nil
		}}
	miner.syncInstruments()
	if len(got) != 1 {
		t.Fatalf("sync calls = %d, want 1", len(got))
	}
	list := got[0].markets.List()
	if len(list) != 1 || list[0].DataExchange() != banexg.BanExchange(exchange) || list[0].Type != banexg.MarketLinear {
		t.Fatalf("synced markets = %v, want the one linear market of the miner's venue session", got[0].markets.Labels())
	}
	if m := list[0]; len(m.Assets)+len(m.Kinds)+len(m.Quotes)+len(m.Settles) != 0 {
		t.Fatalf("the miner's market filters instruments: %+v", m)
	}
	if got[0].opts.Core != state {
		t.Fatal("the run mode was not handed to the shared sync")
	}
	// a failing sync is logged, the miner keeps working
	failing := &Miner{ExgName: "venue", Market: banexg.MarketLinear, exchange: exchange,
		Deps: &data.RuntimeDeps{
			Env: &rtenv.Env{Symbols: ormCatalog.NewCatalogForVenue("venue"), Core: &core.State{}},
		},
		syncMarkets: func(context.Context, *exgmarket.Markets, ormCatalog.MarketSyncOptions) ([]*ormCatalog.MarketSyncReport, *errs.Error) {
			return nil, errs.NewMsg(core.ErrDbExecFail, "storage down")
		}}
	failing.syncInstruments()
	// without runtime symbols there is nothing to sync into
	(&Miner{exchange: exchange}).syncInstruments()
}

// Run for real on a catalog without storage, the shared path registers the instruments of the miner's market
// type in memory (the venue's alias included) and leaves the other market types of the venue alone.
func TestMinerSyncInstrumentsRegistersTheMarketTypeOfTheVenue(t *testing.T) {
	exchange := newSyncTestExchange()
	symbols := ormCatalog.NewCatalogForVenue("venue")
	miner := &Miner{ExgName: "venue", Market: banexg.MarketLinear, exchange: exchange,
		Deps: &data.RuntimeDeps{
			Env: &rtenv.Env{Symbols: symbols, Core: &core.State{}},
		}}
	miner.syncInstruments()
	if symbols.ResolveVenue("venue", "BTC/USDT:USDT") == nil {
		t.Fatal("the linear market of the venue was not registered")
	}
	if ins := symbols.ResolveVenue("venue", "BTC/USDT"); ins != nil {
		t.Fatalf("a spot market was registered by a linear miner: %+v", ins)
	}
}
