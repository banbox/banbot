package data

import (
	"context"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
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

type scopedSyncTestExchange struct{ *syncTestExchange }

func (e scopedSyncTestExchange) LoadMarketsForSymbols(bool, []string) (banexg.MarketMap, *errs.Error) {
	return e.all, nil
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
// and tools (orm.Catalog.SyncMarkets) for the one market its venue session serves: the whole market type of the
// venue, unfiltered.
func TestMinerSyncInstrumentsUsesTheSharedMarketSync(t *testing.T) {
	exchange := newSyncTestExchange()
	state := &core.State{}
	type call struct {
		markets *exg.Markets
		opts    catalog.MarketSyncOptions
	}
	var got []call
	miner := &Miner{ExgName: "venue", Market: banexg.MarketLinear, exchange: exchange,
		deps: &RuntimeDeps{
			Env: &rtenv.Env{Symbols: catalog.NewCatalogForVenue("venue"), Core: state},
		},
		syncMarkets: func(ctx context.Context, markets *exg.Markets, opts catalog.MarketSyncOptions) ([]*catalog.MarketSyncReport, *errs.Error) {
			if ctx == nil {
				t.Fatal("sync called without a context")
			}
			got = append(got, call{markets, opts})
			return []*catalog.MarketSyncReport{{Persisted: true}}, nil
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
		deps: &RuntimeDeps{
			Env: &rtenv.Env{Symbols: catalog.NewCatalogForVenue("venue"), Core: &core.State{}},
		},
		syncMarkets: func(context.Context, *exg.Markets, catalog.MarketSyncOptions) ([]*catalog.MarketSyncReport, *errs.Error) {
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
	symbols := catalog.NewCatalogForVenue("venue")
	miner := &Miner{ExgName: "venue", Market: banexg.MarketLinear, exchange: exchange,
		deps: &RuntimeDeps{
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

// The shared sync writes the master only for the tradable markets of the session's market type, and lets it
// judge (delist / relist) only instruments that market table is authoritative for.
func TestLiveSyncOptionsScopeTheVenueSync(t *testing.T) {
	exchange := newSyncTestExchange()
	opts, ok := catalog.LiveSyncOptions(exchange, &core.State{}, exchange.all)
	if !ok {
		t.Fatal("live table: no sync")
	}
	if len(opts.Markets) != 1 || opts.Markets["BTC/USDT:USDT"] == nil {
		t.Fatalf("synced markets = %v, want only the tradable market of the miner's market type", opts.Markets)
	}
	perp := func(symbol string) *orm.Instrument {
		return &orm.Instrument{Scope: "venue", Kind: orm.KindPerp, Symbol: symbol}
	}
	cases := []struct {
		name string
		ins  *orm.Instrument
		want bool
	}{
		{"synced market (a stale delist time may be cleared)", perp("BTC/USDT:USDT"), true},
		{"gone from the venue's whole table (delisted)", perp("GONE/USDT:USDT"), true},
		{"still returned by the venue but not tradable", perp("OLD/USDT:USDT"), false},
		{"another market type of the venue", &orm.Instrument{Scope: "venue", Kind: orm.KindSpot, Symbol: "BTC/USDT"}, false},
		{"another market type, unknown to the table", &orm.Instrument{Scope: "venue", Kind: orm.KindSpot, Symbol: "GONE/USDT"}, false},
		{"inverse contract of a linear miner", &orm.Instrument{Scope: "venue", Kind: orm.KindPerp, Inverse: true, Symbol: "GONE/USD:GONE"}, false},
	}
	for _, c := range cases {
		if covered := opts.Covers(c.ins); covered != c.want {
			t.Errorf("%s: covers = %v, want %v", c.name, covered, c.want)
		}
	}
}

// A market table that is not the venue's live, complete table must never delist anything: no write at all.
func TestLiveSyncOptionsSkipNonAuthoritativeTables(t *testing.T) {
	live := func(exchange banexg.BanExchange, state *core.State, all banexg.MarketMap) bool {
		_, ok := catalog.LiveSyncOptions(exchange, state, all)
		return ok
	}
	exchange := newSyncTestExchange()
	if !live(exchange, &core.State{}, exchange.all) {
		t.Fatal("live table: no sync")
	}
	if live(exchange, core.NewStateWith(core.WithMode(core.ModeBacktest)), exchange.all) {
		t.Error("back-test (a configured market snapshot may be loaded): synced")
	}
	if live(exchange, core.NewStateWith(core.WithMode(core.ModeData)), exchange.all) {
		t.Error("data run: synced")
	}
	if live(exchange, core.NewStateWith(core.WithNetDisable(true)), exchange.all) {
		t.Error("offline run: synced")
	}
	if live(exchange, &core.State{}, nil) {
		t.Error("empty table: synced")
	}
	if live(scopedSyncTestExchange{exchange}, &core.State{}, exchange.all) {
		t.Error("symbol-scoped market loader: synced")
	}
	noCurrent := newSyncTestExchange()
	noCurrent.marketType = banexg.MarketInverse
	if live(noCurrent, &core.State{}, noCurrent.all) {
		t.Error("no tradable market of the miner's type: synced")
	}
}
