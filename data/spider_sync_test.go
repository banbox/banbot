package data

import (
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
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
