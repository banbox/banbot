package engine

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// A reference to a name the venue does not list stays unresolved: it must not become a catalog instrument, which
// would give later subscriptions (and later runs) a sid for a symbol that does not exist.
func TestRefUnknownSymbolIsNotRegistered(t *testing.T) {
	db := ormtest.NewMemInstrumentDB(false)
	identity := fmt.Sprintf("test:%s:%d", t.Name(), time.Now().UnixNano())
	storage := ormStorage.NewStorage(nil, db.Quest, identity)
	storage.TestDB = db
	allocator := ormCatalog.NewSIDAllocatorForStorage(identity, "")
	t.Cleanup(func() {
		_ = os.RemoveAll(allocator.SharedReservationRoot())
		_ = os.RemoveAll(storage.ProcessLockRoot())
	})
	symbols := ormCatalog.NewCatalogWithStorage(storage, allocator, "binance")
	if err := ormCatalog.BindExSymbolRecoveryDir(symbols, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	venue := ormtest.NewMarketVenue("binance", banexg.MarketLinear, &banexg.Market{ID: "ETHUSDT", Symbol: "ETH/USDT:USDT",
		Base: "ETH", Quote: "USDT", Settle: "USDT", Type: banexg.MarketLinear, Contract: true, Linear: true, Swap: true,
		Active: true, ContractSize: 1})
	markets := &market.Markets{}
	markets.AddMarket(&market.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Quotes: []string{"USDT"}}, venue, venue)
	symbols.BindMarkets(markets)
	if err := symbols.EnsureInstruments(t.Context(), []*orm.Instrument{{Scope: "binance", Kind: orm.KindPerp,
		Symbol: "ETH/USDT:USDT", Base: "ETH", Quote: "USDT", Settle: "USDT"}}, "binance"); err != nil {
		t.Fatal(err)
	}
	eth := symbols.ResolveVenue("binance", "ETH/USDT:USDT")
	if eth == nil || eth.ID <= 0 {
		t.Fatalf("job instrument not registered: %+v", eth)
	}
	state := NewState()
	state.Symbols = symbols
	state.Markets = markets
	job := jobWith(&strat.StratJob{Strat: &strat.TradeStrat{}, Ins: eth, TimeFrame: "4h"},
		strat.Runtime{Symbols: symbols, Host: state, Exchange: venue,
			Core: core.NewStateWith(core.WithMode(core.ModeBacktest))})

	sub := job.Feeds().Ref("swap", "D", 10)
	if sub == nil || sub.Ins == nil || sub.Ins.ID != 0 || sub.Ins.Symbol != "swap" {
		t.Fatalf("unknown reference was resolved: %+v", sub.Ins)
	}
	if found := symbols.ResolveVenue("binance", "swap"); found != nil {
		t.Fatalf("unknown reference was registered in the catalog: %+v", found)
	}
	for _, item := range db.Cur {
		if item.Symbol == "swap" {
			t.Fatalf("unknown reference was persisted: %+v", item)
		}
	}
}
