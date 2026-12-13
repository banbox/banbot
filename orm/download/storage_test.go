package download

import (
	"context"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
)

func TestExplicitStorageSymbolMutationsRequireState(t *testing.T) {
	q := ormStorage.NewWithStorage(nil, ormStorage.NewStorage(nil, true, "storage:requires-symbol-state"))
	if _, err := catalog.On(q).AddInstruments(context.Background(), nil); err == nil || !strings.Contains(err.Error(), "explicit symbol state") {
		t.Fatalf("AddSymbols error = %v, want explicit symbol state error", err)
	}
	if err := catalog.On(q).SetListMS(context.Background(), catalog.SetListMSParams{ID: 1}); err == nil || !strings.Contains(err.Error(), "explicit symbol state") {
		t.Fatalf("SetListMS error = %v, want explicit symbol state error", err)
	}
	if err := catalog.On(q).SetAggRules(context.Background(), catalog.SetAggRulesParams{ID: 1}); err == nil || !strings.Contains(err.Error(), "explicit symbol state") {
		t.Fatalf("SetAggRules error = %v, want explicit symbol state error", err)
	}
	if err := catalog.On(q).LoadVenue(context.Background(), "binance"); err == nil || !strings.Contains(err.Error(), "explicit symbol state") {
		t.Fatalf("LoadExgSymbols error = %v, want explicit symbol state error", err)
	}
	if _, err := On(q.WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{NowMS: 1, ClockValid: true})).GetAdjs(context.Background(), 7); err == nil || !strings.Contains(err.Error(), "explicit symbol state") {
		t.Fatalf("GetAdjs error = %v, want explicit symbol state error", err)
	}
}

func TestGetAdjsUsesBoundStorageConnection(t *testing.T) {
	other := catalog.NewCatalog()
	if err := other.CacheChecked(&orm.Instrument{
		ID: 7, Scope: "legacy", Kind: orm.KindSpot, Symbol: "LEGACY/USDT", Base: "LEGACY", Quote: "USDT",
	}); err != nil {
		t.Fatal(err)
	}

	state := catalog.NewCatalogForVenue("runtime")
	if err := state.CacheChecked(&orm.Instrument{
		ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "BOUND/USDT", Base: "BOUND", Quote: "USDT",
	}); err != nil {
		t.Fatal(err)
	}
	storage := ormStorage.NewStorage(nil, true, "storage:get-adjs")
	q := catalog.On(ormStorage.NewWithStorage(nil, storage)).WithSeriesCatalog(state).WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{
		NowMS: 123, ClockValid: true,
	})
	if _, err := On(q).GetAdjs(context.Background(), 7); err == nil || !strings.Contains(err.Error(), "storage pool is not configured") {
		t.Fatalf("GetAdjs error = %v, want bound storage pool error", err)
	}
}

func TestExplicitGetAdjsRequiresKlineRuntimeOptions(t *testing.T) {
	state := catalog.NewCatalogForVenue("runtime")
	if err := state.CacheChecked(&orm.Instrument{
		ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "BOUND/USDT", Base: "BOUND", Quote: "USDT",
	}); err != nil {
		t.Fatal(err)
	}
	q := catalog.On(ormStorage.NewWithStorage(nil, ormStorage.NewStorage(nil, true, "storage:get-adjs-options"))).WithSeriesCatalog(state)
	if _, err := On(q).GetAdjs(context.Background(), 7); err == nil || !strings.Contains(err.Error(), "K-line runtime options") {
		t.Fatalf("GetAdjs error = %v, want missing K-line runtime options error", err)
	}
}

func TestExplicitQueryStateIsUsedByEnsureListDates(t *testing.T) {
	storage := storagetest.TestStorage(t, false)
	q := storage.NewQueries(nil)
	exchange := &ormtest.ListDateExchange{InfoX: &banexg.ExgInfo{ID: "test", MarketType: banexg.MarketSpot}}
	if err := EnsureListDatesWithStateAndOptions(context.Background(), q, nil, exchange, nil, nil, storagetest.TestKlineOptions(storage)); err == nil || !strings.Contains(err.Error(), "explicit symbol state") {
		t.Fatalf("EnsureListDates error = %v, want explicit symbol state error", err)
	}

	state := catalog.NewCatalogForVenue("test")
	q = catalog.On(q).WithSeriesCatalog(state)
	if got, err := catalog.ResolveQuerySymbolState(q, nil); err != nil || got != state {
		t.Fatalf("query-bound state = %p, err=%v; want %p", got, err, state)
	}
}
