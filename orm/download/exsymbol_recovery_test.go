package download

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
)

func TestReconcilePendingExSymbolMarkerConfirmsCachesAndRemoves(t *testing.T) {
	storage := storagetest.TestStorage(t, true)

	dataDir := t.TempDir()
	allocator := catalog.NewSIDAllocatorForStorage("test:"+t.Name(), dataDir)
	catalogtest.CleanupSharedSIDReservations(t, allocator)
	state := catalog.NewCatalogWithAllocatorForVenue(allocator, "binance")
	if err := catalog.BindExSymbolRecoveryDir(state, dataDir); err != nil {
		t.Fatal(err)
	}
	row := catalog.ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 17, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Combined: true, ListMs: 10, DelistMs: 20, AggRules: `{"price":"last"}`}}
	path, err := catalog.WritePendingExSymbolMarker(ormStorage.RecoverySync{}, filepath.Join(dataDir, "recovery"), []catalog.ExSymbolRecoveryRow{row})
	if err != nil {
		t.Fatal(err)
	}
	db := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
		return catalogtest.ExSymbolRecoveryDBRow(row, nil)
	}}

	if _, err := catalog.On(storage.NewQueries(db)).WithCatalog(state).AddInstruments(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("confirmed marker was not removed: %v", err)
	}
	got := state.BySID(row.ID)
	if got == nil || got.Symbol != row.Symbol || got.AggRules != row.AggRules {
		t.Fatalf("confirmed row was not cached: %+v", got)
	}
	target := &orm.Instrument{Scope: row.Scope, Kind: row.Kind, Symbol: row.Symbol}
	resolved, resolveErr := resolveEnsuredSymbol(allocator, catalog.NewCatalogWithAllocator(allocator), target)
	if resolveErr != nil || resolved == nil || target.ID != row.ID {
		t.Fatalf("confirmed row was not reserved: %+v", target)
	}
}
