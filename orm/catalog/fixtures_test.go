package catalog

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	exgmarket "github.com/banbox/banbot/exg/market"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/jackc/pgx/v5"
)

// The package's own tests cannot import catalogtest (it imports this package), so they carry the fixtures that
// need unexported catalog state; the database doubles themselves live in ormtest.

func CleanupSharedSIDReservations(t *testing.T, allocator *SIDAllocator) {
	t.Helper()
	cleanup := func() {
		_, marker, err := readSharedSIDReservationMarker(allocator)
		if err != nil {
			t.Errorf("read shared SID reservation marker during cleanup: %v", err)
			return
		}
		if len(marker.Rows) > 0 {
			if err := removeSharedSIDReservations(ormStorage.RecoverySync{}, allocator, marker.Rows); err != nil {
				t.Errorf("remove shared SID reservation marker during cleanup: %v", err)
			}
		}
	}
	// Clear a marker left by an interrupted test run before the test publishes
	// its own rows, then repeat the cleanup after the test completes.
	cleanup()
	t.Cleanup(cleanup)
}

// ExSymbolRecoveryDBRow is the instrument_q row of a recovery row as a read returns it.
func ExSymbolRecoveryDBRow(row ExSymbolRecoveryRow, err error) pgx.Row {
	if err != nil {
		return ormtest.FakeRow{Err: err}
	}
	return ormtest.InstrumentFakeRow(row.exSymbol())
}

// newMemCatalog builds a catalog bound to an in-memory instrument master of the given backend with its own
// storage identity and recovery directory.
func newMemCatalog(t *testing.T, quest bool, venue string) (*Catalog, *ormtest.MemInstrumentDB) {
	t.Helper()
	db := ormtest.NewMemInstrumentDB(quest)
	return newMemCatalogOn(t, db, venue), db
}

// newMemCatalogOn is another catalog (another runtime) on the same in-memory master.
func newMemCatalogOn(t *testing.T, db *ormtest.MemInstrumentDB, venue string) *Catalog {
	t.Helper()
	identity := fmt.Sprintf("test:%s:%p:%d", t.Name(), db, time.Now().UnixNano())
	storage := ormStorage.NewStorage(nil, db.Quest, identity)
	storage.TestDB = db
	for _, tweak := range db.VisTweaks {
		tweak(storage.Visibility())
	}
	allocator := NewSIDAllocatorForStorage(identity, "")
	t.Cleanup(func() {
		_ = os.RemoveAll(allocator.SharedReservationRoot())
		_ = os.RemoveAll(storage.ProcessLockRoot())
	})
	state := NewCatalogWithStorage(storage, allocator, venue)
	if err := BindExSymbolRecoveryDir(state, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	return state
}

type perpRun struct {
	Catalog *Catalog
	Market  *exgmarket.MarketCtx
	Venue   *ormtest.MarketVenue
	reports []*MarketSyncReport
}

// SyncPerpRun is one run (its own catalog) of a USDT perp market on the shared master.
func SyncPerpRun(t *testing.T, db *ormtest.MemInstrumentDB, state *core.State, table ...*banexg.Market) (*perpRun, error) {
	t.Helper()
	r := &perpRun{Venue: ormtest.NewMarketVenue("binance", banexg.MarketLinear, table...)}
	r.Venue.Offline = state.NetDisabled()
	markets := &exgmarket.Markets{}
	r.Market = markets.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Quotes: []string{"USDT"}}, r.Venue, r.Venue)
	r.Catalog = newMemCatalogOn(t, db, "")
	r.Catalog.BindMarkets(markets)
	reports, err := r.Catalog.SyncMarkets(context.Background(), markets, MarketSyncOptions{Core: state, NowMS: 9000})
	r.reports = reports
	if err != nil {
		return r, err
	}
	return r, nil
}
