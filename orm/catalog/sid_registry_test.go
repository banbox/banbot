package catalog

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
)

func TestSIDRegistryConcurrentLogicalReservationIsStable(t *testing.T) {
	db := ormtest.NewSIDRegistryFakeDB()
	first := newSymbolSIDRegistryForDB(db)
	second := newSymbolSIDRegistryForDB(db)
	arg := &orm.Instrument{Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}

	results := make(chan SIDRegistryReservation, 2)
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for _, registry := range []*SymbolSIDRegistry{first, second} {
		registry := registry
		wg.Add(1)
		go func() {
			defer wg.Done()
			rows, err := registry.Reserve(context.Background(), []*orm.Instrument{arg})
			if err != nil {
				errs <- err
				return
			}
			results <- rows[0]
		}()
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	var reservations []SIDRegistryReservation
	for reservation := range results {
		reservations = append(reservations, reservation)
	}
	if len(reservations) != 2 || reservations[0].ID != reservations[1].ID ||
		!reservations[0].WriteTS.Equal(reservations[1].WriteTS) {
		t.Fatalf("concurrent reservations = %+v, want one stable logical identity", reservations)
	}
	if got := len(db.ByKey); got != 1 {
		t.Fatalf("registry logical rows = %d, want 1", got)
	}

	other, err := first.Reserve(context.Background(), []*orm.Instrument{{
		Scope: "test", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(other) != 1 || other[0].ID == reservations[0].ID {
		t.Fatalf("different logical symbol reservation = %+v, want a distinct SID", other)
	}
}

func TestSIDRegistryAdoptPreservesPhysicalSID(t *testing.T) {
	db := ormtest.NewSIDRegistryFakeDB()
	registry := newSymbolSIDRegistryForDB(db)
	item := &orm.Instrument{ID: 41, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	reservation, err := registry.Adopt(context.Background(), item)
	if err != nil {
		t.Fatal(err)
	}
	if reservation.ID != item.ID {
		t.Fatalf("adopted SID = %d, want %d", reservation.ID, item.ID)
	}
	rows, err := registry.Reserve(context.Background(), []*orm.Instrument{{
		Scope: item.Scope, Kind: item.Kind, Symbol: item.Symbol,
	}})
	if err != nil || len(rows) != 1 || rows[0].ID != item.ID {
		t.Fatalf("reserved adopted symbol = (%+v, %v), want SID %d", rows, err, item.ID)
	}
}

// A re-scoped instrument (venue id -> listing MIC) keeps its sid: Adopt moves the registry row instead of
// failing on the unique sid, and the old identity is free for a new instrument.
func TestSIDRegistryAdoptRekeysRescopedInstrument(t *testing.T) {
	db := ormtest.NewSIDRegistryFakeDB()
	registry := newSymbolSIDRegistryForDB(db)
	ctx := context.Background()
	if _, err := registry.Adopt(ctx, &orm.Instrument{ID: 7, Scope: "alpaca", Asset: "stock", Kind: orm.KindSpot, Symbol: "AAPL"}); err != nil {
		t.Fatal(err)
	}
	moved, err := registry.Adopt(ctx, &orm.Instrument{ID: 7, Scope: "XNAS", Asset: "stock", Kind: orm.KindSpot, Symbol: "AAPL"})
	if err != nil || moved.ID != 7 {
		t.Fatalf("adopt re-scoped instrument = (%+v, %v), want sid 7", moved, err)
	}
	if _, ok := db.ByKey[orm.InstrumentKey("alpaca", "AAPL")]; ok || len(db.ByKey) != 1 {
		t.Fatalf("registry rows = %+v, want only XNAS:AAPL", db.ByKey)
	}
	fresh, err := registry.Reserve(ctx, []*orm.Instrument{{Scope: "alpaca", Asset: "stock", Kind: orm.KindSpot, Symbol: "AAPL"}})
	if err != nil || len(fresh) != 1 || fresh[0].ID == 7 {
		t.Fatalf("reserve of the freed identity = (%+v, %v), want a new sid", fresh, err)
	}
	// an identity that already has another sid is not overwritten
	if _, err := registry.Adopt(ctx, &orm.Instrument{ID: 7, Scope: "alpaca", Asset: "stock", Kind: orm.KindSpot, Symbol: "AAPL"}); err == nil {
		t.Fatal("expected adopting sid 7 into an identity owned by another sid to fail")
	}
}

func TestSIDRegistryRetriesAfterInitializationFailure(t *testing.T) {
	db := ormtest.NewSIDRegistryFakeDB()
	attempts := 0
	registry := &SymbolSIDRegistry{openFn: func(context.Context) (sidRegistryDB, func(), error) {
		attempts++
		if attempts == 1 {
			return nil, nil, fmt.Errorf("temporary registry outage")
		}
		return db, func() {}, nil
	}}

	if _, err := registry.database(context.Background()); err == nil {
		t.Fatal("first registry initialization unexpectedly succeeded")
	}
	got, err := registry.database(context.Background())
	if err != nil {
		t.Fatalf("second registry initialization failed: %v", err)
	}
	if got != db || attempts != 2 {
		t.Fatalf("registry retry = db %p, attempts %d; want %p, 2", got, attempts, db)
	}
}

func TestSIDAllocatorRejectsRegistrySwitchAfterLocalReservation(t *testing.T) {
	allocator := NewSIDAllocatorForNamespace("storage-switch")
	if got := allocator.reserveSID(orm.InstrumentKey("test", "BTC/USDT"), 1); got != 1 {
		t.Fatalf("local SID reservation = %d, want 1", got)
	}
	registry := newSymbolSIDRegistryForDB(ormtest.NewSIDRegistryFakeDB())
	if err := allocator.BindSIDRegistry(registry); err == nil {
		t.Fatal("allocator switched SID authority after local reservation")
	}
}
