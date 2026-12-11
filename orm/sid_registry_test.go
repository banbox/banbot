package orm

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// sidRegistryFakeDB is the instrument_sid_registry table: one row per (scope, symbol) with a unique sid, the
// write time and the payload of the first writer.
type sidRegistryFakeDB struct {
	mu    sync.Mutex
	next  int32
	byKey map[string]sidRegistryFakeRecord
	bySID map[int32]string
}

type sidRegistryFakeRecord struct {
	scope, symbol, payload string
	sid                    int32
	writeTS                time.Time
}

func newSIDRegistryFakeDB() *sidRegistryFakeDB {
	return &sidRegistryFakeDB{next: 1, byKey: make(map[string]sidRegistryFakeRecord), bySID: make(map[int32]string)}
}

func (db *sidRegistryFakeDB) Exec(_ context.Context, _ string, args ...interface{}) (pgconn.CommandTag, error) {
	if len(args) == 1 {
		if floor, ok := args[0].(int32); ok {
			db.mu.Lock()
			if floor >= db.next {
				db.next = floor + 1
			}
			db.mu.Unlock()
		}
	}
	if len(args) == 3 { // Adopt re-keys a sid that is registered under another identity
		scope, _ := args[0].(string)
		symbol, _ := args[1].(string)
		sid, _ := args[2].(int32)
		key := instrumentKey(scope, symbol)
		db.mu.Lock()
		defer db.mu.Unlock()
		oldKey := db.bySID[sid]
		if _, taken := db.byKey[key]; oldKey == "" || oldKey == key || taken {
			return pgconn.NewCommandTag("UPDATE 0"), nil
		}
		rec := db.byKey[oldKey]
		delete(db.byKey, oldKey)
		rec.scope, rec.symbol = scope, symbol
		db.byKey[key], db.bySID[sid] = rec, key
		return pgconn.NewCommandTag("UPDATE 1"), nil
	}
	return pgconn.NewCommandTag("CREATE 0"), nil
}

func (db *sidRegistryFakeDB) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	db.mu.Lock()
	defer db.mu.Unlock()
	if !strings.Contains(sql, "instrument_sid_registry") {
		return fakeRow{err: fmt.Errorf("unexpected SQL: %s", sql)}
	}
	scope, _ := args[0].(string)
	symbol, _ := args[1].(string)
	adopt := len(args) == 4 // Adopt passes the physical sid, Reserve lets the sequence assign one
	key := instrumentKey(scope, symbol)
	row := func(rec sidRegistryFakeRecord) pgx.Row {
		return fakeRow{vals: []any{rec.scope, rec.symbol, rec.sid, rec.writeTS, rec.payload}}
	}
	if existing, ok := db.byKey[key]; ok {
		// ON CONFLICT keeps the stored row; Adopt compares the returned sid itself
		return row(existing)
	}
	rec := sidRegistryFakeRecord{scope: scope, symbol: symbol,
		writeTS: time.Unix(1_700_000_000+int64(db.next), 0).UTC()}
	if adopt {
		rec.sid, _ = args[2].(int32)
		rec.payload, _ = args[3].(string)
	} else {
		rec.payload, _ = args[2].(string)
		rec.sid = db.next
		db.next++
	}
	if rec.sid <= 0 {
		return fakeRow{err: fmt.Errorf("invalid SID %d", rec.sid)}
	}
	if owner := db.bySID[rec.sid]; owner != "" && owner != key {
		return fakeRow{err: fmt.Errorf("SID %d already belongs to %s", rec.sid, owner)}
	}
	db.byKey[key] = rec
	db.bySID[rec.sid] = key
	return row(rec)
}

func TestSIDRegistryConcurrentLogicalReservationIsStable(t *testing.T) {
	db := newSIDRegistryFakeDB()
	first := newSymbolSIDRegistryForDB(db)
	second := newSymbolSIDRegistryForDB(db)
	arg := &Instrument{Scope: "test", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}

	results := make(chan SIDRegistryReservation, 2)
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for _, registry := range []*SymbolSIDRegistry{first, second} {
		registry := registry
		wg.Add(1)
		go func() {
			defer wg.Done()
			rows, err := registry.Reserve(context.Background(), []*Instrument{arg})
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
	if got := len(db.byKey); got != 1 {
		t.Fatalf("registry logical rows = %d, want 1", got)
	}

	other, err := first.Reserve(context.Background(), []*Instrument{{
		Scope: "test", Kind: KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(other) != 1 || other[0].ID == reservations[0].ID {
		t.Fatalf("different logical symbol reservation = %+v, want a distinct SID", other)
	}
}

func TestSIDRegistryAdoptPreservesPhysicalSID(t *testing.T) {
	db := newSIDRegistryFakeDB()
	registry := newSymbolSIDRegistryForDB(db)
	item := &Instrument{ID: 41, Scope: "test", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	reservation, err := registry.Adopt(context.Background(), item)
	if err != nil {
		t.Fatal(err)
	}
	if reservation.ID != item.ID {
		t.Fatalf("adopted SID = %d, want %d", reservation.ID, item.ID)
	}
	rows, err := registry.Reserve(context.Background(), []*Instrument{{
		Scope: item.Scope, Kind: item.Kind, Symbol: item.Symbol,
	}})
	if err != nil || len(rows) != 1 || rows[0].ID != item.ID {
		t.Fatalf("reserved adopted symbol = (%+v, %v), want SID %d", rows, err, item.ID)
	}
}

// A re-scoped instrument (venue id -> listing MIC) keeps its sid: Adopt moves the registry row instead of
// failing on the unique sid, and the old identity is free for a new instrument.
func TestSIDRegistryAdoptRekeysRescopedInstrument(t *testing.T) {
	db := newSIDRegistryFakeDB()
	registry := newSymbolSIDRegistryForDB(db)
	ctx := context.Background()
	if _, err := registry.Adopt(ctx, &Instrument{ID: 7, Scope: "alpaca", Asset: "stock", Kind: KindSpot, Symbol: "AAPL"}); err != nil {
		t.Fatal(err)
	}
	moved, err := registry.Adopt(ctx, &Instrument{ID: 7, Scope: "XNAS", Asset: "stock", Kind: KindSpot, Symbol: "AAPL"})
	if err != nil || moved.ID != 7 {
		t.Fatalf("adopt re-scoped instrument = (%+v, %v), want sid 7", moved, err)
	}
	if _, ok := db.byKey[instrumentKey("alpaca", "AAPL")]; ok || len(db.byKey) != 1 {
		t.Fatalf("registry rows = %+v, want only XNAS:AAPL", db.byKey)
	}
	fresh, err := registry.Reserve(ctx, []*Instrument{{Scope: "alpaca", Asset: "stock", Kind: KindSpot, Symbol: "AAPL"}})
	if err != nil || len(fresh) != 1 || fresh[0].ID == 7 {
		t.Fatalf("reserve of the freed identity = (%+v, %v), want a new sid", fresh, err)
	}
	// an identity that already has another sid is not overwritten
	if _, err := registry.Adopt(ctx, &Instrument{ID: 7, Scope: "alpaca", Asset: "stock", Kind: KindSpot, Symbol: "AAPL"}); err == nil {
		t.Fatal("expected adopting sid 7 into an identity owned by another sid to fail")
	}
}

func TestSIDRegistryRetriesAfterInitializationFailure(t *testing.T) {
	db := newSIDRegistryFakeDB()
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

func TestExplicitSIDAllocatorDoesNotReadLegacyRegistryConfig(t *testing.T) {
	previous := DefaultConfig().Database
	DefaultConfig().Database = &config.DatabaseConfig{SIDRegistryURL: "://invalid"}
	defer func() { DefaultConfig().Database = previous }()

	allocator := NewSIDAllocatorForStorage("explicit:"+t.Name(), t.TempDir())
	registry, err := allocator.configuredSIDRegistry()
	if err != nil {
		t.Fatalf("explicit allocator consulted legacy registry config: %v", err)
	}
	if registry != nil {
		t.Fatal("explicit allocator unexpectedly inherited a legacy SID registry")
	}
}

func TestSIDAllocatorRejectsRegistrySwitchAfterLocalReservation(t *testing.T) {
	allocator := NewSIDAllocatorForNamespace("storage-switch")
	if got := allocator.reserveSID(instrumentKey("test", "BTC/USDT"), 1); got != 1 {
		t.Fatalf("local SID reservation = %d, want 1", got)
	}
	registry := newSymbolSIDRegistryForDB(newSIDRegistryFakeDB())
	if err := allocator.BindSIDRegistry(registry); err == nil {
		t.Fatal("allocator switched SID authority after local reservation")
	}
}
