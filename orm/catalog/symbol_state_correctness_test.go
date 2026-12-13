package catalog

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
)

func TestQueriesSetAggRulesUpdatesExplicitStateOnly(t *testing.T) {
	for _, questDB := range []bool{false, true} {
		name := "postgres"
		if questDB {
			name = "questdb"
		}
		t.Run(name, func(t *testing.T) {
			storage := storagetest.TestStorage(t, questDB)
			defaultState := NewCatalog()

			const sid = int32(7)
			explicitState := testCatalogOnStorage(t, storage, "")
			explicitState.Cache(&orm.Instrument{
				ID: sid, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", AggRules: "old",
			})
			db := &ormtest.SetAggRulesDBStub{Item: &orm.Instrument{
				ID: sid, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", AggRules: "old",
			}}

			if err := On(storage.NewQueries(db)).WithCatalog(explicitState).SetAggRules(context.Background(), SetAggRulesParams{
				ID: sid, AggRules: `{"price":"mid"}`,
			}); err != nil {
				t.Fatalf("SetAggRules returned error: %v", err)
			}
			if got := explicitState.BySID(sid); got == nil || got.AggRules != `{"price":"mid"}` {
				t.Fatalf("explicit state was not updated: %+v", got)
			}
			if got := defaultState.BySID(sid); got != nil {
				t.Fatalf("default state was polluted: %+v", got)
			}
		})
	}
}

func TestCatalogCheckedCachePropagatesSIDConflict(t *testing.T) {
	state := NewCatalog()
	if err := state.CacheChecked(&orm.Instrument{
		ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
	}); err != nil {
		t.Fatal(err)
	}
	if err := state.CacheChecked(&orm.Instrument{
		ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT",
	}); err == nil || !strings.Contains(err.Error(), "already cached") {
		t.Fatalf("checked catalog conflict = %v, want propagated error", err)
	}
}

func TestConcurrentCatalogCacheReservationsAreExclusive(t *testing.T) {
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	const workers = 16
	start := make(chan struct{})
	results := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			state := NewCatalogWithAllocator(allocator)
			<-start
			results <- state.CacheChecked(&orm.Instrument{
				ID: int32(i + 1), Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
			})
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	successes := 0
	for err := range results {
		if err == nil {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("concurrent cache successes = %d, want 1", successes)
	}
	reserved := allocator.reservationSID(orm.InstrumentKey("test", "BTC/USDT"))
	if reserved <= 0 {
		t.Fatalf("shared logical reservation was not published: %d", reserved)
	}

	conflict := NewCatalogWithAllocator(allocator)
	if err := conflict.CacheChecked(&orm.Instrument{
		ID: reserved, Scope: "other", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT",
	}); err == nil {
		t.Fatal("cached SID was reused for another logical symbol")
	}
}

func TestUpdateSymbolBaseReservesSID(t *testing.T) {
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	state := NewCatalogWithAllocator(allocator)
	base := &orm.Instrument{ID: 7, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	next := base.Clone()
	next.ListMs, next.DelistMs = 10, 20
	if err := state.publish(next, base); err != nil {
		t.Fatal(err)
	}
	if got := state.BySID(base.ID); got == nil || got.ListMs != 10 || got.DelistMs != 20 {
		t.Fatalf("base symbol was not cached: %+v", got)
	}
	other := NewCatalogWithAllocator(allocator)
	if err := other.CacheChecked(&orm.Instrument{
		ID: 8, Scope: base.Scope, Kind: base.Kind, Symbol: base.Symbol,
	}); err == nil {
		t.Fatal("base symbol SID reservation was bypassed")
	}
}

func TestQueriesSetListMSUpdatesExplicitStateOnly(t *testing.T) {
	for _, questDB := range []bool{false, true} {
		name := "postgres"
		if questDB {
			name = "questdb"
		}
		t.Run(name, func(t *testing.T) {
			storage := storagetest.TestStorage(t, questDB)
			defaultState := NewCatalog()

			const sid = int32(7)
			explicitState := testCatalogOnStorage(t, storage, "")
			explicitState.Cache(&orm.Instrument{
				ID: sid, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
				ListMs: 10, DelistMs: 20,
			})
			db := &ormtest.SetAggRulesDBStub{Item: &orm.Instrument{
				ID: sid, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
				ListMs: 10, DelistMs: 20,
			}}

			if err := On(storage.NewQueries(db)).WithCatalog(explicitState).SetListMS(context.Background(), SetListMSParams{
				ID: sid, ListMs: 30, DelistMs: 40,
			}); err != nil {
				t.Fatalf("SetListMS returned error: %v", err)
			}
			if got := explicitState.BySID(sid); got == nil || got.ListMs != 30 || got.DelistMs != 40 {
				t.Fatalf("explicit state was not updated: %+v", got)
			}
			if got := defaultState.BySID(sid); got != nil {
				t.Fatalf("default state was polluted: %+v", got)
			}
		})
	}
}

func TestAddSymbolsAllocatesUniqueSIDsAcrossStates(t *testing.T) {
	oldDataDir := config.DataDir
	config.DataDir = t.TempDir()
	defer func() { config.DataDir = oldDataDir }()

	for _, questDB := range []bool{false, true} {
		name := "postgres"
		if questDB {
			name = "questdb"
		}
		t.Run(name, func(t *testing.T) {
			storage := storagetest.TestStorage(t, questDB)
			db := &ormtest.SidAllocDBStub{HideMax: true, QueryDelay: time.Millisecond, ExecDelay: time.Millisecond}
			allocator := NewSIDAllocatorForStorage("test:"+t.Name(), config.DataDir)

			const count = 16
			var wg sync.WaitGroup
			errs := make(chan error, count)
			for i := 0; i < count; i++ {
				i := i
				wg.Add(1)
				go func() {
					defer wg.Done()
					state := NewCatalogWithAllocator(allocator)
					if err := BindExSymbolRecoveryDir(state, config.DataDir); err != nil {
						errs <- err
						return
					}
					_, err := On(storage.NewQueries(db)).WithCatalog(state).AddInstruments(context.Background(), []*orm.Instrument{{
						Scope: "test", Kind: orm.KindSpot, Symbol: "PAIR-" + string(rune('A'+i)),
					}})
					if err != nil {
						errs <- err
					}
				}()
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Fatalf("AddSymbols returned error: %v", err)
			}

			db.Mu.Lock()
			defer db.Mu.Unlock()
			seen := make(map[int32]bool, len(db.Ids))
			for _, sid := range db.Ids {
				if seen[sid] {
					t.Fatalf("duplicate SID allocated: %d (all=%v)", sid, db.Ids)
				}
				seen[sid] = true
			}
			if len(db.Ids) != count {
				t.Fatalf("inserted SID count = %d, want %d", len(db.Ids), count)
			}
		})
	}
}

func TestMaxSIDQueryScanErrorsStopAllocation(t *testing.T) {
	for _, questDB := range []bool{false, true} {
		name := "postgres"
		if questDB {
			name = "questdb"
		}
		t.Run(name, func(t *testing.T) {
			storage := storagetest.TestStorage(t, questDB)
			state := NewCatalog()
			if err := BindExSymbolRecoveryDir(state, t.TempDir()); err != nil {
				t.Fatal(err)
			}
			db := &ormtest.SidAllocDBStub{MaxErr: errors.New("max scan failed")}
			_, err := On(storage.NewQueries(db)).WithCatalog(state).AddInstruments(context.Background(), []*orm.Instrument{{
				Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
			}})
			if err == nil || !strings.Contains(err.Error(), "max scan failed") {
				t.Fatalf("AddSymbols error = %v, want max scan failure", err)
			}
			if state.MaxSID() != 0 || state.Get("test", "BTC/USDT") != nil {
				t.Fatalf("failed max query assigned state: max=%d symbols=%v", state.MaxSID(), state.ListVenue(""))
			}
			db.Mu.Lock()
			inserted := len(db.Ids)
			db.Mu.Unlock()
			if inserted != 0 {
				t.Fatalf("failed max query inserted %d rows", inserted)
			}
		})
	}
}

// A catalog is not tied to one venue any more (the old state rejected "foreign" identities): one AddInstruments
// call stores instruments of several scopes, each with its own sid, on both backends.
func TestAddInstrumentsAcceptsSeveralScopes(t *testing.T) {
	for _, questDB := range []bool{false, true} {
		name := "postgres"
		if questDB {
			name = "questdb"
		}
		t.Run(name, func(t *testing.T) {
			state, db := newMemCatalog(t, questDB, "binance")
			n, err := On(state.Storage().NewQueries(db)).WithCatalog(state).AddInstruments(context.Background(), []*orm.Instrument{
				{Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
				{Scope: "okx", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"},
				{Scope: "XNAS", Asset: banexg.AssetStock, Kind: orm.KindSpot, Symbol: "AAPL", Base: "AAPL", Quote: "USD"},
			})
			if n != 3 || err != nil {
				t.Fatalf("AddInstruments = (%d, %v), want three stored instruments", n, err)
			}
			first, second, third := state.Get("binance", "BTC/USDT"), state.Get("okx", "ETH/USDT"), state.Get("XNAS", "AAPL")
			if first == nil || second == nil || third == nil || first.ID == second.ID || second.ID == third.ID || first.ID == third.ID {
				t.Fatalf("instruments of several scopes = %+v %+v %+v", first, second, third)
			}
			if db.InsWrites != 3 || state.SymbolCount() != 3 {
				t.Fatalf("writes=%d symbols=%d, want 3 and 3", db.InsWrites, state.SymbolCount())
			}
			markers, globErr := filepath.Glob(filepath.Join(state.recoveryRoot, "exsymbol-*.pending.json"))
			if globErr != nil || len(markers) != 0 {
				t.Fatalf("confirmed rows left a recovery marker: markers=%v err=%v", markers, globErr)
			}
		})
	}
}

func TestAddSymbolsPgCachesStoredConflictIdentity(t *testing.T) {
	storage := storagetest.TestStorage(t, false)

	stored := orm.Instrument{
		ID: 7, Scope: "test", Asset: banexg.AssetCrypto, Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
		Combined: true, ListMs: 11, DelistMs: 22, AggRules: `{"price":"last"}`,
	}
	db := &ormtest.SidAllocDBStub{
		MaxID:      7,
		Items:      map[int32]orm.Instrument{7: stored},
		Identities: map[string]int32{orm.InstrumentKey(stored.Scope, stored.Symbol): 7},
	}
	explicit := NewCatalog()
	defaultState := NewCatalog()

	if _, err := On(storage.NewQueries(db)).WithCatalog(explicit).AddInstruments(context.Background(), []*orm.Instrument{{
		Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
	}}); err != nil {
		t.Fatal(err)
	}
	got := explicit.Get("test", "BTC/USDT")
	if got == nil || !orm.SameInstrument(got, &stored) {
		t.Fatalf("explicit state cached %+v, want stored row %+v", got, stored)
	}
	if explicit.BySID(8) != nil {
		t.Fatal("conflict published invented SID 8")
	}
	if defaultState.SymbolCount() != 0 {
		t.Fatalf("default state was polluted: %v", defaultState.ListVenue(""))
	}
}

func TestAddSymbolsRejectsReservationCanonicalMetadataConflict(t *testing.T) {
	storage := storagetest.TestStorage(t, false)

	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	state := NewCatalogWithAllocatorForVenue(allocator, "test")
	old := &orm.Instrument{ID: 7, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", ListMs: 11}
	state.Cache(old)
	if got := allocator.reserveSID(orm.InstrumentKey(old.Scope, old.Symbol), old.ID); got != old.ID {
		t.Fatalf("initial reservation = %d, want %d", got, old.ID)
	}
	db := &ormtest.SidAllocDBStub{}

	n, err := On(storage.NewQueries(db)).WithCatalog(state).AddInstruments(context.Background(), []*orm.Instrument{{
		Scope: old.Scope, Kind: old.Kind, Symbol: old.Symbol, Base: old.Base, Quote: old.Quote, ListMs: 22,
	}})
	if n != 0 || err == nil || !strings.Contains(err.Error(), "canonical metadata") {
		t.Fatalf("AddSymbols = (%d, %v), want canonical metadata conflict", n, err)
	}
	if got := state.BySID(old.ID); got == nil || got.ListMs != old.ListMs {
		t.Fatalf("canonical metadata was overwritten: %+v", got)
	}
	db.Mu.Lock()
	defer db.Mu.Unlock()
	if len(db.Ids) != 0 {
		t.Fatalf("metadata conflict inserted %d rows", len(db.Ids))
	}
}

func TestSharedAllocatorResetDoesNotReuseSID(t *testing.T) {
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	first := NewCatalogWithAllocator(allocator)
	second := NewCatalogWithAllocator(allocator)
	if got := first.NextSID(); got != 1 {
		t.Fatalf("first SID = %d, want 1", got)
	}
	first.Reset()
	second.Reset()
	if got := second.NextSID(); got != 2 {
		t.Fatalf("SID after shared reset = %d, want 2", got)
	}
	if got := first.NextSID(); got != 3 {
		t.Fatalf("SID after peer allocation = %d, want 3", got)
	}
}

func TestSetExSymbolsFencesSharedAllocator(t *testing.T) {
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	state := NewCatalogWithAllocator(allocator)
	if err := state.SetInstruments([]*orm.Instrument{{
		ID: 41, Scope: "test", Kind: orm.KindSpot, Symbol: "FROZEN/USDT", Base: "FROZEN", Quote: "USDT",
	}}); err != nil {
		t.Fatal(err)
	}
	if got := state.NextSID(); got != 42 {
		t.Fatalf("SID after frozen catalog = %d, want 42", got)
	}
	state.Reset()
	if got := state.NextSID(); got != 43 {
		t.Fatalf("SID after frozen catalog reset = %d, want 43", got)
	}
}

func TestSetExSymbolsKeepsLogicalSIDAcrossReplacement(t *testing.T) {
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	state := NewCatalogWithAllocator(allocator)
	original := &orm.Instrument{ID: 11, Scope: "test", Kind: orm.KindSpot, Symbol: "OLD/USDT", Base: "OLD", Quote: "USDT"}
	if err := state.SetInstruments([]*orm.Instrument{original}); err != nil {
		t.Fatal(err)
	}

	updated := &orm.Instrument{ID: original.ID, Scope: original.Scope, Kind: original.Kind,
		Symbol: original.Symbol, ListMs: 123_000}
	if err := state.SetInstruments([]*orm.Instrument{updated}); err != nil {
		t.Fatalf("same logical symbol replacement returned error: %v", err)
	}
	if got := state.Get(original.Scope, original.Symbol); got == nil || got.ID != original.ID || got.ListMs != updated.ListMs {
		t.Fatalf("same logical symbol replacement = %+v, want sid %d with updated metadata", got, original.ID)
	}

	foreign := &orm.Instrument{ID: original.ID, Scope: original.Scope, Kind: original.Kind, Symbol: "NEW/USDT", Base: "NEW", Quote: "USDT"}
	if err := state.SetInstruments([]*orm.Instrument{foreign}); err == nil || !strings.Contains(err.Error(), "already reserved for logical symbol") {
		t.Fatalf("cross-logical SID replacement error = %v, want reservation conflict", err)
	}
	if got := state.BySID(original.ID); got == nil || got.Symbol != original.Symbol || got.ListMs != updated.ListMs {
		t.Fatalf("failed cross-logical replacement changed catalog: %+v", got)
	}
	if got := state.Get(foreign.Scope, foreign.Symbol); got != nil {
		t.Fatalf("failed cross-logical replacement published foreign symbol: %+v", got)
	}
}

// A frozen catalog holds one sid per identity; a second physical row of an identity can still be cached, and
// every physical SID stays fenced for that identity.
func TestCatalogCacheFencesEveryPhysicalSID(t *testing.T) {
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	state := NewCatalogWithAllocator(allocator)
	items := []*orm.Instrument{
		{ID: 11, Scope: "test", Kind: orm.KindSpot, Symbol: "PAIR/USDT", Base: "PAIR", Quote: "USDT"},
		{ID: 12, Scope: "test", Kind: orm.KindSpot, Symbol: "PAIR/USDT", Base: "PAIR", Quote: "USDT"},
	}
	if err := state.SetInstruments(items[:1]); err != nil {
		t.Fatal(err)
	}
	if err := state.CacheChecked(items[1]); err != nil {
		t.Fatal(err)
	}
	other := NewCatalogWithAllocator(allocator)
	if err := other.CacheChecked(&orm.Instrument{
		ID: 11, Scope: "test", Kind: orm.KindSpot, Symbol: "OTHER/USDT", Base: "OTHER", Quote: "USDT",
	}); err == nil || !strings.Contains(err.Error(), "already reserved") {
		t.Fatalf("physical SID 11 was not fenced: %v", err)
	}
	if err := other.CacheChecked(&orm.Instrument{
		ID: 12, Scope: "test", Kind: orm.KindSpot, Symbol: "OTHER/USDT", Base: "OTHER", Quote: "USDT",
	}); err == nil || !strings.Contains(err.Error(), "already reserved") {
		t.Fatalf("physical SID 12 was not fenced: %v", err)
	}
}

func TestSharedAllocatorFollowsCachedAndObservedSIDs(t *testing.T) {
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	catalog := NewCatalogWithAllocator(allocator)
	sibling := NewCatalogWithAllocator(allocator)

	catalog.Cache(&orm.Instrument{
		ID: 41, Scope: "test", Kind: orm.KindSpot, Symbol: "CACHED/USDT", Base: "CACHED", Quote: "USDT",
	})
	if got := sibling.NextSID(); got != 42 {
		t.Fatalf("SID after cached catalog = %d, want 42", got)
	}

	catalog.ObserveSID(60)
	if got := sibling.NextSID(); got != 61 {
		t.Fatalf("SID after observed catalog = %d, want 61", got)
	}

	catalog.SetMaxSID(80)
	if got := sibling.NextSID(); got != 81 {
		t.Fatalf("SID after explicitly set catalog max = %d, want 81", got)
	}
}

func TestSharedAllocatorReservesLogicalIdentity(t *testing.T) {
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	const count = 12
	ids := make(chan int32, count)
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			state := NewCatalogWithAllocator(allocator)
			unlock := allocator.LockEnsure()
			defer unlock()
			target := &orm.Instrument{Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
			resolved, err := ResolveEnsuredSymbolLocked(allocator, state, target)
			if err != nil {
				t.Errorf("initial symbol resolution failed: %v", err)
				return
			}
			if resolved == nil {
				// The test already holds ensureMu so resolution, allocation, and
				// publication remain one atomic identity operation.
				target.ID = nextSymbolSID(allocator, state)
				if err := state.cacheExSymbolChecked(target); err != nil {
					t.Errorf("cache resolved symbol failed: %v", err)
					return
				}
				allocator.reserveSID(orm.InstrumentKey(target.Scope, target.Symbol), target.ID)
			}
			if _, err := ResolveEnsuredSymbolLocked(allocator, state, target); err != nil {
				t.Errorf("final symbol resolution failed: %v", err)
				return
			}
			ids <- target.ID
		}()
	}
	wg.Wait()
	close(ids)
	for id := range ids {
		if id != 1 {
			t.Fatalf("reserved identity SID = %d, want 1", id)
		}
	}
}

func TestSharedAllocatorNextSIDIsAtomicAcrossStates(t *testing.T) {
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	const workers = 32
	ids := make(chan int32, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ids <- NewCatalogWithAllocator(allocator).NextSID()
		}()
	}
	wg.Wait()
	close(ids)

	seen := make(map[int32]bool, workers)
	for id := range ids {
		if id <= 0 || seen[id] {
			t.Fatalf("shared allocator returned duplicate/invalid SID %d (seen=%v)", id, seen)
		}
		seen[id] = true
	}
	if len(seen) != workers || allocator.max.Load() != workers {
		t.Fatalf("shared allocator SIDs = %v, max=%d; want %d unique SIDs", seen, allocator.max.Load(), workers)
	}
}

func TestAddSymbolsReusesSharedReservationBeforeHiddenWalRow(t *testing.T) {
	storage := storagetest.TestStorage(t, true, storagetest.WithScriptedPoll(1))
	dataDir := t.TempDir()

	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), dataDir)
	first := NewCatalogWithAllocator(allocator)
	second := NewCatalogWithAllocator(allocator)
	if err := BindExSymbolRecoveryDir(first, dataDir); err != nil {
		t.Fatal(err)
	}
	if err := BindExSymbolRecoveryDir(second, dataDir); err != nil {
		t.Fatal(err)
	}
	db := &ormtest.SidAllocDBStub{HideMax: true}
	arg := []*orm.Instrument{{Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}}
	if n, err := On(storage.NewQueries(db)).WithCatalog(first).AddInstruments(context.Background(), arg); err != nil || n != 1 {
		t.Fatalf("first AddSymbols = (%d, %v)", n, err)
	}
	if n, err := On(storage.NewQueries(db)).WithCatalog(second).AddInstruments(context.Background(), arg); err != nil || n != 1 {
		t.Fatalf("second AddSymbols = (%d, %v)", n, err)
	}
	db.Mu.Lock()
	ids := append([]int32(nil), db.Ids...)
	db.Mu.Unlock()
	if len(ids) != 1 || ids[0] != 1 {
		t.Fatalf("hidden WAL identity was inserted twice: ids=%v", ids)
	}
	if got := second.Get("test", "BTC/USDT"); got == nil || got.ID != 1 {
		t.Fatalf("second state did not reuse reservation: %+v", got)
	}
}

func TestConcurrentAddSymbolsSameIdentityUsesOneSharedSID(t *testing.T) {
	storage := storagetest.TestStorage(t, true)

	dataDir := t.TempDir()
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), dataDir)
	db := &ormtest.SidAllocDBStub{HideMax: true, QueryDelay: time.Millisecond, ExecDelay: time.Millisecond}
	arg := []*orm.Instrument{{Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}}

	const workers = 16
	start := make(chan struct{})
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			state := NewCatalogWithAllocator(allocator)
			if err := BindExSymbolRecoveryDir(state, dataDir); err != nil {
				errs <- err
				return
			}
			<-start
			if n, err := On(storage.NewQueries(db)).WithCatalog(state).AddInstruments(context.Background(), arg); err != nil || n != 1 {
				errs <- fmt.Errorf("AddSymbols = (%d, %v)", n, err)
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	db.Mu.Lock()
	ids := append([]int32(nil), db.Ids...)
	db.Mu.Unlock()
	if len(ids) != 1 || ids[0] != 1 {
		t.Fatalf("concurrent identity was assigned more than once: ids=%v", ids)
	}
	if got := allocator.reservationSID(orm.InstrumentKey("test", "BTC/USDT")); got != 1 {
		t.Fatalf("shared identity reservation = %d, want 1", got)
	}
}

func TestAddSymbolsSameIdentityAcrossRecoveryRootsReusesSharedSID(t *testing.T) {
	storage := storagetest.TestStorage(t, true)

	reservationDir := t.TempDir()
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), reservationDir)
	first := NewCatalogWithAllocatorForVenue(allocator, "test")
	second := NewCatalogWithAllocatorForVenue(allocator, "test")
	firstDir := t.TempDir()
	secondDir := t.TempDir()
	if err := BindExSymbolRecoveryDir(first, firstDir); err != nil {
		t.Fatal(err)
	}
	if err := BindExSymbolRecoveryDir(second, secondDir); err != nil {
		t.Fatal(err)
	}

	db := &ormtest.SidAllocDBStub{HideMax: true}
	arg := []*orm.Instrument{{Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}}
	if n, err := On(storage.NewQueries(db)).WithCatalog(first).AddInstruments(context.Background(), arg); err != nil || n != 1 {
		t.Fatalf("first root AddSymbols = (%d, %v), want one symbol", n, err)
	}
	if n, err := On(storage.NewQueries(db)).WithCatalog(second).AddInstruments(context.Background(), arg); err != nil || n != 1 {
		t.Fatalf("second root AddSymbols = (%d, %v), want one reused symbol", n, err)
	}

	db.Mu.Lock()
	ids := append([]int32(nil), db.Ids...)
	db.Mu.Unlock()
	if len(ids) != 1 || ids[0] != 1 {
		t.Fatalf("same logical symbol crossed roots with duplicate SID insert: ids=%v", ids)
	}
	if got := second.Get("test", "BTC/USDT"); got == nil || got.ID != 1 {
		t.Fatalf("second root did not reuse shared SID: %+v", got)
	}
}
