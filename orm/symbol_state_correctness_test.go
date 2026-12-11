package orm

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestQueriesSetAggRulesUpdatesExplicitStateOnly(t *testing.T) {
	installMetadataVersionTestRoot(t)
	oldQuestDB := IsQuestDB
	defer func() { IsQuestDB = oldQuestDB }()

	for _, questDB := range []bool{false, true} {
		name := "postgres"
		if questDB {
			name = "questdb"
		}
		t.Run(name, func(t *testing.T) {
			IsQuestDB = questDB
			defaultState := NewCatalog()

			const sid = int32(7)
			explicitState := NewCatalog()
			explicitState.Cache(&Instrument{
				ID: sid, Scope: "binance", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", AggRules: "old",
			})
			db := &setAggRulesDBStub{item: &Instrument{
				ID: sid, Scope: "binance", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", AggRules: "old",
			}}

			if err := New(db).WithCatalog(explicitState).SetAggRules(context.Background(), SetAggRulesParams{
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
	if err := state.CacheChecked(&Instrument{
		ID: 7, Scope: "binance", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
	}); err != nil {
		t.Fatal(err)
	}
	if err := state.CacheChecked(&Instrument{
		ID: 7, Scope: "binance", Kind: KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT",
	}); err == nil || !strings.Contains(err.Error(), "already cached") {
		t.Fatalf("checked catalog conflict = %v, want propagated error", err)
	}
}

func TestConcurrentCatalogCacheReservationsAreExclusive(t *testing.T) {
	allocator := NewSIDAllocator()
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
			results <- state.CacheChecked(&Instrument{
				ID: int32(i + 1), Scope: "test", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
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
	reserved := allocator.reservationSID(instrumentKey("test", "BTC/USDT"))
	if reserved <= 0 {
		t.Fatalf("shared logical reservation was not published: %d", reserved)
	}

	conflict := NewCatalogWithAllocator(allocator)
	if err := conflict.CacheChecked(&Instrument{
		ID: reserved, Scope: "other", Kind: KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT",
	}); err == nil {
		t.Fatal("cached SID was reused for another logical symbol")
	}
}

func TestUpdateSymbolBaseReservesSID(t *testing.T) {
	allocator := NewSIDAllocator()
	state := NewCatalogWithAllocator(allocator)
	base := &Instrument{ID: 7, Scope: "test", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	next := base.Clone()
	next.ListMs, next.DelistMs = 10, 20
	if err := state.publish(next, base); err != nil {
		t.Fatal(err)
	}
	if got := state.BySID(base.ID); got == nil || got.ListMs != 10 || got.DelistMs != 20 {
		t.Fatalf("base symbol was not cached: %+v", got)
	}
	other := NewCatalogWithAllocator(allocator)
	if err := other.CacheChecked(&Instrument{
		ID: 8, Scope: base.Scope, Kind: base.Kind, Symbol: base.Symbol,
	}); err == nil {
		t.Fatal("base symbol SID reservation was bypassed")
	}
}

func TestQueriesSetListMSUpdatesExplicitStateOnly(t *testing.T) {
	installMetadataVersionTestRoot(t)
	oldQuestDB := IsQuestDB
	defer func() { IsQuestDB = oldQuestDB }()

	for _, questDB := range []bool{false, true} {
		name := "postgres"
		if questDB {
			name = "questdb"
		}
		t.Run(name, func(t *testing.T) {
			IsQuestDB = questDB
			defaultState := NewCatalog()

			const sid = int32(7)
			explicitState := NewCatalog()
			explicitState.Cache(&Instrument{
				ID: sid, Scope: "binance", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
				ListMs: 10, DelistMs: 20,
			})
			db := &setAggRulesDBStub{item: &Instrument{
				ID: sid, Scope: "binance", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
				ListMs: 10, DelistMs: 20,
			}}

			if err := New(db).WithCatalog(explicitState).SetListMS(context.Background(), SetListMSParams{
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
	oldQuestDB := IsQuestDB
	oldDataDir := config.DataDir
	config.DataDir = t.TempDir()
	defer func() {
		IsQuestDB = oldQuestDB
		config.DataDir = oldDataDir
	}()

	for _, questDB := range []bool{false, true} {
		name := "postgres"
		if questDB {
			name = "questdb"
		}
		t.Run(name, func(t *testing.T) {
			IsQuestDB = questDB
			db := &sidAllocDBStub{hideMax: true, queryDelay: time.Millisecond, execDelay: time.Millisecond}
			allocator := NewSIDAllocator()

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
					_, err := New(db).WithCatalog(state).AddInstruments(context.Background(), []*Instrument{{
						Scope: "test", Kind: KindSpot, Symbol: "PAIR-" + string(rune('A'+i)),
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

			db.mu.Lock()
			defer db.mu.Unlock()
			seen := make(map[int32]bool, len(db.ids))
			for _, sid := range db.ids {
				if seen[sid] {
					t.Fatalf("duplicate SID allocated: %d (all=%v)", sid, db.ids)
				}
				seen[sid] = true
			}
			if len(db.ids) != count {
				t.Fatalf("inserted SID count = %d, want %d", len(db.ids), count)
			}
		})
	}
}

func TestMaxSIDQueryScanErrorsStopAllocation(t *testing.T) {
	oldQuestDB := IsQuestDB
	defer func() { IsQuestDB = oldQuestDB }()

	for _, questDB := range []bool{false, true} {
		name := "postgres"
		if questDB {
			name = "questdb"
		}
		t.Run(name, func(t *testing.T) {
			IsQuestDB = questDB
			state := NewCatalog()
			if err := BindExSymbolRecoveryDir(state, t.TempDir()); err != nil {
				t.Fatal(err)
			}
			db := &sidAllocDBStub{maxErr: errors.New("max scan failed")}
			_, err := New(db).WithCatalog(state).AddInstruments(context.Background(), []*Instrument{{
				Scope: "test", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
			}})
			if err == nil || !strings.Contains(err.Error(), "max scan failed") {
				t.Fatalf("AddSymbols error = %v, want max scan failure", err)
			}
			if state.MaxSID() != 0 || state.Get("test", "BTC/USDT") != nil {
				t.Fatalf("failed max query assigned state: max=%d symbols=%v", state.MaxSID(), state.ListVenue(""))
			}
			db.mu.Lock()
			inserted := len(db.ids)
			db.mu.Unlock()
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
			n, err := New(db).WithCatalog(state).AddInstruments(context.Background(), []*Instrument{
				{Scope: "binance", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
				{Scope: "okx", Kind: KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"},
				{Scope: "XNAS", Asset: banexg.AssetStock, Kind: KindSpot, Symbol: "AAPL", Base: "AAPL", Quote: "USD"},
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
	oldQuestDB := IsQuestDB
	IsQuestDB = false
	defer func() { IsQuestDB = oldQuestDB }()

	stored := Instrument{
		ID: 7, Scope: "test", Asset: banexg.AssetCrypto, Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
		Combined: true, ListMs: 11, DelistMs: 22, AggRules: `{"price":"last"}`,
	}
	db := &sidAllocDBStub{
		maxID:      7,
		items:      map[int32]Instrument{7: stored},
		identities: map[string]int32{instrumentKey(stored.Scope, stored.Symbol): 7},
	}
	explicit := NewCatalog()
	defaultState := NewCatalog()

	if _, err := New(db).WithCatalog(explicit).AddInstruments(context.Background(), []*Instrument{{
		Scope: "test", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
	}}); err != nil {
		t.Fatal(err)
	}
	got := explicit.Get("test", "BTC/USDT")
	if got == nil || !sameInstrument(got, &stored) {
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
	oldQuestDB := IsQuestDB
	IsQuestDB = false
	t.Cleanup(func() { IsQuestDB = oldQuestDB })

	allocator := NewSIDAllocator()
	state := NewCatalogWithAllocatorForVenue(allocator, "test")
	old := &Instrument{ID: 7, Scope: "test", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", ListMs: 11}
	state.Cache(old)
	if got := allocator.reserveSID(instrumentKey(old.Scope, old.Symbol), old.ID); got != old.ID {
		t.Fatalf("initial reservation = %d, want %d", got, old.ID)
	}
	db := &sidAllocDBStub{}

	n, err := New(db).WithCatalog(state).AddInstruments(context.Background(), []*Instrument{{
		Scope: old.Scope, Kind: old.Kind, Symbol: old.Symbol, Base: old.Base, Quote: old.Quote, ListMs: 22,
	}})
	if n != 0 || err == nil || !strings.Contains(err.Error(), "canonical metadata") {
		t.Fatalf("AddSymbols = (%d, %v), want canonical metadata conflict", n, err)
	}
	if got := state.BySID(old.ID); got == nil || got.ListMs != old.ListMs {
		t.Fatalf("canonical metadata was overwritten: %+v", got)
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if len(db.ids) != 0 {
		t.Fatalf("metadata conflict inserted %d rows", len(db.ids))
	}
}

func TestSharedAllocatorResetDoesNotReuseSID(t *testing.T) {
	allocator := NewSIDAllocator()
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
	allocator := NewSIDAllocator()
	state := NewCatalogWithAllocator(allocator)
	if err := state.SetInstruments([]*Instrument{{
		ID: 41, Scope: "test", Kind: KindSpot, Symbol: "FROZEN/USDT", Base: "FROZEN", Quote: "USDT",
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
	allocator := NewSIDAllocator()
	state := NewCatalogWithAllocator(allocator)
	original := &Instrument{ID: 11, Scope: "test", Kind: KindSpot, Symbol: "OLD/USDT", Base: "OLD", Quote: "USDT"}
	if err := state.SetInstruments([]*Instrument{original}); err != nil {
		t.Fatal(err)
	}

	updated := &Instrument{ID: original.ID, Scope: original.Scope, Kind: original.Kind,
		Symbol: original.Symbol, ListMs: 123_000}
	if err := state.SetInstruments([]*Instrument{updated}); err != nil {
		t.Fatalf("same logical symbol replacement returned error: %v", err)
	}
	if got := state.Get(original.Scope, original.Symbol); got == nil || got.ID != original.ID || got.ListMs != updated.ListMs {
		t.Fatalf("same logical symbol replacement = %+v, want sid %d with updated metadata", got, original.ID)
	}

	foreign := &Instrument{ID: original.ID, Scope: original.Scope, Kind: original.Kind, Symbol: "NEW/USDT", Base: "NEW", Quote: "USDT"}
	if err := state.SetInstruments([]*Instrument{foreign}); err == nil || !strings.Contains(err.Error(), "already reserved for logical symbol") {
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
	allocator := NewSIDAllocator()
	state := NewCatalogWithAllocator(allocator)
	items := []*Instrument{
		{ID: 11, Scope: "test", Kind: KindSpot, Symbol: "PAIR/USDT", Base: "PAIR", Quote: "USDT"},
		{ID: 12, Scope: "test", Kind: KindSpot, Symbol: "PAIR/USDT", Base: "PAIR", Quote: "USDT"},
	}
	if err := state.SetInstruments(items[:1]); err != nil {
		t.Fatal(err)
	}
	if err := state.CacheChecked(items[1]); err != nil {
		t.Fatal(err)
	}
	other := NewCatalogWithAllocator(allocator)
	if err := other.CacheChecked(&Instrument{
		ID: 11, Scope: "test", Kind: KindSpot, Symbol: "OTHER/USDT", Base: "OTHER", Quote: "USDT",
	}); err == nil || !strings.Contains(err.Error(), "already reserved") {
		t.Fatalf("physical SID 11 was not fenced: %v", err)
	}
	if err := other.CacheChecked(&Instrument{
		ID: 12, Scope: "test", Kind: KindSpot, Symbol: "OTHER/USDT", Base: "OTHER", Quote: "USDT",
	}); err == nil || !strings.Contains(err.Error(), "already reserved") {
		t.Fatalf("physical SID 12 was not fenced: %v", err)
	}
}

func TestSharedAllocatorFollowsCachedAndObservedSIDs(t *testing.T) {
	allocator := NewSIDAllocator()
	catalog := NewCatalogWithAllocator(allocator)
	sibling := NewCatalogWithAllocator(allocator)

	catalog.Cache(&Instrument{
		ID: 41, Scope: "test", Kind: KindSpot, Symbol: "CACHED/USDT", Base: "CACHED", Quote: "USDT",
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
	allocator := NewSIDAllocator()
	const count = 12
	ids := make(chan int32, count)
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			state := NewCatalogWithAllocator(allocator)
			unlock := allocator.lockEnsure()
			defer unlock()
			target := &Instrument{Scope: "test", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
			resolved, err := resolveEnsuredSymbolLocked(allocator, state, target)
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
				allocator.reserveSID(instrumentKey(target.Scope, target.Symbol), target.ID)
			}
			if _, err := resolveEnsuredSymbolLocked(allocator, state, target); err != nil {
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
	allocator := NewSIDAllocator()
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
	oldQuest, oldDataDir := IsQuestDB, config.DataDir
	IsQuestDB = true
	installQuestWaitScript(t, 1)
	dataDir := t.TempDir()
	config.DataDir = dataDir
	t.Cleanup(func() {
		IsQuestDB = oldQuest
		config.DataDir = oldDataDir
	})

	allocator := NewSIDAllocator()
	first := NewCatalogWithAllocator(allocator)
	second := NewCatalogWithAllocator(allocator)
	if err := BindExSymbolRecoveryDir(first, dataDir); err != nil {
		t.Fatal(err)
	}
	if err := BindExSymbolRecoveryDir(second, dataDir); err != nil {
		t.Fatal(err)
	}
	db := &sidAllocDBStub{hideMax: true}
	arg := []*Instrument{{Scope: "test", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}}
	if n, err := New(db).WithCatalog(first).AddInstruments(context.Background(), arg); err != nil || n != 1 {
		t.Fatalf("first AddSymbols = (%d, %v)", n, err)
	}
	if n, err := New(db).WithCatalog(second).AddInstruments(context.Background(), arg); err != nil || n != 1 {
		t.Fatalf("second AddSymbols = (%d, %v)", n, err)
	}
	db.mu.Lock()
	ids := append([]int32(nil), db.ids...)
	db.mu.Unlock()
	if len(ids) != 1 || ids[0] != 1 {
		t.Fatalf("hidden WAL identity was inserted twice: ids=%v", ids)
	}
	if got := second.Get("test", "BTC/USDT"); got == nil || got.ID != 1 {
		t.Fatalf("second state did not reuse reservation: %+v", got)
	}
}

func TestConcurrentAddSymbolsSameIdentityUsesOneSharedSID(t *testing.T) {
	oldQuest := IsQuestDB
	IsQuestDB = true
	t.Cleanup(func() { IsQuestDB = oldQuest })

	dataDir := t.TempDir()
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), dataDir)
	db := &sidAllocDBStub{hideMax: true, queryDelay: time.Millisecond, execDelay: time.Millisecond}
	arg := []*Instrument{{Scope: "test", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}}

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
			if n, err := New(db).WithCatalog(state).AddInstruments(context.Background(), arg); err != nil || n != 1 {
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

	db.mu.Lock()
	ids := append([]int32(nil), db.ids...)
	db.mu.Unlock()
	if len(ids) != 1 || ids[0] != 1 {
		t.Fatalf("concurrent identity was assigned more than once: ids=%v", ids)
	}
	if got := allocator.reservationSID(instrumentKey("test", "BTC/USDT")); got != 1 {
		t.Fatalf("shared identity reservation = %d, want 1", got)
	}
}

func TestAddSymbolsSameIdentityAcrossRecoveryRootsReusesSharedSID(t *testing.T) {
	oldQuest := IsQuestDB
	IsQuestDB = true
	t.Cleanup(func() { IsQuestDB = oldQuest })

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

	db := &sidAllocDBStub{hideMax: true}
	arg := []*Instrument{{Scope: "test", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}}
	if n, err := New(db).WithCatalog(first).AddInstruments(context.Background(), arg); err != nil || n != 1 {
		t.Fatalf("first root AddSymbols = (%d, %v), want one symbol", n, err)
	}
	if n, err := New(db).WithCatalog(second).AddInstruments(context.Background(), arg); err != nil || n != 1 {
		t.Fatalf("second root AddSymbols = (%d, %v), want one reused symbol", n, err)
	}

	db.mu.Lock()
	ids := append([]int32(nil), db.ids...)
	db.mu.Unlock()
	if len(ids) != 1 || ids[0] != 1 {
		t.Fatalf("same logical symbol crossed roots with duplicate SID insert: ids=%v", ids)
	}
	if got := second.Get("test", "BTC/USDT"); got == nil || got.ID != 1 {
		t.Fatalf("second root did not reuse shared SID: %+v", got)
	}
}

func TestExchangeDependentEntriesRejectNil(t *testing.T) {
	checks := []struct {
		name string
		call func() *errs.Error
	}{
		{name: "nil SymbolState.GetExSymbol", call: func() *errs.Error {
			_, err := (*Catalog)(nil).ResolveExchange(nil, "BTC/USDT")
			return err
		}},
		{name: "SymbolState.GetExSymbol", call: func() *errs.Error { _, err := NewCatalog().ResolveExchange(nil, "BTC/USDT"); return err }},
		{name: "InitListDatesWithExchange", call: func() *errs.Error { return InitListDatesWithExchange(NewCatalog(), nil) }},
	}
	for _, check := range checks {
		t.Run(check.name, func(t *testing.T) {
			err := check.call()
			if err == nil || err.Code != core.ErrBadConfig {
				t.Fatalf("error = %v, want ErrBadConfig", err)
			}
		})
	}
}

func TestEnsureListDatesKeepsCallerInputInSyncWithState(t *testing.T) {
	oldQuestDB := IsQuestDB
	oldBacktest := core.BackTestMode
	oldNoDownload := DefaultConfig().BTNoKlineDownload
	oldNetDisable := core.NetDisable
	IsQuestDB = false
	core.BackTestMode = false
	DefaultConfig().BTNoKlineDownload = false
	core.NetDisable = false
	t.Cleanup(func() {
		IsQuestDB = oldQuestDB
		core.BackTestMode = oldBacktest
		DefaultConfig().BTNoKlineDownload = oldNoDownload
		core.NetDisable = oldNetDisable
	})

	state := NewCatalog()
	defaultState := NewCatalog()

	input := &Instrument{ID: 11, Scope: "test", Kind: KindSpot, Symbol: "TEST/USDT", Base: "TEST", Quote: "USDT"}
	state.Cache(input)
	defaultState.Cache(&Instrument{ID: 12, Scope: "test", Kind: KindSpot, Symbol: "DEFAULT/USDT", Base: "DEFAULT", Quote: "USDT"})
	exchange := &listDateExchange{
		info: &banexg.ExgInfo{ID: input.Scope, MarketType: banexg.MarketSpot},
	}
	query := New(&setAggRulesDBStub{item: input}).WithCatalog(state)
	inputs := map[int32]*Instrument{input.ID: input}
	if err := query.EnsureListDates(exchange, inputs, nil); err != nil {
		t.Fatal(err)
	}
	if input.ListMs != 0 {
		t.Fatalf("caller input was mutated: %+v", input)
	}
	if got := state.BySID(input.ID); got == nil || got.ListMs != 123_000 {
		t.Fatalf("state ListMs = %+v, want 123000", got)
	}
	if got := inputs[input.ID]; got == nil || got.ListMs != 123_000 || got == input {
		t.Fatalf("query input map was not refreshed with a new snapshot: %+v", got)
	}
	if got := defaultState.BySID(input.ID); got != nil {
		t.Fatalf("default state was updated by explicit query: %+v", got)
	}
	if got := defaultState.BySID(12); got == nil || got.ListMs != 0 {
		t.Fatalf("default state changed unexpectedly: %+v", got)
	}
}

func TestEnsureListDatesSeparatesDefaultAndExplicitStates(t *testing.T) {
	oldQuestDB := IsQuestDB
	oldBacktest := core.BackTestMode
	oldNoDownload := DefaultConfig().BTNoKlineDownload
	oldNetDisable := core.NetDisable
	IsQuestDB = false
	core.BackTestMode = false
	DefaultConfig().BTNoKlineDownload = false
	core.NetDisable = false
	t.Cleanup(func() {
		IsQuestDB = oldQuestDB
		core.BackTestMode = oldBacktest
		DefaultConfig().BTNoKlineDownload = oldNoDownload
		core.NetDisable = oldNetDisable
	})

	const sid = int32(11)
	defaultState := NewCatalog()
	explicitState := NewCatalog()
	explicitInput := &Instrument{ID: sid, Scope: "test", Kind: KindSpot, Symbol: "EXPLICIT/USDT", Base: "EXPLICIT", Quote: "USDT"}
	defaultInput := &Instrument{ID: sid, Scope: "test", Kind: KindSpot, Symbol: "DEFAULT/USDT", Base: "DEFAULT", Quote: "USDT"}
	explicitState.Cache(explicitInput)
	defaultState.Cache(defaultInput)
	explicitBefore := explicitState.BySID(sid)
	defaultBefore := defaultState.BySID(sid)
	explicitMap := map[int32]*Instrument{sid: explicitInput}
	defaultMap := map[int32]*Instrument{sid: defaultInput}
	exchange := &listDateExchange{
		info: &banexg.ExgInfo{ID: "test", MarketType: banexg.MarketSpot},
	}
	sess := New(&setAggRulesDBStub{item: explicitInput})

	if err := EnsureListDatesWithState(sess, explicitState, exchange, explicitMap, nil); err != nil {
		t.Fatal(err)
	}
	// each state belongs to its own master: the stored row of sid 11 there is that state's instrument
	defaultSess := New(&setAggRulesDBStub{item: defaultInput})
	if err := EnsureListDatesWithState(defaultSess, defaultState, exchange, defaultMap, nil); err != nil {
		t.Fatal(err)
	}
	// Without a symbol state there is no catalog to publish listing dates into.
	if err := EnsureListDatesWithState(sess, nil, exchange, map[int32]*Instrument{sid: defaultInput}, nil); err == nil {
		t.Fatal("listing-date discovery without a symbol state was accepted")
	}
	if got := exchange.calls.Load(); got != 2 {
		t.Fatalf("FetchOHLCV calls = %d, want one per state", got)
	}
	if explicitInput.ListMs != 0 || defaultInput.ListMs != 0 {
		t.Fatalf("caller inputs were mutated: explicit=%+v default=%+v", explicitInput, defaultInput)
	}
	explicitAfter := explicitState.BySID(sid)
	defaultAfter := defaultState.BySID(sid)
	if explicitAfter == nil || explicitAfter.ListMs != 123_000 || explicitAfter == explicitBefore {
		t.Fatalf("explicit state snapshot = %+v, before=%p", explicitAfter, explicitBefore)
	}
	if defaultAfter == nil || defaultAfter.ListMs != 123_000 || defaultAfter == defaultBefore {
		t.Fatalf("default state snapshot = %+v, before=%p", defaultAfter, defaultBefore)
	}
	if explicitBefore.ListMs != 0 || defaultBefore.ListMs != 0 {
		t.Fatalf("published snapshots were mutated: explicit=%+v default=%+v", explicitBefore, defaultBefore)
	}
	if explicitMap[sid] != explicitAfter || defaultMap[sid] != defaultAfter {
		t.Fatalf("caller maps do not use current snapshots: explicit=%p/%p default=%p/%p",
			explicitMap[sid], explicitAfter, defaultMap[sid], defaultAfter)
	}
}

func TestEnsureListDatesDoesNotUpdateReplacementCatalog(t *testing.T) {
	oldQuestDB := IsQuestDB
	oldBacktest := core.BackTestMode
	oldNoDownload := DefaultConfig().BTNoKlineDownload
	oldNetDisable := core.NetDisable
	IsQuestDB = false
	core.BackTestMode = false
	DefaultConfig().BTNoKlineDownload = false
	core.NetDisable = false
	t.Cleanup(func() {
		IsQuestDB = oldQuestDB
		core.BackTestMode = oldBacktest
		DefaultConfig().BTNoKlineDownload = oldNoDownload
		core.NetDisable = oldNetDisable
	})

	state := NewCatalog()
	oldItem := &Instrument{ID: 11, Scope: "test", Kind: KindSpot, Symbol: "OLD/USDT", Base: "OLD", Quote: "USDT"}
	state.Cache(oldItem)
	started := make(chan struct{})
	release := make(chan struct{})
	exchange := &listDateExchange{
		info:    &banexg.ExgInfo{ID: "test", MarketType: banexg.MarketSpot},
		started: started,
		release: release,
	}
	db := &setAggRulesDBStub{item: oldItem}
	done := make(chan *errs.Error, 1)
	go func() {
		done <- EnsureListDatesWithState(New(db), state, exchange, map[int32]*Instrument{oldItem.ID: oldItem}, nil)
	}()
	<-started
	newItem := &Instrument{ID: oldItem.ID + 1, Scope: "test", Kind: KindSpot, Symbol: "NEW/USDT", Base: "NEW", Quote: "USDT"}
	if err := state.SetInstruments([]*Instrument{newItem}); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := state.BySID(newItem.ID); got == nil || got.Symbol != newItem.Symbol || got.ListMs != 0 {
		t.Fatalf("replacement catalog was overwritten: %+v", got)
	}
	if got := db.execs.Load(); got != 0 {
		t.Fatalf("stale listing update executed %d database writes", got)
	}
}

type listDateExchange struct {
	banexg.BanExchange
	info    *banexg.ExgInfo
	calls   atomic.Int32
	started chan struct{}
	release <-chan struct{}
	once    sync.Once
}

func (e *listDateExchange) Info() *banexg.ExgInfo { return e.info }

func (e *listDateExchange) HasApi(string, string) bool { return true }

func (e *listDateExchange) FetchOHLCV(string, string, int64, int, map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	e.calls.Add(1)
	if e.started != nil {
		e.once.Do(func() { close(e.started) })
	}
	if e.release != nil {
		<-e.release
	}
	return []*banexg.Kline{{Time: 123_000}}, nil
}

type setAggRulesDBStub struct {
	item  *Instrument
	execs atomic.Int32
}

func (s *setAggRulesDBStub) Exec(_ context.Context, _ string, _ ...interface{}) (pgconn.CommandTag, error) {
	s.execs.Add(1)
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

func (s *setAggRulesDBStub) Query(context.Context, string, ...interface{}) (pgx.Rows, error) {
	panic("unexpected Query call")
}

func (s *setAggRulesDBStub) QueryRow(_ context.Context, sql string, _ ...interface{}) pgx.Row {
	if row, ok := metadataTestQueryRow(sql); ok {
		return row
	}
	if strings.Contains(sql, "LATEST BY sid") || strings.HasSuffix(sql, "FROM instrument WHERE sid = $1") {
		return instrumentFakeRow(s.item)
	}
	if strings.Contains(sql, "SELECT max(ts)") {
		return symbolStateRowStub{scan: func(dest ...interface{}) error {
			maxTS := time.Now().UTC().Add(time.Second)
			*dest[0].(**time.Time) = &maxTS
			return nil
		}}
	}
	panic("unexpected QueryRow call: " + sql)
}

func (s *setAggRulesDBStub) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	panic("unexpected CopyFrom call")
}

type symbolStateRowStub struct {
	scan func(dest ...interface{}) error
}

func (r symbolStateRowStub) Scan(dest ...interface{}) error {
	return r.scan(dest...)
}

type sidAllocDBStub struct {
	mu         sync.Mutex
	maxID      int32
	ids        []int32
	items      map[int32]Instrument
	identities map[string]int32
	hideMax    bool
	maxErr     error
	queryDelay time.Duration
	execDelay  time.Duration
}

func (s *sidAllocDBStub) Exec(_ context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error) {
	if !strings.Contains(sql, "INSERT INTO instrument_q (") {
		return pgconn.CommandTag{}, errors.New("unexpected Exec: " + sql)
	}
	if s.execDelay > 0 {
		time.Sleep(s.execDelay)
	}
	item := *instrumentFromArgs(args)
	sid := item.ID
	s.mu.Lock()
	if s.items == nil {
		s.items = make(map[int32]Instrument)
	}
	s.ids = append(s.ids, sid)
	s.items[sid] = item
	if sid > s.maxID {
		s.maxID = sid
	}
	s.mu.Unlock()
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func (s *sidAllocDBStub) Query(context.Context, string, ...interface{}) (pgx.Rows, error) {
	panic("unexpected Query call")
}

func (s *sidAllocDBStub) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	if row, ok := metadataTestQueryRow(sql); ok {
		return row
	}
	if s.queryDelay > 0 {
		time.Sleep(s.queryDelay)
	}
	if strings.Contains(sql, "SELECT max(sid) FROM instrument") {
		if s.maxErr != nil {
			return sidAllocRowStub{err: s.maxErr}
		}
		s.mu.Lock()
		maxID := s.maxID
		s.mu.Unlock()
		if s.hideMax {
			return sidAllocRowStub{maxID: nil}
		}
		return sidAllocRowStub{maxID: &maxID}
	}
	if strings.Contains(sql, "INSERT INTO instrument (") {
		item := *instrumentFromArgs(args)
		sid := item.ID
		key := instrumentKey(item.Scope, item.Symbol)
		s.mu.Lock()
		if s.items == nil {
			s.items = make(map[int32]Instrument)
		}
		if s.identities == nil {
			s.identities = make(map[string]int32)
		}
		if storedID, ok := s.identities[key]; ok {
			item = s.items[storedID]
		} else {
			s.ids = append(s.ids, sid)
			s.items[sid] = item
			s.identities[key] = sid
			if sid > s.maxID {
				s.maxID = sid
			}
		}
		s.mu.Unlock()
		return sidAllocRowStub{item: &item}
	}
	if strings.Contains(sql, "LATEST BY sid") {
		s.mu.Lock()
		var item Instrument
		ok := false
		if sid, bySID := args[0].(int32); bySID {
			item, ok = s.items[sid]
		} else {
			// canonical lookup by (scope, symbol)
			for _, cur := range s.items {
				if cur.Scope == args[0].(string) && cur.Symbol == args[1].(string) && (!ok || cur.ID < item.ID) {
					item, ok = cur, true
				}
			}
		}
		s.mu.Unlock()
		if !ok {
			return sidAllocRowStub{err: pgx.ErrNoRows}
		}
		return sidAllocRowStub{item: &item}
	}
	panic("unexpected QueryRow call: " + sql)
}

func (s *sidAllocDBStub) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	panic("unexpected CopyFrom call")
}

type sidAllocRowStub struct {
	maxID *int32
	item  *Instrument
	err   error
}

func (r sidAllocRowStub) Scan(dest ...interface{}) error {
	if r.err != nil {
		return r.err
	}
	if r.item == nil {
		*dest[0].(**int32) = r.maxID
		return nil
	}
	return fakeScan(dest, instrumentRowValues(r.item))
}
