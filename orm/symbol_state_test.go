package orm

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
)

func TestExplicitSymbolStateAllocatorDoesNotReadLegacyConfig(t *testing.T) {
	previousDataDir, previousDatabase := config.DataDir, DefaultConfig().Database
	config.DataDir = t.TempDir()
	DefaultConfig().Database = &config.DatabaseConfig{Url: "postgres://legacy.example/legacy", DbType: "postgres"}
	t.Cleanup(func() { config.DataDir, DefaultConfig().Database = previousDataDir, previousDatabase })

	state := NewCatalogForVenue("runtime")
	allocator := state.sidAllocator()
	if allocator.legacyConfig {
		t.Fatal("explicit symbol state created a legacy-configured SID allocator")
	}
	if allocator.Namespace() != "" || allocator.sharedReservationRoot() != "" {
		t.Fatalf("explicit symbol state inherited global storage identity: namespace=%q root=%q",
			allocator.Namespace(), allocator.sharedReservationRoot())
	}
}

func TestSymbolStateInstancesAreIndependent(t *testing.T) {
	a := NewCatalog()
	b := NewCatalog()
	aSymbol := &Instrument{ID: 1, Scope: "binance", Kind: KindSpot, Symbol: "A/USDT", Base: "A", Quote: "USDT"}
	bSymbol := &Instrument{ID: 2, Scope: "binance", Kind: KindSpot, Symbol: "B/USDT", Base: "B", Quote: "USDT"}
	a.Cache(aSymbol)
	b.Cache(bSymbol)

	if got := a.BySID(1); got == nil || got == aSymbol || got.Symbol != aSymbol.Symbol || a.BySID(2) != nil {
		t.Fatalf("state A symbols leaked: %#v", a.ListVenue(""))
	}
	if got := b.BySID(2); got == nil || got == bSymbol || got.Symbol != bSymbol.Symbol || b.BySID(1) != nil {
		t.Fatalf("state B symbols leaked: %#v", b.ListVenue(""))
	}
	if a.MaxSID() != 1 || b.MaxSID() != 2 {
		t.Fatalf("max SID leaked: A=%d B=%d", a.MaxSID(), b.MaxSID())
	}
}

func TestSymbolStateIdentityScopesCurrentSymbolLookup(t *testing.T) {
	first := NewCatalogForVenue("binance")
	second := NewCatalogForVenue("okx")
	first.Cache(&Instrument{ID: 1, Scope: "binance", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"})
	second.Cache(&Instrument{ID: 2, Scope: "okx", Kind: KindPerp, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"})

	if got, err := first.Resolve("BTC/USDT"); err != nil || got == nil || got.ID != 1 {
		t.Fatalf("first identity lookup = %+v, err=%v", got, err)
	}
	if got, err := second.Resolve("BTC/USDT"); err != nil || got == nil || got.ID != 2 {
		t.Fatalf("second identity lookup = %+v, err=%v", got, err)
	}
}

func TestMapExSymbolsWithSymbolStateUsesOnlyGivenCatalog(t *testing.T) {
	other := NewCatalogForVenue("state-map")
	other.Cache(&Instrument{ID: 1, Scope: "state-map", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"})

	state := NewCatalogForVenue("state-map")
	state.Cache(&Instrument{ID: 2, Scope: "state-map", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"})
	exchange := &localReadExchange{
		info:   &banexg.ExgInfo{ID: "state-map", MarketType: "spot"},
		market: &banexg.Market{Symbol: "BTC/USDT", Type: "spot"},
	}
	got, mapErr := MapExSymbolsWithSymbolState(state, exchange, []string{"BTC/USDT"})
	if mapErr != nil {
		t.Fatalf("state-aware map returned error: %v", mapErr)
	}
	if got[2] == nil || got[1] != nil {
		t.Fatalf("state-aware map = %#v, want only runtime SID 2", got)
	}
}

func TestSymbolStateGetExSymbolCurRequiresIdentity(t *testing.T) {
	state := NewCatalog()
	state.Cache(&Instrument{ID: 3, Scope: "legacy", Kind: KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"})

	if got, err := state.Resolve("ETH/USDT"); err == nil || err.Code != core.ErrBadConfig || got != nil {
		t.Fatalf("identity-less lookup = %+v, err=%v, want ErrBadConfig", got, err)
	}
	var missing *Catalog
	if got, err := missing.Resolve("ETH/USDT"); err == nil || err.Code != core.ErrBadConfig || got != nil {
		t.Fatalf("nil state lookup = %+v, err=%v, want ErrBadConfig", got, err)
	}
	if err := EnsureCurSymbolsWithSymbolState(nil, nil, []string{"ETH/USDT"}); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("nil state ensure error = %v, want ErrBadConfig", err)
	}

	bound := NewCatalogForVenue("legacy")
	bound.Cache(&Instrument{ID: 3, Scope: "legacy", Kind: KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"})
	if got, err := bound.Resolve("ETH/USDT"); err != nil || got == nil || got.ID != 3 {
		t.Fatalf("identity-bound lookup = %+v, err=%v", got, err)
	}
}

func TestSymbolStateSubscriptionSetsAreIndependent(t *testing.T) {
	a := NewCatalog()
	b := NewCatalog()
	aSymbol := &Instrument{ID: 1, Symbol: "A/USDT", Base: "A", Quote: "USDT"}
	bSymbol := &Instrument{ID: 2, Symbol: "B/USDT", Base: "B", Quote: "USDT"}
	a.AddHourSymbol(aSymbol)
	b.AddHourSymbol(bSymbol)
	a.Sub1mSymbol(aSymbol)

	if got := a.GetHourOnlySymbols(); len(got) != 0 {
		t.Fatalf("state A hour-only symbols = %#v, want empty", got)
	}
	if got := b.GetHourOnlySymbols(); len(got) != 1 || got[2] == nil || got[2] == bSymbol || got[2].Symbol != bSymbol.Symbol {
		t.Fatalf("state B subscriptions leaked: %#v", got)
	}
}

func TestSymbolStateConcurrentReadWrite(t *testing.T) {
	state := NewCatalog()
	const count = 200
	var writers sync.WaitGroup
	for i := 1; i <= count; i++ {
		i := i
		writers.Add(1)
		go func() {
			defer writers.Done()
			symbol := &Instrument{ID: int32(i), Scope: "binance", Kind: KindSpot, Symbol: fmt.Sprintf("PAIR-%d", i)}
			state.Cache(symbol)
			state.AddHourSymbol(symbol)
			if i%2 == 0 {
				state.Sub1mSymbol(symbol)
			}
			_ = state.BySID(int32(i))
			_ = state.Get(symbol.Scope, symbol.Symbol)
			_ = state.GetHourOnlySymbols()
		}()
	}
	writers.Wait()

	if got := len(state.ListVenue("")); got != count {
		t.Fatalf("symbol count = %d, want %d", got, count)
	}
	if got := len(state.GetHourOnlySymbols()); got != count/2 {
		t.Fatalf("hour-only count = %d, want %d", got, count/2)
	}
}

func TestSymbolStateFieldUpdatesPublishSnapshots(t *testing.T) {
	state := NewCatalog()
	input := &Instrument{
		ID: 1, Scope: "binance", Kind: KindSpot, Symbol: "A/USDT", Base: "A", Quote: "USDT",
		ListMs: 10, DelistMs: 20, AggRules: "old",
	}
	state.Cache(input)
	state.AddHourSymbol(input)

	oldByID := state.BySID(input.ID)
	oldByKey := state.Get(input.Scope, input.Symbol)
	oldHour := state.GetHourOnlySymbols()[input.ID]
	publishInstrumentEdit(t, state, input.ID, func(next *Instrument) { next.AggRules = "new" })
	publishInstrumentEdit(t, state, input.ID, func(next *Instrument) { next.ListMs, next.DelistMs = 30, 40 })

	if oldByID.AggRules != "old" || oldByID.ListMs != 10 || oldByID.DelistMs != 20 {
		t.Fatalf("old ID snapshot changed: %+v", oldByID)
	}
	if oldByKey.AggRules != "old" || oldByKey.ListMs != 10 || oldByKey.DelistMs != 20 {
		t.Fatalf("old key snapshot changed: %+v", oldByKey)
	}
	if oldHour.AggRules != "old" || oldHour.ListMs != 10 || oldHour.DelistMs != 20 {
		t.Fatalf("old subscription snapshot changed: %+v", oldHour)
	}
	if input.AggRules != "old" || input.ListMs != 10 || input.DelistMs != 20 {
		t.Fatalf("caller-owned input changed: %+v", input)
	}
	got := state.BySID(input.ID)
	if got.AggRules != "new" || got.ListMs != 30 || got.DelistMs != 40 {
		t.Fatalf("new snapshot missing updates: %+v", got)
	}
	if hour := state.GetHourOnlySymbols()[input.ID]; hour == nil || hour.AggRules != "new" || hour.ListMs != 30 || hour.DelistMs != 40 {
		t.Fatalf("subscription snapshot missing updates: %+v", hour)
	}
}

func TestSymbolStateConcurrentFieldSnapshots(t *testing.T) {
	state := NewCatalog()
	state.Cache(&Instrument{
		ID: 1, Scope: "binance", Kind: KindSpot, Symbol: "A/USDT", Base: "A", Quote: "USDT",
		ListMs: 1, DelistMs: 2, AggRules: "initial",
	})
	state.AddHourSymbol(state.BySID(1))

	const iterations = 500
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < iterations; j++ {
				byID := state.BySID(1)
				if byID != nil {
					_ = byID.AggRules
					_ = byID.ListMs
					_ = byID.DelistMs
				}
				byKey := state.Get("binance", "A/USDT")
				if byKey != nil {
					_ = byKey.AggRules
					_ = byKey.ListMs
					_ = byKey.DelistMs
				}
				for _, item := range state.ListSession("binance", "spot") {
					_ = item.AggRules
					_ = item.ListMs
					_ = item.DelistMs
				}
				for _, item := range state.GetHourOnlySymbols() {
					_ = item.AggRules
					_ = item.ListMs
					_ = item.DelistMs
				}
			}
		}()
	}
	for i := 0; i < 2; i++ {
		writer := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < iterations; j++ {
				publishInstrumentEdit(t, state, 1, func(next *Instrument) { next.AggRules = fmt.Sprintf("rule-%d-%d", writer, j) })
				publishInstrumentEdit(t, state, 1, func(next *Instrument) { next.ListMs, next.DelistMs = int64(j+writer), int64(j+writer+1) })
			}
		}()
	}
	close(start)
	wg.Wait()
}

// publishInstrumentEdit publishes a new in-memory version of sid the way the store does after a write.
func publishInstrumentEdit(t testing.TB, state *Catalog, sid int32, edit func(*Instrument)) {
	t.Helper()
	next := state.BySID(sid).Clone()
	edit(next)
	if err := state.publish(next, nil); err != nil {
		t.Errorf("publish sid %d: %v", sid, err)
	}
}

func TestCatalogListVenueKeepsDuplicateIdentityRows(t *testing.T) {
	state := NewCatalog()
	first := &Instrument{ID: 1, Scope: "macro", Symbol: "CPI_US"}
	second := &Instrument{ID: 2, Scope: "macro", Symbol: "CPI_US"}
	state.Cache(first)
	state.Cache(second)

	if got := state.VenueSymbols("macro"); len(got) != 1 || got["CPI_US"] == nil || got["CPI_US"].ID != 1 {
		t.Fatalf("canonical symbols = %#v, want one identity owned by the first sid", got)
	}
	got := state.ListVenue("macro")
	if len(got) != 2 || got[1] == nil || got[1] == first || got[1].Symbol != first.Symbol || got[2] == nil || got[2] == second || got[2].Symbol != second.Symbol {
		t.Fatalf("symbols by ID = %#v, want both SID rows", got)
	}
}

// A frozen catalog has exactly one sid per identity (the old model kept one row per ExgReal).
func TestCatalogSetInstrumentsRejectsDuplicateIdentity(t *testing.T) {
	state := NewCatalog()
	items := []*Instrument{
		{ID: 2, Scope: "macro", Symbol: "CPI_US"},
		{ID: 1, Scope: "macro", Symbol: "CPI_US"},
	}
	if err := state.SetInstruments(items); err == nil || !strings.Contains(err.Error(), "duplicate frozen instrument") {
		t.Fatalf("SetInstruments = %v, want a duplicate identity error", err)
	}
	if state.SymbolCount() != 0 {
		t.Fatal("a rejected frozen catalog must not be published")
	}
	// the same symbol in two scopes is two identities
	if err := state.SetInstruments([]*Instrument{
		{ID: 2, Scope: "macro", Symbol: "CPI_US"},
		{ID: 1, Scope: "fred", Symbol: "CPI_US"},
	}); err != nil {
		t.Fatalf("SetInstruments returned error: %v", err)
	}
	if got := state.Get("fred", "CPI_US"); got == nil || got.ID != 1 {
		t.Fatalf("fred instrument = %+v", got)
	}
}

func TestCatalogDuplicateIdentityKeepsSymbolCount(t *testing.T) {
	state := NewCatalog()
	state.Cache(&Instrument{ID: 2, Scope: "macro", Symbol: "CPI_US"})
	state.Cache(&Instrument{ID: 1, Scope: "macro", Symbol: "CPI_US"})

	if got := state.SymbolCount(); got != 1 {
		t.Fatalf("symbol count with two rows of one identity = %d, want 1", got)
	}
	if got := state.Get("macro", "CPI_US"); got == nil || got.ID != 2 {
		t.Fatalf("canonical symbol = %+v, want the first cached SID 2", got)
	}
}

func TestSymbolStateSetExSymbolsClearsReplaceOnlyState(t *testing.T) {
	state := NewCatalog()
	old := &Instrument{ID: 1, Scope: "binance", Kind: KindSpot, Symbol: "OLD/USDT", Base: "OLD", Quote: "USDT"}
	state.Cache(old)
	state.AddHourSymbol(old)
	state.tryListMu.Lock()
	state.tryListIDs[old.ID] = true
	state.tryListMu.Unlock()

	newItem := &Instrument{ID: 2, Scope: "binance", Kind: KindSpot, Symbol: "NEW/USDT", Base: "NEW", Quote: "USDT"}
	if err := state.SetInstruments([]*Instrument{newItem}); err != nil {
		t.Fatalf("SetExSymbols returned error: %v", err)
	}
	if got := state.BySID(old.ID); got != nil {
		t.Fatalf("old symbol survived replacement: %+v", got)
	}
	if got := state.GetHourOnlySymbols(); len(got) != 0 {
		t.Fatalf("subscription state survived replacement: %#v", got)
	}
	state.tryListMu.Lock()
	tryListCount := len(state.tryListIDs)
	state.tryListMu.Unlock()
	if tryListCount != 0 {
		t.Fatalf("try-list state survived replacement: %d entries", tryListCount)
	}
}

func TestQueriesSymbolStatePropagation(t *testing.T) {
	explicit := NewCatalog()
	legacy := New(nil)

	if got := New(nil).WithCatalog(explicit).WithTx(nil).symbolState(); got != explicit {
		t.Fatal("WithTx did not preserve explicit symbol state")
	}
	if got := legacy.WithCatalog(explicit).symbolState(); got != explicit {
		t.Fatal("WithSymbolState did not bind explicit symbol state")
	}
	// There is no process-wide catalog behind an unbound query.
	if got := legacy.WithCatalog(nil).symbolState(); got != nil {
		t.Fatal("WithSymbolState(nil) resolved a symbol state that was never bound")
	}
	if got := legacy.WithSeriesCatalog(explicit).WithCatalog(nil).symbolState(); got != explicit {
		t.Fatal("WithSymbolState(nil) dropped the state bound to the query handle")
	}
}
