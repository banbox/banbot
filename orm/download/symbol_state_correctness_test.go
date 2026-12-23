package download

import (
	"context"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func TestExchangeDependentEntriesRejectNil(t *testing.T) {
	checks := []struct {
		name string
		call func() *errs.Error
	}{
		{name: "nil SymbolState.GetExSymbol", call: func() *errs.Error {
			_, err := (*ormCatalog.Catalog)(nil).ResolveExchange(nil, "BTC/USDT")
			return err
		}},
		{name: "SymbolState.GetExSymbol", call: func() *errs.Error { _, err := ormCatalog.NewCatalog().ResolveExchange(nil, "BTC/USDT"); return err }},
		{name: "InitListDatesWithExchange", call: func() *errs.Error {
			return InitListDatesWithExchange(context.Background(), ormCatalog.NewCatalog(), nil)
		}},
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
	storage := storagetest.TestStorage(t, false)

	state := ormCatalog.NewCatalog()
	defaultState := ormCatalog.NewCatalog()

	input := &orm.Instrument{ID: 11, Scope: "test", Kind: orm.KindSpot, Symbol: "TEST/USDT", Base: "TEST", Quote: "USDT"}
	state.Cache(input)
	defaultState.Cache(&orm.Instrument{ID: 12, Scope: "test", Kind: orm.KindSpot, Symbol: "DEFAULT/USDT", Base: "DEFAULT", Quote: "USDT"})
	exchange := &ormtest.ListDateExchange{
		InfoX: &banexg.ExgInfo{ID: input.Scope, MarketType: banexg.MarketSpot},
	}
	query := ormCatalog.On(storagetest.TestQueriesOn(t, storage, &ormtest.SetAggRulesDBStub{Item: input})).WithCatalog(state)
	inputs := map[int32]*orm.Instrument{input.ID: input}
	if err := EnsureListDates(context.Background(), query, exchange, inputs, nil); err != nil {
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
	storage := storagetest.TestStorage(t, false)

	const sid = int32(11)
	defaultState := ormCatalog.NewCatalog()
	explicitState := ormCatalog.NewCatalog()
	explicitInput := &orm.Instrument{ID: sid, Scope: "test", Kind: orm.KindSpot, Symbol: "EXPLICIT/USDT", Base: "EXPLICIT", Quote: "USDT"}
	defaultInput := &orm.Instrument{ID: sid, Scope: "test", Kind: orm.KindSpot, Symbol: "DEFAULT/USDT", Base: "DEFAULT", Quote: "USDT"}
	explicitState.Cache(explicitInput)
	defaultState.Cache(defaultInput)
	explicitBefore := explicitState.BySID(sid)
	defaultBefore := defaultState.BySID(sid)
	explicitMap := map[int32]*orm.Instrument{sid: explicitInput}
	defaultMap := map[int32]*orm.Instrument{sid: defaultInput}
	exchange := &ormtest.ListDateExchange{
		InfoX: &banexg.ExgInfo{ID: "test", MarketType: banexg.MarketSpot},
	}
	sess := storagetest.TestQueriesOn(t, storage, &ormtest.SetAggRulesDBStub{Item: explicitInput})

	if err := EnsureListDatesWithStateAndOptions(context.Background(), sess, explicitState, exchange, explicitMap, nil, storagetest.TestKlineOptions(storage)); err != nil {
		t.Fatal(err)
	}
	// each state belongs to its own master: the stored row of sid 11 there is that state's instrument
	defaultSess := storagetest.TestQueriesOn(t, storage, &ormtest.SetAggRulesDBStub{Item: defaultInput})
	if err := EnsureListDatesWithStateAndOptions(context.Background(), defaultSess, defaultState, exchange, defaultMap, nil, storagetest.TestKlineOptions(storage)); err != nil {
		t.Fatal(err)
	}
	// Without a symbol state there is no catalog to publish listing dates into.
	if err := EnsureListDatesWithStateAndOptions(context.Background(), sess, nil, exchange, map[int32]*orm.Instrument{sid: defaultInput}, nil, storagetest.TestKlineOptions(storage)); err == nil {
		t.Fatal("listing-date discovery without a symbol state was accepted")
	}
	if got := exchange.Calls.Load(); got != 4 {
		t.Fatalf("FetchOHLCV calls = %d, want one daily and one minute fetch per state", got)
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
	storage := storagetest.TestStorage(t, false)

	state := ormCatalog.NewCatalog()
	oldItem := &orm.Instrument{ID: 11, Scope: "test", Kind: orm.KindSpot, Symbol: "OLD/USDT", Base: "OLD", Quote: "USDT"}
	state.Cache(oldItem)
	started := make(chan struct{})
	release := make(chan struct{})
	exchange := &ormtest.ListDateExchange{
		InfoX:   &banexg.ExgInfo{ID: "test", MarketType: banexg.MarketSpot},
		Started: started,
		Release: release,
	}
	db := &ormtest.SetAggRulesDBStub{Item: oldItem}
	done := make(chan *errs.Error, 1)
	go func() {
		done <- EnsureListDatesWithStateAndOptions(context.Background(), storagetest.TestQueriesOn(t, storage, db), state, exchange, map[int32]*orm.Instrument{oldItem.ID: oldItem}, nil, storagetest.TestKlineOptions(storage))
	}()
	<-started
	newItem := &orm.Instrument{ID: oldItem.ID + 1, Scope: "test", Kind: orm.KindSpot, Symbol: "NEW/USDT", Base: "NEW", Quote: "USDT"}
	if err := state.SetInstruments([]*orm.Instrument{newItem}); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := state.BySID(newItem.ID); got == nil || got.Symbol != newItem.Symbol || got.ListMs != 0 {
		t.Fatalf("replacement catalog was overwritten: %+v", got)
	}
	if got := db.Execs.Load(); got != 0 {
		t.Fatalf("stale listing update executed %d database writes", got)
	}
}
