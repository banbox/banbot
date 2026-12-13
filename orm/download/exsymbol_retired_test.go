package download

import (
	"context"
	"reflect"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func TestStoredRetiredSymbolNeedsStoredDataInsideWindow(t *testing.T) {
	state := ormCatalog.NewCatalogWithStorage(storagetest.TestStorage(t, false), nil, "")
	storage.Attached[catalogHooks](state.Storage()).SymbolLookup = func(*ormCatalog.Catalog, string, string) (*orm.Instrument, error) { return nil, nil } // the state is the whole catalog here
	if err := state.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "binance", Kind: orm.KindPerp, Symbol: "MATIC/USDT:USDT", Base: "MATIC", Quote: "USDT", Settle: "USDT", ListMs: 10, DelistMs: 99},
		{ID: 2, Scope: "binance", Kind: orm.KindPerp, Symbol: "OLD/USDT:USDT", Base: "OLD", Quote: "USDT", Settle: "USDT", ListMs: 10, DelistMs: 1784737902136}, // synthetic marker
		{ID: 3, Scope: "binance", Kind: orm.KindPerp, Symbol: "NODATA/USDT:USDT", Base: "NODATA", Quote: "USDT", Settle: "USDT"},
	}); err != nil {
		t.Fatal(err)
	}
	ranges := map[int32]map[string][2]int64{
		1: {"1h": {100, 5000}},
		2: {"1d": {10, 900}, "1h": {10, 950}}, // ends before the window
	}
	storage.Attached[catalogHooks](state.Storage()).KlineRangeLookup = func(_ *ormCatalog.Catalog, sid int32, tf string) (int64, int64, error) {
		r := ranges[sid][tf]
		return r[0], r[1], nil
	}
	cfg := &config.Config{TimeRange: &config.TimeTuple{StartMS: 1000, EndMS: 9000}}
	got, err := storedRetiredSymbol(context.Background(), state, "binance", "MATIC/USDT:USDT", cfg)
	if err != nil || got == nil || got.ID != 1 || got.ListMs != 10 || got.DelistMs != 99 {
		t.Fatalf("symbol with data inside the window not resolved: %+v %v", got, err)
	}
	if got == state.Get("binance", "MATIC/USDT:USDT") {
		t.Fatal("must return a copy of the stored identity")
	}
	if !RetiredSymbolReplayable(context.Background(), state, "binance", "MATIC/USDT:USDT", cfg) {
		t.Fatal("RetiredSymbolReplayable disagrees")
	}
	for name, c := range map[string]struct {
		symbol string
		cfg    *config.Config
	}{
		"data ends before the window (DelistMs is irrelevant)": {"OLD/USDT:USDT", cfg},
		"no stored data":         {"NODATA/USDT:USDT", cfg},
		"unknown":                {"XXX/USDT:USDT", cfg},
		"window before the data": {"MATIC/USDT:USDT", &config.Config{TimeRange: &config.TimeTuple{StartMS: 1, EndMS: 50}}},
		"no time range":          {"MATIC/USDT:USDT", &config.Config{}},
		"no config":              {"MATIC/USDT:USDT", nil},
	} {
		if got, err := storedRetiredSymbol(context.Background(), state, "binance", c.symbol, c.cfg); err != nil || got != nil {
			t.Fatalf("%s: got %+v %v, want not replayable", name, got, err)
		}
	}
}

// BtFeatureLevel 9: pool members without stored data inside the window are unavailable for it (skipped and reported),
// not a reason to fail the run; unknown symbols and an all-unavailable pool still fail; pools whose members all have
// data resolve exactly as before.
func TestResolveEnsureListSkipsUnavailableMembers(t *testing.T) {
	state := ormCatalog.NewCatalogWithStorage(storagetest.TestStorage(t, false), nil, "")
	storage.Attached[catalogHooks](state.Storage()).SymbolLookup = func(*ormCatalog.Catalog, string, string) (*orm.Instrument, error) { return nil, nil } // the state is the whole catalog here
	if err := state.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "binance", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT", ListMs: 10},
		{ID: 2, Scope: "binance", Kind: orm.KindPerp, Symbol: "ALIVE/USDT:USDT", Base: "ALIVE", Quote: "USDT", Settle: "USDT", ListMs: 10, DelistMs: 1784737902136},
		{ID: 3, Scope: "binance", Kind: orm.KindPerp, Symbol: "DEAD/USDT:USDT", Base: "DEAD", Quote: "USDT", Settle: "USDT", ListMs: 10, DelistMs: 1784737902136},
		{ID: 4, Scope: "binance", Kind: orm.KindPerp, Symbol: "LATE/USDT:USDT", Base: "LATE", Quote: "USDT", Settle: "USDT", ListMs: 20000},
	}); err != nil {
		t.Fatal(err)
	}
	ranges := map[int32][2]int64{2: {10, 8000}, 3: {10, 500}, 4: {20000, 30000}} // sid -> [start, stop) of every timeframe
	storage.Attached[catalogHooks](state.Storage()).KlineRangeLookup = func(_ *ormCatalog.Catalog, sid int32, _ string) (int64, int64, error) {
		return ranges[sid][0], ranges[sid][1], nil
	}
	cfg := &config.Config{TimeRange: &config.TimeTuple{StartMS: 1000, EndMS: 9000}}
	markets := banexg.MarketMap{"BTC/USDT:USDT": &banexg.Market{Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT",
		Type: banexg.MarketLinear, Contract: true, Linear: true, Swap: true, Active: true}} // only BTC is in the current market table
	info := &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear}
	resolve := func(symbols []string, allow bool, skipped *[]SkippedPair, c *config.Config) ([]*orm.Instrument, *errs.Error) {
		return resolveEnsureList(context.Background(), state, info, markets, "binance", symbols, c, allow, skipped)
	}
	// window after the delisting (DEAD) and before the listing (LATE): both skipped, ALIVE and BTC kept in order
	var skipped []SkippedPair
	got, err := resolve([]string{"BTC/USDT:USDT", "DEAD/USDT:USDT", "ALIVE/USDT:USDT", "LATE/USDT:USDT"}, true, &skipped, cfg)
	if err != nil || len(got) != 2 || got[0].Symbol != "BTC/USDT:USDT" || got[1].Symbol != "ALIVE/USDT:USDT" {
		t.Fatalf("got %+v %v", got, err)
	}
	if len(skipped) != 2 || skipped[0] != (SkippedPair{Symbol: "DEAD/USDT:USDT", Reason: "data_ends_before_window"}) || skipped[1] != (SkippedPair{Symbol: "LATE/USDT:USDT", Reason: "data_starts_after_window"}) {
		t.Fatalf("skipped %v", skipped)
	}
	// every member with data: nothing skipped, identical to the strict resolution
	skipped = nil
	all, err := resolve([]string{"BTC/USDT:USDT", "ALIVE/USDT:USDT"}, true, &skipped, cfg)
	strict, err2 := resolve([]string{"BTC/USDT:USDT", "ALIVE/USDT:USDT"}, true, nil, cfg)
	if err != nil || err2 != nil || len(skipped) != 0 || len(all) != len(strict) {
		t.Fatalf("%v %v %v", err, err2, skipped)
	}
	for i := range all {
		if !reflect.DeepEqual(all[i], strict[i]) {
			t.Fatalf("member %d differs: %+v vs %+v", i, all[i], strict[i])
		}
	}
	// every member unavailable
	skipped = nil
	if _, err := resolve([]string{"DEAD/USDT:USDT", "LATE/USDT:USDT"}, true, &skipped, cfg); err == nil || err.Code != core.ErrInvalidSymbol {
		t.Fatalf("all unavailable must fail: %v", err)
	}
	// symbols the catalog does not know keep failing
	if _, err := resolve([]string{"BTC/USDT:USDT", "XXX/USDT:USDT"}, true, &skipped, cfg); err == nil || err.Code != core.ErrInvalidSymbol {
		t.Fatalf("unknown symbol must fail: %v", err)
	}
	// the strict behaviour (no skipped collector, or retired symbols not allowed) is unchanged
	if _, err := resolve([]string{"DEAD/USDT:USDT"}, true, nil, cfg); err == nil || err.Code != core.ErrInvalidSymbol {
		t.Fatalf("strict: %v", err)
	}
	if _, err := resolve([]string{"ALIVE/USDT:USDT"}, false, &skipped, cfg); err == nil || err.Code != core.ErrInvalidSymbol {
		t.Fatalf("retired not allowed: %v", err)
	}
}

// The runtime state holds only the symbols registered so far (BTC) while the stored catalog knows the retired ones: the
// lookup must ask the catalog, not conclude "unknown" from a non-empty state.
func TestRetiredLookupAsksCatalogWhenStateIsPartial(t *testing.T) {
	state := ormCatalog.NewCatalogWithStorage(storagetest.TestStorage(t, false), nil, "")
	if err := state.SetInstruments([]*orm.Instrument{{ID: 1, Scope: "binance", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT", ListMs: 10}}); err != nil {
		t.Fatal(err)
	}
	catalog := map[string]*orm.Instrument{
		"EOS/USDT:USDT":   {ID: 104, Scope: "binance", Kind: orm.KindPerp, Symbol: "EOS/USDT:USDT", Base: "EOS", Quote: "USDT", Settle: "USDT", ListMs: 10, DelistMs: 1784737902136},
		"MATIC/USDT:USDT": {ID: 105, Scope: "binance", Kind: orm.KindPerp, Symbol: "MATIC/USDT:USDT", Base: "MATIC", Quote: "USDT", Settle: "USDT", ListMs: 10},
	}
	storage.Attached[catalogHooks](state.Storage()).SymbolLookup = func(_ *ormCatalog.Catalog, _, symbol string) (*orm.Instrument, error) { return catalog[symbol], nil }
	ranges := map[int32][2]int64{104: {10, 5000}, 105: {10, 500}}
	storage.Attached[catalogHooks](state.Storage()).KlineRangeLookup = func(_ *ormCatalog.Catalog, sid int32, _ string) (int64, int64, error) {
		return ranges[sid][0], ranges[sid][1], nil
	}
	cfg := &config.Config{TimeRange: &config.TimeTuple{StartMS: 1000, EndMS: 9000}}
	if got, known, err := storedRetiredLookup(context.Background(), state, "binance", "EOS/USDT:USDT", cfg); err != nil || !known || got == nil || got.ID != 104 {
		t.Fatalf("partial window: %+v %v %v", got, known, err) // data to 5000 overlaps [1000,9000)
	}
	if got, known, err := storedRetiredLookup(context.Background(), state, "binance", "MATIC/USDT:USDT", cfg); err != nil || !known || got != nil {
		t.Fatalf("window after the data: %+v %v %v (known, no stored data)", got, known, err)
	}
	if got, known, err := storedRetiredLookup(context.Background(), state, "binance", "NOPE/USDT:USDT", cfg); err != nil || known || got != nil {
		t.Fatalf("unknown: %+v %v %v", got, known, err)
	}
	if state.SymbolCount() != 1 {
		t.Fatal("the lookup must not register anything in the state")
	}
}
