package data

import (
	"context"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg/errs"
)

// fillLacksTest runs the gap recovery of an assembler in the environment of one instrument.
func fillLacksTest(a *pipeline.BarAssembler, deps *RuntimeDeps, exs *orm.Instrument, srcSecs int, startMS, endMS int64) ([]*orm.DataSeries, *errs.Error) {
	return a.FillLacks(&barEnv{deps: deps, exs: exs}, srcSecs, startMS, endMS)
}

func TestFillLacksExplicitStateRejectsInvalidSymbolWithoutGap(t *testing.T) {
	state := catalog.NewCatalogForVenue("binance")
	if err := state.SetInstruments([]*orm.Instrument{{
		ID: 1, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
	}}); err != nil {
		t.Fatal(err)
	}

	for _, test := range []struct {
		name string
		exs  *orm.Instrument
	}{
		{name: "nil symbol"},
		{name: "foreign symbol", exs: &orm.Instrument{ID: 2, Scope: "okx", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			cache := &pipeline.BarAssembler{TimeFrame: "1m", TFSecs: 60}
			_, err := fillLacksTest(cache, &RuntimeDeps{
				Env: &rtenv.Env{Symbols: state},
			}, test.exs, 60, 1_000, 2_000)
			if err == nil || err.Code != core.ErrInvalidSymbol {
				t.Fatalf("fillLacksWithRuntimeDeps error = %v, want invalid symbol", err)
			}
			if cache.SubNextMS != 0 {
				t.Fatalf("SubNextMS = %d, want unchanged after validation failure", cache.SubNextMS)
			}
		})
	}
}

func TestFillLacksRejectsMissingRuntimeDeps(t *testing.T) {
	exs := &orm.Instrument{ID: 1, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	cache := &pipeline.BarAssembler{TimeFrame: "1m", TFSecs: 60}
	if rows, err := fillLacksTest(cache, nil, exs, 60, 1_000, 2_000); err == nil || err.Code != core.ErrBadConfig || rows != nil {
		t.Fatalf("nil deps gap recovery rows=%v err=%v, want bad config", rows, err)
	}
	if rows, err := fillLacksTest(cache, &RuntimeDeps{
		Env: &rtenv.Env{},
	}, exs, 60, 1_000, 2_000); err == nil || err.Code != core.ErrInvalidSymbol || rows != nil {
		t.Fatalf("gap recovery without symbol state rows=%v err=%v, want invalid symbol", rows, err)
	}
	if cache.SubNextMS != 0 {
		t.Fatalf("SubNextMS = %d, want unchanged after rejection", cache.SubNextMS)
	}
}

func TestTrySaveSeriesRuntimeDoesNotFallbackWithoutSymbolState(t *testing.T) {
	job := &SaveSeries{
		Sid: 7,
		Rows: []*orm.DataSeries{{
			Sid: 7,
			Ins: &orm.Instrument{ID: 7, Symbol: "LEGACY/USDT", Base: "LEGACY", Quote: "USDT"},
		}},
	}
	err := trySaveSeries(&RuntimeDeps{
		Env: &rtenv.Env{},
	}, job, 60, newPeriodSta("1m"), newPeriodSta("1h"))
	if err == nil || err.Code != core.ErrInvalidSymbol {
		t.Fatalf("runtime save without symbol state error = %v, want invalid symbol", err)
	}
}

func TestResolveSaveSeriesSymbolUsesExplicitRuntimeState(t *testing.T) {
	runtimeSymbols := catalog.NewCatalogForVenue("runtime")
	explicit := &orm.Instrument{ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "RUNTIME/USDT", Base: "RUNTIME", Quote: "USDT"}
	if err := runtimeSymbols.SetInstruments([]*orm.Instrument{explicit}); err != nil {
		t.Fatal(err)
	}
	got := resolveSaveSeriesSymbolWithDeps(&RuntimeDeps{
		Env: &rtenv.Env{Symbols: runtimeSymbols},
	}, 7)
	if got != explicit && (got == nil || got.Symbol != explicit.Symbol) {
		t.Fatalf("runtime save symbol = %+v, want %+v", got, explicit)
	}
	if got := resolveSaveSeriesSymbolWithDeps(&RuntimeDeps{
		Env: &rtenv.Env{},
	}, 7); got != nil {
		t.Fatalf("save symbol without runtime symbol state = %+v, want nil", got)
	}
}

func TestTrySaveSeriesRejectsNilRowsBeforeRuntimeLookup(t *testing.T) {
	symbols := catalog.NewCatalogForVenue("runtime")
	explicit := &orm.Instrument{ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "RUNTIME/USDT", Base: "RUNTIME", Quote: "USDT"}
	if err := symbols.SetInstruments([]*orm.Instrument{explicit}); err != nil {
		t.Fatal(err)
	}

	job := &SaveSeries{
		Sid: 7,
		Rows: []*orm.DataSeries{
			nil,
			{Sid: 7, TimeMS: 1, EndMS: 2, Ins: explicit},
		},
	}
	if err := trySaveSeries(&RuntimeDeps{
		Env: &rtenv.Env{Symbols: symbols},
	}, job, 60, newPeriodSta("1m"), newPeriodSta("1h")); err == nil || err.Code != core.ErrInvalidBars {
		t.Fatalf("nil row save error = %v, want invalid bars", err)
	}
}

func TestTrySaveSeriesStopsBeforeIOWhenRuntimeCanceled(t *testing.T) {
	state, err := core.NewState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	state.Stop()
	symbols := catalog.NewCatalogForVenue("runtime")
	explicit := &orm.Instrument{ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "RUNTIME/USDT", Base: "RUNTIME", Quote: "USDT"}
	if err := symbols.SetInstruments([]*orm.Instrument{explicit}); err != nil {
		t.Fatal(err)
	}

	job := &SaveSeries{Sid: 7, Rows: []*orm.DataSeries{{Sid: 7, TimeMS: 1, EndMS: 2, Ins: explicit}}}
	got := trySaveSeries(&RuntimeDeps{
		Env: &rtenv.Env{Core: state, Symbols: symbols},
	}, job, 60,
		newPeriodSta("1m"), newPeriodSta("1h"))
	if got == nil || got.Code != errs.CodeCancel {
		t.Fatalf("canceled save error = %v, want cancellation", got)
	}
}

func TestSeriesRepairRequiresRuntimeSymbolsBeforeSessionAccess(t *testing.T) {
	state, err := core.NewState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	got, _, repairErr := ensureSeriesTo(&RuntimeDeps{
		Env: &rtenv.Env{Core: state},
	}, nil, 7, "1h", 0, 1)
	if repairErr == nil || repairErr.Code != core.ErrInvalidSymbol || got != 0 {
		t.Fatalf("missing runtime symbols repair = (end=%d, err=%v), want invalid symbol", got, repairErr)
	}
}

func TestCanceledRuntimeSkipsDataRepairIO(t *testing.T) {
	state, err := core.NewState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	state.Stop()
	deps := &RuntimeDeps{
		Env: &rtenv.Env{Core: state, Symbols: catalog.NewCatalogForVenue("runtime")},
	}
	cache := &pipeline.BarAssembler{TimeFrame: "1m", TFSecs: 60, SubNextMS: 1}
	if _, got := fillLacksTest(cache, deps, &orm.Instrument{ID: 7, Symbol: "RUNTIME/USDT", Base: "RUNTIME", Quote: "USDT"}, 60, 2, 3); got == nil || got.Code != errs.CodeCancel {
		t.Fatalf("canceled gap repair error = %v, want cancellation", got)
	}
	DownEmitHourKlines(deps, &LiveProvider{}, map[int32]int64{7: 1})
}
