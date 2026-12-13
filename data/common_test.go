package data

import (
	"testing"

	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg/errs"
)

// fillLacksTest runs the gap recovery of an assembler in the environment of one instrument.
func fillLacksTest(a *pipeline.BarAssembler, deps *RuntimeDeps, exs *orm.Instrument, srcSecs int, startMS, endMS int64) ([]*orm.DataSeries, *errs.Error) {
	return a.FillLacks(&BarEnv{Deps: deps, Exs: exs}, srcSecs, startMS, endMS)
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
