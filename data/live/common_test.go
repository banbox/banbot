package live

import (
	"context"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg/errs"
)

// fillLacksTest runs the gap recovery of an assembler in the environment of one instrument.
func fillLacksTest(a *pipeline.BarAssembler, deps *data.RuntimeDeps, exs *orm.Instrument, srcSecs int, startMS, endMS int64) ([]*orm.DataSeries, *errs.Error) {
	return a.FillLacks(&data.BarEnv{Deps: deps, Exs: exs}, srcSecs, startMS, endMS)
}

func TestCanceledRuntimeSkipsDataRepairIO(t *testing.T) {
	state, err := core.NewState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	state.Stop()
	deps := &data.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Symbols: catalog.NewCatalogForVenue("runtime")},
	}
	cache := &pipeline.BarAssembler{TimeFrame: "1m", TFSecs: 60, SubNextMS: 1}
	if _, got := fillLacksTest(cache, deps, &orm.Instrument{ID: 7, Symbol: "RUNTIME/USDT", Base: "RUNTIME", Quote: "USDT"}, 60, 2, 3); got == nil || got.Code != errs.CodeCancel {
		t.Fatalf("canceled gap repair error = %v, want cancellation", got)
	}
	DownEmitHourKlines(deps, &LiveProvider{}, map[int32]int64{7: 1})
}
