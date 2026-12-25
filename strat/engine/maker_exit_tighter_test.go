package engine

import (
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

// A maker exit on the losing side of the market becomes a stop, but never one looser than the order already has.
func TestMakerExitNeverLoosensTheStop(t *testing.T) {
	for _, c := range []struct {
		name                     string
		short                    bool
		stop, limit, wantStopped float64
	}{
		{"long keeps tighter", false, 95, 90, 95},
		{"long tightens", false, 85, 90, 90},
		{"short keeps tighter", true, 105, 110, 105},
		{"short tightens", true, 115, 110, 110},
	} {
		t.Run(c.name, func(t *testing.T) {
			od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1, Short: c.short}, Enter: &ormo.ExOrder{Filled: 1}}
			if err := od.SetStopLoss(&ormo.ExitTrigger{Price: c.stop, Tag: "guard"}); err != nil {
				t.Fatal(err)
			}
			env := &ta.BarEnv{TimeFrame: "1m", TFMSecs: 60_000}
			if err := env.OnBar(60_000, 100, 100, 100, 100, 1, 0, 0, 0); err != nil {
				t.Fatal(err)
			}
			job := jobWith(&strat.StratJob{Strat: &strat.TradeStrat{}, Ins: &orm.Instrument{Scope: "r", Kind: orm.KindPerp}, Env: env},
				strat.Runtime{Core: &core.State{}})
			dirt := core.OdDirtLong
			var long, short []*ormo.InOutOrder = []*ormo.InOutOrder{od}, nil
			if c.short {
				dirt, long, short = core.OdDirtShort, nil, long
			}
			Of(job).Eng().SetProjectedOrders(long, short)
			if err := Of(job).SubmitExit(&strat.ExitReq{Tag: "out", Dirt: dirt, Limit: c.limit, OrderType: core.OrderTypeLimitMaker}); err != nil {
				t.Fatal(err)
			}
			if got := od.GetStopLoss(); got == nil || got.Price != c.wantStopped {
				t.Fatalf("stop = %+v, want %v", got, c.wantStopped)
			}
			if _, exits := Of(job).Eng().DrainOrderRequests(); len(exits) != 0 {
				t.Fatalf("exits = %+v", exits)
			}
		})
	}
}
