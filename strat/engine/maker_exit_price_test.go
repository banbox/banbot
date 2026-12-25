package engine

import (
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

// Without a current price a maker-limit exit (a take profit) stays an exit order: it is not turned into a stop
// that would replace the protective stop and close at market on the next price.
func TestMakerExitWithoutPriceKeepsProtectiveStop(t *testing.T) {
	for _, c := range []struct {
		name  string
		short bool
		stop  float64
		limit float64
	}{{"long", false, 90, 110}, {"short", true, 110, 90}} {
		t.Run(c.name, func(t *testing.T) {
			od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1, Short: c.short}, Enter: &ormo.ExOrder{Filled: 1}}
			if err := od.SetStopLoss(&ormo.ExitTrigger{Price: c.stop, Tag: "guard"}); err != nil {
				t.Fatal(err)
			}
			job := jobWith(&strat.StratJob{Strat: &strat.TradeStrat{}, Ins: &orm.Instrument{Scope: "r", Kind: orm.KindPerp},
				Env: &ta.BarEnv{}}, strat.Runtime{Core: &core.State{}})
			dirt, orders := core.OdDirtLong, []*ormo.InOutOrder{od}
			var long, short []*ormo.InOutOrder = orders, nil
			if c.short {
				dirt, long, short = core.OdDirtShort, nil, orders
			}
			Of(job).Eng().SetProjectedOrders(long, short)
			err := Of(job).SubmitExit(&strat.ExitReq{Tag: "tp", Dirt: dirt, Limit: c.limit, OrderType: core.OrderTypeLimitMaker})
			if err != nil {
				t.Fatal(err)
			}
			if got := od.GetStopLoss(); got == nil || got.Price != c.stop {
				t.Fatalf("protective stop replaced: %+v", got)
			}
			_, exits := Of(job).Eng().DrainOrderRequests()
			if len(exits) != 1 || exits[0].Limit != c.limit || exits[0].OrderType != core.OrderTypeLimitMaker {
				t.Fatalf("exits = %+v", exits)
			}
		})
	}
}
