package ma

import (
	"math/rand"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

func CustomExitDemo(pol *config.RunPolicyConfig) *strat.TradeStrat {
	return &strat.TradeStrat{
		Handlers: strat.Handlers{
			OnData: func(s *strat.StratJob, _ *strat.DataEvent) {
				if s.Orders().Count(strat.Long) == 0 {
					s.Enter(strat.Long, strat.Tag("long"), strat.Quiet())
				} else if rand.Float64() < 0.1 {
					s.Exit(strat.Tag("close"), strat.Quiet())
				}
			},
			OnCheckExit: func(s *strat.StratJob, od *ormo.InOutOrder) []strat.Opt {
				if od.ProfitRate > 0.1 {
					return []strat.Opt{strat.Tag("profit")}
				}
				return nil
			},
		},
	}
}
