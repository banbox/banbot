package eqv

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

func DrawDown(pol *config.RunPolicyConfig) *strat.TradeStrat {
	return &strat.TradeStrat{
		Spec: strat.Spec{
			DrawDownExit: true,
		},
		Handlers: strat.Handlers{
			OnData: func(s *strat.StratJob, _ *strat.DataEvent) {
				if s.Orders().Count(strat.Long) == 0 {
					s.Enter(strat.Long, strat.Tag("long"), strat.Quiet())
				}
			},
			GetDrawDownExitRate: func(s *strat.StratJob, od *ormo.InOutOrder, maxChg float64) float64 {
				if maxChg > 0.1 {
					// 订单最佳盈利超过10%后，回撤50%退出
					return 0.5
				}
				return 0
			},
		},
	}
}
