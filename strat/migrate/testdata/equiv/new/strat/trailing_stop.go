package eqv

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

func TrailStop(p *config.RunPolicyConfig) *strat.TradeStrat {
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum:  100,
			TimeFrames: "1h",
		},
		Handlers: strat.Handlers{
			OnData: func(s *strat.StratJob, _ *strat.DataEvent) {
				e := s.Env
				atr := ta.ATR(e.High, e.Low, e.Close, 14).Get(0)
				atrPct := atr * 100 / e.Close.Get(0)
				k, d, _ := ta.KDJ(e.High, e.Low, e.Close, 9, 3, 3)
				kdCross := k.Cross(d)
				if s.Orders().Count(strat.Long) == 0 && kdCross == 1 {
					s.Enter(strat.Long, strat.Tag("long"), strat.Trail(0, 5*atrPct), strat.Quiet())
				}
			},
		},
	}
}
