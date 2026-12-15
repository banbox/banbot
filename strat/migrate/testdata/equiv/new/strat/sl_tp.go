package eqv

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

// SlTp opens on a 5/20 SMA cross with a stop-loss 2 ATR away and a take-profit 3 ATR away, and moves the stop of
// an open order to its entry price once it is one ATR in profit.
func SlTp(pol *config.RunPolicyConfig) *strat.TradeStrat {
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 60,
		},
		Handlers: strat.Handlers{
			OnData: func(s *strat.StratJob, _ *strat.DataEvent) {
				e := s.Env
				c := e.Close.Get(0)
				atr := ta.ATR(e.High, e.Low, e.Close, 14).Get(0)
				cross := ta.Cross(ta.SMA(e.Close, 5), ta.SMA(e.Close, 20))
				if cross == 1 && s.Orders().Count(strat.Long) == 0 {
					s.Enter(strat.Long, strat.Tag("long"), strat.StopLoss(c-2*atr), strat.TakeProfit(c+3*atr), strat.Quiet())
				} else if cross == -1 && s.Orders().Count(strat.Short) == 0 {
					s.Enter(strat.Short, strat.Tag("short"), strat.StopLoss(c+2*atr), strat.TakeProfit(c-3*atr), strat.Quiet())
				}
				for _, od := range s.Orders().List(strat.Long) {
					if c > od.InitPrice+atr {
						od.SetStopLoss(&ormo.ExitTrigger{Price: od.InitPrice})
					}
				}
				for _, od := range s.Orders().List(strat.Short) {
					if c < od.InitPrice-atr {
						od.SetStopLoss(&ormo.ExitTrigger{Price: od.InitPrice})
					}
				}
			},
		},
	}
}
