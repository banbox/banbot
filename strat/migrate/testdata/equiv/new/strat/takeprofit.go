package eqv

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

// Just for demonstration, no trading, no registration required
func takeprofit(pol *config.RunPolicyConfig) *strat.TradeStrat {
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum:     100,
			RunTimeFrames: []string{"1h"},
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
				return []*strat.DataSub{
					s.Feeds().Ref("_cur_", "1m", 10),
				}
			},
			OnData: strat.RouteData(strat.DataHandlers{
				Main: func(s *strat.StratJob, _ *strat.DataEvent) {
					e := s.Env
					c := e.Close.Get(0)
					atr := ta.ATR(e.High, e.Low, e.Close, 14).Get(0)

					// set takeprofit when enter
					s.Enter(strat.Long, strat.Tag("open"), strat.TakeProfit(c*1.01), strat.Quiet())

					// use TakeProfitVal for takeprofit range
					s.Enter(strat.Long, strat.Tag("open"), strat.TakeProfitDist(atr*2), strat.Quiet())

					// update takeprofit on each bar (here is 1h)
					for _, od := range s.Orders().List(strat.Long) {
						od.SetTakeProfit(&ormo.ExitTrigger{
							Price: c * 0.99,
						})
					}
					// for _, od := range s.ShortOrders { // for short
				},
				Info: func(s *strat.StratJob, data *strat.DataEvent) {
					c := data.Float64("close")
					for _, od := range s.Orders().List(strat.Long) {
						od.SetTakeProfit(&ormo.ExitTrigger{Price: c * 0.99})
					}
				},
			}),
		},
	}
}
