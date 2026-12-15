package eqv

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

// ExitCheck opens long on RSI oversold and short on overbought; positions leave through OnCheckExit (profit target
// or a held-bars timeout) instead of an explicit close from OnData.
func ExitCheck(pol *config.RunPolicyConfig) *strat.TradeStrat {
	rsiLen := int(pol.Def("rsiLen", 14, core.PNorm(7, 28)))
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 60,
		},
		Handlers: strat.Handlers{
			OnData: func(s *strat.StratJob, _ *strat.DataEvent) {
				e := s.Env
				rsi := ta.RSI(e.Close, rsiLen).Get(0)
				if s.Orders().Count(strat.Long)+s.Orders().Count(strat.Short) > 0 {
					return
				}
				if rsi < 30 {
					s.Enter(strat.Long, strat.Tag("rsi_low"), strat.Quiet())
				} else if rsi > 70 {
					s.Enter(strat.Short, strat.Tag("rsi_high"), strat.Quiet())
				}
			},
			OnCheckExit: func(s *strat.StratJob, od *ormo.InOutOrder) []strat.Opt {
				if od.ProfitRate > 0.01 {
					return []strat.Opt{strat.Tag("target")}
				}
				if s.Env.TimeStop-od.EnterAt > 16*3600*1000 {
					return []strat.Opt{strat.Tag("timeout")}
				}
				return nil
			},
		},
	}
}
