package eqv

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

func DemoER(pol *config.RunPolicyConfig) *strat.TradeStrat {
	smlLen := int(pol.Def("smlLen", 9, core.PNorm(3, 10)))
	bigLen := int(pol.Def("bigLen", 23, core.PNorm(10, 40)))
	erUpp := pol.Def("erUpp", 0.13, core.PNorm(0.1, 0.7))
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 100,
		},
		Handlers: strat.Handlers{
			OnData: func(s *strat.StratJob, _ *strat.DataEvent) {
				e := s.Env
				ma5 := ta.SMA(e.Close, smlLen)
				ma20 := ta.SMA(e.Close, bigLen)
				maCrx := ta.Cross(ma5, ma20)

				er := ta.ER(e.Close, 50).Get(0)

				if maCrx == 1 && er < erUpp {
					s.Enter(strat.Long, strat.Tag("open"), strat.Quiet())
				} else if maCrx == -1 {
					s.Exit(strat.Tag("exit"), strat.Quiet())
				}
			},
		},
	}
}
