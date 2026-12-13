package ma

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
)

// Just for demonstration, no trading, no registration required
func openClose(pol *config.RunPolicyConfig) *strat.TradeStrat {
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum:     100,
			RunTimeFrames: []string{"1m"},
		},
		Handlers: strat.Handlers{
			OnData: func(s *strat.StratJob, _ *strat.DataEvent) {
				if s.Orders().Count(strat.Long) == 0 {
					s.Enter(strat.Long, strat.Tag("open"), strat.Quiet())
				} else {
					s.Exit(strat.Tag("exit"), strat.Quiet())
				}
			},
		},
	}
}
