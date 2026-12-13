package examples

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

// ContinuousDemo is the strategy of the "continuous futures" section of bandoc/*/guide/strat_custom.md, kept here
// so that the documented snippet is compiled (TestContinuousDemoSnippet).
func ContinuousDemo(pol *config.RunPolicyConfig) *strat.TradeStrat {
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 30,
		},
		Handlers: strat.Handlers{
			OnBar: func(job *strat.StratJob) {
				if job.Env.Close.Get(0) > ta.SMA(job.Env.Close, 20).Get(0) && job.Orders().Count(strat.Long) == 0 {
					_ = job.Enter(strat.Long, strat.Tag("ma_up"), strat.Notional(20000))
				}
			},
			OnEvent: func(job *strat.StratJob, evt *strat.Event) {
				switch evt.Kind {
				case strat.EvtContractRoll:
					_ = evt.Corp.PrevSubIns
					_ = evt.Corp.SubIns
					_ = job.Facts().Mapped()
				case strat.EvtOrderRejected:
					_ = evt.Reject
				}
			},
		},
	}
}
