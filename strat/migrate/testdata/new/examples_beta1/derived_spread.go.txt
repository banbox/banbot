package examples

import (
	"math"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
)

// DerivedSpread trades a series computed from two instruments' K-lines: DeriveSub declares an expression over
// named legs, the framework aligns the closed bars of both legs and delivers the result to OnData with
// Role == strat.DataRoleDerived. The strategy trades its own instrument when the spread is stretched.
//
// The expression names the legs by base asset ("BTC-ETH" is BTC/USDT minus ETH/USDT of the job's market); an
// alias map (strat.Legs) can name them otherwise.
//
// Params: z (entry threshold in spread units, default 1.5).
func DerivedSpread(pol *config.RunPolicyConfig) *strat.TradeStrat {
	z := pol.Def("z", 1.5, nil)
	return &strat.TradeStrat{
		Spec: strat.Spec{WarmupNum: 1, EachMaxLong: 1, EachMaxShort: -1},
		Handlers: strat.Handlers{
			OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
				return []*strat.DataSub{s.Feeds().Derive(s.TimeFrame, "BTC-ETH")}
			},
			OnData: func(s *strat.StratJob, ev *strat.DataEvent) {
				if ev.Role != strat.DataRoleDerived {
					return
				}
				v := ev.Float64("value")
				if math.IsNaN(v) {
					return
				}
				switch {
				case v < -z && s.Orders().Count(strat.Long) == 0:
					_ = s.Enter(strat.Long, strat.Tag("spread_low"))
				case v > z && s.Orders().Count(strat.Long) > 0:
					_ = s.Exit(strat.Tag("spread_high"))
				}
			},
		},
	}
}
