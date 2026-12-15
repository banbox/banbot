package eqv

import (
	"sort"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
)

type rankState struct{ mom float64 }

// BatchRank ranks the pairs of every bar by 24-bar momentum and holds the best two long; the rest are closed.
func BatchRank(pol *config.RunPolicyConfig) *strat.TradeStrat {
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 40,
		},
		Handlers: strat.Handlers{
			OnStartUp: func(s *strat.StratJob) {
				s.More = &rankState{}
			},
			OnBatchJobs: func(jobs []*strat.StratJob) {
				if len(jobs) < 2 || jobs[0].IsWarmUp() {
					return
				}
				for _, j := range jobs {
					m := j.More.(*rankState)
					m.mom = j.Env.Close.Get(0)/j.Env.Close.Get(24) - 1
				}
				ranked := append([]*strat.StratJob(nil), jobs...)
				sort.SliceStable(ranked, func(a, b int) bool { return ranked[a].More.(*rankState).mom > ranked[b].More.(*rankState).mom })
				for i, j := range ranked {
					if i < 2 && j.Orders().Count(strat.Long) == 0 && j.More.(*rankState).mom > 0 {
						j.Enter(strat.Long, strat.Tag("top"), strat.Quiet())
					} else if i >= 2 && j.Orders().Count(strat.Long) > 0 {
						j.Exit(strat.Tag("drop"), strat.Quiet())
					}
				}
			},
			OnData: func(s *strat.StratJob, _ *strat.DataEvent) {},
		},
	}
}
