package examples

import (
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
)

// RankPick is the batch (cross-symbol) pattern: every symbol's job computes a score in OnBar, then OnBatchJobs
// sees all jobs of the bar together and enters only the top-ranked ones. OnBatchJobs holds each job's own entries
// and exits until the batch callback ran, so ranking uses a complete cross-section.
//
// Params: lookback (bars of momentum, default 3), top (symbols held, 1).
func RankPick(pol *config.RunPolicyConfig) *strat.TradeStrat {
	lookback := pol.DefInt("lookback", 3, nil)
	top := pol.DefInt("top", 1, nil)
	type scored struct {
		job   *strat.StratJob
		score float64
	}
	return &strat.TradeStrat{
		Spec: strat.Spec{WarmupNum: lookback + 1, EachMaxLong: 1, EachMaxShort: -1},
		Handlers: strat.Handlers{
			OnBar: func(s *strat.StratJob) {
				c := s.Env.Close
				s.More = c.Get(0)/c.Get(lookback) - 1
			},
			OnBatchJobs: func(jobs []*strat.StratJob) {
				rank := make([]scored, 0, len(jobs))
				for _, j := range jobs {
					if v, ok := j.More.(float64); ok {
						rank = append(rank, scored{j, v})
					}
				}
				slices.SortFunc(rank, func(a, b scored) int {
					switch {
					case a.score > b.score:
						return -1
					case a.score < b.score:
						return 1
					}
					return 0
				})
				for i, r := range rank {
					switch {
					case i < top && r.score > 0 && r.job.Orders().Count(strat.Long) == 0:
						_ = r.job.Enter(strat.Long, strat.Tag("top_momentum"))
					case i >= top && r.job.Orders().Count(strat.Long) > 0:
						_ = r.job.Exit(strat.Tag("dropped_out"))
					}
				}
			},
		},
	}
}
