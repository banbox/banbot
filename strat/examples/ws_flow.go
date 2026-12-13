package examples

import (
	"sync"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
)

// flowState is the per-job state of WsFlow (StratJob.More): signed volume of the pushed trades since the last bar.
type flowState struct {
	mu        sync.Mutex // pushes arrive on the feed goroutines, bars on the job's: both touch the state
	buy, sell float64
	spread    float64
}

// WsFlow reads pushed market data: trades and the order book arrive in OnData as DataRoleTrades and
// DataRoleDepth next to the K-line, so one handler sees every input of the strategy. The pushed events are only
// accumulated under a mutex (they run on the feed goroutines, not the job's); the decision is taken once per closed bar in OnBar, which keeps the strategy deterministic in
// backtest (where trades come from stored data) and live.
//
// OnDataSubs declares the subscriptions with Feeds().Ws: an empty pair is the job's own instrument.
//
// Params: min_imbalance (buy share of the volume needed to enter, default 0.6).
func WsFlow(pol *config.RunPolicyConfig) *strat.TradeStrat {
	minImbalance := pol.Def("min_imbalance", 0.6, nil)
	stateOf := func(s *strat.StratJob) *flowState {
		st, _ := s.More.(*flowState)
		if st == nil {
			st = &flowState{}
			s.More = st
		}
		return st
	}
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 1, EachMaxLong: 1, EachMaxShort: -1,
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
				return []*strat.DataSub{s.Feeds().Ws(strat.WsTrade, ""), s.Feeds().Ws(strat.WsDepth, "")}
			},
			OnData: func(s *strat.StratJob, ev *strat.DataEvent) {
				st := stateOf(s)
				st.mu.Lock()
				defer st.mu.Unlock()
				switch ev.Role {
				case strat.DataRoleTrades:
					for _, t := range ev.Trades {
						if t.Side == "buy" {
							st.buy += t.Amount
						} else {
							st.sell += t.Amount
						}
					}
				case strat.DataRoleDepth:
					if snap := ev.Depth.Snapshot(1); len(snap.Asks) > 0 && len(snap.Bids) > 0 {
						st.spread = snap.Asks[0][0] - snap.Bids[0][0]
					}
				}
			},
			OnBar: func(s *strat.StratJob) {
				st := stateOf(s)
				st.mu.Lock()
				total := st.buy + st.sell
				buyShare := 0.0
				if total > 0 {
					buyShare = st.buy / total
				}
				st.buy, st.sell = 0, 0
				st.mu.Unlock()
				switch {
				case buyShare >= minImbalance && s.Orders().Count(strat.Long) == 0:
					_ = s.Enter(strat.Long, strat.Tag("buy_flow"))
				case buyShare > 0 && buyShare < 1-minImbalance && s.Orders().Count(strat.Long) > 0:
					_ = s.Exit(strat.Tag("sell_flow"))
				}
			},
		},
	}
}
