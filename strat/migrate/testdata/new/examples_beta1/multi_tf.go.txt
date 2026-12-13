package examples

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

// multiTFState is the per-job state of MultiTF (StratJob.More).
type multiTFState struct{ trendUp bool }

// MultiTF trades the main timeframe in the direction of a higher timeframe of the same instrument.
//
// OnDataSubs subscribes the higher timeframe (RefKlineSub) as a side input; its closed bars arrive in OnData with
// Role == strat.DataRoleInfo and the environment of that timeframe in ev.Env, while OnBar keeps handling the main
// timeframe. The side input is evaluated on its own bar close, so the main timeframe never sees a bar of the higher
// timeframe that has not closed (no lookahead).
//
// Params: tf (side timeframe in minutes, default 240), fast (5), slow (20).
func MultiTF(pol *config.RunPolicyConfig) *strat.TradeStrat {
	htfMins := pol.DefInt("tf", 240, nil)
	fast := pol.DefInt("fast", 5, nil)
	slow := pol.DefInt("slow", 20, nil)
	htf := minutesTF(htfMins)
	return &strat.TradeStrat{
		Spec: strat.Spec{WarmupNum: slow + 2, EachMaxLong: 1, EachMaxShort: -1},
		Handlers: strat.Handlers{
			OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
				return []*strat.DataSub{s.Feeds().Ref(s.Ins.Symbol, htf, 10)}
			},
			OnData: func(s *strat.StratJob, ev *strat.DataEvent) {
				if ev.Role != strat.DataRoleInfo || ev.TimeFrame != htf {
					return
				}
				st, _ := s.More.(*multiTFState)
				if st == nil {
					st = &multiTFState{}
					s.More = st
				}
				st.trendUp = ev.Env.Close.Get(0) > ta.SMA(ev.Env.Close, 2).Get(0)
			},
			OnBar: func(s *strat.StratJob) {
				st, _ := s.More.(*multiTFState)
				fastMA, slowMA := ta.SMA(s.Env.Close, fast), ta.SMA(s.Env.Close, slow)
				cross := ta.Cross(fastMA, slowMA)
				if cross == -1 && s.Orders().Count(strat.Long) > 0 {
					_ = s.Exit(strat.Tag("ma_down"))
				}
				if cross == 1 && s.Orders().Count(strat.Long) == 0 && st != nil && st.trendUp {
					_ = s.Enter(strat.Long, strat.Tag("htf_up"))
				}
			},
		},
	}
}

func minutesTF(mins int) string {
	switch {
	case mins%1440 == 0:
		return itoa(mins/1440) + "d"
	case mins%60 == 0:
		return itoa(mins/60) + "h"
	}
	return itoa(mins) + "m"
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [12]byte
	i := len(b)
	for ; n > 0; n /= 10 {
		i--
		b[i] = byte('0' + n%10)
	}
	return string(b[i:])
}
