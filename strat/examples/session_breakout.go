package examples

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/kit"
)

// sessionState is the per-job state of SessionBreakout (StratJob.More).
type sessionState struct {
	armed bool // one entry per trading day, re-armed by the day roll event
	days  int
}

// SessionBreakout enters when the price breaks the opening range of the day and leaves at the end of the day.
//
// The range comes from the pure function kit.OpeningRange(job, anchor, minutes); the day boundary comes from the
// strat.EvtDayRoll event, which re-arms the one-entry-per-day rule. Neither is a method of the job, so the
// strategy API stays small and new session algorithms are added to kit, not to StratJob.
//
// Params: anchor (minutes after 00:00 UTC the range starts, default 0), range (minutes, 120).
func SessionBreakout(pol *config.RunPolicyConfig) *strat.TradeStrat {
	anchor := pol.DefInt("anchor", 0, nil)
	rangeMins := pol.DefInt("range", 120, nil)
	stateOf := func(s *strat.StratJob) *sessionState {
		st, _ := s.More.(*sessionState)
		if st == nil {
			st = &sessionState{armed: true}
			s.More = st
		}
		return st
	}
	return &strat.TradeStrat{
		Spec: strat.Spec{WarmupNum: 1, EachMaxLong: 1, EachMaxShort: -1},
		Handlers: strat.Handlers{
			OnBar: func(s *strat.StratJob) {
				st := stateOf(s)
				orb := kit.OpeningRange(s, anchor, rangeMins)
				if !orb.Ready || !orb.InPostRange {
					return
				}
				if st.armed && s.Orders().Count(strat.Long) == 0 && s.Env.Close.Get(0) > orb.High {
					st.armed = false
					_ = s.Enter(strat.Long, strat.Tag("orb_up"), strat.StopLoss(orb.Low))
				}
			},
			OnEvent: func(s *strat.StratJob, evt *strat.Event) {
				if evt.Kind != strat.EvtDayRoll {
					return
				}
				st := stateOf(s)
				st.armed = true
				st.days++
				if s.Orders().Count(strat.Long) > 0 {
					_ = s.Exit(strat.Tag("day_end"))
				}
			},
		},
	}
}
