package examples

import (
	"math"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/kit"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// qualityState is the per-job state of QualityStock (StratJob.More).
type qualityState struct {
	day        int32 // trading day last seen by EvtDayRoll
	triedToday bool  // an entry was attempted (or refused) today: one attempt per trading day
	corpEvents int   // corporate actions seen
	rejects    map[string]int
}

// QualityStock is a stock example: long only, enters while the fundamentals look good, leaves when they stop
// looking good or before the close.
//
//   - Fundamentals: a point-in-time view of the valuation statement (strat.FinSub / job.Fin). Entry needs
//     roe >= min_roe and 0 < pe_ttm <= max_pe in the latest report that was public at the end of the bar; a
//     missing report is "not good".
//   - Session: no entry in the first skip_open minutes after the open (MinutesSinceOpen) and none in the last
//     exit_before_close minutes (MinutesToClose); in that last window sellable shares are sold.
//   - T+N awareness: only Exposure().Long.Sellable can be sold. Shares bought today under T+1 are carried
//     over; no refused exit is produced for them.
//   - Events: EvtDayRoll re-arms the one-entry-per-day rule, EvtCorpAction is counted (prices were rescaled and
//     the exposure restated by the framework), EvtOrderRejected disarms the entry for the day.
//
// Params: min_roe (default 0.1), max_pe (30), skip_open (minutes, 30), exit_before_close (minutes, 10),
// stake (account base currency, 0 = configured stake).
func QualityStock(pol *config.RunPolicyConfig) *strat.TradeStrat {
	minROE := pol.Def("min_roe", 0.1, nil)
	maxPE := pol.Def("max_pe", 30, nil)
	skipOpen := pol.Def("skip_open", 30, nil)
	exitBefore := pol.Def("exit_before_close", 10, nil)
	stake := pol.Def("stake", 0, nil)
	valuation := strat.FinSub(fin.FinValuation, "", "roe", "pe_ttm")
	stateOf := func(s *strat.StratJob) *qualityState {
		st, _ := s.More.(*qualityState)
		if st == nil {
			st = &qualityState{rejects: map[string]int{}}
			s.More = st
		}
		return st
	}
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum:    1,
			EachMaxLong:  1,
			EachMaxShort: -1,
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(*strat.StratJob) []*strat.DataSub {
				return []*strat.DataSub{valuation}
			},
			OnBar: func(s *strat.StratJob) {
				st := stateOf(s)
				view := s.Feeds().Fin(valuation)
				roe, pe := view.Float("roe"), view.Float("pe_ttm")
				good := view.OK() && !math.IsNaN(roe) && !math.IsNaN(pe) && roe >= minROE && pe > 0 && pe <= maxPE
				toClose, hasClose := kit.MinutesToClose(s)
				closing := hasClose && toClose <= exitBefore

				if x, ok := s.Facts().Exposure(); ok && x.Long.Sellable > 0 && (!good || closing) {
					tag := "quality_lost"
					if closing {
						tag = "pre_close"
					}
					opts := []strat.Opt{strat.Tag(tag), strat.OnSide(strat.Long)}
					if x.Long.Sellable < x.Long.Qty { // part of it is locked by T+N
						opts = append(opts, strat.Amount(x.Long.Sellable))
					}
					_ = s.Exit(opts...)
					return
				}
				if !good || closing || st.triedToday || s.Orders().Count(strat.Long) > 0 {
					return
				}
				if since, ok := kit.MinutesSinceOpen(s); ok && since < skipOpen {
					return
				}
				st.triedToday = true
				_ = s.Enter(strat.Long, strat.Tag("quality"), strat.Notional(stake))
			},
			OnEvent: func(s *strat.StratJob, evt *strat.Event) {
				st := stateOf(s)
				switch evt.Kind {
				case strat.EvtDayRoll:
					st.day, st.triedToday = evt.Day, false
				case strat.EvtCorpAction:
					st.corpEvents++
					log.Info("corporate action", zap.String("strategy", "quality_stock"), zap.String("pair", s.Ins.Symbol))
				case strat.EvtOrderRejected:
					st.rejects[evt.Reject.Reason]++
					if evt.Reject.Enter {
						st.triedToday = true
					}
					log.Warn("order rejected", zap.String("strategy", "quality_stock"), zap.String("pair", s.Ins.Symbol),
						zap.String("reason", evt.Reject.Reason), zap.Bool("enter", evt.Reject.Enter))
				}
			},
		},
	}
}
