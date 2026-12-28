package examples

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/log"
	ta "github.com/banbox/banta"
	"go.uber.org/zap"
)

// Bounds of AIEntry: at most half of a normal entry, with a stop 0.5% to 3% away from the price.
const (
	aiEntrySize    = 0.5
	aiEntryMinStop = 0.005
	aiEntryMaxStop = 0.03
)

// AIEntry asks a model for an entry (ai_advice.propose) whenever it holds nothing, and closes the position after a
// fixed number of bars or at the stop the entry came with. Without propose.enabled it never trades. The model picks
// the direction, a ratio of the bounded size and the stop; everything else is decided here and by the framework.
//
// The one fact it shows the model besides the price history the framework adds is the fast moving average relative to
// the slow one.
//
// Params: hold (bars a position is kept, default 12).
func AIEntry(pol *config.RunPolicyConfig) *strat.TradeStrat {
	hold := pol.DefInt("hold", 12, core.PNorm(4, 48))
	pol.Require(hold >= 1, "hold must be at least 1")
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum:    strat.ProposalBars + 2,
			EachMaxLong:  1,
			EachMaxShort: 1,
		},
		Handlers: strat.Handlers{
			OnBar: func(s *strat.StratJob) {
				fast, slow := ta.SMA(s.Env.Close, 12).Get(0), ta.SMA(s.Env.Close, 48).Get(0)
				orders := s.Orders().List(strat.Both)
				if len(orders) > 0 {
					if s.NowMS()-orders[0].RealEnterMS() >= int64(hold)*s.Env.TFMSecs {
						_ = s.Exit(strat.Tag("ai_held"))
					}
					return
				}
				if slow != slow || slow <= 0 { // not enough bars yet
					return
				}
				s.Propose(strat.ProposeSpec{Tag: "ai", SizeRate: aiEntrySize, MinStopDist: aiEntryMinStop, MaxStopDist: aiEntryMaxStop,
					Facts: map[string]float64{"fast_over_slow": fast/slow - 1}})
			},
			OnProposal: func(s *strat.StratJob, p *strat.Proposal) {
				if p.Action() == "none" {
					return // the reason is recorded with the advice
				}
				if err := s.EnterProposal(p); err != nil {
					log.Info("proposal not entered", zap.String("strategy", "ai_entry"), zap.String("pair", s.Ins.Symbol), zap.String("reason", err.Short()))
				}
			},
		},
	}
}
