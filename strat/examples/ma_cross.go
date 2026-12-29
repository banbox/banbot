// Package examples holds the built-in example strategies (strategy group "examples"). They use only the
// generic strategy API, so the same code runs on every market; the market is chosen in the configuration.
// Each file is a minimal, runnable pattern and is exercised by a test (biz/examples_*_test.go, examples_test.go).
package examples

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/log"
	ta "github.com/banbox/banta"
	"go.uber.org/zap"
)

func init() {
	strat.AddStratGroup("examples", map[string]strat.FuncMakeStrat{
		"ma_cross":         MACross,
		"ai_entry":         AIEntry,
		"quality_stock":    QualityStock,
		"multi_tf":         MultiTF,
		"session_breakout": SessionBreakout,
		"rank_pick":        RankPick,
		"ws_flow":          WsFlow,
		"derived_spread":   DerivedSpread,
	})
}

// MACross is a moving-average cross strategy that runs unchanged on crypto, stock and futures markets.
//
// Entries: a fast SMA crossing above the slow one opens a long, crossing below opens a short, but only where
// job.Rules().ShortAllowed (a spot or A-share market never sees a short order). Exits follow the state, not the
// cross: a long is closed while fast < slow and a short while fast > slow, so an exit the market refused (T+1
// lock, suspension) is simply retried on the next bar.
//
// Sizing is left to the framework: the stake is an amount in the account base currency (`stake` param, default
// the stake_amount of the configuration), converted by the framework into lots/steps of the instrument.
// A refused order arrives as strat.EvtOrderRejected in OnEvent; the strategy logs it and carries on.
//
// Params: fast (default 5), slow (default 20), stake (base currency, 0 = configured stake).
func MACross(pol *config.RunPolicyConfig) *strat.TradeStrat {
	fast := pol.DefInt("fast", 5, core.PNorm(3, 10))
	slow := pol.DefInt("slow", 20, core.PNorm(15, 60))
	stake := pol.Def("stake", 0, nil)
	pol.Require(fast >= 1 && fast < slow, "fast must be at least 1 and smaller than slow")
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum:    slow + 2,
			EachMaxLong:  1,
			EachMaxShort: 1,
		},
		Handlers: strat.Handlers{
			OnBar: func(s *strat.StratJob) {
				closes := s.Env.Close
				fastMA, slowMA := ta.SMA(closes, fast), ta.SMA(closes, slow)
				f, sl := fastMA.Get(0), slowMA.Get(0)
				if f != f || sl != sl { // NaN: not enough bars yet
					return
				}
				if f < sl && s.Orders().Count(strat.Long) > 0 {
					_ = s.Exit(strat.OnSide(strat.Long), strat.Tag("ma_down"))
				}
				if f > sl && s.Orders().Count(strat.Short) > 0 {
					_ = s.Exit(strat.OnSide(strat.Short), strat.Tag("ma_up"))
				}
				switch ta.Cross(fastMA, slowMA) {
				case 1:
					if s.Orders().Count(strat.Long) == 0 {
						_ = s.Enter(strat.Long, strat.Tag("ma_up"), strat.Notional(stake))
					}
				case -1:
					if s.Facts().Rules().ShortAllowed && s.Orders().Count(strat.Short) == 0 {
						_ = s.Enter(strat.Short, strat.Tag("ma_down"), strat.Notional(stake))
					}
				}
			},
			OnEvent: func(s *strat.StratJob, evt *strat.Event) {
				if evt.Kind != strat.EvtOrderRejected {
					return
				}
				r := evt.Reject
				log.Warn("order rejected", zap.String("strategy", "ma_cross"), zap.String("pair", s.Ins.Symbol),
					zap.String("reason", r.Reason), zap.Bool("enter", r.Enter), zap.Bool("short", r.Short),
					zap.String("tag", r.Tag), zap.Float64("cost", r.Cost), zap.Float64("qty", r.Qty))
			},
		},
	}
}
