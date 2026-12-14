package trader

import (
	"github.com/banbox/banbot/strat/engine"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// TestBacktestRejectedEntryNotifiesOnOrderChange: a strategy that sets a pending flag after OpenOrder and clears
// it in OnOrderChange must be told when the ledger refuses the entry at fill time (insufficient_funds),
// otherwise it waits forever. The refused order ends with OdChgExitFill (as in v0.9.7) and the strategy
// keeps trading afterwards.
func TestBacktestRejectedEntryNotifiesOnOrderChange(t *testing.T) {
	type seen struct {
		chg    int
		filled float64
		tag    string
		reject string
	}
	var events []seen
	opens, fills, rejects := 0, 0, 0
	strat.RegisterStrategy("bl:pending_flag", func(_ *config.RunPolicyConfig) *strat.TradeStrat {
		pending := false
		return &strat.TradeStrat{
			Spec: strat.Spec{
				WarmupNum:     blWarmBars,
				RunTimeFrames: []string{blTF},
				EachMaxLong:   0,
				EachMaxShort:  -1,
			},
			Handlers: strat.Handlers{
				OnBar: func(s *strat.StratJob) {
					if s.Ins.Symbol != blSymbols[0] || s.Env.BarNum%10 != 0 || pending || s.IsWarmUp() {
						return
					}
					cost := 20.0
					if opens == 0 {
						cost = 1e7 // far beyond the wallet: refused at fill with insufficient_funds
					}
					err := engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "dca", LegalCost: cost})
					if err == nil {
						pending = true
						opens++
					}
				},
				OnOrderChange: func(s *strat.StratJob, od *ormo.InOutOrder, chg int) {
					events = append(events, seen{chg, od.Enter.Filled, od.ExitTag, od.Reject()})
					switch chg {
					case strat.OdChgEnterFill:
						pending = false
						fills++
					case strat.OdChgExitFill:
						if od.Enter.Filled == 0 {
							pending = false
							if od.Reject() == "insufficient_funds" {
								rejects++
							}
						}
					}
				},
			},
		}
	})
	oldStrats := blStrategies
	blStrategies = []string{"bl:pending_flag"}
	defer func() { blStrategies = oldStrats }()
	blWith(blVariant{name: "pending_flag", wallet: map[string]float64{"USDT": 100}}, func() {
		blRun(t, blGenBars()[:3000], true)
	})
	if rejects < 1 {
		t.Fatalf("terminal changes for the refused entry = %d, want >=1; opens=%d events=%+v", rejects, opens, events)
	}
	if first := events[1]; first.chg != strat.OdChgExitFill || first.tag != "force_exit" || first.reject != "insufficient_funds" {
		t.Fatalf("first terminal change = %+v, want OdChgExitFill force_exit insufficient_funds", first)
	}
	if fills == 0 || opens < 3 {
		t.Fatalf("strategy stopped trading after the rejection: opens=%d fills=%d events=%+v", opens, fills, events)
	}
}

type endEvt struct {
	chg    int
	tag    string
	filled float64
	status int
}

// runEndStrategy runs one BTC-only strategy through the baseline workload and returns its OnOrderChange log.
func runEndStrategy(t *testing.T, name string, onBar func(s *strat.StratJob, n *int)) []endEvt {
	t.Helper()
	var events []endEvt
	opened := 0
	strat.RegisterStrategy(name, func(_ *config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{
			Spec: strat.Spec{
				WarmupNum:     blWarmBars,
				RunTimeFrames: []string{blTF},
				EachMaxLong:   0,
				EachMaxShort:  0,
			},
			Handlers: strat.Handlers{
				OnBar: func(s *strat.StratJob) {
					if s.Ins.Symbol == blSymbols[0] && !s.IsWarmUp() {
						onBar(s, &opened)
					}
				},
				OnOrderChange: func(s *strat.StratJob, od *ormo.InOutOrder, chg int) {
					events = append(events, endEvt{chg, od.ExitTag, od.Enter.Filled, int(od.Status)})
				},
			},
		}
	})
	oldStrats := blStrategies
	blStrategies = []string{name}
	defer func() { blStrategies = oldStrats }()
	blWith(blVariant{name: name}, func() { blRun(t, blGenBars()[:1500], true) })
	return events
}

func countEnd(events []endEvt, tag string) int {
	n := 0
	for _, e := range events {
		if e.chg == strat.OdChgExitFill && e.tag == tag && e.filled == 0 {
			n++
		}
	}
	return n
}

// An unfilled limit entry that reaches StopBars ends with exactly one OdChgExitFill tagged ent_expire.
func TestBacktestExpiredEntryNotifiesOnOrderChange(t *testing.T) {
	events := runEndStrategy(t, "bl:end_expire", func(s *strat.StratJob, n *int) {
		if *n < 3 && s.Env.BarNum%10 == 0 {
			*n++
			_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "far", Limit: s.Env.Close.Get(0) * 0.5, StopBars: 2, LegalCost: 20})
		}
	})
	if got := countEnd(events, core.ExitTagEntExp); got != 3 {
		t.Fatalf("ent_expire terminal changes = %d, want 3; events=%+v", got, events)
	}
}

// A strategy cancelling its own unfilled limit entry (CloseOrders) is told with OdChgExitFill and its tag.
func TestBacktestCancelledEntryNotifiesOnOrderChange(t *testing.T) {
	events := runEndStrategy(t, "bl:end_cancel", func(s *strat.StratJob, n *int) {
		if *n == 0 {
			*n++
			_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "far", Limit: s.Env.Close.Get(0) * 0.5, LegalCost: 20})
		} else if *n == 1 && s.Env.BarNum%10 == 0 && len(s.Orders().List(0)) > 0 {
			*n++
			_ = engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "my_cancel", Dirt: core.OdDirtBoth})
		}
	})
	if got := countEnd(events, "my_cancel"); got != 1 {
		t.Fatalf("my_cancel terminal changes = %d, want 1; events=%+v", got, events)
	}
}

// A pure Stop entry (a trigger price, no limit) that never triggers ends with ent_expire at its explicit StopBars,
// like a limit entry; without StopBars it stays pending (stop_enter_bars applies to limit entries only).
func TestBacktestPureStopEntryHonorsStopBars(t *testing.T) {
	for _, tc := range []struct {
		name     string
		stopBars int
		want     int
	}{{"bl:end_stop_bars", 2, 3}, {"bl:end_stop_nobars", 0, 0}} {
		events := runEndStrategy(t, tc.name, func(s *strat.StratJob, n *int) {
			if *n < 3 && s.Env.BarNum%10 == 0 {
				*n++
				// a breakout buy 50% above the market is never triggered
				_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "far_stop", Stop: s.Env.Close.Get(0) * 1.5, StopBars: tc.stopBars, LegalCost: 20})
			}
		})
		if got := countEnd(events, core.ExitTagEntExp); got != tc.want {
			t.Errorf("%s: ent_expire terminal changes = %d, want %d; events=%+v", tc.name, got, tc.want, events)
		}
	}
}
