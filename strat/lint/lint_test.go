package lint

import "testing"

func rules(src string) map[string]int {
	out := map[string]int{}
	for _, f := range Check("s.go", []byte(src)) {
		out[f.Rule]++
	}
	return out
}

func TestRules(t *testing.T) {
	cases := []struct {
		name, src string
		want      map[string]int
	}{
		{"info order dropped", `package p
func f() { _ = strat.DataHandlers{Info: func(s *strat.StratJob, d *strat.DataEvent) { s.Enter(strat.Long) }} }`, map[string]int{RuleInfoCallbackOrder: 1, RuleNoExitPath: 1}},
		{"info order processed", `package p
func f() { _ = strat.DataHandlers{Info: func(s *strat.StratJob, d *strat.DataEvent) { defer orders.ProcessJobOrders(s); s.Enter(strat.Long); s.Exit() }} }`, map[string]int{}},
		{"OdChgNew", `package p
func f() { _ = chg == strat.OdChgNew; s.Exit() }`, map[string]int{RuleOdChgNew: 1}},
		{"pure stop", `package p
func f(s *strat.StratJob) { s.Enter(strat.Long, strat.Stop(1)); s.Exit() }`, map[string]int{RulePureStopNoBars: 1}},
		{"stop with bars", `package p
func f(s *strat.StratJob) { s.Enter(strat.Long, strat.Stop(1), strat.StopBars(2)); s.Exit() }`, map[string]int{}},
		{"dist given price", `package p
func f(s *strat.StratJob, close, atr float64) { stop := close - atr*2; s.Enter(strat.Long, strat.StopLossDist(stop)) }`, map[string]int{RuleStopPriceMixup: 1}},
		{"dist from pct is fine", `package p
func f(s *strat.StratJob, close float64) { s.Enter(strat.Long, strat.StopLossDist(close*0.02)) }`, map[string]int{}},
		{"dist as difference is fine", `package p
func f(s *strat.StratJob, close, stop float64) { s.Enter(strat.Long, strat.StopLossDist(close-stop)) }`, map[string]int{}},
		{"exit trigger distance as price", `package p
func f(od *ormo.InOutOrder, atr float64) { od.SetStopLoss(&ormo.ExitTrigger{Price: atr * 2}); s.Enter(strat.Long) }`, map[string]int{RuleStopPriceMixup: 1}},
		{"highest includes current", `package p
func f(e *ta.BarEnv, atr float64) { if e.Close.Get(0) >= ta.Highest(e.High, 20).Get(0)+0.1*atr { s.Enter(strat.Long); s.Exit() } }`, map[string]int{RuleHighestCurrent: 1}},
		{"highest previous window", `package p
func f(e *ta.BarEnv, atr float64) { if e.Close.Get(0) > ta.Highest(e.High, 20).Back(1).Get(0) { s.Enter(strat.Long); s.Exit() } }`, map[string]int{}},
		{"dead indicator", `package p
func f(e *ta.BarEnv) bool { stLine := 0.0; return e.Close.Get(0) > stLine }`, map[string]int{RuleConstantIndicator: 1}},
		{"zero parameter default is fine", `package p
func f(e *ta.BarEnv) bool { minVol := 0.0; return e.Close.Get(0) > minVol }`, map[string]int{}},
		{"no exit", `package p
func f(s *strat.StratJob) { s.Enter(strat.Long) }`, map[string]int{RuleNoExitPath: 1}},
		{"stop-loss option is an exit", `package p
func f(s *strat.StratJob) { s.Enter(strat.Long, strat.StopLossDist(3)) }`, map[string]int{}},
		{"unparsable", `not go`, map[string]int{}},
	}
	for _, c := range cases {
		got := rules(c.src)
		for r, n := range c.want {
			if got[r] != n {
				t.Errorf("%s: rule %s = %d, want %d (all %v)", c.name, r, got[r], n, got)
			}
		}
		for r := range got {
			if _, ok := c.want[r]; !ok {
				t.Errorf("%s: unexpected rule %s (all %v)", c.name, r, got)
			}
		}
	}
}
