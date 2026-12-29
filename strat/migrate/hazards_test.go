package migrate

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestHazardsReported(t *testing.T) {
	src := `package p
import "github.com/banbox/banbot/strat"
var _ = &strat.TradeStrat{Name: "x"}
func f(s *strat.StratJob, ev int) {
	onCheckExit := func(job *strat.StratJob) *strat.ExitReq { return nil }
	_ = onCheckExit
	if ev == strat.OdChgNew {
	}
	_ = &strat.EnterReq{StopLoss: -0.05}
}
`
	_, res, err := MigrateSource("p.go", []byte(src))
	if err != nil {
		t.Fatal(err)
	}
	var all []string
	for _, it := range res.Skipped {
		all = append(all, it.Reason)
	}
	for _, it := range res.Review {
		all = append(all, it.Reason)
	}
	joined := strings.Join(all, "\n")
	for _, want := range []string{"local function variable onCheckExit", "OdChgNew is never dispatched", "NEG_STOP_PARAM"} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing hazard %q in:\n%s", want, joined)
		}
	}
}

// The note is for values that can be negative, not for computed stop prices.
func TestNegStopOnlyWhereTheValueCanBeNegative(t *testing.T) {
	src := `package p
import (
	"math"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
)
type cfg struct{ unit float64 }
func f(pol *config.RunPolicyConfig, c, atr, stopDist float64, g cfg) {
	sl := pol.Def("sl", 0.05, nil)
	pips := pol.DefInt("pips", 20, nil)
	stop := c - 2*atr
	guarded := math.Abs(sl)
	_ = &strat.EnterReq{StopLoss: c - 2*atr}                 // ok: price
	_ = &strat.EnterReq{StopLoss: stop, TakeProfit: c * 1.1} // ok: price
	_ = &strat.EnterReq{StopLossVal: atr * 2}                // ok
	_ = &strat.EnterReq{StopLossVal: stopDist}               // ok: the name alone says nothing
	_ = &strat.EnterReq{StopLoss: c * (1 - sl)}              // ok: price next to the current one
	_ = &strat.EnterReq{StopLossVal: g.unit}                 // ok
	_ = &strat.TradeStrat{Name: "x", StopLoss: guarded}      // ok: math.Abs
	_ = &cfg{unit: 1}
	_ = &strat.EnterReq{StopLoss: -0.05}                     // flag
	_ = &strat.EnterReq{StopLoss: sl}                        // flag: a parameter used as a price
	_ = &strat.EnterReq{StopLossVal: c * float64(pips)}      // flag
	_ = &strat.EnterReq{TakeProfitVal: -atr}                 // flag
	_ = &strat.TradeStrat{Name: "x", StopLoss: sl}           // flag
	st := &strat.TradeStrat{Name: "y"}
	st.TakeProfit = pol.Def("tp", 0.1, nil) // flag
}
`
	_, res, err := MigrateSource("p.go", []byte(src))
	if err != nil {
		t.Fatal(err)
	}
	var want []int
	for i, line := range strings.Split(src, "\n") {
		if strings.Contains(line, "// flag") {
			want = append(want, i+1)
		}
	}
	var got []int
	for _, it := range res.Review {
		if it.Rule == RuleNegStopParam {
			got = append(got, it.Line)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("flagged lines %v, want %v", got, want)
	}
}

// One note per site and rule, whatever the number of passes, and none lost when the last pass edits nothing.
func TestReviewNotesAreStable(t *testing.T) {
	files, err := filepath.Glob("testdata/corpus/old/*/*.go.txt")
	if err != nil || len(files) == 0 {
		t.Fatal(files, err)
	}
	for _, name := range files {
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		out, res, err := MigrateSource(strings.TrimSuffix(name, ".txt"), src)
		if err != nil {
			continue // a sample that does not parse
		}
		seen := map[string]bool{}
		for _, it := range res.Review {
			key := fmt.Sprint(it.Rule, " ", it.Line, " ", it.Reason)
			if seen[key] {
				t.Errorf("%s: duplicate note %s", name, key)
			}
			seen[key] = true
		}
		// migrating the result again edits nothing and still reports what is left to look at
		_, again, err := MigrateSource(strings.TrimSuffix(name, ".txt"), out)
		if err != nil {
			t.Fatal(name, err)
		}
		if again.Changed {
			t.Fatalf("%s: not idempotent", name)
		}
		for _, it := range again.Review {
			if !slices.ContainsFunc(res.Review, func(first Item) bool { return first.Rule == it.Rule && first.NewLine == it.NewLine }) {
				t.Errorf("%s: note %s at line %d only appears on the second run", name, it.Rule, it.NewLine)
			}
		}
	}
}
