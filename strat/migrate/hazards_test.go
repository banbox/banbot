package migrate

import (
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
