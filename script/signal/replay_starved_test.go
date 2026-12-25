//go:build linux || darwin

package signal_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/script/signal"
)

// An evaluation that ran out of time while waiting is not an error of the script: the test lists it as not done.
func TestReplayListsStarvedEvaluationsAsIncomplete(t *testing.T) {
	bars := loadBars(t)
	first, end := bars.span()
	act := signal.Activation{Pairs: []string{btc}, Capabilities: allCaps, TimeFrames: []string{"15m"}}
	spec, err := signal.CompileRule("main", ruleOf(t, "r", src("r", `function onBar(ctx){ ctx.ta.slow(); for (let i=0;i<1000;i++){} }`), act))
	if err != nil {
		t.Fatal(err)
	}
	res, err := signal.Replay(context.Background(), signal.ReplayInput{Spec: spec, Bars: bars, FromMS: first + 2*86400_000, ToMS: end,
		MaxEvaluations: 2, Indicators: func(string, string, []map[string]any) any {
			// waits past the call budget of a replay (5 s) without using the CPU
			return map[string]any{"slow": func() { time.Sleep(5300 * time.Millisecond) }}
		}})
	if err != nil {
		t.Fatal(err)
	}
	if res.StarvedEvaluations != 2 || res.Evaluations != 0 || len(res.Errors) != 0 {
		t.Fatalf("starved %d evaluations %d errors %v", res.StarvedEvaluations, res.Evaluations, res.Errors)
	}
	if len(res.Incomplete) == 0 || !strings.Contains(res.Incomplete[len(res.Incomplete)-1], "2 evaluations could not run") {
		t.Fatalf("incomplete %v", res.Incomplete)
	}
}
