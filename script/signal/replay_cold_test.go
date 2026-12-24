package signal_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/script/signal"
)

type coldBars struct {
	csvBars
	delay time.Duration
}

func (b coldBars) ClosedBars(ctx context.Context, pair, tf string, open int64, limit int) ([]map[string]any, error) {
	select {
	case <-time.After(b.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return b.csvBars.ClosedBars(ctx, pair, tf, open, limit)
}

// The first test on data the host still has to fetch is not cut off by the fetch: the script gets its own time, and
// data that does not arrive at all is reported as loading.
func TestReplayOnColdData(t *testing.T) {
	bars := loadBars(t)
	first, end := bars.span()
	signal.SetReplayTimeout(t, 2*time.Second)
	spec, err := signal.CompileRule("main", ruleOf(t, "r", src("r", `function onBar(ctx){}`),
		signal.Activation{Pairs: []string{btc}, Capabilities: allCaps, TimeFrames: []string{"15m"}}))
	if err != nil {
		t.Fatal(err)
	}
	run := func(delay time.Duration) *signal.ReplayResult {
		res, err := signal.Replay(context.Background(), signal.ReplayInput{Spec: spec, Bars: coldBars{bars, delay},
			FromMS: first + 2*86400_000, ToMS: end})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	// two windows (15m, 1h price) of 1.5 s each would leave a shared limit nothing for the script
	if res := run(900 * time.Millisecond); res.Evaluations == 0 {
		t.Fatalf("slow load: %+v", res.Incomplete)
	}
	res := run(10 * time.Second)
	if res.Evaluations != 0 || !slices.Contains(res.Incomplete, "historical data is still loading: run the test again in a minute") {
		t.Fatalf("data that never arrives: %+v", res)
	}
}
