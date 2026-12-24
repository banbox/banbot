package engine

import (
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// A live entry with protection and no price within the age bound is not sent: its stop could not be computed.
func TestEntryWithoutFreshPriceIsNotSentUnprotected(t *testing.T) {
	for _, short := range []bool{false, true} {
		for _, stale := range []bool{false, true} {
			job, _ := sizingJob(t, banexg.MarketLinear)
			jobStateOf(job).BindAccountBridge(&fakeBridge{})
			if stale {
				now := int64(1_700_000_060_000)
				clock := btime.NewClockState(true, nil)
				clock.SetTimeMS(now)
				job.Env.TimeStop = now - 600_000
				prices := marketstate.NewPriceState()
				prices.SetDecisionBound(marketstate.DecisionPriceMaxAgeMS, clock.TimeMS)
				Of(job).BindRuntimeMarket(prices, clock)
			}
			req := strat.EnterReq{Tag: "t", Short: short, LegalCost: 500, StopLossVal: 100}
			err := Of(job).SubmitEnter(&req)
			queued := Of(job).PendingEntryCount()
			if stale {
				if err == nil || queued != 0 {
					t.Fatalf("short=%v: stale entry queued=%d err=%v stop=%v", short, queued, err, req.StopLoss)
				}
				continue
			}
			want := 1900.0
			if short {
				want = 2100
			}
			if err != nil || queued != 1 || req.StopLoss != want {
				t.Fatalf("short=%v: fresh entry queued=%d err=%v stop=%v", short, queued, err, req.StopLoss)
			}
		}
	}
}
