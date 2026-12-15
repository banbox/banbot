package entry

// Scenario: `screen` on a daily policy over stored daily bars, asked at an as-of that is not on a day boundary: the
// default start of the preview replay is a day boundary, and a start that is not one reports why it holds no
// decision, on both databases.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg"
)

// e2eRoundClock is a spot market round the clock (no sessions, UTC).
func e2eRoundClock(env *e2eEnv, base string) *banexg.Market {
	m := e2eUSStock(env, base, false)
	m.Sessions, m.TimeZone = nil, "UTC"
	return m
}

func TestE2EScreenDefaultFromUnalignedAsOf(t *testing.T) {
	e2eRun(t, "screen_default_from", func(env *e2eEnv) *e2eSetup {
		var markets []*banexg.Market
		for _, base := range []string{"FA", "FB", "FC", "FD"} {
			markets = append(markets, e2eRoundClock(env, base))
		}
		venue := env.Venue("alpaca", banexg.MarketSpot, markets...)
		inss := env.Seed(venue)
		from := time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
		to := time.Date(2024, 5, 15, 0, 0, 0, 0, time.UTC).UnixMilli()
		var symbols []string
		for i, m := range markets {
			ins := inss[m.Symbol]
			symbols = append(symbols, ins.Symbol)
			i := i
			var days []e2eBar
			for ms := from; ms < to; ms += dayMS {
				d := float64((ms - from) / dayMS)
				p := 100 + float64(i+1)*d*0.3 + float64(int64(d*7+float64(i*3))%5)
				days = append(days, e2eBar{MS: ms, O: p, H: p + 1, L: p - 1, C: p})
			}
			env.InsertBars(ins, "1d", days)
		}
		cfg := fmt.Sprintf(`
markets:
  m: {venue: alpaca, type: spot, profile: us_stock, asset: [stock]}
base_currency: USD
wallet_amounts: {USD: 1000000}
execution: {mode: weights, funding_policy: explicit-zero}
data: {pit_policy: static-approximation}
run_policy:
  - name: screened
    id: screened
    engine: factor
    run_timeframes: [1d]
    portfolio: {k: 1, long_notional: 1, short_notional: 0, mode: full}
    prices: {source: kline, timeframe: 1d, field: close}
    decision: {expiry_ms: 100000000}
    pairs: [%s]
    expressions:
      schema_version: 1
      timeframe: 1d
      bindings:
        kline: {source: kline, timeframe: 1d}
      outputs:
        mom: "cs.zscore(ts.return(kline.close, 3))"
    screen:
      steps:
        - {name: above_mean, expr: "kline.close > ts.sma(kline.close, 4)"}
      rank: {expr: "ts.return(kline.close, 3)", order: desc}
      top: 2
`, strings.Join(symbols, ", "))
		setup := &e2eSetup{Config: cfg, TimeStart: "20240401", TimeEnd: "20240501", Venues: []string{"alpaca"}}
		setup.RawOut = func(t *testing.T, out string) string {
			opts := RunOptions{Process: Process{Load: config.LoadOptions{NoDefault: true, DataDir: env.DataDir, ConfigData: env.configText(setup)}, NetOff: true}}
			ctx := context.Background()
			asOf := time.Date(2024, 5, 10, 7, 13, 0, 0, time.UTC)
			wantDecision := time.Date(2024, 5, 10, 0, 0, 0, 0, time.UTC).UnixMilli()
			// the default start is a day boundary: the decisions of the replay are the ones of the stored daily bars
			got, err := QueryScreen(ctx, opts, ScreenRequest{AsOf: asOf.Format(time.RFC3339)})
			if err != nil || got.DecisionTimeMS != wantDecision || len(got.Selected) == 0 {
				t.Fatalf("default start: %+v %v", got, err)
			}
			// a start that is not a day boundary holds no decision; the error names the reason and a start that works
			_, err = QueryScreen(ctx, opts, ScreenRequest{AsOf: asOf.Format(time.RFC3339), From: "2024-03-20T03:17:00Z"})
			var nd *NoDecisionError
			if !errors.As(err, &nd) || nd.Reason != NoDecisionFromNotAligned || nd.IntervalMS != dayMS || nd.EarliestFromMS%dayMS != 0 {
				t.Fatalf("unaligned start: %v", err)
			}
			again, err := QueryScreen(ctx, opts, ScreenRequest{AsOf: asOf.Format(time.RFC3339), From: rfc3339(nd.EarliestFromMS)})
			if err != nil || again.DecisionTimeMS != wantDecision {
				t.Fatalf("earliest start %d: %+v %v", nd.EarliestFromMS, again, err)
			}
			return fmt.Sprintf("decision=%d selected=%d", got.DecisionTimeMS, len(got.Selected))
		}
		return setup
	})
}
