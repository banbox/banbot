package stratjs

import (
	"errors"

	"github.com/banbox/banexg/log"
	"go.uber.org/zap/zapcore"

	"testing"

	"github.com/banbox/banbot/script"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

// Same-feed comparison of the JS DualMA example (examples/ma_cross.js) against
// the native Go DualMA callback, both fed through feedBar. Signals are recorded,
// never executed.

// dualMAJob builds a JS-backed job (native=false) or the native Go equivalent.
func dualMAJob(tb testing.TB, native bool, signals *int) *strat.StratJob {
	tb.Helper()
	if native {
		ts := &strat.TradeStrat{Handlers: strat.Handlers{OnData: func(job *strat.StratJob, ev *strat.DataEvent) {
			if ev.Float64("close") != job.Env.Close.Get(0) {
				tb.Fatal("callback lost input")
			}
			if c := ta.Cross(ta.SMA(job.Env.Close, 5), ta.SMA(job.Env.Close, 20)); c == 1 || c == -1 {
				*signals++
			}
		}}}
		return newScriptJob(tb, ts, "BTC/USDT")
	}
	env := newScriptEnv(tb)
	env.put("dual_ma", dualMAScript)
	setLegacyAuth(env.state, func(*strat.StratJob, string, string, script.Intent) error {
		*signals++
		return errors.New("recorded")
	})
	ts, bad := env.state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:dual_ma"})
	if bad != nil {
		tb.Fatal(bad)
	}
	return newScriptJob(tb, ts, "BTC/USDT")
}

func benchDualMA(b *testing.B, native bool) {
	log.SetLevel(zapcore.ErrorLevel) // rejected recorded intents warn once per signal
	var signals int
	job := dualMAJob(b, native, &signals)
	for bar := 1; bar <= 64; bar++ { // warm indicator state and the runtime pool
		feedBar(b, job, bar)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		feedBar(b, job, 65+i)
	}
	b.ReportMetric(float64(signals), "signals")
}

func BenchmarkJSDualMA(b *testing.B)     { benchDualMA(b, false) }
func BenchmarkNativeDualMA(b *testing.B) { benchDualMA(b, true) }
