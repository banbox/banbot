package strat

import (
	"fmt"
	"testing"

	"github.com/banbox/banbot/orm"
	ta "github.com/banbox/banta"
)

// dispatchBenchState builds a registry of sids x timeframes primary jobs for one account.
func dispatchBenchState(b testing.TB, sids int, withEvents bool) (*State, []*StratJob, []*orm.DataSeries) {
	b.Helper()
	state := NewState()
	byEnv := map[EnvKey]map[string]*StratJob{}
	state.accJobs["default"] = byEnv
	var jobs []*StratJob
	var events []*orm.DataSeries
	for i := range sids {
		sid := int32(i + 1)
		ins := &orm.Instrument{ID: sid, Symbol: fmt.Sprintf("S%d/USDT", sid)}
		env, err := ta.NewBarEnv("fixture", "linear", ins.Symbol, "1h")
		if err != nil {
			b.Fatal(err)
		}
		env.MaxCache = 512
		strat := &TradeStrat{
			Spec: Spec{
				Name: "bench",
			},
			Handlers: Handlers{
				OnData: func(*StratJob, *DataEvent) {},
			},
		}
		if withEvents {
			strat.OnEvent = func(*StratJob, *Event) {}
		}
		job := &StratJob{rt: &jobRuntime{state: state}, Ins: ins, Env: env, TimeFrame: "1h", Strat: strat, Account: "default",
			TPMaxs: map[int64]float64{}, CloseLong: true, CloseShort: true}
		byEnv[EnvKey{Sid: sid, TF: "1h"}] = map[string]*StratJob{"bench": job}
		jobs = append(jobs, job)
		const hour int64 = 3600000
		price := 100 + float64(i%7)
		events = append(events, &orm.DataSeries{Source: "kline", Sid: sid, Ins: ins, TimeFrame: "1h", TimeMS: hour, EndMS: 2 * hour,
			Closed: true, Values: map[string]any{"open": price, "high": price + 1, "low": price - 1, "close": price, "volume": 100.0}})
	}
	state.jobsSnapshotDirty.Store(true)
	return state, jobs, events
}

// BenchmarkBarDispatch is the per-bar fixed cost of the runtime path: registry lookup, SetData, BeforeBar/AfterBar.
func BenchmarkBarDispatch(b *testing.B) {
	for _, withEvents := range []bool{false, true} {
		b.Run(fmt.Sprintf("events-%v", withEvents), func(b *testing.B) {
			state, _, events := dispatchBenchState(b, 500, withEvents)
			b.ReportAllocs()
			b.ResetTimer()
			n := 0
			for b.Loop() {
				evt := events[n%len(events)]
				n++
				jobs := state.JobMapView("default", EnvKey{Sid: evt.Sid, TF: evt.TimeFrame})
				for _, job := range jobs {
					job.Eng().SetData(evt)
					job.Eng().BeforeBar(evt)
					job.Eng().AfterBar(evt)
				}
			}
		})
	}
}

// BenchmarkJobLookup isolates the registry lookup of the bar path.
func BenchmarkJobLookup(b *testing.B) {
	state, _, events := dispatchBenchState(b, 500, false)
	b.ReportAllocs()
	n := 0
	for b.Loop() {
		evt := events[n%len(events)]
		n++
		if len(state.JobMapView("default", EnvKey{Sid: evt.Sid, TF: evt.TimeFrame})) != 1 {
			b.Fatal("job lost")
		}
	}
}
