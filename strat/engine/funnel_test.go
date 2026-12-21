package engine

import (
	"math"
	"reflect"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	ta "github.com/banbox/banta"
)

// hiddenFunnelHost is a Host that does not record the funnel: embedding the interface exposes Host's methods only.
type hiddenFunnelHost struct{ strat.Host }

// runFunnelJob feeds bars closed bars to one OnBar job (the first warm bars are warm-up) and returns what the
// strategy queued, as the order requests the engine would execute.
func runFunnelJob(t *testing.T, host func(*State) strat.Host, bars, warm int) (*State, []string) {
	t.Helper()
	state := NewState()
	ins := &orm.Instrument{ID: 1, Symbol: "BTC/USDT"}
	env, err := ta.NewBarEnv("fixture", "linear", ins.Symbol, "1h")
	if err != nil {
		t.Fatal(err)
	}
	env.MaxCache = 64
	n := 0
	stg := &strat.TradeStrat{
		Spec: strat.Spec{Name: "funnel"},
		Handlers: strat.Handlers{
			OnBar: func(s *strat.StratJob) {
				n++
				_ = s.Feeds().Env("ETH/USDT", "1h") // no such reference: counted as missing
				if n%2 == 0 {
					_ = s.Enter(strat.Long, strat.Tag("t"))
				}
				if n%5 == 0 {
					_ = s.Enter(strat.Long) // no tag: refused before queueing
				}
			},
		},
	}
	job := jobWith(&strat.StratJob{Ins: ins, Env: env, TimeFrame: "1h", Strat: stg, Account: "default"}, strat.Runtime{Host: host(state)})
	Of(job).Eng().SetWarmUp(true)
	var queued []string
	const hour int64 = 3600000
	for i := 1; i <= bars; i++ {
		if i == warm+1 {
			Of(job).Eng().SetWarmUp(false)
		}
		at := int64(i) * hour
		if err := env.OnBar(at, 100, 101, 99, 100, 10, 0, 0, 0); err != nil {
			t.Fatal(err)
		}
		Of(job).Eng().DeliverMain(Of(job).Eng().SetData(&orm.DataSeries{Source: "kline", Sid: 1, TimeFrame: "1h", TimeMS: at, EndMS: at + hour,
			Closed: true, Values: map[string]any{"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0, "volume": 10.0}}))
		enters, _ := Of(job).Eng().DrainOrderRequests()
		for _, q := range enters {
			queued = append(queued, q.Tag+"@"+string(rune('0'+i%10)))
		}
	}
	return state, queued
}

func TestEntryFunnelCountsWithoutChangingTheRun(t *testing.T) {
	const bars, warm = 20, 6
	state, withFunnel := runFunnelJob(t, func(s *State) strat.Host { return s }, bars, warm)
	got := state.EntryFunnel()
	// bars 7..20 (14 bars) are live; the strategy enters on even callbacks (10) and without a tag every 5th (4)
	want := strat.EntryFunnel{MainBars: bars, WarmBars: warm, EnterCalls: 14, EnterWarm: 3 + 1, EnterErrors: 4, RefMissing: bars}
	if got != want {
		t.Fatalf("funnel = %+v, want %+v", got, want)
	}
	rejects := state.RejectCounts()
	if len(rejects) == 0 && len(withFunnel) == 0 {
		t.Fatal("the entries neither queued nor were rejected by a pre-check: the test would prove nothing")
	}
	// the same run on a Host that does not count produces the identical queued requests and counts nothing
	hidden, without := runFunnelJob(t, func(s *State) strat.Host { return hiddenFunnelHost{s} }, bars, warm)
	if !reflect.DeepEqual(withFunnel, without) {
		t.Fatalf("queued entries differ with and without the funnel: %v vs %v", withFunnel, without)
	}
	if !reflect.DeepEqual(rejects, hidden.RejectCounts()) {
		t.Fatalf("refusals differ with and without the funnel: %v vs %v", rejects, hidden.RejectCounts())
	}
	if f := hidden.EntryFunnel(); f != (strat.EntryFunnel{}) {
		t.Fatalf("a Host without the extension must count nothing, got %+v", f)
	}
}

// enterJob is a live (not warm-up) job on a counting Host; plan binds it as an inspection job instead.
func enterJob(t *testing.T, plan bool) (*strat.StratJob, *State) {
	t.Helper()
	state := NewState()
	ins := &orm.Instrument{ID: 1, Symbol: "BTC/USDT"}
	env, err := ta.NewBarEnv("fixture", "linear", ins.Symbol, "1h")
	if err != nil {
		t.Fatal(err)
	}
	env.MaxCache = 64
	stg := &strat.TradeStrat{Spec: strat.Spec{Name: "funnel"}, Handlers: strat.Handlers{OnBar: func(*strat.StratJob) {}}}
	job := &strat.StratJob{Ins: ins, Env: env, TimeFrame: "1h", Strat: stg, Account: "default"}
	if plan {
		p := strat.NewPlanJob(stg, env, ins, "1h", "default")
		Of(p.Job).Eng().SetRuntime(strat.Runtime{Plan: p, Host: state})
		return p.Job, state
	}
	return jobWith(job, strat.Runtime{Host: state}), state
}

// Every way an Enter request can stop before it is queued must still leave "requested" in the funnel (EnterCalls and
// EnterErrors), so a strategy that asks for entries but writes the call wrongly is never read as "never asked".
func TestEntryFunnelCountsEveryEarlyReturn(t *testing.T) {
	nan := math.NaN()
	cases := []struct {
		name    string
		plan    bool
		do      func(*strat.StratJob) *errs.Error
		badOpts int64
	}{
		{name: "bad side", do: func(j *strat.StratJob) *errs.Error { return j.Enter(strat.Both, strat.Tag("x")) }, badOpts: 1},
		{name: "mutually exclusive sizes", do: func(j *strat.StratJob) *errs.Error {
			return j.Enter(strat.Long, strat.Tag("x"), strat.Amount(1), strat.Cost(1))
		}, badOpts: 1},
		{name: "option that does not apply to Enter", do: func(j *strat.StratJob) *errs.Error {
			return j.Enter(strat.Long, strat.Tag("x"), strat.Rate(0.5))
		}, badOpts: 1},
		{name: "NaN option", do: func(j *strat.StratJob) *errs.Error {
			return j.Enter(strat.Long, strat.Tag("x"), strat.Amount(nan))
		}, badOpts: 1},
		{name: "missing tag", do: func(j *strat.StratJob) *errs.Error { return j.Enter(strat.Long) }},
		{name: "nil request", do: func(j *strat.StratJob) *errs.Error { return Of(j).Eng().SubmitEnter(nil) }},
		{name: "request value out of range", do: func(j *strat.StratJob) *errs.Error {
			return j.Enter(strat.Long, strat.Tag("x"), strat.Risk(2))
		}},
		{name: "direction disabled", do: func(j *strat.StratJob) *errs.Error {
			Of(j).Eng().SetOpenLimits(-1, 0)
			return j.Enter(strat.Long, strat.Tag("x"))
		}},
		{name: "planning job", plan: true, do: func(j *strat.StratJob) *errs.Error { return j.Enter(strat.Long, strat.Tag("x")) }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			job, state := enterJob(t, c.plan)
			Of(job).Eng().SetWarmUp(false)
			if err := c.do(job); err == nil {
				t.Fatal("the call was expected to be refused with an error")
			}
			got := state.EntryFunnel()
			want := strat.EntryFunnel{EnterCalls: 1, EnterErrors: 1, EnterBadOpts: c.badOpts}
			if got != want {
				t.Fatalf("funnel = %+v, want %+v", got, want)
			}
			if r := got.EnterCalls - got.EnterWarm; r != 1 {
				t.Fatalf("a live refused request must count as live, got %d", r)
			}
		})
	}
}

// A request that is built but refused by a market rule is counted as requested, not as an error; its reason is the
// typed rejection count. A strategy that never calls Enter leaves EnterCalls at 0.
func TestEntryFunnelSeparatesNeverRequestedFromRefused(t *testing.T) {
	job, state := enterJob(t, false)
	Of(job).Eng().SetWarmUp(false)
	if f := state.EntryFunnel(); f.EnterCalls != 0 || f.EnterErrors != 0 {
		t.Fatalf("nothing asked yet, got %+v", f)
	}
	_ = job.Enter(strat.Long, strat.Tag("x"), strat.Amount(1), strat.Cost(1)) // refused: options
	f := state.EntryFunnel()
	if f.EnterCalls != 1 || f.EnterErrors != 1 || f.EnterBadOpts != 1 {
		t.Fatalf("refused options must show as requested+refused, got %+v", f)
	}
	// a request in warm-up that fails option validation is dropped by design as well
	Of(job).Eng().SetWarmUp(true)
	_ = job.Enter(strat.Long, strat.Tag("x"), strat.Amount(1), strat.Cost(1))
	if f := state.EntryFunnel(); f.EnterCalls != 2 || f.EnterWarm != 1 || f.EnterBadOpts != 2 {
		t.Fatalf("warm-up refusal: %+v", f)
	}
}

// An order queued in an auxiliary callback that does not process it is dropped; the funnel counts it so the result can
// carry AUX_CALLBACK_ORDER_DROPPED.
func TestEntryFunnelCountsAuxCallbackOrdersNotProcessed(t *testing.T) {
	job, state := enterJob(t, false)
	job.Strat.OnData = strat.RouteData(strat.DataHandlers{Info: func(s *strat.StratJob, _ *strat.DataEvent) {
		Of(s).Eng().EnqueueEntry(&strat.EnterReq{Tag: "aux"}) // what a successful Enter leaves in the job's queue
	}})
	env := job.Env
	if err := env.OnBar(3600000, 100, 101, 99, 100, 10, 0, 0, 0); err != nil {
		t.Fatal(err)
	}
	Of(job).Eng().SetWarmUp(false)
	if !Of(job).Eng().DeliverData(strat.DataRoleInfo, &strat.DataFields{}, job.Ins, env) {
		t.Fatal("the Info handler did not run")
	}
	if got := state.EntryFunnel().AuxOrdersDropped; got != 1 {
		t.Fatalf("AuxOrdersDropped = %d, want 1", got)
	}
}
