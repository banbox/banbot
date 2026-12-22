package runtime

import (
	"github.com/banbox/banbot/strat/engine"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	dataspider "github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/derive"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

type liveHooksFixture struct {
	f      *sharedTriggerFixture
	symbol *orm.Instrument
	sub    *series.DataSub
	job    *strat.StratJob
}

// newLiveHooksFixture binds one kline job ("1m", BTC) of strategy "legacy".
func newLiveHooksFixture(t *testing.T, setup func(*strat.TradeStrat), mods ...func(*Options)) *liveHooksFixture {
	t.Helper()
	f := newSharedTriggerFixture(t)
	opts := Options{Mode: core.RunModeBackTest, Config: observerConfig(), Markets: observerMarkets(), AccountOwnerKey: &f.key, SharedExecution: f.opts, SharedOrderBridge: f.bridge}
	for _, mod := range mods {
		mod(&opts)
	}
	rt, err := f.process.NewRuntime(opts)
	if err != nil {
		t.Fatal(err)
	}
	f.rt = rt
	rt.Clock.SetTimeMS(100)
	symbol := &orm.Instrument{ID: 1, Symbol: "BTC", Scope: "observer", Kind: orm.KindPerp}
	f.rt.Market.Prices.SetBarPriceAt(100, symbol, 100)
	if err := rt.Symbols.CacheChecked(symbol); err != nil {
		t.Fatal(err)
	}
	sub := &series.DataSub{Source: orm.SeriesSourceKline, Ins: symbol, TimeFrame: "1m"}
	stg := &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "legacy",
		},
	}
	setup(stg)
	job := &strat.StratJob{Account: "default", Ins: symbol, TimeFrame: "1m", Strat: stg, Env: &ta.BarEnv{Exchange: "observer", MarketType: "linear", Symbol: "BTC", TimeFrame: "1m", TFMSecs: 60000}}
	if err := rt.BindFactorTSJobs([]*strat.StratJob{job}, []*series.DataSub{sub}); err != nil {
		t.Fatal(err)
	}
	return &liveHooksFixture{f: f, symbol: symbol, sub: sub, job: job}
}

func (x *liveHooksFixture) bar(timeMS int64, warm bool) *orm.DataSeries {
	return &orm.DataSeries{Source: orm.SeriesSourceKline, Sid: 1, TimeFrame: "1m", TimeMS: timeMS, EndMS: timeMS + 60000, Closed: true, IsWarmUp: warm,
		Values: map[string]any{"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0, "volume": 1.0}}
}

func (x *liveHooksFixture) feed(t *testing.T, s *orm.DataSeries) {
	t.Helper()
	if err := x.f.rt.feedFactorTS(s); err != nil {
		t.Fatal(err)
	}
}

func TestLiveDerivedTimeoutWithoutAnotherBar(t *testing.T) {
	var sub *series.DataSub
	var got atomic.Int64
	x := newLiveHooksFixture(t, func(stg *strat.TradeStrat) {
		sub = strat.NewDeriveSub(&derive.Spec{TimeFrame: "1m", MaxWaitMS: 100,
			Outputs: []derive.Output{{Name: "value", Expr: `"_cur_" - "ETH"`}}})
		stg.OnData = strat.RouteData(strat.DataHandlers{
			Derived: func(job *strat.StratJob, evt *strat.DataEvent) {
				if !evt.IsWarmUp && evt.Int64("stale") == 1 && evt.Float64("value") == 22 && job.Data(sub) == evt.DataFields {
					got.Store(evt.DoneMS)
				}
			},
		})
	})
	r := x.f.rt
	eth := &orm.Instrument{ID: 2, Symbol: "ETH", Scope: "observer", Kind: orm.KindPerp}
	if err := r.Symbols.CacheChecked(eth); err != nil {
		t.Fatal(err)
	}
	x.job.Strat.OnDataSubs = func(*strat.StratJob) []*series.DataSub { return []*series.DataSub{sub} }
	if err := r.BindFactorTSJobs([]*strat.StratJob{x.job}, []*series.DataSub{x.sub}); err != nil {
		t.Fatal(err)
	}
	ethWarm := x.bar(60_000, true)
	ethWarm.Sid, ethWarm.Ins = eth.ID, eth
	ethWarm.Values["close"] = 78.0
	x.feed(t, ethWarm)
	x.feed(t, x.bar(60_000, true))
	ethClosed := x.bar(120_000, false)
	ethClosed.Sid, ethClosed.Ins = eth.ID, eth
	ethClosed.Values["close"] = 78.0
	x.feed(t, ethClosed)
	x.feed(t, x.bar(120_000, false))
	x.feed(t, x.bar(180_000, false))
	r.Clock.SetTimeMS(240_099)
	if got.Load() != 0 {
		t.Fatalf("early derived output: %d", got.Load())
	}
	r.Clock.SetTimeMS(240_100)
	waitFor(t, "derived timeout", 3*time.Second, func() bool { return got.Load() == 240_000 })
}

func waitFor(t *testing.T, what string, limit time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting for ", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestExecutionPathFiresBatchJobsOncePerBarAfterDelayAndNotInWarmup(t *testing.T) {
	var warmCalls, liveCalls atomic.Int32
	var x *liveHooksFixture
	x = newLiveHooksFixture(t, func(s *strat.TradeStrat) {
		s.OnBatchJobs = func(jobs []*strat.StratJob) {
			if len(jobs) != 1 {
				t.Error("batch must collect the bound job once", len(jobs))
				return
			}
			if jobs[0].IsWarmUp() {
				warmCalls.Add(1)
				// Opening during warmup must stay without effect.
				_ = engine.Of(jobs[0]).SubmitEnter(&strat.EnterReq{Tag: "warm", Amount: 1, StopLoss: 95})
				return
			}
			liveCalls.Add(1)
			if err := engine.Of(jobs[0]).SubmitEnter(&strat.EnterReq{Tag: "batch", Amount: 1, StopLoss: 95}); err != nil {
				t.Error(err)
			}
		}
	})
	rt := x.f.rt
	rt.Clock.SetTimeMS(1000)
	// Warmup rows: the batch of a finished bar fires when the next bar arrives.
	x.feed(t, x.bar(0, true))
	x.feed(t, x.bar(60000, true))
	if got := warmCalls.Load(); got != 1 {
		t.Fatalf("warmup batch fired %d times, want 1 (one per bar time)", got)
	}
	if got := x.f.adapter.Metrics().Fills; got != 0 {
		t.Fatalf("warmup batch opened %d orders", got)
	}
	rt.Clock.SetTimeMS(1_000_000)
	// A live row only arms the delay timer.
	live := x.bar(120000, false)
	x.feed(t, live)
	if liveCalls.Load() != 0 {
		t.Fatal("live batch fired before the delay")
	}
	rt.Clock.SetTimeMS(1_000_000 + core.DelayBatchMS + 10)
	waitFor(t, "delayed batch", core.DelayBatchMS*time.Millisecond+5*time.Second, func() bool { return liveCalls.Load() == 1 })
	time.Sleep(core.DelayBatchMS*time.Millisecond/2 + 200*time.Millisecond)
	if got := liveCalls.Load(); got != 1 {
		t.Fatalf("live batch fired %d times for one bar", got)
	}
	if got := warmCalls.Load(); got != 1 {
		t.Fatalf("warmup batch fired again: %d", got)
	}
	if got := x.f.adapter.Metrics().Fills; got != 1 {
		t.Fatalf("batch order was not executed: fills=%d", got)
	}
}

func TestExecutionPathBatchTimerIsStoppedOnClose(t *testing.T) {
	var calls atomic.Int32
	x := newLiveHooksFixture(t, func(s *strat.TradeStrat) {
		s.OnBatchJobs = func([]*strat.StratJob) { calls.Add(1) }
	})
	rt := x.f.rt
	x.feed(t, x.bar(0, false))
	h := lookupLiveHooks(rt)
	h.mu.Lock()
	armed := len(h.timers)
	h.mu.Unlock()
	if armed != 1 {
		t.Fatal("delay timer was not armed", armed)
	}
	rt.Close()
	rt.Clock.SetTimeMS(rt.Clock.TimeMS() + 10*core.DelayBatchMS)
	time.Sleep(core.DelayBatchMS*time.Millisecond + 500*time.Millisecond)
	if calls.Load() != 0 {
		t.Fatal("batch fired after runtime close")
	}
	if lookupLiveHooks(rt) != nil {
		t.Fatal("hook state leaked after close")
	}
}

func TestExecutionPathWithoutBatchStrategiesArmsNoTimers(t *testing.T) {
	x := newLiveHooksFixture(t, func(s *strat.TradeStrat) { s.OnData = func(*strat.StratJob, *strat.DataEvent) {} })
	x.feed(t, x.bar(0, false))
	h := lookupLiveHooks(x.f.rt)
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.timers) != 0 {
		t.Fatal("timers armed for a runtime without batch callbacks")
	}
}

func TestExecutionPathRunsStrategyShutdownHooksOnce(t *testing.T) {
	var shut atomic.Int32
	x := newLiveHooksFixture(t, func(s *strat.TradeStrat) {
		s.OnShutDown = func(*strat.StratJob) { shut.Add(1) }
	})
	if shut.Load() != 0 {
		t.Fatal("shutdown hook ran before close")
	}
	x.f.rt.Close()
	x.f.rt.Close()
	x.f.rt.Join()
	if shut.Load() != 1 {
		t.Fatalf("OnShutDown=%d, want 1", shut.Load())
	}
}

func TestExecutionPathShutdownHooksWaitForRunningFeedAndSurvivePanic(t *testing.T) {
	var shut atomic.Int32
	x := newLiveHooksFixture(t, func(s *strat.TradeStrat) {
		s.OnShutDown = func(*strat.StratJob) { shut.Add(1); panic("boom") }
	})
	x.f.rt.Close()
	x.f.rt.Join()
	if shut.Load() != 1 {
		t.Fatal("shutdown hook did not run")
	}
}

func TestSeriesObserverReceivesLiveRowsSkipsWarmupAndIsolatesFailures(t *testing.T) {
	x := newLiveHooksFixture(t, func(s *strat.TradeStrat) { s.OnData = func(*strat.StratJob, *strat.DataEvent) {} })
	var mu sync.Mutex
	var got []*dataspider.SeriesMsg
	release := make(chan struct{})
	var calls atomic.Int32
	x.f.rt.SetSeriesObserver(func(m *dataspider.SeriesMsg) {
		n := calls.Add(1)
		if n == 1 {
			panic("observer failure")
		}
		if n == 2 {
			<-release // slow observer
		}
		mu.Lock()
		got = append(got, m)
		mu.Unlock()
	})
	x.feed(t, x.bar(0, true))
	row := x.bar(60000, false)
	start := time.Now()
	x.feed(t, row)
	row.Values["close"] = 555.0 // the observer must hold its own copy
	x.feed(t, x.bar(120000, false))
	for i := 0; i < 2*seriesObserverQueueSize; i++ {
		x.feed(t, x.bar(int64(180000+60000*i), false))
	}
	// A blocked feed never returns. The bound only has to absorb the race
	// detector's slowdown of the feed loop itself.
	if time.Since(start) > time.Minute {
		t.Fatal("slow observer blocked the feed")
	}
	waitFor(t, "observer start", time.Second, func() bool { return calls.Load() >= 2 })
	close(release)
	waitFor(t, "observer rows", 2*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(got) > 0 })
	mu.Lock()
	defer mu.Unlock()
	first := got[0]
	if first.Sid != 1 || first.Market != x.f.rt.Symbols.MarketOfSID(1).Label || first.TFSecs != 60 || len(first.Rows) != 1 {
		t.Fatalf("unexpected message %+v", first)
	}
	for _, m := range got {
		if m.Rows[0].IsWarmUp {
			t.Fatal("warmup row published")
		}
		if m.Rows[0].TimeMS == 60000 && m.Rows[0].Values["close"] != 100.0 {
			t.Fatal("observer shares the feed's value map")
		}
	}
	// The feed keeps working with the observer removed.
	x.f.rt.SetSeriesObserver(nil)
	x.feed(t, x.bar(99999999, false))
}

func TestExecutionPathLoadsStrategyPerformanceOnlyWhenEnabled(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		dir := t.TempDir()
		body := "legacy:\n  perf:\n    1_1m: \"6|1.5|1.25\"\n"
		if err := os.WriteFile(filepath.Join(dir, "strat_perfs.yml"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		x := newLiveHooksFixture(t, func(s *strat.TradeStrat) { s.OnData = func(*strat.StratJob, *strat.DataEvent) {} }, func(o *Options) {
			o.DataDir = dir
			o.Config.StratPerf = &config.StratPerfConfig{Enable: enabled}
		})
		perf, ok := x.f.rt.Core.JobPerfValue(core.KeyStratSidTf("legacy", 1, "1m"))
		if enabled && (!ok || perf.Score != 1.25 || perf.Num != 6) {
			t.Fatalf("enabled: perf not loaded: %+v %v", perf, ok)
		}
		if !enabled && ok {
			t.Fatal("disabled strat_perf must stay inert")
		}
		x.f.rt.Close()
	}
}

// A strategy without OnDataSubs reads its own primary stream only, as in a
// backtest: binding it next to jobs of other instruments must not make it a
// side-input consumer of their bars.
func TestLiveJobWithoutDataSubsIgnoresOtherStreams(t *testing.T) {
	calls := map[string][]strat.DataRole{}
	x := newLiveHooksFixture(t, func(stg *strat.TradeStrat) {
		stg.OnData = func(j *strat.StratJob, evt *strat.DataEvent) {
			calls[j.Ins.Symbol] = append(calls[j.Ins.Symbol], evt.Role)
		}
	})
	r := x.f.rt
	eth := &orm.Instrument{ID: 2, Symbol: "ETH", Scope: "observer", Kind: orm.KindPerp}
	if err := r.Symbols.CacheChecked(eth); err != nil {
		t.Fatal(err)
	}
	ethSub := &series.DataSub{Source: orm.SeriesSourceKline, Ins: eth, TimeFrame: "1m"}
	env := &ta.BarEnv{Exchange: "observer", MarketType: "linear", Symbol: "ETH", TimeFrame: "1m", TFMSecs: 60000}
	ethJob := &strat.StratJob{Account: "default", Ins: eth, TimeFrame: "1m", Strat: x.job.Strat, Env: env}
	if err := r.BindFactorTSJobs([]*strat.StratJob{x.job, ethJob}, []*series.DataSub{x.sub, ethSub}); err != nil {
		t.Fatal(err)
	}
	x.feed(t, x.bar(60_000, true))
	other := x.bar(60_000, true)
	other.Sid, other.Ins = eth.ID, eth
	x.feed(t, other)
	for symbol, roles := range calls {
		if len(roles) != 1 || roles[0] != strat.DataRoleMain {
			t.Fatalf("%s deliveries = %v, want one main event", symbol, roles)
		}
	}
	if len(calls) != 2 {
		t.Fatalf("deliveries = %v, want one for each job", calls)
	}
}

// A side stream another job declared for itself is not an input of a job without OnDataSubs, even on the
// same instrument: a backtest delivers it to its subscriber only.
func TestLiveJobWithoutDataSubsIgnoresStreamsClaimedByOthers(t *testing.T) {
	var plain, subscriber []strat.DataRole
	x := newLiveHooksFixture(t, func(stg *strat.TradeStrat) {
		stg.OnData = func(_ *strat.StratJob, evt *strat.DataEvent) { plain = append(plain, evt.Role) }
	})
	r := x.f.rt
	funding := &series.DataSub{Source: orm.SeriesSourceFundingRate, Ins: x.symbol, TimeFrame: "8h"}
	other := &strat.TradeStrat{Spec: strat.Spec{Name: "legacy"}}
	other.OnData = func(_ *strat.StratJob, evt *strat.DataEvent) { subscriber = append(subscriber, evt.Role) }
	other.OnDataSubs = func(*strat.StratJob) []*series.DataSub { return []*series.DataSub{funding} }
	env := &ta.BarEnv{Exchange: "observer", MarketType: "linear", Symbol: "BTC", TimeFrame: "5m", TFMSecs: 300000}
	otherJob := &strat.StratJob{Account: "default", Ins: x.symbol, TimeFrame: "5m", Strat: other, Env: env}
	if err := r.BindFactorTSJobs([]*strat.StratJob{x.job, otherJob}, []*series.DataSub{x.sub, funding}); err != nil {
		t.Fatal(err)
	}
	x.feed(t, &orm.DataSeries{Source: orm.SeriesSourceFundingRate, Sid: 1, TimeFrame: "8h", TimeMS: 0, EndMS: 1, Closed: true, IsWarmUp: true,
		Values: map[string]any{"funding_rate": 0.001}})
	if len(plain) != 0 || len(subscriber) != 1 {
		t.Fatalf("plain = %v, subscriber = %v, want the funding row for the subscriber only", plain, subscriber)
	}
}

// The live binding accepts every declaration a backtest accepts: a push stream or a point-in-time view has no
// feed, and a subscription without an instrument is of the job's own.
func TestLiveBindingNormalizesDataSubs(t *testing.T) {
	for name, sub := range map[string]func(*strat.StratJob) *series.DataSub{
		"push stream":        func(j *strat.StratJob) *series.DataSub { return j.Feeds().Ws(strat.WsDepth, "_cur_") },
		"point-in-time view": func(j *strat.StratJob) *series.DataSub { return &series.DataSub{Source: "fin_income", Ins: j.Ins, TimeFrame: "1d"} },
		"own instrument":     func(*strat.StratJob) *series.DataSub { return &series.DataSub{TimeFrame: "1m"} },
	} {
		t.Run(name, func(t *testing.T) {
			x := newLiveHooksFixture(t, func(stg *strat.TradeStrat) { stg.OnData = func(*strat.StratJob, *strat.DataEvent) {} })
			x.job.Strat.OnDataSubs = func(j *strat.StratJob) []*series.DataSub { return []*series.DataSub{sub(j)} }
			if err := x.f.rt.BindFactorTSJobs([]*strat.StratJob{x.job}, []*series.DataSub{x.sub}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
