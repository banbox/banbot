package trader

import (
	"maps"
	"math"
	"math/rand"
	"reflect"
	"slices"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/derive"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"

	ta "github.com/banbox/banta"
)

func TestDerivedTraderDelivery(t *testing.T) {
	type received struct {
		start int64
		end   int64
		value float64
		mean  float64
		stale int64
		warm  bool
		noAvg bool
	}
	run := func(t *testing.T, live bool) []received {
		const tf = "1m"
		const step = 60_000
		symbols := catalog.NewCatalogForVenue("test")
		legs := []*orm.Instrument{
			{ID: 1, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
			{ID: 2, Scope: "test", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"},
			{ID: 3, Scope: "test", Kind: orm.KindSpot, Symbol: "SOL/USDT", Base: "SOL", Quote: "USDT"},
			{ID: 4, Scope: "test", Kind: orm.KindSpot, Symbol: "BNB/USDT", Base: "BNB", Quote: "USDT"},
		}
		if err := symbols.SetInstruments(legs); err != nil {
			t.Fatal(err)
		}
		clock := btime.NewClockState(true, nil)
		state := core.NewStateWith(core.WithMode(core.ModeBy(!live, live)), core.WithEnv(core.EnvProd))
		trader := newCompleteTraderForTest(t, &biz.RuntimeDeps{
			Env: &rtenv.Env{Core: state, Symbols: symbols, Clock: clock, Markets: derivedMarketsForTest()},

			Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"default": {}, "second": {}})})
		deps := trader.RuntimeDependencies()
		envs := make(map[int32]*ta.BarEnv)
		for _, leg := range legs {
			env, err := ta.NewBarEnv(leg.Scope, leg.Kind, leg.Symbol, tf)
			if err != nil {
				t.Fatal(err)
			}
			envs[leg.ID] = env
			deps.Strategies.SetEnv(strat.Key(leg, tf), env)
		}
		sub := strat.NewDeriveSub(&derive.Spec{TimeFrame: tf, MaxWaitMS: 100,
			Outputs: []derive.Output{{Name: "value", Expr: "(BTC+ETH)/2-(SOL+BNB)/2"}, {Name: "avg", Expr: "ma(value,2)"}}})
		sub.WarmupNum = 10
		var got []received
		var order []string
		batchCalls := 0
		for _, account := range []string{"default", "second"} {
			deps.Trading.SetOrderManager(account, &batchRuntimeOrderMgr{})
			tradeStrat := &strat.TradeStrat{
				Spec: strat.Spec{
					Name:      "basket",
					BatchInfo: true,
				},
				Handlers: strat.Handlers{
					OnDataSubs: func(*strat.StratJob) []*series.DataSub {
						return []*series.DataSub{sub}
					},
					OnBatchInfos: func(tf string, tasks map[int32]*strat.JobEnv) {
						batchCalls++
						if tf != "1m" || len(tasks) != 1 {
							t.Fatalf("derived batch = %s %v", tf, tasks)
						}
						for _, task := range tasks {
							if task.Data == nil || task.Env != nil || task.Data != task.Job.Data(sub) {
								t.Fatalf("derived batch payload = %+v", task)
							}
						}
					},
				},
			}
			job := &strat.StratJob{Account: account, TimeFrame: tf, Strat: tradeStrat, Ins: legs[3], Env: envs[4], DataHub: strat.NewDataHub()}
			engine.Of(job).BindRuntimeState(deps.Strategies, state, clock)
			tradeStrat.OnData = strat.RouteData(strat.DataHandlers{
				Main: func(_ *strat.StratJob, _ *strat.DataEvent) { order = append(order, "main:"+account) },
				Info: func(_ *strat.StratJob, evt *strat.DataEvent) {
					t.Fatalf("hidden leg delivered as info: %s", evt.DataFields.Symbol)
				},
				Derived: func(job *strat.StratJob, evt *strat.DataEvent) {
					order = append(order, "derived:"+account)
					if evt.IsKline() || evt.IsMain() || evt.Sid >= 0 || evt.Source != "derived" ||
						evt.BarEnv() != nil || job.Data(sub) != evt.DataFields || evt.Series("value") == nil {
						t.Fatalf("derived callback: %+v", evt)
					}
					avg := evt.Float64("avg")
					noAvg := math.IsNaN(avg)
					if noAvg {
						avg = 0
					}
					got = append(got, received{evt.TimeMS, evt.DoneMS, evt.Float64("value"), avg,
						evt.Int64("stale"), evt.IsWarmUp, noAvg})
				},
			})
			subs := strat.CollectDataSubs(job)
			if len(subs) != 5 || subs[1].WarmupNum != 14 || !subs[1].Hidden {
				t.Fatalf("leg requirements: %+v", subs)
			}
			if err := deps.Strategies.ConfigureDerivedJob(account, job, subs); err != nil {
				t.Fatal(err)
			}
			envKey := strat.Key(job.Ins, tf)
			deps.Strategies.SetJobMap(account, envKey, map[string]*strat.StratJob{tradeStrat.Name: job})
			for _, side := range subs[1:] {
				deps.Strategies.SetInfoJobMap(account, side.Key().String(), job)
			}
		}
		feed := func(bar int64, i int, price float64, warm bool) {
			symbol := legs[i]
			row := &orm.DataSeries{Sid: symbol.ID, Source: "kline", TimeFrame: tf, TimeMS: bar * step,
				EndMS: (bar + 1) * step, Closed: true, Ins: symbol, IsWarmUp: warm,
				Values: map[string]any{"open": price, "high": price, "low": price, "close": price, "volume": 1.0}}
			clock.SetTimeMS(row.EndMS)
			if err := trader.FeedDataSeries(row); err != nil {
				t.Fatal(err)
			}
		}
		rng := rand.New(rand.NewSource(163))
		feedBar := func(bar int64, prices [4]float64, warmLeg, missingLeg int) {
			t.Helper()
			// Replay drains each close in fixed feeder priority order.
			order := []int{0, 1, 2, 3}
			visibleMS := (bar + 1) * step
			if live {
				order = rng.Perm(len(order))
				visibleMS += 100
			}
			for _, i := range order {
				if i != missingLeg {
					feed(bar, i, prices[i], i == warmLeg)
				}
			}
			clock.SetTimeMS(visibleMS)
			if err := trader.FlushDerived(visibleMS, live); err != nil {
				t.Fatal(err)
			}
		}
		feedBar(1, [4]float64{40, 20, 10, 8}, -1, -1)
		if len(order) != 4 || order[0][:4] != "main" || order[1][:4] != "main" ||
			order[2] != "derived:default" || order[3] != "derived:second" || len((*derivedHub)(trader.loadDerivedHub()).streams) != 1 {
			t.Fatalf("delivery order and sharing: %v", order)
		}
		TryFireBatches(deps, deps.Batch, 2*step+core.DelayBatchMS, false)
		if batchCalls != 2 {
			t.Fatalf("derived batch calls = %d", batchCalls)
		}
		feedBar(2, [4]float64{46, 20, 10, 8}, 2, -1)
		feedBar(3, [4]float64{50, 20, 0, 8}, -1, 2)
		feedBar(4, [4]float64{54, 20, 12, 8}, -1, -1)
		want := []received{
			{step, 2 * step, 21, 0, 0, false, true},
			{2 * step, 3 * step, 24, 22.5, 0, true, false},
			{3 * step, 4 * step, 26, 25, 1, true, false},
			{4 * step, 5 * step, 27, 26.5, 0, false, false},
		}
		if len(got) != 2*len(want) {
			t.Fatalf("rows: %v", got)
		}
		for i, row := range want {
			if got[2*i] != row || got[2*i+1] != row {
				t.Fatalf("row %d: got %v and %v, want %v", i, got[2*i], got[2*i+1], row)
			}
		}
		virtual := deps.Strategies.DerivedSubscriptions().Streams[0].Sub.Stream.String()
		for _, account := range []string{"default", "second"} {
			deps.Strategies.SetInfoJobMap(account, virtual, nil)
		}
		if err := trader.FlushDerived(5*step, false); err != nil {
			t.Fatal(err)
		}
		if len((*derivedHub)(trader.loadDerivedHub()).streams) != 0 {
			t.Fatal("removed specification retained an evaluator")
		}
		return got
	}
	replay := run(t, false)
	realtime := run(t, true)
	if !reflect.DeepEqual(replay, realtime) {
		t.Fatalf("replay = %v, realtime = %v", replay, realtime)
	}
}

const derivedTestStep int64 = 60_000

func newDerivedTraderFixture(t *testing.T, live bool) (*Trader, [3]*orm.Instrument, func(int, int64, float64)) {
	t.Helper()
	symbols := catalog.NewCatalogForVenue("test")
	legs := [3]*orm.Instrument{
		{ID: 1, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		{ID: 2, Scope: "test", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"},
		{ID: 3, Scope: "test", Kind: orm.KindSpot, Symbol: "SOL/USDT", Base: "SOL", Quote: "USDT"},
	}
	if err := symbols.SetInstruments(legs[:]); err != nil {
		t.Fatal(err)
	}
	clock := btime.NewClockState(true, nil)
	// two accounts only run side by side on a real live runtime; `live` only selects how the derived hub flushes
	state := core.NewStateWith(core.WithMode(core.ModeLive), core.WithEnv(core.EnvProd))
	trader := newCompleteTraderForTest(t, &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Symbols: symbols, Clock: clock, Markets: derivedMarketsForTest()},

		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"default": {}, "second": {}})})
	deps := trader.RuntimeDependencies()
	for _, account := range []string{"default", "second"} {
		deps.Trading.SetOrderManager(account, &batchRuntimeOrderMgr{})
	}
	for _, leg := range legs {
		env, err := ta.NewBarEnv(leg.Scope, leg.Kind, leg.Symbol, "1m")
		if err != nil {
			t.Fatal(err)
		}
		deps.Strategies.SetEnv(strat.Key(leg, "1m"), env)
	}
	return &trader, legs, func(leg int, bar int64, price float64) {
		t.Helper()
		symbol := legs[leg]
		row := &orm.DataSeries{Sid: symbol.ID, Source: orm.SeriesSourceKline, TimeFrame: "1m",
			TimeMS: bar * derivedTestStep, EndMS: (bar + 1) * derivedTestStep, Closed: true, Ins: symbol,
			Values: map[string]any{"open": price, "high": price, "low": price, "close": price, "volume": 1.0}}
		clock.SetTimeMS(row.EndMS)
		if err := trader.FeedDataSeries(row); err != nil {
			t.Fatal(err)
		}
	}
}

func registerDerivedTraderJob(t *testing.T, trader *Trader, account, name string, symbol *orm.Instrument,
	subs []*series.DataSub, onData func(*strat.StratJob, *strat.DataEvent)) *strat.StratJob {
	t.Helper()
	deps := trader.RuntimeDependencies()
	envKey := strat.Key(symbol, "1m")
	env, _ := deps.Strategies.Env(envKey)
	job := &strat.StratJob{Account: account, TimeFrame: "1m", Ins: symbol, Env: env, DataHub: strat.NewDataHub(),
		Strat: &strat.TradeStrat{
			Spec: strat.Spec{
				Name: name,
			},
			Handlers: strat.Handlers{
				OnData:     onData,
				OnDataSubs: func(*strat.StratJob) []*series.DataSub { return subs },
			},
		}}
	engine.Of(job).BindRuntimeState(deps.Strategies, deps.Core, deps.Clock)
	resolved := strat.CollectDataSubsWithSymbolState(deps.Symbols, job)
	job.DataHub.Configure(resolved)
	if err := deps.Strategies.ConfigureDerivedJob(account, job, resolved); err != nil {
		t.Fatal(err)
	}
	for _, sub := range resolved {
		if sub.Source != orm.SeriesSourceDerived {
			key := sub.Key().String()
			jobs := maps.Clone(deps.Strategies.InfoJobMapView(account)[key])
			if jobs == nil {
				jobs = make(map[strat.JobKey]*strat.StratJob)
			}
			jobs[engine.Of(job).JobKey()] = job
			deps.Strategies.SetInfoJobMap(account, key, slices.Collect(maps.Values(jobs))...)
		}
	}
	jobs := maps.Clone(deps.Strategies.JobMapView(account, envKey))
	if jobs == nil {
		jobs = make(map[string]*strat.StratJob)
	}
	jobs[name] = job
	deps.Strategies.SetJobMap(account, envKey, jobs)
	return job
}

func TestDerivedTraderMissingLegs(t *testing.T) {
	for _, tc := range []struct {
		name string
		live bool
		fill derive.FillPolicy
		wait int64
	}{
		{name: "replay"},
		{name: "live custom wait", live: true, wait: 125},
		{name: "live default wait", live: true},
		{name: "replay skip", fill: derive.FillSkip},
		{name: "live skip", live: true, fill: derive.FillSkip},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trader, legs, feed := newDerivedTraderFixture(t, tc.live)
			sub := strat.NewDeriveSub(&derive.Spec{TimeFrame: "1m", Fill: tc.fill, MaxWaitMS: tc.wait,
				Outputs: []derive.Output{{Name: "value", Expr: "BTC-ETH"}}})
			type row struct {
				bar, stale int64
				value      float64
			}
			var got, want []row
			registerDerivedTraderJob(t, trader, "default", "spread", legs[2], []*series.DataSub{sub},
				strat.RouteData(strat.DataHandlers{Derived: func(_ *strat.StratJob, evt *strat.DataEvent) {
					got = append(got, row{evt.TimeMS / derivedTestStep, evt.Int64("stale"), evt.Float64("value")})
				}}))
			check := func() {
				t.Helper()
				if !slices.Equal(got, want) {
					t.Fatalf("rows = %v, want %v", got, want)
				}
			}
			boundary := func(bar int64) int64 {
				wait := tc.wait
				if tc.live && wait == 0 {
					wait = core.DelayBatchMS
				}
				return (bar+1)*derivedTestStep + wait
			}
			flush := func(ms int64) {
				t.Helper()
				trader.SetTimeMS(ms)
				if err := trader.FlushDerived(ms, tc.live); err != nil {
					t.Fatal(err)
				}
				check()
			}

			feed(0, 1, 20)
			flush(boundary(1)) // ETH has never supplied a value.
			feed(1, 1, 999)    // Late arrival must not seed the missing leg.
			feed(0, 2, 21)
			flush(boundary(2))
			feed(0, 3, 22)
			feed(1, 3, 10)
			want = append(want, row{3, 0, 12})
			check()

			feed(0, 4, 24)
			flush(boundary(4) - 1)
			if tc.fill != derive.FillSkip {
				want = append(want, row{4, 1, 14})
			}
			flush(boundary(4))
			feed(1, 4, 888)
			feed(0, 5, 25)
			check()

			if tc.fill != derive.FillSkip {
				want = append(want, row{5, 1, 15})
			}
			feed(0, 6, 26) // T+1 forces T to finalize without a timer flush.
			check()
			feed(1, 5, 777)
			feed(1, 6, 11)
			want = append(want, row{6, 0, 15})
			check()
		})
	}
}

func TestDerivedTraderSharingHiddenLegsAndRotation(t *testing.T) {
	trader, legs, feed := newDerivedTraderFixture(t, false)
	newSpec := func(expr string) *series.DataSub {
		return strat.NewDeriveSub(&derive.Spec{TimeFrame: "1m", Outputs: []derive.Output{{Name: "value", Expr: expr}}})
	}
	type delivery struct {
		role  strat.DataRole
		sid   int32
		value float64
	}
	got := make(map[string][]delivery)
	add := func(account, name, expr string, explicit bool) *strat.StratJob {
		subs := []*series.DataSub{newSpec(expr)}
		if explicit {
			subs = append(subs, &series.DataSub{Source: orm.SeriesSourceKline, Ins: legs[0], TimeFrame: "1m"})
		}
		return registerDerivedTraderJob(t, trader, account, name, legs[2], subs, func(_ *strat.StratJob, evt *strat.DataEvent) {
			switch evt.Role {
			case strat.DataRoleInfo:
				got[name] = append(got[name], delivery{evt.Role, evt.Sid, evt.Float64("close")})
			case strat.DataRoleDerived:
				got[name] = append(got[name], delivery{evt.Role, evt.Sid, evt.Float64("value")})
			default:
				t.Fatalf("%s got unexpected event role %v", name, evt.Role)
			}
		})
	}
	hidden := add("default", "hidden", "BTC-ETH", false)
	add("default", "explicit", "BTC - ETH", true)
	add("second", "other_account", "BTC-ETH", false)
	different := add("second", "different", "BTC+ETH", false)
	feed(0, 1, 24)
	feed(1, 1, 10)
	hub := (*derivedHub)(trader.loadDerivedHub())
	if hub == nil || len(hub.streams) != 2 {
		t.Fatalf("expected two aligners, got %+v", hub)
	}
	if len(got["hidden"]) != 1 || len(got["different"]) != 1 ||
		got["hidden"][0].sid >= 0 || got["different"][0].sid >= 0 || got["hidden"][0].sid == got["different"][0].sid {
		t.Fatalf("expected distinct virtual SIDs, got %v", got)
	}
	shared := delivery{strat.DataRoleDerived, got["hidden"][0].sid, 14}
	distinct := delivery{strat.DataRoleDerived, got["different"][0].sid, 34}
	want := map[string][]delivery{
		"hidden": {shared}, "explicit": {{strat.DataRoleInfo, legs[0].ID, 24}, shared},
		"other_account": {shared}, "different": {distinct},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("deliveries = %v, want %v", got, want)
	}
	var sharedAligner *derive.Aligner
	for _, stream := range hub.streams {
		if stream.Sub.Stream.SID == shared.sid {
			sharedAligner = stream.aligner
			if len(stream.Consumers) != 3 {
				t.Fatalf("shared stream has %d consumers, want 3", len(stream.Consumers))
			}
		}
	}
	if sharedAligner == nil {
		t.Fatal("shared stream is missing")
	}

	deps := trader.RuntimeDependencies()
	engine.Of(hidden).SetPairRemovalPending(true)
	engine.FinalizePairRotation(deps.Strategies, deps.Core)
	if jobs := deps.Strategies.JobMapView("default", strat.Key(legs[2], "1m")); jobs["hidden"] != nil {
		t.Fatal("rotation did not remove the job")
	}
	clear(got)
	feed(0, 2, 27)
	feed(1, 2, 12)
	shared.value, distinct.value = 15, 39
	delete(want, "hidden")
	want["explicit"], want["other_account"], want["different"] =
		[]delivery{{strat.DataRoleInfo, legs[0].ID, 27}, shared}, []delivery{shared}, []delivery{distinct}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("deliveries after rotation = %v, want %v", got, want)
	}
	for _, stream := range hub.streams {
		if stream.Sub.Stream.SID == shared.sid && (stream.aligner != sharedAligner || len(stream.Consumers) != 2) {
			t.Fatalf("rotation changed the shared aligner or retained its removed consumer: %+v", stream.Consumers)
		}
	}

	different.Strat.Policy = &config.RunPolicyConfig{}
	deps.Core.SetStrategyTimeFrame(different.Strat.Name, different.Ins.ID, different.TimeFrame)
	deps.Strategies.SetPairUpdateHooks(engine.PairUpdateHooks{
		Core: deps.Core, SymbolState: deps.Symbols,
		SubWarmPairs: func(map[int32]map[string]int, bool) *errs.Error { return nil },
	})
	result, err := engine.UpdatePairs(different.Strat, engine.PairUpdateReq{StrategyState: deps.Strategies,
		Remove: []string{different.Ins.Symbol}, CloseOnRemove: true, ForceAdd: true})
	if err != nil || !slices.Equal(result.Removed, []string{different.Ins.Symbol}) {
		t.Fatalf("pair removal = %+v, %v", result, err)
	}
	clear(got)
	feed(0, 3, 30)
	feed(1, 3, 13)
	shared.value = 17
	delete(want, "different")
	want["explicit"], want["other_account"] = []delivery{{strat.DataRoleInfo, legs[0].ID, 30}, shared}, []delivery{shared}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("deliveries after explicit pair removal = %v, want %v", got, want)
	}
	if len(hub.streams) != 1 || hub.streams[0].aligner != sharedAligner {
		t.Fatal("removing the final consumer did not release its aligner")
	}
	for _, leg := range legs[:2] {
		key := series.DataSubKey(orm.SeriesSourceKline, leg.ID, "1m")
		if deps.Strategies.InfoJobMapView("second")[key][strat.JobKey{Strat: "different", Sid: different.Ins.ID, TF: different.TimeFrame}] != nil {
			t.Fatalf("removed job is still subscribed to hidden leg %s", leg.Symbol)
		}
	}
}

// derivedMarketsForTest is the spot market of the venue the fixture instruments are scoped to.
func derivedMarketsForTest() *exgmarket.Markets {
	return marketsTyped(exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "test", MarketType: banexg.MarketSpot}}), banexg.MarketSpot)
}
