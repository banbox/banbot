package engine

import (
	"slices"
	"sync"
	"testing"

	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
)

func TestExplicitStrategyStateUsesOwnSelectionClockAndStrictMode(t *testing.T) {

	firstCore, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	firstCore.SetMode(core.ModeBacktest)
	firstClock := btime.NewClockState(true, nil)
	firstClock.SetTimeMS(111)
	first := NewStateWithEnv(&rtenv.Env{Core: firstCore, Clock: firstClock, Config: config.WrapSnapshot(&config.Config{BTStrict: true}, "")})

	secondCore, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	secondCore.SetMode(core.ModeBacktest)
	secondClock := btime.NewClockState(true, nil)
	secondClock.SetTimeMS(222)
	second := NewStateWithEnv(&rtenv.Env{Core: secondCore, Clock: secondClock, Config: config.WrapSnapshot(&config.Config{BTStrict: false}, "")})

	// stable iteration order is on for every backtest runtime (issue 111), bt_strict or not; a live runtime is not.
	liveCore, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	live := NewStateWithEnv(&rtenv.Env{Core: liveCore, Clock: btime.NewClockState(true, nil), Config: config.WrapSnapshot(&config.Config{BTStrict: true}, "")})
	if !strictBacktestFor(first, firstCore) || !strictBacktestFor(second, secondCore) || strictBacktestFor(live, liveCore) {
		t.Fatalf("ordered mode wrong: first=%v second=%v live=%v",
			strictBacktestFor(first, firstCore), strictBacktestFor(second, secondCore), strictBacktestFor(live, liveCore))
	}
	if got := runtimeTimeMSFor(first); got != 111 {
		t.Fatalf("first runtime time=%d, want 111", got)
	}
	if got := runtimeTimeMSFor(second); got != 222 {
		t.Fatalf("second runtime time=%d, want 222", got)
	}
}

func TestStratJobOpenOrdersSnapshotIsRuntimeAndAccountScoped(t *testing.T) {
	if _, ok := Of(&strat.StratJob{Account: "account"}).OpenOrdersSnapshot(); ok {
		t.Fatal("unbound job exposed an authoritative order snapshot")
	}
	makeState := func() (*State, *ormo.OrderState, *core.State) {
		runtimeCore, err := core.NewState(nil)
		if err != nil {
			t.Fatal(err)
		}
		runtimeCore.SetMode(core.ModeBacktest)
		state := NewStateWithEnv(&rtenv.Env{Core: runtimeCore})
		orders := ormo.NewOrderState()
		state.BindRuntimeOrders(orders)
		return state, orders, runtimeCore
	}
	first, firstOrders, firstCore := makeState()
	defer firstCore.Close()
	second, secondOrders, secondCore := makeState()
	defer secondCore.Close()

	addOrder := func(orders *ormo.OrderState, account string, id int64) {
		open, lock := orders.GetOpenODs(account)
		lock.Lock()
		open[id] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id}}
		lock.Unlock()
	}
	addOrder(firstOrders, "first", 1)
	addOrder(firstOrders, "other", 2)
	addOrder(secondOrders, "first", 3)

	firstJob := jobWith(&strat.StratJob{Account: "first"}, strat.Runtime{Host: first})
	firstSnapshot, ok := Of(firstJob).OpenOrdersSnapshot()
	if !ok || len(firstSnapshot) != 1 || firstSnapshot[0].ID != 1 {
		t.Fatalf("first snapshot = %#v, ok=%v", firstSnapshot, ok)
	}
	firstSnapshot[0].ID = 99
	check, ok := Of(firstJob).OpenOrdersSnapshot()
	if !ok || check[0].ID != 1 {
		t.Fatalf("snapshot mutated runtime state: %#v, ok=%v", check, ok)
	}
	secondJob := jobWith(&strat.StratJob{Account: "first"}, strat.Runtime{Host: second})
	secondSnapshot, ok := Of(secondJob).OpenOrdersSnapshot()
	if !ok || len(secondSnapshot) != 1 || secondSnapshot[0].ID != 3 {
		t.Fatalf("second runtime snapshot = %#v, ok=%v", secondSnapshot, ok)
	}
}

func TestStratJobOpenOrdersSnapshotRequiresLiveSync(t *testing.T) {
	runtimeCore, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer runtimeCore.Close()
	runtimeCore.SetMode(core.ModeLive)
	state := NewStateWithEnv(&rtenv.Env{Core: runtimeCore})
	orders := ormo.NewOrderState()
	state.BindRuntimeOrders(orders)
	job := jobWith(&strat.StratJob{Account: "live"}, strat.Runtime{Host: state})
	if _, ok := Of(job).OpenOrdersSnapshot(); ok {
		t.Fatal("unsynchronized live state was treated as authoritative")
	}
	orders.SetSyncStamp("live", 1)
	if snapshot, ok := Of(job).OpenOrdersSnapshot(); !ok || len(snapshot) != 0 {
		t.Fatalf("synced live snapshot = %#v, ok=%v", snapshot, ok)
	}
}

func TestExplicitStrategyReadsRuntimeStakeAmount(t *testing.T) {
	coreState, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer coreState.Close()
	coreState.SetMode(core.ModeLive)
	coreState.SetEnv(core.EnvProd)
	cfg := &config.Config{
		StakeAmount: 100,
		Accounts: map[string]*config.AccountConfig{
			"live": {StakePctAmt: 42},
		},
	}
	state := NewStateWithEnv(&rtenv.Env{Core: coreState, Config: config.WrapSnapshot(cfg, "")})
	accounts := map[string]*config.AccountConfig{"live": {StakePctAmt: 42}}
	book := rtenv.NewAccountBook(accounts)
	state.BindRuntimeAccounts(book)
	job := jobWith(&strat.StratJob{
		Strat:   stratWith(&strat.TradeStrat{}, cfg, nil, nil, nil),
		Account: "live",
	}, strat.Runtime{Host: state})
	if got := job.Strat.GetStakeAmount(job); got != 42 {
		t.Fatalf("initial runtime stake amount = %v, want 42", got)
	}
	book.Lock()
	accounts["live"].StakePctAmt = 17
	book.Unlock()
	if got := job.Strat.GetStakeAmount(job); got != 17 {
		t.Fatalf("updated runtime stake amount = %v, want 17", got)
	}
	var group sync.WaitGroup
	group.Add(2)
	go func() {
		defer group.Done()
		for i := 0; i < 1000; i++ {
			book.Lock()
			accounts["live"].StakePctAmt = float64(i + 1)
			book.Unlock()
		}
	}()
	go func() {
		defer group.Done()
		for i := 0; i < 1000; i++ {
			if got := job.Strat.GetStakeAmount(job); got <= 0 {
				t.Errorf("concurrent runtime stake amount = %v, want positive", got)
				return
			}
		}
	}()
	group.Wait()
}

func TestExplicitStrategyStateNormalizesNonRealAccounts(t *testing.T) {
	runtimeCore, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer runtimeCore.Close()
	runtimeCore.SetEnv(core.EnvDryRun)
	cfg := &config.Config{Accounts: map[string]*config.AccountConfig{
		"z-account": {},
		"a-account": {},
	}}
	state := NewStateWithEnv(&rtenv.Env{Core: runtimeCore, Config: config.WrapSnapshot(cfg, "")})
	accounts := runtimeAccountsFor(state)
	if len(accounts) != 1 {
		t.Fatalf("normalized account count = %d, want 1: %v", len(accounts), accounts)
	}
	selected, ok := accounts["default"]
	if !ok || selected != cfg.Accounts["a-account"] {
		t.Fatalf("normalized accounts = %v, want default mapped to first sorted account", accounts)
	}
	if got := runtimeDefaultAccountFor(state); got != "default" {
		t.Fatalf("default account = %q, want default", got)
	}

	runtimeCore.SetMode(core.ModeLive)
	runtimeCore.SetEnv(core.EnvProd)
	accounts = runtimeAccountsFor(state)
	if len(accounts) != 2 || accounts["a-account"] == nil || accounts["z-account"] == nil {
		t.Fatalf("real account map = %v, want original accounts", accounts)
	}
	if got := runtimeDefaultAccountFor(state); got != "a-account" {
		t.Fatalf("real default account = %q, want a-account", got)
	}
}

func TestExplicitStrategyStateProjectsOnlyItsKlineFields(t *testing.T) {
	const sid int32 = 77
	const tf = "1m"
	makeState := func(field string) *State {
		state := NewState()
		job := &strat.StratJob{
			Ins: &orm.Instrument{ID: sid, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
			Strat: &strat.TradeStrat{
				Spec: strat.Spec{
					Name: "job",
				},
				Handlers: strat.Handlers{
					OnDataSubs: func(*strat.StratJob) []*strat.DataSub {
						return []*strat.DataSub{{Source: orm.SeriesSourceKline, Ins: &orm.Instrument{ID: sid, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}, TimeFrame: tf, Fields: []string{field}}}
					},
				},
			},
		}
		state.SetInfoJobMap("default", series.DataSubKey(orm.SeriesSourceKline, sid, tf), job)
		return state
	}

	first := makeState("open_interest_a")
	second := makeState("open_interest_b")
	third := makeState("global_field")
	_ = third

	firstFields := first.CollectKlineSubFields(nil, sid, tf)
	secondFields := second.CollectKlineSubFields(nil, sid, tf)
	if slices.Contains(firstFields, "open_interest_b") || slices.Contains(firstFields, "global_field") ||
		slices.Contains(secondFields, "open_interest_a") || slices.Contains(secondFields, "global_field") {
		t.Fatalf("runtime field projections crossed state boundaries: first=%v second=%v", firstFields, secondFields)
	}
	if !slices.Contains(firstFields, "open_interest_a") || !slices.Contains(secondFields, "open_interest_b") {
		t.Fatalf("runtime field projections omitted owned fields: first=%v second=%v", firstFields, secondFields)
	}
}

func TestStateRegistriesAreIndependent(t *testing.T) {
	first := NewState()
	second := NewState()

	first.versions["first"] = 1
	first.envs[strat.EnvKey{Sid: 1, TF: "1m"}] = nil
	first.tmpEnvs[strat.EnvKey{Sid: 1, TF: "1m"}] = nil
	first.accJobs["first"] = nil
	first.accInfoJobs["first"] = nil
	first.pairStrats[1] = nil
	first.forbidJobs[strat.EnvKey{Sid: 1, TF: "1m"}] = nil
	first.wsSubJobs["first"] = nil
	first.AccOdSubs["first"] = []strat.FnOdChange{nil}
	first.AccFailOpens["first"] = map[string]int{"reason": 1}
	first.SetCachedStrategy("first", &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "first",
		},
	})

	if len(second.versions) != 0 || len(second.envs) != 0 || len(second.tmpEnvs) != 0 ||
		len(second.accJobs) != 0 || len(second.accInfoJobs) != 0 || len(second.pairStrats) != 0 ||
		len(second.forbidJobs) != 0 || len(second.wsSubJobs) != 0 || len(second.AccOdSubs) != 0 ||
		len(second.AccFailOpens) != 0 || len(second.CachedStrategies()) != 0 {
		t.Fatal("state registries are shared")
	}
}

func TestStateSetForbidJobsIsInstanceLocal(t *testing.T) {
	first := NewState()
	second := NewState()
	first.SetForbidJobs(map[strat.EnvKey]map[string]bool{{Sid: 1, TF: "1m"}: {"first": true}})
	if got := jobForbidType(first, 1, "1m", "first"); got != 2 {
		t.Fatalf("first runtime forbid type = %d, want 2", got)
	}
	if got := jobForbidType(second, 1, "1m", "first"); got != 0 {
		t.Fatalf("second runtime forbid type = %d, want 0", got)
	}
}

func TestStateResetIsLocal(t *testing.T) {
	first := NewState()
	second := NewState()
	first.versions["first"] = 1
	second.versions["second"] = 2
	first.AddOdSub("first", nil)
	second.AddOdSub("second", nil)
	first.AddAccFailOpen("first", "reason")
	second.AddAccFailOpen("second", "reason")
	first.SetCachedStrategy("first", &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "first",
		},
	})
	second.SetCachedStrategy("second", &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "second",
		},
	})
	first.WsSubUnWatch = func(map[string][]int32) {}

	first.Reset()

	if len(first.versions) != 0 || len(first.AccOdSubs) != 0 || len(first.AccFailOpens) != 0 ||
		len(first.CachedStrategies()) != 0 || first.WsSubUnWatch != nil {
		t.Fatal("reset did not clear the first state")
	}
	if second.versions["second"] != 2 || len(second.AccOdSubs) != 1 ||
		second.AccFailOpens["second"]["reason"] != 1 {
		t.Fatal("reset changed the second state")
	}
	if cached, ok := second.GetCachedStrategy("second"); !ok || cached == nil || cached.Name != "second" {
		t.Fatal("reset changed the second strategy cache")
	}
}

func TestExplicitStrategyStatesUseIndependentCacheAndCleanup(t *testing.T) {
	const name = "explicit_state_cleanup_probe"
	oldFactory, hadFactory := strat.GetStrategyFactory(name)
	exits := 0
	strat.RegisterStrategy(name, func(*config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{
			Spec: strat.Spec{
				WsSubs: []strat.WsSub{{Kind: strat.WsTrade, Pairs: []string{"_cur_"}}},
			},
			Handlers: strat.Handlers{
				OnData: func(*strat.StratJob, *strat.DataEvent) {},
				OnStratExit: func() {
					exits++
				},
			},
		}
	})
	t.Cleanup(func() {
		if hadFactory {
			strat.RegisterStrategy(name, oldFactory)
		} else {
			strat.UnregisterStrategy(name)
		}
	})

	policy := &config.RunPolicyConfig{Name: name}
	first, second := NewState(), NewState()
	firstStgy := first.NewStrategy(policy)
	secondStgy := second.NewStrategy(policy)
	if firstStgy == secondStgy {
		t.Fatal("explicit states reused a global strategy object")
	}
	if first.NewStrategy(policy) != firstStgy {
		t.Fatal("state-local strategy cache missed an equivalent policy")
	}
	firstStgy.WsSubs[0].Pairs[0] = "FIRST"
	if secondStgy.WsSubs[0].Pairs[0] != "_cur_" {
		t.Fatal("explicit strategy websocket subscriptions are shared")
	}
	firstStgy.WsSubs[0].Pairs[0] = "_cur_"

	var firstUnwatch, secondUnwatch, legacyUnwatch int
	first.WsSubUnWatch = func(map[string][]int32) { firstUnwatch++ }
	second.WsSubUnWatch = func(map[string][]int32) { secondUnwatch++ }
	third := NewState()
	third.WsSubUnWatch = func(map[string][]int32) { legacyUnwatch++ }
	firstIns := &orm.Instrument{ID: 1, Symbol: "FIRST/USDT"}
	secondIns := &orm.Instrument{ID: 2, Symbol: "SECOND/USDT"}
	job := func(state *State, stgy *strat.TradeStrat, ins *orm.Instrument) *strat.StratJob {
		job := &strat.StratJob{Strat: stgy, Ins: ins, TimeFrame: "1m"}
		state.accJobs[config.DefAcc] = map[strat.EnvKey]map[string]*strat.StratJob{
			strat.Key(ins, "1m"): {stgy.Name: job},
		}
		state.wsSubJobs[core.WsSubTrade] = map[int32]map[*strat.StratJob]bool{
			ins.ID: {job: true},
		}
		return job
	}
	job(first, firstStgy, firstIns)
	job(second, secondStgy, secondIns)
	third.wsSubJobs[core.WsSubTrade] = map[int32]map[*strat.StratJob]bool{
		firstIns.ID: {first.accJobs[config.DefAcc][strat.Key(firstIns, "1m")][firstStgy.Name]: true},
	}

	first.ExitJobs()
	if firstUnwatch != 1 || secondUnwatch != 0 || legacyUnwatch != 0 {
		t.Fatalf("first cleanup callbacks = first %d, second %d, third %d", firstUnwatch, secondUnwatch, legacyUnwatch)
	}
	if len(first.wsSubJobs) != 1 || len(first.wsSubJobs[core.WsSubTrade]) != 1 {
		t.Fatal("first cleanup did not preserve independent registry shape")
	}
	if exits != 1 {
		t.Fatalf("first cleanup invoked %d strategy exit callbacks, want 1", exits)
	}

	second.ExitJobs()
	if secondUnwatch != 1 || legacyUnwatch != 0 || exits != 2 {
		t.Fatalf("second cleanup callbacks = second %d, third %d, exits %d", secondUnwatch, legacyUnwatch, exits)
	}
}
