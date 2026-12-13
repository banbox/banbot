package trader

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	orderspkg "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"

	ta "github.com/banbox/banta"
)

func enableStrictBacktest(t *testing.T) {
	t.Helper()
	oldMode, oldData := testBackTest, testCfg
	testBackTest = true
	testCfg.BTStrict = true
	t.Cleanup(func() {
		testBackTest = oldMode
		testCfg = oldData
	})
}

func orderIDs(orders []*ormo.InOutOrder) []int64 {
	ids := make([]int64, len(orders))
	for i, order := range orders {
		ids[i] = order.ID
	}
	return ids
}

func TestDeterministicExecutionViewsUseStableBusinessKeys(t *testing.T) {
	enableStrictBacktest(t)
	oldAccounts := testAccounts
	testAccounts = map[string]*config.AccountConfig{"z": {}, "a": {}, "m": {}}
	t.Cleanup(func() { testAccounts = oldAccounts })
	if got := slices.Collect(orderspkg.ExecutionAccountNames(processDepsForTest(t))); !slices.Equal(got, []string{"a", "m", "z"}) {
		t.Fatalf("accounts = %v", got)
	}

	jobs := map[string]*strat.StratJob{
		"z": {TimeFrame: "z"}, "a": {TimeFrame: "a"}, "m": {TimeFrame: "m"},
	}
	gotJobs := slices.Collect(orderspkg.ExecutionStratJobs(jobs, processDepsForTest(t)))
	if gotJobs[0].TimeFrame != "a" || gotJobs[1].TimeFrame != "m" || gotJobs[2].TimeFrame != "z" {
		t.Fatalf("jobs = %#v", gotJobs)
	}

	orders := map[int64]*ormo.InOutOrder{
		3: {IOrder: &ormo.IOrder{ID: 3, EnterAt: 20}},
		2: {IOrder: &ormo.IOrder{ID: 2, EnterAt: 10}},
		1: {IOrder: &ormo.IOrder{ID: 1, EnterAt: 10}},
	}
	if got := orderIDs(orderspkg.ExecutionOpenOrders(orders, processDepsForTest(t))); !slices.Equal(got, []int64{1, 2, 3}) {
		t.Fatalf("orders = %v", got)
	}
}

func TestSingleDefaultAccountExecutionView(t *testing.T) {
	oldMode, oldData, oldAccounts := testBackTest, testCfg, testAccounts
	testBackTest = true
	testCfg.BTStrict = true
	testAccounts = map[string]*config.AccountConfig{config.DefAcc: {}}
	t.Cleanup(func() {
		testBackTest, testCfg, testAccounts = oldMode, oldData, oldAccounts
	})

	if got := slices.Collect(orderspkg.ExecutionAccountNames(processDepsForTest(t))); !slices.Equal(got, []string{config.DefAcc}) {
		t.Fatalf("accounts = %v, want [%s]", got, config.DefAcc)
	}
}

func TestRuntimeExecutionAccountViewUsesOwnedConfig(t *testing.T) {
	oldAccounts := testAccounts
	testAccounts = map[string]*config.AccountConfig{"legacy-only": {}}
	t.Cleanup(func() { testAccounts = oldAccounts })

	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSpec(&config.Config{
			Accounts: map[string]*config.AccountConfig{"runtime-only": {}},
		})},
		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"runtime-only": {}})}
	if got := slices.Collect(orderspkg.ExecutionAccountNames(deps)); !slices.Equal(got, []string{"runtime-only"}) {
		t.Fatalf("runtime accounts = %v, want [runtime-only]", got)
	}
}

func TestFrozenReplayCanonicalizesMapOrderAndPreservesSuppliedSlice(t *testing.T) {
	oldMode, oldData := testBackTest, testCfg
	oldPairs, oldFilters, oldMgr := testCfg.Pairs, testCfg.PairFilters, testCfg.PairMgr
	testBackTest = true
	testCfg.BTStrict = true
	testCfg.BTNoKlineDownload = true
	testCfg.Pairs = []string{"BTC/USDT:USDT", "DOGE/USDT:USDT"}
	testCfg.PairFilters = nil
	testCfg.PairMgr = &config.PairMgrConfig{}
	t.Cleanup(func() {
		testBackTest, testCfg = oldMode, oldData
		testCfg.Pairs, testCfg.PairFilters, testCfg.PairMgr = oldPairs, oldFilters, oldMgr
	})

	insertions := [][]int64{{3, 1, 2}, {2, 3, 1}, {1, 2, 3}}
	enterAt := map[int64]int64{1: 20, 2: 20, 3: 10}
	for run := 0; run < 100; run++ {
		ordersByID := make(map[int64]*ormo.InOutOrder, 3)
		for _, id := range insertions[run%len(insertions)] {
			ordersByID[id] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id, EnterAt: enterAt[id]}}
		}
		if got := orderIDs(orderspkg.ExecutionOpenOrders(ordersByID, processDepsForTest(t))); !slices.Equal(got, []int64{3, 1, 2}) {
			t.Fatalf("run %d frozen map execution order = %v, want [3 1 2]", run, got)
		}
	}
}

func TestTryFireBatchesUsesStableTaskOrderWhenDeterministic(t *testing.T) {
	enableStrictBacktest(t)
	deps := processDepsForTest(t)
	deps.Orders, deps.Trading = ormo.NewOrderState(), biz.NewTradingState()

	for shift := 0; shift < 3; shift++ {
		state := engine.NewBatchState()
		var got []string
		strategy := &strat.TradeStrat{
			Spec: strat.Spec{
				Name: "demo",
			},
			Handlers: strat.Handlers{
				OnBatchJobs: func(jobs []*strat.StratJob) {
					for _, job := range jobs {
						got = append(got, job.Ins.Symbol)
					}
				},
			},
		}
		keys := []string{"z_main", "a_main", "m_main"}
		symbols := map[string]string{"z_main": "z", "a_main": "a", "m_main": "m"}
		for offset := range keys {
			key := keys[(shift+offset)%len(keys)]
			job := &strat.StratJob{Strat: strategy, Env: &ta.BarEnv{}, Ins: &orm.Instrument{ID: batchTestSid(symbols[key]), Symbol: symbols[key]}}
			AddBatchJob(deps, state, "default", "1h", job, nil)
		}
		TryFireBatches(deps, state, int64(^uint64(0)>>1), true)
		if !slices.Equal(got, []string{"a", "m", "z"}) {
			t.Fatalf("layout %d batch jobs = %v", shift, got)
		}
	}
}

func TestAddBatchJobReusesPendingPairTask(t *testing.T) {
	deps := processDepsForTest(t)
	deps.Orders, deps.Trading = ormo.NewOrderState(), biz.NewTradingState()
	state := engine.NewBatchState()
	var got []*strat.StratJob
	strategy := &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "demo",
		},
		Handlers: strat.Handlers{
			OnBatchJobs: func(jobs []*strat.StratJob) {
				got = append(got, jobs...)
			},
		},
	}
	first := &strat.StratJob{
		Strat: strategy,
		Env:   &ta.BarEnv{},
		Ins:   &orm.Instrument{Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
	}
	latest := &strat.StratJob{Strat: strategy, Env: &ta.BarEnv{}, Ins: first.Ins}
	AddBatchJob(deps, state, "default", "15m", first, nil)
	AddBatchJob(deps, state, "default", "15m", latest, nil)
	TryFireBatches(deps, state, int64(^uint64(0)>>1), true)
	if len(got) != 1 || got[0] != latest {
		t.Fatalf("batch jobs = %v, want only latest job", got)
	}
}

func TestDataOnlySeriesUsesStableAccountAndJobOrderWhenDeterministic(t *testing.T) {
	enableStrictBacktest(t)
	oldAccounts, oldEnvReal := testAccounts, testEnvReal
	testAccounts = map[string]*config.AccountConfig{"z": {}, "a": {}}
	testEnvReal = true
	t.Cleanup(func() {
		testAccounts, testEnvReal = oldAccounts, oldEnvReal
	})
	deps := processDepsForTest(t)
	deps.Strategies = engine.NewState()

	evt := &orm.DataSeries{Source: "macro", Sid: 1, TimeFrame: "1d", Values: map[string]interface{}{"value": 1.0}}
	subKey := series.DataSubKey(evt.Source, evt.Sid, evt.TimeFrame)
	var got []string
	for _, account := range []string{"z", "a"} {
		var jobs []*strat.StratJob
		for _, key := range []string{"z", "a"} {
			label := account + key
			jobs = append(jobs, &strat.StratJob{
				Strat: &strat.TradeStrat{
					Spec: strat.Spec{
						Name: key,
					},
					Handlers: strat.Handlers{
						OnData: func(job *strat.StratJob, _ *strat.DataEvent) {
							got = append(got, job.More.(string))
						},
					},
				},
				DataHub: strat.NewDataHub(), Ins: &orm.Instrument{ID: 1, Symbol: "macro"}, More: label,
			})
		}
		deps.Strategies.SetInfoJobMap(account, subKey, jobs...)
	}
	if err := (&Trader{runtime: deps}).feedDataOnlySeries(evt, &orm.Instrument{ID: 1, Symbol: "macro"}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{"aa", "az", "za", "zz"}) {
		t.Fatalf("data-only callbacks = %v", got)
	}
}

// executionOpenOrders must equal a naive (enter-time, id) sort after any mutation of the
// open-order map (add, delete, replace, re-time, re-id).
func TestExecutionOpenOrdersMatchesNaiveSort(t *testing.T) {
	enableStrictBacktest(t)
	fresh := func(m map[int64]*ormo.InOutOrder) []int64 {
		list := make([]*ormo.InOutOrder, 0, len(m))
		for _, od := range m {
			list = append(list, od)
		}
		slices.SortFunc(list, func(a, b *ormo.InOutOrder) int {
			if a.RealEnterMS() != b.RealEnterMS() {
				return int(a.RealEnterMS() - b.RealEnterMS())
			}
			return int(a.ID - b.ID)
		})
		return orderIDs(list)
	}
	open := map[int64]*ormo.InOutOrder{}
	var next int64 = 1
	seed := uint64(12345)
	rnd := func(n int) int {
		seed = seed*6364136223846793005 + 1442695040888963407
		return int((seed >> 33) % uint64(n))
	}
	for step := 0; step < 4000; step++ {
		switch rnd(5) {
		case 0:
			open[next] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: next, EnterAt: int64(rnd(50))}}
			next++
		case 1:
			for id := range open {
				delete(open, id)
				break
			}
		case 2:
			for _, od := range open {
				od.EnterAt = int64(rnd(50))
				break
			}
		case 3:
			for id, od := range open {
				nu := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: od.ID, EnterAt: od.EnterAt}}
				open[id] = nu
				break
			}
		}
		if got, want := orderIDs(orderspkg.ExecutionOpenOrders(open, processDepsForTest(t))), fresh(open); !slices.Equal(got, want) {
			t.Fatalf("step %d: cached %v != fresh %v", step, got, want)
		}
	}
}
