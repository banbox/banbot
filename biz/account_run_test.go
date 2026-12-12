package biz

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/rtenv"
	"slices"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
)

func TestAccountRunsRebuildOnRegistryChange(t *testing.T) {
	trader, deps := explicitTraderForTest(t)
	deps.Accounts = rtenv.NewAccountBook(map[string]*config.AccountConfig{"b": {}, "a": {}})
	deps.DefaultAccount = "a"
	deps.Core.SetMode(core.ModeLive)
	deps.Core.SetEnv(core.EnvProd)

	first := trader.accountRuns()
	if first != trader.accountRuns() {
		t.Fatal("snapshot rebuilt without any change")
	}
	var keys []string
	for _, run := range first.runs {
		keys = append(keys, run.key)
		if run.mgr != nil || run.acct.Wallet != nil {
			t.Fatalf("%s: manager/wallet resolved before they exist", run.key)
		}
	}
	if !slices.Equal(keys, []string{"a", "b"}) {
		t.Fatalf("runs are not in name order: %v", keys)
	}

	mgr := &SimBroker{}
	deps.Trading.SetOrderManager("b", mgr)
	second := trader.accountRuns()
	if second == first || second.find("b").mgr != mgr || second.find("b").bars != barObserver(mgr) {
		t.Fatal("registering a manager must rebuild the snapshot")
	}
	if len(second.managers) != 1 || second.managers[0].name != "b" {
		t.Fatalf("managers = %+v", second.managers)
	}

	wallet := deps.Trading.Wallet("a")
	if third := trader.accountRuns(); third == second || third.find("a").acct.Wallet != wallet {
		t.Fatal("creating a wallet must rebuild the snapshot")
	}

	before := trader.accountRuns()
	deps.Accounts.Map()["c"] = &config.AccountConfig{}
	if after := trader.accountRuns(); after == before || after.find("c") == nil {
		t.Fatal("a new account must rebuild the snapshot")
	}

	// the open-order registry replaced by a reset invalidates the cached maps
	run := trader.accountRuns().find("a")
	deps.Orders.Reset()
	if again := trader.accountRuns().find("a"); again == run {
		t.Fatal("Orders.Reset must rebuild the snapshot")
	} else if len(again.openOds) != 0 {
		t.Fatal("rebuilt run kept the stale open-order map")
	}

	deps.Trading.Reset()
	if trader.accountRuns().find("a").mgr != nil {
		t.Fatal("Trading.Reset must drop the managers from the snapshot")
	}
}

func TestAccountRunsSimulatedAccountsShareDefault(t *testing.T) {
	trader, deps := explicitTraderForTest(t)
	deps.Accounts = rtenv.NewAccountBook(map[string]*config.AccountConfig{"x": {}, "y": {NoTrade: true}})
	deps.DefaultAccount = "def"
	deps.Core.SetEnv(core.EnvDryRun)
	mgr := &SimBroker{}
	deps.Trading.SetOrderManager("def", mgr)
	runs := trader.accountRuns()
	for _, key := range []string{"x", "y"} {
		if run := runs.find(key); run.name != "def" || run.mgr != mgr {
			t.Fatalf("%s must be served by the default account: %+v", key, run)
		}
	}
	if runs.find("y").trades() || !runs.find("x").trades() {
		t.Fatal("NoTrade must exclude only its own account")
	}
}

func TestOrderIDSetSpillsToMap(t *testing.T) {
	var buf [orderIDSetLinear]int64
	set := orderIDSet{ids: buf[:0]}
	for id := int64(1); id <= 3*orderIDSetLinear; id++ {
		if set.has(id) {
			t.Fatalf("id %d present before add", id)
		}
		set.addOrder(&ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id}, Exit: &ormo.ExOrder{}})
	}
	for id := int64(1); id <= 3*orderIDSetLinear; id++ {
		if !set.has(id) || !set.has(-id) {
			t.Fatalf("id %d (or its exit) missing", id)
		}
	}
	if set.has(0) || set.has(3*orderIDSetLinear+1) {
		t.Fatal("unknown id reported present")
	}
	if set.m == nil {
		t.Fatal("large set must switch to a map")
	}
}

func TestTradingStateResetReleasesServices(t *testing.T) {
	state := NewTradingState()
	state.hubReader.Store(&HubAccountReader{})
	state.hubTS.Store(&hubTSReaderEntry{})
	state.hubSettle.Store(&HubOrderMgr{})
	BindScriptController(state, newFakeScriptCtl())
	_, stop := state.SubscribeDashboardChanges("acc", true, true)
	defer stop()
	state.Reset()
	if state.hubReader.Load() != nil || state.hubTS.Load() != nil || state.hubSettle.Load() != nil || state.scripts.get() != nil {
		t.Fatal("Reset left runtime services bound")
	}
}
