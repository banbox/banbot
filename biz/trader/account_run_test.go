package trader

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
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

	mgr := &orders.SimBroker{}
	deps.Trading.SetOrderManager("b", mgr)
	second := trader.accountRuns()
	if second == first || second.find("b").mgr != mgr || second.find("b").bars != account.BarObserver(mgr) {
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
	mgr := &orders.SimBroker{}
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
	var buf [orders.OrderIDSetLinear]int64
	set := orders.OrderIDSet{Ids: buf[:0]}
	for id := int64(1); id <= 3*orders.OrderIDSetLinear; id++ {
		if set.Has(id) {
			t.Fatalf("id %d present before add", id)
		}
		set.AddOrder(&ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id}, Exit: &ormo.ExOrder{}})
	}
	for id := int64(1); id <= 3*orders.OrderIDSetLinear; id++ {
		if !set.Has(id) || !set.Has(-id) {
			t.Fatalf("id %d (or its exit) missing", id)
		}
	}
	if set.Has(0) || set.Has(3*orders.OrderIDSetLinear+1) {
		t.Fatal("unknown id reported present")
	}
	if set.M == nil {
		t.Fatal("large set must switch to a map")
	}
}

func TestTradingStateResetReleasesServices(t *testing.T) {
	state := biz.NewTradingState()
	biz.SlotOf[orders.HubAccountReader](state).Store(&orders.HubAccountReader{})
	biz.SlotOf[orders.HubTSReaderEntry](state).Store(&orders.HubTSReaderEntry{})
	biz.SlotOf[orders.TSOrderMgr](state).Store(&orders.TSOrderMgr{})
	control.BindScriptController(state, newFakeScriptCtl())
	_, stop := state.SubscribeDashboardChanges("acc", true, true)
	defer stop()
	state.Reset()
	if biz.SlotOf[orders.HubAccountReader](state).Load() != nil || biz.SlotOf[orders.HubTSReaderEntry](state).Load() != nil || biz.SlotOf[orders.TSOrderMgr](state).Load() != nil || biz.SlotOf[control.ScriptBinding](state).Ensure().Get() != nil {
		t.Fatal("Reset left runtime services bound")
	}
}
