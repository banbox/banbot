package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// rita round2: ExitAndFill (data-gap / bot_stop / force exits) must pay the configured slippage, adverse to the position.
func setupSlipExitTest(t *testing.T, bps float64) *orders.SimBroker {
	t.Helper()
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	state.SetMode(core.ModeBacktest)
	state.SetEnv(core.EnvDryRun)
	cfg := config.NewSpecWithDirs(&config.Config{Accounts: map[string]*config.AccountConfig{"cleanup-test": {}}, BaseCurrency: "USDT", WalletAmounts: map[string]float64{"USDT": 1_000_000}, BTNetCost: 15, BTSlippageBps: bps}, t.TempDir(), "")
	trader := newCompleteTraderForTest(t, &biz.RuntimeDeps{
		Env:            &rtenv.Env{Core: state, Clock: btime.NewClockState(true, nil), Config: cfg, Symbols: catalog.NewCatalog(), Markets: marketsTyped(&cleanupTestExchange{}, banexg.MarketLinear)},
		DefaultAccount: "cleanup-test"})
	mgr := &orders.SimBroker{EntryGate: orders.EntryGate{Account: "cleanup-test"}, CallBack: func(*ormo.InOutOrder, bool) {}, ZeroAmts: make(map[string]int)}
	mgr.BindRuntimeDeps(trader.RuntimeDependencies())
	mgr.WalletsForOrder().SetWallets(map[string]float64{"USDT": 1_000_000}) // a simulated account on its ledger
	return mgr
}

func TestRitaExitAndFillPaysSlippage(t *testing.T) {
	const last = 100.0
	for _, tc := range []struct {
		name  string
		bps   float64
		short bool
		want  float64
	}{
		{"long 10bps sells lower", 10, false, last * (1 - 0.001)},
		{"short 10bps buys higher", 10, true, last * (1 + 0.001)},
		{"long 0bps untouched", 0, false, last},
		{"short 0bps untouched", 0, true, last},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := setupSlipExitTest(t, tc.bps)
			sym := "RITA-SLIP/USDT:USDT"
			mgr.Clock.SetTimeMS(1_700_000_000_000)
			mgr.Prices.SetBarPriceAt(mgr.Clock.TimeMS(), insForTest(t, mgr.Symbols, sym, 0), last)
			mgr.Clock.SetTimeMS(mgr.Clock.TimeMS() + marketstate.Day10MSecs + 1)
			od := cleanupPendingExit(1, sym)
			od.BindState(mgr.OrderState())
			od.ExitTag, od.Exit, od.Short = "", nil, tc.short
			seedLedgerOrdersForTest(t, mgr, od)
			if err := mgr.ExitAndFill([]*ormo.InOutOrder{od}, &strat.ExitReq{Tag: core.ExitTagBotStop, Force: true}); err != nil {
				t.Fatal(err)
			}
			if od.Status != ormo.InOutStatusFullExit || math.Abs(od.Exit.Average-tc.want) > 1e-9 || math.Abs(od.Exit.Price-tc.want) > 1e-9 {
				t.Fatalf("exit avg=%v price=%v want=%v status=%d", od.Exit.Average, od.Exit.Price, tc.want, od.Status)
			}
		})
	}
}

// The final close of the run (CleanUp: bot_stop of every open position at the last historical price) is a market
// exit like any other and pays the same slippage, adverse to the position.
func TestCleanUpFinalCloseSlipsLikeAnyMarketExit(t *testing.T) {
	const last = 100.0
	for _, tc := range []struct {
		name  string
		bps   float64
		short bool
		want  float64
	}{
		{"long 10bps sells lower", 10, false, last * (1 - 0.001)},
		{"short 10bps buys higher", 10, true, last * (1 + 0.001)},
		{"long 0bps untouched", 0, false, last},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := setupSlipExitTest(t, tc.bps)
			sym := "CLEANUP-SLIP/USDT:USDT"
			mgr.Clock.SetTimeMS(1_700_000_000_000)
			mgr.Prices.SetBarPriceAt(mgr.Clock.TimeMS(), insForTest(t, mgr.Symbols, sym, 0), last)
			od := cleanupPendingExit(1, sym)
			od.BindState(mgr.OrderState())
			od.ExitTag, od.Exit, od.Short = "", nil, tc.short
			seedLedgerOrdersForTest(t, mgr, od)
			openOds, lock := mgr.OrderState().GetOpenODs(mgr.Account)
			lock.Lock()
			openOds[od.ID] = od
			lock.Unlock()
			mgr.CallBack = func(done *ormo.InOutOrder, _ bool) { // a closed order leaves the open set
				if done.Status == ormo.InOutStatusFullExit {
					lock.Lock()
					delete(openOds, done.ID)
					lock.Unlock()
				}
			}
			if err := mgr.CleanUp(); err != nil {
				t.Fatalf("%v (status=%d tag=%q exit=%+v)", err, od.Status, od.ExitTag, od.Exit)
			}
			if od.Status != ormo.InOutStatusFullExit || od.ExitTag != core.ExitTagBotStop || math.Abs(od.Exit.Average-tc.want) > 1e-9 {
				t.Fatalf("final close avg=%v want=%v tag=%q status=%d", od.Exit.Average, tc.want, od.ExitTag, od.Status)
			}
		})
	}
}
