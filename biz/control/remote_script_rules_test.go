package control

import (
	"strconv"
	"strings"
	"testing"

	acct "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

type ruleExitMgr struct {
	acct.IOrderMgr
	exits []*strat.ExitReq
}

func (m *ruleExitMgr) ExitOrder(od *ormo.InOutOrder, req *strat.ExitReq) (*ormo.InOutOrder, *errs.Error) {
	m.exits = append(m.exits, req)
	return od, nil
}

type ruleFixture struct {
	svc   *RemoteCommandService
	deps  *biz.RuntimeDeps
	mgr   *ruleExitMgr
	order *ormo.InOutOrder
	edits int
	sent  int
}

func newRuleFixture(t *testing.T, env core.EnvKind, leverage float64) *ruleFixture {
	t.Helper()
	state := core.NewStateWith(core.WithEnv(env))
	state.SetMode(core.ModeLive)
	f := &ruleFixture{mgr: &ruleExitMgr{}}
	f.deps = &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Clock: btime.NewClockState(true, nil), Config: config.NewSpec(&config.Config{Leverage: leverage})},

		Trading: biz.NewTradingState(), Orders: ormo.NewOrderState(),
		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"a": {}}), DefaultAccount: "a",
	}
	f.deps.Trading.SetOrderManager("a", f.mgr)
	f.order = &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: 7, Symbol: "BTC/USDT", Strategy: "demo", Status: ormo.InOutStatusFullEnter, InitPrice: 100},
		Enter:  &ormo.ExOrder{Side: banexg.OdSideBuy, Filled: 1, Average: 100},
	}
	open, lock := f.deps.Orders.GetOpenODs("a")
	lock.Lock()
	open[7] = f.order
	lock.Unlock()
	f.deps.Orders.SetSoftwareEditListener(func(*ormo.InOutOrder, string) { f.edits++ })
	f.order.BindState(f.deps.Orders)
	f.svc = NewRemoteCommandService(f.deps)
	return f
}

func (f *ruleFixture) run(action string, sc RemoteScript) error {
	if sc.ID == "" {
		sc.ID = "r"
	}
	f.sent++
	sc.CommandID = "c/" + strconv.Itoa(f.sent)
	_, err := f.svc.Run(RemoteCommand{Source: RemoteSourceScript, Actor: "script:r", Principal: "script:r", Account: "a",
		Action: action, Idempotency: sc.CommandID, Confirmed: true, Script: &sc})
	if err != nil {
		return err
	}
	return nil
}

func wantErr(t *testing.T, err error, part string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), part) {
		t.Fatalf("error = %v, want %q", err, part)
	}
}

func stopOf(od *ormo.InOutOrder) float64 {
	if sl := od.GetStopLoss(); sl != nil && sl.ExitTrigger != nil {
		return sl.Price
	}
	return 0
}

func TestScriptSetStopOnlyTightens(t *testing.T) {
	f := newRuleFixture(t, core.EnvDryRun, 1)
	set := func(price float64) error {
		return f.run(RemoteActionScriptSetStop, RemoteScript{Symbol: "BTC/USDT", OrderID: 7, StopPrice: price, Rule: true})
	}
	for _, c := range []struct{ ask, want float64 }{{90, 90}, {85, 90}, {95, 95}} {
		if err := set(c.ask); err != nil {
			t.Fatal(err)
		}
		if got := stopOf(f.order); got != c.want {
			t.Fatalf("after %v: stop %v want %v", c.ask, got, c.want)
		}
	}
	if f.edits != 2 {
		t.Fatalf("edits %d: a loosening price must not reach the order manager", f.edits)
	}
	wantErr(t, f.run(RemoteActionScriptSetStop, RemoteScript{Symbol: "BTC/USDT", OrderID: 8, StopPrice: 1}), "no open order")
	wantErr(t, f.run(RemoteActionScriptSetStop, RemoteScript{Symbol: "ETH/USDT", OrderID: 7, StopPrice: 1}), "no open order")
	wantErr(t, f.run(RemoteActionScriptSetStop, RemoteScript{Symbol: "BTC/USDT", OrderID: 7}), "stop_price")
}

func TestScriptExitByOrderIDNeedsNoCarrier(t *testing.T) {
	f := newRuleFixture(t, core.EnvDryRun, 1)
	wantErr(t, f.run(RemoteActionScriptExit, RemoteScript{Symbol: "BTC/USDT"}), "carrier")
	wantErr(t, f.run(RemoteActionScriptExit, RemoteScript{Symbol: "ETH/USDT", OrderID: 7}), "no open order")
	wantErr(t, f.run(RemoteActionScriptExit, RemoteScript{Symbol: "BTC/USDT", OrderID: 7, Leverage: 2}), "leverage")
	if err := f.run(RemoteActionScriptExit, RemoteScript{Symbol: "BTC/USDT", OrderID: 7, Tag: "trail"}); err != nil {
		t.Fatal(err)
	}
	if len(f.mgr.exits) != 1 || f.mgr.exits[0].Tag != "trail" || f.mgr.exits[0].OrderID != 7 {
		t.Fatalf("exits %+v", f.mgr.exits)
	}
}

func TestRuleIntentsOnRealAccounts(t *testing.T) {
	exit := RemoteScript{Symbol: "BTC/USDT", OrderID: 7, Rule: true}
	// testnet: a rule needs no pre-authorization, a local script still does
	f := newRuleFixture(t, core.EnvTest, 1)
	if err := f.run(RemoteActionScriptExit, exit); err != nil {
		t.Fatal(err)
	}
	local := exit
	local.Rule = false
	wantErr(t, f.run(RemoteActionScriptExit, local), "blocked")
	// production: rules are refused without the operator's pre-authorization
	f = newRuleFixture(t, core.EnvProd, 1)
	wantErr(t, f.run(RemoteActionScriptExit, exit), "blocked")
	if len(f.mgr.exits) != 0 {
		t.Fatal("a refused intent reached the order manager")
	}
}

func TestRuleEntryRefusedAboveItsMaxLeverage(t *testing.T) {
	f := newRuleFixture(t, core.EnvDryRun, 5)
	enter := RemoteScript{Symbol: "BTC/USDT", Side: "long", Carrier: "demo", Cost: 1, MaxCost: 1, Rule: true}
	wantErr(t, f.run(RemoteActionScriptEnter, enter), "max_leverage")
	enter.MaxLeverage = 5
	wantErr(t, f.run(RemoteActionScriptEnter, enter), "strategy task") // past the leverage gate
	// ctx.enter({leverage}) must be the account's: an order cannot have its own
	enter.Leverage = 3
	wantErr(t, f.run(RemoteActionScriptEnter, enter), "cannot be applied")
	enter.Leverage = 5
	wantErr(t, f.run(RemoteActionScriptEnter, enter), "strategy task")
}

func TestManagedRobotRefusesLocalScriptWrites(t *testing.T) {
	t.Setenv(config.ScriptManagedEnv, "1")
	f := newRuleFixture(t, core.EnvDryRun, 1)
	for _, action := range []string{RemoteActionScriptActivate, RemoteActionScriptRollback} {
		_, err := f.svc.Run(RemoteCommand{Source: RemoteSourceWeb, Actor: "o", Account: "a", Action: action,
			Script: &RemoteScript{ID: "x", Pairs: []string{"BTC/USDT"}}, Confirmed: true})
		if err == nil || !strings.Contains(err.Error(), "managed") {
			t.Fatalf("%s: %v", action, err)
		}
	}
	_, err := f.svc.Run(RemoteCommand{Source: RemoteSourceTelegram, Actor: "o", Account: "a", Action: RemoteActionScriptDisable,
		Script: &RemoteScript{ID: "x"}})
	if err != nil && strings.Contains(err.Error(), "managed") {
		t.Fatalf("disable must stay possible: %v", err)
	}
}

// Every live and dry_run robot trades through the execution Hub: its manager reports the Hub kind, and scripts
// must be able to trade on it. Only an account without an order manager or with no_trade is read-only.
type hubKindMgr struct{ ruleExitMgr }

func (hubKindMgr) AccountKind() acct.AccountKind { return acct.AccountHub }

func TestScriptsTradeOnExecutionHubAccounts(t *testing.T) {
	f := newRuleFixture(t, core.EnvDryRun, 1)
	f.deps.Trading.SetOrderManager("a", &hubKindMgr{})
	if _, _, readOnly := f.svc.ScriptAccountMode("a"); readOnly {
		t.Fatal("a Hub account with an order manager is not read-only")
	}
	if _, _, readOnly := f.svc.ScriptAccountMode("nobody"); !readOnly {
		t.Fatal("an account without an order manager is read-only")
	}
}
