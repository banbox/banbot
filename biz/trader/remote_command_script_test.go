package trader

import (
	"strings"
	"sync"
	"testing"
	"time"

	acct "github.com/banbox/banbot/biz/account"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

type fakeScriptCtl struct {
	mu        sync.Mutex
	gen       map[string]int64
	active    map[string]control.RemoteScriptInfo
	activates []control.RemoteScript
	confirmed []bool
	disables  []string
	rollbacks []string
}

func newFakeScriptCtl() *fakeScriptCtl {
	return &fakeScriptCtl{gen: map[string]int64{}, active: map[string]control.RemoteScriptInfo{}}
}

func (f *fakeScriptCtl) Info(id string) (control.RemoteScriptInfo, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	i, ok := f.active[id]
	return i, ok
}

func (f *fakeScriptCtl) List() []control.RemoteScriptInfo { return nil }

func (f *fakeScriptCtl) Generation(id string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gen[id]
}

func (f *fakeScriptCtl) Activate(req control.RemoteScript, account, actor string, confirmed bool) (control.RemoteScriptInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.activates = append(f.activates, req)
	f.confirmed = append(f.confirmed, confirmed)
	f.gen[req.ID]++
	i := control.RemoteScriptInfo{ID: req.ID, Hash: req.Hash, Capabilities: req.Capabilities}
	f.active[req.ID] = i
	return i, nil
}

func (f *fakeScriptCtl) Disable(id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.disables = append(f.disables, id)
	delete(f.active, id)
	f.gen[id]++
	return nil
}

func (f *fakeScriptCtl) Rollback(id string) (control.RemoteScriptInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rollbacks = append(f.rollbacks, id)
	f.gen[id]++
	return f.active[id], nil
}

func scriptTestAccounts() map[string]*config.AccountConfig {
	return map[string]*config.AccountConfig{"acc": {}}
}

func notifyActivate(id string) control.RemoteCommand {
	return control.RemoteCommand{
		Source: control.RemoteSourceWeb, Actor: "agent", Account: "acc", Action: control.RemoteActionScriptActivate,
		Script: &control.RemoteScript{ID: id, Hash: "h1", Pairs: []string{"BTC/USDT"}, TimeFrames: []string{"1h"},
			Capabilities: []script.Capability{script.CapDataRead, script.CapNotify}},
	}
}

func TestScriptActivateIdempotencyKeyIsIDAndHashAndRateLimitIsPerScript(t *testing.T) {
	now := time.Unix(100, 0)
	svc := remoteServiceForTest(t, scriptTestAccounts())
	svc.Now = func() time.Time { return now }
	ctl := newFakeScriptCtl()
	svc.SetScriptController(ctl)

	if _, err := svc.Run(notifyActivate("a")); err != nil {
		t.Fatalf("first activate: %v", err)
	}
	// An Agent updating other scripts back to back must not hit the 1/s limit.
	if _, err := svc.Run(notifyActivate("b")); err != nil {
		t.Fatalf("second script rate limited: %v", err)
	}
	// Same script again inside the control gap is limited (the generation moved,
	// so it is not an idempotent replay).
	if _, err := svc.Run(notifyActivate("a")); err == nil || !strings.Contains(err.Error(), "rate limited") {
		t.Fatalf("expected per-script rate limit, got %v", err)
	}
	now = now.Add(control.RemoteScriptControlGap)
	if _, err := svc.Run(notifyActivate("a")); err != nil {
		t.Fatalf("after gap: %v", err)
	}
	if len(ctl.activates) != 3 {
		t.Fatalf("activates=%d", len(ctl.activates))
	}
}

func TestScriptActivateIdempotentReplayWithExplicitKey(t *testing.T) {
	svc := remoteServiceForTest(t, scriptTestAccounts())
	ctl := newFakeScriptCtl()
	svc.SetScriptController(ctl)
	cmd := notifyActivate("a")
	cmd.Idempotency = "k1"
	if _, err := svc.Run(cmd); err != nil {
		t.Fatal(err)
	}
	res, err := svc.Run(cmd)
	if err != nil || !res.Idempotent || len(ctl.activates) != 1 {
		t.Fatalf("res=%+v err=%v n=%d", res, err, len(ctl.activates))
	}
	cmd.Script = &control.RemoteScript{ID: "a", Hash: "h2", Pairs: []string{"ETH/USDT"}}
	if _, err = svc.Run(cmd); err == nil {
		t.Fatal("same key with a different payload must be rejected")
	}
}

func TestScriptDefaultKeyDedupesRetriesButNotAfterStateChange(t *testing.T) {
	now := time.Unix(100, 0)
	svc := remoteServiceForTest(t, scriptTestAccounts())
	svc.Now = func() time.Time { return now }
	ctl := newFakeScriptCtl()
	svc.SetScriptController(ctl)
	cmd := control.RemoteCommand{Source: control.RemoteSourceWeb, Actor: "agent", Account: "acc", Action: control.RemoteActionScriptDisable, Script: &control.RemoteScript{ID: "a", Hash: "h1"}}
	// no state change yet (generation unchanged by a failing call): a retry key is identical
	key1 := svc.ScriptDefaultKey(cmd)
	if key1 != "script:a:h1:script_disable:0" {
		t.Fatalf("key=%s", key1)
	}
	if _, err := svc.Run(cmd); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	if _, err := svc.Run(cmd); err != nil {
		t.Fatal(err)
	}
	if len(ctl.disables) != 2 {
		t.Fatalf("a repeated disable after a state change must run again, got %d", len(ctl.disables))
	}
}

func TestScriptDisableAndRollbackRules(t *testing.T) {
	now := time.Unix(100, 0)
	svc := remoteServiceForTest(t, scriptTestAccounts())
	svc.Now = func() time.Time { return now }
	ctl := newFakeScriptCtl()
	svc.SetScriptController(ctl)
	if _, err := svc.Run(control.RemoteCommand{Source: control.RemoteSourceTelegram, Actor: "u", Account: "acc",
		Action: control.RemoteActionScriptRollback, Script: &control.RemoteScript{ID: "x"}}); err == nil {
		t.Fatal("rollback of a script that is not enabled must fail")
	}
	now = now.Add(time.Second)
	ctl.active["x"] = control.RemoteScriptInfo{ID: "x", Capabilities: []script.Capability{script.CapNotify}}
	if _, err := svc.Run(control.RemoteCommand{Source: control.RemoteSourceTelegram, Actor: "u", Account: "acc",
		Action: control.RemoteActionScriptRollback, Script: &control.RemoteScript{ID: "x"}}); err != nil || len(ctl.rollbacks) != 1 {
		t.Fatalf("notify-only rollback should pass: %v", err)
	}
	ctl.active["t"] = control.RemoteScriptInfo{ID: "t", Capabilities: []script.Capability{script.CapTrade}}
	if _, err := svc.Run(control.RemoteCommand{Source: control.RemoteSourceTelegram, Actor: "u2", Account: "acc",
		Action: control.RemoteActionScriptRollback, Script: &control.RemoteScript{ID: "t"}}); err == nil {
		t.Fatal("rollback of a trade script needs confirmation")
	}
}

func TestScriptRunnerNotAvailable(t *testing.T) {
	if _, err := remoteServiceForTest(t, scriptTestAccounts()).Run(notifyActivate("a")); err == nil {
		t.Fatal("no controller must be an error")
	}
}

type fakeMgr struct {
	acct.IOrderMgr
	mu     sync.Mutex
	exited []int64
}

func (m *fakeMgr) ExitOrder(od *ormo.InOutOrder, req *strat.ExitReq) (*ormo.InOutOrder, *errs.Error) {
	m.mu.Lock()
	m.exited = append(m.exited, od.ID)
	m.mu.Unlock()
	return od, nil
}

func scriptDeps(real bool, env string, mgr accountpkg.IOrderMgr) *biz.RuntimeDeps {
	trading := biz.NewTradingState()
	if mgr != nil {
		trading.SetOrderManager("acc", mgr)
	}
	return &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithEnv(core.ParseEnv(env)), core.WithMode(core.ModeBy(false, real)))},

		Trading: trading, Orders: ormo.NewOrderState(),
		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"acc": {}}), DefaultAccount: "acc",
	}
}

func tradeActivate(carrier string, maxCost float64, confirmed bool) control.RemoteCommand {
	return control.RemoteCommand{
		Source: control.RemoteSourceWeb, Actor: "owner", Account: "acc", Action: control.RemoteActionScriptActivate, Confirmed: confirmed,
		Script: &control.RemoteScript{ID: "t", Hash: "h", Pairs: []string{"BTC/USDT"}, TimeFrames: []string{"1h"}, Carrier: carrier,
			MaxCost: maxCost, Capabilities: []script.Capability{script.CapNotify, script.CapTrade}},
	}
}

func TestScriptActivateTradeMatrix(t *testing.T) {
	cases := []struct {
		name    string
		real    bool
		env     string
		mgr     accountpkg.IOrderMgr
		cmd     control.RemoteCommand
		wantErr string
	}{
		{"real account is blocked even when confirmed", true, core.RunEnvProd, &fakeMgr{}, tradeActivate("s", 10, true), "pre-authorization"},
		{"read-only account (no order manager)", false, core.RunEnvDryRun, nil, tradeActivate("s", 10, true), "read-only"},
		{"dry run needs confirmation", false, core.RunEnvDryRun, &fakeMgr{}, tradeActivate("s", 10, false), "requires confirmation"},
		{"trade needs carrier and max cost", false, core.RunEnvDryRun, &fakeMgr{}, tradeActivate("", 10, true), "carrier"},
		{"max cost required", false, core.RunEnvDryRun, &fakeMgr{}, tradeActivate("s", 0, true), "max_cost"},
		{"dry run confirmed", false, core.RunEnvDryRun, &fakeMgr{}, tradeActivate("s", 10, true), ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			svc := control.NewRemoteCommandService(scriptDeps(c.real, c.env, c.mgr))
			ctl := newFakeScriptCtl()
			svc.SetScriptController(ctl)
			_, err := svc.Run(c.cmd)
			if c.wantErr == "" {
				if err != nil || len(ctl.activates) != 1 || !ctl.confirmed[0] {
					t.Fatalf("err=%v activates=%d", err, len(ctl.activates))
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Fatalf("err=%v want substring %q", err, c.wantErr)
			}
			if len(ctl.activates) != 0 {
				t.Fatal("controller reached despite the rejection")
			}
		})
	}
}

func TestScriptDisableAllowedOnRealAccount(t *testing.T) {
	svc := control.NewRemoteCommandService(scriptDeps(true, core.RunEnvProd, &fakeMgr{}))
	ctl := newFakeScriptCtl()
	svc.SetScriptController(ctl)
	if _, err := svc.Run(control.RemoteCommand{Source: control.RemoteSourceTelegram, Actor: "u", Account: "acc",
		Action: control.RemoteActionScriptDisable, Script: &control.RemoteScript{ID: "t"}}); err != nil || len(ctl.disables) != 1 {
		t.Fatalf("disable must never be blocked: %v", err)
	}
}

func intentCmd(action, symbol, side string, confirmed bool) control.RemoteCommand {
	return control.RemoteCommand{
		Source: control.RemoteSourceScript, Actor: "script:t", Account: "acc", Action: action, Confirmed: confirmed,
		Script: &control.RemoteScript{ID: "t", Hash: "h", Carrier: "s", MaxCost: 10, Symbol: symbol, Side: side, Cost: 5,
			Event: "1", CommandID: "script/t/h/1/0/" + symbol},
	}
}

func TestScriptIntentGuards(t *testing.T) {
	cases := []struct {
		name    string
		real    bool
		env     string
		mgr     accountpkg.IOrderMgr
		mod     func(*control.RemoteCommand)
		wantErr string
	}{
		{"real blocked", true, core.RunEnvProd, &fakeMgr{}, nil, "pre-authorization"},
		{"read only", false, core.RunEnvDryRun, nil, nil, "read-only"},
		{"unconfirmed activation", false, core.RunEnvDryRun, &fakeMgr{}, func(c *control.RemoteCommand) { c.Confirmed = false }, "requires confirmation"},
		{"only the runner may submit", false, core.RunEnvDryRun, &fakeMgr{}, func(c *control.RemoteCommand) { c.Source = control.RemoteSourceWeb }, "signal runner"},
		{"cost above activation cap", false, core.RunEnvDryRun, &fakeMgr{}, func(c *control.RemoteCommand) { c.Script.Cost = 11 }, "max_cost"},
		{"bad side", false, core.RunEnvDryRun, &fakeMgr{}, func(c *control.RemoteCommand) { c.Script.Side = "x" }, "side"},
		{"no carrier job", false, core.RunEnvDryRun, &fakeMgr{}, nil, "strategy task"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			svc := control.NewRemoteCommandService(scriptDeps(c.real, c.env, c.mgr))
			svc.Run(control.RemoteCommand{}) // exercise audit-free zero command rejection path
			cmd := intentCmd(control.RemoteActionScriptEnter, "BTC/USDT", "long", true)
			if c.mod != nil {
				c.mod(&cmd)
			}
			_, err := svc.Run(cmd)
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Fatalf("err=%v want %q", err, c.wantErr)
			}
		})
	}
}

func TestScriptExitClosesOnlyCarrierOrdersOfTheSymbol(t *testing.T) {
	mgr := &fakeMgr{}
	deps := scriptDeps(false, core.RunEnvDryRun, mgr)
	svc := control.NewRemoteCommandService(deps)
	open, lock := deps.Orders.GetOpenODs("acc")
	lock.Lock()
	mk := func(id int64, sym, strategy string, short bool) {
		open[id] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id, Symbol: sym, Strategy: strategy, Short: short}}
	}
	mk(1, "BTC/USDT", "s", false)
	mk(2, "BTC/USDT", "s", true)
	mk(3, "BTC/USDT", "other", false)
	mk(4, "ETH/USDT", "s", false)
	lock.Unlock()

	res, err := svc.Run(intentCmd(control.RemoteActionScriptExit, "BTC/USDT", "long", true))
	if err != nil || res.CloseNum != 1 || len(mgr.exited) != 1 || mgr.exited[0] != 1 {
		t.Fatalf("res=%+v err=%v exited=%v", res, err, mgr.exited)
	}
	// replay of the same CommandID does not close again
	res, err = svc.Run(intentCmd(control.RemoteActionScriptExit, "BTC/USDT", "long", true))
	if err != nil || !res.Idempotent || len(mgr.exited) != 1 {
		t.Fatalf("replay res=%+v err=%v exited=%v", res, err, mgr.exited)
	}
	// no side filter closes both directions of the carrier on that symbol
	cmd := intentCmd(control.RemoteActionScriptExit, "BTC/USDT", "", true)
	cmd.Script.CommandID = "script/t/h/2/0/BTC/USDT"
	if res, err = svc.Run(cmd); err != nil || len(mgr.exited) != 3 {
		t.Fatalf("res=%+v err=%v exited=%v", res, err, mgr.exited)
	}
}

func TestScriptIntentsAreNotRateLimited(t *testing.T) {
	deps := scriptDeps(false, core.RunEnvDryRun, &fakeMgr{})
	svc := control.NewRemoteCommandService(deps)
	for i := 0; i < 5; i++ {
		cmd := intentCmd(control.RemoteActionScriptExit, "BTC/USDT", "long", true)
		cmd.Script.CommandID = "script/t/h/" + string(rune('a'+i)) + "/0/BTC/USDT"
		if _, err := svc.Run(cmd); err != nil && strings.Contains(err.Error(), "rate limited") {
			t.Fatalf("intent %d rate limited", i)
		}
	}
}

func TestBindScriptControllerIsPerRuntime(t *testing.T) {
	a, b := biz.NewTradingState(), biz.NewTradingState()
	ctlA := newFakeScriptCtl()
	unbind := control.BindScriptController(a, ctlA)
	defer unbind()
	svcA := control.NewRemoteCommandService(&biz.RuntimeDeps{
		Env:     &rtenv.Env{},
		Trading: a, Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"acc": {}})})
	svcB := control.NewRemoteCommandService(&biz.RuntimeDeps{
		Env:     &rtenv.Env{},
		Trading: b, Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"acc": {}})})
	if svcA.ScriptController() == nil || svcB.ScriptController() != nil {
		t.Fatal("controller must be scoped to its runtime")
	}
	unbind()
	if svcA.ScriptController() != nil {
		t.Fatal("unbind failed")
	}
}
