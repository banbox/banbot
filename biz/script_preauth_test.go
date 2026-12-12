package biz

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/script"
)

type preauthEnv struct {
	g     *ScriptPreAuthGuard
	dir   string
	allow *atomic.Bool
	now   *atomic.Int64
	mu    sync.Mutex
	msgs  []map[string]interface{}
}

func newPreauthEnv(t *testing.T) *preauthEnv {
	t.Helper()
	dir := t.TempDir()
	e := &preauthEnv{dir: dir, allow: &atomic.Bool{}, now: &atomic.Int64{}}
	e.allow.Store(true)
	e.now.Store(time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC).UnixMilli())
	e.open(t)
	t.Cleanup(func() {
		core.ResetKillSwitch("test")
		e.g.Close()
	})
	return e
}

func (e *preauthEnv) open(t *testing.T) {
	t.Helper()
	core.ResetKillSwitch("test") // before opening: the guard reports kill switch changes
	g, err := OpenScriptPreAuthGuard(e.dir)
	if err != nil {
		t.Fatal(err)
	}
	g.AllowRealAccount = e.allow.Load
	g.Now = func() time.Time { return time.UnixMilli(e.now.Load()) }
	g.SetNotifier(notify.Func(func(_ context.Context, m notify.Message) error {
		e.mu.Lock()
		e.msgs = append(e.msgs, m.Values())
		e.mu.Unlock()
		return nil
	}))
	e.g = g
}

func (e *preauthEnv) rule(t *testing.T, mod func(*ScriptPreAuth)) ScriptPreAuth {
	t.Helper()
	r := ScriptPreAuth{Script: "s1", Hash: "hash1", Account: "acc", Symbols: []string{"BTC/USDT"}, MaxCost: 100,
		DailyMaxNotional: 250, DailyMaxCount: 3, ValidUntilMS: e.now.Load() + int64(time.Hour/time.Millisecond)}
	if mod != nil {
		mod(&r)
	}
	out, err := e.g.Create(r, "admin")
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func enter(sym string) script.Intent {
	return script.Intent{Action: "enter", Symbol: sym, Side: "long"}
}

func (e *preauthEnv) check(in script.Intent, hash string, notional float64) (*ScriptReservation, error) {
	return e.g.CheckIntent(in, "acc", "s1", hash, notional, "js:s1")
}

func wantCode(t *testing.T, err error, code string) {
	t.Helper()
	d, ok := IsScriptIntentDenied(err)
	if !ok || d.Code != code {
		t.Fatalf("want denial %s, got %v", code, err)
	}
}

func TestPreAuthDeniesWithoutRule(t *testing.T) {
	e := newPreauthEnv(t)
	_, err := e.check(enter("BTC/USDT"), "hash1", 10)
	wantCode(t, err, DenyNoRule)
	if len(e.msgs) != 1 || e.msgs[0]["type"] != "script_notify" {
		t.Fatalf("denial must notify: %v", e.msgs)
	}
	// second identical denial inside a minute is throttled
	e.check(enter("BTC/USDT"), "hash1", 10)
	if len(e.msgs) != 1 {
		t.Fatalf("throttle: %d", len(e.msgs))
	}
}

func TestPreAuthNoGuardInstalled(t *testing.T) {
	var g *ScriptPreAuthGuard
	_, err := g.CheckIntent(enter("BTC/USDT"), "acc", "s1", "h", 1, "")
	wantCode(t, err, DenyNoGuard)
}

func TestPreAuthAllowAndLimits(t *testing.T) {
	e := newPreauthEnv(t)
	e.rule(t, nil)
	r1, err := e.check(enter("BTC/USDT"), "hash1", 100)
	if err != nil || r1 == nil {
		t.Fatal(err)
	}
	_, err = e.check(enter("BTC/USDT"), "hash1", 100.5)
	wantCode(t, err, DenyMaxCost)
	_, err = e.check(enter("BTC/USDT"), "hash1", 0)
	wantCode(t, err, DenyNotionalUnk)
	if _, err = e.check(enter("BTC/USDT"), "hash1", 100); err != nil {
		t.Fatal(err)
	}
	_, err = e.check(enter("BTC/USDT"), "hash1", 100) // 300 > 250
	wantCode(t, err, DenyDailyNotional)
	// release gives the quota back
	r1.Release()
	r1.Release() // idempotent
	if _, err = e.check(enter("BTC/USDT"), "hash1", 50); err != nil {
		t.Fatalf("after release: %v", err)
	}
	if _, err = e.check(enter("BTC/USDT"), "hash1", 1); err != nil {
		t.Fatalf("third entry of the day: %v", err)
	}
	_, err = e.check(enter("BTC/USDT"), "hash1", 1)
	wantCode(t, err, DenyDailyCount)
	// next UTC day resets
	e.now.Add(int64(24 * time.Hour / time.Millisecond))
	e.rule(t, func(r *ScriptPreAuth) { r.ValidUntilMS = e.now.Load() + 3600_000 })
	if _, err = e.check(enter("BTC/USDT"), "hash1", 10); err != nil {
		t.Fatalf("new day: %v", err)
	}
}

func TestPreAuthHashSymbolCarrierExpiryReduceOnly(t *testing.T) {
	e := newPreauthEnv(t)
	r := e.rule(t, func(r *ScriptPreAuth) { r.Carrier = "js:s1" })
	_, err := e.check(enter("BTC/USDT"), "other-hash", 10)
	wantCode(t, err, DenyHashMismatch)
	_, err = e.check(enter("ETH/USDT"), "hash1", 10)
	wantCode(t, err, DenySymbol)
	_, err = e.g.CheckIntent(enter("BTC/USDT"), "acc", "s1", "hash1", 10, "js:other")
	wantCode(t, err, DenyCarrier)
	_, err = e.g.CheckIntent(enter("BTC/USDT"), "other-acc", "s1", "hash1", 10, "js:s1")
	wantCode(t, err, DenyNoRule)
	_, err = e.check(script.Intent{Action: "close"}, "hash1", 10)
	wantCode(t, err, DenyAction)
	// exits consume no quota
	for i := 0; i < 10; i++ {
		if _, err = e.check(script.Intent{Action: "exit", Symbol: "BTC/USDT"}, "hash1", 0); err != nil {
			t.Fatal(err)
		}
	}
	e.now.Add(int64(2 * time.Hour / time.Millisecond))
	_, err = e.check(enter("BTC/USDT"), "hash1", 10)
	wantCode(t, err, DenyRuleExpired)
	if got, _ := e.g.Get(r.ID); got.Status != ScriptPreAuthExpired {
		t.Fatalf("status %s", got.Status)
	}

	// reduce_only: exits pass, entries do not
	e.now.Add(-int64(2 * time.Hour / time.Millisecond))
	e.g.Revoke(r.ID, "admin")
	e.rule(t, func(r *ScriptPreAuth) { r.ReduceOnly = true })
	_, err = e.check(enter("BTC/USDT"), "hash1", 10)
	wantCode(t, err, DenyReduceOnly)
	if _, err = e.check(script.Intent{Action: "exit", Symbol: "BTC/USDT"}, "hash1", 0); err != nil {
		t.Fatal(err)
	}
}

func TestPreAuthRevokedRuleDenies(t *testing.T) {
	e := newPreauthEnv(t)
	r := e.rule(t, nil)
	if _, err := e.g.Revoke(r.ID, "agent"); err != nil {
		t.Fatal(err)
	}
	_, err := e.check(enter("BTC/USDT"), "hash1", 10)
	wantCode(t, err, DenyNoRule)
	rules, _ := e.g.List("acc", "", false)
	if len(rules) != 0 {
		t.Fatal("revoked rule must be hidden from the active list")
	}
	all, _ := e.g.List("acc", "", true)
	if len(all) != 1 || all[0].Status != ScriptPreAuthRevoked || all[0].RevokedBy != "agent" {
		t.Fatalf("%+v", all)
	}
}

func TestPreAuthValidation(t *testing.T) {
	e := newPreauthEnv(t)
	until := e.now.Load() + int64(time.Hour/time.Millisecond)
	base := ScriptPreAuth{Script: "s1", Hash: "h", Account: "acc", Symbols: []string{"BTC/USDT"}, MaxCost: 10, DailyMaxNotional: 20, DailyMaxCount: 2, ValidUntilMS: until}
	bad := map[string]func(*ScriptPreAuth){
		"no symbols": func(r *ScriptPreAuth) { r.Symbols = nil },
		"no hash":    func(r *ScriptPreAuth) { r.Hash = "" },
		"no max":     func(r *ScriptPreAuth) { r.MaxCost = 0 },
		"no daily":   func(r *ScriptPreAuth) { r.DailyMaxNotional = 0 },
		"no count":   func(r *ScriptPreAuth) { r.DailyMaxCount = 0 },
		"daily<max":  func(r *ScriptPreAuth) { r.DailyMaxNotional = 5 },
		"8 days":     func(r *ScriptPreAuth) { r.ValidUntilMS = e.now.Load() + int64(8*24*time.Hour/time.Millisecond) },
		"past":       func(r *ScriptPreAuth) { r.ValidFromMS = e.now.Load() - 2000; r.ValidUntilMS = e.now.Load() - 1000 },
	}
	for name, mod := range bad {
		r := base
		mod(&r)
		if _, err := e.g.Create(r, "admin"); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if _, err := e.g.Create(base, ""); err == nil {
		t.Error("creator required")
	}
	r := base
	r.ValidUntilMS = e.now.Load() + int64(7*24*time.Hour/time.Millisecond)
	if _, err := e.g.Create(r, "admin"); err != nil {
		t.Fatalf("exactly 7 days: %v", err)
	}
}

func TestPreAuthGates(t *testing.T) {
	e := newPreauthEnv(t)
	e.rule(t, nil)
	e.allow.Store(false)
	_, err := e.check(enter("BTC/USDT"), "hash1", 10)
	wantCode(t, err, DenyRealAccountOff)
	if e.g.RealTradeBlock("acc", "s1", "hash1") == "" {
		t.Fatal("allow_real_account=false must block activation")
	}
	e.allow.Store(true)
	if e.g.RealTradeBlock("acc", "s1", "hash1") != "" {
		t.Fatal("valid rule must unblock")
	}
	if e.g.RealTradeBlock("acc", "s1", "zzz") == "" {
		t.Fatal("other hash blocked")
	}

	core.TripKillSwitch("test", "admin")
	_, err = e.check(enter("BTC/USDT"), "hash1", 10)
	wantCode(t, err, DenyKillSwitch)
	_, err = e.check(script.Intent{Action: "exit", Symbol: "BTC/USDT"}, "hash1", 0)
	wantCode(t, err, DenyKillSwitch)
	// reset does not resume script trading
	core.ResetKillSwitch("admin")
	_, err = e.check(enter("BTC/USDT"), "hash1", 10)
	wantCode(t, err, DenyKillSwitch)
	if !e.g.Latched() {
		t.Fatal("must stay latched")
	}
	core.TripKillSwitch("again", "admin")
	if e.g.Resume("admin") == nil {
		t.Fatal("cannot resume while tripped")
	}
	core.ResetKillSwitch("admin")
	if err = e.g.Resume("admin"); err != nil {
		t.Fatal(err)
	}
	if _, err = e.check(enter("BTC/USDT"), "hash1", 10); err != nil {
		t.Fatalf("after resume: %v", err)
	}
	if len(e.msgs) == 0 {
		t.Fatal("kill switch must notify")
	}
}

func TestPreAuthConcurrentQuotaNeverExceeded(t *testing.T) {
	e := newPreauthEnv(t)
	e.rule(t, func(r *ScriptPreAuth) { r.MaxCost, r.DailyMaxNotional, r.DailyMaxCount = 10, 100, 1000 })
	var ok atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := e.check(enter("BTC/USDT"), "hash1", 10); err == nil {
				ok.Add(1)
			}
		}()
	}
	wg.Wait()
	if ok.Load() != 10 {
		t.Fatalf("granted %d, want exactly 10 (100/10)", ok.Load())
	}
	rules, _ := e.g.List("acc", "", false)
	if rules[0].UsedNotionalToday != 100 || rules[0].UsedCountToday != 10 {
		t.Fatalf("usage %+v", rules[0])
	}
}

func TestPreAuthRestartKeepsRulesAndUsage(t *testing.T) {
	e := newPreauthEnv(t)
	r := e.rule(t, nil)
	if _, err := e.check(enter("BTC/USDT"), "hash1", 100); err != nil {
		t.Fatal(err)
	}
	e.g.Close()
	e.open(t)
	got, err := e.g.Get(r.ID)
	if err != nil || got.UsedNotionalToday != 100 || got.UsedCountToday != 1 || got.Status != ScriptPreAuthActive {
		t.Fatalf("%+v %v", got, err)
	}
	if _, err = e.check(enter("BTC/USDT"), "hash1", 100); err != nil {
		t.Fatal(err)
	}
	_, err = e.check(enter("BTC/USDT"), "hash1", 100)
	wantCode(t, err, DenyDailyNotional)
}

func TestForgedRemoteScriptCommandsAreDenied(t *testing.T) {
	e := newPreauthEnv(t)
	mgr := &fakeMgr{}
	deps := scriptDeps(true, core.RunEnvProd, mgr)
	deps.Trading.SetScriptPreAuth(e.g)
	svc := NewRemoteCommandServiceWithRuntimeDeps(deps)
	ctl := newFakeScriptCtl()
	svc.SetScriptController(ctl)

	// no rule: activate and intents are refused, nothing reaches the controller/manager
	if _, err := svc.Run(tradeActivate("s", 10, true)); err == nil || !strings.Contains(err.Error(), "pre-authorization") {
		t.Fatalf("activate: %v", err)
	}
	if len(ctl.activates) != 0 {
		t.Fatal("controller reached")
	}
	cmd := intentCmd(RemoteActionScriptEnter, "BTC/USDT", "long", true)
	if _, err := svc.Run(cmd); err == nil || !strings.Contains(err.Error(), "pre-authorization") {
		t.Fatalf("intent without rule: %v", err)
	}

	// rule for script t / hash h
	e.rule(t, func(r *ScriptPreAuth) { r.Script, r.Hash, r.MaxCost, r.DailyMaxNotional = "t", "h", 10, 20 })
	// allow_real_account=false still blocks
	e.allow.Store(false)
	cmd.Script.CommandID = "script/t/h/9/0/BTC/USDT"
	if _, err := svc.Run(cmd); err == nil || !strings.Contains(err.Error(), "allow_real_account") {
		t.Fatalf("allow_real_account=false: %v", err)
	}
	e.allow.Store(true)
	// symbol outside the rule is denied by the intent check
	cmd = intentCmd(RemoteActionScriptEnter, "ETH/USDT", "long", true)
	if _, err := svc.Run(cmd); err == nil || !strings.Contains(err.Error(), string(DenySymbol)) {
		t.Fatalf("symbol: %v", err)
	}
	// a valid forged intent passes the guard, then fails on the missing carrier job; quota is released
	cmd = intentCmd(RemoteActionScriptEnter, "BTC/USDT", "long", true)
	cmd.Script.CommandID = "script/t/h/10/0/BTC/USDT"
	if _, err := svc.Run(cmd); err == nil || !strings.Contains(err.Error(), "strategy task") {
		t.Fatalf("expected carrier failure after the guard: %v", err)
	}
	rules, _ := e.g.List("acc", "t", false)
	if len(rules) != 1 || rules[0].UsedCountToday != 0 || rules[0].UsedNotionalToday != 0 {
		t.Fatalf("quota must be released after a failed order: %+v", rules)
	}
	// non-runner sources can never submit intents
	cmd.Source = RemoteSourceWeb
	if _, err := svc.Run(cmd); err == nil {
		t.Fatal("web source must not submit intents")
	}
	// kill switch denies even valid rules
	core.TripKillSwitch("test", "admin")
	cmd = intentCmd(RemoteActionScriptEnter, "BTC/USDT", "long", true)
	cmd.Script.CommandID = "script/t/h/11/0/BTC/USDT"
	if _, err := svc.Run(cmd); err == nil || !strings.Contains(err.Error(), "kill switch") {
		t.Fatalf("kill switch: %v", err)
	}
}

func TestPreAuthDenialIsNotAScriptFailureType(t *testing.T) {
	var err error = &ScriptIntentDenied{Code: DenyNoRule, Reason: "x"}
	if d, ok := IsScriptIntentDenied(errors.Join(errors.New("wrap"), err)); !ok || d.Code != DenyNoRule {
		t.Fatal("must unwrap")
	}
}
