package live

import (
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/scriptmcp"
)

// fakeRunner records what reaches the live signal runner of the account.
type fakeRunner struct {
	mu        sync.Mutex
	activated []control.RemoteScript
	accounts  []string
	confirmed []bool
	disabled  []string
	running   map[string]control.RemoteScriptInfo
	activate  func(id string) // what the real runner does to the registry
}

func (f *fakeRunner) Info(id string) (control.RemoteScriptInfo, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	it, ok := f.running[id]
	return it, ok
}
func (f *fakeRunner) List() []control.RemoteScriptInfo { return nil }
func (f *fakeRunner) Generation(string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return int64(len(f.activated) + len(f.disabled))
}
func (f *fakeRunner) Activate(req control.RemoteScript, account, _ string, confirmed bool) (control.RemoteScriptInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.activated, f.accounts, f.confirmed = append(f.activated, req), append(f.accounts, account), append(f.confirmed, confirmed)
	info := control.RemoteScriptInfo{ID: req.ID, Hash: req.Hash, Account: account, Pairs: req.Pairs, TimeFrames: req.TimeFrames,
		Cron: req.Cron, Carrier: req.Carrier, MaxCost: req.MaxCost}
	if f.running == nil {
		f.running = map[string]control.RemoteScriptInfo{}
	}
	f.running[req.ID] = info
	if f.activate != nil {
		f.activate(req.ID)
	}
	return info, nil
}
func (f *fakeRunner) Disable(id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.disabled = append(f.disabled, id)
	delete(f.running, id)
	return nil
}
func (f *fakeRunner) Rollback(string) (control.RemoteScriptInfo, error) {
	return control.RemoteScriptInfo{}, errors.New("unused")
}

const liveTradeSignalSrc = `const meta = {name: 'sig', slot: 'signal', capabilities: ['trade']};
function onBar(ctx) {}`

// activate_script and disable_script of a signal script must reach the runner of the caller's account, not only the
// registry: otherwise nothing ever starts.
func TestLiveMCPActivationDrivesSignalRunner(t *testing.T) {
	scripts := installLiveScriptEnv(t)
	app, h := scripts.app(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	backend := scripts.env.Store.(*scriptmcp.Backend)
	runner := &fakeRunner{activate: func(id string) { _, _ = backend.R.Activate(id, 0) }}
	control.BindScriptController(h.Deps.Trading, runner)
	session, ctx := liveMCPSession(t, app, "trader", "acc")
	call := func(tool string, args map[string]any) string {
		t.Helper()
		_, failed, raw := callLiveMCP(t, ctx, session, tool, args)
		if failed {
			t.Fatalf("%s: %s", tool, raw)
		}
		return raw
	}
	call("put_script", map[string]any{"name": "alert", "source": liveAlertSrc, "idempotency_key": "p1"})
	call("activate_script", map[string]any{"name": "alert", "symbols": []string{"BTC/USDT"}, "timeframes": []string{"1h"}, "idempotency_key": "a1"})
	if len(runner.activated) != 1 || runner.accounts[0] != "acc" || !slices.Equal(runner.activated[0].Pairs, []string{"BTC/USDT"}) ||
		!slices.Equal(runner.activated[0].TimeFrames, []string{"1h"}) {
		t.Fatalf("runner did not receive the activation: %+v %v", runner.activated, runner.accounts)
	}

	// a trading script needs the operator, and carries its carrier strategy and cost cap to the runner
	call("put_script", map[string]any{"name": "sig", "source": liveTradeSignalSrc, "idempotency_key": "p2"})
	raw := call("activate_script", map[string]any{"name": "sig", "symbols": []string{"BTC/USDT"}, "timeframes": []string{"1h"},
		"carrier": "demo", "max_cost": 25.0, "idempotency_key": "a2"})
	id := scriptApprovalIDRe.FindString(raw)
	if id == "" || !strings.Contains(raw, "confirmation_required") || len(runner.activated) != 1 {
		t.Fatalf("trade activation must wait for the operator: %s %+v", raw, runner.activated)
	}
	e := &preAuthEnv{t: t, app: app, h: h}
	if code, out := e.rest(http.MethodPost, "/script_approvals/"+id+"/approve", "approver",
		map[string]string{"password": liveApprovalPassword}); code != 200 {
		t.Fatalf("approve: %d %v", code, out)
	}
	if len(runner.activated) != 2 || !runner.confirmed[1] || runner.activated[1].Carrier != "demo" || runner.activated[1].MaxCost != 25 {
		t.Fatalf("approved activation: %+v confirmed=%v", runner.activated, runner.confirmed)
	}

	// a running script reports the scope the runner holds; rollback keeps it, disable stops it
	if act, ok := h.ScriptEnv().Registry.Active("alert"); !ok || !slices.Equal(act.Symbols, []string{"BTC/USDT"}) {
		t.Fatalf("active scope: %+v %v", act, ok)
	}
	call("put_script", map[string]any{"name": "alert", "source": liveAlertSrc + "\n// v2", "idempotency_key": "p3"})
	time.Sleep(2 * control.RemoteScriptControlGap)
	call("activate_script", map[string]any{"name": "alert", "symbols": []string{"BTC/USDT"}, "timeframes": []string{"1h"}, "idempotency_key": "a3"})
	// the fake does not move the registry; the real runner does
	if _, err := h.ScriptEnv().Store.Get(ctx, "alert", 1); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * control.RemoteScriptControlGap) // per script control gap
	if err := h.ScriptEnv().Registry.Rollback(ctx, scriptmcp.Version{Name: "alert", Version: 1, Hash: "h1", Slot: script.SlotSignal}); err != nil {
		t.Fatal(err)
	}
	if last := runner.activated[len(runner.activated)-1]; last.Hash != "h1" || !slices.Equal(last.Pairs, []string{"BTC/USDT"}) {
		t.Fatalf("rollback: %+v", last)
	}
	if err := h.ScriptEnv().Registry.Disable(ctx, "alert"); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(runner.disabled, []string{"alert"}) {
		t.Fatalf("disable did not reach the runner: %v", runner.disabled)
	}
}
