package live

import (
	"context"
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

func signalSrc(name, pair string) string {
	return "const meta = {name: '" + name + "', slot: 'signal', capabilities: ['trade'], subs: [{pair: '" + pair + "', tf: '1h'}]};\nfunction onBar(ctx) {}"
}

// storeAllowed stores a script and writes the person's permission a trading script needs on the real account
// before it can be activated at all.
func (e *preAuthEnv) storeAllowed(k scriptKey, name, source string) {
	k.t.Helper()
	failed, raw := k.call("put_script", map[string]any{"name": name, "source": source, "idempotency_key": "put-" + name})
	if failed {
		k.t.Fatal(raw)
	}
	hash := regexp.MustCompile(`"hash":"([0-9a-f]+)"`).FindStringSubmatch(raw)[1]
	now := time.Now()
	if _, err := e.guard.Create(control.ScriptPreAuth{Script: name, Hash: hash, Account: "acc", Symbols: []string{"BTC/USDT", "ETH/USDT"},
		MaxCost: 100, DailyMaxNotional: 300, DailyMaxCount: 3, ValidFromMS: now.UnixMilli(), ValidUntilMS: now.Add(time.Hour).UnixMilli()},
		"trading-admin"); err != nil {
		k.t.Fatal(err)
	}
}

func wantRefused(t *testing.T, failed bool, raw, want string) {
	t.Helper()
	if !failed || !strings.Contains(raw, want) || strings.Contains(raw, "sap_") {
		t.Fatalf("want refusal %q, got %s", want, raw)
	}
}

// The symbols of a rule bound a signal script only when the activation lists everything it can name; other
// slots are bound by the rule's strategies.
func TestPairedKeyScriptChangeStaysInTheRule(t *testing.T) {
	e, _ := newScriptKeyEnv(t, scriptKeyRule(config.ActionScriptChange))
	// a signal script is activated through the account's signal runner
	control.BindScriptController(e.h.Deps.Trading, &fakeRunner{})
	k := e.key()
	e.storeAllowed(k, "eth", signalSrc("eth", "ETH/USDT"))
	e.storeAllowed(k, "btc", signalSrc("btc", "BTC/USDT"))
	e.storeAllowed(k, "other", tradeStratSrc("other"))
	activate := func(name, idem string, edit func(map[string]any)) (bool, string) {
		args := map[string]any{"name": name, "version": 1, "idempotency_key": idem}
		if edit != nil {
			edit(args)
		}
		return k.call("activate_script", args)
	}
	btc := func(a map[string]any) { a["symbols"] = []string{"BTC/USDT"} }
	failed, raw := activate("eth", "a", nil)
	wantRefused(t, failed, raw, "name the trigger symbols")
	failed, raw = activate("eth", "b", btc)
	wantRefused(t, failed, raw, "subscribes to ETH/USDT")
	failed, raw = activate("eth", "c", func(a map[string]any) { a["symbols"] = []string{"ETH/USDT"} })
	wantRefused(t, failed, raw, "ETH/USDT is not allowlisted")
	failed, raw = activate("other", "d", btc)
	wantRefused(t, failed, raw, "must list js:other")
	failed, raw = activate("btc", "e", func(a map[string]any) { btc(a); delete(a, "version") })
	wantRefused(t, failed, raw, "exact version")
	for want, edit := range map[string]func(map[string]any){
		"timeframes": func(a map[string]any) { btc(a); a["timeframes"] = []string{"\u202eh1"} },
		"cron":       func(a map[string]any) { btc(a); a["cron"] = "\u202e* * * * *" },
		"symbols":    func(a map[string]any) { a["symbols"] = []string{"BTC/USDT\u202e"} },
	} {
		failed, raw = activate("btc", "bad-"+want, edit)
		if !failed || strings.Contains(raw, "sap_") {
			t.Fatalf("%s accepted: %s", want, raw)
		}
	}
	failed, raw = activate("btc", "f", btc)
	id := scriptApprovalIDRe.FindString(raw)
	if failed || id == "" {
		t.Fatal(raw)
	}
	if list := e.pending(); !strings.Contains(list, `"slot":"signal"`) || !strings.Contains(list, `"symbols":["BTC/USDT"]`) {
		t.Fatal(list)
	}
	if code, body := e.approve(id); code != http.StatusOK {
		t.Fatalf("%d %v", code, body)
	}
}

// A process serving several accounts shares one script registry among them: a key changes nothing that runs.
func TestPairedKeyScriptChangeWithSeveralAccounts(t *testing.T) {
	e, _ := newScriptKeyEnv(t, scriptKeyRule(scriptRequestActions...))
	k := e.key()
	e.storeAllowed(k, "btc", signalSrc("btc", "BTC/USDT"))
	_, raw := k.call("activate_script", map[string]any{"name": "btc", "version": 1, "symbols": []string{"BTC/USDT"}, "idempotency_key": "a"})
	filed := scriptApprovalIDRe.FindString(raw)
	if filed == "" {
		t.Fatal(raw)
	}
	e.h.Deps.Accounts.Map()["second"] = &config.AccountConfig{}
	for tool, args := range map[string]map[string]any{
		"activate_script": {"name": "btc", "version": 1, "symbols": []string{"BTC/USDT"}, "idempotency_key": "b"},
		"rollback_script": {"name": "btc", "to_version": 1, "idempotency_key": "c"},
		"disable_script":  {"name": "btc", "idempotency_key": "d"},
	} {
		failed, raw := k.call(tool, args)
		wantRefused(t, failed, raw, "several accounts")
	}
	if code, body := e.approve(filed); code != http.StatusConflict {
		t.Fatalf("an account attached after the request: %d %v", code, body)
	}
}

// All permissions of an AI client together fit its approval rule, and none outlives it.
func TestPairedKeyPreAuthBudget(t *testing.T) {
	cfg := scriptKeyRule(config.ActionScriptPreAuth)
	rule := &cfg.Approvals.Rules[0]
	rule.DailyMaxNotional, rule.DailyMaxCalls = map[string]float64{"USDT": 500}, 7
	rule.ValidUntil = time.Now().Add(3 * time.Hour).UTC().Format(time.RFC3339)
	e, _ := newScriptKeyEnv(t, cfg)
	k, other := e.key(), e.key()
	hash := k.put("k1")
	propose := func(key scriptKey, idem string, edit func(map[string]any)) (string, string) {
		return key.propose(hash, idem, func(a map[string]any) {
			a["valid_hours"] = 1.0
			if edit != nil {
				edit(a)
			}
		})
	}
	id, raw := propose(k, "long", func(a map[string]any) { a["valid_hours"] = 5.0 })
	if id != "" || !strings.Contains(raw, "outlive the approval rule") {
		t.Fatal(raw)
	}
	first, raw := propose(k, "a", nil) // 300 notional, 3 orders
	if first == "" {
		t.Fatal(raw)
	}
	if again, raw := propose(k, "a", nil); again != first {
		t.Fatalf("a repeat is judged against itself: %s", raw)
	}
	// under agent:* the other key's permissions count, pending or approved
	for range 2 {
		id, raw = propose(other, "b", func(a map[string]any) { a["max_cost"] = 50.0 })
		if id != "" || !strings.Contains(raw, "daily_max_notional of all permissions") {
			t.Fatal(raw)
		}
		if code, body := e.approve(first); code != http.StatusOK && code != http.StatusConflict {
			t.Fatalf("%d %v", code, body)
		}
	}
	id, raw = propose(other, "c", func(a map[string]any) { a["max_cost"], a["daily_max_notional"], a["daily_max_count"] = 10.0, 10.0, 5 })
	if id != "" || !strings.Contains(raw, "daily_max_calls") {
		t.Fatal(raw)
	}
	if id, raw = propose(other, "d", func(a map[string]any) { a["max_cost"], a["daily_max_notional"] = 100.0, 200.0 }); id == "" {
		t.Fatal(raw)
	}
}

func TestPairedKeyRevokesOnlyItsOwnRules(t *testing.T) {
	e, _ := newScriptKeyEnv(t, scriptKeyRule(scriptRequestActions...))
	k, other := e.key(), e.key()
	hash := k.put("k1")
	e.allow(hash) // a person's rule
	id, raw := k.propose(hash, "a", nil)
	if id == "" {
		t.Fatal(raw)
	}
	if code, body := e.approve(id); code != http.StatusOK {
		t.Fatalf("%d %v", code, body)
	}
	rules, err := e.guard.List("acc", "", false)
	if err != nil || len(rules) != 2 {
		t.Fatal(rules, err)
	}
	var own, human control.ScriptPreAuth
	for _, r := range rules {
		if r.ProposedBy == "" {
			human = r
		} else {
			own = r
		}
	}
	for _, c := range []struct {
		key     scriptKey
		rule    string
		allowed bool
	}{{k, human.ID, false}, {other, own.ID, false}, {k, own.ID, true}} {
		failed, raw := c.key.call("revoke_script_preauth", map[string]any{"id": c.rule})
		if failed == c.allowed {
			t.Fatalf("%+v: %s", c, raw)
		}
	}
}

// The dispatcher picks the runtime by X-Account: a key reads only the accounts of its scope.
func TestPairedKeyReadsOnlyItsAccounts(t *testing.T) {
	app, h, _ := realApprovalApp(t, scriptKeyRule("close_order"), realOpts{})
	key := pairKey(t, app, "trade")
	h.Deps.DefaultAccount = "" // the runtime of another account
	for account, want := range map[string]int{"acc": http.StatusOK, "blocked": http.StatusForbidden} {
		status, body := connectCall(t, app, http.MethodPost, mcp.HTTPPath, "", account,
			map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
			map[string]string{"Authorization": "Bearer " + key.token, "Accept": "application/json, text/event-stream"})
		if status != want {
			t.Fatalf("%s: %d %s", account, status, body)
		}
	}
}

// A subject of the fleet gateway is no person either: it proposes a script permission only under a rule naming
// it, like a key.
func TestGatewayScriptProposalNeedsARule(t *testing.T) {
	cfg := scriptKeyRule(config.ActionScriptPreAuth)
	e, _ := newScriptKeyEnv(t, cfg)
	k := e.key()
	hash := k.put("k1")
	registry := e.h.LiveMCPRegistry(nil)
	propose := func() mcp.Result {
		args := proposeArgs("k1", hash)
		raw, _ := json.Marshal(args)
		ctx := context.WithValue(t.Context(), op.PrincipalKey{}, op.Principal{Account: "acc", Actor: "gateway:ops/node", User: "gateway:ops", Level: mcp.Trade})
		return registry.Call(ctx, mcp.Trade, "propose_script_preauth", raw)
	}
	if res := propose(); res.Error == nil || !strings.Contains(res.Error.Reason, "not allowlisted") {
		t.Fatalf("%+v", res.Error)
	}
	for _, u := range e.h.ApiUsers() {
		if u.Username == "approver" {
			// stands in for the configured user a gateway subject is
			*u = config.UserConfig{Username: "gateway:ops", MCPLevel: "trade", AccRoles: map[string]string{"acc": "guest"}}
		}
	}
	e.h.Approvals.Policy.Rules[0].Principal = "gateway:ops"
	if res := propose(); res.Error != nil {
		t.Fatalf("%+v", res.Error)
	}
}
