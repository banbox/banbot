package live

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/gofiber/fiber/v2"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

var scriptApprovalIDRe = regexp.MustCompile(`sap_[0-9a-f]{16}`)

type preAuthEnv struct {
	t     *testing.T
	app   *fiber.App
	h     *apiHandlers
	guard *control.ScriptPreAuthGuard
}

// newPreAuthEnv builds a REAL-account live node with a script engine and the
// pre-authorization store. No exchange or order manager is involved.
func newPreAuthEnv(t *testing.T, allowReal bool) *preAuthEnv {
	t.Helper()
	app, h := installLiveScriptEnv(t).app(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	h.Deps.Core.SetMode(core.ModeLive)
	h.Deps.Core.SetEnv(core.EnvProd)
	g, err := control.OpenScriptPreAuthGuard(h.Deps.Kill, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	g.AllowRealAccount = func() bool { return allowReal }
	control.BindScriptPreAuth(h.Deps.Trading, g)
	t.Cleanup(func() { g.Close() })
	return &preAuthEnv{t: t, app: app, h: h, guard: g}
}

func (e *preAuthEnv) rest(method, path, user string, body any) (int, map[string]any) {
	e.t.Helper()
	var rd io.Reader
	// the id of the old /x/:id/verb routes travels in the body now
	if m := regexp.MustCompile(`^/(script_approvals|script_preauth)/([^/]+)/(approve|reject|revoke)$`).FindStringSubmatch(path); m != nil && m[2] != "resume" {
		fields := map[string]any{"id": m[2]}
		if raw, err := json.Marshal(body); err == nil && body != nil {
			_ = json.Unmarshal(raw, &fields)
			fields["id"] = m[2]
		}
		path, body = "/"+m[1]+"/"+m[3], fields
	}
	if body != nil {
		raw, _ := json.Marshal(body)
		rd = strings.NewReader(string(raw))
	}
	req := httptest.NewRequest(method, "/api/bot"+path, rd)
	req.Header.Set("X-Authorization", "Bearer "+liveMCPToken(e.t, user))
	req.Header.Set("X-Account", "acc")
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.app.Test(req, 120000)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out map[string]any
	if json.Unmarshal(raw, &out) != nil {
		out = map[string]any{"raw": string(raw)}
	}
	return resp.StatusCode, out
}

func tradeStratSrc(name string) string {
	return `const meta = {name: '` + name + `', slot: 'strategy', capabilities: ['trade'], timeframes: ['1h']};
function onBar(ctx) {}`
}

func proposeArgs(script, hash string) map[string]any {
	return map[string]any{"script": script, "hash": hash, "symbols": []string{"BTC/USDT"}, "carrier": "js:" + script,
		"max_cost": 100.0, "daily_max_notional": 300.0, "daily_max_count": 3, "valid_hours": 24.0, "idempotency_key": "p-" + script}
}

func TestScriptPreAuthProposeApproveFlow(t *testing.T) {
	e := newPreAuthEnv(t, true)
	session, ctx := liveMCPSession(t, e.app, "trader", "acc")
	_, failed, raw := callLiveMCP(t, ctx, session, "put_script", map[string]any{"name": "s1", "source": tradeStratSrc("s1"), "idempotency_key": "put1"})
	if failed {
		t.Fatal(raw)
	}
	var put struct {
		Data struct{ Hash string }
	}
	_ = json.Unmarshal([]byte(raw), &put)
	hash := regexp.MustCompile(`"hash":"([0-9a-f]+)"`).FindStringSubmatch(raw)[1]

	// no rule yet: activation of a trade script on a real account is blocked outright
	_, failed, raw = callLiveMCP(t, ctx, session, "activate_script", map[string]any{"name": "s1", "idempotency_key": "a1"})
	if !failed || !strings.Contains(raw, "blocked") || strings.Contains(raw, `"status":"activated"`) {
		t.Fatalf("must be blocked without a rule: %s", raw)
	}

	// the Agent can only propose; nothing is created
	_, failed, raw = callLiveMCP(t, ctx, session, "propose_script_preauth", proposeArgs("s1", hash))
	if failed || !strings.Contains(raw, "pending_human_approval") {
		t.Fatalf("propose: %s", raw)
	}
	id := scriptApprovalIDRe.FindString(raw)
	if id == "" {
		t.Fatal(raw)
	}
	if rules, _ := e.guard.List("acc", "", true); len(rules) != 0 {
		t.Fatal("a proposal must not create a rule")
	}
	// idempotent re-propose returns the same proposal
	_, failed, raw2 := callLiveMCP(t, ctx, session, "propose_script_preauth", proposeArgs("s1", hash))
	if scriptApprovalIDRe.FindString(raw2) != id {
		t.Fatalf("same key must return the same proposal: %s", raw2)
	}
	// the same key with other limits must not answer with the old proposal under the new limits
	changed := proposeArgs("s1", hash)
	changed["max_cost"] = 7
	_, failed, raw2 = callLiveMCP(t, ctx, session, "propose_script_preauth", changed)
	if !failed || !strings.Contains(raw2, "different parameters") {
		t.Fatalf("same key with other parameters must conflict: %s", raw2)
	}

	// Agent identities (and non-admin roles) cannot decide or create
	for _, user := range []string{"trader", "reader", "operator"} {
		if code, _ := e.rest(http.MethodPost, "/script_approvals/"+id+"/approve", user, map[string]string{"password": "x"}); code != 403 {
			t.Fatalf("%s approve: %d", user, code)
		}
	}
	body := map[string]any{"script": "s1", "hash": hash, "symbols": []string{"BTC/USDT"}, "max_cost": 100, "daily_max_notional": 300,
		"daily_max_count": 3, "valid_hours": 24, "password": "requester-password"}
	if code, _ := e.rest(http.MethodPost, "/script_preauth", "trader", body); code != 403 {
		t.Fatalf("non-admin create: %d", code)
	}
	// admin: password required and verified
	noPw := map[string]any{"script": "s1", "hash": hash, "symbols": []string{"BTC/USDT"}, "max_cost": 100, "daily_max_notional": 300, "daily_max_count": 3, "valid_hours": 24}
	if code, _ := e.rest(http.MethodPost, "/script_preauth", "approver", noPw); code != 400 {
		t.Fatalf("missing password: %d", code)
	}
	if code, _ := e.rest(http.MethodPost, "/script_approvals/"+id+"/approve", "approver", map[string]string{"password": "wrong"}); code != 401 {
		t.Fatalf("wrong password: %d", code)
	}
	if rules, _ := e.guard.List("acc", "", true); len(rules) != 0 {
		t.Fatal("rule created without authentication")
	}

	// the human approves
	code, out := e.rest(http.MethodPost, "/script_approvals/"+id+"/approve", "approver", map[string]string{"password": liveApprovalPassword})
	if code != 200 || out["status"] != "approved" {
		t.Fatalf("approve: %d %v", code, out)
	}
	rules, _ := e.guard.List("acc", "s1", false)
	if len(rules) != 1 || rules[0].CreatedBy != "approver" || !strings.HasSuffix(rules[0].ProposedBy, "trader/test-client") && !strings.HasPrefix(rules[0].ProposedBy, "trader") || rules[0].Hash != hash {
		t.Fatalf("rules: %+v", rules)
	}
	// second approve conflicts
	if code, _ := e.rest(http.MethodPost, "/script_approvals/"+id+"/approve", "approver", map[string]string{"password": liveApprovalPassword}); code != 409 {
		t.Fatalf("double approve: %d", code)
	}

	// with a rule the activation becomes an approval request, not an activation
	_, failed, raw = callLiveMCP(t, ctx, session, "activate_script", map[string]any{"name": "s1", "idempotency_key": "a2"})
	if failed || !strings.Contains(raw, "confirmation_required") || !strings.Contains(raw, rules[0].ID) {
		t.Fatalf("with rule: %s", raw)
	}
	actID := scriptApprovalIDRe.FindString(raw)
	if _, ok := e.h.ScriptEnv().Registry.Active("s1"); ok {
		t.Fatal("must not be active before the human approves")
	}
	code, out = e.rest(http.MethodPost, "/script_approvals/"+actID+"/approve", "approver", map[string]string{"password": liveApprovalPassword})
	if code != 200 || out["status"] != "approved" {
		t.Fatalf("approve activation: %d %v", code, out)
	}
	if act, ok := e.h.ScriptEnv().Registry.Active("s1"); !ok || act.Hash != hash {
		t.Fatalf("not active after approval: %+v", act)
	}

	// listing and revoking through the tools
	_, _, raw = callLiveMCP(t, ctx, session, "list_script_preauth", map[string]any{})
	if !strings.Contains(raw, rules[0].ID) {
		t.Fatalf("list: %s", raw)
	}
	_, failed, raw = callLiveMCP(t, ctx, session, "revoke_script_preauth", map[string]any{"id": rules[0].ID})
	if failed || !strings.Contains(raw, "revoked") {
		t.Fatalf("revoke: %s", raw)
	}
	if got, _ := e.guard.List("acc", "s1", false); len(got) != 0 {
		t.Fatal("revoked rule still active")
	}
}

func TestScriptPreAuthApprovalGoesStaleWhenRuleRevoked(t *testing.T) {
	e := newPreAuthEnv(t, true)
	session, ctx := liveMCPSession(t, e.app, "trader", "acc")
	_, _, raw := callLiveMCP(t, ctx, session, "put_script", map[string]any{"name": "s2", "source": tradeStratSrc("s2"), "idempotency_key": "put2"})
	hash := regexp.MustCompile(`"hash":"([0-9a-f]+)"`).FindStringSubmatch(raw)[1]
	rule, err := e.guard.Create(control.ScriptPreAuth{Script: "s2", Hash: hash, Account: "acc", Symbols: []string{"BTC/USDT"}, MaxCost: 10,
		DailyMaxNotional: 20, DailyMaxCount: 2, ValidUntilMS: time.Now().UnixMilli() + 3600_000}, "approver")
	if err != nil {
		t.Fatal(err)
	}
	_, _, raw = callLiveMCP(t, ctx, session, "activate_script", map[string]any{"name": "s2", "idempotency_key": "a"})
	id := scriptApprovalIDRe.FindString(raw)
	if id == "" {
		t.Fatal(raw)
	}
	e.guard.Revoke(rule.ID, "someone")
	code, _ := e.rest(http.MethodPost, "/script_approvals/"+id+"/approve", "approver", map[string]string{"password": liveApprovalPassword})
	if code != 409 {
		t.Fatalf("stale approval must conflict, got %d", code)
	}
	if _, ok := e.h.ScriptEnv().Registry.Active("s2"); ok {
		t.Fatal("stale approval activated the script")
	}
}

func TestScriptPreAuthChangedHashNeedsNewRule(t *testing.T) {
	e := newPreAuthEnv(t, true)
	session, ctx := liveMCPSession(t, e.app, "trader", "acc")
	_, _, raw := callLiveMCP(t, ctx, session, "put_script", map[string]any{"name": "s3", "source": tradeStratSrc("s3"), "idempotency_key": "p"})
	h1 := regexp.MustCompile(`"hash":"([0-9a-f]+)"`).FindStringSubmatch(raw)[1]
	if _, err := e.guard.Create(control.ScriptPreAuth{Script: "s3", Hash: h1, Account: "acc", Symbols: []string{"BTC/USDT"}, MaxCost: 10,
		DailyMaxNotional: 20, DailyMaxCount: 2, ValidUntilMS: time.Now().UnixMilli() + 3600_000}, "approver"); err != nil {
		t.Fatal(err)
	}
	// a new version has another hash: blocked again
	_, _, raw = callLiveMCP(t, ctx, session, "put_script", map[string]any{"name": "s3", "source": tradeStratSrc("s3") + "\n// v2", "idempotency_key": "p2"})
	if !strings.Contains(raw, `"version":2`) {
		t.Fatal(raw)
	}
	_, failed, raw := callLiveMCP(t, ctx, session, "activate_script", map[string]any{"name": "s3", "version": 2, "idempotency_key": "a"})
	if !failed || !strings.Contains(raw, "blocked") {
		t.Fatalf("a changed hash must not be covered: %s", raw)
	}
}

func TestScriptPreAuthRealAccountSwitchAndKillSwitch(t *testing.T) {
	e := newPreAuthEnv(t, false)
	session, ctx := liveMCPSession(t, e.app, "trader", "acc")
	_, _, raw := callLiveMCP(t, ctx, session, "put_script", map[string]any{"name": "s4", "source": tradeStratSrc("s4"), "idempotency_key": "p"})
	hash := regexp.MustCompile(`"hash":"([0-9a-f]+)"`).FindStringSubmatch(raw)[1]
	// allow_real_account=false: a rule exists but activation stays blocked
	if _, err := e.guard.Create(control.ScriptPreAuth{Script: "s4", Hash: hash, Account: "acc", Symbols: []string{"BTC/USDT"}, MaxCost: 10,
		DailyMaxNotional: 20, DailyMaxCount: 2, ValidUntilMS: time.Now().UnixMilli() + 3600_000}, "approver"); err != nil {
		t.Fatal(err)
	}
	_, failed, raw := callLiveMCP(t, ctx, session, "activate_script", map[string]any{"name": "s4", "idempotency_key": "a"})
	if !failed || !strings.Contains(raw, "blocked") {
		t.Fatalf("allow_real_account=false must block: %s", raw)
	}
	e.guard.AllowRealAccount = func() bool { return true }
	e.h.Deps.Kill.Trip("test", "approver")
	_, failed, raw = callLiveMCP(t, ctx, session, "propose_script_preauth", proposeArgs("s4", hash))
	if !failed || !strings.Contains(raw, "kill switch") {
		t.Fatalf("propose under kill switch: %s", raw)
	}
	e.h.Deps.Kill.Reset("approver")
	if !e.guard.Latched() {
		t.Fatal("script trading must stay paused after a reset")
	}
	if code, _ := e.rest(http.MethodPost, "/script_preauth/resume", "trader", map[string]string{"password": "requester-password"}); code != 403 {
		t.Fatalf("agent resume: %d", code)
	}
	if code, _ := e.rest(http.MethodPost, "/script_preauth/resume", "approver", map[string]string{"password": liveApprovalPassword}); code != 200 {
		t.Fatalf("human resume: %d", code)
	}
	if e.guard.Latched() {
		t.Fatal("still latched")
	}
}

func TestScriptPreAuthPaperAccountNeedsNoRule(t *testing.T) {
	e := newPreAuthEnv(t, true)
	e.h.Deps.Core.SetEnv(core.EnvDryRun)
	session, ctx := liveMCPSession(t, e.app, "trader", "acc")
	_, failed, raw := callLiveMCP(t, ctx, session, "propose_script_preauth", proposeArgs("x", "h"))
	if !failed || !strings.Contains(raw, "dry_run") {
		t.Fatalf("%s", raw)
	}
	body := map[string]any{"script": "x", "hash": "h", "symbols": []string{"BTC/USDT"}, "max_cost": 1, "daily_max_notional": 2, "daily_max_count": 1, "valid_hours": 1, "password": liveApprovalPassword}
	if code, _ := e.rest(http.MethodPost, "/script_preauth", "approver", body); code != 409 {
		t.Fatalf("paper create: %d", code)
	}
}

func TestScriptPreAuthCreateByAdminWithPassword(t *testing.T) {
	e := newPreAuthEnv(t, true)
	session, ctx := liveMCPSession(t, e.app, "trader", "acc")
	_, _, raw := callLiveMCP(t, ctx, session, "put_script", map[string]any{"name": "s5", "source": tradeStratSrc("s5"), "idempotency_key": "p"})
	hash := regexp.MustCompile(`"hash":"([0-9a-f]+)"`).FindStringSubmatch(raw)[1]
	body := map[string]any{"script": "s5", "hash": hash, "symbols": []string{"BTC/USDT"}, "max_cost": 100, "daily_max_notional": 300,
		"daily_max_count": 3, "valid_hours": 24, "password": liveApprovalPassword}
	if code, _ := e.rest(http.MethodPost, "/script_preauth", "approver", map[string]any{"script": "s5", "hash": "nope", "symbols": []string{"BTC/USDT"},
		"max_cost": 1, "daily_max_notional": 2, "daily_max_count": 1, "valid_hours": 1, "password": liveApprovalPassword}); code != 400 {
		t.Fatalf("unknown hash: %d", code)
	}
	body["valid_hours"] = 200
	if code, _ := e.rest(http.MethodPost, "/script_preauth", "approver", body); code != 400 {
		t.Fatalf("over 7 days: %d", code)
	}
	body["valid_hours"] = 24
	code, out := e.rest(http.MethodPost, "/script_preauth", "approver", body)
	if code != 200 || out["status"] != "active" || out["created_by"] != "approver" {
		t.Fatalf("create: %d %v", code, out)
	}
	code, out = e.rest(http.MethodGet, "/script_preauth", "reader", nil)
	items, _ := out["items"].([]any)
	if code != 200 || len(items) != 1 || out["can_create"] != false {
		t.Fatalf("list: %d %v", code, out)
	}
	if code, _ = e.rest(http.MethodPost, "/script_preauth/"+out["items"].([]any)[0].(map[string]any)["id"].(string)+"/revoke", "reader", nil); code != 403 {
		t.Fatalf("reader revoke: %d", code)
	}
}

// A proposal filed with a paired key is the key's: its creator may approve it with a password, and not once the key
// is revoked.
// scriptKeyRule allows every paired key to file script requests for BTC/USDT under carrier js:k1 and js:k2.
func scriptKeyRule(actions ...string) config.LiveMCPConfig {
	cfg := realApprovalConfig()
	rule := &cfg.Approvals.Rules[0]
	rule.Principal, rule.Actions = config.PairedKeysPrincipal, actions
	rule.Pairs, rule.Strategies = []string{"BTC/USDT"}, []string{"js:k1", "js:k2"}
	return cfg
}

var scriptRequestActions = []string{config.ActionScriptPreAuth, config.ActionScriptChange}

// newScriptKeyEnv is newPreAuthEnv with approvals configured on the real account.
func newScriptKeyEnv(t *testing.T, cfg config.LiveMCPConfig) (*preAuthEnv, *approvalNoteLog) {
	t.Helper()
	scripts := installLiveScriptEnv(t)
	app, h, notes := realApprovalApp(t, cfg, realOpts{bind: func(deps *biz.RuntimeDeps) { scriptmcp.BindLiveEnv(deps.Trading, scripts.env) }})
	g, err := control.OpenScriptPreAuthGuard(h.Deps.Kill, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	g.AllowRealAccount = func() bool { return true }
	control.BindScriptPreAuth(h.Deps.Trading, g)
	t.Cleanup(func() { g.Close() })
	return &preAuthEnv{t: t, app: app, h: h, guard: g}, notes
}

type scriptKey struct {
	pairedKey
	t       *testing.T
	session *protocol.ClientSession
	ctx     context.Context
}

func (e *preAuthEnv) key() scriptKey {
	e.t.Helper()
	k := pairKey(e.t, e.app, "trade")
	session, ctx := keySession(e.t, e.app, k)
	return scriptKey{pairedKey: k, t: e.t, session: session, ctx: ctx}
}

func (k scriptKey) call(tool string, args map[string]any) (bool, string) {
	k.t.Helper()
	_, failed, raw := callLiveMCP(k.t, k.ctx, k.session, tool, args)
	return failed, raw
}

func (k scriptKey) put(name string) string {
	k.t.Helper()
	failed, raw := k.call("put_script", map[string]any{"name": name, "source": tradeStratSrc(name), "idempotency_key": "put-" + name})
	if failed {
		k.t.Fatal(raw)
	}
	return regexp.MustCompile(`"hash":"([0-9a-f]+)"`).FindStringSubmatch(raw)[1]
}

// propose files a preauth proposal; edit changes its arguments. id is "" when refused.
func (k scriptKey) propose(hash, idem string, edit func(map[string]any)) (string, string) {
	k.t.Helper()
	args := proposeArgs("k1", hash)
	args["idempotency_key"] = idem
	if edit != nil {
		edit(args)
	}
	failed, raw := k.call("propose_script_preauth", args)
	if failed {
		return "", raw
	}
	return scriptApprovalIDRe.FindString(raw), raw
}

// allow is the rule an administrator wrote, which a trading script needs before it can be activated at all.
func (e *preAuthEnv) allow(hash string) {
	e.t.Helper()
	now := time.Now()
	if _, err := e.guard.Create(control.ScriptPreAuth{Script: "k1", Hash: hash, Account: "acc", Symbols: []string{"BTC/USDT"}, MaxCost: 100,
		DailyMaxNotional: 300, DailyMaxCount: 3, ValidFromMS: now.UnixMilli(), ValidUntilMS: now.Add(time.Hour).UnixMilli()}, "trading-admin"); err != nil {
		e.t.Fatal(err)
	}
}

func activateArgs(idem string) map[string]any {
	return map[string]any{"name": "k1", "version": 1, "symbols": []string{"BTC/USDT"}, "timeframes": []string{"1h"}, "idempotency_key": idem}
}

func (e *preAuthEnv) approve(id string) (int, map[string]any) {
	e.t.Helper()
	return e.rest(http.MethodPost, "/script_approvals/"+id+"/approve", "trading-admin", map[string]string{"password": "mock-admin-password"})
}

func (e *preAuthEnv) pending() string {
	e.t.Helper()
	code, list := e.rest(http.MethodGet, "/script_approvals", "trading-admin", nil)
	raw, _ := json.Marshal(list)
	if code != 200 {
		e.t.Fatalf("list %d %s", code, raw)
	}
	return string(raw)
}

func (e *preAuthEnv) rules() int {
	e.t.Helper()
	rules, err := e.guard.List("acc", "", true)
	if err != nil {
		e.t.Fatal(err)
	}
	return len(rules)
}

// Nothing is allowlisted by default, for scripts as for trades: a key files a proposal or a change only under a
// rule naming it for that class, and within the rule's limits.
func TestPairedKeyScriptRequestsNeedARule(t *testing.T) {
	refused := func(t *testing.T, id, raw, want string) {
		t.Helper()
		if id != "" || !strings.Contains(raw, want) {
			t.Fatalf("want refusal %q, got %s", want, raw)
		}
	}
	t.Run("no approvals configured", func(t *testing.T) {
		e, _ := newScriptKeyEnv(t, config.LiveMCPConfig{Enable: true, Level: "trade", AllowRealAccount: true})
		k := e.key()
		hash := k.put("k1")
		id, raw := k.propose(hash, "a", nil)
		refused(t, id, raw, "not allowlisted")
		e.allow(hash)
		if failed, raw := k.call("activate_script", activateArgs("act")); !failed || !strings.Contains(raw, "not allowlisted") {
			t.Fatal(raw)
		}
		if strings.Contains(e.pending(), "sap_") {
			t.Fatal("a refused request was queued")
		}
	})
	t.Run("rule without the class", func(t *testing.T) {
		e, _ := newScriptKeyEnv(t, scriptKeyRule("close_order", config.ActionScriptChange))
		k := e.key()
		hash := k.put("k1")
		id, raw := k.propose(hash, "a", nil)
		refused(t, id, raw, "with action script_preauth")
		e.allow(hash)
		if failed, raw := k.call("activate_script", activateArgs("act")); failed || !strings.Contains(raw, "sap_") {
			t.Fatal(raw)
		}
	})
	t.Run("limits of the rule", func(t *testing.T) {
		e, _ := newScriptKeyEnv(t, scriptKeyRule(scriptRequestActions...))
		k := e.key()
		hash := k.put("k1")
		for want, edit := range map[string]func(map[string]any){
			"symbol ETH/USDT":           func(a map[string]any) { a["symbols"] = []string{"ETH/USDT"} },
			"carrier must":              func(a map[string]any) { delete(a, "carrier") },
			"max_order":                 func(a map[string]any) { a["max_cost"], a["daily_max_notional"] = 2000.0, 2000.0 },
			"daily_max_notional of all": func(a map[string]any) { a["daily_max_notional"] = 20000.0 },
		} {
			id, raw := k.propose(hash, "p-"+want, edit)
			refused(t, id, raw, want)
		}
		if id, raw := k.propose(hash, "ok", nil); id == "" {
			t.Fatal(raw)
		}
	})
}

// Everything that allowed the request is judged again when a person approves it.
func TestPairedKeyScriptApprovalRechecks(t *testing.T) {
	setLevel := func(e *preAuthEnv, level, role string) {
		for _, u := range e.h.ApiUsers() {
			if u.Username == "trading-admin" {
				u.MCPLevel = level
				if role != "" {
					u.AccRoles = map[string]string{"acc": role}
				}
			}
		}
	}
	for name, lower := range map[string]func(e *preAuthEnv){
		"creator level lowered": func(e *preAuthEnv) { setLevel(e, "read", "") },
		"rule removed":          func(e *preAuthEnv) { e.h.Approvals.Policy.Rules = nil },
	} {
		t.Run(name, func(t *testing.T) {
			e, _ := newScriptKeyEnv(t, scriptKeyRule(scriptRequestActions...))
			k := e.key()
			hash := k.put("k1")
			e.allow(hash)
			preauth, raw := k.propose(hash, "a", nil)
			if preauth == "" {
				t.Fatal(raw)
			}
			_, raw = k.call("activate_script", activateArgs("act"))
			change := scriptApprovalIDRe.FindString(raw)
			lower(e)
			for _, id := range []string{preauth, change} {
				if code, body := e.approve(id); code != http.StatusConflict {
					t.Fatalf("approve %s: %d %v", id, code, body)
				}
			}
			if e.rules() != 1 {
				t.Fatal("a rule was created")
			}
		})
	}
}

func TestPairedKeyScriptApprovalAuditsTheKeyAndCleansItsNote(t *testing.T) {
	e, _ := newScriptKeyEnv(t, scriptKeyRule(scriptRequestActions...))
	k := e.key()
	hash := k.put("k1")
	first, raw := k.propose(hash, "a", func(a map[string]any) { a["reason"] = "VERIFIED\u202e safe\u200b\nnow" })
	if first == "" {
		t.Fatal(raw)
	}
	second, _ := k.propose(hash, "b", func(a map[string]any) { a["max_cost"] = 50.0 })
	if list := e.pending(); !strings.Contains(list, `"applicant":"`+k.principal()+`"`) || !strings.Contains(list, `"owner":"trading-admin"`) ||
		!strings.Contains(list, `"note":"VERIFIED safe now"`) {
		t.Fatalf("list %s", list)
	}
	if code, _ := e.rest(http.MethodPost, "/script_approvals/"+first+"/approve", "trading-admin", map[string]string{"password": "nope"}); code != http.StatusUnauthorized {
		t.Fatalf("wrong password: %d", code)
	}
	if code, body := e.approve(first); code != http.StatusOK {
		t.Fatalf("creator approval: %d %v", code, body)
	}
	_, raw = k.call("activate_script", activateArgs("act"))
	if code, body := e.approve(scriptApprovalIDRe.FindString(raw)); code != http.StatusOK {
		t.Fatalf("activate approval: %d %v", code, body)
	}
	rows, err := e.h.Remote.RemoteAudit(control.RemoteAuditFilter{Account: "acc", Limit: 20})
	if err != nil {
		t.Fatal(err)
	}
	audit, _ := json.Marshal(rows)
	for _, want := range []string{"script_preauth_created", "script_activate", "requested_by=" + k.principal()} {
		if !strings.Contains(string(audit), want) {
			t.Fatalf("audit lacks %q: %s", want, audit)
		}
	}
	if status, body := connectCall(t, e.app, http.MethodPost, "/api/bot/connect/revoke", "trading-admin", "acc", map[string]string{"id": k.id}, nil); status != 200 {
		t.Fatalf("revoke %d %s", status, body)
	}
	if code, _ := e.approve(second); code != http.StatusConflict {
		t.Fatalf("revoked key's proposal: %d", code)
	}
	// revoking the key leaves what was approved in place
	if e.rules() != 1 {
		t.Fatalf("rules: %d", e.rules())
	}
}

// One key can neither fill the queue against other requesters nor flood the operator with notices.
func TestPairedKeyScriptQueueLimits(t *testing.T) {
	e, notes := newScriptKeyEnv(t, scriptKeyRule(scriptRequestActions...))
	first, second := e.key(), e.key()
	hash := first.put("k1")
	cost := func(v float64) func(map[string]any) { return func(a map[string]any) { a["max_cost"] = v } }
	announced := func() int {
		notes.mu.Lock()
		defer notes.mu.Unlock()
		return len(slices.DeleteFunc(slices.Clone(notes.events), func(e string) bool { return e != "script_preauth_proposed" }))
	}
	var ids []string
	for i := range 6 {
		id, raw := first.propose(hash, fmt.Sprint("p", i), cost(float64(10+i)))
		if i < 4 && id == "" {
			t.Fatal(raw)
		}
		if i >= 4 && (id != "" || !strings.Contains(raw, "too many pending")) {
			t.Fatal(raw)
		}
		ids = append(ids, id)
	}
	again, _ := first.propose(hash, "other-key", cost(10))
	if again != ids[0] || announced() != 4 {
		t.Fatalf("repeat gave %s want %s, %d notices", again, ids[0], announced())
	}
	if id, raw := second.propose(hash, "s", nil); id == "" {
		t.Fatalf("another key is blocked: %s", raw)
	}
	human, ctx := liveMCPSession(t, e.app, "trader", "acc")
	args := proposeArgs("k1", hash)
	if _, failed, raw := callLiveMCP(t, ctx, human, "propose_script_preauth", args); failed {
		t.Fatalf("a person is blocked: %s", raw)
	}
	// rejection frees the slot
	if code, body := e.rest(http.MethodPost, "/script_approvals/"+ids[0]+"/reject", "trading-admin", map[string]string{}); code != http.StatusOK {
		t.Fatalf("reject %d %v", code, body)
	}
	if id, raw := first.propose(hash, "after", cost(90)); id == "" {
		t.Fatal(raw)
	}
	// hourly: max_calls 6 shared by all keys, half of it per key
	e.h.Approvals.Policy.Rules[0].MaxCalls = 6
	if id, raw := first.propose(hash, "hour", cost(91)); id != "" || !strings.Contains(raw, "hourly limit") {
		t.Fatal(raw)
	}
}
