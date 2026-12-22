package scriptmcp

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/mcp"
)

type recordingAudit struct{ events []AuditEvent }

func (r *recordingAudit) fn(_ context.Context, ev AuditEvent) { r.events = append(r.events, ev) }

func (r *recordingAudit) count(tool, outcome string) (n int) {
	for _, e := range r.events {
		if e.Tool == tool && e.Outcome == outcome {
			n++
		}
	}
	return
}

type fakeApprover struct {
	reqs []ApprovalRequest
	err  error
}

func (f *fakeApprover) Request(_ context.Context, r ApprovalRequest) (map[string]any, error) {
	f.reqs = append(f.reqs, r)
	return map[string]any{"approval_id": "abc", "approval_url": "/dash/approvals?id=abc"}, f.err
}

func TestActivateWithoutConfirmation(t *testing.T) {
	audit := &recordingAudit{}
	te := newTestEnv(t, func(e *Env) { e.Audit = audit.fn })
	v := put(t, te, "alert", alertSrc, "p1")
	args := map[string]any{"name": "alert", "idempotency_key": "a1", "symbols": []string{"BTC/USDT"}, "timeframes": []string{"1h"}}
	out := te.ok(t, mcp.Edit, "activate_script", args)
	if out["status"] != "activated" || out["hash"] != v["hash"] || !strings.Contains(out["notify_user"].(string), "alert") {
		t.Fatalf("%v", out)
	}
	act, ok := te.env.Registry.Active("alert")
	if !ok || act.Version != 1 || act.Symbols[0] != "BTC/USDT" {
		t.Fatalf("not active: %+v", act)
	}
	// Retrying the same call replays the result and audits once.
	if again := te.ok(t, mcp.Edit, "activate_script", args); again["fingerprint"] != out["fingerprint"] {
		t.Fatalf("%v", again)
	}
	if audit.count("activate_script", "ok") != 1 {
		t.Errorf("audit events: %+v", audit.events)
	}
	// Same key with different parameters conflicts.
	args["timeframes"] = []string{"4h"}
	te.fail(t, mcp.Edit, "activate_script", args, mcp.CodeConflict)
	te.fail(t, mcp.Edit, "activate_script", map[string]any{"name": "ghost", "idempotency_key": "g"}, mcp.CodeNotFound)
	te.fail(t, mcp.Edit, "activate_script", map[string]any{"name": "alert"}, mcp.CodeInvalidArgument)
}

func TestActivateNeedsFingerprintEchoInDev(t *testing.T) {
	audit := &recordingAudit{}
	te := newTestEnv(t, func(e *Env) { e.Audit = audit.fn })
	put(t, te, "strat", strategySrc, "p")
	args := map[string]any{"name": "strat", "idempotency_key": "s1", "timeframes": []string{"1h"}}
	preview := te.ok(t, mcp.Edit, "activate_script", args)
	fp, _ := preview["fingerprint"].(string)
	if preview["status"] != "confirmation_required" || fp == "" || len(preview["reasons"].([]any)) == 0 {
		t.Fatalf("%v", preview)
	}
	if _, active := te.env.Registry.Active("strat"); active {
		t.Fatal("preview must not activate")
	}
	args["confirm_fingerprint"] = "wrong"
	if again := te.ok(t, mcp.Edit, "activate_script", args); again["status"] != "confirmation_required" {
		t.Fatalf("a wrong fingerprint must not confirm: %v", again)
	}
	args["confirm_fingerprint"] = fp
	done := te.ok(t, mcp.Edit, "activate_script", args)
	if done["status"] != "activated" {
		t.Fatalf("%v", done)
	}
	if audit.count("activate_script", "confirmation_required") != 2 || audit.count("activate_script", "ok") != 1 {
		t.Errorf("audit: %+v", audit.events)
	}
	// The fingerprint binds the trigger scope: another timeframe needs its own preview.
	other := te.ok(t, mcp.Edit, "activate_script", map[string]any{"name": "strat", "idempotency_key": "s2",
		"timeframes": []string{"4h"}, "confirm_fingerprint": fp})
	if other["status"] != "confirmation_required" || other["fingerprint"] == fp {
		t.Fatalf("%v", other)
	}
}

func TestActivateLivePolicies(t *testing.T) {
	t.Run("no approval path is unavailable, never implicit", func(t *testing.T) {
		te := newTestEnv(t, func(e *Env) { e.Kind, e.DryRunEnv = "live", true })
		put(t, te, "strat", strategySrc, "p")
		e := te.fail(t, mcp.Edit, "activate_script", map[string]any{"name": "strat", "idempotency_key": "s1"}, mcp.CodeUnavailable)
		details, _ := e.Details.(map[string]any)
		fp, _ := details["fingerprint"].(string)
		if fp == "" {
			t.Fatalf("details must carry the preview: %+v", e)
		}
		// Echoing the fingerprint must not stand in for an operator in live.
		te.fail(t, mcp.Edit, "activate_script", map[string]any{"name": "strat", "idempotency_key": "s1", "confirm_fingerprint": fp}, mcp.CodeUnavailable)
		if _, active := te.env.Registry.Active("strat"); active {
			t.Fatal("must stay inactive")
		}
	})
	t.Run("approver receives the fingerprint", func(t *testing.T) {
		ap := &fakeApprover{}
		te := newTestEnv(t, func(e *Env) { e.Kind, e.Approver, e.DryRunEnv = "live", ap, true })
		put(t, te, "strat", strategySrc, "p")
		out := te.ok(t, mcp.Edit, "activate_script", map[string]any{"name": "strat", "idempotency_key": "s1",
			"symbols": []string{"BTC/USDT"}, "timeframes": []string{"1m"}})
		if len(ap.reqs) != 1 || !slices.Equal(ap.reqs[0].Symbols, []string{"BTC/USDT"}) ||
			!slices.Equal(ap.reqs[0].Timeframes, []string{"1m"}) || !slices.Contains(ap.reqs[0].Capabilities, script.CapTrade) {
			t.Fatalf("the approver must see the triggers and capabilities: %+v", ap.reqs)
		}
		if out["status"] != "confirmation_required" || toMap(out["approval"])["approval_id"] != "abc" || len(ap.reqs) != 1 || ap.reqs[0].Fingerprint != out["fingerprint"] {
			t.Fatalf("%v %+v", out, ap.reqs)
		}
		if _, active := te.env.Registry.Active("strat"); active {
			t.Fatal("pending approval must not activate")
		}
	})
	t.Run("trade on a real account is blocked", func(t *testing.T) {
		audit := &recordingAudit{}
		te := newTestEnv(t, func(e *Env) {
			e.Kind, e.DryRunEnv, e.Audit = "live", false, audit.fn
			e.LiveAccount = func(context.Context) bool { return true }
		})
		put(t, te, "strat", strategySrc, "p")
		e := te.fail(t, mcp.Edit, "activate_script", map[string]any{"name": "strat", "idempotency_key": "s1"}, mcp.CodeForbidden)
		details, _ := e.Details.(map[string]any)
		if details["blocked"] != true || details["blocked_why"] == "" || e.Reason == "" {
			t.Fatalf("%+v", e)
		}
		if audit.count("activate_script", "blocked") != 1 {
			t.Errorf("denial not audited: %+v", audit.events)
		}
	})
	t.Run("notify only goes live without approval", func(t *testing.T) {
		te := newTestEnv(t, func(e *Env) {
			e.Kind = "live"
			e.LiveAccount = func(context.Context) bool { return true }
		})
		put(t, te, "alert", alertSrc, "p")
		if out := te.ok(t, mcp.Edit, "activate_script", map[string]any{"name": "alert", "idempotency_key": "a"}); out["status"] != "activated" {
			t.Fatalf("%v", out)
		}
	})
	t.Run("principal failure denies", func(t *testing.T) {
		te := newTestEnv(t, func(e *Env) {
			e.Principal = func(context.Context) (string, error) {
				return "", &mcp.ToolError{Stage: "authorization", Reason: "no identity"}
			}
		})
		te.fail(t, mcp.Edit, "put_script", map[string]any{"name": "x", "source": researchSrc, "idempotency_key": "k"}, mcp.CodeForbidden)
	})
}

func TestRollbackAndDisable(t *testing.T) {
	te := newTestEnv(t, nil)
	put(t, te, "alert", alertSrc, "p1")
	put(t, te, "alert", strings.Replace(alertSrc, "below: 1", "below: 2", 1), "p2")
	te.fail(t, mcp.Edit, "rollback_script", map[string]any{"name": "alert", "to_version": 1, "idempotency_key": "r0"}, mcp.CodeConflict)
	te.ok(t, mcp.Edit, "activate_script", map[string]any{"name": "alert", "version": 2, "idempotency_key": "a"})
	te.fail(t, mcp.Edit, "rollback_script", map[string]any{"name": "alert", "to_version": 2, "idempotency_key": "r1"}, mcp.CodeConflict)
	te.fail(t, mcp.Edit, "rollback_script", map[string]any{"name": "alert", "idempotency_key": "r1"}, mcp.CodeInvalidArgument)
	te.fail(t, mcp.Edit, "rollback_script", map[string]any{"name": "alert", "to_version": 9, "idempotency_key": "r1"}, mcp.CodeNotFound)
	out := te.ok(t, mcp.Edit, "rollback_script", map[string]any{"name": "alert", "to_version": 1, "idempotency_key": "r2"})
	if out["status"] != "rolled_back" || out["version"].(float64) != 1 {
		t.Fatalf("%v", out)
	}
	if act, _ := te.env.Registry.Active("alert"); act.Version != 1 {
		t.Fatalf("%+v", act)
	}
	if dis := te.ok(t, mcp.Edit, "disable_script", map[string]any{"name": "alert", "idempotency_key": "d1"}); dis["status"] != "disabled" {
		t.Fatalf("%v", dis)
	}
	if _, active := te.env.Registry.Active("alert"); active {
		t.Fatal("still active")
	}
	if dis := te.ok(t, mcp.Edit, "disable_script", map[string]any{"name": "alert", "idempotency_key": "d2"}); dis["status"] != "already_disabled" {
		t.Fatalf("%v", dis)
	}
	list := te.ok2(t, mcp.Read, "list_scripts", map[string]any{})
	if toMap(list[0])["active"] != nil {
		t.Fatalf("%v", list)
	}
}

func TestFingerprintCoversContent(t *testing.T) {
	base := Version{Name: "a", Version: 1, Hash: "h1", Slot: "signal"}
	base.Meta.Capabilities = nil
	fp := func(mut func(*Version, *Activation), env string) string {
		v, act := base, Activation{Symbols: []string{"B", "A"}}
		if mut != nil {
			mut(&v, &act)
		}
		return Fingerprint(env, "activate", v, act)
	}
	ref := fp(nil, "dev")
	for name, other := range map[string]string{
		"hash": fp(func(v *Version, _ *Activation) { v.Hash = "h2" }, "dev"),
		"slot": fp(func(v *Version, _ *Activation) { v.Slot = "strategy" }, "dev"),
		"caps": fp(func(v *Version, _ *Activation) { v.Meta.Capabilities = append(v.Meta.Capabilities, "trade") }, "dev"),
		"sym":  fp(func(_ *Version, a *Activation) { a.Symbols = []string{"C"} }, "dev"),
		"tf":   fp(func(_ *Version, a *Activation) { a.Timeframes = []string{"1h"} }, "dev"),
		"cron": fp(func(_ *Version, a *Activation) { a.Cron = "* * * * *" }, "dev"),
		"env":  fp(nil, "live"),
		"subs": fp(func(v *Version, _ *Activation) { v.Meta.TimeFrames = []string{"1d"} }, "dev"),
	} {
		if other == ref {
			t.Errorf("fingerprint ignores %s", name)
		}
	}
	if fp(func(_ *Version, a *Activation) { a.Symbols = []string{"A", "B"} }, "dev") != ref {
		t.Error("symbol order must not matter")
	}
}

func TestRealAccountTradeNeedsPreAuthRule(t *testing.T) {
	var rules []string
	ap := &fakeApprover{}
	te := newTestEnv(t, func(e *Env) {
		e.Kind = "live"
		e.LiveAccount = func(context.Context) bool { return true }
		e.Account = func(context.Context) string { return "acc" }
		e.PreAuth = func(account, name, hash string) ([]string, string) {
			if account != "acc" || len(rules) == 0 {
				return nil, ""
			}
			return rules, "limits"
		}
		e.Approver = ap
	})
	put(t, te, "strat", strategySrc, "p1")
	// no rule: blocked, never an approval request
	te.fail(t, mcp.Edit, "activate_script", map[string]any{"name": "strat", "idempotency_key": "a1"}, mcp.CodeForbidden)
	if len(ap.reqs) != 0 {
		t.Fatal("a blocked operation must not reach the approver")
	}
	if _, ok := te.env.Registry.Active("strat"); ok {
		t.Fatal("activated without a rule")
	}
	// with a rule: pending approval carrying apply/recheck, still not active
	rules = []string{"spa_1"}
	out := te.ok(t, mcp.Edit, "activate_script", map[string]any{"name": "strat", "idempotency_key": "a2"})
	if out["status"] != "confirmation_required" || len(ap.reqs) != 1 {
		t.Fatalf("%v", out)
	}
	req := ap.reqs[0]
	if req.Apply == nil || req.Recheck == nil || req.Account != "acc" {
		t.Fatalf("approval request lacks apply/recheck/account: %+v", req)
	}
	if !strings.Contains(strings.Join(req.Hints, "|"), "预授权规则：limits") {
		t.Fatalf("hints %v", req.Hints)
	}
	if _, ok := te.env.Registry.Active("strat"); ok {
		t.Fatal("active before approval")
	}
	if fp, _ := req.Recheck(context.Background()); fp != req.Fingerprint {
		t.Fatal("unchanged state must recheck equal")
	}
	// the rule set changing makes the approval stale
	rules = []string{"spa_2"}
	if fp, _ := req.Recheck(context.Background()); fp == req.Fingerprint {
		t.Fatal("fingerprint must cover the pre-authorization rule ids")
	}
	rules = []string{"spa_1"}
	if err := req.Apply(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := te.env.Registry.Active("strat"); !ok {
		t.Fatal("approved change not applied")
	}
}

func TestRESTAutoRollbackAuthorRuns(t *testing.T) {
	te := newTestEnv(t, nil)
	b := te.env.Store.(*Backend)
	ctx := context.Background()
	if _, _, err := b.Put(ctx, PutRequest{Name: "plain", Source: researchSrc, Author: "alice"}); err != nil {
		t.Fatal(err)
	}
	if err := b.S.(script.EventStore).AppendAutoRollback("plain", script.AutoRollbackEvent{AtMS: 123, From: 2, To: 1}); err != nil {
		t.Fatal(err)
	}
	listed := func() map[string]any {
		out, err := te.env.APIList(ctx)
		if err != nil {
			t.Fatal(err)
		}
		items := out.([]map[string]any)
		if len(items) != 1 {
			t.Fatalf("%v", items)
		}
		return items[0]
	}
	// To=1 but nothing active: the flag is off.
	if it := listed(); it["auto_rolled_back"] != false || it["auto_rolled_back_at_ms"] != nil {
		t.Fatalf("%v", it)
	}
	if err := b.Activate(ctx, Version{Name: "plain", Version: 1}, Activation{}); err != nil {
		t.Fatal(err)
	}
	it := listed()
	if it["auto_rolled_back"] != true || it["auto_rolled_back_at_ms"] != int64(123) || it["auto_rolled_back_from"] != 2 {
		t.Fatalf("%v", it)
	}
	if act := it["active"].(map[string]any); act["activated_ms"].(int64) == 0 {
		t.Fatalf("activated_ms: %v", act)
	}
	hist, err := te.env.APIHistory(ctx, "plain")
	if err != nil {
		t.Fatal(err)
	}
	h := hist.([]map[string]any)[0]
	if h["author"] != "alice" || h["activated_ms"].(int64) == 0 {
		t.Fatalf("%v", h)
	}
	for i := 0; i < 3; i++ {
		te.env.runs().Append(RunRecord{Name: "plain", OK: true})
	}
	te.env.runs().Append(RunRecord{Name: "other", OK: true})
	runs, next := te.env.APIRuns("plain", 2, 0)
	if len(runs) != 2 || next == 0 || runs[0].ID < runs[1].ID {
		t.Fatalf("%v %d", runs, next)
	}
	if rest, _ := te.env.APIRuns("plain", 0, next); len(rest) != 1 {
		t.Fatalf("%v", rest)
	}
	if none, _ := te.env.APIRuns("zzz", 0, 0); none == nil || len(none) != 0 {
		t.Fatalf("%v", none)
	}
}
