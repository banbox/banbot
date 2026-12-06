package scriptmcp

import (
	"context"
	"strings"
	"testing"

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
		out := te.ok(t, mcp.Edit, "activate_script", map[string]any{"name": "strat", "idempotency_key": "s1"})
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
