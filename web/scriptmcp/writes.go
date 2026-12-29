package scriptmcp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/mcp"
)

// refuseManaged stops every write but disable on a robot whose scripts a site manages.
func refuseManaged() error {
	if !config.ScriptManaged() {
		return nil
	}
	return terr(mcp.CodeForbidden, "authorization", "", "scripts of this robot are managed by its site: change them there (only disable_script works here)")
}

// ---- put_script ----

type putArgs struct {
	Name           string `json:"name" validate:"required" jsonschema:"Script name: lowercase letters, digits, _ or -, starting with a letter, up to 64 chars"`
	Source         string `json:"source" validate:"required"`
	Slot           string `json:"slot,omitempty"`
	Note           string `json:"note,omitempty" jsonschema:"Short change note stored with the version"`
	IdempotencyKey string `json:"idempotency_key"`
}

func (t toolset) put(ctx context.Context, a putArgs, _ *mcp.Source) (any, error) {
	if err := refuseManaged(); err != nil {
		return nil, err
	}
	e, err := t.env()
	if err != nil {
		return nil, err
	}
	who, err := e.principal(ctx)
	if err != nil {
		return nil, err
	}
	if !validKey(a.IdempotencyKey) {
		return nil, invalid("idempotency_key", "provide a key up to 128 bytes without whitespace or control characters")
	}
	if !nameRe.MatchString(a.Name) {
		return nil, invalid("name", "expected lowercase letters, digits, _ or -, starting with a letter, at most 64 chars")
	}
	if len(a.Note) > 500 {
		return nil, invalid("note", "note is limited to 500 bytes")
	}
	fp := digest("put", a.Name, a.Source, a.Slot, a.Note)
	scope := "put_script|" + who
	if replay, hit, err := e.ledger.begin(scope, a.IdempotencyKey, fp); err != nil {
		return nil, err
	} else if hit {
		return replay, nil
	}
	defer e.ledger.forget(scope, a.IdempotencyKey)
	p, se, err := compile(e.engine(), a.Name, a.Source, script.Slot(a.Slot))
	if err != nil {
		return nil, err
	}
	if se != nil {
		return failure("compile", se, nil, "put_script"), nil
	}
	v, created, err := e.Store.Put(ctx, PutRequest{Name: a.Name, Source: a.Source, Program: p, Note: a.Note, Author: who})
	if err != nil {
		return nil, storeErr(err, "name")
	}
	e.audit(ctx, AuditEvent{Tool: "put_script", Principal: who, Name: v.Name, Version: v.Version, Hash: v.Hash, Outcome: "ok", Idempotency: a.IdempotencyKey})
	out := map[string]any{"ok": true, "created": created, "name": v.Name, "version": v.Version, "hash": v.Hash, "slot": v.Slot,
		"capabilities": v.Meta.Capabilities, "next_step": "call activate_script to put this version live"}
	if !created {
		out["note"] = "source is identical to the latest version; no new version was created"
	}
	e.ledger.done(scope, a.IdempotencyKey, out)
	return out, nil
}

func digest(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		fmt.Fprintf(h, "%d:%s|", len(p), p)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// ---- reads ----

type nameArgs struct {
	Name    string `json:"name" validate:"required"`
	Version int    `json:"version,omitempty" validate:"gte=0" jsonschema:"0 selects the latest version"`
}

func (t toolset) getScript(ctx context.Context, a nameArgs, _ *mcp.Source) (any, error) {
	e, err := t.env()
	if err != nil {
		return nil, err
	}
	v, err := e.Store.Get(ctx, a.Name, a.Version)
	if err != nil {
		return nil, storeErr(err, "name")
	}
	out := toMap(v)
	if act, ok := e.Registry.Active(v.Name); ok {
		out["active_version"], out["is_active"] = act.Version, act.Version == v.Version
	}
	return out, nil
}

type listArgs struct {
	Slot   string `json:"slot,omitempty"`
	Query  string `json:"query,omitempty" jsonschema:"Substring of the script name or doc"`
	Cursor string `json:"cursor,omitempty" jsonschema:"Name after which to continue (source.next_cursor)"`
	Limit  int    `json:"limit,omitempty"`
}

func (t toolset) list(ctx context.Context, a listArgs, src *mcp.Source) (any, error) {
	e, err := t.env()
	if err != nil {
		return nil, err
	}
	all, err := e.Store.List(ctx)
	if err != nil {
		return nil, storeErr(err, "store")
	}
	sort.Slice(all, func(i, j int) bool { return all[i].Name < all[j].Name })
	limit := clamp(a.Limit, 50, 200)
	items := []map[string]any{}
	q := strings.ToLower(a.Query)
	for _, v := range all {
		if a.Cursor != "" && v.Name <= a.Cursor || a.Slot != "" && string(v.Slot) != a.Slot ||
			q != "" && !strings.Contains(strings.ToLower(v.Name+" "+v.Meta.Doc), q) {
			continue
		}
		if len(items) == limit {
			src.NextCursor = items[len(items)-1]["name"]
			break
		}
		it := map[string]any{"name": v.Name, "latest_version": v.Version, "hash": v.Hash, "slot": v.Slot,
			"version": v.Version, "capabilities": v.Meta.Capabilities, "doc": v.Meta.Doc,
			"meta": map[string]any{"doc": v.Meta.Doc, "params": v.Meta.Params}, "created_ms": v.CreatedMS, "active": nil}
		if act, ok := e.Registry.Active(v.Name); ok {
			it["active"] = map[string]any{"version": act.Version, "hash": act.Hash, "activated_ms": act.ActivatedMS}
		}
		e.addAutoRollback(it, v.Name)
		items = append(items, it)
	}
	return items, nil
}

func clamp(v, def, max int) int {
	if v <= 0 {
		return def
	}
	return min(v, max)
}

type historyArgs struct {
	Name   string `json:"name" validate:"required"`
	Before int    `json:"before,omitempty" validate:"gte=0" jsonschema:"Return versions below this number (source.next_cursor)"`
	Limit  int    `json:"limit,omitempty"`
}

func (t toolset) history(ctx context.Context, a historyArgs, src *mcp.Source) (any, error) {
	e, err := t.env()
	if err != nil {
		return nil, err
	}
	vs, err := e.Store.History(ctx, a.Name)
	if err != nil {
		return nil, storeErr(err, "name")
	}
	slices.SortFunc(vs, func(x, y Version) int { return y.Version - x.Version })
	limit := clamp(a.Limit, 20, 100)
	act, hasActive := e.Registry.Active(a.Name)
	items := []map[string]any{}
	for _, v := range vs {
		if a.Before > 0 && v.Version >= a.Before {
			continue
		}
		if len(items) == limit {
			src.NextCursor = items[len(items)-1]["version"]
			break
		}
		it := map[string]any{"version": v.Version, "hash": v.Hash, "note": v.Note, "created_ms": v.CreatedMS,
			"capabilities": v.Meta.Capabilities, "active": hasActive && act.Version == v.Version, "author": v.Author}
		if hasActive && act.Version == v.Version {
			it["activated_ms"] = act.ActivatedMS
		}
		items = append(items, it)
	}
	return items, nil
}

type runsArgs struct {
	Name   string `json:"name,omitempty"`
	Status string `json:"status,omitempty" jsonschema:"ok or failed"`
	Before int64  `json:"before,omitempty" validate:"gte=0" jsonschema:"Return runs with an ID below this (source.next_cursor)"`
	Limit  int    `json:"limit,omitempty"`
}

func (t toolset) runs(ctx context.Context, a runsArgs, src *mcp.Source) (any, error) {
	e, err := t.env()
	if err != nil {
		return nil, err
	}
	if a.Status != "" && a.Status != "ok" && a.Status != "failed" {
		return nil, invalid("status", "expected ok or failed")
	}
	page, next := e.runs().Page(a.Name, a.Status == "ok", a.Status == "failed", a.Before, clamp(a.Limit, 20, 100))
	if next > 0 {
		src.NextCursor = next
	}
	if page == nil {
		page = []RunRecord{}
	}
	return page, nil
}

// ---- state changes ----

type changeArgs struct {
	Name               string   `json:"name" validate:"required"`
	Version            int      `json:"version,omitempty" validate:"gte=0" jsonschema:"Version to activate; 0 selects the latest"`
	Symbols            []string `json:"symbols,omitempty" jsonschema:"Trigger symbols for signal scripts"`
	Timeframes         []string `json:"timeframes,omitempty" jsonschema:"Trigger timeframes for signal scripts"`
	Cron               string   `json:"cron,omitempty"`
	TickMS             int64    `json:"tick_ms,omitempty" validate:"gte=0" jsonschema:"onTick interval in ms (at least 1000) of a signal script"`
	OrderEvents        []string `json:"order_events,omitempty" jsonschema:"onOrder changes of a signal script: enter_fill, exit_fill, enter_rejected"`
	Carrier            string   `json:"carrier,omitempty" jsonschema:"Strategy job that carries the entries and exits of a trading signal script"`
	MaxCost            float64  `json:"max_cost,omitempty" validate:"gte=0" jsonschema:"Per entry cost cap (quote currency) of a trading signal script"`
	IdempotencyKey     string   `json:"idempotency_key"`
	ConfirmFingerprint string   `json:"confirm_fingerprint,omitempty" jsonschema:"Fingerprint returned by a confirmation_required response. Only honored on research nodes; live nodes use operator approval"`
}

type rollbackArgs struct {
	Name           string   `json:"name" validate:"required"`
	ToVersion      int      `json:"to_version" jsonschema:"Older version to re-activate"`
	Symbols        []string `json:"symbols,omitempty" jsonschema:"Trigger symbols for signal scripts; omitted keeps the current ones"`
	IdempotencyKey string   `json:"idempotency_key"`
	ConfirmFP      string   `json:"confirm_fingerprint,omitempty"`
}

type disableArgs struct {
	Name           string `json:"name" validate:"required"`
	IdempotencyKey string `json:"idempotency_key"`
	ConfirmFP      string `json:"confirm_fingerprint,omitempty"`
}

// Fingerprint binds a state change to the exact script content and scope so a
// confirmation cannot be replayed against different code, capabilities or triggers.
func Fingerprint(env, kind string, v Version, act Activation) string {
	caps := slices.Clone(v.Meta.Capabilities)
	slices.Sort(caps)
	syms, tfs := slices.Clone(act.Symbols), slices.Clone(act.Timeframes)
	rules := slices.Clone(act.PreAuthRules)
	slices.Sort(rules)
	slices.Sort(syms)
	slices.Sort(tfs)
	raw, _ := json.Marshal(struct {
		Env, Kind, Name, Hash string
		Version               int
		Slot                  script.Slot
		Caps                  []script.Capability
		Subs                  []script.Sub
		MetaTFs               []string
		Symbols, Timeframes   []string
		Cron                  string
		Account, Carrier      string
		MaxCost               float64
		PrevHash              string
		PreAuthRules          []string
		TickMS                int64    `json:",omitempty"`
		OrderEvents           []string `json:",omitempty"`
	}{env, kind, v.Name, v.Hash, v.Version, v.Slot, caps, v.Meta.Subs, v.Meta.TimeFrames, syms, tfs, act.Cron,
		act.Account, act.Carrier, act.MaxCost, act.PrevHash, rules, act.TickMS, act.OrderEvents})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (t toolset) activate(ctx context.Context, a changeArgs, _ *mcp.Source) (any, error) {
	if err := refuseManaged(); err != nil {
		return nil, err
	}
	e, err := t.env()
	if err != nil {
		return nil, err
	}
	if !validKey(a.IdempotencyKey) {
		return nil, invalid("idempotency_key", "provide a key up to 128 bytes without whitespace or control characters")
	}
	if err := e.gate(ctx, "activate", a.Version); err != nil {
		return nil, err
	}
	v, err := e.Store.Get(ctx, a.Name, a.Version)
	if err != nil {
		return nil, storeErr(err, "name")
	}
	act := Activation{Symbols: a.Symbols, Timeframes: a.Timeframes, Cron: a.Cron, TickMS: a.TickMS, OrderEvents: a.OrderEvents,
		Carrier: a.Carrier, MaxCost: a.MaxCost}
	return t.change(ctx, e, "activate_script", "activate", v, act, a.IdempotencyKey, a.ConfirmFingerprint, func(bound Activation) error {
		return e.Registry.Activate(ctx, v, bound)
	})
}

func (t toolset) rollback(ctx context.Context, a rollbackArgs, _ *mcp.Source) (any, error) {
	if err := refuseManaged(); err != nil {
		return nil, err
	}
	e, err := t.env()
	if err != nil {
		return nil, err
	}
	if !validKey(a.IdempotencyKey) {
		return nil, invalid("idempotency_key", "provide a key up to 128 bytes without whitespace or control characters")
	}
	if a.ToVersion <= 0 {
		return nil, invalid("to_version", "expected the positive version to roll back to (see get_script_history)")
	}
	if err := e.gate(ctx, "rollback", a.ToVersion); err != nil {
		return nil, err
	}
	cur, ok := e.Registry.Active(a.Name)
	if !ok {
		return nil, terr(mcp.CodeConflict, "conflict", "name", "script is not active; use activate_script")
	}
	if cur.Version == a.ToVersion {
		return nil, terr(mcp.CodeConflict, "conflict", "to_version", "that version is already active")
	}
	v, err := e.Store.Get(ctx, a.Name, a.ToVersion)
	if err != nil {
		return nil, storeErr(err, "to_version")
	}
	act := Activation{Symbols: cur.Symbols, Timeframes: cur.Timeframes, Cron: cur.Cron, TickMS: cur.TickMS, OrderEvents: cur.OrderEvents}
	if len(a.Symbols) > 0 {
		act.Symbols = a.Symbols
	}
	return t.change(ctx, e, "rollback_script", "rollback", v, act, a.IdempotencyKey, a.ConfirmFP, func(bound Activation) error {
		// A signal script runs on the triggers of its activation: rolling back with symbols applies them.
		if v.Slot == script.SlotSignal && len(bound.Symbols) > 0 {
			return e.Registry.Activate(ctx, v, bound)
		}
		return e.Registry.Rollback(ctx, v)
	})
}

func (t toolset) disable(ctx context.Context, a disableArgs, _ *mcp.Source) (any, error) {
	e, err := t.env()
	if err != nil {
		return nil, err
	}
	if !validKey(a.IdempotencyKey) {
		return nil, invalid("idempotency_key", "provide a key up to 128 bytes without whitespace or control characters")
	}
	if err := e.gate(ctx, "disable", 0); err != nil {
		return nil, err
	}
	cur, ok := e.Registry.Active(a.Name)
	if !ok {
		return map[string]any{"ok": true, "status": "already_disabled", "name": a.Name}, nil
	}
	v := Version{Name: cur.Name, Version: cur.Version, Hash: cur.Hash, Slot: cur.Slot}
	v.Meta.Capabilities = cur.Capabilities
	act := Activation{Symbols: cur.Symbols, Timeframes: cur.Timeframes, Cron: cur.Cron, TickMS: cur.TickMS, OrderEvents: cur.OrderEvents}
	return t.change(ctx, e, "disable_script", "disable", v, act, a.IdempotencyKey, a.ConfirmFP, func(Activation) error {
		return e.Registry.Disable(ctx, a.Name)
	})
}

func (e *Env) gate(ctx context.Context, kind string, requested int) error {
	if e.Gate == nil {
		return nil
	}
	return e.Gate(ctx, kind, requested)
}

func subPairs(subs []script.Sub) []string {
	var out []string
	for _, sub := range subs {
		if sub.Pair != "" && !slices.Contains(out, sub.Pair) {
			out = append(out, sub.Pair)
		}
	}
	return out
}

func (t toolset) change(ctx context.Context, e *Env, tool, kind string, v Version, act Activation, key, confirm string, apply func(Activation) error) (any, error) {
	who, err := e.principal(ctx)
	if err != nil {
		return nil, err
	}
	caps := v.Meta.Capabilities
	if len(caps) == 0 {
		caps = v.Capabilities
	}
	v.Meta.Capabilities = caps
	// Identity-derived values are read once: a later Recheck (from the human's
	// approval request) has no caller identity in its context.
	account, live := "", e.LiveAccount != nil && e.LiveAccount(ctx)
	if e.Account != nil {
		account = strings.Clone(e.Account(ctx))
	}
	bind := func() Activation {
		a := act
		if prev, ok := e.Registry.Active(v.Name); ok {
			a.PrevHash = prev.Hash
		}
		a.Account = account
		if e.PreAuth != nil && live {
			a.PreAuthRules, _ = e.PreAuth(account, v.Name, v.Hash)
		}
		return a
	}
	// The ledger key must not change when the call itself changes the state
	// (an activated script has a new previous hash), so it uses the request
	// as given; the confirmation fingerprint binds the live context too.
	ledgerFP := Fingerprint(e.Kind, kind, v, act)
	act = bind()
	fp := Fingerprint(e.Kind, kind, v, act)
	scope := tool + "|" + who
	if replay, hit, err := e.ledger.begin(scope, key, ledgerFP); err != nil {
		return nil, err
	} else if hit {
		return replay, nil
	}
	defer e.ledger.forget(scope, key)
	ev := AuditEvent{Tool: tool, Principal: who, Name: v.Name, Version: v.Version, Hash: v.Hash, Idempotency: key}
	dec := e.engine().Confirm(e.operation(ctx, kind, v, caps))
	if dec.Blocked {
		ev.Outcome, ev.Detail = "blocked", dec.BlockedWhy
		e.audit(ctx, ev)
		te := terr(mcp.CodeForbidden, "authorization", "capabilities", dec.BlockedWhy)
		te.Details = map[string]any{"blocked": true, "blocked_why": dec.BlockedWhy, "reasons": dec.Reasons, "fingerprint": fp}
		return nil, te
	}
	if dec.Required && !(e.Approver == nil && e.Kind != "live" && confirm == fp) {
		preview := map[string]any{"status": "confirmation_required", "confirmation_required": true, "fingerprint": fp, "kind": kind,
			"name": v.Name, "version": v.Version, "hash": v.Hash, "slot": v.Slot, "capabilities": caps,
			"symbols": act.Symbols, "timeframes": act.Timeframes, "cron": act.Cron, "tick_ms": act.TickMS, "order_events": act.OrderEvents, "carrier": act.Carrier, "max_cost": act.MaxCost,
			"reasons": dec.Reasons, "preview_hints": dec.PreviewHints}
		ev.Outcome, ev.Detail = "confirmation_required", strings.Join(dec.Reasons, "; ")
		switch {
		case e.Approver != nil:
			out, err := e.Approver.Request(ctx, ApprovalRequest{Kind: kind, Name: v.Name, Version: v.Version, Hash: v.Hash,
				Fingerprint: fp, Reasons: dec.Reasons, Hints: dec.PreviewHints, Principal: who, Idempotency: key,
				Symbols: act.Symbols, Timeframes: act.Timeframes, Cron: act.Cron, Capabilities: caps,
				Slot: v.Slot, Subs: subPairs(v.Meta.Subs),
				Account: act.Account, Apply: func(c context.Context) error { return apply(act) },
				Recheck: func(context.Context) (string, error) {
					return Fingerprint(e.Kind, kind, v, bind()), nil
				}})
			if err != nil {
				return nil, err
			}
			preview["approval"] = out
			preview["next_step"] = "ask the operator to approve in the dashboard; do not retry with a new key"
		case e.Kind == "live":
			e.audit(ctx, ev)
			te := terr(mcp.CodeUnavailable, "confirmation", "approval", "this operation needs operator approval, but no approval path is available on this node")
			te.Details = preview
			return nil, te
		default:
			preview["next_step"] = "show this preview to the user; once they agree call " + tool + " again with the same arguments and confirm_fingerprint set to this fingerprint"
		}
		e.audit(ctx, ev)
		return preview, nil
	}
	if err := apply(act); err != nil {
		ev.Outcome, ev.Detail = "error", boundedMsg(err.Error())
		e.audit(ctx, ev)
		return nil, storeErr(err, "name")
	}
	ev.Outcome = "ok"
	e.audit(ctx, ev)
	status := map[string]string{"activate": "activated", "rollback": "rolled_back", "disable": "disabled"}[kind]
	out := map[string]any{"ok": true, "status": status, "name": v.Name, "version": v.Version, "hash": v.Hash, "slot": v.Slot,
		"capabilities": caps, "fingerprint": fp,
		"notify_user": fmt.Sprintf("Tell the user: script %q v%d (%s) was %s; capabilities %v. They can ask to disable or roll it back at any time.", v.Name, v.Version, v.Slot, status, caps)}
	e.ledger.done(scope, key, out)
	return out, nil
}

// operation builds the confirmation-policy input for one state change.
func (e *Env) operation(ctx context.Context, kind string, v Version, caps []script.Capability) script.Operation {
	live := e.LiveAccount != nil && e.LiveAccount(ctx)
	_, replacing := e.Registry.Active(v.Name)
	op := script.Operation{Kind: kind, Slot: v.Slot, Capabilities: caps,
		LiveAccount: live, DryRunEnv: e.DryRunEnv, Replacing: replacing && kind != "disable"}
	if live && e.PreAuth != nil {
		acct := ""
		if e.Account != nil {
			acct = e.Account(ctx)
		}
		ids, summary := e.PreAuth(acct, v.Name, v.Hash)
		op.PreAuthorized, op.PreAuthSummary = len(ids) > 0, summary
	}
	return op
}
