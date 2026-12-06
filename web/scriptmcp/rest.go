package scriptmcp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net/http"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/mcp"
)

// The REST helpers back the script management page. They reuse the tool
// handlers, so storage, validation, confirmation policy and audit are shared.
// The caller (an authenticated browser user) is the human who confirms.

func (e *Env) tools() toolset { return toolset{get: func() *Env { return e }} }

// HTTPStatus maps a handler error to an HTTP status and public message.
func HTTPStatus(err error) (int, string) {
	var te *mcp.ToolError
	if !errors.As(err, &te) {
		return http.StatusInternalServerError, "operation failed"
	}
	switch te.Code {
	case mcp.CodeInvalidArgument:
		return http.StatusBadRequest, te.Reason
	case mcp.CodeNotFound:
		return http.StatusNotFound, te.Reason
	case mcp.CodeForbidden:
		return http.StatusForbidden, te.Reason
	case mcp.CodeConflict:
		return http.StatusConflict, te.Reason
	case mcp.CodeRateLimited:
		return http.StatusTooManyRequests, te.Reason
	case mcp.CodeUnavailable:
		return http.StatusServiceUnavailable, te.Reason
	}
	return http.StatusInternalServerError, "operation failed"
}

// APIList returns every script with its latest version and active state.
func (e *Env) APIList(ctx context.Context) (any, error) {
	return e.tools().list(ctx, listArgs{Limit: 200}, &mcp.Source{})
}

func (e *Env) APIHistory(ctx context.Context, name string) (any, error) {
	return e.tools().history(ctx, historyArgs{Name: name, Limit: 100}, &mcp.Source{})
}

func (e *Env) APIGet(ctx context.Context, name string, version int) (any, error) {
	return e.tools().getScript(ctx, nameArgs{Name: name, Version: version}, &mcp.Source{})
}

// APIRun trial-runs a script. A user-fixable failure is returned as scriptErr
// (with nil data); other outcomes, including task conversion, are data.
func (e *Env) APIRun(ctx context.Context, req RunRequest) (data any, scriptErr *script.ScriptError, err error) {
	out, err := e.tools().run(ctx, req, &mcp.Source{})
	if err != nil {
		return nil, nil, err
	}
	m := toMap(out)
	if m["ok"] == false {
		if raw, ok := m["error"]; ok && raw != nil {
			se := &script.ScriptError{}
			em := toMap(raw)
			se.Kind, _ = em["kind"].(string)
			se.Message, _ = em["message"].(string)
			se.Hint, _ = em["hint"].(string)
			if se.Hint == "" {
				se.Hint, _ = m["suggestion"].(string)
			}
			if f, ok := em["line"].(float64); ok {
				se.Line = int(f)
			}
			if f, ok := em["col"].(float64); ok {
				se.Col = int(f)
			}
			return nil, se, nil
		}
	}
	return m, nil, nil
}

// APIPreview returns the confirmation decision for a state change.
func (e *Env) APIPreview(ctx context.Context, kind, name string, version int) (script.ConfirmDecision, error) {
	var v Version
	switch kind {
	case "activate", "rollback":
		got, err := e.Store.Get(ctx, name, version)
		if err != nil {
			return script.ConfirmDecision{}, storeErr(err, "name")
		}
		v = got
	case "disable":
		cur, ok := e.Registry.Active(name)
		if !ok {
			return script.ConfirmDecision{}, nil
		}
		v = Version{Name: cur.Name, Version: cur.Version, Hash: cur.Hash, Slot: cur.Slot}
		v.Meta.Capabilities = cur.Capabilities
	default:
		return script.ConfirmDecision{}, invalid("kind", "expected activate, rollback or disable")
	}
	caps := v.Meta.Capabilities
	if len(caps) == 0 {
		caps = v.Capabilities
	}
	return e.engine().Confirm(e.operation(ctx, kind, v, caps)), nil
}

// APIChange applies a state change on behalf of a signed-in user. confirmed
// states the user accepted the preview; it is honored only when the policy
// requires confirmation and never overrides a blocked decision.
func (e *Env) APIChange(ctx context.Context, kind, name string, version int, confirmed bool) (any, error) {
	var raw [8]byte
	_, _ = rand.Read(raw[:])
	key := "ui-" + hex.EncodeToString(raw[:])
	t := e.tools()
	call := func(confirm string) (any, error) {
		switch kind {
		case "activate":
			return t.activate(ctx, changeArgs{Name: name, Version: version, IdempotencyKey: key, ConfirmFingerprint: confirm}, nil)
		case "rollback":
			return t.rollback(ctx, rollbackArgs{Name: name, ToVersion: version, IdempotencyKey: key, ConfirmFP: confirm}, nil)
		case "disable":
			return t.disable(ctx, disableArgs{Name: name, IdempotencyKey: key, ConfirmFP: confirm}, nil)
		}
		return nil, invalid("kind", "expected activate, rollback or disable")
	}
	out, err := call("")
	if err != nil {
		return nil, err
	}
	m := toMap(out)
	if m["status"] != "confirmation_required" {
		return out, nil
	}
	if !confirmed {
		return nil, terr(mcp.CodeConflict, "confirmation", "confirmed", "this operation requires confirmation")
	}
	fp, _ := m["fingerprint"].(string)
	return call(fp)
}

// autoRollbackSource is implemented by stores that persist auto-rollback
// events (Backend, over script.EventStore).
type autoRollbackSource interface {
	AutoRollbacks(name string) []script.AutoRollbackEvent
}

// AutoRollbacks returns the persisted auto-rollback events, oldest first.
func (b *Backend) AutoRollbacks(name string) []script.AutoRollbackEvent {
	if es, ok := b.S.(script.EventStore); ok {
		evs, _ := es.AutoRollbacks(name)
		return evs
	}
	return nil
}

// addAutoRollback marks a list item whose current state (active version, or
// disabled) is the outcome of the latest automatic rollback. A later manual
// activation, rollback or disable clears the flag.
func (e *Env) addAutoRollback(it map[string]any, name string) {
	it["auto_rolled_back"] = false
	src, ok := e.Store.(autoRollbackSource)
	if !ok {
		return
	}
	evs := src.AutoRollbacks(name)
	if len(evs) == 0 {
		return
	}
	last := evs[len(evs)-1]
	cur := 0
	if act, ok := e.Registry.Active(name); ok {
		cur = act.Version
	}
	if last.To != cur {
		return
	}
	it["auto_rolled_back"] = true
	it["auto_rolled_back_at_ms"] = last.AtMS
	it["auto_rolled_back_from"] = last.From
}

// APIRuns returns recent runs newest first (name optional, limit default 50
// and at most 200, before = exclusive ID cursor). It reuses the get_script_runs
// log; next is the cursor of the following page (0 when exhausted).
func (e *Env) APIRuns(name string, limit int, before int64) (runs []RunRecord, next int64) {
	runs, next = e.runs().Page(name, false, false, before, clamp(limit, 50, 200))
	if runs == nil {
		runs = []RunRecord{}
	}
	return runs, next
}
