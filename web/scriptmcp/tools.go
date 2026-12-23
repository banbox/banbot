package scriptmcp

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// toolDef declares one script tool: the single source of the tool names, levels and read-only set.
type toolDef struct {
	Name, Summary string
	Level         mcp.Level
}

// toolDefs lists every script tool in registration order. Level mapping: reads Read, script_run Run,
// state changes Edit.
func toolDefs() []toolDef {
	return []toolDef{
		{"script_api_ref", "Read the script API reference: slot contracts (entry, input, output, capability ceiling), ctx modules, limits and runnable examples. Call once before writing a script", mcp.Read},
		{"script_validate", "Statically validate script source (syntax, meta, capabilities) without running it. Returns meta, hash and structured errors with hints", mcp.Read},
		{"script_run", "Validate AND trial-run a script in one call (dry run: notifications, trade intents and UI commands are captured, never sent). Use source or a stored name. Synchronous up to about 8s and 1MB; larger runs return a structured limit and a task_id", mcp.Run},
		{"put_script", "Save a validated script as a new append-only version; returns version and hash. Does not activate it", mcp.Edit},
		{"get_script", "Read one stored script version with source and meta (latest when version is omitted)", mcp.Read},
		{"list_scripts", "List stored scripts with latest version and active state", mcp.Read},
		{"get_script_history", "List versions of a script newest first", mcp.Read},
		{"activate_script", "Activate a stored script version. A signal script starts running: give symbols+timeframes or cron (onBar), tick_ms with symbols (onTick) and/or order_events (onOrder), and carrier+max_cost when it trades. May return confirmation_required (or be forbidden) depending on slot, capabilities and environment", mcp.Edit},
		{"rollback_script", "Re-activate an older version of an active script", mcp.Edit},
		{"disable_script", "Deactivate a script", mcp.Edit},
		{"get_script_runs", "Read recent script runs, logs and output previews, newest first with cursor paging", mcp.Read},
	}
}

// ToolNames lists every script tool in registration order.
func ToolNames() []string {
	var names []string
	for _, d := range toolDefs() {
		names = append(names, d.Name)
	}
	return names
}

// ReadTools are the tools that never change state and are safe in read-only mode (level Read).
func ReadTools() []string {
	var names []string
	for _, d := range toolDefs() {
		if d.Level == mcp.Read {
			names = append(names, d.Name)
		}
	}
	return names
}

// IsTool reports whether name is a script tool.
func IsTool(name string) bool { return slices.Contains(ToolNames(), name) }

// IsReadTool reports whether name is a read-only script tool.
func IsReadTool(name string) bool { return slices.Contains(ReadTools(), name) }

var nameRe = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)

func terr(code, stage, field, reason string) *mcp.ToolError {
	return &mcp.ToolError{Code: code, Stage: stage, Field: field, Reason: reason}
}

func invalid(field, reason string) *mcp.ToolError {
	return terr(mcp.CodeInvalidArgument, "validation", field, reason)
}

type toolset struct{ get func() *Env }

func (t toolset) env() (*Env, error) {
	e := t.get()
	if e == nil || e.Store == nil || e.Registry == nil {
		return nil, terr(mcp.CodeUnavailable, "availability", "script", "the script engine is not configured on this node")
	}
	return e, nil
}

func (e *Env) principal(ctx context.Context) (string, error) {
	if e.Principal == nil {
		return "", nil
	}
	p, err := e.Principal(ctx)
	if err != nil {
		return "", err
	}
	return p, nil
}

func (e *Env) audit(ctx context.Context, ev AuditEvent) {
	if e.Audit != nil {
		e.Audit(ctx, ev)
		return
	}
	log.Info("script audit", zap.String("tool", ev.Tool), zap.String("principal", ev.Principal), zap.String("name", ev.Name),
		zap.Int("version", ev.Version), zap.String("hash", ev.Hash), zap.String("outcome", ev.Outcome), zap.String("detail", ev.Detail))
}

// register adds the tool declared as name in toolDefs; the level, summary and idempotency come from
// the declaration, the arguments are decoded and checked by the operation layer.
func register[In any](r *mcp.Registry, name string, paging *op.Paging, handle func(context.Context, In, *mcp.Source) (any, error)) {
	for _, d := range toolDefs() {
		if d.Name == name {
			op.MCP(r, op.Tool(op.Meta{Name: d.Name, Summary: d.Summary, Level: d.Level, Idempotent: d.Level == mcp.Read, Paging: paging}, handle))
			return
		}
	}
	panic("undeclared script tool " + name)
}

// Register adds the script tools to r. get is evaluated per call so the host
// wiring may be installed after registration.
func Register(r *mcp.Registry, get func() *Env) {
	t := toolset{get}
	register(r, "script_api_ref", nil, t.apiRef)
	register(r, "script_validate", nil, t.validate)
	register(r, "script_run", nil, t.run)
	register(r, "put_script", nil, t.put)
	register(r, "get_script", nil, t.getScript)
	register(r, "list_scripts", &op.Paging{Max: 200, Default: 50}, t.list)
	register(r, "get_script_history", &op.Paging{Max: 100, Default: 20}, t.history)
	register(r, "activate_script", nil, t.activate)
	register(r, "rollback_script", nil, t.rollback)
	register(r, "disable_script", nil, t.disable)
	register(r, "get_script_runs", &op.Paging{Max: 100, Default: 20}, t.runs)
}

func toMap(v any) map[string]any {
	raw, err := json.Marshal(v)
	if err != nil {
		return map[string]any{}
	}
	var m map[string]any
	if json.Unmarshal(raw, &m) != nil || m == nil {
		return map[string]any{}
	}
	return m
}

func asScriptError(err error) (*script.ScriptError, bool) {
	var se *script.ScriptError
	if errors.As(err, &se) {
		return se, true
	}
	return nil, false
}

func suggestion(se *script.ScriptError, spec *script.SlotSpec) string {
	if se.Hint != "" {
		return se.Hint
	}
	switch se.Kind {
	case "syntax":
		return fmt.Sprintf("Fix the syntax error at line %d col %d and call script_run again with the complete corrected source.", se.Line, se.Col)
	case "meta":
		return "Declare a top-level `const meta = {name, slot, capabilities, params}` with literal values only, then retry."
	case "capability":
		if spec != nil {
			return fmt.Sprintf("Declare the capability in meta.capabilities. The %s slot allows: %v.", spec.Slot, spec.Allowed)
		}
		return "Declare the capability in meta.capabilities; it must be within the slot ceiling (see script_api_ref)."
	case "timeout":
		return "Reduce the data range or per-bar work. For heavy research pass async:true to run as a task."
	case "output":
		if spec != nil {
			return "Return the slot output shape: " + firstLine(spec.OutputDoc)
		}
		return "Return the slot output shape described by script_api_ref."
	case "data_missing":
		return "Download the missing range with submit_data_download, wait for the task to finish, then rerun."
	case "limit":
		return "Reduce rows, logs or output size, or run with async:true."
	}
	return "Fix the reported runtime error and call script_run again with the complete corrected source."
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	return line
}

func specOf(e Engine, slot script.Slot) (script.SlotSpec, bool) {
	for _, s := range e.Specs() {
		if s.Slot == slot {
			return s, true
		}
	}
	return script.SlotSpec{}, false
}

// failure builds the Agent-facing failure payload (a normal result, not a
// tool error, so the hint and retry advice always reach the model).
func failure(stage string, se *script.ScriptError, spec *script.SlotSpec, retryTool string) map[string]any {
	return map[string]any{
		"ok": false, "stage": stage, "error": se, "suggestion": suggestion(se, spec),
		"retry": map[string]any{"tool": retryTool, "note": "resend the complete corrected source; no state was changed"},
	}
}

func checkCapabilities(e Engine, p *script.Program) *script.ScriptError {
	spec, ok := specOf(e, p.Meta.Slot)
	if !ok {
		return &script.ScriptError{Kind: "meta", Message: fmt.Sprintf("unknown slot %q", p.Meta.Slot), Hint: "set meta.slot to one of the slots listed by script_api_ref"}
	}
	for _, c := range p.Meta.Capabilities {
		if !slices.Contains(spec.Allowed, c) {
			return &script.ScriptError{Kind: "capability", Message: fmt.Sprintf("capability %q is not allowed in slot %s", c, spec.Slot),
				Hint: fmt.Sprintf("remove %q from meta.capabilities; the %s slot allows %v", c, spec.Slot, spec.Allowed)}
		}
	}
	return nil
}

// compile compiles source and applies the slot capability ceiling. A
// *ScriptError result is a user-fixable failure; err is an infrastructure one.
func compile(e Engine, name, source string, slot script.Slot) (*script.Program, *script.ScriptError, error) {
	if len(source) > MaxSourceBytes {
		return nil, &script.ScriptError{Kind: "limit", Message: fmt.Sprintf("source is %d bytes, limit is %d", len(source), MaxSourceBytes), Hint: "split the logic or remove dead code"}, nil
	}
	p, err := e.Compile(name, source, slot)
	if err != nil {
		if se, ok := asScriptError(err); ok {
			return nil, se, nil
		}
		return nil, nil, terr(mcp.CodeInternal, "compile", "source", boundedMsg(err.Error()))
	}
	if se := checkCapabilities(e, p); se != nil {
		return nil, se, nil
	}
	return p, nil, nil
}

func boundedMsg(s string) string {
	s, _, _ = strings.Cut(s, "\n")
	if r := []rune(s); len(r) > 240 {
		return string(r[:240])
	}
	return s
}

// ---- script_validate ----

type validateArgs struct {
	Source string `json:"source" validate:"required"`
	Slot   string `json:"slot,omitempty" jsonschema:"Optional slot hint; must match meta.slot"`
	Name   string `json:"name,omitempty"`
}

func (t toolset) validate(ctx context.Context, a validateArgs, _ *mcp.Source) (any, error) {
	e, err := t.env()
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(a.Source) == "" {
		return nil, invalid("source", "source is required")
	}
	eng := e.engine()
	name := a.Name
	if name == "" {
		name = "adhoc"
	}
	p, se, err := compile(eng, name, a.Source, script.Slot(a.Slot))
	if err != nil {
		return nil, err
	}
	if se != nil {
		return failure("compile", se, nil, "script_validate"), nil
	}
	spec, _ := specOf(eng, p.Meta.Slot)
	return map[string]any{
		"ok": true, "name": p.Meta.Name, "slot": p.Meta.Slot, "hash": p.Hash, "meta": p.Meta,
		"capabilities": p.Meta.Capabilities, "slot_allows": spec.Allowed, "entry": primaryEntry(p, spec.Entry),
		"entries":   definedEntries(p, spec.Entry),
		"next_step": "call script_run to trial-run it on real data, then put_script to save",
	}, nil
}

// strategyEntryNames are the optional callbacks of the strategy slot, in the
// order the engine reports them.
var strategyEntryNames = []string{"onData", "onBar", "onOrder", "onCheckExit", "onInfoBar", "migrate"}

// definedEntries lists the entry functions the script actually defines
// (strategy scripts may define onData instead of the slot default onBar).
func definedEntries(p *script.Program, slotEntry string) []string {
	names := strategyEntryNames
	switch p.Meta.Slot {
	case script.SlotStrategy:
	case script.SlotSignal:
		spec, _ := script.Spec(script.SlotSignal)
		names = spec.Entries()
	default:
		return []string{slotEntry}
	}
	var out []string
	for _, n := range names {
		if p.HasEntry(n) {
			out = append(out, n)
		}
	}
	return out
}

// primaryEntry is the function the engine calls per bar/event: onData or onBar
// for strategies, the slot entry otherwise.
func primaryEntry(p *script.Program, slotEntry string) string {
	if p.Meta.Slot == script.SlotStrategy {
		if p.HasEntry("onData") {
			return "onData"
		}
		if p.HasEntry("onBar") {
			return "onBar"
		}
	}
	if p.Meta.Slot == script.SlotSignal && !p.HasEntry(slotEntry) {
		if defined := definedEntries(p, slotEntry); len(defined) > 0 {
			return defined[0]
		}
	}
	return slotEntry
}

// ---- script_run ----

func (t toolset) resolve(ctx context.Context, e *Env, req RunRequest) (*script.Program, int, *script.ScriptError, error) {
	eng := e.engine()
	switch {
	case req.Source != "":
		name := req.Name
		if name == "" {
			name = "adhoc"
		}
		p, se, err := compile(eng, name, req.Source, script.Slot(req.Slot))
		return p, 0, se, err
	case req.Name != "":
		v, err := e.Store.Get(ctx, req.Name, req.Version)
		if err != nil {
			return nil, 0, nil, storeErr(err, "name")
		}
		if req.Hash != "" && req.Hash != v.Hash {
			return nil, 0, nil, terr(mcp.CodeConflict, "conflict", "hash", "stored version hash differs from the pinned hash")
		}
		p, se, err := compile(eng, v.Name, v.Source, v.Slot)
		return p, v.Version, se, err
	}
	return nil, 0, nil, invalid("source", "provide source, or name with an optional version")
}

func storeErr(err error, field string) error {
	var te *mcp.ToolError
	if errors.As(err, &te) {
		return err
	}
	if errors.Is(err, ErrNotFound) {
		return terr(mcp.CodeNotFound, "lookup", field, "script or version was not found")
	}
	if se, ok := asScriptError(err); ok {
		te := invalid(field, boundedMsg(se.Message))
		te.Details = map[string]any{"error": se, "suggestion": suggestion(se, nil)}
		return te
	}
	return terr(mcp.CodeUnavailable, "store", field, boundedMsg(err.Error()))
}

// ErrNotFound is returned by Store/Registry adapters for a missing script or version.
var ErrNotFound = script.ErrNotFound

func requestKey(req RunRequest, hash string) string {
	raw, _ := json.Marshal(struct {
		H    string
		P, I map[string]any
		A    int64
		S    string
	}{hash, req.Params, req.Input, req.AsOfMS, req.Slot})
	sum := sha256.Sum256(raw)
	return "script_run:" + hex.EncodeToString(sum[:16])
}

func (t toolset) run(ctx context.Context, req RunRequest, src *mcp.Source) (any, error) {
	e, err := t.env()
	if err != nil {
		return nil, err
	}
	if req.IdempotencyKey != "" && !validKey(req.IdempotencyKey) {
		return nil, invalid("idempotency_key", "expected 1 to 128 bytes without whitespace or control characters")
	}
	eng := e.engine()
	prog, version, se, err := t.resolve(ctx, e, req)
	if err != nil {
		return nil, err
	}
	if se != nil {
		return failure("compile", se, nil, "script_run"), nil
	}
	spec, _ := specOf(eng, prog.Meta.Slot)
	req.Slot, req.Source, req.Hash = string(prog.Meta.Slot), prog.Source, prog.Hash
	req.Name, req.Version = prog.Meta.Name, version
	if req.AsOfMS <= 0 {
		req.AsOfMS = e.now().UnixMilli()
	}
	if req.Async {
		return t.toTask(ctx, e, req, src, nil)
	}

	budget := SyncBudget
	callTimeout := budget
	if prog.Meta.Slot != script.SlotResearch && prog.Meta.Slot != script.SlotUI && spec.Timeout > 0 {
		// Trial with the production budget so slow scripts fail here, not live.
		callTimeout, budget = 0, spec.Timeout
	}
	in := script.CallInput{
		Slot: prog.Meta.Slot, Input: req.Input, Params: req.Params, AsOfMS: req.AsOfMS,
		Seed: seedOf(prog.Hash, req.AsOfMS), Timeout: callTimeout, Granted: grants(e, spec),
	}
	if e.Providers != nil {
		in.Providers = e.Providers(ctx)
	}
	cctx, cancel := context.WithTimeout(ctx, SyncBudget+time.Second)
	defer cancel()
	res, callErr := eng.Call(cctx, prog, in, true)
	if callErr != nil {
		rec := RunRecord{Name: prog.Meta.Name, Version: version, Hash: prog.Hash, Slot: string(prog.Meta.Slot), Origin: "script_run"}
		se, isScript := asScriptError(callErr)
		if !isScript {
			if errors.Is(callErr, context.DeadlineExceeded) {
				se, isScript = &script.ScriptError{Kind: "timeout", Message: "run exceeded the synchronous time budget", Retry: true}, true
			} else if errors.Is(callErr, context.Canceled) && ctx.Err() != nil {
				return nil, ctx.Err()
			}
		}
		if !isScript {
			rec.Error, rec.ErrorKind = boundedMsg(callErr.Error()), "internal"
			e.runs().Append(rec)
			return nil, terr(mcp.CodeInternal, "run", "script", boundedMsg(callErr.Error()))
		}
		rec.ErrorKind, rec.Error = se.Kind, se.Message
		e.runs().Append(rec)
		if (se.Kind == "timeout" || se.Kind == "limit") && (prog.Meta.Slot == script.SlotResearch || prog.Meta.Slot == script.SlotUI) {
			return t.toTask(ctx, e, req, src, map[string]any{"kind": se.Kind, "budget_ms": budget.Milliseconds(), "detail": se.Message})
		}
		return failure("run", se, &spec, "script_run"), nil
	}

	out := map[string]any{
		"ok": true, "dry_run": true, "name": prog.Meta.Name, "version": version, "slot": prog.Meta.Slot, "hash": prog.Hash,
		"meta": prog.Meta, "granted": in.Granted, "sandbox_budget_ms": budget.Milliseconds(),
		"duration_ms": res.Duration.Milliseconds(), "duration_ns": res.Duration.Nanoseconds(), "output": res.Output,
	}
	logs := res.Logs
	if len(logs) > maxLogLines {
		logs = logs[:maxLogLines]
		out["logs_truncated"] = true
	}
	out["logs"], out["notices"], out["intents"], out["ui"] = nilEmpty(logs), nilEmpty(res.Notices), nilEmpty(res.Intents), nilEmpty(res.UI)
	out["output_shape"] = Shape(res.Output)
	out["summary"] = fmt.Sprintf("ok in %dms; output %s; %d notices, %d intents, %d ui commands captured (dry run, nothing sent)",
		res.Duration.Milliseconds(), Shape(res.Output), len(res.Notices), len(res.Intents), len(res.UI))
	out["next_step"] = "If the output is right, call put_script {name, source} to save it, then activate_script."
	raw, _ := json.Marshal(out)
	rec := RunRecord{Name: prog.Meta.Name, Version: version, Hash: prog.Hash, Slot: string(prog.Meta.Slot), Origin: "script_run", OK: true,
		DurationMS: res.Duration.Milliseconds(), Notices: len(res.Notices), Intents: len(res.Intents), Logs: logLines(res.Logs, 20)}
	rec.Output = preview(res.Output, 2048)
	e.runs().Append(rec)
	if len(raw) > MaxResultBytes {
		return t.toTask(ctx, e, req, src, map[string]any{"kind": "result_size", "max_bytes": MaxResultBytes, "actual_bytes": len(raw)})
	}
	return out, nil
}

// toTask converts the run to the task tier. limit is nil for an explicit async request.
func (t toolset) toTask(ctx context.Context, e *Env, req RunRequest, src *mcp.Source, limit map[string]any) (any, error) {
	submit := e.TaskSubmitter
	if submit == nil {
		reason := "task mode is not available on this node; narrow the range or reduce the output"
		if limit == nil {
			reason = "async runs require the task center, which is not available on this node"
		}
		te := terr(mcp.CodeUnavailable, "limit", "script", reason)
		if limit != nil {
			te.Details = map[string]any{"limit": limit}
		}
		return nil, te
	}
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = requestKey(req, req.Hash)
	}
	id, err := submit(ctx, req)
	if err != nil {
		var te *mcp.ToolError
		if errors.As(err, &te) {
			return nil, err
		}
		return nil, terr(mcp.CodeUnavailable, "submission", "script", "task submission failed: "+boundedMsg(err.Error()))
	}
	if n, perr := strconv.ParseInt(id, 10, 64); perr == nil && src != nil {
		src.TaskID = &n
	}
	out := map[string]any{"ok": limit == nil, "mode": "task", "task_id": id, "hash": req.Hash,
		"hint": "poll get_task with task_id, then read the run output from the task result"}
	if limit != nil {
		out["limit"] = limit
		out["hint"] = "the synchronous limit was exceeded; the run was submitted as a task. Poll get_task with task_id"
	}
	return out, nil
}

func nilEmpty[T any](s []T) []T {
	if len(s) == 0 {
		return nil
	}
	return s
}

func logLines(logs []script.LogLine, n int) []string {
	out := make([]string, 0, min(n, len(logs)))
	for i := 0; i < len(logs) && i < n; i++ {
		out = append(out, logs[i].Level+": "+logs[i].Text)
	}
	return nilEmpty(out)
}

func preview(v any, max int) string {
	raw, err := json.Marshal(v)
	if err != nil || string(raw) == "null" {
		return ""
	}
	if r := []rune(string(raw)); len(r) > max {
		return string(r[:max]) + "..."
	}
	return string(raw)
}

func seedOf(hash string, asof int64) int64 {
	sum := sha256.Sum256([]byte(hash))
	return int64(binary.BigEndian.Uint64(sum[:8]) ^ uint64(asof))
}

func grants(e *Env, spec script.SlotSpec) []script.Capability {
	var out []script.Capability
	for _, c := range spec.Allowed {
		if c == script.CapNet {
			continue
		}
		if e.Ceiling == nil || slices.Contains(e.Ceiling, c) {
			out = append(out, c)
		}
	}
	return out
}

// Shape describes a value compactly without exposing its content.
func Shape(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case []any:
		return fmt.Sprintf("array[%d]", len(x))
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k, val := range x {
			if arr, ok := val.([]any); ok {
				k += fmt.Sprintf("[%d]", len(arr))
			}
			keys = append(keys, k)
		}
		sort.Strings(keys)
		if len(keys) > 12 {
			keys = append(keys[:12], "...")
		}
		return "object{" + strings.Join(keys, ",") + "}"
	case string:
		return "string"
	case bool:
		return "boolean"
	case float64, float32, int, int32, int64:
		return "number"
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%T", v)
	}
	var generic any
	if json.Unmarshal(raw, &generic) == nil {
		if _, same := generic.(map[string]any); same {
			return Shape(generic)
		}
		if _, same := generic.([]any); same {
			return Shape(generic)
		}
	}
	return fmt.Sprintf("%T", v)
}
