package agent

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/banbox/banbot/web/mcp"
	"github.com/cloudwego/eino/schema"
	"github.com/gofiber/fiber/v2"
)

// UI command channel.
//
// ui_* tools are injected by the agent layer only when the browser negotiated a
// page session (ChatRequest.UI). They are display-only: the backend validates
// the arguments, emits a `ui_cmd` SSE event, and waits for the page to report
// the outcome through POST .../agent/ui_result. Tools never reach the MCP
// registry, never trade, and never write on live accounts.
const (
	uiProtocol   = 1
	maxUIArgs    = 32 << 10
	maxUIItems   = 500
	maxUIOps     = 16
	uiWait       = 10 * time.Second
	maxUIPending = 64
)

const (
	reasonNoSession = "no_ui_session"
	reasonTimeout   = "ui_timeout"
	reasonReadonly  = "readonly_live"
	reasonUnsupport = "ui_op_unsupported"
	reasonBadArgs   = "invalid_args"
)

// UICaps is sent by the page to announce that it can execute ui_cmd events.
type UICaps struct {
	Version int      `json:"v"`
	Ops     []string `json:"ops,omitempty"`
}

type uiTool struct {
	Tool string // model-visible tool name
	Op   string // ui_cmd op
	Desc string
	Keys []string // allowed argument keys
	Make func() map[string]*schema.ParameterInfo
}

var tfPattern = regexp.MustCompile(`^[1-9]\d{0,3}[smhdw]$`)

func numParam(desc string) *schema.ParameterInfo {
	return &schema.ParameterInfo{Type: schema.Number, Desc: desc}
}

func objList(desc string, sub map[string]*schema.ParameterInfo) *schema.ParameterInfo {
	return &schema.ParameterInfo{Type: schema.Array, Desc: desc,
		ElemInfo: &schema.ParameterInfo{Type: schema.Object, SubParams: sub}}
}

var uiTools = []uiTool{
	{Tool: "ui_navigate", Op: "navigate", Keys: []string{"symbol", "tf", "range"},
		Desc: "Display only. Switch the user's chart to a symbol, timeframe and optional time range. Does not trade.",
		Make: func() map[string]*schema.ParameterInfo {
			return map[string]*schema.ParameterInfo{
				"symbol": {Type: schema.String, Desc: "Symbol such as BTC/USDT:USDT"},
				"tf":     {Type: schema.String, Desc: "Timeframe such as 1h, 4h, 1d"},
				"range": {Type: schema.Object, Desc: "Millisecond UTC time range", SubParams: map[string]*schema.ParameterInfo{
					"start_ms": numParam("start"), "end_ms": numParam("end")}},
			}
		}},
	{Tool: "ui_set_watchlist", Op: "setWatchlist", Keys: []string{"symbols"},
		Desc: "Display only. Replace the symbol quick-list shown in the user's chart (not available on live pages).",
		Make: func() map[string]*schema.ParameterInfo {
			return map[string]*schema.ParameterInfo{"symbols": {Type: schema.Array, Required: true, Desc: "Up to 50 symbols",
				ElemInfo: &schema.ParameterInfo{Type: schema.String}}}
		}},
	{Tool: "ui_add_overlay", Op: "addOverlay", Keys: []string{"markers", "overlays", "series", "label"},
		Desc: "Display only. Draw markers (bar signals), named drawing overlays or line series on the user's chart. Does not trade.",
		Make: func() map[string]*schema.ParameterInfo {
			return map[string]*schema.ParameterInfo{
				"label": {Type: schema.String, Desc: "Short title of this annotation group"},
				"markers": objList("Bar signals", map[string]*schema.ParameterInfo{
					"time_ms": numParam("bar timestamp"), "text": {Type: schema.String}, "position": {Type: schema.String, Desc: "top or bottom"},
					"color": {Type: schema.String, Desc: "CSS color"}}),
				"overlays": objList("Drawings such as segment, rect, arrow", map[string]*schema.ParameterInfo{
					"name": {Type: schema.String}, "text": {Type: schema.String},
					"points": objList("points", map[string]*schema.ParameterInfo{"time_ms": numParam("timestamp"), "price": numParam("price")})}),
				"series": objList("Line series", map[string]*schema.ParameterInfo{
					"name":   {Type: schema.String},
					"points": objList("points", map[string]*schema.ParameterInfo{"time_ms": numParam("timestamp"), "value": numParam("value")})}),
			}
		}},
	{Tool: "ui_highlight", Op: "highlight", Keys: []string{"time_ms", "start_ms", "end_ms", "label"},
		Desc: "Display only. Scroll the chart to a time and highlight a bar or time range.",
		Make: func() map[string]*schema.ParameterInfo {
			return map[string]*schema.ParameterInfo{"time_ms": numParam("single bar"), "start_ms": numParam("range start"),
				"end_ms": numParam("range end"), "label": {Type: schema.String}}
		}},
	{Tool: "ui_clear", Op: "clear", Keys: nil,
		Desc: "Display only. Remove everything previously drawn by the assistant on the chart.",
		Make: func() map[string]*schema.ParameterInfo { return map[string]*schema.ParameterInfo{} }},
	{Tool: "ui_open_page", Op: "openPage", Keys: []string{"route", "id"},
		Desc: "Display only. Open a page of this Web UI for the user. Research routes: backtest_item (needs numeric id), backtest, backtest_new, tasks, strategy, data, optimize, factor, deploy, script, setting. " +
			"Live routes: order (optional numeric id), approvals (optional approval id), script, setting. Opening a page never submits or approves anything.",
		Make: func() map[string]*schema.ParameterInfo {
			return map[string]*schema.ParameterInfo{
				"route": {Type: schema.String, Required: true, Desc: "Route name from the list above"},
				"id":    {Type: schema.String, Desc: "Record ID for backtest_item, order or approvals"}}
		}},
	{Tool: "ui_focus_item", Op: "focusItem", Keys: []string{"kind", "id"},
		Desc: "Display only. Scroll to and highlight one row in the table on the current page: an optimization trial (opt_trial), order, approval, backtest task or symbol. Does not open or change the record.",
		Make: func() map[string]*schema.ParameterInfo {
			return map[string]*schema.ParameterInfo{
				"kind": {Type: schema.String, Required: true, Desc: "opt_trial, order, approval, bt_task, factor_draft or symbol"},
				"id":   {Type: schema.String, Required: true, Desc: "Row ID"}}
		}},
	{Tool: "ui_prefill_form", Op: "prefillForm", Keys: []string{"form", "fields"},
		Desc: "Display only. Fill a form on the current research page with draft values and leave it for the user to review. It never submits. Forms: backtest_new (field yaml), optimize, factor, deploy. Open the page first with ui_open_page.",
		Make: func() map[string]*schema.ParameterInfo {
			return map[string]*schema.ParameterInfo{
				"form":   {Type: schema.String, Required: true, Desc: "backtest_new, optimize, factor or deploy"},
				"fields": {Type: schema.Object, Required: true, Desc: "Field names mapped to string, number or boolean values (at most 32)"}}
		}},
	{Tool: "ui_open_task_panel", Op: "openTaskPanel", Keys: nil,
		Desc: "Display only. Open the task center panel so the user can watch running research tasks (not available on live pages).",
		Make: func() map[string]*schema.ParameterInfo { return map[string]*schema.ParameterInfo{} }},
}

// Display routes. The page maps a route name to its own URL; the backend
// only decides which names a session may use and what an ID may look like.
var (
	uiRouteIDText = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	uiNumericID   = regexp.MustCompile(`^[1-9][0-9]{0,17}$`)
	uiFormNames   = []string{"backtest_new", "optimize", "factor", "deploy"}
	uiFocusKinds  = []string{"opt_trial", "order", "approval", "bt_task", "factor_draft", "symbol"}
	uiFieldName   = regexp.MustCompile(`^[a-z][a-z0-9_.]{0,63}$`)
	uiFocusIDText = regexp.MustCompile(`^[A-Za-z0-9_.:/@-]{1,128}$`)
)

// uiRouteRule returns how a display route takes its ID ("id": required numeric, "optional": optional text, "":
// none) and whether the route exists on the research (live=false) or live page.
func uiRouteRule(live bool, route string) (string, bool) {
	if live {
		switch route {
		case "order", "approvals":
			return "optional", true
		case "advice", "script", "setting":
			return "", true
		}
		return "", false
	}
	switch route {
	case "backtest_item":
		return "id", true
	case "backtest", "backtest_new", "tasks", "strategy", "data", "optimize", "factor", "deploy", "script", "setting":
		return "", true
	}
	return "", false
}

const (
	maxUIFields     = 32
	maxUIFieldValue = 32 << 10
)

// validateUIDisplayOp checks the arguments of the page navigation ops. They
// are display only, so the checks bound shapes and sizes rather than meaning.
func validateUIDisplayOp(op string, obj map[string]json.RawMessage, live bool) bool {
	str := func(key string) (string, bool) {
		var v string
		raw, ok := obj[key]
		return v, ok && json.Unmarshal(raw, &v) == nil
	}
	switch op {
	case "openPage":
		route, ok := str("route")
		if !ok {
			return false
		}
		rule, known := uiRouteRule(live, route)
		if !known {
			return false
		}
		id, hasID := str("id")
		if _, present := obj["id"]; present && !hasID {
			return false
		}
		switch {
		case rule == "id" && !uiNumericID.MatchString(id):
			return false
		case rule == "" && id != "":
			return false
		case rule == "optional" && id != "":
			// Orders use numeric IDs, approvals use opaque hex IDs.
			if route == "order" && !uiNumericID.MatchString(id) || route == "approvals" && !uiRouteIDText.MatchString(id) {
				return false
			}
		}
		return true
	case "focusItem":
		kind, okKind := str("kind")
		id, okID := str("id")
		return okKind && okID && slices.Contains(uiFocusKinds, kind) && uiFocusIDText.MatchString(id)
	case "prefillForm":
		form, ok := str("form")
		if !ok || !slices.Contains(uiFormNames, form) {
			return false
		}
		var fields map[string]json.RawMessage
		if json.Unmarshal(obj["fields"], &fields) != nil || len(fields) == 0 || len(fields) > maxUIFields {
			return false
		}
		for name, raw := range fields {
			if !uiFieldName.MatchString(name) || len(raw) > maxUIFieldValue {
				return false
			}
			var scalar any
			if json.Unmarshal(raw, &scalar) != nil {
				return false
			}
			switch scalar.(type) {
			case string, float64, bool:
			default:
				return false
			}
		}
		return true
	}
	return true
}

// readonlyLiveOps never run on live pages: they change form or panel state.
func readonlyLiveOp(op string) bool {
	return op == "setWatchlist" || op == "prefillForm" || op == "openTaskPanel"
}

func findUITool(name string) *uiTool {
	for _, t := range uiTools {
		if t.Tool == name {
			return &t
		}
	}
	return nil
}

// uiSession reports whether the page negotiated the ui_cmd protocol.
func (c *UICaps) active() bool { return c != nil && c.Version >= uiProtocol }

func (c *UICaps) supports(op string) bool {
	return c.active() && (len(c.Ops) == 0 || slices.Contains(c.Ops, op))
}

func (c *UICaps) valid() bool {
	if c == nil {
		return true
	}
	if c.Version < 0 || c.Version > 1000 || len(c.Ops) > maxUIOps {
		return false
	}
	for _, op := range c.Ops {
		if len(op) > 32 {
			return false
		}
	}
	return true
}

// uiToolInfos lists the tools to inject for a negotiated session.
func uiToolInfos(caps *UICaps, live bool) []*schema.ToolInfo {
	var infos []*schema.ToolInfo
	for _, t := range uiTools {
		if !caps.supports(t.Op) || (live && readonlyLiveOp(t.Op)) {
			continue
		}
		infos = append(infos, &schema.ToolInfo{Name: t.Tool, Desc: t.Desc,
			ParamsOneOf: schema.NewParamsOneOfByParams(t.Make())})
	}
	return infos
}

// uiOutcome is reported by the page for one ui_cmd.
type uiOutcome struct {
	ID      string `json:"id"`
	Applied bool   `json:"applied"`
	Reason  string `json:"reason,omitempty"`
	Detail  string `json:"detail,omitempty"`
}

type uiHub struct {
	mu      sync.Mutex
	pending map[string]pendingUI
}

type pendingUI struct {
	account string
	ch      chan uiOutcome
}

func (h *uiHub) register(account string) (string, chan uiOutcome, bool) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", nil, false
	}
	id := hex.EncodeToString(buf[:])
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.pending) >= maxUIPending {
		return "", nil, false
	}
	if h.pending == nil {
		h.pending = make(map[string]pendingUI)
	}
	ch := make(chan uiOutcome, 1)
	h.pending[id] = pendingUI{account: account, ch: ch}
	return id, ch, true
}

func (h *uiHub) drop(id string) {
	h.mu.Lock()
	delete(h.pending, id)
	h.mu.Unlock()
}

func (h *uiHub) deliver(account string, out uiOutcome) bool {
	h.mu.Lock()
	p, ok := h.pending[out.ID]
	if ok && p.account == account {
		delete(h.pending, out.ID)
	} else {
		ok = false
	}
	h.mu.Unlock()
	if ok {
		p.ch <- out
	}
	return ok
}

// UIResult receives the outcome of a ui_cmd from the page.
func (s *Server) UIResult(c *fiber.Ctx, access Access) error {
	var out uiOutcome
	if err := decode(c, &out, 4<<10); err != nil {
		return err
	}
	if len(out.ID) != 32 || len(out.Reason) > 64 || len(out.Detail) > 256 {
		return fiber.NewError(fiber.StatusBadRequest, "invalid_ui_result")
	}
	if !s.ui.deliver(access.Account, out) {
		return fiber.NewError(fiber.StatusNotFound, "unknown_ui_command")
	}
	return c.JSON(fiber.Map{"ok": true})
}

func uiResult(applied bool, reason, detail string) mcp.Result {
	data := map[string]any{"applied": applied}
	if reason != "" {
		data["reason"] = reason
	}
	if detail != "" {
		data["detail"] = detail
	}
	return mcp.Result{Data: data}
}

// sanitizeUIArgs validates a model supplied argument object.
func sanitizeUIArgs(t *uiTool, raw string, live bool) (json.RawMessage, bool) {
	if raw == "" {
		raw = "{}"
	}
	if len(raw) > maxUIArgs {
		return nil, false
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal([]byte(raw), &obj) != nil || obj == nil {
		return nil, false
	}
	for k := range obj {
		if !slices.Contains(t.Keys, k) {
			return nil, false
		}
	}
	items := 0
	for _, k := range []string{"markers", "overlays", "series", "symbols"} {
		if v, ok := obj[k]; ok {
			var list []json.RawMessage
			if json.Unmarshal(v, &list) != nil || len(list) > maxUIItems {
				return nil, false
			}
			items += len(list)
		}
	}
	if items > maxUIItems {
		return nil, false
	}
	if v, ok := obj["tf"]; ok {
		var tf string
		if json.Unmarshal(v, &tf) != nil || !tfPattern.MatchString(tf) {
			return nil, false
		}
	}
	if v, ok := obj["symbol"]; ok {
		var sym string
		if json.Unmarshal(v, &sym) != nil || len(sym) == 0 || len(sym) > 100 {
			return nil, false
		}
	}
	if t.Op == "setWatchlist" {
		var list []string
		if json.Unmarshal(obj["symbols"], &list) != nil || len(list) == 0 || len(list) > 50 {
			return nil, false
		}
	}
	if !validateUIDisplayOp(t.Op, obj, live) {
		return nil, false
	}
	return json.RawMessage(raw), true
}

// callUI executes one ui_* tool call and returns the browser-visible result.
func (s *Server) callUI(ctx context.Context, access Access, caps *UICaps, call schema.ToolCall, emit func(event) error) mcp.Result {
	t := findUITool(call.Function.Name)
	if t == nil {
		return rejected("tool is unavailable")
	}
	if !caps.active() {
		return uiResult(false, reasonNoSession, "")
	}
	if !caps.supports(t.Op) {
		return uiResult(false, reasonUnsupport, "")
	}
	if access.Live && readonlyLiveOp(t.Op) {
		return uiResult(false, reasonReadonly, "")
	}
	args, ok := sanitizeUIArgs(t, call.Function.Arguments, access.Live)
	if !ok {
		return uiResult(false, reasonBadArgs, "")
	}
	id, ch, ok := s.ui.register(access.Account)
	if !ok {
		return uiResult(false, reasonTimeout, "")
	}
	defer s.ui.drop(id)
	if err := emit(event{Type: "ui_cmd", ID: id, Op: t.Op, Args: args}); err != nil {
		return uiResult(false, reasonNoSession, "")
	}
	timer := time.NewTimer(s.uiWait())
	defer timer.Stop()
	select {
	case out := <-ch:
		if !out.Applied && out.Reason == "" {
			out.Reason = "rejected"
		}
		return uiResult(out.Applied, out.Reason, out.Detail)
	case <-timer.C:
		return uiResult(false, reasonTimeout, "")
	case <-ctx.Done():
		return uiResult(false, reasonTimeout, "")
	}
}

func (s *Server) uiWait() time.Duration {
	if s.uiTimeout > 0 {
		return s.uiTimeout
	}
	return uiWait
}

// modelUIResult is what the model sees. Page details are withheld unless the
// user allowed sharing trading data.
func (s *Server) modelUIResult(r mcp.Result) string { return s.policy().modelUIResult(r) }

func (p policy) modelUIResult(r mcp.Result) string {
	data, _ := r.Data.(map[string]any)
	out := map[string]any{"applied": data["applied"]}
	if v, ok := data["reason"]; ok {
		out["reason"] = v
	}
	if v, ok := data["detail"]; ok && p.trading {
		out["detail"] = v
	}
	if r.Error != nil {
		out = map[string]any{"applied": false, "reason": "rejected"}
	}
	raw, _ := json.Marshal(out)
	return string(raw)
}
