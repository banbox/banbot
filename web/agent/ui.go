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
}

func findUITool(name string) *uiTool {
	for i := range uiTools {
		if uiTools[i].Tool == name {
			return &uiTools[i]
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
		if !caps.supports(t.Op) || (live && t.Op == "setWatchlist") {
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
func sanitizeUIArgs(t *uiTool, raw string) (json.RawMessage, bool) {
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
	if access.Live && t.Op == "setWatchlist" {
		return uiResult(false, reasonReadonly, "")
	}
	args, ok := sanitizeUIArgs(t, call.Function.Arguments)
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
func (s *Server) modelUIResult(r mcp.Result) string {
	data, _ := r.Data.(map[string]any)
	out := map[string]any{"applied": data["applied"]}
	if v, ok := data["reason"]; ok {
		out["reason"] = v
	}
	if v, ok := data["detail"]; ok && s.shareTradingData {
		out["detail"] = v
	}
	if r.Error != nil {
		out = map[string]any{"applied": false, "reason": "rejected"}
	}
	raw, _ := json.Marshal(out)
	return string(raw)
}
