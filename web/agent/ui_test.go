package agent

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"
	"github.com/gofiber/fiber/v2"
)

func uiModel(tool, args string, _ *[]string, final *string) scriptedModel {
	return scriptedModel{next: func(_ context.Context, history []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
		if last := history[len(history)-1]; last.Role == schema.Tool {
			*final = last.Content
			return schema.StreamReaderFromArray([]*schema.Message{{Role: schema.Assistant, Content: "ok"}}), nil
		}
		return schema.StreamReaderFromArray([]*schema.Message{{Role: schema.Assistant, ToolCalls: []schema.ToolCall{{
			Index: new(int), ID: "c1", Type: "function", Function: schema.FunctionCall{Name: tool, Arguments: args},
		}}}}), nil
	}}
}

type toolCapture struct {
	scriptedModel
	got *[]string
}

func (m toolCapture) WithTools(infos []*schema.ToolInfo) (model.ToolCallingChatModel, error) {
	for _, i := range infos {
		*m.got = append(*m.got, i.Name)
	}
	return m, nil
}

func uiBody(ui string) string {
	return `{"messages":[{"role":"user","content":"show"}],"context":{}` + ui + `}`
}

var uiCmdID = regexp.MustCompile(`event: ui_cmd\ndata: \{[^\n]*"id":"([0-9a-f]{32})"`)

// reply posts the page outcome as soon as the ui_cmd id is known.
func answerUI(t *testing.T, app *fiber.App, s *Server, applied bool, reason string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		s.ui.mu.Lock()
		var id string
		for k := range s.ui.pending {
			id = k
		}
		s.ui.mu.Unlock()
		if id != "" {
			b, _ := json.Marshal(uiOutcome{ID: id, Applied: applied, Reason: reason, Detail: "BTC 1h"})
			req := httptest.NewRequest("POST", "/ui_result", strings.NewReader(string(b)))
			req.Header.Set("Content-Type", "application/json")
			rsp, err := app.Test(req, -1)
			if err != nil || rsp.StatusCode != 200 {
				t.Errorf("ui_result: %v %v", err, rsp)
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Error("no pending ui command")
}

func newUIApp(s *Server, access Access) *fiber.App {
	app := fiber.New()
	app.Post("/", func(c *fiber.Ctx) error { return s.Chat(c, access) })
	app.Post("/ui_result", func(c *fiber.Ctx) error { return s.UIResult(c, access) })
	return app
}

func TestUICmdRoundTrip(t *testing.T) {
	reg := mcp.NewRegistry("test", "UTC")
	s := NewServer(context.Background(), &config.Config{})
	var final string
	var names []string
	m := uiModel("ui_navigate", `{"symbol":"BTC/USDT:USDT","tf":"1h"}`, nil, &final)
	s.factory = func() (model.ToolCallingChatModel, error) { return toolCapture{scriptedModel: m, got: &names}, nil }
	app := newUIApp(s, Access{Registry: reg})
	go answerUI(t, app, s, true, "")
	status, body := post(t, app, "/", uiBody(`,"ui":{"v":1,"ops":["navigate","clear"]}`), "")
	if status != 200 {
		t.Fatal(status, body)
	}
	for _, want := range []string{"event: ui_cmd", `"op":"navigate"`, `"symbol":"BTC/USDT:USDT"`, "event: tool_result", "event: done"} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in %s", want, body)
		}
	}
	if !uiCmdID.MatchString(body) {
		t.Fatalf("no ui_cmd id: %s", body)
	}
	// sharing is off: details stay in the browser
	if final != `{"applied":true}` {
		t.Fatalf("model result %s", final)
	}
	joined := strings.Join(names, ",")
	if !strings.Contains(joined, "ui_navigate") || !strings.Contains(joined, "ui_clear") || strings.Contains(joined, "ui_highlight") {
		t.Fatalf("tools by negotiated ops: %s", joined)
	}
}

func TestUICmdDegradesWithoutSession(t *testing.T) {
	reg := mcp.NewRegistry("test", "UTC")
	s := NewServer(context.Background(), &config.Config{})
	var final string
	var names []string
	m := uiModel("ui_clear", `{}`, nil, &final)
	s.factory = func() (model.ToolCallingChatModel, error) { return toolCapture{scriptedModel: m, got: &names}, nil }
	app := newUIApp(s, Access{Registry: reg})
	_, body := post(t, app, "/", uiBody(""), "")
	if strings.Contains(body, "event: ui_cmd") || !strings.Contains(final, `"reason":"no_ui_session"`) || !strings.Contains(final, `"applied":false`) {
		t.Fatalf("final %s body %s", final, body)
	}
	for _, n := range names {
		if strings.HasPrefix(n, "ui_") {
			t.Fatalf("old page must not be offered %s", n)
		}
	}
}

func TestUICmdTimeoutLiveAndArgs(t *testing.T) {
	reg := mcp.NewRegistry("test", "UTC")
	for _, test := range []struct {
		name, tool, args, want string
		live                   bool
	}{
		{"timeout", "ui_clear", `{}`, "ui_timeout", false},
		{"live watchlist", "ui_set_watchlist", `{"symbols":["BTC/USDT"]}`, "readonly_live", true},
		{"unknown key", "ui_navigate", `{"order":"buy"}`, "invalid_args", false},
		{"bad tf", "ui_navigate", `{"tf":"x1"}`, "invalid_args", false},
		{"too many", "ui_add_overlay", `{"markers":[` + strings.Repeat(`{},`, 600) + `{}]}`, "invalid_args", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := NewServer(context.Background(), &config.Config{})
			s.uiTimeout = 50 * time.Millisecond
			var final string
			s.withModel(uiModel(test.tool, test.args, nil, &final))
			app := newUIApp(s, Access{Registry: reg, Live: test.live})
			post(t, app, "/", uiBody(`,"ui":{"v":1}`), "")
			if !strings.Contains(final, test.want) || strings.Contains(final, `"applied":true`) {
				t.Fatalf("final %s", final)
			}
		})
	}
}

func TestUIResultRejectsForeignAccountAndUnknownID(t *testing.T) {
	s := NewServer(context.Background(), &config.Config{})
	id, _, ok := s.ui.register("alice")
	if !ok {
		t.Fatal("register")
	}
	app := fiber.New()
	app.Post("/", func(c *fiber.Ctx) error { return s.UIResult(c, Access{Account: "bob"}) })
	if status, _ := post(t, app, "/", `{"id":"`+id+`","applied":true}`, ""); status != 404 {
		t.Fatalf("foreign account got %d", status)
	}
	if status, _ := post(t, app, "/", `{"id":"`+strings.Repeat("0", 32)+`","applied":true}`, ""); status != 404 {
		t.Fatalf("unknown id got %d", status)
	}
	if status, _ := post(t, app, "/", `{"id":"short"}`, ""); status != 400 {
		t.Fatalf("bad id got %d", status)
	}
}

func TestModelUIResultSharing(t *testing.T) {
	s := NewServer(context.Background(), &config.Config{})
	r := uiResult(true, "", "BTC 1h")
	if got := s.modelUIResult(r); got != `{"applied":true}` {
		t.Fatal(got)
	}
	s.shareTradingData = true
	if got := s.modelUIResult(r); !strings.Contains(got, "BTC 1h") {
		t.Fatal(got)
	}
}

func TestLargeResultPaging(t *testing.T) {
	st := resultStash{}
	big := strings.Repeat("数据", maxResult) // multi-byte on purpose
	out := st.fit(big)
	if !strings.Contains(out, `"truncated":true`) || !strings.Contains(out, `"ref":"r1"`) {
		t.Fatalf("%.200s", out)
	}
	var got strings.Builder
	offset := 0
	for i := 0; i < 100; i++ {
		page, ok := st.page(`{"ref":"r1","offset":` + itoa(offset) + `,"limit":16384}`)
		if !ok {
			t.Fatal("page")
		}
		var p struct {
			Page string `json:"page"`
			Next int    `json:"next_offset"`
			Done bool   `json:"done"`
		}
		if err := json.Unmarshal([]byte(page), &p); err != nil {
			t.Fatal(err)
		}
		got.WriteString(p.Page)
		if p.Done {
			break
		}
		offset = p.Next
	}
	if got.String() != big {
		t.Fatalf("reassembled %d != %d", got.Len(), len(big))
	}
	if _, ok := st.page(`{"ref":"nope"}`); ok {
		t.Fatal("unknown ref accepted")
	}
	if small := st.fit("tiny"); small != "tiny" {
		t.Fatal(small)
	}
}

func itoa(i int) string { b, _ := json.Marshal(i); return string(b) }
