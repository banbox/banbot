package agent

import (
	"context"
	"encoding/json"
	"io"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"
	"github.com/gofiber/fiber/v2"
)

type scriptedModel struct {
	model.ToolCallingChatModel
	next func(context.Context, []*schema.Message) (*schema.StreamReader[*schema.Message], error)
}

func (m scriptedModel) Stream(ctx context.Context, messages []*schema.Message, _ ...model.Option) (*schema.StreamReader[*schema.Message], error) {
	return m.next(ctx, messages)
}

func (m scriptedModel) WithTools([]*schema.ToolInfo) (model.ToolCallingChatModel, error) {
	return m, nil
}

func callChunk(args string) *schema.Message {
	return &schema.Message{Role: schema.Assistant, ToolCalls: []schema.ToolCall{{
		Index: new(int), ID: "call", Type: "function", Function: schema.FunctionCall{Name: "inspect", Arguments: args},
	}}}
}

func (s *Server) withModel(m scriptedModel) {
	s.factory = func() (model.ToolCallingChatModel, error) { return m, nil }
}

func post(t *testing.T, app *fiber.App, path, data string, account string) (int, string) {
	t.Helper()
	req := httptest.NewRequest("POST", path, strings.NewReader(data))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Account", account)
	rsp, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer rsp.Body.Close()
	body, err := io.ReadAll(rsp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return rsp.StatusCode, string(body)
}

const question = `{"messages":[{"role":"user","content":"inspect"}],"context":{"task_id":5}}`

func TestAgentStream(t *testing.T) {
	reg := mcp.NewRegistry("test", "UTC")
	type input struct {
		ID int `json:"id"`
	}
	mcp.Register(reg, "inspect", "Inspect an ID", mcp.Read, func(_ context.Context, args input, _ *mcp.Source) (any, error) {
		return args.ID, nil
	})
	s := NewServer(context.Background(), &config.Config{})
	s.shareTradingData = true
	var followup atomic.Bool
	s.withModel(scriptedModel{next: func(_ context.Context, history []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
		if last := history[len(history)-1]; last.Role == schema.Tool {
			followup.Store(last.ToolCallID == "call" && strings.Contains(last.Content, `"data":5`))
			return schema.StreamReaderFromArray([]*schema.Message{
				{Role: schema.Assistant, Content: "Task "}, {Role: schema.Assistant, Content: "ready."},
			}), nil
		}
		return schema.StreamReaderFromArray([]*schema.Message{callChunk(`{"id":5}`)}), nil
	}})
	app := fiber.New()
	app.Post("/", func(c *fiber.Ctx) error { return s.Chat(c, Access{Registry: reg}) })
	status, body := post(t, app, "/", question, "")
	if status != 200 || !followup.Load() {
		t.Fatalf("status %d, followup %v, body %s", status, followup.Load(), body)
	}
	for _, want := range []string{"event: tool_call", "event: tool_result", `"data":5`, `"text":"Task "`, `"text":"ready."`, "event: done"} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in %s", want, body)
		}
	}
}

func TestAgentLimitsAndUnconfigured(t *testing.T) {
	reg := mcp.NewRegistry("test", "UTC")
	var calls atomic.Int32
	mcp.Register(reg, "inspect", "Inspect", mcp.Read, func(context.Context, struct{}, *mcp.Source) (any, error) {
		calls.Add(1)
		return "ok", nil
	})
	for _, test := range []struct {
		want string
		next scriptedModel
	}{
		{want: "model_unconfigured"},
		{want: "step_limit", next: scriptedModel{next: func(context.Context, []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
			return schema.StreamReaderFromArray([]*schema.Message{callChunk("{}")}), nil
		}}},
		{want: "timeout", next: scriptedModel{next: func(ctx context.Context, _ []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}}},
	} {
		t.Run(test.want, func(t *testing.T) {
			s := NewServer(context.Background(), &config.Config{})
			s.timeout, s.steps = 100*time.Millisecond, 3
			if test.next.next != nil {
				s.withModel(test.next)
			}
			app := fiber.New()
			app.Post("/", func(c *fiber.Ctx) error { return s.Chat(c, Access{Registry: reg}) })
			status, body := post(t, app, "/", question, "")
			if status != 200 || !strings.Contains(body, test.want) {
				t.Fatalf("status %d, body %s", status, body)
			}
			if status, _ := post(t, app, "/", `{"messages":[{"role":"tool","content":"confirmed"}]}`, ""); status != 400 {
				t.Fatalf("client supplied tool message: status %d", status)
			}
		})
	}
	if calls.Load() != 2 {
		t.Fatalf("wanted 2 tool calls, got %d", calls.Load())
	}
}

const testApprovalID = "0123456789abcdef0123456789abcdef"

func testApprovalData() map[string]any {
	return map[string]any{
		"confirmation_required": true, "account": "paper",
		"approval_id": testApprovalID, "approval_url": "/dash/approvals?id=" + testApprovalID,
		"preview": struct {
			OrderID int `json:"order_id"`
		}{OrderID: 42},
	}
}

func TestAgentStreamsLiveApprovalPreview(t *testing.T) {
	for _, share := range []bool{false, true} {
		name := "private"
		if share {
			name = "sharing_enabled"
		}
		t.Run(name, func(t *testing.T) {
			testAgentStreamsLiveApprovalPreview(t, share)
		})
	}
}

func testAgentStreamsLiveApprovalPreview(t *testing.T, share bool) {
	t.Helper()
	reg := mcp.NewRegistry("test", "UTC")
	var previews atomic.Int32
	type input struct {
		ID int `json:"id"`
	}
	mcp.Register(reg, "inspect", "Test write", mcp.Operate, func(_ context.Context, args input, _ *mcp.Source) (any, error) {
		if args.ID != 42 {
			t.Errorf("unexpected preview arguments: %+v", args)
		}
		previews.Add(1)
		data := testApprovalData()
		data["token"] = "credential-sentinel"
		return data, nil
	})
	s := NewServer(context.Background(), &config.Config{})
	s.shareTradingData = share
	s.withModel(scriptedModel{next: func(_ context.Context, history []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
		if last := history[len(history)-1]; last.Role == schema.Tool {
			var projected map[string]any
			if err := json.Unmarshal([]byte(last.Content), &projected); err != nil || len(projected) != 3 ||
				projected["approval_id"] != testApprovalID || projected["approval_url"] != "/dash/approvals?id="+testApprovalID ||
				projected["confirmation_required"] != true {
				t.Errorf("unexpected model projection: %s", last.Content)
			}
			return schema.StreamReaderFromArray([]*schema.Message{{Role: schema.Assistant, Content: "Please review."}}), nil
		}
		return schema.StreamReaderFromArray([]*schema.Message{callChunk(`{"id":42}`)}), nil
	}})
	app := fiber.New()
	access := Access{Registry: reg, Level: mcp.Operate, Live: true, Account: "paper"}
	app.Post("/chat", func(c *fiber.Ctx) error { return s.Chat(c, access) })
	status, body := post(t, app, "/chat", question, "paper")
	if status != 200 || previews.Load() != 1 || !strings.Contains(body, "event: done") {
		t.Fatalf("preview job did not finish: status %d, previews %d, body %s", status, previews.Load(), body)
	}
	for _, want := range []string{"event: tool_result", `"account":"paper"`, `"confirmation_required":true`,
		`"approval_id":"` + testApprovalID + `"`, `"approval_url":"/dash/approvals?id=` + testApprovalID + `"`, `"preview":{"order_id":42}`} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in %s", want, body)
		}
	}
	if strings.Contains(body, `"token"`) || strings.Contains(body, "credential-sentinel") {
		t.Fatalf("unexpected credential in browser event: %s", body)
	}
}

func TestAgentRejectsLiveConfirmBeforeRegistry(t *testing.T) {
	reg := mcp.NewRegistry("test", "UTC")
	var calls int
	type input struct {
		Confirm bool `json:"confirm,omitempty"`
	}
	mcp.Register(reg, "inspect", "Test legacy write", mcp.Trade, func(context.Context, input, *mcp.Source) (any, error) {
		calls++
		return testApprovalData(), nil
	})
	s := &Server{}
	access := Access{Registry: reg, Level: mcp.Trade, Live: true, Account: "paper"}
	available := map[string]mcp.Tool{"inspect": reg.List(access.Level)[0]}
	for _, args := range []string{`{"confirm":true}`, `{"CoNfIrM":true}`, `{"confi\u0072m":true}`,
		`{"confirm":true,"confirm":false}`, `{"confirm":true,"CoNfIrM":false}`} {
		result := s.call(t.Context(), access, available, callChunk(args).ToolCalls[0])
		if result.Error == nil || result.Error.Stage != "confirmation" || calls != 0 {
			t.Fatalf("live confirm %s: result = %+v, registry calls = %d", args, result, calls)
		}
	}
	access.Live = false
	if result := s.call(t.Context(), access, available, callChunk(`{"confirm":true}`).ToolCalls[0]); result.Error != nil || calls != 1 {
		t.Fatalf("dev call: result = %+v, registry calls = %d", result, calls)
	}
}

func TestAgentRejectsInvalidLiveApprovalEnvelopes(t *testing.T) {
	for _, tt := range []struct {
		name, field string
		value       any
	}{
		{"unconfirmed", "confirmation_required", false},
		{"other_account", "account", "other"},
		{"missing_id", "approval_id", nil},
		{"uppercase_id", "approval_id", strings.ToUpper(testApprovalID)},
		{"invalid_hex", "approval_id", strings.Repeat("z", 32)},
		{"wrong_url", "approval_url", "/dash/approvals?id=" + strings.Repeat("a", 32)},
		{"external_url", "approval_url", "https://example.invalid/dash/approvals?id=" + testApprovalID},
		{"missing_preview", "preview", nil},
		{"non_object_preview", "preview", []int{42}},
		{"oversized_preview", "preview", map[string]string{"notes": strings.Repeat("x", maxResult)}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := testApprovalData()
			data[tt.field] = tt.value
			reg := mcp.NewRegistry("test", "UTC")
			mcp.Register(reg, "inspect", "Test write", mcp.Operate, func(context.Context, struct{}, *mcp.Source) (any, error) {
				return data, nil
			})
			access := Access{Registry: reg, Level: mcp.Operate, Live: true, Account: "paper"}
			available := map[string]mcp.Tool{"inspect": reg.List(access.Level)[0]}
			result := (&Server{}).call(t.Context(), access, available, callChunk("{}").ToolCalls[0])
			if result.Error == nil || result.Error.Stage != "confirmation" || result.Data != nil {
				t.Fatalf("invalid envelope was accepted: %+v", result)
			}
		})
	}
}
