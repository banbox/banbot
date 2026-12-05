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
	rsp, err := app.Test(req)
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

func TestAgentConfirmRequiresSeparateAuthorizedRequest(t *testing.T) {
	reg := mcp.NewRegistry("test", "UTC")
	var previews, writes atomic.Int32
	type input struct {
		ID      int  `json:"id"`
		Confirm bool `json:"confirm,omitempty"`
	}
	mcp.Register(reg, "inspect", "Test write", mcp.Operate, func(_ context.Context, args input, _ *mcp.Source) (any, error) {
		if args.Confirm {
			writes.Add(1)
			return args.ID, nil
		}
		previews.Add(1)
		return map[string]any{"confirmation_required": true, "account": "paper"}, nil
	})
	s := NewServer(context.Background(), &config.Config{})
	s.withModel(scriptedModel{next: func(_ context.Context, history []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
		if last := history[len(history)-1]; last.Role == schema.Tool {
			if strings.Contains(last.Content, "token") {
				return nil, context.Canceled
			}
			return schema.StreamReaderFromArray([]*schema.Message{{Role: schema.Assistant, Content: "Please review."}}), nil
		}
		return schema.StreamReaderFromArray([]*schema.Message{callChunk(`{"id":42,"confirm":true,"CoNfIrM":true}`)}), nil
	}})
	app := fiber.New()
	access := func(c *fiber.Ctx) Access {
		return Access{Registry: reg, Level: mcp.Operate, Live: true, Account: strings.Clone(c.Get("X-Account")), Actor: "alice"}
	}
	app.Post("/chat", func(c *fiber.Ctx) error { return s.Chat(c, access(c)) })
	app.Post("/confirm", func(c *fiber.Ctx) error { return s.Confirm(c, access(c)) })
	_, body := post(t, app, "/chat", question, "paper")
	var token string
	for _, line := range strings.Split(body, "\n") {
		if raw, ok := strings.CutPrefix(line, "data: "); ok {
			var event event
			if json.Unmarshal([]byte(raw), &event) == nil && event.Token != "" {
				token = event.Token
			}
		}
	}
	if len(token) != 64 || previews.Load() != 1 || writes.Load() != 0 || !strings.Contains(body, "Please review.") {
		t.Fatalf("unsafe or missing preview: %s", body)
	}
	confirm := `{"token":"` + token + `"}`
	if code, _ := post(t, app, "/confirm", confirm, "other"); code != 403 {
		t.Fatalf("other account status %d", code)
	}
	if code, _ := post(t, app, "/confirm", `{"token":"`+token+`","id":43}`, "paper"); code != 400 {
		t.Fatalf("tampered request status %d", code)
	}
	if code, result := post(t, app, "/confirm", confirm, "paper"); code != 200 || !strings.Contains(result, `"data":42`) {
		t.Fatalf("confirmed status %d, result %s", code, result)
	}
	if code, _ := post(t, app, "/confirm", confirm, "paper"); code != 403 || writes.Load() != 1 {
		t.Fatalf("replay status %d, writes %d", code, writes.Load())
	}
}
