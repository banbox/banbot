package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/agent/session"
	"github.com/banbox/banbot/web/mcp"
	"github.com/cloudwego/eino/schema"
	"github.com/gofiber/fiber/v2"
)

func say(chunks ...string) *schema.StreamReader[*schema.Message] {
	var out []*schema.Message
	for _, c := range chunks {
		out = append(out, &schema.Message{Role: schema.Assistant, Content: c})
	}
	return schema.StreamReaderFromArray(out)
}

func sessionModel(next func(context.Context, []*schema.Message) (*schema.StreamReader[*schema.Message], error)) scriptedModel {
	return scriptedModel{next: next}
}

// sessionApp mounts the routes with the account taken from X-Account and the login from X-User.
func sessionApp(s *Server, reg *mcp.Registry) *fiber.App {
	app := fiber.New()
	s.Mount(app, Routes{With: func(h func(*fiber.Ctx, Access) error) fiber.Handler {
		return func(c *fiber.Ctx) error {
			return h(c, Access{Registry: reg, Account: strings.Clone(c.Get("X-Account")), User: strings.Clone(c.Get("X-User"))})
		}
	}, Endpoint: func(Access) MCPSettings { return MCPSettings{} }})
	return app
}

func send(t *testing.T, app *fiber.App, method, path, body, account, user string) (int, string) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Account", account)
	req.Header.Set("X-User", user)
	rsp, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer rsp.Body.Close()
	raw, err := io.ReadAll(rsp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return rsp.StatusCode, string(raw)
}

type frame struct {
	kind string
	data event
}

func frames(t *testing.T, body string) []frame {
	t.Helper()
	var out []frame
	for _, block := range strings.Split(body, "\n\n") {
		var f frame
		for _, line := range strings.Split(block, "\n") {
			if v, ok := strings.CutPrefix(line, "event: "); ok {
				f.kind = v
			}
			if v, ok := strings.CutPrefix(line, "data: "); ok {
				if err := json.Unmarshal([]byte(v), &f.data); err != nil {
					t.Fatal(err)
				}
			}
		}
		if f.kind != "" {
			out = append(out, f)
		}
	}
	return out
}

func find(list []frame, kind string) (event, bool) {
	for _, f := range list {
		if f.kind == kind {
			return f.data, true
		}
	}
	return event{}, false
}

func startChat(t *testing.T, app *fiber.App, extra, question, account, user string) (string, []frame) {
	t.Helper()
	status, body := send(t, app, "POST", "/agent/chat",
		fmt.Sprintf(`{"messages":[{"role":"user","content":%q}],"context":{},%s}`, question, extra), account, user)
	if status != 200 {
		t.Fatalf("chat: %d %s", status, body)
	}
	list := frames(t, body)
	head, ok := find(list, "session")
	if !ok {
		t.Fatalf("no session event: %s", body)
	}
	return head.SessionID, list
}

func newSessionServer(t *testing.T, dir string, chat scriptedModel, cfg *config.Config, bg Background) *Server {
	t.Helper()
	if cfg == nil {
		cfg = &config.Config{}
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := NewServer(ctx, cfg)
	s.withModel(chat)
	s.pollEvery = 10 * time.Millisecond
	s.EnableSessions(dir, bg)
	t.Cleanup(func() { s.Close(); cancel() })
	return s
}

func TestSessionsSurviveRestartAndStayWithTheirOwner(t *testing.T) {
	dir := t.TempDir()
	var seen []string
	chat := sessionModel(func(_ context.Context, history []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
		seen = nil
		for _, m := range history[1:] {
			seen = append(seen, string(m.Role)+":"+m.Content)
		}
		return say("answer ", "one"), nil
	})
	reg := mcp.NewRegistry("test", "UTC")
	s := newSessionServer(t, dir, chat, nil, Background{})
	id, list := startChat(t, sessionApp(s, reg), `"new_session":true`, "first", "acc", "amy")
	if _, ok := find(list, "done"); !ok {
		t.Fatalf("no done: %+v", list)
	}
	if receipt, ok := find(list, "sources"); !ok || len(receipt.Sources) != 0 {
		t.Fatalf("receipt of a turn without tools: %+v %v", receipt, ok)
	}
	s.Close()

	s = newSessionServer(t, dir, chat, nil, Background{})
	app := sessionApp(s, reg)
	status, body := send(t, app, "GET", "/agent/events?session_id="+id, "", "acc", "amy")
	if status != 200 || !strings.Contains(body, "answer one") || !strings.Contains(body, `"text":"first"`) {
		t.Fatalf("after restart: %d %s", status, body)
	}
	startChat(t, app, `"session_id":"`+id+`"`, "second", "acc", "amy")
	if want := []string{"user:first", "assistant:answer one", "user:second"}; !slices.Equal(seen, want) {
		t.Fatalf("history = %q", seen)
	}

	// Another account, and another login of the same account, can neither read nor change it.
	for _, other := range [][2]string{{"other", "amy"}, {"acc", "bob"}, {"", ""}} {
		account, user := other[0], other[1]
		for _, req := range [][3]string{
			{"GET", "/agent/events?session_id=" + id, ""},
			{"POST", "/agent/sessions/update", `{"session_id":"` + id + `","follow_tasks":true}`},
			{"POST", "/agent/sessions/delete", `{"session_id":"` + id + `"}`},
			{"POST", "/agent/cancel", `{"session_id":"` + id + `"}`},
			{"POST", "/agent/chat", `{"messages":[{"role":"user","content":"hi"}],"context":{},"session_id":"` + id + `"}`},
		} {
			if status, body := send(t, app, req[0], req[1], req[2], account, user); status != 404 || strings.Contains(body, "answer one") {
				t.Fatalf("%s %s as %s/%s: %d %s", req[0], req[1], account, user, status, body)
			}
		}
		if _, body := send(t, app, "GET", "/agent/sessions", "", account, user); strings.Contains(body, id) {
			t.Fatalf("listed to %s/%s: %s", account, user, body)
		}
	}
	if _, body := send(t, app, "GET", "/agent/sessions", "", "acc", "amy"); !strings.Contains(body, id) {
		t.Fatalf("list: %s", body)
	}
	if status, body := send(t, app, "POST", "/agent/sessions/delete", `{"session_id":"`+id+`"}`, "acc", "amy"); status != 200 {
		t.Fatalf("delete: %d %s", status, body)
	}
	if status, _ := send(t, app, "GET", "/agent/events?session_id="+id, "", "acc", "amy"); status != 404 {
		t.Fatalf("deleted session still readable: %d", status)
	}
}

func TestRunContinuesAfterDisconnectAndResumesByNumber(t *testing.T) {
	release := make(chan struct{})
	reg := mcp.NewRegistry("test", "UTC")
	mcp.Register(reg, "inspect", "Inspect", mcp.Read, func(context.Context, struct{}, *mcp.Source) (any, error) {
		<-release
		return "ok", nil
	})
	chat := sessionModel(func(_ context.Context, history []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
		if history[len(history)-1].Role == schema.Tool {
			return say("finished"), nil
		}
		return schema.StreamReaderFromArray([]*schema.Message{{Role: schema.Assistant, Content: "looking"}, callChunk("{}")}), nil
	})
	s := newSessionServer(t, t.TempDir(), chat, nil, Background{})
	app := sessionApp(s, reg)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = app.Listener(ln) }()
	t.Cleanup(func() { _ = app.Shutdown() })

	rsp, err := http.Post("http://"+ln.Addr().String()+"/agent/chat", "application/json",
		strings.NewReader(`{"messages":[{"role":"user","content":"go"}],"context":{},"new_session":true}`))
	if err != nil {
		t.Fatal(err)
	}
	var first strings.Builder
	scan := bufio.NewScanner(rsp.Body)
	for scan.Scan() {
		first.WriteString(scan.Text() + "\n")
		if strings.Contains(first.String(), "event: tool_call") && scan.Text() == "" {
			break
		}
	}
	_ = rsp.Body.Close() // the browser leaves in the middle of the run
	got := frames(t, first.String())
	head, _ := find(got, "session")
	var seqs []int64
	for _, f := range got {
		if f.kind != "session" && f.data.Seq > 0 {
			seqs = append(seqs, f.data.Seq)
		}
	}
	if len(seqs) == 0 {
		t.Fatalf("nothing received: %s", first.String())
	}
	last := seqs[len(seqs)-1]
	if _, running := send(t, app, "GET", "/agent/sessions", "", "", ""); !strings.Contains(running, `"running":true`) {
		t.Fatalf("run stopped with the request: %s", running)
	}
	go func() {
		time.Sleep(50 * time.Millisecond)
		close(release)
	}()
	status, body := send(t, app, "GET", fmt.Sprintf("/agent/events?session_id=%s&after=%d", head.SessionID, last), "", "", "")
	if status != 200 {
		t.Fatal(status, body)
	}
	rest := frames(t, body)
	for _, f := range rest {
		if f.data.Seq > 0 && f.kind != "idle" {
			seqs = append(seqs, f.data.Seq)
		}
	}
	if _, ok := find(rest, "done"); !ok || !strings.Contains(body, "finished") {
		t.Fatalf("resume: %s", body)
	}
	// Sequence 1 is the question, which the first stream announces instead of repeating it.
	for i, seq := range seqs {
		if seq != int64(i+2) {
			t.Fatalf("events repeated or missing: %v", seqs)
		}
	}
	// A reader that starts after the run gets the same numbers from the saved log.
	_, saved := send(t, app, "GET", "/agent/events?session_id="+head.SessionID+"&after=1", "", "", "")
	var n int64 = 1
	for _, f := range frames(t, saved) {
		if f.kind != "idle" {
			n++
			if f.data.Seq != n {
				t.Fatalf("saved log: %s", saved)
			}
		}
	}
	if n != seqs[len(seqs)-1] {
		t.Fatalf("saved %d events, live %d", n, seqs[len(seqs)-1])
	}
}

func TestCancelStopsABackgroundRun(t *testing.T) {
	chat := sessionModel(func(ctx context.Context, _ []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	s := newSessionServer(t, t.TempDir(), chat, nil, Background{})
	app := sessionApp(s, mcp.NewRegistry("test", "UTC"))
	done := make(chan string, 1)
	go func() {
		_, body := send(t, app, "POST", "/agent/chat", `{"messages":[{"role":"user","content":"go"}],"context":{},"new_session":true}`, "", "")
		done <- body
	}()
	var id string
	for deadline := time.Now().Add(5 * time.Second); id == ""; time.Sleep(5 * time.Millisecond) {
		s.hub.mu.Lock()
		for key := range s.hub.runs {
			id = key
		}
		s.hub.mu.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("run did not start")
		}
	}
	if status, body := send(t, app, "POST", "/agent/cancel", `{"session_id":"`+id+`"}`, "", ""); status != 200 {
		t.Fatal(status, body)
	}
	select {
	case body := <-done:
		if !strings.Contains(body, `"code":"cancelled"`) {
			t.Fatal(body)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancel did not stop the run")
	}
}

func TestSavedResultsFollowTheSharingSwitches(t *testing.T) {
	reg := mcp.NewRegistry("test", "UTC")
	mcp.Register(reg, "get_balance", "Balance", mcp.Read, func(context.Context, struct{}, *mcp.Source) (any, error) {
		return map[string]any{"secret_balance": 1234.5}, nil
	})
	mcp.Register(reg, "get_strategy_source", "Source", mcp.Read, func(context.Context, struct{}, *mcp.Source) (any, error) {
		return map[string]any{"content": "package secretstrategy"}, nil
	})
	for _, test := range []struct {
		trading, source bool
	}{{false, false}, {true, false}, {false, true}, {true, true}} {
		t.Run(fmt.Sprint(test.trading, test.source), func(t *testing.T) {
			var model strings.Builder
			chat := sessionModel(func(_ context.Context, history []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
				if history[len(history)-1].Role == schema.Tool {
					for _, m := range history {
						if m.Role == schema.Tool {
							model.WriteString(m.Content)
						}
					}
					return say("The balance is 1234.5 and the drawdown 77.25%."), nil
				}
				a, b := 0, 1
				return schema.StreamReaderFromArray([]*schema.Message{{Role: schema.Assistant, ToolCalls: []schema.ToolCall{
					{Index: &a, ID: "a", Type: "function", Function: schema.FunctionCall{Name: "get_balance", Arguments: "{}"}},
					{Index: &b, ID: "b", Type: "function", Function: schema.FunctionCall{Name: "get_strategy_source", Arguments: "{}"}},
				}}}), nil
			})
			cfg := &config.Config{LLMModels: map[string]*config.LLMModelConfig{"m": {APIKey: "key",
				AgentShareTradingData: test.trading, AgentShareStrategySource: test.source}}}
			s := newSessionServer(t, t.TempDir(), chat, cfg, Background{})
			id, list := startChat(t, sessionApp(s, reg), `"new_session":true`, "check", "", "")
			saved, err := s.openStore().Events(t.Context(), session.Owner{}, id, 0)
			if err != nil {
				t.Fatal(err)
			}
			var log strings.Builder
			var results []string
			for _, e := range saved {
				if e.Type == "tool_result" {
					results = append(results, string(e.Data))
				}
				if e.Type != "text" {
					log.Write(e.Data)
				}
			}
			if len(results) != 2 {
				t.Fatal(results)
			}
			for _, check := range []struct {
				text string
				want bool
			}{{"secret_balance", test.trading}, {"secretstrategy", test.source}} {
				if got := strings.Contains(model.String(), check.text); got != check.want {
					t.Fatalf("model got %s: %v", check.text, got)
				}
				if got := strings.Contains(log.String(), check.text); got != check.want {
					t.Fatalf("saved %s: %v in %s", check.text, got, log.String())
				}
			}
			receipt, _ := find(list, "sources")
			if len(receipt.Sources) != 2 || (receipt.Sources[0].Note == "withheld") == test.trading ||
				(receipt.Sources[1].Note == "withheld") == test.source {
				t.Fatalf("receipt: %+v", receipt)
			}
			// 77.25% is in no tool result; 1234.5 is traced only when the model saw it.
			marks := 1
			if !test.trading {
				marks = 2
			}
			if len(receipt.Marks) != 1 || len(receipt.Marks[0].Marks) != marks {
				t.Fatalf("marks: %+v", receipt.Marks)
			}
		})
	}
}

func TestSharingPolicyAndModelSelection(t *testing.T) {
	cfg := &config.Config{LLMModels: map[string]*config.LLMModelConfig{
		"a-claude": {APIType: "anthropic", AgentShareTradingData: true},
		"b-chat":   {APIKey: "key", AgentShareTradingData: true},
		"c-local":  {BaseURL: "http://127.0.0.1:11434/v1"},
	}}
	s := NewServer(context.Background(), cfg)
	if s.defaultName != "b-chat" || !s.shareTradingData || s.others["c-local"] == nil {
		t.Fatalf("default = %q, others = %v", s.defaultName, s.others)
	}
	if _, code := s.pick("a-claude"); code != "model_unsupported" {
		t.Fatal(code)
	}
	if _, code := s.pick("nope"); code != "model_unknown" {
		t.Fatal(code)
	}
	if entry, code := s.pick("c-local"); code != "" || entry.policy.trading || entry.policy.source {
		t.Fatal(entry, code)
	}
	app := sessionApp(s, mcp.NewRegistry("test", "UTC"))
	_, body := send(t, app, "GET", "/agent/status", "", "", "")
	if !strings.Contains(body, `"name":"a-claude"`) || !strings.Contains(body, "anthropic_chat_unsupported") {
		t.Fatal(body)
	}
	_, body = send(t, app, "POST", "/agent/chat", `{"messages":[{"role":"user","content":"x"}],"context":{},"model":"a-claude"}`, "", "")
	if !strings.Contains(body, "model_unsupported") {
		t.Fatal(body)
	}
	only := NewServer(context.Background(), &config.Config{LLMModels: map[string]*config.LLMModelConfig{"claude": {APIType: "anthropic"}}})
	_, body = send(t, sessionApp(only, mcp.NewRegistry("test", "UTC")), "GET", "/agent/status", "", "", "")
	if !strings.Contains(body, `"status":"model_unsupported"`) {
		t.Fatal(body)
	}

	// A conversation that has sent trading data cannot continue with a model that does not get it.
	chat := sessionModel(func(context.Context, []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
		return say("ok"), nil
	})
	shared := newSessionServer(t, t.TempDir(), chat, cfg, Background{})
	sapp := sessionApp(shared, mcp.NewRegistry("test", "UTC"))
	id, _ := startChat(t, sapp, `"new_session":true`, "hi", "", "")
	status, _ := send(t, sapp, "POST", "/agent/chat", `{"messages":[{"role":"user","content":"x"}],"context":{},"model":"c-local","session_id":"`+id+`"}`, "", "")
	if status != 409 {
		t.Fatal(status)
	}
	status, _ = send(t, sapp, "POST", "/agent/chat", `{"messages":[{"role":"user","content":"x"}],"context":{},"share_strategy_source":true}`, "", "")
	if status != 409 {
		t.Fatal(status)
	}
}

func TestDailyCheckRunsOnceAndReadOnly(t *testing.T) {
	reg := mcp.NewRegistry("test", "UTC")
	wrote := false
	mcp.Register(reg, "inspect", "Write", mcp.Trade, func(context.Context, struct{}, *mcp.Source) (any, error) {
		wrote = true
		return "written", nil
	})
	chat := sessionModel(func(_ context.Context, history []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
		if history[len(history)-1].Role == schema.Tool {
			return say("checked"), nil
		}
		if strings.HasPrefix(history[len(history)-1].Content, "Daily") {
			return schema.StreamReaderFromArray([]*schema.Message{callChunk("{}")}), nil
		}
		return say("ok"), nil
	})
	allowed := true
	s := newSessionServer(t, t.TempDir(), chat, nil, Background{Access: func(account, user string) (Access, bool) {
		return Access{Registry: reg, Level: mcp.Trade, Account: account, User: user}, allowed
	}})
	app := sessionApp(s, reg)
	id, _ := startChat(t, app, `"new_session":true,"daily_check":true`, "hi", "", "")
	st := s.openStore()
	daily := func() []string {
		t.Helper()
		sess, err := st.Get(t.Context(), session.Owner{}, id)
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := st.ClaimDaily(t.Context(), id, sess.LastDailyMS, 1); err != nil || !ok {
			t.Fatal(ok, err)
		}
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			events, err := st.Events(t.Context(), session.Owner{}, id, sess.LastSeq)
			if err != nil {
				t.Fatal(err)
			}
			var kinds []string
			for _, e := range events {
				kinds = append(kinds, e.Type)
				if e.Type == "done" || e.Type == "notice" {
					time.Sleep(50 * time.Millisecond) // no second run within the day
					if now, err := st.Get(t.Context(), session.Owner{}, id); err != nil || now.LastSeq != e.Seq {
						t.Fatal("daily check ran twice", now.LastSeq, e.Seq, err)
					}
					return kinds
				}
			}
			if time.Now().After(deadline) {
				t.Fatal("no daily check", kinds)
			}
		}
	}
	if kinds := daily(); !slices.Contains(kinds, "tool_result") || wrote {
		t.Fatal(kinds, wrote)
	}
	// A login that lost its access gets a note instead of a run.
	allowed = false
	if kinds := daily(); !slices.Equal(kinds, []string{"notice"}) {
		t.Fatal(kinds)
	}
}

func TestSubmittedTaskIsReportedWhenItFinishes(t *testing.T) {
	// "task" leaves the conversation's switch off and turns the follow-up on for the one submitted task.
	for _, mode := range []string{"conversation", "off", "task"} {
		t.Run(mode, func(t *testing.T) {
			follow := mode != "off"
			whole := mode == "conversation"
			var status atomic.Int64
			status.Store(ormu.BtStatusRunning)
			reg := mcp.NewRegistry("test", "UTC")
			mcp.Register(reg, "submit_backtest", "Submit", mcp.Run, func(_ context.Context, _ struct{}, source *mcp.Source) (any, error) {
				id := int64(42)
				source.TaskID = &id
				return map[string]any{"status": 1}, nil
			})
			chat := sessionModel(func(_ context.Context, history []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
				last := history[len(history)-1]
				switch {
				case last.Role == schema.Tool:
					return say("queued"), nil
				case strings.HasPrefix(last.Content, "Task 42"):
					return say("conclusion of task 42"), nil
				}
				return schema.StreamReaderFromArray([]*schema.Message{{Role: schema.Assistant, ToolCalls: []schema.ToolCall{{
					Index: new(int), ID: "s", Type: "function", Function: schema.FunctionCall{Name: "submit_backtest", Arguments: "{}"}}}}}), nil
			})
			s := newSessionServer(t, t.TempDir(), chat, nil, Background{
				Access: func(string, string) (Access, bool) { return Access{Registry: reg, Level: mcp.Trade}, true },
				Task: func(context.Context, int64) (*ormu.Task, error) {
					return &ormu.Task{ID: 42, Mode: "backtest", Status: status.Load()}, nil
				},
			})
			app := sessionApp(s, reg)
			// sessionApp passes level Read; the submission itself needs the run level.
			access := Access{Registry: reg, Level: mcp.Run}
			st := s.openStore()
			sess, err := st.Create(t.Context(), session.Owner{}, "bt", "")
			if err != nil {
				t.Fatal(err)
			}
			if err := st.Settings(t.Context(), sess.Owner, sess.ID, &whole, nil); err != nil {
				t.Fatal(err)
			}
			entry, _ := s.pick("")
			if _, _, code := s.start(access, sess, entry, opening{text: "backtest it"}); code != "" {
				t.Fatal(code)
			}
			for deadline := time.Now().Add(5 * time.Second); s.activeRun(sess.ID) != nil; time.Sleep(5 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("run did not end")
				}
			}
			if now, _ := st.Get(t.Context(), sess.Owner, sess.ID); now.PendingTasks != 1 {
				t.Fatal("task not watched", now.PendingTasks)
			}
			pending := func(followed bool) {
				t.Helper()
				_, list := send(t, app, "GET", "/agent/sessions", "", "", "")
				if want := fmt.Sprintf(`"tasks":[{"task_id":42,"follow":%t}]`, followed); !strings.Contains(list, want) {
					t.Fatalf("want %s in %s", want, list)
				}
			}
			pending(false)
			if mode == "task" {
				update := func(task string) (int, string) {
					return send(t, app, "POST", "/agent/sessions/update", `{"session_id":"`+sess.ID+`","follow_task_id":`+task+`}`, "", "")
				}
				if code, body := update("7"); code != http.StatusNotFound {
					t.Fatal("unknown task", code, body)
				}
				if code, body := update("42"); code != http.StatusOK {
					t.Fatal(code, body)
				}
				pending(true)
			}
			status.Store(ormu.BtStatusDone)
			var body string
			for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
				now, _ := st.Get(t.Context(), sess.Owner, sess.ID)
				_, body = send(t, app, "GET", "/agent/events?session_id="+sess.ID, "", "", "")
				reported := strings.Contains(body, "conclusion of task 42") && strings.Count(body, "event: done") == 2
				if now.PendingTasks == 0 && s.activeRun(sess.ID) == nil && reported == follow {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal(now.PendingTasks, body)
				}
			}
			time.Sleep(50 * time.Millisecond)
			_, again := send(t, app, "GET", "/agent/events?session_id="+sess.ID, "", "", "")
			if strings.Count(again, `"kind":"followup"`) != map[bool]int{true: 1}[follow] {
				t.Fatal(again)
			}
		})
	}
}

// The client leaves while a write is running: that write completes, no further one starts, reads go on, and
// coming back runs nothing that was refused.
func TestWritesStopWhenTheClientLeaves(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var writes, reads atomic.Int32
	reg := mcp.NewRegistry("test", "UTC")
	mcp.RegisterExposed(reg, "save", "Save", mcp.Edit, mcp.ExposeLocal, func(context.Context, struct{}, *mcp.Source) (any, error) {
		if writes.Add(1) == 1 {
			close(started)
			<-release
		}
		return "saved", nil
	})
	mcp.RegisterExposed(reg, "inspect", "Inspect", mcp.Read, mcp.ExposeLocal, func(context.Context, struct{}, *mcp.Source) (any, error) {
		reads.Add(1)
		return "ok", nil
	})
	plan := []string{"save", "save", "inspect"}
	chat := sessionModel(func(_ context.Context, history []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
		n := 0
		for _, m := range history {
			if m.Role == schema.Tool {
				n++
			}
		}
		if n == len(plan) {
			return say("finished"), nil
		}
		return schema.StreamReaderFromArray([]*schema.Message{{Role: schema.Assistant, ToolCalls: []schema.ToolCall{{
			ID: fmt.Sprint("c", n), Type: "function", Function: schema.FunctionCall{Name: plan[n], Arguments: "{}"}}}}}), nil
	})
	s := newSessionServer(t, t.TempDir(), chat, nil, Background{})
	app := fiber.New()
	s.Mount(app, Routes{With: func(h func(*fiber.Ctx, Access) error) fiber.Handler {
		return func(c *fiber.Ctx) error { return h(c, Access{Registry: reg, Level: mcp.Edit}) }
	}, Endpoint: func(Access) MCPSettings { return MCPSettings{} }})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = app.Listener(ln) }()
	t.Cleanup(func() { _ = app.Shutdown() })

	rsp, err := http.Post("http://"+ln.Addr().String()+"/agent/chat", "application/json",
		strings.NewReader(`{"messages":[{"role":"user","content":"go"}],"context":{},"new_session":true}`))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started: // the first write runs while the client is attached
	case <-time.After(10 * time.Second):
		t.Fatal("the attached run did not write")
	}
	var id string
	s.hub.mu.Lock()
	for key := range s.hub.runs {
		id = key
	}
	s.hub.mu.Unlock()
	run := s.activeRun(id)
	if !run.attended() {
		t.Fatal("attached run counted as unattended")
	}
	_ = rsp.Body.Close()
	for deadline := time.Now().Add(10 * time.Second); run.attended(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("disconnect not noticed")
		}
	}
	close(release)
	_, body := send(t, app, "GET", "/agent/events?session_id="+id, "", "", "")
	if writes.Load() != 1 || reads.Load() != 1 {
		t.Fatalf("writes %d, reads %d: %s", writes.Load(), reads.Load(), body)
	}
	var results []string
	for _, block := range strings.Split(body, "\n\n") {
		if strings.Contains(block, "event: tool_result") {
			results = append(results, block)
		}
	}
	if len(results) != 3 || !strings.Contains(results[0], "saved") || !strings.Contains(results[1], "needs you present") {
		t.Fatalf("results: %v", results)
	}
	if e, ok := find(frames(t, body), "paused"); !ok || e.Name != "save" {
		t.Fatalf("pause not recorded: %s", body)
	}
	if _, ok := find(frames(t, body), "done"); !ok || writes.Load() != 1 {
		t.Fatalf("after coming back: writes %d: %s", writes.Load(), body)
	}
}
