package agent_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/web/agent"
	"github.com/banbox/banbot/web/dev"
	"github.com/banbox/banbot/web/live/gwlink"
	"github.com/banbox/banbot/web/mcp"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"
)

// writer calls every given tool in its first reply and records what the model was offered and told.
type writer struct {
	model.ToolCallingChatModel
	names []string
	// hold delays the first reply until it is closed.
	hold chan struct{}

	mu      sync.Mutex
	offered []string
	results []string
}

func (w *writer) WithTools(infos []*schema.ToolInfo) (model.ToolCallingChatModel, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, info := range infos {
		w.offered = append(w.offered, info.Name)
	}
	return w, nil
}

func (w *writer) Stream(_ context.Context, history []*schema.Message, _ ...model.Option) (*schema.StreamReader[*schema.Message], error) {
	if w.hold != nil {
		<-w.hold
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if history[len(history)-1].Role == schema.Tool {
		for _, m := range history {
			if m.Role == schema.Tool {
				w.results = append(w.results, m.Content)
			}
		}
		return schema.StreamReaderFromArray([]*schema.Message{{Role: schema.Assistant, Content: "done"}}), nil
	}
	reply := &schema.Message{Role: schema.Assistant}
	for i, name := range w.names {
		reply.ToolCalls = append(reply.ToolCalls, schema.ToolCall{Index: &i, ID: fmt.Sprint("c", i), Type: "function",
			Function: schema.FunctionCall{Name: name, Arguments: "{}"}})
	}
	return schema.StreamReaderFromArray([]*schema.Message{reply}), nil
}

// A follow-up runs unattended: every tool that is not a read tool must fail in it, on the real registries.
func TestUnattendedRunsCannotUseAnyWriteTool(t *testing.T) {
	devServer, devErr := dev.NewDevServer(dev.DevDeps{SetupOnly: true, Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSpecWithDirs(nil, t.TempDir(), "")}}})
	if devErr != nil {
		t.Fatal(devErr)
	}
	state, err := core.NewState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Stop)
	accounts := map[string]*config.AccountConfig{"acc": {}}
	live := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Clock: btime.NewClockState(true, nil),
			Config: config.NewSpec(&config.Config{Accounts: accounts}), Kill: core.NewKillSwitch()},
		Orders: ormo.NewOrderState(), Trading: biz.NewTradingState(), Accounts: rtenv.NewAccountBook(accounts),
	}
	live.Data = data.NewRuntimeDeps(live.Env, nil, nil, nil, nil)
	registries := map[string]*mcp.Registry{
		"research": devServer.MCPRegistry(),
		"live":     gwlink.NewLink(live).LiveMCPRegistry(nil),
	}
	for label, registry := range registries {
		t.Run(label, func(t *testing.T) {
			var writes []string
			for _, tool := range registry.List(mcp.Trade) {
				if tool.Level != mcp.Read || !registry.IsExposed(tool.Name, mcp.ExposeLocal) {
					writes = append(writes, tool.Name)
				}
			}
			if len(writes) == 0 {
				t.Fatal("no write tools found")
			}
			readOnly := registry.ReadOnly()
			for _, name := range writes {
				if result := readOnly.Call(t.Context(), mcp.Trade, name, json.RawMessage(`{}`)); result.Error == nil {
					t.Errorf("%s ran on the read-only registry", name)
				}
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			chat := &writer{names: writes}
			s := agent.NewServer(ctx, &config.Config{})
			agent.UseModel(s, chat, 10*time.Millisecond, len(writes))
			// The provider hands out full access; the run must drop it itself.
			s.EnableSessions(t.TempDir(), agent.Background{
				Access: func(string, string) (agent.Access, bool) {
					return agent.Access{Registry: registry, Level: mcp.Trade}, true
				},
				Task: func(context.Context, int64) (*ormu.Task, error) {
					return &ormu.Task{ID: 7, Mode: "backtest", Status: ormu.BtStatusDone}, nil
				},
			})
			defer s.Close()
			id, err := agent.WatchForTask(ctx, s, 7)
			if err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(20 * time.Second)
			for {
				events, err := agent.SavedEvents(ctx, s, id)
				if err != nil {
					t.Fatal(err)
				}
				if len(events) > 0 && events[len(events)-1].Type == "done" {
					var failed int
					for _, e := range events {
						if e.Type == "tool_result" && strings.Contains(string(e.Data), `"error"`) {
							failed++
						}
					}
					if failed != len(writes) {
						t.Fatalf("%d of %d write calls failed", failed, len(writes))
					}
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("follow-up did not finish: %d events", len(events))
				}
				time.Sleep(10 * time.Millisecond)
			}
			chat.mu.Lock()
			defer chat.mu.Unlock()
			for _, name := range writes {
				if slices.Contains(chat.offered, name) {
					t.Errorf("%s was offered to the model", name)
				}
			}
			if len(chat.results) != len(writes) {
				t.Fatalf("results %d, want %d", len(chat.results), len(writes))
			}
			detachedRunRefuses(t, registry, writes)
		})
	}
}

// A run the user started loses every write tool once its client is gone, although they were offered.
func detachedRunRefuses(t *testing.T, registry *mcp.Registry, writes []string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	chat := &writer{names: writes, hold: make(chan struct{})}
	s := agent.NewServer(ctx, &config.Config{})
	agent.UseModel(s, chat, time.Second, len(writes))
	s.EnableSessions(t.TempDir(), agent.Background{})
	defer s.Close()
	id, detach, err := agent.StartRun(ctx, s, agent.Access{Registry: registry, Level: mcp.Trade})
	if err != nil {
		t.Fatal(err)
	}
	detach()
	close(chat.hold)
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		events, err := agent.SavedEvents(ctx, s, id)
		if err != nil {
			t.Fatal(err)
		}
		if len(events) == 0 || events[len(events)-1].Type != "done" {
			if time.Now().After(deadline) {
				t.Fatalf("detached run did not finish: %d events", len(events))
			}
			continue
		}
		var refused, paused int
		for _, e := range events {
			switch {
			case e.Type == "tool_result" && strings.Contains(string(e.Data), "needs you present"):
				refused++
			case e.Type == "paused":
				paused++
			}
		}
		if refused != len(writes) || paused != len(writes) {
			t.Fatalf("refused %d, paused %d, want %d", refused, paused, len(writes))
		}
		return
	}
}
