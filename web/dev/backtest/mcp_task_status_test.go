package backtest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestMCPTaskStatusLegacyAndErrors(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop() })
	writeSeparateReport(t, filepath.Join(s.BacktestDir(), "legacy"), 1)
	old := btExtAddTask(t, s, ormu.AddTaskParams{Path: "legacy", Status: ormu.BtStatusDone, CreateAt: 123})
	r := mcpRegistry(s)
	result := callMCP(t, r, mcp.Read, "get_task", McpTaskStatusArgs{TaskID: old.ID})
	if result.Error != nil {
		t.Fatal(result.Error)
	}
	view := result.Data.(map[string]any)
	uri := fmt.Sprintf("banbot://reports/v1/backtests/%d", old.ID)
	if view["stage"] != "succeeded" || view["terminal"] != true || view["updated_at_ms"] != nil ||
		fmt.Sprint(view["artifacts"]) != fmt.Sprint([]string{uri + "/config", uri + "/summary"}) {
		t.Fatalf("legacy task: %+v", view)
	}
	for _, test := range []struct {
		args McpTaskStatusArgs
		code string
	}{
		{McpTaskStatusArgs{TaskID: old.ID, WaitMS: -1}, mcp.CodeInvalidArgument},
		{McpTaskStatusArgs{TaskID: old.ID, WaitMS: mcpTaskMaxWaitMS + 1}, mcp.CodeInvalidArgument},
		{McpTaskStatusArgs{TaskID: old.ID + 1}, mcp.CodeNotFound},
	} {
		result := callMCP(t, r, mcp.Read, "get_task", test.args)
		if result.Error == nil || result.Error.Code != test.code {
			t.Fatalf("get_task %+v: %+v", test.args, result)
		}
	}
}

func TestMCPTaskStatusProgressAndReconnect(t *testing.T) {
	dir := t.TempDir()
	first := newTestDevServer(dir)
	t.Cleanup(func() { first.Stop() })
	task := btExtAddTask(t, first, ormu.AddTaskParams{Path: "progress", Status: ormu.BtStatusInit, CreateAt: 123, Config: btExtTestConfig})
	httpServer := httptest.NewServer(mcpRegistry(first).HTTP(mcp.Read, ""))
	defer httpServer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()

	events := make(chan protocol.ProgressNotificationParams, 8)
	client := protocol.NewClient(&protocol.Implementation{Name: "task-status-test"}, &protocol.ClientOptions{
		ProgressNotificationHandler: func(_ context.Context, req *protocol.ProgressNotificationClientRequest) {
			events <- *req.Params
		},
	})
	connect := func(endpoint string) *protocol.ClientSession {
		t.Helper()
		session, err := client.Connect(ctx, &protocol.StreamableClientTransport{Endpoint: endpoint + mcp.HTTPPath}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return session
	}
	session := connect(httpServer.URL)
	defer session.Close()
	nextEvent := func(want float64, stage string) {
		t.Helper()
		select {
		case event := <-events:
			if event.ProgressToken != "poll-1" || event.Progress != want || event.Total != 1 || event.Message != stage {
				t.Fatalf("progress event: %+v", event)
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for MCP progress")
		}
	}
	shortCall, cancelShort := context.WithTimeout(ctx, 2*time.Second)
	defer cancelShort()
	immediate, err := session.CallTool(shortCall, &protocol.CallToolParams{
		Name: "get_task", Arguments: McpTaskStatusArgs{TaskID: task.ID, WaitMS: mcpTaskMaxWaitMS},
	})
	if err != nil || immediate.IsError {
		t.Fatalf("poll without a progress token: %v, %v", immediate, err)
	}
	expired, err := session.CallTool(shortCall, &protocol.CallToolParams{
		Name: "get_task", Meta: protocol.Meta{"progressToken": "poll-1"},
		Arguments: McpTaskStatusArgs{TaskID: task.ID, WaitMS: 50},
	})
	if err != nil || expired.IsError {
		t.Fatalf("poll at the wait deadline: %v, %v", expired, err)
	}
	nextEvent(0, "queued")

	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()
	finished := make(chan error, 1)
	go func() {
		_, err := session.CallTool(watchCtx, &protocol.CallToolParams{Name: "get_task",
			Meta: protocol.Meta{"progressToken": "poll-1"}, Arguments: McpTaskStatusArgs{TaskID: task.ID, WaitMS: 2000}})
		finished <- err
	}()
	nextEvent(0, "queued")

	second := newTestDevServer(dir)
	t.Cleanup(func() { second.Stop() })
	_, conn, openErr := second.Conn()
	if openErr != nil {
		t.Fatal(openErr)
	}
	defer conn.Close()
	update := func(status int, progress float64) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, "UPDATE task SET status = ?, progress = ? WHERE id = ?", status, progress, task.ID); err != nil {
			t.Fatal(err)
		}
	}
	update(ormu.BtStatusRunning, 0.4)
	nextEvent(0.4, "running")
	cancelWatch()
	select {
	case err := <-finished:
		if err == nil {
			t.Fatal("watch completed before cancellation")
		}
	case <-ctx.Done():
		t.Fatal("watch did not stop after cancellation")
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	httpServer.Close()
	first.Stop()
	update(ormu.BtStatusDone, 1)

	reopened := httptest.NewServer(mcpRegistry(second).HTTP(mcp.Read, ""))
	defer reopened.Close()
	reopenedSession := connect(reopened.URL)
	defer reopenedSession.Close()
	raw, err := reopenedSession.CallTool(ctx, &protocol.CallToolParams{Name: "get_task", Arguments: McpTaskStatusArgs{TaskID: task.ID}})
	if err != nil || raw.IsError {
		t.Fatalf("poll after reconnect: %v, %v", raw, err)
	}
	encoded, err := json.Marshal(raw.StructuredContent)
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Data struct {
			ID          int64    `json:"id"`
			Stage       string   `json:"stage"`
			Terminal    bool     `json:"terminal"`
			Progress    float64  `json:"progress"`
			UpdatedAtMS int64    `json:"updated_at_ms"`
			Artifacts   []string `json:"artifacts"`
		} `json:"data"`
	}
	if err := json.Unmarshal(encoded, &result); err != nil {
		t.Fatal(err)
	}
	view := result.Data
	if view.ID != task.ID || view.Stage != "succeeded" || !view.Terminal || view.Progress != 1 ||
		view.UpdatedAtMS <= task.CreateAt || !slices.Equal(view.Artifacts, []string{fmt.Sprintf("banbot://reports/v1/backtests/%d/config", task.ID)}) {
		t.Fatalf("reconnected task: %s", encoded)
	}
	select {
	case event := <-events:
		t.Fatalf("unexpected progress event: %+v", event)
	default:
	}
}
