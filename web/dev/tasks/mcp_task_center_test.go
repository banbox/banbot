package tasks

import (
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/web/workspace/devapi"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	protocol "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

func TestMCPTaskCenter(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop() })
	q, conn, err := s.Conn()
	if err != nil {
		t.Fatal(err)
	}
	ids := make(map[string]int64)
	for _, mode := range []string{common.BuildTaskMode, common.DataImportMode, "unrelated"} {
		task, err := q.AddTask(t.Context(), ormu.AddTaskParams{
			Mode: mode, Status: ormu.BtStatusDone, Progress: 100, CreateAt: 1234,
			Path: "private-path", Config: "private-config", Args: "private-args",
			Strats: "private-strategy", Info: "private-info",
		})
		if err != nil {
			conn.Close()
			t.Fatal(err)
		}
		ids[mode] = task.ID
	}
	conn.Close()

	r := mcpRegistry(s)
	list := func(args taskListIn, mode string, next any) {
		t.Helper()
		page := callMCP(t, r, mcp.Read, "list_tasks", args)
		var body op.Page[taskCenterRow]
		raw, _ := json.Marshal(page.Data)
		if err := json.Unmarshal(raw, &body); err != nil || page.Error != nil || len(body.Items) != 1 || body.Items[0].ID != ids[mode] ||
			body.Items[0].Stage != "succeeded" || page.Source.NextCursor != next {
			t.Fatalf("page = %+v", page)
		}
	}
	list(taskListIn{PageIn: op.PageIn{Limit: 1}}, common.DataImportMode, op.IntCursor(ids[common.DataImportMode]))
	list(taskListIn{PageIn: op.PageIn{Cursor: op.IntCursor(ids[common.DataImportMode]), Limit: 1}}, common.BuildTaskMode, nil)
	list(taskListIn{ListArgs: tasks.ListArgs{Mode: common.BuildTaskMode, Status: ormu.BtStatusDone}}, common.BuildTaskMode, nil)
	if got := callMCP(t, r, mcp.Read, "list_tasks", taskListIn{ListArgs: tasks.ListArgs{Mode: "unrelated"}}); got.Error == nil || got.Error.Code != mcp.CodeInvalidArgument {
		t.Fatalf("unsupported mode = %+v", got)
	}
	if got := callMCP(t, r, mcp.Read, "get_task_center_status", devapi.McpTaskArgs{TaskID: ids["unrelated"]}); got.Error == nil || got.Error.Code != mcp.CodeNotFound {
		t.Fatalf("unsupported detail = %+v", got)
	}
	task := callMCP(t, r, mcp.Read, "get_task_center_status", devapi.McpTaskArgs{TaskID: ids[common.BuildTaskMode]})
	if task.Error != nil || task.Source.TaskID == nil || *task.Source.TaskID != ids[common.BuildTaskMode] {
		t.Fatalf("build status = %+v", task)
	}
	server := httptest.NewServer(r.HTTP(mcp.Read, ""))
	defer server.Close()
	session := connectDevMCP(t, server.URL, server.Client())
	defer session.Close()
	uri := fmt.Sprintf("%s%d/status", devapi.TaskCenterResource, ids[common.BuildTaskMode])
	res, readErr := session.ReadResource(t.Context(), &protocol.ReadResourceParams{URI: uri})
	want, _ := json.Marshal(task.Data)
	if readErr != nil || len(res.Contents) != 1 || !sameJSON(res.Contents[0].Text, string(want)) || strings.Contains(string(want), "private") {
		t.Fatalf("resource = %+v, %v, want %s got %v", res, readErr, want, res.Contents[0].Text)
	}
	for _, suffix := range []string{"01/status", "../1/status", fmt.Sprintf("%d/status", ids["unrelated"])} {
		if _, err := session.ReadResource(t.Context(), &protocol.ReadResourceParams{URI: devapi.TaskCenterResource + suffix}); err == nil {
			t.Errorf("unexpectedly read %q", suffix)
		}
	}
}

func connectDevMCP(t *testing.T, url string, httpClient *http.Client) *protocol.ClientSession {
	t.Helper()
	client := protocol.NewClient(&protocol.Implementation{Name: "test"}, nil)
	session, err := client.Connect(t.Context(), &protocol.StreamableClientTransport{Endpoint: url + mcp.HTTPPath, HTTPClient: httpClient}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return session
}

func sameJSON(a, b string) bool {
	var x, y any
	return json.Unmarshal([]byte(a), &x) == nil && json.Unmarshal([]byte(b), &y) == nil && reflect.DeepEqual(x, y)
}
