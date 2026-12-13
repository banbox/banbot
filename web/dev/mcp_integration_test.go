package dev

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/workspace/deploy"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestMCPTaskCenter(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(s.Stop)
	q, conn, err := s.Conn()
	if err != nil {
		t.Fatal(err)
	}
	ids := make(map[string]int64)
	for _, mode := range []string{buildTaskMode, dataImportMode, "unrelated"} {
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

	r := s.MCPRegistry()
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
	list(taskListIn{PageIn: op.PageIn{Limit: 1}}, dataImportMode, op.IntCursor(ids[dataImportMode]))
	list(taskListIn{PageIn: op.PageIn{Cursor: op.IntCursor(ids[dataImportMode]), Limit: 1}}, buildTaskMode, nil)
	list(taskListIn{Mode: buildTaskMode, Status: ormu.BtStatusDone}, buildTaskMode, nil)
	if got := callMCP(t, r, mcp.Read, "list_tasks", taskListIn{Mode: "unrelated"}); got.Error == nil || got.Error.Code != mcp.CodeInvalidArgument {
		t.Fatalf("unsupported mode = %+v", got)
	}
	if got := callMCP(t, r, mcp.Read, "get_task_center_status", mcpTaskArgs{TaskID: ids["unrelated"]}); got.Error == nil || got.Error.Code != mcp.CodeNotFound {
		t.Fatalf("unsupported detail = %+v", got)
	}
	task := callMCP(t, r, mcp.Read, "get_task_center_status", mcpTaskArgs{TaskID: ids[buildTaskMode]})
	if task.Error != nil || task.Source.TaskID == nil || *task.Source.TaskID != ids[buildTaskMode] {
		t.Fatalf("build status = %+v", task)
	}
	server := httptest.NewServer(r.HTTP(mcp.Read, ""))
	defer server.Close()
	session := connectDevMCP(t, server.URL, server.Client())
	defer session.Close()
	uri := fmt.Sprintf("%s%d/status", mcpTaskCenterResource, ids[buildTaskMode])
	res, readErr := session.ReadResource(t.Context(), &protocol.ReadResourceParams{URI: uri})
	want, _ := json.Marshal(task.Data)
	if readErr != nil || len(res.Contents) != 1 || !sameJSON(res.Contents[0].Text, string(want)) || strings.Contains(string(want), "private") {
		t.Fatalf("resource = %+v, %v, want %s got %v", res, readErr, want, res.Contents[0].Text)
	}
	for _, suffix := range []string{"01/status", "../1/status", fmt.Sprintf("%d/status", ids["unrelated"])} {
		if _, err := session.ReadResource(t.Context(), &protocol.ReadResourceParams{URI: mcpTaskCenterResource + suffix}); err == nil {
			t.Errorf("unexpectedly read %q", suffix)
		}
	}
}

type devMCPRoundTripper func(*http.Request) (*http.Response, error)

func (f devMCPRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func connectDevMCP(t *testing.T, url string, httpClient *http.Client) *protocol.ClientSession {
	t.Helper()
	client := protocol.NewClient(&protocol.Implementation{Name: "test"}, nil)
	session, err := client.Connect(t.Context(), &protocol.StreamableClientTransport{Endpoint: url + mcp.HTTPPath, HTTPClient: httpClient}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return session
}

func TestMCPDeploymentsRequireLocalAuthenticatedServer(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(s.Stop)
	s.deployment.Base = &config.RunSpec{}
	s.deployment.Inspect = func(context.Context, *config.RunSpec, string) []deploy.Check { return nil }
	s.deployment.Runs.Seed(deploy.Record{ID: "paper-1", Account: "paper", Status: deploy.Running, Port: 12345, Failure: "private-error", Journal: "private-journal"})
	for _, tc := range []struct {
		name, password, host string
		enabled, forwarded   bool
		wantTools            bool
	}{
		{name: "local", enabled: true, password: "test-password", wantTools: true},
		{name: "forwarded", enabled: true, password: "test-password", forwarded: true},
		{name: "non-loopback host", enabled: true, password: "test-password", host: "remote.example"},
		{name: "no password", enabled: true},
		{name: "disabled", password: "test-password"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s.deployment.Enabled = tc.enabled
			server := httptest.NewServer(s.mcpHTTPHandler(mcp.Read, tc.password))
			defer server.Close()
			client := &http.Client{Transport: devMCPRoundTripper(func(req *http.Request) (*http.Response, error) {
				req = req.Clone(req.Context())
				if tc.password != "" {
					req.SetBasicAuth("banbot", tc.password)
				}
				if tc.host != "" {
					req.Host = tc.host
				}
				if tc.forwarded {
					req.Header.Set("X-Forwarded-For", "192.0.2.42")
				}
				return http.DefaultTransport.RoundTrip(req)
			})}
			if tc.host != "" {
				req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+mcp.HTTPPath, nil)
				if err != nil {
					t.Fatal(err)
				}
				response, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				if response.StatusCode != http.StatusForbidden {
					t.Fatalf("non-loopback Host returned %d", response.StatusCode)
				}
				return
			}
			session := connectDevMCP(t, server.URL, client)
			defer session.Close()
			list, err := session.ListTools(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"list_deployments", "get_deployment"} {
				visible := slices.ContainsFunc(list.Tools, func(tool *protocol.Tool) bool { return tool.Name == name })
				if visible != tc.wantTools {
					t.Fatalf("%s visible = %t, want %t", name, visible, tc.wantTools)
				}
				args := map[string]any{}
				want := `"data":[{"account":"paper","id":"paper-1","status":"running"}]`
				if name == "get_deployment" {
					args["id"] = "paper-1"
					want = `"data":{"account":"paper","id":"paper-1","status":"running"}`
				}
				result, err := session.CallTool(t.Context(), &protocol.CallToolParams{Name: name, Arguments: args})
				if !tc.wantTools {
					if err == nil && !result.IsError {
						t.Fatalf("%s unexpectedly callable", name)
					}
					continue
				}
				if err != nil || result.IsError {
					t.Fatalf("%s = %+v, %v", name, result, err)
				}
				raw, err := json.Marshal(result.StructuredContent)
				if err != nil || !strings.Contains(string(raw), want) {
					t.Fatalf("%s wire result = %s, %v", name, raw, err)
				}
			}
		})
	}
}

func sameJSON(a, b string) bool {
	var x, y any
	return json.Unmarshal([]byte(a), &x) == nil && json.Unmarshal([]byte(b), &y) == nil && reflect.DeepEqual(x, y)
}
