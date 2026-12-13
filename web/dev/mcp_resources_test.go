package dev

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/banbox/banbot/web/workspace/devapi"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestMCPNativeResearchResources(t *testing.T) {
	s := newTestDevServerWith(t.TempDir(), func(d *DevDeps) { d.BacktestPreflight = func(*config.Spec) error { return nil } })
	defer s.Stop()
	r := s.MCPRegistry()
	result := callMCP(t, r, mcp.Run, "submit_backtest", map[string]any{
		"idempotency_key": "resource", "configs": map[string]string{"@config.yml": webFactorConfig},
	})
	if result.Error != nil {
		t.Fatal(result.Error)
	}
	trialsDir := filepath.Join(s.DataDir(), common.OptimizeMode, "run-fixture", common.OptimizeResultsDir)
	if err := os.MkdirAll(trialsDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(trialsDir, "sample"+opt.TrialFileSuffix), []byte("{\"id\":\"fixture-trial\",\"status\":\"ok\"}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	q, conn, openErr := s.Conn()
	if openErr != nil {
		t.Fatal(openErr)
	}
	optTask, addErr := q.AddTask(t.Context(), ormu.AddTaskParams{Path: "run-fixture", Mode: common.OptimizeMode, Status: ormu.BtStatusDone})
	conn.Close()
	if addErr != nil {
		t.Fatal(addErr)
	}
	trialsURI := fmt.Sprintf("%s%d/trials", devapi.McpOptimizeResourceBase, optTask.ID)
	taskResult := callMCP(t, r, mcp.Read, "get_task", devapi.McpTaskArgs{TaskID: optTask.ID})
	if taskResult.Error != nil || !strings.Contains(fmt.Sprint(taskResult.Data.(map[string]any)["artifacts"]), trialsURI) {
		t.Fatalf("optimization artifact link: %+v", taskResult)
	}
	server := httptest.NewServer(r.HTTP(mcp.Read, ""))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := protocol.NewClient(&protocol.Implementation{Name: "test"}, nil)
	session, err := client.Connect(ctx, &protocol.StreamableClientTransport{Endpoint: server.URL + mcp.HTTPPath}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	trials, err := session.ReadResource(ctx, &protocol.ReadResourceParams{URI: trialsURI})
	if err != nil || len(trials.Contents) != 1 || !strings.Contains(trials.Contents[0].Text, "fixture-trial") {
		t.Fatalf("trial resource: %v, %v", trials, err)
	}
	resources, err := session.ListResources(ctx, nil)
	if err != nil || len(resources.Resources) < 3 {
		t.Fatalf("resources: %v, %v", resources, err)
	}
	templates, err := session.ListResourceTemplates(ctx, nil)
	if err != nil || len(templates.ResourceTemplates) != 4 {
		t.Fatalf("resource templates: %v, %v", templates, err)
	}
	prompts, err := session.ListPrompts(ctx, nil)
	if err != nil || len(prompts.Prompts) != 2 {
		t.Fatalf("prompts: %v, %v", prompts, err)
	}
	prompt, err := session.GetPrompt(ctx, &protocol.GetPromptParams{Name: "backtest_review"})
	if err != nil || len(prompt.Messages) != 1 {
		t.Fatalf("prompt: %v, %v", prompt, err)
	}
	for _, uri := range []string{"banbot://knowledge/v1/cn/factor", "banbot://config/v1/schema",
		fmt.Sprintf("%s%d/config", devapi.McpBacktestResourceBase, *result.Source.TaskID)} {
		read, err := session.ReadResource(ctx, &protocol.ReadResourceParams{URI: uri})
		if err != nil || len(read.Contents) != 1 || read.Contents[0].Text == "" || read.Contents[0].URI != uri {
			t.Fatalf("read %s: %v, %v", uri, read, err)
		}
	}
	_, err = session.ReadResource(ctx, &protocol.ReadResourceParams{URI: devapi.McpBacktestResourceBase + "299/config"})
	var rpcErr *jsonrpc.Error
	var failure mcp.Result
	if !errors.As(err, &rpcErr) || json.Unmarshal(rpcErr.Data, &failure) != nil ||
		failure.Error == nil || failure.Error.Code != mcp.CodeNotFound || failure.RequestID == "" {
		t.Fatalf("unknown task resource: %v", err)
	}
	_, err = session.ReadResource(ctx, &protocol.ReadResourceParams{
		URI: fmt.Sprintf("%s%d/trials", devapi.McpOptimizeResourceBase, *result.Source.TaskID),
	})
	if !errors.As(err, &rpcErr) || json.Unmarshal(rpcErr.Data, &failure) != nil ||
		failure.Error == nil || failure.Error.Code != mcp.CodeNotFound {
		t.Fatalf("backtest accepted as an optimization resource: %v", err)
	}
	for _, path := range []string{"../1/config", "%2e%2e/config", "1%2f../config", "1/config?other=2", "file:///etc/passwd"} {
		uri := path
		if !strings.HasPrefix(uri, "file:") {
			uri = devapi.McpBacktestResourceBase + uri
		}
		if _, err := session.ReadResource(ctx, &protocol.ReadResourceParams{URI: uri}); err == nil {
			t.Errorf("accepted invalid report URI %q", uri)
		}
	}
}
