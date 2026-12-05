package entry

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/llm"
	"github.com/banbox/banbot/web/inspect"
)

func TestInspectCommandPublishesSnapshot(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet || req.Header.Get("X-Account") != "desk" ||
			req.Header.Get("X-Authorization") != "Bearer aaa.bbb.ccc" {
			t.Error("expected authenticated, account-scoped GET")
		}
		switch req.URL.Path {
		case "/api/bot/exec_status":
			fmt.Fprint(w, `{"health":{"market":{"state":"stalled"}}}`)
		case "/api/bot/remote_audit":
			fmt.Fprint(w, `{"dropped":3}`)
		case "/api/bot/log":
			fmt.Fprint(w, `{"data":"private raw log text","start":0}`)
		default:
			t.Errorf("unexpected route %s", req.URL.Path)
			http.NotFound(w, req)
		}
	}))
	defer server.Close()
	t.Setenv("TEST_INSPECT_DESK_TOKEN", "aaa.bbb.ccc")
	dir := t.TempDir()
	path := filepath.Join(dir, "inspector.yml")
	yaml := fmt.Appendf(nil, "nodes: [{id: local, origin: %s, account: desk, token_env: TEST_INSPECT_DESK_TOKEN, results_dir: %q}]", server.URL, dir)
	if err := os.WriteFile(path, yaml, 0600); err != nil {
		t.Fatal(err)
	}
	if err := ExecuteContext(context.Background(), []string{"inspect", "--config", path, "--once"}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, inspect.ResultFilename("desk")))
	if err != nil {
		t.Fatal(err)
	}
	var report inspect.Report
	if err := json.Unmarshal(raw, &report); err != nil || report.Node != "local" ||
		report.Account != "desk" || report.SnapshotAt.IsZero() || len(report.Findings) != 2 ||
		report.Findings[0].Code != "market_stale" || report.Findings[1].Code != "audit_dropped" {
		t.Fatalf("unexpected report %s (%v)", raw, err)
	}
}

func TestInspectSummaryRequiresExplicitModelOptIn(t *testing.T) {
	cfg := &config.Config{LLMModels: map[string]*llm.LLMModelConfig{
		"parent": {AgentShareTradingData: true},
		"child":  {Extend: "parent"},
	}}
	summary, err := inspectSummarizer(cfg, "")
	if summary != nil || err != nil {
		t.Fatal("empty model must disable summaries")
	}
	summary, err = inspectSummarizer(cfg, "child")
	if summary != nil || err == nil {
		t.Fatal("child model must explicitly opt in")
	}
}
