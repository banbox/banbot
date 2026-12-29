package dev

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/confirm"
	"github.com/banbox/banbot/web/workspace/setup"
)

// approveConfirm files the confirmation of a tool call, approves it as the person would and adds its ID to
// args, so the next identical call runs.
func approveConfirm(t *testing.T, s *DevServer, r *mcp.Registry, tool string, args map[string]any) {
	t.Helper()
	pending := callMCP(t, r, mcp.Edit, tool, args)
	if pending.Error != nil {
		t.Fatalf("%s: %+v", tool, pending.Error)
	}
	data := wireData(t, pending)
	id, _ := data["confirm_id"].(string)
	if id == "" || data["confirmation_required"] != true || data["confirm_url"] != "/ai#confirm="+id || data["preview"] == nil || data["expires_at_ms"] == nil {
		t.Fatalf("%s did not ask for approval: %v", tool, data)
	}
	if err := s.McpWrites.Confirms.Decide(id, true); err != nil {
		t.Fatal(err)
	}
	args["confirm_id"] = id
}

func confirmFixture(t *testing.T) (*DevServer, *mcp.Registry, string) {
	t.Helper()
	root, data := t.TempDir(), t.TempDir()
	s := newTestDevServer(data)
	t.Cleanup(s.Stop)
	s.Data.Config = config.NewSpecWithDirs(nil, data, root)
	for _, name := range []string{"a.go", "b.go"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte("package sample\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return s, s.MCPRegistry(), root
}

func deleteArgs(path, key string) map[string]any {
	return map[string]any{"op": "delete", "path": path, "idempotency_key": key}
}

func wantToolError(t *testing.T, result mcp.Result, code, reason string) {
	t.Helper()
	if result.Error == nil || result.Error.Code != code || !strings.Contains(result.Error.Reason, reason) || result.Error.Next == "" {
		t.Fatalf("want %s %q, got %+v (data %v)", code, reason, result.Error, result.Data)
	}
}

func mustExist(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}

func TestConfirmRejectsClientConfirmFlag(t *testing.T) {
	s, r, root := confirmFixture(t)
	s.McpWrites.Confirms.Enable()
	s.deploy.EnableManaged()
	s.deploy.RegisterMCPDeployControls(r)
	for tool, args := range map[string]map[string]any{
		"manage_strategy_file": {"op": "delete", "path": "a.go", "confirm": true, "idempotency_key": "k"},
		"delete_bt_reports":    {"task_ids": []int64{1}, "confirm": true, "idempotency_key": "k"},
		"run_data_maintenance": {"action": "export", "folder": "out", "confirm": true, "idempotency_key": "k"},
		"apply_setup_config":   {"file": "local", "content": "name: x", "digest": "d", "confirm": true, "idempotency_key": "k"},
		"stop_deploy":          {"id": "abcdefgh", "confirm": true, "idempotency_key": "k"},
	} {
		result := callMCP(t, r, mcp.Edit, tool, args)
		// The deployment tools need an existing run before they reach the confirmation.
		if tool == "stop_deploy" {
			if result.Error == nil {
				t.Fatalf("stop_deploy ran: %v", result.Data)
			}
			continue
		}
		wantToolError(t, result, mcp.CodeForbidden, "confirm=true is not accepted")
	}
	mustExist(t, filepath.Join(root, "a.go"))
}

func TestConfirmNeedsWebUI(t *testing.T) {
	_, r, root := confirmFixture(t)
	result := callMCP(t, r, mcp.Edit, "manage_strategy_file", deleteArgs("a.go", "k"))
	wantToolError(t, result, mcp.CodeForbidden, "does not serve")
	if !strings.Contains(result.Error.Next, "bot web") {
		t.Fatalf("no hint: %q", result.Error.Next)
	}
	mustExist(t, filepath.Join(root, "a.go"))
}

func TestConfirmApproveOnceAndBinding(t *testing.T) {
	s, r, root := confirmFixture(t)
	store := &s.McpWrites.Confirms
	store.Enable()
	args := deleteArgs("a.go", "k1")
	first := wireData(t, callMCP(t, r, mcp.Edit, "manage_strategy_file", args))
	id := first["confirm_id"].(string)
	// The identical request does not pile up.
	if again := wireData(t, callMCP(t, r, mcp.Edit, "manage_strategy_file", args)); again["confirm_id"] != id || len(store.List()) != 1 {
		t.Fatalf("duplicate confirmation: %v %v", again, store.List())
	}
	args["confirm_id"] = id
	wantToolError(t, callMCP(t, r, mcp.Edit, "manage_strategy_file", args), mcp.CodeForbidden, "not approved")
	mustExist(t, filepath.Join(root, "a.go"))
	if err := store.Decide(id, true); err != nil {
		t.Fatal(err)
	}
	// Other arguments under the approval are refused and do not spend it.
	other := deleteArgs("b.go", "k1")
	other["confirm_id"] = id
	wantToolError(t, callMCP(t, r, mcp.Edit, "manage_strategy_file", other), mcp.CodeConflict, "different call")
	mustExist(t, filepath.Join(root, "b.go"))
	// Another tool cannot use it either.
	wantToolError(t, callMCP(t, r, mcp.Edit, "run_data_maintenance",
		map[string]any{"action": "export", "folder": "out", "confirm_id": id, "idempotency_key": "k1"}), mcp.CodeConflict, "different call")
	if result := callMCP(t, r, mcp.Edit, "manage_strategy_file", args); result.Error != nil {
		t.Fatalf("approved delete: %+v", result.Error)
	}
	if _, err := os.Stat(filepath.Join(root, "a.go")); !os.IsNotExist(err) {
		t.Fatalf("file not deleted: %v", err)
	}
	// Same key: the recorded result, no second run. Another key: the approval is spent.
	if result := callMCP(t, r, mcp.Edit, "manage_strategy_file", args); result.Error != nil {
		t.Fatalf("replay: %+v", result.Error)
	}
	if err := os.WriteFile(filepath.Join(root, "a.go"), []byte("package sample\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	args["idempotency_key"] = "k2"
	wantToolError(t, callMCP(t, r, mcp.Edit, "manage_strategy_file", args), mcp.CodeConflict, "already used")
	mustExist(t, filepath.Join(root, "a.go"))
}

func TestConfirmTargetChangedRejectedAndExpired(t *testing.T) {
	s, r, root := confirmFixture(t)
	store := &s.McpWrites.Confirms
	store.Enable()

	args := deleteArgs("a.go", "changed")
	approveConfirm(t, s, r, "manage_strategy_file", args)
	if err := os.WriteFile(filepath.Join(root, "a.go"), []byte("package sample\n// edited\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	wantToolError(t, callMCP(t, r, mcp.Edit, "manage_strategy_file", args), mcp.CodeConflict, "target changed")
	mustExist(t, filepath.Join(root, "a.go"))

	args = deleteArgs("b.go", "gone")
	approveConfirm(t, s, r, "manage_strategy_file", args)
	if err := os.Remove(filepath.Join(root, "b.go")); err != nil {
		t.Fatal(err)
	}
	if result := callMCP(t, r, mcp.Edit, "manage_strategy_file", args); result.Error == nil {
		t.Fatal("ran against a missing target")
	}

	args = deleteArgs("a.go", "rejected")
	id := wireData(t, callMCP(t, r, mcp.Edit, "manage_strategy_file", args))["confirm_id"].(string)
	if err := store.Decide(id, false); err != nil {
		t.Fatal(err)
	}
	wantToolError(t, callMCP(t, r, mcp.Edit, "manage_strategy_file", args), mcp.CodeForbidden, "rejected")
	args["confirm_id"] = id
	wantToolError(t, callMCP(t, r, mcp.Edit, "manage_strategy_file", args), mcp.CodeForbidden, "rejected")

	now := time.Now()
	store.SetClock(func() time.Time { return now })
	args = deleteArgs("a.go", "expired")
	approveConfirm(t, s, r, "manage_strategy_file", args)
	now = now.Add(confirm.TTL)
	wantToolError(t, callMCP(t, r, mcp.Edit, "manage_strategy_file", args), mcp.CodeConflict, "expired")
	mustExist(t, filepath.Join(root, "a.go"))
}

func TestConfirmIsCapped(t *testing.T) {
	var store confirm.Store
	for i := range confirm.MaxPending {
		if _, err := store.Request("tool", i, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Request("tool", "one more", nil, nil); err == nil || mcp.Classify(err).Code != mcp.CodeRateLimited {
		t.Fatalf("cap: %v", err)
	}
}

func TestConfirmDataMaintenance(t *testing.T) {
	s, r, _ := confirmFixture(t)
	s.McpWrites.Confirms.Enable()
	args := map[string]any{"action": "export", "folder": "out", "idempotency_key": "m1"}
	approveConfirm(t, s, r, "run_data_maintenance", args)
	// The target folder gained a file after the approval.
	folder := filepath.Join(s.DataDir(), "out")
	if err := os.MkdirAll(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(folder, "new.csv"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	wantToolError(t, callMCP(t, r, mcp.Edit, "run_data_maintenance", args), mcp.CodeConflict, "target changed")
}

func TestConfirmDeleteReports(t *testing.T) {
	s := newTestDevServerWith(t.TempDir(), func(d *DevDeps) { d.BacktestPreflight = func(*config.Spec) error { return nil } })
	defer s.Stop()
	s.McpWrites.Confirms.Enable()
	r := s.MCPRegistry()
	submit := callMCP(t, r, mcp.Run, "submit_backtest", map[string]any{
		"idempotency_key": "r1", "configs": map[string]string{"@config.yml": webFactorConfig}})
	if submit.Error != nil || submit.Source.TaskID == nil {
		t.Fatalf("submit: %+v", submit)
	}
	id := *submit.Source.TaskID
	if result := callMCP(t, r, mcp.Run, "cancel_task", map[string]any{"task_id": id}); result.Error != nil {
		t.Fatalf("cancel: %+v", result.Error)
	}
	args := map[string]any{"task_ids": []int64{id}, "idempotency_key": "d1"}
	approveConfirm(t, s, r, "delete_bt_reports", args)
	result := callMCP(t, r, mcp.Edit, "delete_bt_reports", args)
	if result.Error != nil || wireData(t, result)["success"] != float64(1) {
		t.Fatalf("delete: %+v %v", result.Error, result.Data)
	}
}

func TestConfirmApplySetupConfig(t *testing.T) {
	dir := t.TempDir()
	s := newTestDevServer(dir)
	defer s.Stop()
	path := filepath.Join(dir, "config.local.yml")
	write := func(name, text string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("config.local.yml", "name: demo\ndatabase:\n  url: postgresql://u:old-password@localhost/db\nmarkets:\n  crypto: {venue: binance}\n")
	r := s.MCPRegistry()
	read := callMCP(t, r, mcp.Read, "get_setup_yaml", map[string]any{"file": "local"})
	if read.Error != nil {
		t.Fatalf("yaml: %+v", read.Error)
	}
	view := wireData(t, read)
	content := strings.Replace(view["data"].(string), "binance", "okx", 1)
	// The client replaces the masked database address with one carrying its own password.
	content = strings.Replace(content, "url: "+setup.Mask, "url: postgresql://u:new-password@localhost/db", 1)
	args := map[string]any{"file": "local", "content": content, "digest": view["digest"], "idempotency_key": "c1"}

	wantToolError(t, callMCP(t, r, mcp.Edit, "apply_setup_config", args), mcp.CodeForbidden, "does not serve")
	s.McpWrites.Confirms.Enable()
	pending := callMCP(t, r, mcp.Edit, "apply_setup_config", args)
	if pending.Error != nil {
		t.Fatalf("ask: %+v", pending.Error)
	}
	shown := string(mustJSON(t, pending.Data))
	if strings.Contains(shown, "password") {
		t.Fatalf("preview leaks a secret: %s", shown)
	}
	for _, want := range []string{`"/database/url"`, `"/markets/crypto/venue"`, `"before":"binance"`, `"after":"okx"`} {
		if !strings.Contains(shown, want) {
			t.Fatalf("preview lacks %s: %s", want, shown)
		}
	}
	id := wireData(t, pending)["confirm_id"].(string)
	args["confirm_id"] = id
	wantToolError(t, callMCP(t, r, mcp.Edit, "apply_setup_config", args), mcp.CodeForbidden, "not approved")

	// The other workspace file changes after the approval.
	if err := s.McpWrites.Confirms.Decide(id, true); err != nil {
		t.Fatal(err)
	}
	write("config.yml", "stake_amount: 5\n")
	wantToolError(t, callMCP(t, r, mcp.Edit, "apply_setup_config", args), mcp.CodeConflict, "target changed")
	if raw, _ := os.ReadFile(path); !strings.Contains(string(raw), "binance") {
		t.Fatal("a stale approval wrote the file")
	}

	delete(args, "confirm_id")
	approveConfirm(t, s, r, "apply_setup_config", args)
	if result := callMCP(t, r, mcp.Edit, "apply_setup_config", args); result.Error != nil {
		t.Fatalf("apply: %+v", result.Error)
	}
	if raw, _ := os.ReadFile(path); !strings.Contains(string(raw), "okx") || !strings.Contains(string(raw), "new-password") {
		t.Fatalf("file not saved: %s", raw)
	}
	args["idempotency_key"] = "c2"
	if result := callMCP(t, r, mcp.Edit, "apply_setup_config", args); result.Error == nil {
		t.Fatal("the approval ran twice")
	}

	// The built-in assistant keeps its own contract.
	ctx := confirm.InUI(t.Context())
	result := r.Call(ctx, mcp.Edit, "apply_setup_config", mustJSON(t, map[string]any{"file": "local", "content": content, "digest": "x", "idempotency_key": "ui"}))
	if result.Error == nil || result.Error.Field != "confirm" {
		t.Fatalf("assistant without confirm: %+v", result)
	}
}

func TestConfirmInUIAssistantKeepsConfirmFlag(t *testing.T) {
	s, r, root := confirmFixture(t)
	ctx := confirm.InUI(t.Context())
	call := func(args string) mcp.Result { return r.Call(ctx, mcp.Edit, "manage_strategy_file", []byte(args)) }
	if result := call(`{"op":"delete","path":"a.go","idempotency_key":"k"}`); result.Error != nil ||
		!strings.Contains(string(mustJSON(t, result.Data)), "confirm=true") {
		t.Fatalf("prompt: %+v", result)
	}
	mustExist(t, filepath.Join(root, "a.go"))
	if result := call(`{"op":"delete","path":"a.go","confirm":true,"idempotency_key":"k"}`); result.Error != nil {
		t.Fatalf("delete: %+v", result.Error)
	}
	if _, err := os.Stat(filepath.Join(root, "a.go")); !os.IsNotExist(err) || len(s.McpWrites.Confirms.List()) != 0 {
		t.Fatalf("assistant flow changed: %v", err)
	}
}

// Only a browser on this server's own pages can approve: no token, no tool and no request without an Origin.
func TestConfirmApprovalRoutes(t *testing.T) {
	for _, password := range []string{"secret", ""} {
		app := newDevHTTPApp(password)
		s := NewEmptyServer()
		t.Cleanup(s.Stop)
		s.RegAPI(app.Group("/api/dev"))
		if !s.McpWrites.Confirms.Enabled() {
			t.Fatal("serving the Web UI did not enable confirmations")
		}
		item, err := s.McpWrites.Confirms.Request("manage_strategy_file", 1, 1, map[string]any{"file": "a.go"})
		if err != nil {
			t.Fatal(err)
		}
		send := func(method, path string, hdr map[string]string) int {
			req := httptest.NewRequest(method, path, strings.NewReader(`{"id":"`+item.ID+`","approve":true}`))
			req.Host = "localhost:8000"
			req.Header.Set("Content-Type", "application/json")
			if password != "" {
				req.SetBasicAuth("banbot", password)
			}
			for k, v := range hdr {
				req.Header.Set(k, v)
			}
			rsp, err := app.Test(req, 60000)
			if err != nil {
				t.Fatal(err)
			}
			rsp.Body.Close()
			return rsp.StatusCode
		}
		own := "http://localhost:8000"
		for name, hdr := range map[string]map[string]string{
			"no origin":    nil,
			"cross origin": {"Origin": "https://evil.example"},
			"mcp token":    {"Origin": own, "Authorization": "Bearer bbk_0123456789"},
			"cross site":   {"Origin": own, "Sec-Fetch-Site": "cross-site"},
			"not json":     {"Origin": own, "Content-Type": "text/plain"},
		} {
			if got := send(http.MethodPost, "/api/dev/confirms/decide", hdr); got < 400 {
				t.Errorf("%q password: %s accepted with %d", password, name, got)
			}
		}
		if got := s.McpWrites.Confirms.List(); len(got) != 1 || got[0].Status != confirm.StatusPending {
			t.Fatalf("approved without a browser: %+v", got)
		}
		if got := send(http.MethodGet, "/api/dev/confirms", nil); got != http.StatusOK {
			t.Fatalf("list = %d", got)
		}
		if got := send(http.MethodPost, "/api/dev/confirms/decide", map[string]string{"Origin": own, "Sec-Fetch-Site": "same-origin"}); got != http.StatusOK {
			t.Fatalf("browser approval = %d", got)
		}
		if got := s.McpWrites.Confirms.List(); got[0].Status != confirm.StatusApproved {
			t.Fatalf("not approved: %+v", got)
		}
		for _, name := range s.MCPRegistry().Exposed(mcp.ExposeDefault) {
			if strings.Contains(name, "confirm") {
				t.Fatalf("a tool reaches the approvals: %s", name)
			}
		}
	}
}
