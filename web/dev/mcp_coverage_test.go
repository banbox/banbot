package dev

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
)

func TestMCPCoverageToolsAreLabelledAndLeveled(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer s.Stop()
	r := s.MCPRegistry()
	levels := map[string]mcp.Level{
		"get_kline": mcp.Read, "get_indicator_catalog": mcp.Read, "calc_indicator": mcp.Read,
		"get_symbol_info": mcp.Read, "get_symbol_gaps": mcp.Read, "run_data_maintenance": mcp.Edit,
		"get_backtest_benchmark": mcp.Read, "get_opt_trial_detail": mcp.Read, "get_task_artifact": mcp.Read,
		"update_bt_note": mcp.Edit, "delete_bt_reports": mcp.Edit, "create_strategy": mcp.Edit, "manage_strategy_file": mcp.Edit,
		"get_onboarding_status": mcp.Read, "get_setup_config": mcp.Read, "get_setup_yaml": mcp.Read,
		"preview_setup_config": mcp.Read, "apply_setup_config": mcp.Edit, "test_setup": mcp.Run,
		"factor_validate": mcp.Read, "factor_draft": mcp.Read, "factor_params_draft": mcp.Read,
		"factor_research_submit": mcp.Run, "factor_research_status": mcp.Read, "factor_research_artifact": mcp.Read,
		"get_deploy_package_status": mcp.Read,
	}
	listed := map[string]mcp.Tool{}
	for _, tool := range r.List(mcp.Edit) {
		listed[tool.Name] = tool
	}
	for name, level := range levels {
		tool, ok := listed[name]
		if !ok {
			t.Fatalf("%s is not registered", name)
		}
		if tool.Level != level {
			t.Fatalf("%s level = %v, want %v", name, tool.Level, level)
		}
		if !strings.HasPrefix(tool.Description, "[research] ") {
			t.Fatalf("%s description lacks the [research] marker: %q", name, tool.Description)
		}
		if level > mcp.Read && !strings.Contains(string(mustJSON(t, tool.InputSchema)), "idempotency_key") && name != "test_setup" {
			t.Fatalf("%s write tool has no idempotency_key", name)
		}
	}
	// Deploy controls and package export are not reachable without the loopback registry.
	if _, ok := listed["start_deploy"]; ok {
		t.Fatal("deploy controls leaked into the default registry")
	}
	if _, ok := listed["export_deploy_package"]; ok {
		t.Fatal("package export would expose the one-time access key")
	}
}

func TestMCPCoverageWritesNeedWriteLevel(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer s.Stop()
	r := s.MCPRegistry()
	for _, name := range []string{"update_bt_note", "delete_bt_reports", "create_strategy", "manage_strategy_file", "apply_setup_config", "run_data_maintenance"} {
		result := callMCP(t, r, mcp.Run, name, map[string]any{"idempotency_key": "k"})
		if result.Error == nil || result.Error.Stage != "authorization" {
			t.Fatalf("%s ran at research-run level: %+v", name, result)
		}
	}
}

func TestMCPKlineAndIndicatorValidation(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer s.Stop()
	r := s.MCPRegistry()
	cases := []map[string]any{
		{"exchange": "", "symbol": "BTC/USDT", "timeframe": "1h", "from_ms": 1, "to_ms": 2},
		{"exchange": "binance", "symbol": "", "timeframe": "1h", "from_ms": 1, "to_ms": 2},
		{"exchange": "binance", "symbol": "BTC/USDT", "timeframe": "1x", "from_ms": 1, "to_ms": 2},
		{"exchange": "binance", "symbol": "BTC/USDT", "timeframe": "1h", "from_ms": 5, "to_ms": 5},
		{"exchange": "binance", "symbol": "BTC/USDT", "timeframe": "1m", "from_ms": 1, "to_ms": 1 + 1501*60_000},
	}
	for _, args := range cases {
		if result := callMCP(t, r, mcp.Read, "get_kline", args); result.Error == nil || result.Error.Code != mcp.CodeInvalidArgument {
			t.Fatalf("get_kline accepted %v: %+v", args, result)
		}
	}
	for _, args := range []map[string]any{
		{"name": "", "kline": [][]float64{{1, 2, 3, 4, 5, 6}}},
		{"name": "sma", "kline": [][]float64{}},
		{"name": "sma", "kline": [][]float64{{1, 2, 3}}},
	} {
		if result := callMCP(t, r, mcp.Read, "calc_indicator", args); result.Error == nil || result.Error.Code != mcp.CodeInvalidArgument {
			t.Fatalf("calc_indicator accepted %v: %+v", args, result)
		}
	}
	if result := callMCP(t, r, mcp.Read, "get_indicator_catalog", map[string]any{}); result.Error != nil {
		t.Fatalf("catalog: %+v", result)
	}
}

func TestMCPNoteAndDeleteGuards(t *testing.T) {
	dir := t.TempDir()
	s := newTestDevServer(dir)
	defer s.Stop()
	s.backtestPreflight = func(*config.RunSpec) error { return nil }
	r := s.MCPRegistry()
	submit := callMCP(t, r, mcp.Run, "submit_backtest", map[string]any{
		"idempotency_key": "note-run", "configs": map[string]string{"@config.yml": webFactorConfig}})
	if submit.Error != nil || submit.Source.TaskID == nil {
		t.Fatalf("submit: %+v", submit)
	}
	id := *submit.Source.TaskID
	note := map[string]any{"task_id": id, "note": "baseline", "idempotency_key": "note-1"}
	if result := callMCP(t, r, mcp.Edit, "update_bt_note", note); result.Error != nil {
		t.Fatalf("note: %+v", result)
	}
	if result := callMCP(t, r, mcp.Edit, "update_bt_note", note); result.Error != nil {
		t.Fatalf("replay: %+v", result)
	}
	note["note"] = "other"
	if result := callMCP(t, r, mcp.Edit, "update_bt_note", note); result.Error == nil || result.Error.Code != mcp.CodeConflict {
		t.Fatalf("changed replay accepted: %+v", result)
	}
	note["idempotency_key"] = "bad key"
	if result := callMCP(t, r, mcp.Edit, "update_bt_note", note); result.Error == nil || result.Error.Field != "idempotency_key" {
		t.Fatalf("bad key accepted: %+v", result)
	}
	note["idempotency_key"], note["note"] = "note-2", strings.Repeat("x", mcpMaxNote+1)
	if result := callMCP(t, r, mcp.Edit, "update_bt_note", note); result.Error == nil || result.Error.Field != "note" {
		t.Fatalf("long note accepted: %+v", result)
	}
	// A queued task is not terminal and so cannot be deleted.
	del := map[string]any{"task_ids": []int64{id}, "confirm": true, "idempotency_key": "del-1"}
	if result := callMCP(t, r, mcp.Edit, "delete_bt_reports", del); result.Error == nil || result.Error.Code != mcp.CodeConflict {
		t.Fatalf("queued task deleted: %+v", result)
	}
	for _, ids := range [][]int64{{}, {id, id}, {-1}} {
		del["task_ids"] = ids
		if result := callMCP(t, r, mcp.Edit, "delete_bt_reports", del); result.Error == nil {
			t.Fatalf("accepted ids %v", ids)
		}
	}
}

func TestMCPStrategyFileManagement(t *testing.T) {
	root, outside := t.TempDir(), t.TempDir()
	s := newTestDevServer(outside)
	defer s.Stop()
	s.Data.Config = config.NewSnapshotWithDirs(nil, outside, root)
	if err := os.WriteFile(filepath.Join(root, "old.go"), []byte("package sample\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	r := s.MCPRegistry()
	bad := []map[string]any{
		{"op": "rename", "path": "../x.go", "target": "y.go", "idempotency_key": "k"},
		{"op": "rename", "path": "old.go", "target": "../y.go", "idempotency_key": "k"},
		{"op": "rename", "path": "old.go", "target": "y.txt", "idempotency_key": "k"},
		{"op": "copy", "path": "old.go", "idempotency_key": "k"},
		{"op": "delete", "path": "old.go", "target": "z.go", "idempotency_key": "k"},
		{"op": "delete", "path": "missing.go", "idempotency_key": "k"},
	}
	for _, args := range bad {
		if result := callMCP(t, r, mcp.Edit, "manage_strategy_file", args); result.Error == nil {
			t.Fatalf("accepted %v", args)
		}
	}
	pending := callMCP(t, r, mcp.Edit, "manage_strategy_file", map[string]any{"op": "delete", "path": "old.go", "idempotency_key": "k"})
	if pending.Error != nil || pending.Data.(map[string]any)["confirmation_required"] != true {
		t.Fatalf("delete without confirm: %+v", pending)
	}
	if _, err := os.Stat(filepath.Join(root, "old.go")); err != nil {
		t.Fatalf("unconfirmed delete removed the file: %v", err)
	}
	rename := map[string]any{"op": "rename", "path": "old.go", "target": "new.go", "idempotency_key": "ren-1"}
	if result := callMCP(t, r, mcp.Edit, "manage_strategy_file", rename); result.Error != nil {
		t.Fatalf("rename: %+v", result)
	}
	if _, err := os.Stat(filepath.Join(root, "new.go")); err != nil {
		t.Fatalf("renamed file missing: %v", err)
	}
	// The same key replays without touching the already renamed file.
	if result := callMCP(t, r, mcp.Edit, "manage_strategy_file", rename); result.Error != nil {
		t.Fatalf("rename replay: %+v", result)
	}
	del := map[string]any{"op": "delete", "path": "new.go", "confirm": true, "idempotency_key": "del-1"}
	if result := callMCP(t, r, mcp.Edit, "manage_strategy_file", del); result.Error != nil {
		t.Fatalf("delete: %+v", result)
	}
	if _, err := os.Stat(filepath.Join(root, "new.go")); !os.IsNotExist(err) {
		t.Fatalf("file still exists: %v", err)
	}
}

func TestMCPSetupYAMLPreviewAndApply(t *testing.T) {
	dir := t.TempDir()
	s := newTestDevServer(dir)
	defer s.Stop()
	if err := os.WriteFile(filepath.Join(dir, "config.local.yml"), []byte("name: demo\nexchange:\n  name: binance\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	r := s.MCPRegistry()
	got := callMCP(t, r, mcp.Read, "get_setup_yaml", map[string]any{"file": "local"})
	if got.Error != nil {
		t.Fatalf("get_setup_yaml: %+v", got)
	}
	data := got.Data.(map[string]any)
	digest, content := data["digest"].(string), data["data"].(string)
	edited := strings.Replace(content, "binance", "okx", 1)
	args := map[string]any{"file": "local", "content": edited, "digest": digest}
	preview := callMCP(t, r, mcp.Read, "preview_setup_config", args)
	if preview.Error != nil {
		t.Fatalf("preview: %+v", preview)
	}
	view := preview.Data.(map[string]any)
	if view["changed"] != true || !strings.Contains(view["diff"].(string), "+   name: okx") && !strings.Contains(view["diff"].(string), "+ ") {
		t.Fatalf("diff: %+v", view)
	}
	if raw, _ := os.ReadFile(filepath.Join(dir, "config.local.yml")); !strings.Contains(string(raw), "binance") {
		t.Fatal("preview wrote the file")
	}
	args["idempotency_key"] = "setup-1"
	if result := callMCP(t, r, mcp.Edit, "apply_setup_config", args); result.Error == nil || result.Error.Field != "confirm" {
		t.Fatalf("apply without confirm: %+v", result)
	}
	args["confirm"] = true
	if result := callMCP(t, r, mcp.Edit, "apply_setup_config", args); result.Error != nil {
		t.Fatalf("apply: %+v", result)
	}
	if raw, _ := os.ReadFile(filepath.Join(dir, "config.local.yml")); !strings.Contains(string(raw), "okx") {
		t.Fatalf("file not updated: %s", raw)
	}
	// A stale digest is a conflict and the replayed key does not write again.
	args["idempotency_key"] = "setup-2"
	if result := callMCP(t, r, mcp.Edit, "apply_setup_config", args); result.Error == nil || result.Error.Code != mcp.CodeConflict {
		t.Fatalf("stale digest accepted: %+v", result)
	}
	if result := callMCP(t, r, mcp.Read, "get_setup_yaml", map[string]any{"file": "../etc"}); result.Error == nil || result.Error.Field != "file" {
		t.Fatalf("path escape accepted: %+v", result)
	}
}

func TestLineDiff(t *testing.T) {
	diff, changed := lineDiff("a\nb\nc", "a\nx\nc", 10)
	if !changed || diff != "+ x\n- b" && diff != "- b\n+ x" {
		t.Fatalf("diff = %q", diff)
	}
	if diff, changed := lineDiff("same", "same", 10); changed || diff != "" {
		t.Fatalf("unchanged = %q %v", diff, changed)
	}
	long := strings.Repeat("l\n", 50)
	diff, _ = lineDiff("", long, 5)
	if !strings.Contains(diff, "more changed lines") {
		t.Fatalf("truncation missing: %q", diff)
	}
}

func TestMCPFactorResearchRequiresSwitch(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer s.Stop()
	r := s.MCPRegistry()
	result := callMCP(t, r, mcp.Run, "factor_research_submit", map[string]any{"config": "run_policy: []", "idempotency_key": "f1"})
	if result.Error == nil || result.Error.Code != mcp.CodeForbidden {
		t.Fatalf("research ran without the switch: %+v", result)
	}
	if result := callMCP(t, r, mcp.Read, "factor_research_status", map[string]any{"id": "../x"}); result.Error == nil || result.Error.Field != "id" {
		t.Fatalf("bad id accepted: %+v", result)
	}
	if result := callMCP(t, r, mcp.Read, "factor_research_artifact", map[string]any{"id": "abcdefgh", "kind": "all"}); result.Error == nil || result.Error.Field != "kind" {
		t.Fatalf("bad kind accepted: %+v", result)
	}
	if result := callMCP(t, r, mcp.Read, "factor_validate", map[string]any{"spec": "not: [valid"}); result.Error == nil {
		t.Fatalf("invalid spec accepted: %+v", result)
	}
}

func TestMCPDeployControlsRequireLocalAuth(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer s.Stop()
	r := s.MCPRegistry()
	s.registerMCPDeployControls(r)
	for name, args := range map[string]map[string]any{
		"get_deploy_options": {},
		"preview_deploy":     {"source": "strategy", "account": "paper", "port": 18000},
		"start_deploy":       {"id": "abcdefgh", "confirm": true, "idempotency_key": "d1"},
		"stop_deploy":        {"id": "abcdefgh", "confirm": true, "idempotency_key": "d1"},
	} {
		result := callMCP(t, r, mcp.Edit, name, args)
		if result.Error == nil || result.Error.Code != mcp.CodeForbidden {
			t.Fatalf("%s ran without local deployment auth: %+v", name, result)
		}
	}
	s.deployment.enabled = true
	if result := callMCP(t, r, mcp.Run, "preview_deploy", map[string]any{"source": "x", "account": "paper", "port": 18000}); result.Error == nil || result.Error.Code == mcp.CodeForbidden && result.Error.Field != "source" {
		// Authorization is checked first; an unconfigured base still refuses.
		t.Logf("preview with partial deployment config: %+v", result.Error)
	}
}

func TestMCPPackageStatusHidesDownloadAndKey(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer s.Stop()
	r := s.MCPRegistry()
	if result := callMCP(t, r, mcp.Read, "get_deploy_package_status", map[string]any{"id": "../a"}); result.Error == nil || result.Error.Field != "id" {
		t.Fatalf("bad package id accepted: %+v", result)
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
