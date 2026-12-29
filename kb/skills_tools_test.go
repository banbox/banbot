package kb_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/banbox/banbot/kb"
	"github.com/banbox/banbot/web/dev"
	"github.com/banbox/banbot/web/mcp"
)

var snakeName = regexp.MustCompile(`^[a-z]+(_[a-z0-9]+)+$`)

// Backticked identifiers in skills that are reply fields, arguments, settings or values, not tools.
var notTools = []string{
	"allow_open", "allow_real_account", "approval_id", "approval_url", "asof_ms", "blocked_why", "capabilities_hash",
	"confirm_fingerprint", "confirm_id", "confirm_url", "config_hash", "confirmation_required", "data_missing", "dry_run",
	"entry_gate", "error_kind", "expires_at_ms", "idempotency_key", "preview_hints", "refine_tf", "rolled_back",
	"run_card", "sharpe_interval", "stake_amount", "symbols_hash", "task_id", "to_version", "without_top", "zero_cost",
}

// declaredTools is the research registry plus the names declared in the live, gateway and deployment tool
// sources, which only a running robot or server registers.
func declaredTools(t *testing.T) map[string]bool {
	t.Helper()
	tools := map[string]bool{}
	for _, tool := range dev.NewEmptyServer().MCPRegistry().List(mcp.Trade) {
		tools[tool.Name] = true
	}
	add := func(e ast.Expr) {
		if lit, ok := e.(*ast.BasicLit); ok && lit.Kind == token.STRING {
			if name, err := strconv.Unquote(lit.Value); err == nil && snakeName.MatchString(name) {
				tools[name] = true
			}
		}
	}
	for _, dir := range []string{"../web/live", "../web/mcp/gateway", "../web/dev/deploy", "../web/scriptmcp"} {
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
			if err != nil {
				return err
			}
			ast.Inspect(file, func(n ast.Node) bool {
				switch n := n.(type) {
				case *ast.KeyValueExpr: // op.Meta{Name: "x"}
					if key, ok := n.Key.(*ast.Ident); ok && key.Name == "Name" {
						add(n.Value)
					}
				case *ast.CompositeLit: // tables of {"x", "description"}
					if len(n.Elts) > 1 {
						add(n.Elts[0])
					}
				case *ast.CallExpr: // helpers taking the name first, or second after the registry
					for _, arg := range n.Args[:min(2, len(n.Args))] {
						add(arg)
					}
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return tools
}

func TestSkillsNameExistingTools(t *testing.T) {
	tools := declaredTools(t)
	for _, name := range []string{"start_deploy", "get_bot_info", "close_order", "list_nodes", "submit_backtest"} {
		if !tools[name] {
			t.Fatalf("the tool scan missed %s", name)
		}
	}
	quoted := regexp.MustCompile("`([a-z]+(?:_[a-z0-9]+)+)`")
	for _, skill := range kb.ListSkills() {
		en, err := kb.GetSkillIn(kb.LangEN, skill)
		if err != nil {
			t.Fatal(err)
		}
		cn, err := kb.GetSkillIn(kb.LangCN, skill)
		if err != nil {
			t.Fatal(err)
		}
		md := en + cn
		for _, m := range quoted.FindAllStringSubmatch(md, -1) {
			if !tools[m[1]] && !slices.Contains(notTools, m[1]) {
				t.Errorf("skill %s names unknown tool %s", skill, m[1])
			}
		}
	}
}

// The review and graduation checklists only read and report.
func TestChecklistSkillsNameOnlyReadTools(t *testing.T) {
	writes := regexp.MustCompile("`(submit_[a-z_]+|start_[a-z_]+|stop_deploy|activate_script|rollback_script|disable_script|" +
		"close_order|close_all_orders|force_enter|set_[a-z_]+|trip_kill_switch|apply_setup_config|save_strategy_source|" +
		"run_data_maintenance|delete_bt_reports|cancel_task|build|research_advance)`")
	for _, skill := range []string{"banbot-challenge", "banbot-paper-graduation"} {
		en, err := kb.GetSkillIn(kb.LangEN, skill)
		if err != nil {
			t.Fatal(err)
		}
		cn, err := kb.GetSkillIn(kb.LangCN, skill)
		if err != nil {
			t.Fatal(err)
		}
		md := en + cn
		if found := writes.FindAllString(md, -1); len(found) > 0 {
			t.Errorf("skill %s names write tools: %v", skill, found)
		}
	}
}
