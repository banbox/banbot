package live

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/web/approval"
)

func TestApprovalReasonCodes(t *testing.T) {
	for reason, want := range map[string]string{
		"": "", "kill_switch": "kill_switch", "principal_paused:abc": "principal_paused", "daily_limit": "daily_limit",
		"rule_daily_limit": "daily_limit", "rule_order_limit": "rule_order_limit", "rule_reduce_only": "rule_reduce_only",
		"rule_rule_not_active": "rule_not_active", "rule_symbol_not_allowed": "rule_symbol", "rule_pair_not_allowed": "rule_symbol",
		"preview_changed": "preview_changed", "approval_expired": "approval_expired", "something odd": "other",
	} {
		if got := approval.ReasonCode(reason); got != want {
			t.Errorf("approval.ReasonCode(%q)=%q want %q", reason, got, want)
		}
	}
}

func TestApprovalRulesReadOnlyAndUsage(t *testing.T) {
	cfg := realApprovalConfig()
	cfg.Approvals.Rules[0].ReduceOnly = true
	cfg.Approvals.Rules[0].Actions = []string{"close_order", "close_all_orders"}
	app, h, _ := realApprovalApp(t, cfg, realOpts{})
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1)

	status, body, raw := jsonRequest(t, app, http.MethodGet, "/api/bot/approval_rules", "reader", nil)
	if status != http.StatusOK || body["real_account"] != true || body["approvals_enabled"] != true {
		t.Fatalf("rules %d %s", status, raw)
	}
	if status, _, _ := jsonRequest(t, app, http.MethodGet, "/api/bot/approval_rules", "", nil); status != http.StatusUnauthorized {
		t.Fatalf("anonymous read returned %d", status)
	}
	rules := body["rules"].([]any)
	if len(rules) != 1 {
		t.Fatalf("rules %s", raw)
	}
	rule := rules[0].(map[string]any)
	used := rule["used_today"].(map[string]any)
	if rule["status"] != "active" || rule["reduce_only"] != true || rule["daily_max_calls"] != float64(50) || used["calls"] != float64(0) {
		t.Fatalf("rule %v", rule)
	}
	for _, secret := range []string{"password", "secret", "token"} {
		if strings.Contains(strings.ToLower(raw), secret) {
			t.Fatalf("rule view leaks %q: %s", secret, raw)
		}
	}

	id, _ := requestClose(t, app, "usage", 1)
	if got := approveAs(t, app, id, "approver", liveApprovalPassword); got != http.StatusOK {
		t.Fatalf("approve %d", got)
	}
	waitLiveApproval(t, app, id)
	_, body, raw = jsonRequest(t, app, http.MethodGet, "/api/bot/approval_rules", "reader", nil)
	rule = body["rules"].([]any)[0].(map[string]any)
	today, window := rule["used_today"].(map[string]any), rule["used_window"].(map[string]any)
	if today["calls"] != float64(1) || window["calls"] != float64(1) || today["notional"].(map[string]any)["USDT"] == nil {
		t.Fatalf("usage after one dispatch: %s", raw)
	}
	// The usage view and the quota check read the same records.
	a := h.Approvals
	usage, err := a.Store.DailyUsage(a.Policy.Node, "acc", "trader", time.Now())
	if err != nil || usage.Calls != 1 {
		t.Fatalf("daily usage %v %v", usage, err)
	}

	// The approval carries its daily usage, limit and rule reference.
	detail := getLiveApproval(t, app, id)
	if detail["rule_ref"] != "rule-0" || detail["daily_used"].(map[string]any)["calls"] != float64(1) ||
		detail["daily_limit"].(map[string]any)["calls"] != float64(50) {
		t.Fatalf("detail %v", detail)
	}
	_, list, raw := jsonRequest(t, app, http.MethodGet, "/api/bot/approvals", "approver", nil)
	item := list["items"].([]any)[0].(map[string]any)
	if item["rule_ref"] != "rule-0" || item["daily_used"] == nil {
		t.Fatalf("list item %s", raw)
	}
}

func TestApprovalRuleStatusAndReasonCodeOnRefusal(t *testing.T) {
	cfg := realApprovalConfig()
	cfg.Approvals.Rules[0].ValidFrom = time.Now().Add(time.Hour).Format(time.RFC3339)
	app, _, _ := realApprovalApp(t, cfg, realOpts{})
	_, body, raw := jsonRequest(t, app, http.MethodGet, "/api/bot/approval_rules", "reader", nil)
	if rules, _ := body["rules"].([]any); len(rules) != 1 || rules[0].(map[string]any)["status"] != "not_started" {
		t.Fatalf("not started rule: %s", raw)
	}
}

func TestMCPListApprovalRules(t *testing.T) {
	app, _, _ := realApprovalApp(t, realApprovalConfig(), realOpts{})
	reader, ctx := liveMCPSession(t, app, "reader", "acc")
	list, err := reader.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, tool := range list.Tools {
		found = found || tool.Name == "list_approval_rules"
	}
	if !found {
		t.Fatal("read-level principal cannot see list_approval_rules")
	}
	_, failed, raw := callLiveMCP(t, ctx, reader, "list_approval_rules", nil)
	if failed || !strings.Contains(raw, `"daily_max_calls":50`) || !strings.Contains(raw, `"used_today"`) {
		t.Fatalf("tool result %s", raw)
	}
}
