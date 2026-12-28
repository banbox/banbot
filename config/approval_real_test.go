package config

import (
	"strings"
	"testing"
	"time"
)

func realRule(now time.Time) LiveMCPApprovalRule {
	return LiveMCPApprovalRule{
		Principal: "agent", Account: "acc", Actions: []string{"close_order", "force_enter"},
		Pairs: []string{"ETH/USDT"}, Strategies: []string{"s"},
		MaxOrder: map[string]float64{"USDT": 100}, MaxCumulative: map[string]float64{"USDT": 500},
		MaxCalls: 10, MaxInFlight: 2, DailyMaxCalls: 5, DailyMaxNotional: map[string]float64{"USDT": 300},
		ValidUntil: now.Add(7 * 24 * time.Hour).Format(time.RFC3339),
	}
}

func TestRealRuleRequirements(t *testing.T) {
	now := time.Now()
	if err := realRule(now).ValidateReal(now); err != nil {
		t.Fatalf("complete rule rejected: %v", err)
	}
	for name, tc := range map[string]struct {
		mutate func(*LiveMCPApprovalRule)
		want   string
	}{
		"no max_order":         {func(r *LiveMCPApprovalRule) { r.MaxOrder = nil }, "max_order"},
		"zero max_order":       {func(r *LiveMCPApprovalRule) { r.MaxOrder = map[string]float64{"USDT": 0} }, "max_order"},
		"no cumulative":        {func(r *LiveMCPApprovalRule) { r.MaxCumulative = nil }, "max_cumulative"},
		"no daily notional":    {func(r *LiveMCPApprovalRule) { r.DailyMaxNotional = nil }, "daily_max_notional"},
		"no daily calls":       {func(r *LiveMCPApprovalRule) { r.DailyMaxCalls = 0 }, "daily_max_calls"},
		"no valid_until":       {func(r *LiveMCPApprovalRule) { r.ValidUntil = "" }, "valid_until is required"},
		"past valid_until":     {func(r *LiveMCPApprovalRule) { r.ValidUntil = now.Add(-time.Hour).Format(time.RFC3339) }, "past"},
		"over 30 days":         {func(r *LiveMCPApprovalRule) { r.ValidUntil = now.Add(31 * 24 * time.Hour).Format(time.RFC3339) }, "30 days"},
		"bad date":             {func(r *LiveMCPApprovalRule) { r.ValidUntil = "tomorrow" }, "RFC3339"},
		"from after until":     {func(r *LiveMCPApprovalRule) { r.ValidFrom = now.Add(30 * 24 * time.Hour).Format(time.RFC3339) }, "after valid_from"},
		"no pairs":             {func(r *LiveMCPApprovalRule) { r.Pairs = nil }, "whitelists"},
		"unknown action":       {func(r *LiveMCPApprovalRule) { r.Actions = []string{"rm_rf"} }, "unknown action"},
		"reduce_only entry":    {func(r *LiveMCPApprovalRule) { r.ReduceOnly = true }, "reduce_only"},
		"in flight too high":   {func(r *LiveMCPApprovalRule) { r.MaxInFlight = 9 }, "max_in_flight"},
		"bad allow_params":     {func(r *LiveMCPApprovalRule) { r.AllowParams = map[string]ParamRange{"x": {Min: 2, Max: 1}} }, "allow_params"},
		"negative daily total": {func(r *LiveMCPApprovalRule) { r.DailyMaxNotional = map[string]float64{"USDT": -1} }, "daily_max_notional"},
	} {
		t.Run(name, func(t *testing.T) {
			rule := realRule(now)
			tc.mutate(&rule)
			err := rule.ValidateReal(now)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to mention %q", err, tc.want)
			}
		})
	}
	edge := realRule(now)
	edge.ValidUntil = now.Add(RealRuleMaxValidity - time.Minute).Format(time.RFC3339)
	if err := edge.ValidateReal(now); err != nil {
		t.Fatalf("29d23h59m must pass: %v", err)
	}
}

func TestRuleActiveWindow(t *testing.T) {
	now := time.Now()
	rule := LiveMCPApprovalRule{ValidFrom: now.Add(time.Hour).Format(time.RFC3339), ValidUntil: now.Add(2 * time.Hour).Format(time.RFC3339)}
	if rule.ActiveAt(now) || !rule.ActiveAt(now.Add(90*time.Minute)) || rule.ActiveAt(now.Add(3*time.Hour)) {
		t.Fatal("window not honoured")
	}
	if !(LiveMCPApprovalRule{}).ActiveAt(now) {
		t.Fatal("a rule without a window is always active (dry_run behavior)")
	}
	if (LiveMCPApprovalRule{ValidUntil: "garbage"}).ActiveAt(now) {
		t.Fatal("an unparsable window must fail closed")
	}
}

func TestRealAccountProblems(t *testing.T) {
	ok := &APIServerConfig{MCP: LiveMCPConfig{Enable: true, AllowRealAccount: true,
		Approvals: LiveMCPApprovalConfig{Enable: true}}}
	if p := ok.RealAccountProblems(1); len(p) != 0 {
		t.Fatalf("unexpected problems %v", p)
	}
	if p := (&APIServerConfig{}).RealAccountProblems(1); len(p) < 3 {
		t.Fatalf("default config must list every unmet prerequisite, got %v", p)
	}
	if p := ok.RealAccountProblems(2); len(p) != 1 || !strings.Contains(p[0], "tradable account") {
		t.Fatalf("multi account problems = %v", p)
	}
	off := *ok
	off.MCP.AllowRealAccount = false
	if p := off.RealAccountProblems(1); len(p) != 1 {
		t.Fatalf("switch off problems = %v", p)
	}
}

func TestApprovalPolicyDefaults(t *testing.T) {
	var c LiveMCPApprovalConfig
	if c.Slippage(false) != 0 || c.Slippage(true) != DefaultRealSlippageBuffer || c.FailureTripLimit(false) != 0 || c.FailureTripLimit(true) != 3 {
		t.Fatal("paper keeps old behavior, real gets the safe defaults")
	}
	c = LiveMCPApprovalConfig{SlippageBuffer: 0.02, MaxConsecutiveFailures: 5}
	if c.Slippage(true) != 0.02 || c.FailureTripLimit(true) != 5 {
		t.Fatal("explicit values win")
	}
	if (LiveMCPApprovalConfig{SlippageBuffer: 0.5}).ValidateStatic() == nil || (LiveMCPApprovalConfig{MaxConsecutiveFailures: -1}).ValidateStatic() == nil {
		t.Fatal("out of range knobs must be rejected")
	}
	srv := &APIServerConfig{MCP: LiveMCPConfig{Approvals: LiveMCPApprovalConfig{SlippageBuffer: 0.5}}}
	if srv.Validate() == nil {
		t.Fatal("Validate must include the approval policy")
	}
}

func TestApprovalRulePairedKeyPrincipals(t *testing.T) {
	for principal, ok := range map[string]bool{
		"trader": true, PairedKeysPrincipal: true, PairedPrincipal("tk_0123abcd"): true,
		"agent:": false, "agent:tk_*": false, "agent:trader": false, "agent:tk_0123": false,
	} {
		if err := (LiveMCPApprovalRule{Principal: principal}).ValidateStatic(); (err == nil) != ok {
			t.Fatalf("principal %q: %v", principal, err)
		}
	}
}

func TestPairedPrefixIsReserved(t *testing.T) {
	for _, principal := range []string{"Agent:*", " agent:*", "agent:* ", "agent\uff1a*", "AGENT:tk_0123abcd", "agent : *", "agent:bob", " trader"} {
		if (LiveMCPApprovalRule{Principal: principal}).ValidateStatic() == nil {
			t.Errorf("principal %q accepted", principal)
		}
	}
	for _, principal := range []string{"agent:*", "agent:tk_0123abcd", "trader", "agent-bot"} {
		if err := (LiveMCPApprovalRule{Principal: principal}).ValidateStatic(); err != nil {
			t.Errorf("principal %q: %v", principal, err)
		}
	}
	for _, name := range []string{"agent:tk_0123abcd", "Agent:me"} {
		if (&APIServerConfig{Users: []*UserConfig{{Username: name}}}).Validate() == nil {
			t.Errorf("user %q accepted", name)
		}
	}
}
