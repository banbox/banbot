package live

import (
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/gofiber/fiber/v2"
)

// approvalReasonCode maps a human-readable refusal reason to a stable machine code. The reason text itself is
// unchanged; clients should branch on the code.
func approvalReasonCode(reason string) string {
	switch {
	case reason == "":
		return ""
	case strings.HasPrefix(reason, "principal_paused"):
		return "principal_paused"
	}
	switch strings.TrimPrefix(reason, "rule_") {
	case "kill_switch":
		return "kill_switch"
	case "daily_limit":
		return "daily_limit"
	case "order_limit":
		return "rule_order_limit"
	case "cumulative_limit":
		return "rule_cumulative_limit"
	case "reduce_only":
		return "rule_reduce_only"
	case "not_active", "rule_not_active":
		return "rule_not_active"
	case "symbol_not_allowed", "pair_not_allowed":
		return "rule_symbol"
	case "strategy_not_allowed":
		return "rule_strategy"
	case "param_not_allowed", "param_range":
		return "rule_param"
	case "no_rule":
		return "rule_missing"
	case "preview_changed":
		return "preview_changed"
	case "approval_expired", "authorization_changed", "targets_unconfirmed", "execution_unconfirmed",
		"dispatch_interrupted", "remote_command_limit":
		return strings.TrimPrefix(reason, "rule_")
	}
	return "other"
}

func nilIfEmpty[T any](items []T) any {
	if len(items) == 0 {
		return nil
	}
	return items
}

func nilIfEmptyMap(m map[string]float64) any {
	if len(m) == 0 {
		return nil
	}
	return m
}

func approvalRuleStatus(rule config.LiveMCPApprovalRule, now time.Time) string {
	from, until, err := rule.Window()
	switch {
	case err != nil:
		return "expired"
	case !from.IsZero() && now.Before(from):
		return "not_started"
	case !until.IsZero() && !now.Before(until):
		return "expired"
	}
	return "active"
}

func ruleWindowMS(rule config.LiveMCPApprovalRule) (from, until any) {
	f, u, err := rule.Window()
	if err != nil {
		return nil, nil
	}
	if !f.IsZero() {
		from = f.UnixMilli()
	}
	if !u.IsZero() {
		until = u.UnixMilli()
	}
	return from, until
}

// approvalRulesView is the read-only view of the approval rules that apply to account, with usage taken from
// the same store records the dispatch claim charges. It carries no secrets.
func (h *apiHandlers) approvalRulesView(account string) map[string]any {
	a := h.approvals
	view := map[string]any{"account": account, "real_account": a != nil && a.real,
		"approvals_enabled": a != nil && h.approvalEnvOK() && !a.blocked(),
		"kill_switch":       core.KillSwitch(), "slippage_buffer": h.approvalSlippage(),
		"ttl_seconds": int(approvalTTL / time.Second), "window_seconds": int(approvalWindow / time.Second)}
	rules := make([]map[string]any, 0)
	if a != nil {
		now := time.Now()
		for i, rule := range a.policy.Rules {
			if rule.Account != account {
				continue
			}
			item := approvalRuleItem(i, rule, now)
			item["used_today"], item["used_window"] = h.approvalRuleUsage(rule, now)
			rules = append(rules, item)
		}
	}
	view["rules"] = rules
	return view
}

func approvalRuleItem(index int, rule config.LiveMCPApprovalRule, now time.Time) map[string]any {
	from, until := ruleWindowMS(rule)
	var dailyCalls any
	if rule.DailyMaxCalls > 0 {
		dailyCalls = rule.DailyMaxCalls
	}
	var params any
	if len(rule.AllowParams) > 0 {
		params = rule.AllowParams
	}
	return map[string]any{"id": ruleRefID(index), "index": index, "principal": rule.Principal, "account": rule.Account,
		"actions": rule.Actions, "pairs": rule.Pairs, "strategies": rule.Strategies,
		"max_order": rule.MaxOrder, "max_cumulative": rule.MaxCumulative,
		"daily_max_notional": nilIfEmptyMap(rule.DailyMaxNotional), "daily_max_calls": dailyCalls,
		"max_calls": rule.MaxCalls, "max_in_flight": rule.MaxInFlight,
		"valid_from_ms": from, "valid_until_ms": until, "reduce_only": rule.ReduceOnly,
		"allow_symbols": nilIfEmpty(rule.AllowSymbols), "allow_params": params,
		"status": approvalRuleStatus(rule, now)}
}

func ruleRefID(index int) string { return "rule-" + strconv.Itoa(index) }

// approvalRuleUsage returns the principal's UTC-day and rolling-window usage; both are zero when the journal is
// unreadable so the panel never shows a stale number as fact (the error is logged).
func (h *apiHandlers) approvalRuleUsage(rule config.LiveMCPApprovalRule, now time.Time) (today, window approvalUsage) {
	a := h.approvals
	today, window = approvalUsage{Notional: map[string]float64{}}, approvalUsage{Notional: map[string]float64{}}
	if a == nil {
		return
	}
	if u, err := a.store.dailyUsage(a.policy.Node, rule.Account, rule.Principal, now); err != nil {
		logApprovalStoreError("daily usage", "")
	} else {
		today = u
	}
	if u, err := a.store.windowUsage(a.policy.Node, rule.Account, rule.Principal, approvalWindow, now); err != nil {
		logApprovalStoreError("window usage", "")
	} else {
		window = u
	}
	return
}

// approvalRuleIndex is the position of rule inside the loaded policy, or -1.
func (a *liveApprovals) approvalRuleIndex(rule *config.LiveMCPApprovalRule) int {
	if a == nil || rule == nil {
		return -1
	}
	for i := range a.policy.Rules {
		if &a.policy.Rules[i] == rule {
			return i
		}
	}
	return -1
}

// approvalView is the list/detail/decision view of an approval: the plain record view plus the matched rule and
// the principal's daily usage against it.
func (h *apiHandlers) approvalView(r approvalRecord) map[string]any {
	a := h.approvals
	view := a.view(r)
	rule := h.approvalRule(r)
	var ref any
	var limit any
	if idx := a.approvalRuleIndex(rule); idx >= 0 {
		ref = ruleRefID(idx)
		var calls any
		if rule.DailyMaxCalls > 0 {
			calls = rule.DailyMaxCalls
		}
		if calls != nil || len(rule.DailyMaxNotional) > 0 {
			limit = map[string]any{"notional": nilIfEmptyMap(rule.DailyMaxNotional), "calls": calls}
		}
	}
	view["rule_ref"], view["daily_limit"] = ref, limit
	used := approvalUsage{Notional: map[string]float64{}}
	if r.Applicant != "" {
		if u, err := a.store.dailyUsage(r.Node, r.Account, r.Applicant, time.Now()); err != nil {
			logApprovalStoreError("daily usage", r.ID)
		} else {
			used = u
		}
	}
	view["daily_used"] = used
	return view
}

func (h *apiHandlers) getApprovalRules(c *fiber.Ctx) error {
	return h.withApprovalAccess(c, func(account, _ string, _ bool) error {
		return c.JSON(h.approvalRulesView(account))
	})
}
