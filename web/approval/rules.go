package approval

import (
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
)

func ReasonCode(reason string) string {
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

func RuleStatus(rule config.LiveMCPApprovalRule, now time.Time) string {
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

func RuleWindowMS(rule config.LiveMCPApprovalRule) (from, until any) {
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

func RuleItem(index int, rule config.LiveMCPApprovalRule, now time.Time) map[string]any {
	from, until := RuleWindowMS(rule)
	var dailyCalls any
	if rule.DailyMaxCalls > 0 {
		dailyCalls = rule.DailyMaxCalls
	}
	var params any
	if len(rule.AllowParams) > 0 {
		params = rule.AllowParams
	}
	return map[string]any{"id": RuleRefID(index), "index": index, "principal": rule.Principal, "account": rule.Account,
		"actions": rule.Actions, "pairs": rule.Pairs, "strategies": rule.Strategies,
		"max_order": rule.MaxOrder, "max_cumulative": rule.MaxCumulative,
		"daily_max_notional": nilIfEmptyMap(rule.DailyMaxNotional), "daily_max_calls": dailyCalls,
		"max_calls": rule.MaxCalls, "max_in_flight": rule.MaxInFlight,
		"valid_from_ms": from, "valid_until_ms": until, "reduce_only": rule.ReduceOnly,
		"allow_symbols": nilIfEmpty(rule.AllowSymbols), "allow_params": params,
		"status": RuleStatus(rule, now)}
}

func RuleRefID(index int) string { return "rule-" + strconv.Itoa(index) }
