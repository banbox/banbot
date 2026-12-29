package approval

import (
	"errors"
	"fmt"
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
		"dispatch_interrupted", "remote_command_limit", "entry_rejected":
		return strings.TrimPrefix(reason, "rule_")
	}
	return "other"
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

// RuleView is one approval rule with its usage.
type RuleView struct {
	ID               string                       `json:"id"`
	Index            int                          `json:"index"`
	Principal        string                       `json:"principal"`
	Account          string                       `json:"account"`
	Actions          []string                     `json:"actions"`
	Pairs            []string                     `json:"pairs"`
	Strategies       []string                     `json:"strategies"`
	MaxOrder         map[string]float64           `json:"max_order"`
	MaxCumulative    map[string]float64           `json:"max_cumulative"`
	DailyMaxNotional map[string]float64           `json:"daily_max_notional"`
	DailyMaxCalls    *int                         `json:"daily_max_calls"`
	MaxCalls         int                          `json:"max_calls"`
	MaxInFlight      int                          `json:"max_in_flight"`
	ValidFromMS      *int64                       `json:"valid_from_ms"`
	ValidUntilMS     *int64                       `json:"valid_until_ms"`
	ReduceOnly       bool                         `json:"reduce_only"`
	AllowSymbols     []string                     `json:"allow_symbols"`
	AllowParams      map[string]config.ParamRange `json:"allow_params"`
	Status           string                       `json:"status"`
	UsedToday        Usage                        `json:"used_today"`
	UsedWindow       Usage                        `json:"used_window"`
}

// RuleItem converts a configured rule to its view (usage is filled by the caller).
func RuleItem(index int, rule config.LiveMCPApprovalRule, now time.Time) RuleView {
	v := RuleView{ID: RuleRefID(index), Index: index, Principal: rule.Principal, Account: rule.Account,
		Actions: rule.Actions, Pairs: rule.Pairs, Strategies: rule.Strategies, MaxOrder: rule.MaxOrder,
		MaxCumulative: rule.MaxCumulative, MaxCalls: rule.MaxCalls, MaxInFlight: rule.MaxInFlight,
		ReduceOnly: rule.ReduceOnly, Status: RuleStatus(rule, now)}
	if len(rule.DailyMaxNotional) > 0 {
		v.DailyMaxNotional = rule.DailyMaxNotional
	}
	if rule.DailyMaxCalls > 0 {
		v.DailyMaxCalls = &rule.DailyMaxCalls
	}
	if len(rule.AllowSymbols) > 0 {
		v.AllowSymbols = rule.AllowSymbols
	}
	if len(rule.AllowParams) > 0 {
		v.AllowParams = rule.AllowParams
	}
	if f, u, err := rule.Window(); err == nil {
		if !f.IsZero() {
			ms := f.UnixMilli()
			v.ValidFromMS = &ms
		}
		if !u.IsZero() {
			ms := u.UnixMilli()
			v.ValidUntilMS = &ms
		}
	}
	return v
}

func RuleRefID(index int) string { return "rule-" + strconv.Itoa(index) }

// LimitError is a quota of an approval rule that is used up. It is an ErrLimit, and ErrDaily when Daily is set.
// Key is the rule key (or a fixed limit), Used what already counts against it, without the refused request.
type LimitError struct {
	Key         string
	Limit, Used float64
	Daily       bool
}

func (e *LimitError) Error() string {
	return fmt.Sprintf("%s is %s and %s is already used", e.Key,
		strconv.FormatFloat(e.Limit, 'f', -1, 64), strconv.FormatFloat(e.Used, 'f', -1, 64))
}

func (e *LimitError) Is(target error) bool {
	return target == ErrLimit || e.Daily && target == ErrDaily
}

// limitDetail names the used-up quota behind err, or "". principal is that of the rule, when known.
func limitDetail(err error, principal string) string {
	var limit *LimitError
	if !errors.As(err, &limit) {
		return ""
	}
	out := ": " + limit.Error()
	if principal == config.PairedKeysPrincipal {
		out += " (rule for " + principal + ", counted over paired keys)"
	} else if principal != "" {
		out += " (rule for " + principal + ")"
	}
	return out
}
