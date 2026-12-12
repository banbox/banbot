package approval

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

func ActionLevel(action string) mcp.Level {
	switch action {
	case "pause_entries", "resume_entries", "close_order":
		return mcp.Operate
	case "close_all_orders", "force_enter", "set_job_params", "enable_job", "disable_job":
		return mcp.Trade
	default:
		return mcp.Read
	}
}

func Allowed(rule *config.LiveMCPApprovalRule, p Preview) bool {
	return Violation(rule, "", p, time.Now()) == ""
}

func Violation(rule *config.LiveMCPApprovalRule, action string, p Preview, now time.Time) string {
	if rule == nil {
		return "no_rule"
	}
	if !rule.ActiveAt(now) {
		return "rule_not_active"
	}
	if rule.ReduceOnly && action != "" && !slices.Contains(config.ApprovalReducingActions, action) {
		return "reduce_only"
	}
	for _, t := range p.Targets {
		if t.Pair != "" {
			if !slices.Contains(rule.Pairs, t.Pair) {
				return "pair_not_allowed"
			}
			if len(rule.AllowSymbols) > 0 && !slices.Contains(rule.AllowSymbols, t.Pair) {
				return "symbol_not_allowed"
			}
		}
		if t.Strategy != "" && !slices.Contains(rule.Strategies, t.Strategy) {
			return "strategy_not_allowed"
		}
		if t.Currency != "" {
			limit, cumulative := rule.MaxOrder[t.Currency], rule.MaxCumulative[t.Currency]
			if !PositiveFinite(limit) || !PositiveFinite(cumulative) || t.Notional > limit {
				return "order_limit"
			}
		}
	}
	for currency, value := range p.Notional {
		if math.IsNaN(value) || math.IsInf(value, 0) || value > rule.MaxCumulative[currency] {
			return "cumulative_limit"
		}
		if len(rule.DailyMaxNotional) > 0 && value > rule.DailyMaxNotional[currency] {
			return "daily_limit"
		}
	}
	if len(rule.AllowParams) > 0 {
		for name, value := range p.Parameters.Params {
			allowed, ok := rule.AllowParams[name]
			if !ok {
				return "param_not_allowed"
			}
			if value < allowed.Min || value > allowed.Max {
				return "param_range"
			}
		}
	}
	return ""
}

func PositiveFinite(value float64) bool { return value > 0 && !math.IsInf(value, 0) }

func Fingerprint(action string, cmd Command) string {
	payload, err := json.Marshal(struct {
		Action  string
		Command Command
	}{action, cmd})
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func ValidNode(node string) bool {
	return len(node) > 0 && len(node) <= 64 && strings.IndexFunc(node, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_')
	}) < 0
}

func ValidKey(key string) bool {
	return len(key) > 0 && len(key) <= 128 && strings.IndexFunc(key, func(r rune) bool {
		return unicode.IsControl(r) || unicode.IsSpace(r)
	}) < 0
}

func ValidID(id string) bool {
	return len(id) == 32 && strings.IndexFunc(id, func(r rune) bool {
		return !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f')
	}) < 0
}

func LogStoreError(operation string, id string) {
	log.Warn("live approval journal operation failed", zap.String("operation", operation), zap.String("approval_id", id))
}

func Summary(r Record) string {
	var notional []string
	for currency, value := range r.Preview.Notional {
		notional = append(notional, fmt.Sprintf("%s %.4g", currency, value))
	}
	slices.Sort(notional)
	text := fmt.Sprintf("%s id=%s applicant=%s", r.Action, r.ID, r.Applicant)
	if len(r.Preview.Targets) == 1 && r.Preview.Targets[0].Pair != "" {
		text += " pair=" + r.Preview.Targets[0].Pair
	}
	if len(notional) > 0 {
		text += " notional=" + strings.Join(notional, ",")
	}
	return text
}
