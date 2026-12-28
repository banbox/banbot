package approval

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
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
	case "close_all_orders", "force_enter", "set_job_params", "enable_job", "disable_job",
		config.ActionScriptPreAuth, config.ActionScriptChange:
		return mcp.Trade
	default:
		return mcp.Read
	}
}

// Violation is the code of the first limit of rule that p breaks, or "".
func Violation(rule *config.LiveMCPApprovalRule, action string, p Preview, now time.Time) string {
	code, _ := violation(rule, action, p, now)
	return code
}

// violation is Violation with the rule key and the offending value of the request.
func violation(rule *config.LiveMCPApprovalRule, action string, p Preview, now time.Time) (string, string) {
	no := func(code, format string, args ...any) (string, string) { return code, fmt.Sprintf(format, args...) }
	if rule == nil {
		return no("no_rule", "no approval rule applies")
	}
	if !rule.ActiveAt(now) {
		return no("rule_not_active", "now is outside valid_from %q to valid_until %q", rule.ValidFrom, rule.ValidUntil)
	}
	if rule.ReduceOnly && action != "" && !slices.Contains(config.ApprovalReducingActions, action) {
		return no("reduce_only", "reduce_only is true and %s can add exposure", action)
	}
	for _, t := range p.Targets {
		if t.Pair != "" {
			if !slices.Contains(rule.Pairs, t.Pair) {
				return no("pair_not_allowed", "pair %q is not in pairs (symbols match exactly, a linear contract is like BTC/USDT:USDT)", t.Pair)
			}
			if len(rule.AllowSymbols) > 0 && !slices.Contains(rule.AllowSymbols, t.Pair) {
				return no("symbol_not_allowed", "pair %q is not in allow_symbols", t.Pair)
			}
		}
		if t.Strategy != "" && !slices.Contains(rule.Strategies, t.Strategy) {
			return no("strategy_not_allowed", "strategy %q is not in strategies", t.Strategy)
		}
		if t.Currency != "" {
			limit, cumulative := rule.MaxOrder[t.Currency], rule.MaxCumulative[t.Currency]
			switch {
			case !PositiveFinite(limit):
				return no("order_limit", "max_order has no positive limit for %s", t.Currency)
			case !PositiveFinite(cumulative):
				return no("order_limit", "max_cumulative has no positive limit for %s", t.Currency)
			case t.Notional > limit:
				return no("order_limit", "an order of %.8g %s exceeds max_order %.8g", t.Notional, t.Currency, limit)
			}
		}
	}
	for _, currency := range slices.Sorted(maps.Keys(p.Notional)) {
		value := p.Notional[currency]
		if math.IsNaN(value) || math.IsInf(value, 0) || value > rule.MaxCumulative[currency] {
			return no("cumulative_limit", "%.8g %s exceeds max_cumulative %.8g", value, currency, rule.MaxCumulative[currency])
		}
		if len(rule.DailyMaxNotional) > 0 && value > rule.DailyMaxNotional[currency] {
			return no("daily_limit", "%.8g %s exceeds daily_max_notional %.8g", value, currency, rule.DailyMaxNotional[currency])
		}
	}
	if len(rule.AllowParams) > 0 {
		for _, name := range slices.Sorted(maps.Keys(p.Parameters.Params)) {
			value := p.Parameters.Params[name]
			allowed, ok := rule.AllowParams[name]
			if !ok {
				return no("param_not_allowed", "parameter %q is not in allow_params", name)
			}
			if value < allowed.Min || value > allowed.Max {
				return no("param_range", "parameter %q = %v is outside allow_params [%v, %v]", name, value, allowed.Min, allowed.Max)
			}
		}
	}
	return "", ""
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
