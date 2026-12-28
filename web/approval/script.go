package approval

import (
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
)

// ScriptRequest is what a paired API key asks a human to approve about a script.
type ScriptRequest struct {
	// Action is config.ActionScriptPreAuth or config.ActionScriptChange.
	Action  string
	Symbols []string
	// Carrier, MaxCost and DailyNotional are the limits of a proposed pre-authorization.
	Carrier                string
	MaxCost, DailyNotional float64
}

// ScriptRule returns the approval rule that lets the key file req, or why it may not: nothing is allowlisted
// by default. The rule's symbol list bounds every request, and its strategy list and notional caps bound a
// pre-authorization. Callers ask again at approval time, so a rule, a role or a level lowered in between counts.
func (a *Service) ScriptRule(keyID, account string, req ScriptRequest) (*config.LiveMCPApprovalRule, string) {
	applicant := config.PairedPrincipal(keyID)
	missing := "action is not allowlisted for this principal and account (an approval rule must name " + applicant + " or " +
		config.PairedKeysPrincipal + " with action " + req.Action + ", and the key needs the trade level)"
	if a == nil || !a.EnvOK() || a.Blocked() {
		return nil, missing
	}
	rule := a.Rule(Record{Node: a.Policy.Node, Account: account, Applicant: applicant, Action: req.Action})
	switch {
	case rule == nil:
		return nil, missing
	case !rule.ActiveAt(time.UnixMilli(a.ports.NowMS())):
		return nil, "the approval rule is not active"
	}
	for _, symbol := range req.Symbols {
		if !slices.Contains(rule.Pairs, symbol) || len(rule.AllowSymbols) > 0 && !slices.Contains(rule.AllowSymbols, symbol) {
			return nil, "symbol " + symbol + " is not allowlisted by the approval rule"
		}
	}
	if req.Action != config.ActionScriptPreAuth {
		return rule, ""
	}
	if !slices.Contains(rule.Strategies, req.Carrier) {
		return nil, "carrier must name one of the approval rule's strategies: " + strings.Join(rule.Strategies, ", ")
	}
	for _, symbol := range req.Symbols {
		_, quote, _, _ := core.SplitSymbol(symbol)
		if limit := rule.MaxOrder[quote]; !PositiveFinite(limit) || req.MaxCost > limit {
			return nil, "max_cost exceeds the approval rule's max_order for " + quote
		}
		if limit, ok := rule.DailyMaxNotional[quote]; len(rule.DailyMaxNotional) > 0 && (!ok || req.DailyNotional > limit) {
			return nil, "daily_max_notional exceeds the approval rule's daily_max_notional for " + quote
		}
	}
	return rule, ""
}
