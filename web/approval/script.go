package approval

import (
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
)

// ScriptRequest is what an AI client (a paired API key or a gateway subject) asks a human to approve about a
// script.
type ScriptRequest struct {
	// Action is config.ActionScriptPreAuth or config.ActionScriptChange.
	Action  string
	Symbols []string
	// Kind (activate, rollback, disable), Name, Slot and Subs describe a script change. Subs are the pairs the
	// script subscribes to.
	Kind, Name, Slot string
	Subs             []string
	// Carrier, MaxCost and DailyNotional are the limits of a proposed pre-authorization.
	Carrier                string
	MaxCost, DailyNotional float64
}

// ScriptRule returns the approval rule that lets applicant file req, or why it may not: nothing is allowlisted
// by default. The rule's symbol list bounds every request. A signal script must be activated or rolled back
// with symbols that cover what it subscribes to; other slots are not limited by symbols, so the rule must
// list the strategy js:<name>. A pre-authorization is also held to the rule's strategies and notional caps.
// Disabling a script only needs the rule. Callers ask again at approval time, so a rule, a role or a level
// lowered in between counts.
func (a *Service) ScriptRule(applicant, account string, req ScriptRequest) (*config.LiveMCPApprovalRule, string) {
	others := applicant
	if strings.HasPrefix(applicant, config.PairedPrincipalPrefix) {
		others += " or " + config.PairedKeysPrincipal
	}
	missing := "action is not allowlisted for this principal and account (an approval rule must name " + others +
		" with action " + req.Action + ", and the applicant needs the trade level)"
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
	if req.Action == config.ActionScriptChange {
		if req.Kind == "disable" {
			return rule, ""
		}
		if req.Slot != "signal" {
			if !slices.Contains(rule.Strategies, "js:"+req.Name) {
				return nil, "a " + req.Slot + " script is not limited by symbols: the approval rule's strategies must list js:" + req.Name
			}
		} else if len(req.Symbols) == 0 {
			return nil, "name the trigger symbols of the signal script (symbols)"
		} else {
			for _, pair := range req.Subs {
				if !slices.Contains(req.Symbols, pair) {
					return nil, "the script subscribes to " + pair + ", which symbols does not list"
				}
			}
		}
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
	}
	return rule, ""
}
