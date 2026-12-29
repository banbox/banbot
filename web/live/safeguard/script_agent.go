package safeguard

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/script/signal"
	"github.com/banbox/banbot/web/approval"
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/banbox/cron/v3"
)

// What an AI client may do with scripts. An AI client is a paired API key (agent:<key id>) or a subject of the
// fleet gateway (gateway:<subject>): neither is a person, so both need an approval rule naming them.

const gatewayPrincipalPrefix = "gateway:"

func isAgent(applicant string) bool {
	return strings.HasPrefix(applicant, config.PairedPrincipalPrefix) || strings.HasPrefix(applicant, gatewayPrincipalPrefix)
}

// proposer is the applicant behind the ProposedBy of a rule ("<applicant>/<client>"), "" for a person's own.
func proposer(proposedBy string) string {
	principal, _, _ := strings.Cut(proposedBy, "/")
	return principal
}

// servesSeveralAccounts reports a process whose script registry is shared by more than one account: a change
// approved on one account would change what the others run.
func (h *Safeguard) servesSeveralAccounts() bool {
	return len(h.Fleet.Accounts()) > 1 || len(h.ownTradableAccounts()) > 1
}

const sharedRegistryWhy = "this process serves several accounts and they share one script registry: AI clients cannot change which script version runs; a person has to do it"

// gateScriptChange is scriptmcp.Env.Gate.
func (h *Safeguard) gateScriptChange(ctx context.Context, kind string, requested int) error {
	identity, err := access.McpIdentity(ctx)
	if err != nil {
		return err
	}
	if !isAgent(identity.User) {
		return nil
	}
	if h.servesSeveralAccounts() {
		return notAllowed(sharedRegistryWhy)
	}
	if kind == "activate" && requested <= 0 {
		return &mcp.ToolError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: "version",
			Reason: "name the exact version to activate: an AI client cannot ask for the latest one"}
	}
	return nil
}

// validTriggers refuses trigger text that is not what it looks like, so the approver reads what will run.
func validTriggers(req scriptmcp.ApprovalRequest) error {
	bad := func(field, reason string) error {
		return &mcp.ToolError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: field, Reason: reason}
	}
	for _, symbol := range req.Symbols {
		if symbol == "" || len(symbol) > 64 || mcp.PlainText(symbol) != symbol || strings.TrimSpace(symbol) != symbol {
			return bad("symbols", "a symbol is plain text without control or formatting characters")
		}
	}
	for _, tf := range req.Timeframes {
		if _, err := signal.TFMillis(tf); err != nil || mcp.PlainText(tf) != tf || len(tf) > 8 {
			return bad("timeframes", "expected timeframes like 1m, 1h or 1d")
		}
	}
	if req.Cron != "" {
		// the grammar of the runner's scheduler (cron.WithSeconds)
		parser := cron.NewParser(cron.Second | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
		if _, err := parser.Parse(req.Cron, time.UTC); err != nil || mcp.PlainText(req.Cron) != req.Cron {
			return bad("cron", "expected a cron expression with a seconds field, or a descriptor like @hourly")
		}
	}
	return nil
}

// agentScriptRule returns the approval rule that lets an AI client file req. A person's request passes with no
// rule: it is judged by the roles of the login.
func (h *Safeguard) agentScriptRule(applicant, account string, req approval.ScriptRequest) (*config.LiveMCPApprovalRule, string) {
	if !isAgent(applicant) {
		return nil, ""
	}
	return h.Approvals.ScriptRule(applicant, account, req)
}

// preauthBudget holds all pre-authorizations of an AI client together to its approval rule: under agent:* all
// paired keys share it. It counts the active permissions they proposed and the open proposals in open, and
// returns why it cannot take one more like want.
func (h *Safeguard) preauthBudget(rule *config.LiveMCPApprovalRule, applicant, account string, want control.ScriptPreAuth, open []*ScriptPending) string {
	if want.ReduceOnly {
		return ""
	}
	g := control.ScriptPreAuthOf(h.Deps.Trading)
	if g == nil {
		return "script pre-authorization is not available"
	}
	active, err := g.List(account, "", false)
	if err != nil {
		return "cannot read the pre-authorization rules"
	}
	shared := rule.Principal == config.PairedKeysPrincipal
	counts := func(who string) bool {
		return who == applicant || shared && strings.HasPrefix(who, config.PairedPrincipalPrefix)
	}
	var held []control.ScriptPreAuth
	for _, r := range active {
		if counts(proposer(r.ProposedBy)) {
			held = append(held, r)
		}
	}
	for _, it := range open {
		if it.Rule != nil && it.Account == account && counts(it.Applicant) {
			held = append(held, *it.Rule)
		}
	}
	held = slices.DeleteFunc(held, func(r control.ScriptPreAuth) bool { return r.ReduceOnly })
	count := want.DailyMaxCount
	for _, r := range held {
		count += r.DailyMaxCount
	}
	if rule.DailyMaxCalls <= 0 || want.DailyMaxCount <= 0 || count > rule.DailyMaxCalls {
		return fmt.Sprintf("daily_max_count of all permissions of this AI client would be %d: the approval rule's daily_max_calls is %d", count, rule.DailyMaxCalls)
	}
	for _, symbol := range want.Symbols {
		_, quote, _, _ := core.SplitSymbol(symbol)
		total := want.DailyMaxNotional
		for _, r := range held {
			if slices.ContainsFunc(r.Symbols, func(s string) bool { _, q, _, _ := core.SplitSymbol(s); return q == quote }) {
				total += r.DailyMaxNotional
			}
		}
		if limit := rule.DailyMaxNotional[quote]; !approval.PositiveFinite(limit) || total > limit {
			return fmt.Sprintf("daily_max_notional of all permissions of this AI client would be %g %s: the approval rule's daily_max_notional is %g", total, quote, limit)
		}
	}
	return ""
}

// ruleEnd is when the approval rule expires, zero when it does not.
func ruleEnd(rule *config.LiveMCPApprovalRule) time.Time {
	_, until, err := rule.Window()
	if err != nil {
		return time.Time{}
	}
	return until
}
