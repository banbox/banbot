package mcp

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"
)

func orNone(list []string) string {
	if len(list) == 0 {
		return "none"
	}
	return strings.Join(list, ", ")
}

func onOff(v bool) string {
	if v {
		return "on"
	}
	return "off"
}

func amounts(m map[string]float64) string {
	var out []string
	for _, k := range slices.Sorted(maps.Keys(m)) {
		out = append(out, fmt.Sprintf("%s %g", k, m[k]))
	}
	return orNone(out)
}

// printAccess writes the report in plain words.
func printAccess(w io.Writer, r *accessReport) error {
	var b strings.Builder
	p := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }
	labels := map[string]string{kindPaper: "paper trading", kindTestnet: "exchange testnet", kindReal: "REAL MONEY"}
	p("Workspace: %s", r.DataDir)
	p("Environment: %s (%s)", r.Env, labels[r.Kind])
	address := r.Server.Address
	if address == "" {
		address = "not served"
	}
	p("Dashboard/API: %s (%s); dashboard password: %s", onOff(r.Server.APIEnabled), address, map[bool]string{true: "set", false: "NOT set"}[r.Server.PasswordSet])
	p("MCP: %s, level %s", onOff(r.Server.MCPEnabled), r.Server.MCPLevel)
	p("Approvals: %s, node %q%s", onOff(r.Approvals.Enabled), r.Approvals.Node, map[bool]string{true: " (BLOCKED)"}[r.Approvals.Blocked])
	if r.Server.DashboardURL == "" {
		p("Approval links: relative paths (api_server.mcp.gateway_link.dashboard_url is not set)")
	} else {
		p("Approval links: %s/dash/approvals", r.Server.DashboardURL)
	}
	for _, u := range r.Users {
		var roles []string
		for _, account := range slices.Sorted(maps.Keys(u.Roles)) {
			roles = append(roles, account+":"+u.Roles[account])
		}
		p("User %s: roles %s, keys up to %s", u.Name, orNone(roles), u.MCPLevel)
	}
	if len(r.Keys) == 0 {
		p("Paired keys: none")
	}
	for _, k := range r.Keys {
		p("Key %s %q: level %s, accounts %s, by %s, expires %s (%s)", k.ID, k.Label, k.Level, orNone(k.Scope), k.Owner,
			k.Expires.UTC().Format(time.RFC3339), k.Status)
	}
	for _, a := range r.Accounts {
		p("")
		p("Account %s: approval requests %s", a.Account, map[bool]string{true: "accepted", false: "REFUSED"}[a.ApprovalsOn])
		if len(a.Notification.Channels) == 0 {
			p("  notifications: no channel carries approval_notify, watch /dash/approvals")
		} else {
			p("  notifications: %s", orNone(a.Notification.Channels))
		}
		for _, principal := range a.Principals {
			name := principal.Principal
			if name == "agent:*" {
				name = "agent:* (any key)"
			}
			p("  %s, level up to %s", name, principal.Level)
			p("    may ask for: %s", orNone(principal.Allowed))
			for _, refused := range principal.Refused {
				p("    refused %s: %s", refused.Action, refused.Why)
			}
			if rule := principal.Rule; rule != nil {
				p("    rule %s: pairs %s; strategies %s", rule.Principal, orNone(rule.Pairs), orNone(rule.Strategies))
				p("    per order %s; per hour %s, %d calls, %d in flight", amounts(rule.MaxOrder), amounts(rule.MaxCumulative), rule.MaxCalls, rule.MaxInFlight)
				if rule.DailyMaxCalls > 0 || rule.ValidUntil != "" {
					p("    per day %s, %d calls; valid until %s", amounts(rule.DailyMaxNotional), rule.DailyMaxCalls, rule.ValidUntil)
				}
			}
		}
		p("  script permissions: %s", orNone(a.ScriptActions))
	}
	if r.Live != nil {
		p("")
		p("Running robot %s: %s, MCP endpoint %s", r.Live.URL, map[bool]string{true: "answers", false: "no answer"}[r.Live.Running],
			map[bool]string{true: "present", false: "absent"}[r.Live.MCPMounted])
	}
	p("")
	if len(r.Problems) == 0 {
		p("No problems found.")
	} else {
		p("Problems:")
		for _, problem := range r.Problems {
			where := ""
			if problem.Account != "" {
				where = " [account " + problem.Account + "]"
			}
			p("  %s%s: %s", problem.Severity, where, problem.Message)
		}
	}
	if r.ExpectOK != nil {
		p("")
		p("Expected %s: %s", r.Expect, map[bool]string{true: "works", false: "CANNOT work"}[*r.ExpectOK])
	}
	_, err := io.WriteString(w, b.String())
	return err
}
