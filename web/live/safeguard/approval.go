package safeguard

import (
	"context"
	"errors"
	"fmt"
	"github.com/banbox/banbot/biz/control"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/approval"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

func (h *Safeguard) InitApprovals(cfg config.LiveMCPConfig) {
	h.InitKillSwitch()
	policy := cfg.Approvals
	switch {
	case !cfg.Enable:
		h.ApprovalsOff = "api_server.mcp.enable is false"
	case !policy.Enable:
		h.ApprovalsOff = "api_server.mcp.approvals.enable is false"
	case policy.Node == "":
		h.ApprovalsOff = "api_server.mcp.approvals.node is missing"
	case !approval.ValidNode(policy.Node):
		h.ApprovalsOff = fmt.Sprintf("api_server.mcp.approvals.node %q is invalid: use 1-64 letters, digits, - or _", policy.Node)
	case h.Deps.Core == nil || h.Deps.Config == nil:
		h.ApprovalsOff = "the robot runtime is not ready"
	}
	if h.ApprovalsOff != "" {
		return
	}
	real := !h.ApprovalDryRun()
	realAccount := ""
	if real {
		if policy.Rules, realAccount = h.realApprovalPolicy(cfg); realAccount == "" {
			h.ApprovalsOff = "approvals stay off on this real account: it needs api_server.mcp.allow_real_account, one tradable " +
				"account and a rule with every real-account limit (the server log names what is missing)"
			return
		}
	}
	journalOff := "the approval journal is unavailable (see the server log)"
	dir, dirErr := h.approvalDir()
	if dirErr != nil {
		h.ApprovalsOff = journalOff
		log.Warn("live approval journal unavailable")
		return
	}
	svc, err := approval.New(approval.Options{Policy: policy, Level: common.LiveMCPLevel(cfg.Level), DataDir: dir,
		Real: real, RealAccount: realAccount, Notifier: h.Deps.Notifications,
		DashboardURL: cfg.DashboardOrigin()}, approvalPorts{h})
	if err != nil {
		h.ApprovalsOff = journalOff
		log.Warn("live approval journal unavailable")
		return
	}
	h.Approvals = svc
	if real {
		h.Remote.SetRealAccountApprovals(true)
		h.Approvals.SyncBlockMarker()
		log.Warn("agent approvals are ENABLED on a real account", zap.String("account", realAccount), zap.Int("rules", len(policy.Rules)))
		for _, rule := range policy.Rules {
			if rule.Principal == config.PairedKeysPrincipal {
				log.Warn("a real-account approval rule covers every current and future AI client key (principal "+config.PairedKeysPrincipal+")",
					zap.String("account", rule.Account), zap.Strings("actions", rule.Actions))
			}
		}
	}
}

// approvalDir is the directory of this account's approval journal, block marker and dispatch records: the data
// directory itself for a process with one account, and `approvals/<account>` below it when several accounts run in
// one process, so every account keeps its own journal and no two services share a file.
func (h *Safeguard) approvalDir() (string, error) {
	dir := h.Deps.Config.DataDir()
	if len(h.Fleet.Tradable()) <= 1 {
		return dir, nil
	}
	account := h.Deps.DefaultAccount
	if account == "" {
		return "", errors.New("a multi-account approval journal needs the runtime's account")
	}
	dir = filepath.Join(dir, "approvals", account)
	return dir, os.MkdirAll(dir, 0o700)
}

// ownTradableAccounts lists the accounts this runtime trades (its own account configs without no_trade). A robot
// runtime holds exactly one; a process with several accounts runs one runtime, and so one approval service, per
// account.
func (h *Safeguard) ownTradableAccounts() []string {
	var names []string
	for name, acc := range h.Deps.AccountConfigs() {
		if acc != nil && !acc.NoTrade {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// realApprovalPolicy applies the real-account switch for this runtime's account: every prerequisite must hold and
// every rule of the account must carry the hard limits, otherwise approvals stay off (prerequisites) or the rule is
// not loaded (limits). In a process that runs several accounts each account's runtime applies it for itself: the
// rules of the other accounts belong to their runtimes and are skipped here. It returns the accepted rules and the
// account, or "" when approvals must stay closed.
func (h *Safeguard) realApprovalPolicy(cfg config.LiveMCPConfig) ([]config.LiveMCPApprovalRule, string) {
	view := h.ConfigView()
	if !cfg.AllowRealAccount {
		log.Warn("agent approvals stay off on this real account: set api_server.mcp.allow_real_account to opt in")
		return nil, ""
	}
	accounts := h.ownTradableAccounts()
	api := &config.APIServerConfig{}
	if view != nil && view.APIServer != nil {
		copied := *view.APIServer
		api = &copied
	}
	api.MCP = cfg
	if problems := api.RealAccountProblems(len(accounts)); len(problems) > 0 {
		for _, problem := range problems {
			log.Warn("agent approvals stay off on this real account", zap.String("reason", problem))
		}
		return nil, ""
	}
	account := accounts[0]
	others := h.Fleet.Tradable()
	now := time.Now()
	var rules []config.LiveMCPApprovalRule
	for i, rule := range cfg.Approvals.Rules {
		if rule.Account != account && slices.Contains(others, rule.Account) {
			continue // another account of the process: that account's runtime loads it
		}
		err := rule.ValidateReal(now)
		if err == nil && rule.Account != account {
			err = fmt.Errorf("account must be the tradable account %q", account)
		}
		if err != nil {
			log.Warn("real-account approval rule rejected", zap.Int("rule", i), zap.String("principal", rule.Principal), zap.Error(err))
			continue
		}
		rules = append(rules, rule)
	}
	if len(rules) == 0 {
		log.Warn("agent approvals stay off on this real account: no rule satisfies the real-account requirements", zap.String("account", account))
		return nil, ""
	}
	return rules, account
}

// approvalDryRun reports a paper (dry_run) runtime. Scripts and other callers rely on this exact meaning.
// approvalDryRun reports a paper (dry_run) runtime. Scripts and other callers rely on this exact meaning.
func (h *Safeguard) ApprovalDryRun() bool {
	return h.Deps.Core != nil && h.Deps.Core.EnvKind() == core.EnvDryRun && !h.Deps.Core.IsReal()
}

// approvalEnvOK is the gate for the approval service: dry_run always, a real account only once initApprovals
// accepted it (allow_real_account and every prerequisite).
func (h *Safeguard) ApprovalEnvOK() bool {
	if a := h.Approvals; a != nil {
		return a.EnvOK()
	}
	return h.ApprovalDryRun()
}

// approvalPorts adapts the live handlers to the runtime services the approval domain needs.
type approvalPorts struct{ h *Safeguard }

func (p approvalPorts) Remote() approval.Remote { return p.h.Remote }

func (p approvalPorts) Users() []*config.UserConfig { return p.h.ApiUsers() }

func (p approvalPorts) LevelOf(name string) mcp.Level { return common.LiveMCPLevel(name) }

func (p approvalPorts) PairedKey(id, account string) (approval.PairedKey, bool) {
	return p.h.pairedKey(id, account)
}

// PairedKeyLevel is the level a paired key may still write with on account: Read once it is revoked, expired,
// out of scope or its creator no longer administers the account.
func (h *Safeguard) PairedKeyLevel(id, account string) mcp.Level {
	key, ok := h.pairedKey(id, account)
	if !ok {
		return mcp.Read
	}
	return key.Level
}

// pairedKey is the usable paired key behind an agent principal of account: not revoked or expired, scoped to the
// account, and created by a person who still administers it. Its level never exceeds that person's mcp_level.
func (h *Safeguard) pairedKey(id, account string) (approval.PairedKey, bool) {
	store, err := h.ConnectService().Store()
	if err != nil {
		return approval.PairedKey{}, false
	}
	tok, err := store.Lookup(id)
	if err != nil || tok.Audience != pairing.AudienceLive || !tok.InScope(account) {
		return approval.PairedKey{}, false
	}
	for _, u := range h.ApiUsers() {
		if u != nil && u.Username == tok.Owner && strings.EqualFold(u.AccRoles[account], "admin") {
			level := mcp.Read
			switch tok.Level {
			case pairing.LevelOperate:
				level = mcp.Operate
			case pairing.LevelTrade:
				level = mcp.Trade
			}
			return approval.PairedKey{Key: approval.Key{ID: tok.ID, Label: tok.Label, Owner: tok.Owner},
				Level: min(level, common.LiveMCPLevel(u.MCPLevel))}, true
		}
	}
	return approval.PairedKey{}, false
}

func (p approvalPorts) OpenOrders(account string) (map[int64]*ormo.InOutOrder, sync.Locker) {
	orders, lock := p.h.OpenOrders(account)
	if lock == nil {
		return orders, nil
	}
	return orders, lock
}

func (p approvalPorts) OrderQuote(order *ormo.InOutOrder) string {
	h := p.h
	if ins := h.Deps.Symbols.BySID(int32(order.Sid)); ins != nil && ins.Symbol == order.Symbol {
		return ins.Quote
	}
	if ins, _ := h.Deps.Symbols.Resolve(order.Symbol); ins != nil {
		return ins.Quote
	}
	return ""
}

func (p approvalPorts) Price(pair string) float64 { return p.h.Price(pair) }

func (p approvalPorts) PriceSid(sid int32) float64 { return p.h.PriceSid(sid) }

func (p approvalPorts) NowMS() int64 { return p.h.NowMS() }

func (p approvalPorts) DefaultAccount() string { return p.h.Deps.DefaultAccount }

func (p approvalPorts) DryRun() bool { return p.h.ApprovalDryRun() }

func (p approvalPorts) CoreReady() bool { return p.h.Deps.Core != nil }

func (p approvalPorts) Kill() *core.KillSwitch { return p.h.Deps.Kill }

func (p approvalPorts) TripKillSwitch(reason, by, account string) {
	p.h.tripKillSwitch(control.RemoteSourceSystem, reason, by, account)
}

// dashboardLink is path as the caller of ctx can follow it. An MCP client outside the dashboard gets it on the
// configured dashboard origin, or the path with a note saying that none is configured.
func (h *Safeguard) dashboardLink(ctx context.Context, path string) (link, note string) {
	if p, ok := op.PrincipalFrom(ctx); !ok || !p.External {
		return path, ""
	}
	if view := h.ConfigView(); view != nil && view.APIServer != nil {
		if origin := view.APIServer.MCP.DashboardOrigin(); origin != "" {
			return origin + path, ""
		}
	}
	return path, "no dashboard address is configured (api_server.mcp.gateway_link.dashboard_url); " +
		"tell the user to open this path on the bot's dashboard"
}
