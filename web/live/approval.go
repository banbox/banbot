package live

import (
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/approval"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

func (h *apiHandlers) initApprovals(cfg config.LiveMCPConfig) {
	h.initKillSwitch()
	policy := cfg.Approvals
	if !cfg.Enable || !policy.Enable || !approval.ValidNode(policy.Node) || h.deps.Core == nil || h.deps.Config == nil {
		return
	}
	real := !h.approvalDryRun()
	realAccount := ""
	if real {
		if policy.Rules, realAccount = h.realApprovalPolicy(cfg); realAccount == "" {
			return
		}
	}
	view := h.configView()
	if view == nil || view.APIServer == nil || !view.APIServer.EnforceLegacyWriteRoles {
		log.Warn("live approvals require api_server.enforce_legacy_write_roles")
		return
	}
	svc, err := approval.New(approval.Options{Policy: policy, Level: liveMCPLevel(cfg.Level), DataDir: h.deps.Config.DataDir(),
		Real: real, RealAccount: realAccount, Notifier: h.deps.Notifications}, approvalPorts{h})
	if err != nil {
		log.Warn("live approval journal unavailable")
		return
	}
	h.approvals = svc
	if real {
		h.remote.SetRealAccountApprovals(true)
		h.approvals.SyncBlockMarker()
		log.Warn("agent approvals are ENABLED on a real account", zap.String("account", realAccount), zap.Int("rules", len(policy.Rules)))
	}
}

// tradableAccounts lists the accounts that can trade in this runtime.
func (h *apiHandlers) tradableAccounts() []string {
	var names []string
	for name, acc := range h.deps.AccountConfigs() {
		if acc != nil && !acc.NoTrade {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// realApprovalPolicy applies the real-account switch: every prerequisite must hold and every rule must carry the
// hard limits, otherwise approvals stay off (prerequisites) or the rule is not loaded (limits). It returns the
// accepted rules and the single account, or "" when approvals must stay closed.
func (h *apiHandlers) realApprovalPolicy(cfg config.LiveMCPConfig) ([]config.LiveMCPApprovalRule, string) {
	view := h.configView()
	if !cfg.AllowRealAccount {
		log.Warn("agent approvals stay off on this real account: set api_server.mcp.allow_real_account to opt in")
		return nil, ""
	}
	accounts := h.tradableAccounts()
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
	now := time.Now()
	var rules []config.LiveMCPApprovalRule
	for i, rule := range cfg.Approvals.Rules {
		err := rule.ValidateReal(now)
		if err == nil && rule.Account != accounts[0] {
			err = fmt.Errorf("account must be the only tradable account %q", accounts[0])
		}
		if err != nil {
			log.Warn("real-account approval rule rejected", zap.Int("rule", i), zap.String("principal", rule.Principal), zap.Error(err))
			continue
		}
		rules = append(rules, rule)
	}
	if len(rules) == 0 {
		log.Warn("agent approvals stay off on this real account: no rule satisfies the real-account requirements")
		return nil, ""
	}
	return rules, accounts[0]
}

// approvalDryRun reports a paper (dry_run) runtime. Scripts and other callers rely on this exact meaning.
// approvalDryRun reports a paper (dry_run) runtime. Scripts and other callers rely on this exact meaning.
func (h *apiHandlers) approvalDryRun() bool {
	return h.deps.Core != nil && h.deps.Core.EnvKind() == core.EnvDryRun && !h.deps.Core.IsReal()
}

// approvalEnvOK is the gate for the approval service: dry_run always, a real account only once initApprovals
// accepted it (allow_real_account and every prerequisite).
func (h *apiHandlers) approvalEnvOK() bool {
	if a := h.approvals; a != nil {
		return a.EnvOK()
	}
	return h.approvalDryRun()
}

// approvalPorts adapts the live handlers to the runtime services the approval domain needs.
type approvalPorts struct{ h *apiHandlers }

func (p approvalPorts) Remote() approval.Remote       { return p.h.remote }
func (p approvalPorts) Users() []*config.UserConfig   { return p.h.apiUsers() }
func (p approvalPorts) LevelOf(name string) mcp.Level { return liveMCPLevel(name) }
func (p approvalPorts) OpenOrders(account string) (map[int64]*ormo.InOutOrder, sync.Locker) {
	orders, lock := p.h.openOrders(account)
	if lock == nil {
		return orders, nil
	}
	return orders, lock
}
func (p approvalPorts) OrderQuote(order *ormo.InOutOrder) string {
	h := p.h
	if ins := h.deps.Symbols.BySID(int32(order.Sid)); ins != nil && ins.Symbol == order.Symbol {
		return ins.Quote
	}
	if ins, _ := h.deps.Symbols.Resolve(order.Symbol); ins != nil {
		return ins.Quote
	}
	return ""
}
func (p approvalPorts) Price(pair string) float64  { return p.h.price(pair) }
func (p approvalPorts) PriceSid(sid int32) float64 { return p.h.priceSid(sid) }
func (p approvalPorts) NowMS() int64               { return p.h.nowMS() }
func (p approvalPorts) DefaultAccount() string     { return p.h.deps.DefaultAccount }
func (p approvalPorts) DryRun() bool               { return p.h.approvalDryRun() }
func (p approvalPorts) CoreReady() bool            { return p.h.deps.Core != nil }
func (p approvalPorts) TripKillSwitch(reason, by, account string) {
	p.h.tripKillSwitch(reason, by, account)
}
