package live

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

const (
	approvalTTL        = 2 * time.Minute
	approvalWindow     = time.Hour
	approvalMaxTargets = 100
)

type approvalDispatchLimits struct {
	Window                time.Duration
	MaxCalls, MaxInFlight int
	MaxCumulative         map[string]float64
	// DailyCalls/DailyNotional cap the UTC day. Dispatches that provably did not execute (failed, stale, expired)
	// are released from the quota; unresolved ones (dispatching, unknown) stay charged until reconciled.
	DailyCalls    int
	DailyNotional map[string]float64
}

type approvalCommand struct {
	OrderID      int64              `json:"order_id,omitempty"`
	All          bool               `json:"all,omitempty"`
	Enable       bool               `json:"enabled"`
	DisableHours int                `json:"disable_hours,omitempty"`
	Job          *biz.RemoteJobID   `json:"job,omitempty"`
	Entry        *biz.RemoteEntry   `json:"entry,omitempty"`
	Params       map[string]float64 `json:"params,omitempty"`
}

type approvalTarget struct {
	OrderID   int64   `json:"order_id,omitempty"`
	Pair      string  `json:"pair,omitempty"`
	Strategy  string  `json:"strategy,omitempty"`
	Timeframe string  `json:"timeframe,omitempty"`
	Notional  float64 `json:"notional"`
	Currency  string  `json:"currency,omitempty"`
	State     string  `json:"state"`
	Quantity  float64 `json:"quantity,omitempty"`
}

type approvalPreview struct {
	Parameters approvalCommand    `json:"parameters"`
	Targets    []approvalTarget   `json:"targets"`
	Notional   map[string]float64 `json:"notional"`
}

type approvalResult struct {
	Submitted    bool                     `json:"submitted"`
	CloseCount   int                      `json:"close_count"`
	FailedCount  int                      `json:"failed_count"`
	EntryUntilMS int64                    `json:"entry_until_ms,omitempty"`
	Targets      []biz.RemoteCloseOutcome `json:"targets,omitempty"`
}

type approvalRecord struct {
	ID             string                  `json:"id"`
	Node           string                  `json:"node"`
	Account        string                  `json:"account"`
	Action         string                  `json:"action"`
	Applicant      string                  `json:"applicant"`
	Actor          string                  `json:"actor"`
	IdempotencyKey string                  `json:"idempotency_key"`
	Fingerprint    string                  `json:"fingerprint"`
	Status         string                  `json:"status"`
	Approver       string                  `json:"approver,omitempty"`
	Reason         string                  `json:"reason,omitempty"`
	CreatedAtMS    int64                   `json:"created_at_ms"`
	ExpiresAtMS    int64                   `json:"expires_at_ms"`
	ApprovedAtMS   int64                   `json:"approved_at_ms,omitempty"`
	DispatchedAtMS int64                   `json:"dispatched_at_ms,omitempty"`
	CompletedAtMS  int64                   `json:"completed_at_ms,omitempty"`
	Preview        approvalPreview         `json:"preview"`
	Result         *approvalResult         `json:"result,omitempty"`
	Reconciliation *approvalReconciliation `json:"reconciliation,omitempty"`
	Command        approvalCommand         `json:"command"`
}

type liveApprovals struct {
	policy        config.LiveMCPApprovalConfig
	level         mcp.Level
	store         *approvalStore
	blockFile     string
	dispatchDir   string
	stopReconcile chan struct{}
	active        sync.Map
	dispatchSlots chan struct{}
	passwordSlots chan struct{}
	workers       sync.WaitGroup
	// real marks a real (non dry_run) account that passed every prerequisite; realAccount is its only tradable account.
	real        bool
	realAccount string
	failStreak  atomic.Int32
}

func (h *apiHandlers) initApprovals(cfg config.LiveMCPConfig) {
	h.initKillSwitch()
	policy := cfg.Approvals
	if !cfg.Enable || !policy.Enable || !validApprovalNode(policy.Node) || h.deps.Core == nil || h.deps.Config == nil {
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
	store, err := openApprovalStore(h.deps.Config.DataDir)
	if err != nil {
		log.Warn("live approval journal unavailable")
		return
	}
	h.approvals = &liveApprovals{policy: policy, level: liveMCPLevel(cfg.Level), store: store,
		blockFile:     filepath.Join(h.deps.Config.DataDir, "mcp-approvals.block"),
		dispatchDir:   filepath.Join(h.deps.Config.DataDir, ".live-approval-dispatch"),
		dispatchSlots: make(chan struct{}, 8), passwordSlots: make(chan struct{}, 2),
		real: real, realAccount: realAccount}
	if real {
		h.remote.SetRealAccountApprovals(true)
		h.syncBlockMarker()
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
	if h.approvalDryRun() {
		return true
	}
	a := h.approvals
	return a != nil && a.real && h.deps.Core != nil
}

// approvalSlippage is the buffer added to estimated notionals.
func (h *apiHandlers) approvalSlippage() float64 {
	a := h.approvals
	if a == nil {
		return 0
	}
	return a.policy.Slippage(a.real)
}

func validApprovalNode(node string) bool {
	return len(node) > 0 && len(node) <= 64 && strings.IndexFunc(node, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_')
	}) < 0
}

// blocked is true while the kill switch is tripped, the config sets blocked, or the marker file exists.
func (a *liveApprovals) blocked() bool {
	if a == nil || core.KillSwitchTripped() {
		return true
	}
	return a.markerBlocked()
}

// markerBlocked covers the blocked config key and the mcp-approvals.block marker file.
func (a *liveApprovals) markerBlocked() bool {
	if a == nil || a.policy.Blocked {
		return true
	}
	_, err := os.Lstat(a.blockFile)
	return !errors.Is(err, os.ErrNotExist)
}

func (a *liveApprovals) close() {
	if a != nil {
		if a.stopReconcile != nil {
			close(a.stopReconcile)
		}
		a.workers.Wait()
		_ = a.store.close()
	}
}

func (h *apiHandlers) approvalRule(r approvalRecord) *config.LiveMCPApprovalRule {
	a := h.approvals
	if a == nil || r.Node != a.policy.Node || r.Account == "" || r.Applicant == "" ||
		h.deps.DefaultAccount != "" && h.deps.DefaultAccount != r.Account {
		return nil
	}
	if a.real && r.Account != a.realAccount {
		return nil
	}
	level := approvalActionLevel(r.Action)
	if level == mcp.Read || level > a.level {
		return nil
	}
	for _, u := range h.apiUsers() {
		if u != nil && u.Username == r.Applicant {
			if _, allowed := u.AccRoles[r.Account]; !allowed || liveMCPLevel(u.MCPLevel) < level {
				return nil
			}
			for _, role := range u.AccRoles {
				switch strings.ToLower(role) {
				case "admin", "operate", "trade":
					return nil
				}
			}
			var matched *config.LiveMCPApprovalRule
			for i := range a.policy.Rules {
				rule := &a.policy.Rules[i]
				if rule.Principal == r.Applicant && rule.Account == r.Account {
					if matched != nil || !slices.Contains(rule.Actions, r.Action) || rule.MaxCalls <= 0 || rule.MaxCalls > 600 ||
						rule.MaxInFlight <= 0 || rule.MaxInFlight > 8 {
						return nil
					}
					matched = rule
				}
			}
			return matched
		}
	}
	return nil
}

func approvalActionLevel(action string) mcp.Level {
	switch action {
	case "pause_entries", "resume_entries", "close_order":
		return mcp.Operate
	case "close_all_orders", "force_enter", "set_job_params", "enable_job", "disable_job":
		return mcp.Trade
	default:
		return mcp.Read
	}
}

func approvalAllowed(rule *config.LiveMCPApprovalRule, p approvalPreview) bool {
	return approvalViolation(rule, "", p, time.Now()) == ""
}

// approvalViolation returns "" when the preview fits the rule, otherwise a short code naming the first broken
// limit. Quotas that depend on past dispatches (daily calls/notional, rolling window) live in the store
// transaction, not here.
func approvalViolation(rule *config.LiveMCPApprovalRule, action string, p approvalPreview, now time.Time) string {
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
			if !positiveFinite(limit) || !positiveFinite(cumulative) || t.Notional > limit {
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

func positiveFinite(value float64) bool { return value > 0 && !math.IsInf(value, 0) }

func approvalFingerprint(action string, cmd approvalCommand) string {
	payload, err := json.Marshal(struct {
		Action  string
		Command approvalCommand
	}{action, cmd})
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func (r approvalRecord) command() biz.RemoteCommand {
	c := r.Command
	cmd := biz.RemoteCommand{Source: biz.RemoteSourceMCP, Action: r.Action, Account: r.Account, Principal: r.Applicant,
		Actor: r.Actor, Idempotency: r.IdempotencyKey, OrderID: c.OrderID, All: c.All,
		Enable: c.Enable, DisableHours: c.DisableHours, Params: c.Params}
	switch r.Action {
	case "close_all_orders":
		cmd.Action = biz.RemoteActionCloseOrder
	case "pause_entries", "resume_entries":
		cmd.Action = biz.RemoteActionSetEntryPause
	case "enable_job", "disable_job":
		cmd.Action = biz.RemoteActionSetJobEnabled
	}
	if c.Job != nil {
		cmd.Job = *c.Job
	}
	if c.Entry != nil {
		cmd.Entry = *c.Entry
	}
	return cmd
}

// settled returns r, re-read from the store when it says "dispatching" although no dispatch goroutine is
// running. The record a caller holds may predate the end of a dispatch that finished since: the goroutine commits
// the receipt first and only then leaves a.active, so a missing goroutine observed now makes the store's current
// row final, and a row that still reads "dispatching" is a really interrupted dispatch.
func (a *liveApprovals) settled(r approvalRecord) approvalRecord {
	if r.Status != "dispatching" {
		return r
	}
	if _, running := a.active.Load(r.ID); running {
		return r
	}
	if current, err := a.store.get(r.Node, r.Account, r.ID); err == nil {
		return current
	}
	return r
}

func (a *liveApprovals) operationStatus(r approvalRecord) (string, string) {
	r = a.settled(r)
	status, reason := r.Status, r.Reason
	if status == "pending" && time.Now().UnixMilli() >= r.ExpiresAtMS {
		status = "expired"
	}
	if status == "dispatching" {
		if _, running := a.active.Load(r.ID); !running {
			status, reason = "unknown", "dispatch_interrupted"
		}
	}
	return status, reason
}

func (a *liveApprovals) view(r approvalRecord) map[string]any {
	r = a.settled(r)
	status, reason := a.operationStatus(r)
	view := map[string]any{"id": r.ID, "node": r.Node, "account": r.Account, "action": r.Action, "applicant": r.Applicant,
		"status": status, "created_at_ms": r.CreatedAtMS, "expires_at_ms": r.ExpiresAtMS, "preview": r.Preview}
	if r.Approver != "" {
		view["approver"] = r.Approver
	}
	if reason != "" {
		view["reason"] = reason
		view["reason_code"] = approvalReasonCode(reason)
	}
	if r.ApprovedAtMS > 0 {
		view["approved_at_ms"] = r.ApprovedAtMS
	}
	if r.DispatchedAtMS > 0 {
		view["dispatched_at_ms"] = r.DispatchedAtMS
	}
	if r.CompletedAtMS > 0 {
		view["completed_at_ms"] = r.CompletedAtMS
	}
	if r.Result != nil {
		view["result"] = r.Result
		if status == "succeeded" && r.Action == "resume_entries" {
			view["result"] = struct {
				*approvalResult
				EntryUntilMS int64 `json:"entry_until_ms"`
			}{r.Result, r.Result.EntryUntilMS}
		}
	}
	if r.Reconciliation != nil {
		view["reconciliation"] = r.Reconciliation
	}
	return view
}

func (h *apiHandlers) approvalDetail(r approvalRecord) map[string]any {
	view := h.approvalView(r)
	hasOrderConclusion := r.Reconciliation != nil && r.Reconciliation.Source == "order_manager"
	if r.DispatchedAtMS == 0 || (!hasOrderConclusion && view["status"] != "unknown" && view["status"] != "partial") {
		return view
	}
	evidence := h.approvalOrderEvidence(r)
	if len(evidence) > 0 {
		view["evidence"] = evidence
	}
	return view
}

func (h *apiHandlers) approvalOrderEvidence(r approvalRecord) []biz.RemoteApprovalEvidence {
	if !validApprovalID(r.ID) {
		return nil
	}
	var evidence []biz.RemoteApprovalEvidence
	for _, target := range r.Preview.Targets {
		id := "approval/" + r.ID
		if target.OrderID > 0 {
			id = fmt.Sprintf("%s/%d", id, target.OrderID)
		} else if r.Action != "force_enter" {
			continue
		}
		if item, ok := h.remote.MCPApprovalEvidence(r.Account, target.Strategy, id, target.OrderID); ok {
			evidence = append(evidence, item)
		}
	}
	return evidence
}

func validApprovalKey(key string) bool {
	return len(key) > 0 && len(key) <= 128 && strings.IndexFunc(key, func(r rune) bool {
		return unicode.IsControl(r) || unicode.IsSpace(r)
	}) < 0
}

func logApprovalStoreError(operation string, id string) {
	log.Warn("live approval journal operation failed", zap.String("operation", operation), zap.String("approval_id", id))
}
