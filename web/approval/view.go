package approval

import (
	"fmt"
	"time"

	acct "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
)

// ResultView is the dispatch result of a record as clients see it.
type ResultView struct {
	Submitted    bool                         `json:"submitted"`
	CloseCount   int                          `json:"close_count"`
	FailedCount  int                          `json:"failed_count"`
	EntryUntilMS *int64                       `json:"entry_until_ms,omitempty"`
	Targets      []control.RemoteCloseOutcome `json:"targets,omitempty"`
}

// DailyLimit is the matched rule's daily cap.
type DailyLimit struct {
	Notional map[string]float64 `json:"notional"`
	Calls    *int               `json:"calls"`
}

// View is the client view of an approval: the record with its effective status and, in the detailed form,
// the matched rule, the principal's daily usage and the order evidence of an unresolved dispatch.
type View struct {
	ID             string                        `json:"id"`
	Node           string                        `json:"node"`
	Account        string                        `json:"account"`
	Action         string                        `json:"action"`
	Applicant      string                        `json:"applicant"`
	Key            *Key                          `json:"key,omitempty"`
	Status         string                        `json:"status"`
	CreatedAtMS    int64                         `json:"created_at_ms"`
	ExpiresAtMS    int64                         `json:"expires_at_ms"`
	Preview        Preview                       `json:"preview"`
	Approver       string                        `json:"approver,omitempty"`
	Reason         string                        `json:"reason,omitempty"`
	ReasonCode     string                        `json:"reason_code,omitempty"`
	ApprovedAtMS   int64                         `json:"approved_at_ms,omitempty"`
	DispatchedAtMS int64                         `json:"dispatched_at_ms,omitempty"`
	CompletedAtMS  int64                         `json:"completed_at_ms,omitempty"`
	Result         *ResultView                   `json:"result,omitempty"`
	Reconciliation *Reconciliation               `json:"reconciliation,omitempty"`
	Evidence       []acct.RemoteApprovalEvidence `json:"evidence,omitempty"`
	RuleRef        *string                       `json:"rule_ref"`
	DailyLimit     *DailyLimit                   `json:"daily_limit"`
	DailyUsed      Usage                         `json:"daily_used"`
}

// Settled returns r, re-read from the store when it says "dispatching" although no dispatch goroutine is
// running. The record a caller holds may predate the end of a dispatch that finished since: the goroutine commits
// the receipt first and only then leaves a.active, so a missing goroutine observed now makes the store's current
// row final, and a row that still reads "dispatching" is a really interrupted dispatch.
func (a *Service) Settled(r Record) Record {
	if r.Status != "dispatching" {
		return r
	}
	if _, running := a.active.Load(r.ID); running {
		return r
	}
	if current, err := a.Store.Get(r.Node, r.Account, r.ID); err == nil {
		return current
	}
	return r
}

// OperationStatus is the effective status and reason of a record (pending past its expiry reads expired, a
// dispatch without a running goroutine reads unknown).
func (a *Service) OperationStatus(r Record) (string, string) {
	r = a.Settled(r)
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

// plainView is the record view without rule and usage details.
func (a *Service) plainView(r Record) View {
	r = a.Settled(r)
	status, reason := a.OperationStatus(r)
	v := View{ID: r.ID, Node: r.Node, Account: r.Account, Action: r.Action, Applicant: r.Applicant, Key: r.Key, Status: status,
		CreatedAtMS: r.CreatedAtMS, ExpiresAtMS: r.ExpiresAtMS, Preview: r.Preview, Approver: r.Approver,
		Reason: reason, ReasonCode: ReasonCode(reason), ApprovedAtMS: r.ApprovedAtMS, DispatchedAtMS: r.DispatchedAtMS,
		CompletedAtMS: r.CompletedAtMS, Reconciliation: r.Reconciliation}
	if r.Result != nil {
		v.Result = &ResultView{Submitted: r.Result.Submitted, CloseCount: r.Result.CloseCount,
			FailedCount: r.Result.FailedCount, Targets: r.Result.Targets}
		// A resumed pause always reports when entries resume, even when that is "now" (0).
		if r.Result.EntryUntilMS != 0 || status == "succeeded" && r.Action == "resume_entries" {
			v.Result.EntryUntilMS = &r.Result.EntryUntilMS
		}
	}
	return v
}

// View is the full client view: status, the matched rule and the applicant's daily usage.
func (a *Service) View(r Record) View {
	v := a.plainView(r)
	rule := a.Rule(r)
	if rule == nil && r.Key != nil && a != nil {
		rule, _ = a.configuredRule(r) // keys are short lived: an old record keeps naming its rule
	}
	if idx := a.ruleIndex(rule); idx >= 0 {
		ref := RuleRefID(idx)
		v.RuleRef = &ref
		var calls *int
		if rule.DailyMaxCalls > 0 {
			calls = &rule.DailyMaxCalls
		}
		if calls != nil || len(rule.DailyMaxNotional) > 0 {
			v.DailyLimit = &DailyLimit{Notional: rule.DailyMaxNotional, Calls: calls}
		}
	}
	v.DailyUsed = Usage{Notional: map[string]float64{}}
	if principal := r.Applicant; principal != "" {
		if rule != nil {
			principal = rule.Principal
		}
		if u, err := a.Store.DailyUsage(r.Node, r.Account, principal, time.Now()); err != nil {
			LogStoreError("daily usage", r.ID)
		} else {
			v.DailyUsed = u
		}
	}
	return v
}

// Detail is View plus the order evidence of a dispatch whose outcome is unresolved.
func (a *Service) Detail(r Record) View {
	v := a.View(r)
	hasOrderConclusion := r.Reconciliation != nil && r.Reconciliation.Source == "order_manager"
	if r.DispatchedAtMS == 0 || (!hasOrderConclusion && v.Status != "unknown" && v.Status != "partial") {
		return v
	}
	v.Evidence = a.OrderEvidence(r)
	return v
}

// OrderEvidence collects the order manager's evidence of an approval's targets.
func (a *Service) OrderEvidence(r Record) []acct.RemoteApprovalEvidence {
	if !ValidID(r.ID) {
		return nil
	}
	var evidence []acct.RemoteApprovalEvidence
	for _, target := range r.Preview.Targets {
		id := "approval/" + r.ID
		if target.OrderID > 0 {
			id = fmt.Sprintf("%s/%d", id, target.OrderID)
		} else if r.Action != "force_enter" {
			continue
		}
		if item, ok := a.ports.Remote().MCPApprovalEvidence(r.Account, target.Strategy, id, target.OrderID); ok {
			evidence = append(evidence, item)
		}
	}
	return evidence
}

// RulesView is the read-only view of the approval rules that apply to account, with usage taken from
// the same store records the dispatch claim charges. It carries no secrets.
type RulesView struct {
	Account          string               `json:"account"`
	RealAccount      bool                 `json:"real_account"`
	ApprovalsEnabled bool                 `json:"approvals_enabled"`
	KillSwitch       core.KillSwitchState `json:"kill_switch"`
	SlippageBuffer   float64              `json:"slippage_buffer"`
	TTLSeconds       int                  `json:"ttl_seconds"`
	WindowSeconds    int                  `json:"window_seconds"`
	Rules            []RuleView           `json:"rules"`
}

// Rules builds the rules view of account.
func (a *Service) Rules(account string, enabled bool) RulesView {
	v := RulesView{Account: account, RealAccount: a != nil && a.Real, ApprovalsEnabled: enabled,
		KillSwitch: a.kill().State(), SlippageBuffer: a.Slippage(),
		TTLSeconds: int(TTL / time.Second), WindowSeconds: int(Window / time.Second), Rules: []RuleView{}}
	if a == nil {
		return v
	}
	now := time.Now()
	for i, rule := range a.Policy.Rules {
		if rule.Account != account {
			continue
		}
		item := RuleItem(i, rule, now)
		item.UsedToday, item.UsedWindow = a.ruleUsage(rule, now)
		v.Rules = append(v.Rules, item)
	}
	return v
}

func (a *Service) ruleUsage(rule config.LiveMCPApprovalRule, now time.Time) (today, window Usage) {
	today, window = Usage{Notional: map[string]float64{}}, Usage{Notional: map[string]float64{}}
	if u, err := a.Store.DailyUsage(a.Policy.Node, rule.Account, rule.Principal, now); err != nil {
		LogStoreError("daily usage", "")
	} else {
		today = u
	}
	if u, err := a.Store.WindowUsage(a.Policy.Node, rule.Account, rule.Principal, Window, now); err != nil {
		LogStoreError("window usage", "")
	} else {
		window = u
	}
	return
}

func (a *Service) ruleIndex(rule *config.LiveMCPApprovalRule) int {
	if a == nil || rule == nil {
		return -1
	}
	for i := range a.Policy.Rules {
		if &a.Policy.Rules[i] == rule {
			return i
		}
	}
	return -1
}
