package approval

import (
	"fmt"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
)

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

func (a *Service) operationStatus(r Record) (string, string) {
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

func (a *Service) View(r Record) map[string]any {
	r = a.Settled(r)
	status, reason := a.operationStatus(r)
	view := map[string]any{"id": r.ID, "node": r.Node, "account": r.Account, "action": r.Action, "applicant": r.Applicant,
		"status": status, "created_at_ms": r.CreatedAtMS, "expires_at_ms": r.ExpiresAtMS, "preview": r.Preview}
	if r.Approver != "" {
		view["approver"] = r.Approver
	}
	if reason != "" {
		view["reason"] = reason
		view["reason_code"] = ReasonCode(reason)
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
				*Result
				EntryUntilMS int64 `json:"entry_until_ms"`
			}{r.Result, r.Result.EntryUntilMS}
		}
	}
	if r.Reconciliation != nil {
		view["reconciliation"] = r.Reconciliation
	}
	return view
}

func (a *Service) approvalDetail(r Record) map[string]any {
	view := a.approvalView(r)
	hasOrderConclusion := r.Reconciliation != nil && r.Reconciliation.Source == "order_manager"
	if r.DispatchedAtMS == 0 || (!hasOrderConclusion && view["status"] != "unknown" && view["status"] != "partial") {
		return view
	}
	evidence := a.approvalOrderEvidence(r)
	if len(evidence) > 0 {
		view["evidence"] = evidence
	}
	return view
}

func (a *Service) approvalOrderEvidence(r Record) []biz.RemoteApprovalEvidence {
	if !ValidID(r.ID) {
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
		if item, ok := a.ports.Remote().MCPApprovalEvidence(r.Account, target.Strategy, id, target.OrderID); ok {
			evidence = append(evidence, item)
		}
	}
	return evidence
}

func (a *Service) approvalRulesView(account string) map[string]any {
	view := map[string]any{"account": account, "real_account": a != nil && a.Real,
		"approvals_enabled": a != nil && a.EnvOK() && !a.blocked(),
		"kill_switch":       core.KillSwitch(), "slippage_buffer": a.Slippage(),
		"ttl_seconds": int(TTL / time.Second), "window_seconds": int(Window / time.Second)}
	rules := make([]map[string]any, 0)
	if a != nil {
		now := time.Now()
		for i, rule := range a.Policy.Rules {
			if rule.Account != account {
				continue
			}
			item := RuleItem(i, rule, now)
			item["used_today"], item["used_window"] = a.approvalRuleUsage(rule, now)
			rules = append(rules, item)
		}
	}
	view["rules"] = rules
	return view
}

func (a *Service) approvalRuleUsage(rule config.LiveMCPApprovalRule, now time.Time) (today, window Usage) {
	today, window = Usage{Notional: map[string]float64{}}, Usage{Notional: map[string]float64{}}
	if a == nil {
		return
	}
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

func (a *Service) approvalRuleIndex(rule *config.LiveMCPApprovalRule) int {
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

func (a *Service) approvalView(r Record) map[string]any {
	view := a.View(r)
	rule := a.Rule(r)
	var ref any
	var limit any
	if idx := a.approvalRuleIndex(rule); idx >= 0 {
		ref = RuleRefID(idx)
		var calls any
		if rule.DailyMaxCalls > 0 {
			calls = rule.DailyMaxCalls
		}
		if calls != nil || len(rule.DailyMaxNotional) > 0 {
			limit = map[string]any{"notional": nilIfEmptyMap(rule.DailyMaxNotional), "calls": calls}
		}
	}
	view["rule_ref"], view["daily_limit"] = ref, limit
	used := Usage{Notional: map[string]float64{}}
	if r.Applicant != "" {
		if u, err := a.Store.DailyUsage(r.Node, r.Account, r.Applicant, time.Now()); err != nil {
			LogStoreError("daily usage", r.ID)
		} else {
			used = u
		}
	}
	view["daily_used"] = used
	return view
}
