package approval

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

func (a *Service) dispatch(record Record, guard *os.File) {
	defer a.workers.Done()
	defer a.active.Delete(record.ID)
	defer func() { <-a.dispatchSlots }()
	defer guard.Close()
	defer func() {
		if recover() != nil {
			// Keep the durable dispatch claim. The action's outcome is unknown.
			LogStoreError("dispatch panic", record.ID)
		}
	}()
	closeIDs := make([]int64, 0, len(record.Preview.Targets))
	approvedTargets := make(map[int64]Target, len(record.Preview.Targets))
	for _, target := range record.Preview.Targets {
		if target.OrderID != 0 {
			closeIDs = append(closeIDs, target.OrderID)
			approvedTargets[target.OrderID] = target
		}
	}
	reason := ""
	var denied *errs.Error
	authorize := func(rule *config.LiveMCPApprovalRule, blocked bool) *errs.Error {
		if denied != nil {
			return denied
		}
		switch {
		case time.Now().UnixMilli() >= record.ExpiresAtMS:
			reason = "approval_expired"
		case core.KillSwitchTripped():
			reason = "kill_switch"
		case !a.EnvOK() || blocked || rule == nil:
			reason = "authorization_changed"
		default:
			return nil
		}
		denied = errs.NewMsg(errs.CodeParamInvalid, "%s", reason)
		return denied
	}
	checkMarker := func(rule *config.LiveMCPApprovalRule) *errs.Error {
		if err := authorize(rule, false); err != nil {
			return err
		}
		return authorize(rule, a.blocked())
	}
	refuse := func(why string) *errs.Error {
		if reason == "" {
			reason = why
		}
		return errs.NewMsg(errs.CodeParamInvalid, "%s", why)
	}
	stale := func() *errs.Error { return refuse("preview_changed") }
	check := func() *errs.Error {
		rule := a.Rule(record)
		if err := checkMarker(rule); err != nil {
			return err
		}
		// The preview is recomputed from the latest prices here, before anything is written.
		if why := a.CurrentCheck(record, rule); why != "" {
			return refuse(why)
		}
		return nil
	}
	cmd := record.RemoteCommand()
	boundary := func(state biz.RemoteMCPDispatchState) *errs.Error {
		var approved, current Target
		var ok bool
		switch {
		case cmd.Action == biz.RemoteActionCloseOrder && state.Order != nil:
			approved = approvedTargets[state.Order.ID]
			current, ok = a.approvalCloseTarget(state.Order)
		case cmd.Action == biz.RemoteActionSetEntryPause && len(record.Preview.Targets) == 1:
			approved = record.Preview.Targets[0]
			current, ok = Target{State: fmt.Sprintf("%d", state.EntryUntilMS)}, true
		case state.Job != nil && len(record.Preview.Targets) == 1:
			approved = record.Preview.Targets[0]
			current, ok = JobTarget(cmd, *state.Job, state.EntryUntilMS)
		}
		if err := authorize(a.Rule(record), false); err != nil {
			return err
		}
		if !ok || !TargetWithin(approved, current) {
			return stale()
		}
		return nil
	}
	admit := func() *errs.Error { return checkMarker(a.Rule(record)) }
	result, err := a.ports.Remote().DispatchApprovedMCP(cmd, record.ID, closeIDs, check, admit, boundary)
	record.Status = "succeeded"
	if result != nil {
		record.Result = &Result{Submitted: result.Submitted, CloseCount: result.CloseNum,
			FailedCount: result.FailNum, EntryUntilMS: result.UntilMS, Targets: result.Targets}
		for i := range record.Result.Targets {
			target := &record.Result.Targets[i]
			if approved, ok := approvedTargets[target.OrderID]; ok {
				target.Pair, target.Strategy = approved.Pair, approved.Strategy
			}
		}
	}
	switch {
	case result != nil && result.FailNum > 0 && result.CloseNum > 0:
		if reason == "" {
			reason = "targets_unconfirmed"
		}
		record.Status, record.Reason = "partial", reason
	case result != nil && slices.ContainsFunc(result.Targets, func(target biz.RemoteCloseOutcome) bool {
		return target.Status == "unknown"
	}):
		record.Status, record.Reason = "unknown", "execution_unconfirmed"
	case reason == "preview_changed":
		record.Status, record.Reason = "stale", reason
	case reason == "approval_expired":
		record.Status, record.Reason = "expired", reason
	case reason != "":
		record.Status, record.Reason = "failed", reason
	case err != nil && err.Code == core.ErrOutOfResource && result == nil:
		record.Status, record.Reason = "failed", "remote_command_limit"
	case err != nil:
		record.Status, record.Reason = "unknown", "execution_unconfirmed"
	}
	record.CompletedAtMS = time.Now().UnixMilli()
	if err := a.Store.Transition(record, "dispatching", nil); err != nil {
		LogStoreError("save receipt", record.ID)
		return
	}
	_ = guard.Close()
	_ = os.Remove(guard.Name())
	a.afterDispatch(record)
}

func (a *Service) CurrentCheck(record Record, rule *config.LiveMCPApprovalRule) string {
	current, err := a.ReadPreview(record)
	if err != nil || record.Fingerprint == "" || record.Fingerprint != Fingerprint(record.Action, record.Command) ||
		record.Fingerprint != Fingerprint(record.Action, record.Preview.Parameters) ||
		!PreviewWithin(record.Preview, current) {
		return "preview_changed"
	}
	now := time.Now()
	if v := Violation(rule, record.Action, current, now); v != "" {
		return "rule_" + v
	}
	if v := Violation(rule, record.Action, record.Preview, now); v != "" {
		return "rule_" + v
	}
	return ""
}

func (a *Service) CurrentWithin(record Record, rule *config.LiveMCPApprovalRule) bool {
	return a.CurrentCheck(record, rule) == ""
}

func (a *Service) Notify(event string, r Record, detail string) {
	if a == nil || !a.Real {
		return
	}
	text := Summary(r)
	if detail != "" {
		text += "\n" + detail
	}
	biz.NotifyApproval(a.Notifier, event, r.Account, text, map[string]any{"approval_id": r.ID, "action": r.Action,
		"applicant": r.Applicant, "status": r.Status})
}

func (a *Service) PrincipalPaused(r Record) string {
	if a == nil || !a.Real {
		return ""
	}
	id, err := a.Store.PausedApproval(a.Policy.Node, r.Account, r.Applicant, r.ID, time.Now(), DispatchTimeout)
	if err != nil {
		LogStoreError("check paused principal", r.ID)
		return "journal_unavailable"
	}
	return id
}

func (a *Service) afterDispatch(r Record) {
	if a == nil {
		return
	}
	event, counted := "dispatch_failed", false
	switch r.Status {
	case "succeeded":
		a.failStreak.Store(0)
		event = "dispatch_succeeded"
	case "unknown":
		event, counted = "unknown", true
	case "partial":
		event, counted = "dispatch_partial", true
	}
	detail := "status=" + r.Status
	if r.Reason != "" {
		detail += " reason=" + r.Reason
	}
	if r.Status == "unknown" {
		detail += "; this principal is paused until an admin verifies the outcome"
	}
	a.Notify(event, r, detail)
	if !counted {
		return
	}
	n := int(a.failStreak.Add(1))
	if limit := a.Policy.FailureTripLimit(a.Real); limit > 0 && n >= limit && !core.KillSwitchTripped() {
		log.Warn("consecutive approval dispatch failures tripped the kill switch", zap.Int("failures", n))
		a.ports.TripKillSwitch(fmt.Sprintf("%d consecutive dispatch failures", n), "system", r.Account)
	}
}

func (a *Service) Rule(r Record) *config.LiveMCPApprovalRule {
	if a == nil || r.Node != a.Policy.Node || r.Account == "" || r.Applicant == "" ||
		a.ports.DefaultAccount() != "" && a.ports.DefaultAccount() != r.Account {
		return nil
	}
	if a.Real && r.Account != a.RealAccount {
		return nil
	}
	level := ActionLevel(r.Action)
	if level == mcp.Read || level > a.Level {
		return nil
	}
	for _, u := range a.ports.Users() {
		if u != nil && u.Username == r.Applicant {
			if _, allowed := u.AccRoles[r.Account]; !allowed || a.ports.LevelOf(u.MCPLevel) < level {
				return nil
			}
			for _, role := range u.AccRoles {
				switch strings.ToLower(role) {
				case "admin", "operate", "trade":
					return nil
				}
			}
			var matched *config.LiveMCPApprovalRule
			for i := range a.Policy.Rules {
				rule := &a.Policy.Rules[i]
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

func (a *Service) blocked() bool {
	if a == nil || core.KillSwitchTripped() {
		return true
	}
	return a.markerBlocked()
}

func (a *Service) markerBlocked() bool {
	if a == nil || a.Policy.Blocked {
		return true
	}
	_, err := os.Lstat(a.blockFile)
	return !errors.Is(err, os.ErrNotExist)
}

func (a *Service) close() {
	if a != nil {
		if a.stopReconcile != nil {
			close(a.stopReconcile)
		}
		a.workers.Wait()
		_ = a.Store.Close()
	}
}
