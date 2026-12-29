package approval

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/biz/control"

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
		case a.kill().Tripped():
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
		return authorize(rule, a.Blocked())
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
	boundary := func(state control.RemoteMCPDispatchState) *errs.Error {
		var approved, current Target
		var ok bool
		switch {
		case cmd.Action == control.RemoteActionCloseOrder && state.Order != nil:
			approved = approvedTargets[state.Order.ID]
			current, ok = a.approvalCloseTarget(state.Order)
		case cmd.Action == control.RemoteActionSetEntryPause && len(record.Preview.Targets) == 1:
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
	reason = refusalReason(reason, result)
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
	case result != nil && slices.ContainsFunc(result.Targets, func(target control.RemoteCloseOutcome) bool {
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
	a.AfterDispatch(record)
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
	if a == nil {
		return
	}
	text := Summary(r)
	if !a.Real {
		text = "[dry run] " + text
	}
	if detail != "" {
		text += "\n" + detail
	}
	link := a.DashboardURL + ApprovalPath(r.ID)
	if event == "requested" {
		text += "\n" + link
	}
	control.NotifyApproval(a.Notifier, event, r.Account, text, map[string]any{"approval_id": r.ID, "action": r.Action,
		"applicant": r.Applicant, "status": r.Status, "approval_url": link, "dry_run": !a.Real})
}

func (a *Service) PrincipalPaused(r Record) string {
	if a == nil || !a.Real {
		return ""
	}
	principal := r.Applicant
	if strings.HasPrefix(principal, config.PairedPrincipalPrefix) {
		// A new key must not lift the pause another key's unresolved outcome caused.
		principal = config.PairedKeysPrincipal
	}
	id, err := a.Store.PausedApproval(a.Policy.Node, r.Account, principal, r.ID, time.Now(), DispatchTimeout)
	if err != nil {
		LogStoreError("check paused principal", r.ID)
		return "journal_unavailable"
	}
	return id
}

func (a *Service) AfterDispatch(r Record) {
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
	if r.Status == "unknown" && a.Real {
		detail += "; this principal is paused until an admin verifies the outcome"
	}
	a.Notify(event, r, detail)
	if !counted {
		return
	}
	n := int(a.failStreak.Add(1))
	if limit := a.Policy.FailureTripLimit(a.Real); limit > 0 && n >= limit && !a.kill().Tripped() {
		log.Warn("consecutive approval dispatch failures tripped the kill switch", zap.Int("failures", n))
		a.ports.TripKillSwitch(fmt.Sprintf("%d consecutive dispatch failures", n), "system", r.Account)
	}
}

// Rule is the rule that lets the applicant of r ask for its action now, or nil. A login user must hold the account
// without any admin, operate or trade role; a paired key holds no role of its own and must still be usable.
func (a *Service) Rule(r Record) *config.LiveMCPApprovalRule {
	rule, _ := a.ruleFor(r)
	return rule
}

// ruleFor is Rule with the reason of a refusal. The reason states only facts about the applicant and the
// rule that applies to it, naming the configuration keys.
func (a *Service) ruleFor(r Record) (*config.LiveMCPApprovalRule, string) {
	no := func(format string, args ...any) (*config.LiveMCPApprovalRule, string) {
		return nil, fmt.Sprintf(format, args...)
	}
	if a == nil || r.Node != a.Policy.Node || r.Account == "" || r.Applicant == "" ||
		a.ports.DefaultAccount() != "" && a.ports.DefaultAccount() != r.Account {
		return no("this robot takes no approvals for the account")
	}
	if a.Real && r.Account != a.RealAccount {
		return no("approvals on a real account serve only the tradable account %q", a.RealAccount)
	}
	level := ActionLevel(r.Action)
	if level == mcp.Read {
		return no("%q is not an action that goes through approvals", r.Action)
	}
	if level > a.Level {
		return no("api_server.mcp.level is %s and %s needs %s", levelName(a.Level), r.Action, levelName(level))
	}
	if strings.HasPrefix(r.Applicant, config.PairedPrincipalPrefix) {
		id := strings.TrimPrefix(r.Applicant, config.PairedPrincipalPrefix)
		key, ok := a.ports.PairedKey(id, r.Account)
		if !ok {
			return no("key %s is revoked, expired, not scoped to the account or its creator no longer administers it", id)
		}
		if key.Level < level {
			return no("key %s may use %s at most (its own level and its creator's mcp_level) and %s needs %s",
				id, levelName(key.Level), r.Action, levelName(level))
		}
		return a.configuredRule(r)
	}
	for _, u := range a.ports.Users() {
		if u != nil && u.Username == r.Applicant {
			if _, allowed := u.AccRoles[r.Account]; !allowed {
				return no("your user has no acc_roles entry for the account")
			}
			if a.ports.LevelOf(u.MCPLevel) < level {
				return no("your user's mcp_level is %s and %s needs %s", levelName(a.ports.LevelOf(u.MCPLevel)), r.Action, levelName(level))
			}
			for _, role := range u.AccRoles {
				switch strings.ToLower(role) {
				case "admin", "operate", "trade":
					return no("approval requests are for users without an admin, operate or trade role in acc_roles; yours has one")
				}
			}
			return a.configuredRule(r)
		}
	}
	return no("the applicant is not a configured user")
}

// configuredRule is the one rule naming the applicant and account, without judging the applicant. A paired key
// without a rule of its own falls under the rule of all paired keys.
func (a *Service) configuredRule(r Record) (*config.LiveMCPApprovalRule, string) {
	var own, group []*config.LiveMCPApprovalRule
	paired := strings.HasPrefix(r.Applicant, config.PairedPrincipalPrefix)
	for i := range a.Policy.Rules {
		rule := &a.Policy.Rules[i]
		switch {
		case rule.Account != r.Account:
		case rule.Principal == r.Applicant:
			own = append(own, rule)
		case paired && rule.Principal == config.PairedKeysPrincipal:
			group = append(group, rule)
		}
	}
	if len(own) == 0 {
		own = group
	}
	names := r.Applicant
	if paired {
		names += " or " + config.PairedKeysPrincipal
	}
	if len(own) == 0 {
		hint := ""
		if a.Real {
			hint = "; on a real account a rule without every required limit is not loaded (see the server log)"
		}
		return nil, fmt.Sprintf("no rule in api_server.mcp.approvals.rules names %s for account %q (an approval rule must name %s)%s",
			r.Applicant, r.Account, names, hint)
	}
	rule := own[0]
	prefix := "the rule for " + rule.Principal + " in api_server.mcp.approvals.rules"
	switch {
	case len(own) > 1:
		return nil, fmt.Sprintf("%d rules in api_server.mcp.approvals.rules name %s for the account; keep one", len(own), rule.Principal)
	case !slices.Contains(rule.Actions, r.Action):
		return nil, fmt.Sprintf("%s lacks %s in actions", prefix, r.Action)
	case rule.MaxCalls <= 0 || rule.MaxCalls > 600:
		return nil, fmt.Sprintf("%s has max_calls %d; it must be in 1..600", prefix, rule.MaxCalls)
	case rule.MaxInFlight <= 0 || rule.MaxInFlight > 8:
		return nil, fmt.Sprintf("%s has max_in_flight %d; it must be in 1..8", prefix, rule.MaxInFlight)
	}
	return rule, ""
}

func levelName(level mcp.Level) string {
	switch level {
	case mcp.Trade:
		return "trade"
	case mcp.Operate:
		return "operate"
	}
	return "read"
}

// refusalReason names a dispatch whose entry the order manager dropped: nothing was placed, so it failed for sure.
func refusalReason(reason string, result *control.RemoteMCPResult) string {
	if reason == "" && result != nil && result.Rejected != "" {
		return "entry_rejected"
	}
	return reason
}
