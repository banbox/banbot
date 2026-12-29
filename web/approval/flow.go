package approval

import (
	"crypto/rand"
	"encoding/hex"
	"errors"

	"net/http"
	"strings"
	"time"

	ctl "github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/web/mcp"
)

// Identity is the authenticated requester of an approval. KeyID is set for a paired API key, whose User is
// config.PairedPrincipal(KeyID).
type Identity struct{ User, Actor, Account, KeyID string }

func forbidden() *mcp.ToolError {
	return &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Reason: "forbidden"}
}

func locked(reason string) *mcp.ToolError {
	return &mcp.ToolError{Code: mcp.CodeForbidden, Status: http.StatusLocked, Stage: "authorization", Reason: reason}
}

func tooMany(reason string) *mcp.ToolError {
	return &mcp.ToolError{Code: mcp.CodeRateLimited, Stage: "limit", Reason: reason}
}

// Request files an approval request for cmd on behalf of who, or returns the earlier request filed with the
// same idempotency key. Nothing is dispatched: an administrator must approve it.
func (a *Service) Request(who Identity, key string, cmd ctl.RemoteCommand) (Record, error) {
	if !ValidKey(key) {
		return Record{}, toolErr("validation", "idempotency_key", "provide a key up to 128 bytes without whitespace or control characters")
	}
	if a.kill().Tripped() {
		return Record{}, toolErr("authorization", "kill_switch", "kill switch tripped: agent writes are stopped until an admin resets it")
	}
	if reason := a.blockedReason(); reason != "" {
		return Record{}, toolErr("authorization", "action", "approvals are disabled or blocked for this account: "+reason)
	}
	now := time.Now()
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return Record{}, toolErr("execution", "action", "approval ID unavailable")
	}
	record := Record{ID: hex.EncodeToString(id[:]), Node: a.Policy.Node, Account: who.Account,
		Applicant: who.User, Actor: who.Actor, IdempotencyKey: key, Status: "pending",
		Action: cmd.Action, CreatedAtMS: now.UnixMilli(), ExpiresAtMS: now.Add(TTL).UnixMilli()}
	switch {
	case who.KeyID != "":
		key, ok := a.ports.PairedKey(who.KeyID, who.Account)
		if !ok || who.User != config.PairedPrincipal(who.KeyID) {
			return Record{}, toolErr("authorization", "principal", "this AI client key cannot file requests for the account")
		}
		record.Key = &key.Key
	case strings.HasPrefix(who.User, config.PairedPrincipalPrefix):
		return Record{}, toolErr("authorization", "principal", "this principal is reserved for paired AI client keys")
	}
	switch cmd.Action {
	case ctl.RemoteActionCloseOrder:
		record.Command = Command{OrderID: cmd.OrderID, All: cmd.All}
		if cmd.All {
			record.Action = "close_all_orders"
		}
	case ctl.RemoteActionForceEnter:
		record.Command = Command{Job: &cmd.Job, Entry: &cmd.Entry}
	case ctl.RemoteActionSetJobParams:
		record.Command = Command{Job: &cmd.Job, Params: cmd.Params}
	case ctl.RemoteActionSetJobEnabled:
		record.Command = Command{Job: &cmd.Job, Enable: cmd.Enable}
		record.Action = "disable_job"
		if cmd.Enable {
			record.Action = "enable_job"
		}
	case ctl.RemoteActionSetEntryPause:
		record.Command = Command{Enable: cmd.Enable, DisableHours: cmd.DisableHours}
		record.Action = "pause_entries"
		if cmd.Enable {
			record.Action = "resume_entries"
		}
	}
	rule, refusal := a.ruleFor(record)
	if rule == nil {
		return Record{}, toolErr("authorization", "action", "action is not allowlisted for this principal and account: "+refusal)
	}
	record.Fingerprint = Fingerprint(record.Action, record.Command)
	if record.Fingerprint == "" {
		return Record{}, toolErr("validation", "action", "invalid command parameters")
	}
	if paused := a.PrincipalPaused(record); paused != "" {
		return Record{}, toolErr("authorization", "principal", "paused: unresolved approval "+paused+" needs admin verification")
	}
	prior, err := a.Store.GetByKey(record)
	if err == nil {
		if prior.Fingerprint != record.Fingerprint {
			return Record{}, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "conflict", Field: "idempotency_key", Reason: "key already used with different parameters"}
		}
		return prior, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return Record{}, toolErr("execution", "action", "approval journal unavailable")
	}
	preview, previewErr := a.ReadPreview(record)
	if previewErr != nil {
		return Record{}, previewErr
	}
	if code, detail := violation(rule, record.Action, preview, now); code != "" {
		record.Preview = preview
		a.Notify("rule_limit", record, "refused: "+code)
		return Record{}, toolErr("authorization", "targets", "target is not allowlisted or exceeds the rule limits ("+code+"): "+
			detail+"; the rule is the one for "+rule.Principal+" in api_server.mcp.approvals.rules")
	}
	record.Preview = preview
	candidateID := record.ID
	record, err = a.Store.Create(record, rule.Principal, Window, rule.MaxCalls, 10)
	switch {
	case errors.Is(err, ErrLimit):
		return Record{}, &mcp.ToolError{Code: mcp.CodeRateLimited, Stage: "rate_limit", Field: "action",
			Reason: "approval request limit reached" + limitDetail(err, rule.Principal)}
	case errors.Is(err, ErrConflict):
		return Record{}, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "conflict", Field: "idempotency_key", Reason: "key already used with different parameters"}
	case err != nil:
		return Record{}, toolErr("execution", "action", "approval journal unavailable")
	}
	if record.ID == candidateID {
		a.Notify("requested", record, "waiting for an admin; expires in 2 minutes; open the approvals page to see full details")
	}
	return record, nil
}

// Lookup returns the record id of account, hiding other applicants' records from non-admins.
func (a *Service) Lookup(account, user string, admin bool, id string) (Record, error) {
	if a == nil || !ValidID(id) {
		return Record{}, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "id", Reason: "approval not found"}
	}
	record, err := a.Store.Get(a.Policy.Node, account, id)
	if err != nil {
		return Record{}, ToolError(err)
	}
	if !admin && record.Applicant != user {
		return Record{}, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "id", Reason: "approval not found"}
	}
	return record, nil
}

// Verify records an administrator's confirmation of an unresolved outcome. authenticate re-checks the
// administrator's password after the cheap checks pass.
func (a *Service) Verify(account, user, id string, admin bool, authenticate func() error) (Record, error) {
	if !admin || a == nil || !a.EnvOK() {
		return Record{}, forbidden()
	}
	if !ValidID(id) {
		return Record{}, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "id", Reason: "approval not found"}
	}
	record, err := a.Store.Get(a.Policy.Node, account, id)
	if err != nil {
		return Record{}, ToolError(err)
	}
	if record.Applicant == user {
		return Record{}, forbidden()
	}
	if err := authenticate(); err != nil {
		return Record{}, err
	}
	verified, err := a.Store.Verify(record, user, time.Now().UnixMilli())
	if err != nil {
		return Record{}, ToolError(err)
	}
	return verified, nil
}

// Decide approves (and dispatches) or rejects a pending approval. Only administrators decide, never the
// applicant (a paired key is its own applicant, so the person who created it may decide its requests); authenticate re-checks the administrator's password once the record is known to be decidable.
func (a *Service) Decide(account, user, id string, admin, approve bool, authenticate func() error) (Record, error) {
	if !admin {
		return Record{}, forbidden()
	}
	if a == nil || !ValidID(id) {
		return Record{}, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "id", Reason: "approval not found"}
	}
	record, err := a.Store.Get(a.Policy.Node, account, id)
	if err != nil {
		return Record{}, ToolError(err)
	}
	if user == record.Applicant {
		return Record{}, forbidden()
	}
	if record.Status != "pending" || time.Now().UnixMilli() >= record.ExpiresAtMS {
		return Record{}, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "state", Field: "id", Reason: "approval is not pending"}
	}
	if err := authenticate(); err != nil {
		return Record{}, err
	}
	record.Approver = strings.Clone(user)
	if !approve {
		record.Status, record.CompletedAtMS = "rejected", time.Now().UnixMilli()
		if err := a.Store.Transition(record, "pending", nil); err != nil {
			return Record{}, ToolError(err)
		}
		a.Notify("rejected", record, "rejected by "+user)
		return record, nil
	}
	return a.approveAndDispatch(record)
}

func (a *Service) approveAndDispatch(record Record) (Record, error) {
	if !a.EnvOK() || a.Blocked() {
		if a.kill().Tripped() {
			return Record{}, locked("kill_switch")
		}
		return Record{}, forbidden()
	}
	rule := a.Rule(record)
	if rule == nil {
		return Record{}, forbidden()
	}
	if paused := a.PrincipalPaused(record); paused != "" {
		return Record{}, locked("principal_paused:" + paused)
	}
	if reason := a.CurrentCheck(record, rule); reason != "" {
		record.Status, record.Reason, record.CompletedAtMS = "stale", reason, time.Now().UnixMilli()
		if reason != "preview_changed" {
			record.Status = "failed"
			a.Notify("rule_limit", record, "refused before dispatch: "+reason)
		}
		if err := a.Store.Transition(record, "pending", nil); err != nil {
			return Record{}, ToolError(err)
		}
		return Record{}, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "state", Reason: reason}
	}
	select {
	case a.dispatchSlots <- struct{}{}:
	default:
		return Record{}, tooMany("too many requests")
	}
	guard, err := a.ClaimDispatchGuard(record.ID)
	if err != nil {
		<-a.dispatchSlots
		return Record{}, ToolError(err)
	}
	record.Status = "dispatching"
	limits := DispatchLimits{Scope: rule.Principal, Window: Window, MaxCalls: rule.MaxCalls, MaxInFlight: rule.MaxInFlight,
		MaxCumulative: rule.MaxCumulative, DailyCalls: rule.DailyMaxCalls, DailyNotional: rule.DailyMaxNotional}
	// The goroutine is registered before the claim commits: a reader that finds "dispatching" in the store must
	// also find the dispatch running, or it reports an interrupted dispatch.
	a.active.Store(record.ID, true)
	if err := a.Store.Transition(record, "pending", &limits); err != nil {
		a.active.Delete(record.ID)
		_ = guard.Close()
		<-a.dispatchSlots
		if errors.Is(err, ErrLimit) {
			a.Notify("rule_limit", record, "approval limit reached: "+err.Error())
		}
		return Record{}, ToolError(err)
	}
	a.Notify("approved", record, "approved by "+record.Approver+", dispatching")
	a.workers.Add(1)
	goroutine.Detached("approval.Service.approveAndDispatch", func() { a.dispatch(record, guard) })
	claimed, err := a.Store.Get(record.Node, record.Account, record.ID)
	if err != nil {
		return Record{}, ToolError(err)
	}
	return claimed, nil
}
