package live

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
)

func validApprovalID(id string) bool {
	return len(id) == 32 && strings.IndexFunc(id, func(r rune) bool {
		return !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f')
	}) < 0
}

func (h *apiHandlers) regApprovalAPI(api fiber.Router) {
	api.Get("/approvals", h.getApprovals)
	api.Get("/approvals/:id", h.getApproval)
	api.Post("/approvals/:id/approve", h.decideApproval(true))
	api.Post("/approvals/:id/reject", h.decideApproval(false))
	api.Post("/approvals/:id/verify", h.verifyApproval)
}

func (h *apiHandlers) withApprovalAccess(c *fiber.Ctx, fn func(account, user string, admin bool) error) error {
	user, _ := c.Locals("user").(string)
	roles, _ := c.Locals("accounts").(map[string]string)
	if user == "" || roles == nil {
		return fiber.ErrUnauthorized
	}
	c.Set(fiber.HeaderCacheControl, "no-store")
	return h.withStatusAccount(c, func(account string) error {
		return fn(account, user, strings.EqualFold(roles[account], "admin"))
	})
}

func (h *apiHandlers) getApprovals(c *fiber.Ctx) error {
	return h.withApprovalAccess(c, func(account, user string, admin bool) error {
		a := h.approvals
		items := make([]map[string]any, 0)
		count := 0
		if a != nil {
			applicant := user
			if admin {
				applicant = ""
			}
			records, pending, err := a.store.list(a.policy.Node, account, applicant, time.Now().UnixMilli())
			if err != nil {
				return approvalHTTPError(err)
			}
			count = pending
			for _, record := range records {
				items = append(items, a.view(record))
			}
		}
		enabled := h.approvalDryRun() && !a.blocked()
		return c.JSON(fiber.Map{"enabled": enabled, "can_approve": admin && enabled, "can_verify": admin && a != nil,
			"pending_count": count, "items": items})
	})
}

func (h *apiHandlers) verifyApproval(c *fiber.Ctx) error {
	return h.withApprovalAccess(c, func(account, user string, admin bool) error {
		if !admin || !h.approvalDryRun() {
			return fiber.ErrForbidden
		}
		a, id := h.approvals, c.Params("id")
		if a == nil || !validApprovalID(id) {
			return fiber.ErrNotFound
		}
		record, err := a.store.get(a.policy.Node, account, id)
		if err != nil {
			return approvalHTTPError(err)
		}
		if record.Applicant == user {
			return fiber.ErrForbidden
		}
		if err := h.authenticateApprover(c, user); err != nil {
			return err
		}
		verified, err := a.store.verify(record, user, time.Now().UnixMilli())
		if err != nil {
			return approvalHTTPError(err)
		}
		return c.JSON(h.approvalDetail(verified))
	})
}

func (h *apiHandlers) getApproval(c *fiber.Ctx) error {
	return h.withApprovalAccess(c, func(account, user string, admin bool) error {
		a, id := h.approvals, c.Params("id")
		if a == nil || !validApprovalID(id) {
			return fiber.ErrNotFound
		}
		record, err := a.store.get(a.policy.Node, account, id)
		if err != nil {
			return approvalHTTPError(err)
		}
		if !admin && record.Applicant != user {
			return fiber.ErrNotFound
		}
		return c.JSON(h.approvalDetail(record))
	})
}

func (h *apiHandlers) decideApproval(approve bool) fiber.Handler {
	return func(c *fiber.Ctx) error {
		return h.withApprovalAccess(c, func(account, user string, admin bool) error {
			if !admin {
				return fiber.ErrForbidden
			}
			a, id := h.approvals, c.Params("id")
			if a == nil || !validApprovalID(id) {
				return fiber.ErrNotFound
			}
			record, err := a.store.get(a.policy.Node, account, id)
			if err != nil {
				return approvalHTTPError(err)
			}
			if user == record.Applicant {
				return fiber.ErrForbidden
			}
			if record.Status != "pending" || time.Now().UnixMilli() >= record.ExpiresAtMS {
				return fiber.ErrConflict
			}
			if err := h.authenticateApprover(c, user); err != nil {
				return err
			}
			record.Approver = strings.Clone(user)
			if !approve {
				record.Status, record.CompletedAtMS = "rejected", time.Now().UnixMilli()
				if err := a.store.transition(record, "pending", nil); err != nil {
					return approvalHTTPError(err)
				}
				return c.JSON(a.view(record))
			}
			return h.approveAndDispatch(c, record)
		})
	}
}

func (h *apiHandlers) authenticateApprover(c *fiber.Ctx, user string) error {
	contentType, _, _ := mime.ParseMediaType(c.Get(fiber.HeaderContentType))
	if contentType != fiber.MIMEApplicationJSON || len(c.Body()) > 4096 {
		return fiber.ErrBadRequest
	}
	var request struct {
		Password string `json:"password"`
	}
	d := json.NewDecoder(bytes.NewReader(c.Body()))
	d.DisallowUnknownFields()
	if d.Decode(&request) != nil || d.Decode(new(any)) != io.EOF || request.Password == "" {
		return fiber.ErrBadRequest
	}
	expires, _ := c.Locals(tokenExpiryKey{}).(time.Time)
	if !time.Now().Before(expires) {
		return fiber.ErrUnauthorized
	}
	a := h.approvals
	select {
	case a.passwordSlots <- struct{}{}:
		defer func() { <-a.passwordSlots }()
	default:
		return fiber.ErrTooManyRequests
	}
	for _, candidate := range h.apiUsers() {
		if candidate != nil && candidate.Username == user {
			if verifyAPIPassword(candidate, request.Password) {
				return nil
			}
			break
		}
	}
	return fiber.ErrUnauthorized
}

func (h *apiHandlers) approveAndDispatch(c *fiber.Ctx, record approvalRecord) error {
	a := h.approvals
	if !h.approvalDryRun() || a.blocked() {
		return fiber.ErrForbidden
	}
	rule := h.approvalRule(record)
	if rule == nil {
		return fiber.ErrForbidden
	}
	if !h.currentApprovalWithin(record, rule) {
		record.Status, record.Reason, record.CompletedAtMS = "stale", "preview_changed", time.Now().UnixMilli()
		if err := a.store.transition(record, "pending", nil); err != nil {
			return approvalHTTPError(err)
		}
		return fiber.ErrConflict
	}
	select {
	case a.dispatchSlots <- struct{}{}:
	default:
		return fiber.ErrTooManyRequests
	}
	guard, err := a.claimDispatchGuard(record.ID)
	if err != nil {
		<-a.dispatchSlots
		return approvalHTTPError(err)
	}
	record.Status = "dispatching"
	limits := approvalDispatchLimits{Window: approvalWindow, MaxCalls: rule.MaxCalls, MaxInFlight: rule.MaxInFlight, MaxCumulative: rule.MaxCumulative}
	if err := a.store.transition(record, "pending", &limits); err != nil {
		_ = guard.Close()
		<-a.dispatchSlots
		return approvalHTTPError(err)
	}
	a.active.Store(record.ID, true)
	a.workers.Add(1)
	go h.dispatchApproval(record, guard)
	claimed, err := a.store.get(record.Node, record.Account, record.ID)
	if err != nil {
		return approvalHTTPError(err)
	}
	return c.JSON(a.view(claimed))
}

func (h *apiHandlers) dispatchApproval(record approvalRecord, guard *os.File) {
	a := h.approvals
	defer a.workers.Done()
	defer a.active.Delete(record.ID)
	defer func() { <-a.dispatchSlots }()
	defer guard.Close()
	defer func() {
		if recover() != nil {
			// Keep the durable dispatch claim. The action's outcome is unknown.
			logApprovalStoreError("dispatch panic", record.ID)
		}
	}()
	closeIDs := make([]int64, 0, len(record.Preview.Targets))
	approvedTargets := make(map[int64]approvalTarget, len(record.Preview.Targets))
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
		case !h.approvalDryRun() || blocked || rule == nil:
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
	stale := func() *errs.Error {
		if reason == "" {
			reason = "preview_changed"
		}
		return errs.NewMsg(errs.CodeParamInvalid, "preview_changed")
	}
	check := func() *errs.Error {
		rule := h.approvalRule(record)
		if err := checkMarker(rule); err != nil {
			return err
		}
		if !h.currentApprovalWithin(record, rule) {
			return stale()
		}
		return nil
	}
	cmd := record.command()
	boundary := func(state biz.RemoteMCPDispatchState) *errs.Error {
		var approved, current approvalTarget
		var ok bool
		switch {
		case cmd.Action == biz.RemoteActionCloseOrder && state.Order != nil:
			approved = approvedTargets[state.Order.ID]
			current, ok = h.approvalCloseTarget(state.Order)
		case cmd.Action == biz.RemoteActionSetEntryPause && len(record.Preview.Targets) == 1:
			approved = record.Preview.Targets[0]
			current, ok = approvalTarget{State: fmt.Sprintf("%d", state.EntryUntilMS)}, true
		case state.Job != nil && len(record.Preview.Targets) == 1:
			approved = record.Preview.Targets[0]
			current, ok = approvalJobTarget(cmd, *state.Job, state.EntryUntilMS)
		}
		if err := authorize(h.approvalRule(record), false); err != nil {
			return err
		}
		if !ok || !approvalTargetWithin(approved, current) {
			return stale()
		}
		return nil
	}
	admit := func() *errs.Error { return checkMarker(h.approvalRule(record)) }
	result, err := h.remote.DispatchApprovedMCP(cmd, record.ID, closeIDs, check, admit, boundary)
	record.Status = "succeeded"
	if result != nil {
		record.Result = &approvalResult{Submitted: result.Submitted, CloseCount: result.CloseNum,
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
	if err := a.store.transition(record, "dispatching", nil); err != nil {
		logApprovalStoreError("save receipt", record.ID)
		return
	}
	_ = guard.Close()
	_ = os.Remove(guard.Name())
}

func (h *apiHandlers) currentApprovalWithin(record approvalRecord, rule *config.LiveMCPApprovalRule) bool {
	current, err := h.readApprovalPreview(record)
	return err == nil && record.Fingerprint != "" && record.Fingerprint == approvalFingerprint(record.Action, record.Command) &&
		record.Fingerprint == approvalFingerprint(record.Action, record.Preview.Parameters) &&
		approvalAllowed(rule, current) && approvalAllowed(rule, record.Preview) && approvalPreviewWithin(record.Preview, current)
}

func approvalHTTPError(err error) error {
	switch {
	case errors.Is(err, errApprovalNotFound):
		return fiber.ErrNotFound
	case errors.Is(err, errApprovalConflict), errors.Is(err, errApprovalExpired):
		return fiber.ErrConflict
	case errors.Is(err, errApprovalLimit):
		return fiber.ErrTooManyRequests
	default:
		return fiber.NewError(fiber.StatusServiceUnavailable, "approval journal unavailable")
	}
}
