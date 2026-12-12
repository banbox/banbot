package live

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// approvalSummary is a short, secret-free description used in notifications.
func approvalSummary(r approvalRecord) string {
	var notional []string
	for currency, value := range r.Preview.Notional {
		notional = append(notional, fmt.Sprintf("%s %.4g", currency, value))
	}
	slices.Sort(notional)
	text := fmt.Sprintf("%s id=%s applicant=%s", r.Action, r.ID, r.Applicant)
	if len(r.Preview.Targets) == 1 && r.Preview.Targets[0].Pair != "" {
		text += " pair=" + r.Preview.Targets[0].Pair
	}
	if len(notional) > 0 {
		text += " notional=" + strings.Join(notional, ",")
	}
	return text
}

// notifyApproval tells the operators about an approval event. It only speaks for real accounts so that paper
// setups keep their existing behavior.
func (h *apiHandlers) notifyApproval(event string, r approvalRecord, detail string) {
	a := h.approvals
	if a == nil || !a.real {
		return
	}
	text := approvalSummary(r)
	if detail != "" {
		text += "\n" + detail
	}
	biz.NotifyApproval(h.deps.Notifications, event, r.Account, text, map[string]any{"approval_id": r.ID, "action": r.Action,
		"applicant": r.Applicant, "status": r.Status})
}

// principalPaused returns the unresolved approval that pauses new dispatches for the record's applicant, or "".
// It applies to real accounts only: an unknown outcome there may mean real money moved.
func (h *apiHandlers) principalPaused(r approvalRecord) string {
	a := h.approvals
	if a == nil || !a.real {
		return ""
	}
	id, err := a.store.pausedApproval(a.policy.Node, r.Account, r.Applicant, r.ID, time.Now(), approvalDispatchTimeout)
	if err != nil {
		logApprovalStoreError("check paused principal", r.ID)
		return "journal_unavailable"
	}
	return id
}

// afterDispatch records the finished dispatch: notification, failure streak and the automatic kill switch.
func (h *apiHandlers) afterDispatch(r approvalRecord) {
	a := h.approvals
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
	h.notifyApproval(event, r, detail)
	if !counted {
		return
	}
	n := int(a.failStreak.Add(1))
	if limit := a.policy.FailureTripLimit(a.real); limit > 0 && n >= limit && !core.KillSwitchTripped() {
		log.Warn("consecutive approval dispatch failures tripped the kill switch", zap.Int("failures", n))
		h.tripKillSwitch(fmt.Sprintf("%d consecutive dispatch failures", n), "system", r.Account)
	}
}
