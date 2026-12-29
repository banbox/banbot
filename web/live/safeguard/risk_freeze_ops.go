package safeguard

import (
	"context"
	"strings"
	"time"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

type riskFreezeStatus struct {
	Frozen bool `json:"frozen"`
	// SinceMS, Source and Reason are empty when no cause was recorded for the current freeze.
	SinceMS     int64  `json:"since_ms,omitempty"`
	Source      string `json:"source,omitempty"`
	Reason      string `json:"reason,omitempty"`
	CanUnfreeze bool   `json:"can_unfreeze"`
	// InProgress is "align" or "unfreeze" while that repair runs: the account is frozen until it ends and cannot
	// be read meanwhile.
	InProgress string `json:"in_progress,omitempty"`
}

type alignApplyIn struct {
	Password       string `json:"password" validate:"max=1024"`
	Digest         string `json:"digest" validate:"required,max=128"`
	IdempotencyKey string `json:"idempotency_key,omitempty" validate:"max=128"`
}

type riskUnfreezeIn struct {
	Password       string `json:"password" validate:"max=1024"`
	IdempotencyKey string `json:"idempotency_key,omitempty" validate:"max=128"`
}

func (h *Safeguard) riskFreezeView(ctx context.Context, admin bool) (riskFreezeStatus, error) {
	ledger := h.ReadDashboardLedger(ctx, false)
	if ledger.Mode == "" {
		return riskFreezeStatus{}, fiber.NewError(fiber.StatusNotFound, "no execution account is bound")
	}
	if ledger.Snapshot == nil {
		return riskFreezeStatus{}, fiber.NewError(fiber.StatusServiceUnavailable, "the execution account cannot be read")
	}
	out := riskFreezeStatus{Frozen: ledger.Snapshot.RiskFrozen, CanUnfreeze: admin && ledger.Snapshot.RiskFrozen}
	if out.Frozen {
		if rec := ledger.RiskFreeze(ctx); rec != nil {
			out.SinceMS, out.Source, out.Reason = rec.SinceMS, rec.Source, rec.Reason
		}
	}
	return out, nil
}

// RiskFreezeOps are the dashboard routes of the account risk freeze: GET reads why the account is frozen, POST
// lifts it (administrator who re-enters the password) after the account is re-verified against the venue.
func (h *Safeguard) RiskFreezeOps() []op.Op {
	return []op.Op{
		op.Operation[*Safeguard, struct{}, riskFreezeStatus]{
			Meta: op.Meta{Name: "get_risk_freeze", Summary: "Read whether the execution account is frozen by risk control, since when and why", Path: "/risk_freeze",
				Level: op.Read, Idempotent: true, NoStore: true, NoMCP: true},
			Handle: func(ctx context.Context, h *Safeguard, _ struct{}) (riskFreezeStatus, error) {
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return riskFreezeStatus{}, err
				}
				if kind := h.runningRepair(p.Account); kind != "" {
					return riskFreezeStatus{Frozen: true, InProgress: kind, CanUnfreeze: admin}, nil
				}
				dctx, cancel := h.DashboardContext()
				defer cancel()
				return h.riskFreezeView(dctx, admin)
			},
		}.Bind(h),
		op.Operation[*Safeguard, riskUnfreezeIn, riskFreezeStatus]{
			Meta: op.Meta{Name: "unfreeze_risk", Summary: "Re-verify the account and lift its risk freeze (administrator, password required)", Method: "POST", Path: "/risk_freeze",
				Level: op.Read, NoStore: true, NoMCP: true},
			Handle: func(ctx context.Context, h *Safeguard, in riskUnfreezeIn) (riskFreezeStatus, error) {
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return riskFreezeStatus{}, err
				}
				if !admin {
					return riskFreezeStatus{}, forbiddenErr()
				}
				if in.Password == "" {
					return riskFreezeStatus{}, op.Invalid("password", "password is required to lift the risk freeze")
				}
				if err := h.checkPassword(p, in.Password); err != nil {
					return riskFreezeStatus{}, err
				}
				done := h.repairing(p.Account, "unfreeze")
				defer done()
				// the strings outlive the pooled request (audit queue)
				_, cmdErr := h.Remote.Run(control.RemoteCommand{
					Source: control.RemoteSourceWeb, Actor: p.User, Account: p.Account, Action: control.RemoteActionUnfreezeRisk,
					Idempotency: strings.Clone(common.IdempotencyKey(ctx, in.IdempotencyKey)), Confirmed: true,
				})
				if cmdErr != nil {
					if cmdErr.Code == core.ErrOutOfResource {
						return riskFreezeStatus{}, fiber.NewError(fiber.StatusTooManyRequests, cmdErr.Short())
					}
					return riskFreezeStatus{}, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "execution", Field: "account", Reason: cmdErr.Message()}
				}
				dctx, cancel := h.DashboardContext()
				defer cancel()
				done()
				return h.riskFreezeView(dctx, admin)
			},
		}.Bind(h),
		op.Operation[*Safeguard, struct{}, account.Alignment]{
			Meta: op.Meta{Name: "get_exchange_alignment", Summary: "Preview how aligning the ledger with the exchange's external fills would change positions and cash (administrator)", Path: "/risk_freeze/align",
				Level: op.Read, Idempotent: true, NoStore: true, NoMCP: true},
			Handle: func(ctx context.Context, h *Safeguard, _ struct{}) (account.Alignment, error) {
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return account.Alignment{}, err
				}
				if !admin {
					return account.Alignment{}, forbiddenErr()
				}
				defer h.repairing(p.Account, "align")()
				// reading the venue's order history takes longer than a status read
				dctx, cancel := context.WithTimeout(h.Remote.Deps.Context(), 90*time.Second)
				defer cancel()
				out, bound, err := h.Remote.Deps.DashboardLedger(false).AlignExchange(dctx, false, "", "")
				if !bound {
					return out, fiber.NewError(fiber.StatusNotFound, "no execution account is bound")
				}
				if err != nil {
					return out, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "execution", Field: "account", Reason: err.Error()}
				}
				return out, nil
			},
		}.Bind(h),
		op.Operation[*Safeguard, alignApplyIn, account.Alignment]{
			Meta: op.Meta{Name: "align_exchange", Summary: "Book the previewed external fills against the strategy positions and lift the freeze (administrator, password required)", Method: "POST", Path: "/risk_freeze/align",
				Level: op.Read, NoStore: true, NoMCP: true},
			Handle: func(ctx context.Context, h *Safeguard, in alignApplyIn) (account.Alignment, error) {
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return account.Alignment{}, err
				}
				if !admin {
					return account.Alignment{}, forbiddenErr()
				}
				if in.Password == "" {
					return account.Alignment{}, op.Invalid("password", "password is required to align with the exchange")
				}
				if err := h.checkPassword(p, in.Password); err != nil {
					return account.Alignment{}, err
				}
				defer h.repairing(p.Account, "align")()
				res, cmdErr := h.Remote.Run(control.RemoteCommand{
					Source: control.RemoteSourceWeb, Actor: p.User, Account: p.Account, Action: control.RemoteActionAlignExchange,
					Idempotency: strings.Clone(common.IdempotencyKey(ctx, in.IdempotencyKey)), Confirmed: true, AlignDigest: strings.Clone(in.Digest),
				})
				if cmdErr != nil {
					if cmdErr.Code == core.ErrOutOfResource {
						return account.Alignment{}, fiber.NewError(fiber.StatusTooManyRequests, cmdErr.Short())
					}
					return account.Alignment{}, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "execution", Field: "account", Reason: cmdErr.Message()}
				}
				if res == nil || res.Alignment == nil {
					return account.Alignment{}, fiber.NewError(fiber.StatusConflict, "the alignment was already submitted")
				}
				return *res.Alignment, nil
			},
		}.Bind(h),
	}
}
