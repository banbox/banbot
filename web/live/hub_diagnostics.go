package live

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/gofiber/fiber/v2"
)

type hubDiagnostics struct {
	Account       string            `json:"account"`
	Ledger        string            `json:"ledger"`
	Backlog       *hubLedgerBacklog `json:"backlog"`
	AccountStatus string            `json:"account_status"`
	Robot         shutdownEvidence  `json:"robot"`
	Owner         shutdownEvidence  `json:"owner"`
}

type hubLedgerBacklog struct {
	InFlight           int `json:"in_flight"`
	Uncertain          int `json:"uncertain"`
	UnassignedPosition int `json:"unassigned_positions"`
}

type shutdownEvidence struct {
	State string              `json:"state"`
	Runs  *lifecycle.Snapshot `json:"runs,omitempty"`
}

func (d *hubDiagnostics) applyLedger(ledger dashboardLedger) {
	d.Ledger = "missing"
	d.AccountStatus = "missing"
	switch {
	case ledger.Mode == "":
		d.Ledger = "disabled"
	case ledger.Snapshot != nil:
		d.Ledger = "ready"
		backlog := new(hubLedgerBacklog)
		for _, order := range ledger.Snapshot.Orders {
			open, uncertain := dashboardOrderProgress(order.State)
			if open {
				backlog.InFlight++
			}
			if uncertain {
				backlog.Uncertain++
			}
		}
		for _, position := range ledger.Snapshot.ExternalPositions {
			if position.SignedSteps != 0 {
				backlog.UnassignedPosition++
			}
		}
		d.Backlog = backlog
	case ledger.Mode == "hub" && hubTransportOffline(ledger.SnapshotError):
		d.Ledger = "offline"
	}
	d.AccountStatus = d.Ledger
	if d.Ledger == "ready" {
		d.AccountStatus = "missing"
	}
}

func hubTransportOffline(err error) bool {
	var networkErr net.Error
	return errors.Is(err, execution.ErrHubRequestFailed) || errors.Is(err, context.DeadlineExceeded) ||
		errors.As(err, &networkErr)
}

func dashboardOrderProgress(state execution.RealOrderState) (open, uncertain bool) {
	switch state {
	case execution.OrderFilled, execution.OrderCanceled, execution.OrderRejected:
		return false, false
	case execution.OrderSending, execution.OrderUnknown, execution.OrderCancelPending:
		return true, true
	default:
		return true, false
	}
}

func (h *apiHandlers) getHubDiagnostics(c *fiber.Ctx, account string, market *dashboardMarket) error {
	if _, ok := c.Locals("accounts").(map[string]string); !ok {
		return fiber.ErrUnauthorized
	}
	// The execution transport identifies one bound account independently of the
	// JWT roles and optional runtime default. Check it before any evidence reads.
	if binding := h.dashboardLedgerBinding(true); binding.Mode != "" && binding.Account.Account != account {
		return fiber.ErrForbidden
	}
	c.Set("Cache-Control", "no-store")
	diagnostics := hubDiagnostics{Account: account}
	result := h.readExecutionStatusWithDiagnostics(account, market, c.Query("factor_targets") == "1", &diagnostics)
	journal, readOwner := h.lifecycleSources(account)
	diagnostics.Robot.State = "disabled"
	if journal != nil {
		runs := journal.Snapshot()
		diagnostics.Robot = projectShutdownEvidence(&runs)
	}
	diagnostics.Owner.State = "disabled"
	if result.Mode == "hub" {
		diagnostics.Owner.State = "missing"
		if readOwner != nil {
			ctx, cancel := context.WithTimeout(c.UserContext(), time.Second)
			defer cancel()
			diagnostics.Owner = projectShutdownEvidence(readOwner(ctx))
		}
		if diagnostics.Owner.State == "missing" && diagnostics.Ledger == "offline" {
			diagnostics.Owner.State = "offline"
		}
	}
	return c.JSON(result)
}

func projectShutdownEvidence(snapshot *lifecycle.Snapshot) shutdownEvidence {
	if snapshot == nil || snapshot.Current == nil && snapshot.Previous == nil {
		return shutdownEvidence{State: "missing"}
	}
	project := func(run *lifecycle.Run) *lifecycle.Run {
		if run == nil {
			return nil
		}
		const maxEvents = 64
		copyRun := &lifecycle.Run{StartedMS: run.StartedMS, StoppedMS: run.StoppedMS, Events: make([]lifecycle.Event, 0, min(maxEvents, len(run.Events)))}
		for _, event := range run.Events[:min(maxEvents, len(run.Events))] {
			switch event.Kind {
			case "startup", "disconnect", "recovery", "error", "stop_requested", "cancel_orders", "order_finality", "positions", "stopped":
			default:
				event.Kind = ""
			}
			switch event.Result {
			case "started", "ok", "failed", "not_performed", "unconfirmed", "interrupted":
			default:
				event.Result = ""
			}
			copyRun.Events = append(copyRun.Events, event)
		}
		return copyRun
	}
	return shutdownEvidence{
		State: "ready",
		Runs:  &lifecycle.Snapshot{Current: project(snapshot.Current), Previous: project(snapshot.Previous)},
	}
}
