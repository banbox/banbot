package dashboard

import (
	"context"
	"errors"
	"net"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/banbox/banbot/web/live/common"
)

type HubDiagnostics struct {
	Account       string            `json:"account"`
	Ledger        string            `json:"ledger"`
	Backlog       *HubLedgerBacklog `json:"backlog"`
	AccountStatus string            `json:"account_status"`
	Robot         shutdownEvidence  `json:"robot"`
	Owner         shutdownEvidence  `json:"owner"`
}

type HubLedgerBacklog struct {
	InFlight           int `json:"in_flight"`
	Uncertain          int `json:"uncertain"`
	UnassignedPosition int `json:"unassigned_positions"`
}

type shutdownEvidence struct {
	State string              `json:"state"`
	Runs  *lifecycle.Snapshot `json:"runs,omitempty"`
}

func (d *HubDiagnostics) applyLedger(ledger common.DashboardLedger) {
	d.Ledger = "missing"
	d.AccountStatus = "missing"
	switch {
	case ledger.Mode == "":
		d.Ledger = "disabled"
	case ledger.Snapshot != nil:
		d.Ledger = "ready"
		backlog := new(HubLedgerBacklog)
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
	return errors.Is(err, exacct.ErrHubRequestFailed) || errors.Is(err, context.DeadlineExceeded) ||
		errors.As(err, &networkErr)
}

func dashboardOrderProgress(state ledger.RealOrderState) (open, uncertain bool) {
	switch state {
	case ledger.OrderFilled, ledger.OrderCanceled, ledger.OrderRejected:
		return false, false
	case ledger.OrderSending, ledger.OrderUnknown, ledger.OrderCancelPending:
		return true, true
	default:
		return true, false
	}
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
