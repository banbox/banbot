package execution

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"

	"github.com/banbox/banbot/execution/dnum"
)

// DashboardAccountStatus contains observations from the local ledger and
// owner. Zero times and nil peaks indicate unavailable evidence.
type DashboardAccountStatus struct {
	Ready         bool
	ReconciledAt  int64
	SenderPID     int
	DailyPeak     *dnum.Dec
	PausedUntilMS int64
	LastLossStop  *DashboardLossStop
	// Settle is the account's settlement-event delivery record (Degraded: an event could not be applied).
	Settle *SettleStatus
}

// DashboardLossStop is the most recent trip retained by the loss-stop checkpoint.
type DashboardLossStop struct {
	TrippedAtMS   int64    `json:"tripped_at_ms"`
	PausedUntilMS int64    `json:"paused_until_ms"`
	WindowMS      int64    `json:"window_ms"`
	LossRate      dnum.Dec `json:"loss_rate"`
}

// DashboardTargetPlan is the display subset of the latest accepted account plan.
type DashboardTargetPlan struct {
	DecisionMS     int64
	Targets        []ExecutableTarget
	CarriedTargets []ExecutableTarget
}

// DashboardStatus reads bounded history without moving a projection cursor
// or opening a venue connection.
func (b *SharedAccountBorrow) DashboardStatus(ctx context.Context, checkpoint, dayStartMS int64) (DashboardAccountStatus, error) {
	var status DashboardAccountStatus
	err := b.WithState(func(s *SharedAccount) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		status.Ready = s.ready
		settle := s.settle.snapshot()
		status.Settle = &settle
		if !s.opts.Memory {
			status.SenderPID = os.Getpid()
		}
		if checkpoint > 0 {
			const recentEvents = 64
			events, err := s.store.EventsAfter(ctx, max(0, checkpoint-recentEvents), recentEvents)
			if err != nil {
				return err
			}
			for _, event := range events {
				if event.Checkpoint > checkpoint {
					break
				}
				if event.Kind == "ReconciliationSnapshot" {
					var reconciliation AccountReconciliation
					if err := json.Unmarshal(event.Payload, &reconciliation); err != nil {
						return err
					}
					status.ReconciledAt = max(status.ReconciledAt, reconciliation.AtMS)
				}
			}
		}
		state, err := s.store.lossStopState(ctx)
		if err != nil {
			return err
		}
		status.PausedUntilMS = state.PausedUntilMS
		if state.TrippedAtMS > 0 {
			status.LastLossStop = &DashboardLossStop{
				TrippedAtMS: state.TrippedAtMS, PausedUntilMS: state.PausedUntilMS,
				WindowMS: state.TrippedWindowMS, LossRate: state.TrippedLossRate,
			}
		}
		if dayStartMS > 0 {
			for _, sample := range state.Samples {
				if sample.AtMS >= dayStartMS && sample.Equity.IsPositive() &&
					(status.DailyPeak == nil || sample.Equity.GreaterThan(*status.DailyPeak)) {
					peak := sample.Equity
					status.DailyPeak = &peak
				}
			}
		}
		return nil
	})
	return status, err
}

// DashboardStatus reads status from the account hosted by this Hub.
func (h *Hub) DashboardStatus(ctx context.Context, key AccountKey, checkpoint int64) (DashboardAccountStatus, error) {
	var status DashboardAccountStatus
	err := h.use(ctx, key, func(account *SharedAccountBorrow) error {
		var err error
		status, err = account.DashboardStatus(ctx, checkpoint, 0)
		return err
	})
	return status, err
}

// DashboardTargets reads the latest accepted plan without resuming execution.
func (h *Hub) DashboardTargets(ctx context.Context, key AccountKey) (*DashboardTargetPlan, error) {
	var targets *DashboardTargetPlan
	err := h.use(ctx, key, func(account *SharedAccountBorrow) error {
		plan, err := account.LatestPlan(ctx)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		targets = &DashboardTargetPlan{plan.DecisionMS, plan.Targets, plan.CarriedTargets}
		return nil
	})
	return targets, err
}
