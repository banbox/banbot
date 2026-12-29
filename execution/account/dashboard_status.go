package account

import (
	"context"
	"encoding/json"
	"os"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/store"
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
	// RiskFreeze is the last recorded freeze cause; it applies only while the snapshot reports RiskFrozen.
	RiskFreeze *store.RiskFreeze
	// ExitAlerts are the latest exit orders the venue cancelled or refused while the position stayed open.
	ExitAlerts []store.ExitAlert
}

// DashboardLossStop is the most recent trip retained by the loss-stop checkpoint.
type DashboardLossStop struct {
	TrippedAtMS   int64    `json:"tripped_at_ms"`
	PausedUntilMS int64    `json:"paused_until_ms"`
	WindowMS      int64    `json:"window_ms"`
	LossRate      dnum.Dec `json:"loss_rate"`
}

// DashboardStatus reads bounded history without moving a projection cursor
// or opening a venue connection.
func (b *SharedAccountBorrow) DashboardStatus(ctx context.Context, checkpoint, dayStartMS int64) (DashboardAccountStatus, error) {
	var status DashboardAccountStatus
	err := b.WithState(func(s *SharedAccount) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		status.Ready = s.readyForDisplay()
		settle := s.settle.snapshot()
		status.Settle = &settle
		if !s.Opts.Memory {
			status.SenderPID = os.Getpid()
		}
		if checkpoint > 0 {
			const recentEvents = 64
			events, err := s.AccountStore.EventsAfter(ctx, max(0, checkpoint-recentEvents), recentEvents)
			if err != nil {
				return err
			}
			for _, event := range events {
				if event.Checkpoint > checkpoint {
					break
				}
				if event.Kind == "ReconciliationSnapshot" {
					var reconciliation store.AccountReconciliation
					if err := json.Unmarshal(event.Payload, &reconciliation); err != nil {
						return err
					}
					status.ReconciledAt = max(status.ReconciledAt, reconciliation.AtMS)
				}
			}
		}
		state, err := s.AccountStore.LossStopState(ctx)
		if err != nil {
			return err
		}
		status.PausedUntilMS = state.PausedUntilMS
		freeze, err := s.AccountStore.LoadRiskFreeze(ctx)
		if err != nil {
			return err
		}
		if freeze.SinceMS > 0 || freeze.Source != "" {
			status.RiskFreeze = &freeze
		}
		if status.ExitAlerts, err = s.AccountStore.LoadExitAlerts(ctx); err != nil {
			return err
		}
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
