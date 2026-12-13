package hub

import (
	"context"
	"database/sql"
	"errors"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
)

// DashboardTargetPlan is the display subset of the latest accepted account plan.
type DashboardTargetPlan struct {
	DecisionMS     int64
	Targets        []ledger.ExecutableTarget
	CarriedTargets []ledger.ExecutableTarget
}

// DashboardStatus reads status from the account hosted by this Hub.
func (h *Hub) DashboardStatus(ctx context.Context, key ledger.AccountKey, checkpoint int64) (account.DashboardAccountStatus, error) {
	var status account.DashboardAccountStatus
	err := h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		var err error
		status, err = account.DashboardStatus(ctx, checkpoint, 0)
		return err
	})
	return status, err
}

// DashboardTargets reads the latest accepted plan without resuming execution.
func (h *Hub) DashboardTargets(ctx context.Context, key ledger.AccountKey) (*DashboardTargetPlan, error) {
	var targets *DashboardTargetPlan
	err := h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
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
