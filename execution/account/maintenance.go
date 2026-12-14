package account

import (
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// Reasons of a durable entry pause (LossStopStatus.Reason).
const (
	PauseLossStop          = store.GateLossStop
	PauseMaintenanceMargin = store.GateMaintenanceMargin
)

// maintenancePauseMS is how long a maintenance-margin breach pauses new entries; every observation that still
// finds the breach extends it.
const maintenancePauseMS = int64(10 * 60_000)

// simulatedMaintenance says the account is a paper account whose positions are tested against the maintenance
// margin of their rule sets. A real venue does that itself.
func (s *SharedAccount) simulatedMaintenance() bool {
	_, ok := AsSimulated(s.Opts.Adapter)
	return ok
}

// MaintenanceValue is the account valuation of the liquidation test: the equity at the given marks and the
// maintenance margin of the rule-bound margined positions (RuleSet.MaintMargin at the mark). It is the value
// the backtest ledger tests with the same ledger.AccountValue.LiquidationDue. Available is false when a
// position has no rule set to price its margin or settles in another currency than the account's base: the
// test then makes no decision.
func MaintenanceValue(snapshot ledger.AccountSnapshot, marks map[string]dnum.Dec, equity dnum.Dec, bound func(string) (ledger.Instrument, bool)) ledger.AccountValue {
	v := ledger.AccountValue{Available: true, Equity: equity, MaintMargin: dnum.Zero}
	for _, pos := range snapshot.ActualPositions {
		if pos.SignedSteps == 0 {
			continue
		}
		inst, ok := bound(pos.Instrument.ID)
		if !ok || inst.Rules == nil || !inst.RuleBound() {
			continue // no rule set: no maintenance requirement (spot-style position)
		}
		mark, ok := marks[inst.ID]
		if !ok {
			v.Available = false
			continue
		}
		if snapshot.Base != "" && inst.SettlementCurrency != snapshot.Base {
			v.Available = false
			continue
		}
		side, steps := rule.Buy, pos.SignedSteps
		if steps < 0 {
			side, steps = rule.Sell, -steps
		}
		qty := dnum.NewFromInt(steps).Mul(inst.QuantityStep)
		v.MaintMargin = v.MaintMargin.Add(dnum.NewFromFloat(inst.Rules.MaintMargin(side, mark.InexactFloat64(), qty.InexactFloat64())))
	}
	return v
}

// observeMaintenance applies the maintenance-margin test to a paper account's state: while equity is below the
// maintenance margin of its margined positions (ledger.LiquidationDue, the test of the backtest ledger) new
// entries are paused durably (reason maintenance_margin) and the breach is logged at error level. Positions are
// not closed: a paper account does not force-close lots behind the strategies' backs. It reports whether the
// state changed and must be stored.
func observeMaintenance(state *store.LossStopState, snapshot ledger.AccountSnapshot, marks map[string]dnum.Dec, equity dnum.Dec, bound func(string) (ledger.Instrument, bool), now int64) bool {
	due, err := MaintenanceValue(snapshot, marks, equity, bound).LiquidationDue()
	if err != nil || !due {
		return false
	}
	// extend only when the pause runs low: the state is written at most about every five minutes
	if state.Reason == PauseMaintenanceMargin && state.PausedUntilMS-now > maintenancePauseMS/2 {
		return false
	}
	first := state.Reason != PauseMaintenanceMargin || state.PausedUntilMS <= now
	if now+maintenancePauseMS > state.PausedUntilMS {
		state.PausedUntilMS = now + maintenancePauseMS
	}
	state.Reason, state.TrippedAtMS, state.TrippedWindowMS, state.TrippedLossRate = PauseMaintenanceMargin, now, 0, dnum.Zero
	if first {
		log.Error("paper account: equity is below the maintenance margin of its positions; new entries are paused (positions are not force-closed in paper)",
			zap.String("equity", equity.String()))
	}
	return true
}
