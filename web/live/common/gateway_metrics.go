package common

import (
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/strat"
)

// gatewayExecutionMetrics values an existing ledger snapshot using local marks.
// Missing collateral marks make the balance unavailable.
func (h *Core) GatewayExecutionMetrics(snapshot *execution.AccountSnapshot) strat.AccountMetrics {
	if snapshot == nil || snapshot.Checkpoint <= 0 && snapshot.AccountSettledCash.IsZero() &&
		len(snapshot.ActualPositions) == 0 && len(snapshot.Lots) == 0 {
		return strat.AccountMetrics{}
	}
	bridge := h.Deps.LedgerBridge()
	marginRate := dnum.NewFromInt(1)
	if bridge != nil && bridge.Risk.MarginRate.IsPositive() {
		marginRate = bridge.Risk.MarginRate
	} else if acc := h.Deps.AccountConfigs()[h.Deps.DefaultAccount]; acc != nil && acc.Leverage > 0 {
		marginRate = marginRate.Div(dnum.NewFromFloat(acc.Leverage))
	}
	symbols := h.DashboardInstrumentSymbols()
	marks := make(map[string]dnum.Dec)
	instruments := make(map[string]execution.Instrument)
	steps := make(map[string]int64)
	for _, position := range snapshot.ActualPositions {
		if position.SignedSteps == 0 {
			continue
		}
		inst := position.Instrument
		instruments[inst.ID], steps[inst.ID] = inst, position.SignedSteps
	}
	for _, order := range snapshot.Orders {
		intent := order.Intent
		remaining := intent.Steps - order.FilledSteps
		if remaining <= 0 || intent.Conditional != nil ||
			order.State != execution.OrderAcknowledged && order.State != execution.OrderPartial {
			continue
		}
		if intent.Side == execution.Sell {
			remaining = -remaining
		}
		inst := intent.Instrument
		instruments[inst.ID] = inst
		steps[inst.ID] += remaining
	}
	for id, inst := range instruments {
		mark := h.DashboardLocalMark(symbols, inst)
		if !inst.ValidMark(mark) && bridge != nil {
			mark = bridge.Risk.Marks[id]
		}
		if !inst.ValidMark(mark) {
			return strat.AccountMetrics{}
		}
		marks[id] = mark
	}
	equity, err := snapshot.Equity(marks)
	if err != nil {
		return strat.AccountMetrics{}
	}
	collateral := dnum.Zero
	for id, count := range steps {
		collateral = collateral.Add(instruments[id].Collateral(count, marks[id], marginRate))
	}
	return strat.AccountMetrics{
		Equity: equity.InexactFloat64(), Available: dnum.Max(dnum.Zero, equity.Sub(collateral)).InexactFloat64(), Valid: true,
	}
}
