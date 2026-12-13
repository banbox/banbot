package orders

import (
	"context"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/strat"
)

func ReadSharedAccountMetrics(deps *biz.RuntimeDeps) strat.AccountMetrics {
	if deps.SharedExecution == nil {
		return strat.AccountMetrics{}
	}
	var snapshot ledger.AccountSnapshot
	marks := make(map[string]dnum.Dec)
	var nowMS int64
	if deps.Clock != nil {
		nowMS = deps.Clock.TimeMS()
	}
	err := deps.SharedExecution.WithState(func(sa *account.SharedAccount) error {
		var snapErr error
		snapshot, snapErr = sa.Store().Snapshot(context.Background())
		if snapErr != nil {
			return snapErr
		}
		for _, pos := range snapshot.ActualPositions {
			if pos.SignedSteps == 0 {
				continue
			}
			if _, exists := marks[pos.Instrument.ID]; exists {
				continue
			}
			if q, qErr := sa.ReadQuote(deps.SharedExecution.Context(), pos.Instrument.ID, nowMS); qErr == nil &&
				q.Bid.IsPositive() && q.Ask.GreaterThanOrEqual(q.Bid) {
				marks[pos.Instrument.ID] = q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2))
			}
		}
		return nil
	})
	if err != nil {
		return strat.AccountMetrics{}
	}
	// an embedded Hub reads the same ledger once here (never through the port as well), with the bridge's
	// instruments and marks
	return snapshotToAccountMetrics(deps, snapshot, marks, deps.ExecBridge())
}

func snapshotToAccountMetrics(deps *biz.RuntimeDeps, snapshot ledger.AccountSnapshot, marks map[string]dnum.Dec, bridge *biz.SharedOrderBridgeConfig) strat.AccountMetrics {
	hasActivity := !snapshot.AccountSettledCash.IsZero() ||
		len(snapshot.ActualPositions) > 0 ||
		len(snapshot.Lots) > 0 ||
		snapshot.Checkpoint > 0
	if !hasActivity {
		return strat.AccountMetrics{}
	}
	instrumentToSymbol := make(map[string]string)
	if bridge != nil {
		for sym, inst := range bridge.Instruments {
			instrumentToSymbol[inst.ID] = sym
		}
	}
	fillInstrumentMark := func(inst ledger.Instrument, costBasis dnum.Dec, steps int64) dnum.Dec {
		if m, ok := marks[inst.ID]; ok && inst.ValidMark(m) {
			return m
		}
		if bridge != nil && bridge.Risk.Marks != nil {
			if m, ok := bridge.Risk.Marks[inst.ID]; ok && inst.ValidMark(m) {
				marks[inst.ID] = m
				return m
			}
		}
		if deps.Market != nil && deps.Market.Prices != nil {
			nowMS := int64(0)
			if deps.Clock != nil {
				nowMS = deps.Clock.TimeMS()
			}
			for _, candidate := range []string{instrumentToSymbol[inst.ID], inst.ID} {
				if candidate == "" {
					continue
				}
				sid := deps.SymbolSid(candidate)
				if sid == 0 {
					continue
				}
				px := deps.Market.Prices.GetPriceSafeExpAt(nowMS, sid, "", marketstate.Day10MSecs)
				if px <= 0 {
					px = deps.Market.Prices.GetLastBarPriceAt(sid)
				}
				if px > 0 {
					m := dnum.NewFromFloat(px)
					if inst.ValidMark(m) {
						marks[inst.ID] = m
						return m
					}
				}
			}
		}
		absN := steps
		if absN < 0 {
			absN = -absN
		}
		if absN > 0 && !inst.IsOption() && costBasis.IsPositive() {
			denom := dnum.NewFromInt(absN).Mul(inst.QuantityStep).Mul(inst.ContractSize)
			if denom.IsPositive() {
				m := costBasis.Div(denom)
				if inst.ValidMark(m) {
					marks[inst.ID] = m
					return m
				}
			}
		}
		return dnum.Zero
	}

	for _, pos := range snapshot.ActualPositions {
		if pos.SignedSteps == 0 {
			continue
		}
		fillInstrumentMark(pos.Instrument, pos.CostBasis, pos.SignedSteps)
	}
	equityDec, err := snapshot.Equity(marks)
	if err != nil {
		return strat.AccountMetrics{}
	}

	marginRate := dnum.NewFromInt(1)
	if bridge != nil && bridge.Risk.MarginRate.IsPositive() {
		marginRate = bridge.Risk.MarginRate
	} else {
		defaults := MakeRuntimeOrderConfig(deps, deps.DefaultAccount)
		gate := EntryGate{RuntimeCfg: defaults}
		if lvg := gate.accountLeverage(); lvg > 0 {
			marginRate = dnum.NewFromInt(1).Div(dnum.NewFromFloat(lvg))
		}
	}

	netSteps := make(map[string]int64)
	instruments := make(map[string]ledger.Instrument)
	for _, pos := range snapshot.ActualPositions {
		if pos.SignedSteps != 0 {
			netSteps[pos.Instrument.ID] = pos.SignedSteps
			instruments[pos.Instrument.ID] = pos.Instrument
		}
	}
	for _, order := range snapshot.Orders {
		if order.State != ledger.OrderAcknowledged && order.State != ledger.OrderPartial {
			continue
		}
		if order.Intent.Conditional != nil {
			continue
		}
		rem := order.Intent.Steps - order.FilledSteps
		if rem <= 0 {
			continue
		}
		if order.Intent.Side == ledger.Sell {
			rem = -rem
		}
		id := order.Intent.Instrument.ID
		netSteps[id] += rem
		if _, ok := instruments[id]; !ok {
			instruments[id] = order.Intent.Instrument
		}
	}

	usedCollateral := dnum.Zero
	for id, steps := range netSteps {
		if steps == 0 {
			continue
		}
		inst := instruments[id]
		mark := fillInstrumentMark(inst, dnum.Zero, steps)
		if mark.IsPositive() {
			usedCollateral = usedCollateral.Add(inst.Collateral(steps, mark, marginRate))
		}
	}
	availDec := equityDec.Sub(usedCollateral)
	if availDec.IsNegative() {
		availDec = dnum.Zero
	}
	return strat.AccountMetrics{
		Equity:    equityDec.InexactFloat64(),
		Available: availDec.InexactFloat64(),
		Valid:     true,
	}
}
