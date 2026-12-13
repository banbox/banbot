package orders

import (
	"context"

	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/execution/account"
	exacct "github.com/banbox/banbot/execution/account"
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
		snapshot, snapErr = sa.Records().Snapshot(context.Background())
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

// snapshotToAccountMetrics values a ledger snapshot of a shared or Hub account. The valuation itself is
// exacct.ValueSnapshot; this adds the runtime's price feed and margin default and maps the result onto the strategy
// metrics through the one conversion (accountpkg.MetricsOf).
func snapshotToAccountMetrics(deps *biz.RuntimeDeps, snapshot ledger.AccountSnapshot, marks map[string]dnum.Dec, bridge *biz.SharedOrderBridgeConfig) strat.AccountMetrics {
	instrumentToSymbol := make(map[string]string)
	in := exacct.ValuationInput{Marks: marks}
	if bridge != nil {
		for sym, inst := range bridge.Instruments {
			instrumentToSymbol[inst.ID] = sym
		}
		in.RiskMarks = bridge.Risk.Marks
	}
	if deps.Market != nil && deps.Market.Prices != nil {
		in.PriceFor = func(inst ledger.Instrument) dnum.Dec {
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
					if m := dnum.NewFromFloat(px); inst.ValidMark(m) {
						return m
					}
				}
			}
			return dnum.Zero
		}
	}
	in.MarginRate = func() dnum.Dec {
		if bridge != nil && bridge.Risk.MarginRate.IsPositive() {
			return bridge.Risk.MarginRate
		}
		gate := EntryGate{RuntimeCfg: MakeRuntimeOrderConfig(deps, deps.DefaultAccount)}
		if lvg := gate.accountLeverage(); lvg > 0 {
			return dnum.NewFromInt(1).Div(dnum.NewFromFloat(lvg))
		}
		return dnum.Zero
	}
	return accountpkg.MetricsOf(exacct.ValueSnapshot(snapshot, in), 0)
}
