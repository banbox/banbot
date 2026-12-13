package venue

import (
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

func TestCarriedOptionRiskUsesExposureNotAbsoluteSteps(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		old, target             int64
		mark, gross, collateral string
	}{
		{"long-to-short", 10, -5, "5", "500", "500"},
		{"short-to-long", -1, 2, "5", "100", "100"},
		{"independent-gross-collateral", 4, -5, "150", "750", "600"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			i := cashOption("call")
			lot := ledger.VirtualLot{Instrument: i, Strategy: "a", ID: "oa", SignedSteps: tc.old}
			snapshot := ledger.AccountSnapshot{Lots: []ledger.VirtualLot{lot}, ActualPositions: []ledger.VirtualLot{lot}}
			targets := []ledger.ExecutableTarget{{Instrument: i.ID, Strategy: "a", Lot: "oa", SignedSteps: tc.target}}
			lots, positions, err := ledger.ReservedCarriedExposure(snapshot, targets, []ledger.Instrument{i})
			if err != nil {
				t.Fatal(err)
			}
			mark := intentPrice(tc.mark)
			for _, values := range [][]ledger.ExposureReservation{lots, positions} {
				if len(values) != 1 {
					t.Fatal(values)
				}
				got := values[0].Collateral(mark, dnum.RequireFromString("0.1"))
				gross := values[0].RiskGross(mark)
				if !got.Equal(intentPrice(tc.collateral)) || !gross.Equal(intentPrice(tc.gross)) {
					t.Fatalf("gross=%s collateral=%s; want gross=%s collateral=%s", gross, got, tc.gross, tc.collateral)
				}
			}
		})
	}
}

func TestCarriedRiskPreservesPendingReductionsAndAccountNet(t *testing.T) {
	i := cashOption("call")
	mark, rate := intentPrice("5"), intentPrice("0.1")
	old := ledger.VirtualLot{Instrument: i, Strategy: "a", ID: "oa", SignedSteps: -1}
	snapshot := ledger.AccountSnapshot{Lots: []ledger.VirtualLot{old}, ActualPositions: []ledger.VirtualLot{old}, Orders: []ledger.StoredOrder{{State: ledger.OrderAcknowledged, Intent: ledger.OrderIntent{Instrument: i, Side: ledger.Buy, Steps: 3, Allocations: []ledger.FillAllocation{{ID: "alloc", Strategy: "a", Lot: "oa", Side: ledger.Buy, Steps: 3}}}}}}
	targets := []ledger.ExecutableTarget{{Instrument: i.ID, Strategy: "a", Lot: "oa", SignedSteps: 2}}
	lots, positions, err := ledger.ReservedCarriedExposure(snapshot, targets, []ledger.Instrument{i})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []ledger.ExposureReservation{lots[0], positions[0]} {
		if r.SignedSteps != 2 || !r.Collateral(mark, rate).Equal(intentPrice("100")) {
			t.Fatalf("pending projection=%d collateral=%s", r.SignedSteps, r.Collateral(mark, rate))
		}
	}
	// Without carried declarations the acknowledged reduction still projects normally.
	lots, positions, err = ledger.ReservedCarriedExposure(snapshot, nil, []ledger.Instrument{i})
	if err != nil || !lots[0].Collateral(mark, rate).Equal(intentPrice("10")) || !positions[0].Collateral(mark, rate).Equal(intentPrice("10")) {
		t.Fatal(lots, positions, err)
	}
	// Strategies cannot reuse each other's collateral, while account net can offset.
	snapshot = ledger.AccountSnapshot{Lots: []ledger.VirtualLot{{Instrument: i, Strategy: "a", ID: "oa", SignedSteps: 10}, {Instrument: i, Strategy: "b", ID: "ob", SignedSteps: -10}}, ActualPositions: []ledger.VirtualLot{{Instrument: i}}}
	targets = []ledger.ExecutableTarget{{Instrument: i.ID, Strategy: "a", Lot: "oa", SignedSteps: -5}, {Instrument: i.ID, Strategy: "b", Lot: "ob", SignedSteps: 5}}
	lots, positions, err = ledger.ReservedCarriedExposure(snapshot, targets, []ledger.Instrument{i})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range lots {
		want := "500"
		if r.Strategy == "b" {
			want = "1000"
		}
		if !r.Collateral(mark, rate).Equal(intentPrice(want)) {
			t.Fatalf("strategy %s collateral=%s want=%s", r.Strategy, r.Collateral(mark, rate), want)
		}
	}
	if len(positions) != 1 || !positions[0].Collateral(mark, rate).IsZero() {
		t.Fatal("account net not independently reserved", positions)
	}
}

func TestCarriedOptionReservationRechecksWholeAccountBudget(t *testing.T) {
	option := cashOption("call")
	perpetual := ledgerInstrument()
	perpetual.ID = "PERP"
	perpetual.QuantityStep = dnum.NewFromInt(1)
	perpetual.ContractSize = dnum.NewFromInt(1)
	lot := ledger.VirtualLot{Instrument: option, Strategy: "a", ID: "oa", SignedSteps: 10}
	snapshot := ledger.AccountSnapshot{Lots: []ledger.VirtualLot{lot}, ActualPositions: []ledger.VirtualLot{lot}, AccountSettledCash: intentPrice("1000"), SyntheticStrategyCash: map[ledger.StrategyID]dnum.Dec{"a": intentPrice("1000")}}
	carried := ledger.ExecutableTarget{Instrument: option.ID, Strategy: "a", Lot: "oa", SignedSteps: -5}
	plan := ledger.Plan{RiskValidUntilMS: 100, Instruments: []ledger.Instrument{option, perpetual}, RebalancedInstruments: []string{perpetual.ID}, CarriedTargets: []ledger.ExecutableTarget{carried}, Targets: []ledger.ExecutableTarget{carried, {Instrument: perpetual.ID, Strategy: "a", Lot: "pa", SignedSteps: 1}}}
	risk := ledger.PortfolioRisk{MarginRate: intentPrice("1"), MaxAccountMargin: intentPrice("550"), MaxVirtualGross: intentPrice("10000"), StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"a": intentPrice("10000")}, Marks: map[string]dnum.Dec{option.ID: intentPrice("5"), perpetual.ID: intentPrice("100")}}
	if err := account.ValidatePlanReservation(snapshot, plan, risk, 1); err == nil {
		t.Fatal("accepted margin 600 against cap 550")
	}
	risk.MaxAccountMargin = intentPrice("600")
	if err := account.ValidatePlanReservation(snapshot, plan, risk, 1); err != nil {
		t.Fatal("rejected exact margin 600", err)
	}
	risk.StrategyGrossLimits["a"] = intentPrice("550")
	if err := account.ValidatePlanReservation(snapshot, plan, risk, 1); err == nil {
		t.Fatal("accepted strategy gross 600 against cap 550")
	}
	// Grandfather an untouched reservation under lowered gross/account caps.
	plan.Targets[1].SignedSteps = 0
	risk.MaxAccountMargin = intentPrice("1")
	risk.StrategyGrossLimits["a"] = intentPrice("1")
	risk.MaxVirtualGross = intentPrice("1")
	if err := account.ValidatePlanReservation(snapshot, plan, risk, 1); err != nil {
		t.Fatal("unchanged carried reservation must not prevent reducing changed exposure", err)
	}
}

func TestCarriedPerpetualReservationKeepsMarkedMargin(t *testing.T) {
	i := ledgerInstrument()
	i.QuantityStep = dnum.NewFromInt(1)
	i.ContractSize = dnum.NewFromInt(1)
	lot := ledger.VirtualLot{Instrument: i, Strategy: "a", ID: "pa", SignedSteps: 10}
	snapshot := ledger.AccountSnapshot{Lots: []ledger.VirtualLot{lot}, ActualPositions: []ledger.VirtualLot{lot}}
	lots, positions, err := ledger.ReservedCarriedExposure(snapshot, []ledger.ExecutableTarget{{Instrument: i.ID, Strategy: "a", Lot: "pa", SignedSteps: -5}}, []ledger.Instrument{i})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []ledger.ExposureReservation{lots[0], positions[0]} {
		if !r.RiskGross(intentPrice("100")).Equal(intentPrice("1000")) || !r.Collateral(intentPrice("100"), intentPrice("0.1")).Equal(intentPrice("100")) {
			t.Fatal("perpetual marked reservation changed", r)
		}
	}
}
