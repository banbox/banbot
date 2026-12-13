package execution

import (
	"reflect"
	"testing"
)

func tickDefinition(strategy StrategyID, lot string, instrument string) PendingDefinition {
	inst := ledgerInstrument()
	inst.ID = instrument
	return PendingDefinition{Instrument: inst, Order: PendingOrder{Strategy: strategy, Lot: VirtualLotID(lot)}}
}

func TestActivePendingDefinitionsKeepsTheBookAndIndices(t *testing.T) {
	all := []PendingDefinition{tickDefinition("a", "l1", "BTC"), tickDefinition("a", "l2", "ETH"), tickDefinition("b", "l3", "BTC")}
	if got := pendingQuoteIDs(all); !reflect.DeepEqual(got, []string{"BTC", "ETH"}) {
		t.Fatal(got)
	}
	idx, defs := activePendingDefinitions(all, map[string]VisibleQuote{"BTC": {}})
	if !reflect.DeepEqual(idx, []int{0, 2}) || len(defs) != 2 || defs[1].Order.Lot != "l3" {
		t.Fatal(idx, defs)
	}
	defs[1].Order.ReductionHolds = 3
	writeBackActive(all, idx, defs)
	if all[2].Order.ReductionHolds != 3 || all[1].Order.ReductionHolds != 0 {
		t.Fatal("revised entries must land on their own places; skipped ones stay as they were")
	}
}

func TestReductionHoldsAndMarking(t *testing.T) {
	defs := []PendingDefinition{tickDefinition("a", "l1", "BTC"), tickDefinition("a", "l2", "BTC")}
	defs[0].Order.ReductionHolds = 2
	// an admission keeps the marks, an autonomous tick consumes them
	if h := reductionHolds(defs, false); h[lotRef{Strategy: "a", Lot: "l1"}] != 2 || defs[0].Order.ReductionHolds != 2 {
		t.Fatal(h, defs[0].Order)
	}
	if h := reductionHolds(defs, true); h[lotRef{Strategy: "a", Lot: "l1"}] != 2 || defs[0].Order.ReductionHolds != 0 {
		t.Fatal(h, defs[0].Order)
	}
	holds := map[lotRef]int{{Strategy: "a", Lot: "l1"}: 2}
	defs[1].Order.ReductionHolds = 5
	marked := markHeldReductions(defs, holds, sequenceOutcome{HeldReductions: []lotRef{{Strategy: "a", Lot: "l1"}}, Executed: []lotRef{{Strategy: "a", Lot: "l2"}}})
	if !marked || defs[0].Order.ReductionHolds != 3 || defs[1].Order.ReductionHolds != 0 {
		t.Fatal("a held reduction counts one more hold; an executed one is cleared", defs[0].Order, defs[1].Order)
	}
	if markHeldReductions(defs, holds, sequenceOutcome{}) {
		t.Fatal("nothing held, nothing marked")
	}
}

func TestPendingTickPlanIdentity(t *testing.T) {
	book := []byte(`{"book":1}`)
	reqs := []InstrumentRebalance{{Instrument: ledgerInstrument(), Quote: planQuote()}}
	a, err := pendingTickPlanID("", 10, 3, book, reqs, nil)
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := pendingTickPlanID("", 10, 3, book, reqs, nil); a != b {
		t.Fatal("the same state must be the same plan")
	}
	for name, other := range map[string]func() (string, error){
		"time":       func() (string, error) { return pendingTickPlanID("", 11, 3, book, reqs, nil) },
		"checkpoint": func() (string, error) { return pendingTickPlanID("", 10, 4, book, reqs, nil) },
		"book":       func() (string, error) { return pendingTickPlanID("", 10, 3, []byte(`{"book":2}`), reqs, nil) },
		"records": func() (string, error) {
			return pendingTickPlanID("", 10, 3, book, reqs, []StrategyCheckpoint{{Name: "oco"}})
		},
	} {
		if id, _ := other(); id == a {
			t.Errorf("a different %s kept the plan identity", name)
		}
	}
	if id, _ := pendingTickPlanID("pending-command-x", 99, 99, nil, nil, nil); id != "pending-command-x" {
		t.Fatal("a command keeps its own plan identity", id)
	}
}

func TestStrategyUpdatesSplitPerStrategy(t *testing.T) {
	defs := []PendingDefinition{tickDefinition("a", "l1", "BTC"), tickDefinition("b", "l2", "BTC")}
	reqs := []InstrumentRebalance{{Instrument: ledgerInstrument(), Quote: planQuote(),
		Targets:           []ExecutableTarget{{Strategy: "a", Lot: "l1", SignedSteps: 1}, {Strategy: "b", Lot: "l2", SignedSteps: 2}},
		IntentConstraints: []EligibleIntent{{Strategy: "b", Lot: "l2"}}}}
	updates := strategyUpdates(defs, reqs, "plan", 7, 99)
	if len(updates) != 2 {
		t.Fatal(updates)
	}
	for _, u := range updates {
		if u.PlanID != "plan" || u.DecisionMS != 7 || u.ExpiresMS != 99 || u.Mode != StrategyTargetsPatch || len(u.Requests) != 1 || len(u.Requests[0].Targets) != 1 || u.Requests[0].Targets[0].Strategy != u.Strategy {
			t.Fatal("each strategy takes only its own targets", u)
		}
		if (u.Strategy == "b") != (len(u.Requests[0].IntentConstraints) == 1) {
			t.Fatal("constraints follow their strategy", u)
		}
	}
	// a request without a target of the strategy leaves it out
	only := strategyUpdates(defs, []InstrumentRebalance{{Instrument: ledgerInstrument(), Targets: []ExecutableTarget{{Strategy: "a", Lot: "l1"}}}}, "plan", 7, 99)
	for _, u := range only {
		if (u.Strategy == "a") != (len(u.Requests) == 1) {
			t.Fatal(u)
		}
	}
}

func TestValuationRequestListsEachInstrumentOnce(t *testing.T) {
	defs := []PendingDefinition{tickDefinition("a", "l1", "BTC"), tickDefinition("b", "l2", "BTC"), tickDefinition("a", "l3", "ETH")}
	v := valuationRequest(defs, map[string]VisibleQuote{"BTC": planQuote(), "ETH": planQuote()}, 5, 50)
	if len(v.Requests) != 2 || v.DecisionMS != 5 || v.ExpiresMS != 50 {
		t.Fatal(v)
	}
}
