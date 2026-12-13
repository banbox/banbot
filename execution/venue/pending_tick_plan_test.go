package venue

import (
	"reflect"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

func tickDefinition(strategy ledger.StrategyID, lot string, instrument string) ledger.PendingDefinition {
	inst := ledgerInstrument()
	inst.ID = instrument
	return ledger.PendingDefinition{Instrument: inst, Order: ledger.PendingOrder{Strategy: strategy, Lot: ledger.VirtualLotID(lot)}}
}

func TestActivePendingDefinitionsKeepsTheBookAndIndices(t *testing.T) {
	all := []ledger.PendingDefinition{tickDefinition("a", "l1", "BTC"), tickDefinition("a", "l2", "ETH"), tickDefinition("b", "l3", "BTC")}
	if got := account.PendingQuoteIDs(all); !reflect.DeepEqual(got, []string{"BTC", "ETH"}) {
		t.Fatal(got)
	}
	idx, defs := account.ActivePendingDefinitions(all, map[string]ledger.VisibleQuote{"BTC": {}})
	if !reflect.DeepEqual(idx, []int{0, 2}) || len(defs) != 2 || defs[1].Order.Lot != "l3" {
		t.Fatal(idx, defs)
	}
	defs[1].Order.ReductionHolds = 3
	account.WriteBackActive(all, idx, defs)
	if all[2].Order.ReductionHolds != 3 || all[1].Order.ReductionHolds != 0 {
		t.Fatal("revised entries must land on their own places; skipped ones stay as they were")
	}
}

func TestReductionHoldsAndMarking(t *testing.T) {
	defs := []ledger.PendingDefinition{tickDefinition("a", "l1", "BTC"), tickDefinition("a", "l2", "BTC")}
	defs[0].Order.ReductionHolds = 2
	// an admission keeps the marks, an autonomous tick consumes them
	if h := account.ReductionHolds(defs, false); h[account.LotRef{Strategy: "a", Lot: "l1"}] != 2 || defs[0].Order.ReductionHolds != 2 {
		t.Fatal(h, defs[0].Order)
	}
	if h := account.ReductionHolds(defs, true); h[account.LotRef{Strategy: "a", Lot: "l1"}] != 2 || defs[0].Order.ReductionHolds != 0 {
		t.Fatal(h, defs[0].Order)
	}
	holds := map[account.LotRef]int{{Strategy: "a", Lot: "l1"}: 2}
	defs[1].Order.ReductionHolds = 5
	marked := account.MarkHeldReductions(defs, holds, account.SequenceOutcome{HeldReductions: []account.LotRef{{Strategy: "a", Lot: "l1"}}, Executed: []account.LotRef{{Strategy: "a", Lot: "l2"}}})
	if !marked || defs[0].Order.ReductionHolds != 3 || defs[1].Order.ReductionHolds != 0 {
		t.Fatal("a held reduction counts one more hold; an executed one is cleared", defs[0].Order, defs[1].Order)
	}
	if account.MarkHeldReductions(defs, holds, account.SequenceOutcome{}) {
		t.Fatal("nothing held, nothing marked")
	}
}

func TestPendingTickPlanIdentity(t *testing.T) {
	book := []byte(`{"book":1}`)
	reqs := []ledger.InstrumentRebalance{{Instrument: ledgerInstrument(), Quote: planQuote()}}
	a, err := account.PendingTickPlanID("", 10, 3, book, reqs, nil)
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := account.PendingTickPlanID("", 10, 3, book, reqs, nil); a != b {
		t.Fatal("the same state must be the same plan")
	}
	for name, other := range map[string]func() (string, error){
		"time":       func() (string, error) { return account.PendingTickPlanID("", 11, 3, book, reqs, nil) },
		"checkpoint": func() (string, error) { return account.PendingTickPlanID("", 10, 4, book, reqs, nil) },
		"book":       func() (string, error) { return account.PendingTickPlanID("", 10, 3, []byte(`{"book":2}`), reqs, nil) },
		"records": func() (string, error) {
			return account.PendingTickPlanID("", 10, 3, book, reqs, []store.StrategyCheckpoint{{Name: "oco"}})
		},
	} {
		if id, _ := other(); id == a {
			t.Errorf("a different %s kept the plan identity", name)
		}
	}
	if id, _ := account.PendingTickPlanID("pending-command-x", 99, 99, nil, nil, nil); id != "pending-command-x" {
		t.Fatal("a command keeps its own plan identity", id)
	}
}

func TestStrategyUpdatesSplitPerStrategy(t *testing.T) {
	defs := []ledger.PendingDefinition{tickDefinition("a", "l1", "BTC"), tickDefinition("b", "l2", "BTC")}
	reqs := []ledger.InstrumentRebalance{{Instrument: ledgerInstrument(), Quote: planQuote(),
		Targets:           []ledger.ExecutableTarget{{Strategy: "a", Lot: "l1", SignedSteps: 1}, {Strategy: "b", Lot: "l2", SignedSteps: 2}},
		IntentConstraints: []ledger.EligibleIntent{{Strategy: "b", Lot: "l2"}}}}
	updates := account.StrategyUpdates(defs, reqs, "plan", 7, 99)
	if len(updates) != 2 {
		t.Fatal(updates)
	}
	for _, u := range updates {
		if u.PlanID != "plan" || u.DecisionMS != 7 || u.ExpiresMS != 99 || u.Mode != account.StrategyTargetsPatch || len(u.Requests) != 1 || len(u.Requests[0].Targets) != 1 || u.Requests[0].Targets[0].Strategy != u.Strategy {
			t.Fatal("each strategy takes only its own targets", u)
		}
		if (u.Strategy == "b") != (len(u.Requests[0].IntentConstraints) == 1) {
			t.Fatal("constraints follow their strategy", u)
		}
	}
	// a request without a target of the strategy leaves it out
	only := account.StrategyUpdates(defs, []ledger.InstrumentRebalance{{Instrument: ledgerInstrument(), Targets: []ledger.ExecutableTarget{{Strategy: "a", Lot: "l1"}}}}, "plan", 7, 99)
	for _, u := range only {
		if (u.Strategy == "a") != (len(u.Requests) == 1) {
			t.Fatal(u)
		}
	}
}

func TestValuationRequestListsEachInstrumentOnce(t *testing.T) {
	defs := []ledger.PendingDefinition{tickDefinition("a", "l1", "BTC"), tickDefinition("b", "l2", "BTC"), tickDefinition("a", "l3", "ETH")}
	v := account.ValuationRequest(defs, map[string]ledger.VisibleQuote{"BTC": planQuote(), "ETH": planQuote()}, 5, 50)
	if len(v.Requests) != 2 || v.DecisionMS != 5 || v.ExpiresMS != 50 {
		t.Fatal(v)
	}
}
