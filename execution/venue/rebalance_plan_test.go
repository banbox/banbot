package venue

import (
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/rule"
)

// The planner stage of prepareRebalance is pure: these tests run it without a Store or an adapter.

func planFacts() ledger.RebalanceFacts {
	return ledger.RebalanceFacts{Key: testIntent(ledger.Buy).Account, ConditionalSupported: func(ledger.ConditionalReservation) error { return nil }}
}

func planQuote() ledger.VisibleQuote {
	return ledger.VisibleQuote{Bid: intentPrice("99.99"), Ask: intentPrice("100.01"), AtMS: 5, ReceivedMS: 6, ValidUntilMS: 900, Bar: 1}
}

func TestValidateRebalanceTable(t *testing.T) {
	ok := ledger.CombinedRebalance{PlanID: "p", DecisionMS: 10, ExpiresMS: 20, Requests: []ledger.InstrumentRebalance{{}}}
	cases := []struct {
		name   string
		change func(*ledger.CombinedRebalance)
		bad    bool
	}{
		{"valid", func(*ledger.CombinedRebalance) {}, false},
		{"empty id", func(r *ledger.CombinedRebalance) { r.PlanID = "" }, true},
		{"negative sequence", func(r *ledger.CombinedRebalance) { r.Sequence = -1 }, true},
		{"expires not after decision", func(r *ledger.CombinedRebalance) { r.ExpiresMS = r.DecisionMS }, true},
		{"no requests", func(r *ledger.CombinedRebalance) { r.Requests = nil }, true},
	}
	for _, c := range cases {
		r := ok
		r.Requests = append([]ledger.InstrumentRebalance(nil), ok.Requests...)
		c.change(&r)
		if err := ledger.ValidateRebalance(r); (err != nil) != c.bad {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}

func TestPlanRebalanceRefusals(t *testing.T) {
	inst := ledgerInstrument()
	target := ledger.ExecutableTarget{Strategy: "a", Lot: "lot-a", SignedSteps: 5}
	base := func() ledger.CombinedRebalance {
		return ledger.CombinedRebalance{PlanID: "p", DecisionMS: 10, ExpiresMS: 500,
			Requests: []ledger.InstrumentRebalance{{Instrument: inst, Quote: planQuote(), Targets: []ledger.ExecutableTarget{target}}}}
	}
	cases := []struct {
		name   string
		change func(*ledger.CombinedRebalance)
		want   string
	}{
		{"duplicate instrument", func(r *ledger.CombinedRebalance) { r.Requests = append(r.Requests, r.Requests[0]) }, "duplicate rebalance instrument"},
		{"quote not valid at decision", func(r *ledger.CombinedRebalance) { r.Requests[0].Quote.ValidUntilMS = 10 }, "quote not visible/valid"},
		{"quote received after decision", func(r *ledger.CombinedRebalance) { r.Requests[0].Quote.ReceivedMS = 11 }, "quote not visible/valid"},
		{"crossed quote", func(r *ledger.CombinedRebalance) { r.Requests[0].Quote.Ask = intentPrice("99") }, "quote not visible/valid"},
		{"carried target on a rebalanced instrument", func(r *ledger.CombinedRebalance) {
			r.CarryTargets = []ledger.ExecutableTarget{{Instrument: "BTC", Strategy: "b", Lot: "lot-b", SignedSteps: 1}}
		}, "invalid/duplicate untouched carried target"},
		{"carried target without descriptor", func(r *ledger.CombinedRebalance) {
			r.CarryTargets = []ledger.ExecutableTarget{{Instrument: "ETH", Strategy: "b", Lot: "lot-b", SignedSteps: 1}}
		}, "invalid"},
	}
	for _, c := range cases {
		r := base()
		c.change(&r)
		_, err := ledger.PlanRebalance(r, "hash", planFacts())
		if err == nil {
			t.Errorf("%s: accepted", c.name)
		} else if c.want != "" && !contains(err.Error(), c.want) {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func planIntent(id string, strategy ledger.StrategyID, side ledger.OrderSide, kind ledger.IntentKind, steps int64) ledger.EligibleIntent {
	return ledger.EligibleIntent{ID: ledger.VirtualIntentID(id), Strategy: strategy, Lot: ledger.VirtualLotID("lot-" + string(strategy)), Instrument: "BTC", Kind: kind, Side: side, QuantitySteps: steps}
}

func TestPlanCrossingTable(t *testing.T) {
	pend := func(intents ...ledger.EligibleIntent) ledger.PendingRebalance {
		return ledger.PendingRebalance{Request: ledger.InstrumentRebalance{Instrument: ledgerInstrument(), Quote: planQuote()}, Intents: intents}
	}
	t.Run("nets partially, stable ids", func(t *testing.T) {
		c, err := ledger.PlanCrossing(pend(planIntent("b", "a", ledger.Buy, ledger.EntryIntent, 10), planIntent("s", "c", ledger.Sell, ledger.EntryIntent, 4)), "plan", 10)
		if err != nil || len(c.Matches) != 1 || c.Matches[0].Steps != 4 || c.Remaining["b"] != 6 || c.Remaining["s"] != 0 {
			t.Fatal(c, err)
		}
		again, _ := ledger.PlanCrossing(pend(planIntent("s", "c", ledger.Sell, ledger.EntryIntent, 4), planIntent("b", "a", ledger.Buy, ledger.EntryIntent, 10)), "plan", 10)
		if again.Matches[0].ID != c.Matches[0].ID {
			t.Fatal("the match identity depends on the intent order")
		}
	})
	t.Run("same strategy entries need consolidation", func(t *testing.T) {
		_, err := ledger.PlanCrossing(pend(planIntent("b", "a", ledger.Buy, ledger.EntryIntent, 3), planIntent("s", "a", ledger.Sell, ledger.EntryIntent, 3)), "plan", 10)
		if code, _ := account.RejectionCode(err); code != ledger.RejectSelfCross {
			t.Fatal(err)
		}
	})
	t.Run("same strategy exits cross", func(t *testing.T) {
		c, err := ledger.PlanCrossing(pend(planIntent("b", "a", ledger.Buy, ledger.ExitIntent, 3), planIntent("s", "a", ledger.Sell, ledger.ExitIntent, 3)), "plan", 10)
		if err != nil || len(c.Matches) != 1 {
			t.Fatal(c, err)
		}
	})
	t.Run("post-only is never crossed", func(t *testing.T) {
		po := planIntent("b", "a", ledger.Buy, ledger.EntryIntent, 3)
		po.Conditions.PostOnly = true
		if _, err := ledger.PlanCrossing(pend(po, planIntent("s", "c", ledger.Sell, ledger.EntryIntent, 3)), "plan", 10); err == nil {
			t.Fatal("a post-only contributor was crossed")
		}
	})
}

func TestPlanLegOrdersTable(t *testing.T) {
	inst := ledgerInstrument()
	pend := func(intents ...ledger.EligibleIntent) ledger.PendingRebalance {
		return ledger.PendingRebalance{Request: ledger.InstrumentRebalance{Instrument: inst}, Observation: ledger.ExecutionObservation{Price: intentPrice("100")}, Intents: intents}
	}
	remaining := func(intents ...ledger.EligibleIntent) map[ledger.VirtualIntentID]int64 {
		m := map[ledger.VirtualIntentID]int64{}
		for _, i := range intents {
			m[i.ID] = i.QuantitySteps
		}
		return m
	}
	t.Run("allocates every intent and chains a reduction first", func(t *testing.T) {
		a, b := planIntent("a", "a", ledger.Buy, ledger.ExitIntent, 3), planIntent("b", "b", ledger.Buy, ledger.EntryIntent, 7)
		legs := []ledger.ExecutionLeg{{Side: ledger.Buy, Steps: 3, ReduceOnly: true}, {Side: ledger.Buy, Steps: 7}}
		orders, err := ledger.PlanLegOrders(pend(a, b), remaining(a, b), legs, nil, "plan", &ledger.PortfolioRisk{})
		if err != nil || len(orders) != 2 || orders[1].RequiresFilled[0] != orders[0].ID || orders[0].Steps != 3 || len(orders[1].Allocations) != 1 {
			t.Fatal(orders, err)
		}
	})
	t.Run("a leg the intents cannot fill does not conserve", func(t *testing.T) {
		a := planIntent("a", "a", ledger.Buy, ledger.EntryIntent, 3)
		if _, err := ledger.PlanLegOrders(pend(a), remaining(a), []ledger.ExecutionLeg{{Side: ledger.Buy, Steps: 5}}, nil, "plan", &ledger.PortfolioRisk{}); err == nil {
			t.Fatal("accepted")
		}
	})
	t.Run("an unallocated delta is refused", func(t *testing.T) {
		a := planIntent("a", "a", ledger.Buy, ledger.EntryIntent, 3)
		if _, err := ledger.PlanLegOrders(pend(a), remaining(a), nil, nil, "plan", &ledger.PortfolioRisk{}); err == nil {
			t.Fatal("accepted")
		}
	})
	t.Run("a limit off the tick is a typed refusal; the tightest limit wins", func(t *testing.T) {
		a, b := planIntent("a", "a", ledger.Buy, ledger.EntryIntent, 2), planIntent("b", "b", ledger.Buy, ledger.EntryIntent, 2)
		a.Conditions.Limit, b.Conditions.Limit = intentPrice("100.10"), intentPrice("100.05")
		orders, err := ledger.PlanLegOrders(pend(a, b), remaining(a, b), []ledger.ExecutionLeg{{Side: ledger.Buy, Steps: 4}}, []rule.Offset{rule.OffsetOpen}, "plan", &ledger.PortfolioRisk{})
		if err != nil || !orders[0].Limit.Equal(intentPrice("100.05")) || orders[0].Offset != rule.OffsetOpen {
			t.Fatal(orders, err)
		}
		b.Conditions.Limit = intentPrice("100.055")
		_, err = ledger.PlanLegOrders(pend(a, b), remaining(a, b), []ledger.ExecutionLeg{{Side: ledger.Buy, Steps: 4}}, nil, "plan", &ledger.PortfolioRisk{})
		if code, _ := account.RejectionCode(err); code != ledger.RejectLimitOffTick {
			t.Fatal(err)
		}
	})
}
