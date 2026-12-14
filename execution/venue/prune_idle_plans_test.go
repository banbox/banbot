package venue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
)

// Old builds stored one plan and one identity record per pending tick of a resting order. Pruning removes only
// what no recovery reads: order-less tick plans below the latest one and the identity records of absent tick plans.
func TestPruneIdleTickPlansKeepsWhatRecoveryReads(t *testing.T) {
	ctx := context.Background()
	s, _, _, _ := testStore(t)
	// a tick plan an order refers to, a command plan with its order, the fixed-name book, and a latest tick plan
	tick := ledger.Plan{ID: "pending-tick-with-order", Sequence: 0, DecisionMS: 10, ExpiresMS: 1000}
	intent := ledger.EligibleIntent{ID: "tick-intent", Account: s.Key, Strategy: "a", Lot: "lot-a", Instrument: "BTC", Kind: ledger.EntryIntent, Side: ledger.Buy, QuantitySteps: 5, State: ledger.Eligible, Conditions: ledger.IntentConditions{CreatedBar: 5}}
	tick.Intents = []ledger.EligibleIntent{intent}
	order := ledger.OrderIntent{ID: "tick-order", PlanID: tick.ID, Instrument: ledgerInstrument(), Side: ledger.Buy, Steps: 5, Observation: ledger.ExecutionObservation{Price: intentPrice("100"), AtMS: 10, ValidUntilMS: 1000, Bar: 5}, Allocations: []ledger.FillAllocation{{ID: "a", IntentID: intent.ID, Strategy: "a", Lot: "lot-a", Side: ledger.Buy, Kind: ledger.EntryIntent, Steps: 5}}}
	if err := s.SavePlan(ctx, tick); err != nil {
		t.Fatal(err)
	}
	if err := s.PrepareOrder(ctx, order, 10); err != nil {
		t.Fatal(err)
	}
	planOrder(t, s, "command", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 1})
	const idle = 2500 // more than one pruning batch
	if err := s.Transaction(ctx, func(tx *sql.Tx) error {
		for n := 0; n < idle; n++ {
			id := fmt.Sprintf("pending-tick-idle%05d", n)
			if _, err := tx.Exec("INSERT INTO exec_plan(account,id,sequence,payload) VALUES(?,?,?,?)", s.AccountID, id, 2+n, `{"ID":"`+id+`"}`); err != nil {
				return err
			}
			for _, strategy := range []string{"a", "b"} {
				if _, err := tx.Exec("INSERT INTO exec_checkpoint(account,kind,strategy,name,payload) VALUES(?,'strategy',?,?,'{}')", s.AccountID, strategy, "target-revision:"+id); err != nil {
					return err
				}
			}
		}
		_, err := tx.Exec("INSERT INTO exec_checkpoint(account,kind,strategy,name,payload) VALUES(?,'strategy','a','target-revision:pending-tick-empty','{\"Empty\":true}')", s.AccountID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.SavePlan(ctx, ledger.Plan{ID: "pending-tick-latest", Sequence: 2 + idle, DecisionMS: 10, ExpiresMS: 1000}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"target-revision:pending-tick-latest", "target-revision:pending-tick-with-order", "target-revision:plan-command", "pending-book"} {
		if err := s.SaveStrategyCheckpoint(ctx, "a", name, []byte(`{}`)); err != nil {
			t.Fatal(err)
		}
	}
	for pass := 0; pass < 2; pass++ {
		pruned, err := s.PruneIdleTickPlans(ctx)
		if err != nil || (pass == 0) != (pruned == idle) {
			t.Fatalf("pass %d pruned %d plans (want %d on the first): %v", pass, pruned, idle, err)
		}
	}
	for _, id := range []string{"pending-tick-with-order", "plan-command", "pending-tick-latest"} {
		if _, err := s.Plan(ctx, id); err != nil {
			t.Fatalf("plan %s was pruned: %v", id, err)
		}
	}
	if latest, err := s.LatestPlan(ctx); err != nil || latest.ID != "pending-tick-latest" {
		t.Fatalf("latest plan lost: %v %v", latest.ID, err)
	}
	if _, err := s.Order(ctx, order.ID); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"target-revision:pending-tick-latest", "target-revision:pending-tick-with-order", "target-revision:plan-command", "pending-book"} {
		if _, err := s.StrategyCheckpoint(ctx, "a", name); err != nil {
			t.Fatalf("record %s was pruned: %v", name, err)
		}
	}
	for _, name := range []string{"target-revision:pending-tick-empty", "target-revision:pending-tick-idle00000", "target-revision:pending-tick-idle02499"} {
		for _, strategy := range []ledger.StrategyID{"a", "b"} {
			if _, err := s.StrategyCheckpoint(ctx, strategy, name); !errors.Is(err, sql.ErrNoRows) {
				t.Fatalf("record %s/%s survived: %v", strategy, name, err)
			}
		}
	}
	if _, err := s.Plan(ctx, "pending-tick-idle00001"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("idle tick plan survived", err)
	}
	_ = storepkg.IdleTickPlanPrefix
}
